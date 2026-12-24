//! The fast-field columns bound to the inputs of a compiled jitexpr expression.

use std::io;

use columnar::{
    Column, ColumnIndex, DynamicColumn, DynamicColumnHandle, MonotonicallyMappableToU64, StrColumn,
};
use jitexpr::types::{VarType, VariableValue};

use super::term_resolver::TermResolver;
use super::var_type_for_column_type;
use crate::{DocId, TantivyError, COLLECT_BLOCK_BUFFER_LEN};

/// A fast-field column bound to an input of the compiled expression.
pub(super) struct InputColumn {
    var_type: VarType,
    values: InputValues,
}

/// The values of an input, depending on how its column stores them.
enum InputValues {
    /// A `Bool`, `I64`, `U64` or `F64` input.
    Numeric(U64MappedValues),
    /// A `Str` input backed by a dictionary-encoded column.
    DictionaryEncoded(DictionaryEncodedValues),
    /// A `Str` input backed by a plain-encoded column. There are no term ords.
    #[cfg(feature = "plain_codec")]
    PlainStr(PlainStrValues),
}

/// A column of values in their monotonic `u64` mapping, with the first values of the last block.
struct U64MappedValues {
    column: Column<u64>,
    /// `first_values[i]` is the first value of `docs[i]`, for the docs of the last block.
    first_values: Vec<Option<u64>>,
}

impl U64MappedValues {
    fn new(column: Column<u64>) -> U64MappedValues {
        U64MappedValues {
            column,
            first_values: Vec::with_capacity(COLLECT_BLOCK_BUFFER_LEN),
        }
    }

    fn load_first_values(&mut self, docs: &[DocId]) {
        // `first_vals` does not write the entries of the docs without a value: we reset them.
        self.first_values.clear();
        self.first_values.resize(docs.len(), None);
        self.column.first_vals(docs, &mut self.first_values);
    }
}

/// Converts a value from its monotonic `u64` mapping.
///
/// Precondition: `var_type` is `Bool`, `I64`, `U64` or `F64`.
#[inline]
fn numeric_value(var_type: VarType, value: Option<u64>) -> VariableValue<'static> {
    let Some(value) = value else {
        return VariableValue::none();
    };
    match var_type {
        VarType::Bool => VariableValue::from(bool::from_u64(value)),
        VarType::I64 => VariableValue::from(i64::from_u64(value)),
        VarType::U64 => VariableValue::from(value),
        VarType::F64 => VariableValue::from(f64::from_u64(value)),
        VarType::Str | VarType::None => unreachable!("not a numeric input: {var_type:?}"),
    }
}

/// The term ords of a dictionary-encoded text column, and the terms they resolve to.
pub(super) struct DictionaryEncodedValues {
    term_ords: U64MappedValues,
    term_resolver: TermResolver,
}

impl DictionaryEncodedValues {
    /// Returns the number of terms of the dictionary.
    pub(super) fn num_terms(&self) -> usize {
        self.term_resolver.num_terms()
    }

    /// Returns the underlying physical `term_ord` column.
    #[inline]
    pub(super) fn term_ords_column(&self) -> &Column<u64> {
        &self.term_ords.column
    }

    /// Decodes every ordinal in `sorted_ords` (strictly increasing) in one sequential SSTable pass,
    /// invoking `cb(ord, value)`.
    pub(super) fn for_each_sorted_ord(
        &self,
        sorted_ords: &[u64],
        cb: impl FnMut(u64, &str),
    ) -> io::Result<()> {
        self.term_resolver.for_each_sorted_ord(sorted_ords, cb)
    }

    /// Returns the first term ord of `doc` without decoding its term.
    #[inline]
    pub(super) fn first_value(&self, doc: DocId) -> Option<u64> {
        self.term_ords.column.first(doc)
    }

    /// Raw first term ords loaded by the last `load_block*` call.
    #[inline]
    pub(super) fn first_values(&self) -> &[Option<u64>] {
        &self.term_ords.first_values
    }

    /// Loads `first_values` for `docs` and decodes only the term ords matching `should_decode`
    /// in one sorted scan without caching across blocks (invalidates `InputColumn::value()`).
    ///
    /// Panics if the dictionary is corrupted.
    pub(super) fn load_block_ords(
        &mut self,
        docs: &[DocId],
        mut should_decode: impl FnMut(u64) -> bool,
    ) {
        self.term_ords.load_first_values(docs);
        self.term_resolver.decode_ords(
            self.term_ords
                .first_values
                .iter()
                .flatten()
                .copied()
                .filter(|&ord| should_decode(ord)),
        );
    }

    /// `Str` value for a term ord decoded by `load_block_ords`.
    ///
    /// Precondition: for `Some(ord)`, `ord` was matched by `should_decode` in the last
    /// `load_block_ords` call.
    #[inline]
    pub(super) fn get_decoded_str(&self, term_ord: Option<u64>) -> VariableValue<'_> {
        match term_ord {
            Some(ord) => VariableValue::from(self.term_resolver.get_decoded_term(ord)),
            None => VariableValue::none(),
        }
    }

    /// Decodes a single term ord without caching.
    ///
    /// Panics if the dictionary is corrupted.
    #[inline]
    pub(super) fn decode_single_str(&mut self, term_ord: Option<u64>) -> VariableValue<'_> {
        match term_ord {
            Some(ord) => VariableValue::from(self.term_resolver.decode_single_term(ord)),
            None => VariableValue::none(),
        }
    }

    /// Decodes every term in the SSTable block containing `term_ord`, invoking `cb(ord, value)`.
    ///
    /// Panics if the dictionary is corrupted.
    pub(super) fn for_each_term_in_block(&self, term_ord: u64, mut cb: impl FnMut(u64, &str)) {
        self.term_resolver
            .for_each_term_in_block(term_ord, |ord, term| cb(ord, term));
    }

    /// Loads `first_values` for `docs`, collects any ordinal matching `should_decode` into the
    /// internal scratch buffer, and returns whether any ordinal needs decoding.
    pub(super) fn collect_missing_block_ords(
        &mut self,
        docs: &[DocId],
        mut should_decode: impl FnMut(u64) -> bool,
    ) -> bool {
        self.term_ords.load_first_values(docs);
        self.term_resolver.collect_missing_ords(
            self.term_ords
                .first_values
                .iter()
                .flatten()
                .copied()
                .filter(|&ord| should_decode(ord)),
        )
    }

    /// Decodes every term in each distinct SSTable block containing an ordinal collected by the
    /// last [`Self::collect_missing_block_ords`] call, invoking `cb(ord, value)`.
    ///
    /// Panics if the dictionary is corrupted.
    pub(super) fn for_each_term_in_collected_blocks(&self, mut cb: impl FnMut(u64, &str)) {
        self.term_resolver
            .for_each_term_in_collected_blocks(|ord, term| cb(ord, term));
    }

    /// Panics if the dictionary is corrupted.
    fn load_block(&mut self, docs: &[DocId]) {
        self.term_ords.load_first_values(docs);
        self.term_resolver.load(&self.term_ords.first_values);
    }

    #[inline]
    fn value(&self, doc_pos: usize) -> VariableValue<'_> {
        match self.term_ords.first_values[doc_pos] {
            Some(term_ord) => VariableValue::from(self.term_resolver.term(doc_pos, term_ord)),
            None => VariableValue::none(),
        }
    }

    /// Panics if the dictionary is corrupted.
    #[inline]
    fn value_for_doc(&mut self, doc: DocId) -> VariableValue<'_> {
        match self.term_ords.column.first(doc) {
            Some(term_ord) => VariableValue::from(self.term_resolver.term_for_ord(term_ord)),
            None => VariableValue::none(),
        }
    }
}

/// The first values of a plain-encoded text column, decoded block by block.
#[cfg(feature = "plain_codec")]
struct PlainStrValues {
    /// Keeps the last block of the column it read. Docs come in increasing order, so each block
    /// of the column is loaded once per pass.
    reader: columnar::PlainValueReader,
    /// The first values of the docs of the last block that have a value.
    block_values: columnar::StrTermCache,
    /// `value_idxs[i]` is the index in `block_values` of the first value of `docs[i]`, or `None`
    /// if the doc has no value.
    value_idxs: Vec<Option<usize>>,
}

#[cfg(feature = "plain_codec")]
impl PlainStrValues {
    fn new(plain_str_column: columnar::PlainStrColumn) -> PlainStrValues {
        PlainStrValues {
            reader: plain_str_column.reader(),
            block_values: columnar::StrTermCache::default(),
            value_idxs: Vec::with_capacity(COLLECT_BLOCK_BUFFER_LEN),
        }
    }

    /// Loads the first value of each doc in `docs`.
    ///
    /// Panics if the column cannot be read or holds invalid UTF-8: `load_block` cannot return an
    /// error.
    fn load_block(&mut self, docs: &[DocId]) {
        let PlainStrValues {
            reader,
            block_values,
            value_idxs,
        } = self;
        block_values.clear();
        value_idxs.clear();
        for &doc in docs {
            let value_opt = reader
                .read_first_str_value_from_doc(doc)
                .expect("failed to read a plain-encoded fast-field text value");
            let value_idx_opt = value_opt.map(|value| block_values.push(value));
            value_idxs.push(value_idx_opt);
        }
    }

    #[inline]
    fn value(&self, doc_pos: usize) -> Option<&str> {
        let value_idx = self.value_idxs[doc_pos]?;
        Some(self.block_values.get(value_idx))
    }

    /// Returns the first value of `doc`, borrowing from `self.reader`'s internal buffer.
    ///
    /// Panics if the column cannot be read or holds invalid UTF-8.
    fn value_for_doc(&mut self, doc: DocId) -> Option<&str> {
        self.reader
            .read_first_str_value_from_doc(doc)
            .expect("failed to read a plain-encoded fast-field text value")
    }
}

impl InputColumn {
    /// Opens the column of `handle`. The type of the input is given by the column type.
    pub(super) fn open(handle: &DynamicColumnHandle) -> crate::Result<InputColumn> {
        let column_type = handle.column_type();
        let Some(var_type) = var_type_for_column_type(column_type) else {
            return Err(TantivyError::InternalError(format!(
                "a column of type {column_type} cannot be bound to an input"
            )));
        };
        if var_type != VarType::Str {
            let column = handle.open_u64_lenient()?.ok_or_else(|| {
                TantivyError::InternalError(format!(
                    "a column of type {column_type} could not be opened as u64"
                ))
            })?;
            return Ok(InputColumn {
                var_type,
                values: InputValues::Numeric(U64MappedValues::new(column)),
            });
        }
        let values = match handle.open()? {
            DynamicColumn::Str(StrColumn::DictionaryEncoded(str_column)) => {
                let (term_dictionary, term_ords) = str_column.into_parts();
                InputValues::DictionaryEncoded(DictionaryEncodedValues {
                    term_ords: U64MappedValues::new(term_ords),
                    term_resolver: TermResolver::for_dictionary(term_dictionary)?,
                })
            }
            #[cfg(feature = "plain_codec")]
            DynamicColumn::Str(StrColumn::Plain(plain_str_column)) => {
                InputValues::PlainStr(PlainStrValues::new(plain_str_column))
            }
            // Also reached if columnar has the `plain_codec` feature and tantivy does not.
            _ => {
                return Err(TantivyError::InternalError(
                    "a text column could not be opened as a text column".to_string(),
                ));
            }
        };
        Ok(InputColumn { var_type, values })
    }

    pub(super) fn var_type(&self) -> VarType {
        self.var_type
    }

    /// Returns the term ords and terms of a dictionary-encoded text input, or `None` for any
    /// other input.
    pub(super) fn as_dictionary_encoded(&self) -> Option<&DictionaryEncodedValues> {
        match &self.values {
            InputValues::DictionaryEncoded(values) => Some(values),
            _ => None,
        }
    }

    /// Mutable version of `as_dictionary_encoded`.
    pub(super) fn as_dictionary_encoded_mut(&mut self) -> Option<&mut DictionaryEncodedValues> {
        match &mut self.values {
            InputValues::DictionaryEncoded(values) => Some(values),
            _ => None,
        }
    }

    /// Loads the first value of each doc of `docs`.
    ///
    /// Precondition: `docs` is sorted in increasing order.
    ///
    /// Panics if a text column is corrupted, or if a plain-encoded column cannot be read.
    pub(super) fn load_block(&mut self, docs: &[DocId]) {
        match &mut self.values {
            InputValues::Numeric(values) => values.load_first_values(docs),
            InputValues::DictionaryEncoded(values) => values.load_block(docs),
            #[cfg(feature = "plain_codec")]
            InputValues::PlainStr(values) => values.load_block(docs),
        }
    }

    /// Returns the value of `docs[doc_pos]`, for the `docs` of the last `load_block` call.
    #[inline]
    pub(super) fn value(&self, doc_pos: usize) -> VariableValue<'_> {
        match &self.values {
            InputValues::Numeric(values) => {
                numeric_value(self.var_type, values.first_values[doc_pos])
            }
            InputValues::DictionaryEncoded(values) => values.value(doc_pos),
            #[cfg(feature = "plain_codec")]
            InputValues::PlainStr(values) => values
                .value(doc_pos)
                .map(VariableValue::from)
                .unwrap_or_else(VariableValue::none),
        }
    }

    /// Returns the value of `doc`, without going through `load_block`.
    ///
    /// Invalidates the last `load_block` call: `value` must not be called before the next
    /// `load_block`.
    ///
    /// Panics if a text column is corrupted, or if a plain-encoded column cannot be read.
    #[inline]
    pub(super) fn value_for_doc(&mut self, doc: DocId) -> VariableValue<'_> {
        match &mut self.values {
            InputValues::Numeric(values) => numeric_value(self.var_type, values.column.first(doc)),
            InputValues::DictionaryEncoded(values) => values.value_for_doc(doc),
            #[cfg(feature = "plain_codec")]
            InputValues::PlainStr(values) => values
                .value_for_doc(doc)
                .map(VariableValue::from)
                .unwrap_or_else(VariableValue::none),
        }
    }

    /// Returns the index of the column: which docs have a value.
    pub(super) fn column_index(&self) -> &ColumnIndex {
        match &self.values {
            InputValues::Numeric(values) => &values.column.index,
            InputValues::DictionaryEncoded(values) => &values.term_ords.column.index,
            #[cfg(feature = "plain_codec")]
            InputValues::PlainStr(values) => values.reader.column().column_index(),
        }
    }

    /// Returns true if this is a dictionary-encoded text input whose terms are decoded on demand.
    #[cfg(test)]
    pub(super) fn is_cached_terms(&self) -> bool {
        self.as_dictionary_encoded()
            .is_some_and(|values| values.term_resolver.is_cached())
    }
}
