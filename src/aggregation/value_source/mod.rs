mod clear_on_borrow;
mod doc_value_block;
#[cfg(feature = "jitexpr")]
pub(crate) mod jitexpr_value_source;
mod value_source_registry;

#[cfg(test)]
pub(crate) mod tests;

use std::borrow::Borrow;
use std::io;

pub use clear_on_borrow::ClearOnBorrow;
use columnar::{
    Cardinality, Column, ColumnType, ColumnValues, Dictionary, DictionaryEncodedStrColumn, RowId,
};
use common::StrictlySortedU32Slice;
pub use doc_value_block::DocValueBlock;
pub(crate) use doc_value_block::DocValues;
#[cfg(feature = "jitexpr")]
pub use jitexpr_value_source::JitExprValueSourceProvider;
pub use value_source_registry::{ValueSourceProvider, ValueSourceRegistry};

use crate::DocId;

/// Buffers a [`ValueSource`] loads its values into, reused across blocks to avoid allocations.
///
/// A source is free to use a buffer it does not return as scratch.
#[derive(Clone, Debug, Default)]
pub struct ValueSourceBuffers {
    /// The values, in their monotonic `u64` representation.
    pub values: ClearOnBorrow<u64>,
    /// The doc of each value. Not needed for a full block.
    pub doc_ids: ClearOnBorrow<DocId>,
    /// Scratch buffer, to translate doc ids into the row ids of their values.
    pub row_ids: ClearOnBorrow<RowId>,
}

/// The values of a block of docs without their docs, returned by [`ValueSource::load_values`] and
/// [`ValueSource::load_distinct_values`].
#[derive(Debug)]
pub struct LoadedValues<'a> {
    /// The values of the docs, in an unspecified order.
    pub values: &'a [u64],
    /// Number of requested docs that do not have any value. 0 if the caller did not ask for it,
    /// see [`ValueSource::load_distinct_values`].
    pub num_docs_without_value: usize,
}

/// A source of values for a block of documents.
pub trait ValueSource: std::fmt::Debug {
    /// Logical type of the encoded values returned by this source.
    ///
    /// Numeric values use the corresponding monotonic `u64` mapping; string/bytes
    /// values are dictionary ordinals and IP addresses use the compact space ord.
    fn column_type(&self) -> ColumnType;

    /// Loads the values of `docs`. The returned block borrows `buffers`.
    ///
    /// Takes `&mut self` so that implementations can keep per-segment state (caches, scratch
    /// buffers) across blocks. Each source is owned by a single collector.
    fn load_block<'a>(
        &mut self,
        docs: StrictlySortedU32Slice<'a>,
        buffers: &'a mut ValueSourceBuffers,
    ) -> DocValueBlock<'a>;

    /// Loads all of the values of `docs`, duplicates included, for callers that do not need to know
    /// which doc a value belongs to.
    ///
    /// The default implementation relies on `load_block`. Sources that can skip the doc ids should
    /// override it.
    fn load_values<'a>(
        &mut self,
        docs: StrictlySortedU32Slice<'a>,
        buffers: &'a mut ValueSourceBuffers,
    ) -> LoadedValues<'a> {
        self.load_block(docs, buffers).into_loaded_values()
    }

    /// Loads the values of `docs` to count docs: a value repeated within one doc is returned once.
    ///
    /// If `count_missing` is false, `num_docs_without_value` is 0. Counting the docs without a
    /// value has a cost for multivalued sources.
    fn load_distinct_values<'a>(
        &mut self,
        docs: StrictlySortedU32Slice<'a>,
        count_missing: bool,
        buffers: &'a mut ValueSourceBuffers,
    ) -> LoadedValues<'a> {
        let at_most_one_value: bool = if let Some(column) = self.as_physical_column() {
            !column.index.get_cardinality().is_multivalue()
        } else {
            // A computed source can return several values per doc.
            false
        };
        if !at_most_one_value {
            return self
                .load_block(docs, buffers)
                .into_distinct_values(count_missing);
        }
        // There is no duplicate to remove, so we do not need the doc of each value.
        let mut loaded: LoadedValues = self.load_values(docs, buffers);
        if !count_missing {
            loaded.num_docs_without_value = 0;
        }
        loaded
    }

    /// Returns the physical column, if this source is backed by one.
    fn as_physical_column(&self) -> Option<&Column<u64>> {
        None
    }

    /// Global value bounds, for fast paths that need to size or clamp something up front.
    fn bounds(&self) -> Option<(u64, u64)> {
        let column = self.as_physical_column()?;
        Some((column.min_value(), column.max_value()))
    }

    /// Returns the physical text column, if this source is backed by one.
    ///
    /// For the paths that need the full sstable dictionary (regex search, streaming all of the
    /// terms) rather than resolving ords. `Some` implies that `term_dictionary()` is `Some` and
    /// that its ords are sorted with the terms.
    fn as_physical_str_column(&self) -> Option<&DictionaryEncodedStrColumn> {
        None
    }

    /// Dictionary resolving the term ords returned by `load_block`, for `Str` sources.
    ///
    /// Contract: every `Str` source must return `Some`, even if it has no values (it then returns
    /// an empty dictionary). Non-`Str` sources return `None`.
    ///
    /// Contract: the ords returned by earlier `load_block` calls remain valid. The dictionary
    /// may grow as more blocks are loaded.
    fn term_dictionary(&self) -> Option<&dyn ValueSourceDictionary> {
        None
    }
}

/// Maps term ords of a `Str` [`ValueSource`] back into terms.
///
/// For regular dictionary encoded columns, these term ords is the position
/// of the term in the list of lexicographically sorted terms, and the dictionary itself
/// is implemented using a sstable.
///
/// For more dynamic ValueSource, the mapping from term is typically built dynamically.
pub trait ValueSourceDictionary {
    /// Number of terms in the dictionary. Valid ords are `0..num_terms()`.
    /// For dynamic columns, this number can vary with the number of encounterred
    /// terms.
    fn num_terms(&self) -> u64;

    /// Calls `callback` with the term associated with each ord, in the order of `sorted_ords`.
    ///
    /// Precondition: `sorted_ords` is sorted in ascending order.
    ///
    /// Returns false if an ord was not found in the dictionary.
    fn sorted_ords_to_term_cb(
        &self,
        sorted_ords: &[u64],
        callback: &mut dyn FnMut(&[u8]),
    ) -> io::Result<bool>;
}

impl ValueSourceDictionary for Dictionary {
    fn num_terms(&self) -> u64 {
        Dictionary::num_terms(self) as u64
    }

    fn sorted_ords_to_term_cb(
        &self,
        sorted_ords: &[u64],
        callback: &mut dyn FnMut(&[u8]),
    ) -> io::Result<bool> {
        Dictionary::sorted_ords_to_term_cb(self, sorted_ords, callback)
    }
}

// Lenient columns have erased their logical type; the tuple retains it alongside the values.
//
// WARNING! This does not work as expected for ColumnType Str (because we lack the dictionary)
impl<ColumnRef: Borrow<Column<u64>> + std::fmt::Debug> ValueSource for (ColumnRef, ColumnType) {
    #[inline]
    fn column_type(&self) -> ColumnType {
        self.1
    }

    #[inline]
    fn load_block<'a>(
        &mut self,
        docs: StrictlySortedU32Slice<'a>,
        buffers: &'a mut ValueSourceBuffers,
    ) -> DocValueBlock<'a> {
        let column = self.0.borrow();
        let cardinality: Cardinality = column.index.get_cardinality();
        if cardinality.is_full() {
            let values: &'a mut Vec<u64> =
                load_full_column_values(docs, &*column.values, &mut buffers.values);
            return DocValueBlock::Full { docs, values };
        }
        let doc_ids: &'a mut Vec<DocId> = buffers.doc_ids.borrow_cleared();
        let row_ids: &'a mut Vec<RowId> = buffers.row_ids.borrow_cleared();
        column.row_ids_for_docs(docs, doc_ids, row_ids);
        let values: &'a mut Vec<u64> = buffers.values.borrow_uncleared(row_ids.len());
        column.values.get_vals(row_ids, values);
        if cardinality.is_multivalue() {
            DocValueBlock::Multivalued {
                requested_docs: docs,
                docs: doc_ids,
                values,
            }
        } else {
            DocValueBlock::Optional {
                requested_docs: docs,
                docs: doc_ids,
                values,
            }
        }
    }

    // Always inlined in `load_distinct_values`: a nested `terms` gets blocks of one or two docs, so
    // an additional call per block is measurable.
    #[inline(always)]
    fn load_values<'a>(
        &mut self,
        docs: StrictlySortedU32Slice<'a>,
        buffers: &'a mut ValueSourceBuffers,
    ) -> LoadedValues<'a> {
        let column = self.0.borrow();
        if column.index.get_cardinality().is_full() {
            return LoadedValues {
                values: load_full_column_values(docs, &*column.values, &mut buffers.values),
                num_docs_without_value: 0,
            };
        }
        let row_ids: &'a mut Vec<RowId> = buffers.row_ids.borrow_cleared();
        let num_docs_with_value: usize = column.index.append_rowids(docs, row_ids);
        let values: &'a mut Vec<u64> = buffers.values.borrow_uncleared(row_ids.len());
        column.values.get_vals(row_ids, values);
        LoadedValues {
            values,
            num_docs_without_value: docs.len() - num_docs_with_value,
        }
    }

    #[inline]
    fn as_physical_column(&self) -> Option<&Column<u64>> {
        Some(self.0.borrow())
    }
}

// A physical text column: the values are the term ords of its dictionary.
impl ValueSource for DictionaryEncodedStrColumn {
    #[inline]
    fn column_type(&self) -> ColumnType {
        ColumnType::Str
    }

    #[inline]
    fn load_block<'a>(
        &mut self,
        docs: StrictlySortedU32Slice<'a>,
        buffers: &'a mut ValueSourceBuffers,
    ) -> DocValueBlock<'a> {
        (self.ords(), ColumnType::Str).load_block(docs, buffers)
    }

    #[inline(always)]
    fn load_values<'a>(
        &mut self,
        docs: StrictlySortedU32Slice<'a>,
        buffers: &'a mut ValueSourceBuffers,
    ) -> LoadedValues<'a> {
        (self.ords(), ColumnType::Str).load_values(docs, buffers)
    }

    #[inline]
    fn as_physical_column(&self) -> Option<&Column<u64>> {
        Some(self.ords())
    }

    fn as_physical_str_column(&self) -> Option<&DictionaryEncodedStrColumn> {
        Some(self)
    }

    fn term_dictionary(&self) -> Option<&dyn ValueSourceDictionary> {
        Some(self.dictionary())
    }
}

/// Loads the value of each doc into `buffer`, and returns them: `values[i]` is the value of
/// `docs[i]`.
///
/// Precondition: `column_values` belongs to a full column, so that doc ids are also row ids.
#[inline]
pub(crate) fn load_full_column_values<'a>(
    docs: StrictlySortedU32Slice<'_>,
    column_values: &dyn ColumnValues<u64>,
    buffer: &'a mut ClearOnBorrow<u64>,
) -> &'a mut Vec<u64> {
    let values: &'a mut Vec<u64> = buffer.borrow_uncleared(docs.len());
    // When the docs form a contiguous ascending run we can fetch the values as a single range.
    // This lets codecs (e.g. bitpacked) bulk-decode the slice instead of gathering value-by-value.
    if is_contiguous(docs) {
        column_values.get_range(docs[0] as u64, values);
    } else {
        column_values.get_vals(&docs, values);
    }
    values
}

/// Returns true if `docs` is a contiguous ascending run `[d, d + 1, ..., d + n - 1]`.
#[inline]
fn is_contiguous(docs: StrictlySortedU32Slice<'_>) -> bool {
    let (Some(&first), Some(&last)) = (docs.first(), docs.last()) else {
        return false;
    };
    (last - first) as usize + 1 == docs.len()
}
