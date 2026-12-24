//! The value sources of a jitexpr expression on a segment.

use std::io;

use columnar::{Cardinality, Column, ColumnIndex, ColumnType, MonotonicallyMappableToU64, RowId};
use common::VersatileBuffer;
use jitexpr::compile::CompiledFnCtx;
use jitexpr::types::{VarType, VariableValue};

use super::dynamic_term_dictionary::DynamicTermDictionary;
use super::input_column::{DictionaryEncodedValues, InputColumn};
use crate::aggregation::f64_from_fastfield_u64;
use crate::aggregation::value_source::{
    coerce_to_f64, DeferredSingleDictStr, ValueSource, ValueSourceDictionary,
};
use crate::DocId;

/// Maximum input dictionary size eligible for per-term-ord memoization of general results
/// ([`TermOrdResults`]).
const TERM_ORD_RESULTS_MAX_NUM_TERMS: usize = 5_000_000;
/// Maximum input dictionary size eligible for 2-bit per-term-ord memoization of `Bool` results
/// (e.g. `JitExprPredicate` filters). At 2 bits per ordinal, 100M terms take at most 25 MiB when
/// every page is touched.
const BOOL_TERM_ORD_RESULTS_MAX_NUM_TERMS: usize = 100_000_000;
/// Number of distinct evaluated input ordinals after which `PerTermOrd` switches from single-ord
/// decoding to eager whole-SSTable-block evaluation. Keeps selective queries lazy while ensuring
/// broad scans decompress each Zstd SSTable block at most once without a string cache.
const EAGER_BLOCK_EVAL_THRESHOLD: usize = 16;
/// Byte size of each lazily allocated [`TermOrdResults`] page.
const MEMO_PAGE_SIZE: usize = 4_096;
/// Number of [`MemoSlot`]s per page.
const MEMO_PAGE_ELEMS: usize = MEMO_PAGE_SIZE / std::mem::size_of::<MemoSlot>();
/// Number of 2-bit `Bool` memo slots per 4 KiB page.
const BOOL_MEMO_PAGE_ELEMS: usize = MEMO_PAGE_SIZE * 4;
// Keep `/` and `%` compiling to bit-shift and mask.
const _: () = assert!(MEMO_PAGE_ELEMS.is_power_of_two());
const _: () = assert!(BOOL_MEMO_PAGE_ELEMS.is_power_of_two());

/// The value source of a jitexpr expression on a segment.
///
/// Each input takes the first value of the doc. A doc without a value for an input gets null for
/// that input. The expression is logically evaluated once per doc, and a null result means that
/// the doc has no value. A doc therefore has at most one value.
///
/// Why the first value only: using all of the values of multivalued inputs would require
/// evaluating the cartesian product of the values of the inputs, which explodes with several
/// multivalued inputs.
///
/// Values use the monotonic `u64` mapping of fast fields. `Str` results are interned in a
/// [`DynamicTermDictionary`] owned by the source: their values are term ords in first-seen order.
/// Single-text-input expressions with small dictionaries are memoized per input term ord
/// ([`TermOrdResults`]).
pub(crate) struct JitExprValueSource {
    compiled_fn: CompiledFnCtx,
    /// The column type of the result type of `compiled_fn`.
    column_type: ColumnType,
    /// Invariant: `inputs[i]` is bound to `compiled_fn.inputs()[i]`, and has the same type.
    inputs: Vec<InputColumn>,
    /// Interns the `Str` results.
    term_dictionary: DynamicTermDictionary,
    /// Reusable allocation for the arguments of `compiled_fn`, lent as a `Vec<VariableValue>` for
    /// each block.
    args: VersatileBuffer<VariableValue<'static>>,
    evaluation: Evaluation,
}

/// How `compiled_fn` is evaluated on a segment.
enum Evaluation {
    /// Evaluates `compiled_fn` once per document (multi-input, non-`Str`, or large dictionaries).
    PerDoc,
    /// Evaluates `compiled_fn` at most once per distinct input `Str` term ord and reuses the
    /// encoded result across documents.
    PerTermOrd(TermOrdResults),
}

/// Per-term-ord memo of encoded results for a deterministic single-text-input expression.
///
/// Evaluated on first encounter of each term ord, preserving first-seen `Str` interning order.
/// Uses lazily allocated 4 KiB pages (`MEMO_PAGE_ELEMS` slots) so selective queries on large
/// dictionaries only allocate touched pages; null inputs use `no_value` (e.g. for `IS_NULL`).
#[derive(Clone, Copy, Default)]
enum MemoSlot {
    #[default]
    Unknown,
    Value(Option<u64>),
}

#[inline]
fn encode_bool_slot(value: Option<u64>) -> u8 {
    match value {
        None => 0b01,
        Some(0) => 0b10,
        Some(1) => 0b11,
        Some(other) => unreachable!("invalid Bool encoding: {other}"),
    }
}

#[inline]
fn decode_bool_slot(bits: u8) -> MemoSlot {
    match bits {
        0b00 => MemoSlot::Unknown,
        0b01 => MemoSlot::Value(None),
        0b10 => MemoSlot::Value(Some(0)),
        0b11 => MemoSlot::Value(Some(1)),
        _ => unreachable!(),
    }
}

enum TermOrdStorage {
    /// 16-byte [`MemoSlot`] per ordinal, lazily allocated in 4 KiB pages (`MEMO_PAGE_ELEMS`).
    General(Box<[Option<Box<[MemoSlot; MEMO_PAGE_ELEMS]>>]>),
    /// 2-bit slot per ordinal (`00`=Unknown, `01`=None, `10`=false, `11`=true), lazily allocated
    /// in 4 KiB pages (`BOOL_MEMO_PAGE_ELEMS` = 16,384 ordinals per page).
    Bool(Box<[Option<Box<[u8; MEMO_PAGE_SIZE]>>]>),
}

struct TermOrdResults {
    /// Directory of lazily allocated 4 KiB pages.
    storage: TermOrdStorage,
    /// Cached result for null inputs.
    no_value: MemoSlot,
    /// Number of distinct non-null input ordinals evaluated so far.
    num_evaluated: usize,
}

impl TermOrdResults {
    fn new(column_type: ColumnType, num_terms: usize) -> TermOrdResults {
        let storage = if column_type == ColumnType::Bool {
            TermOrdStorage::Bool(
                vec![None; num_terms.div_ceil(BOOL_MEMO_PAGE_ELEMS)].into_boxed_slice(),
            )
        } else {
            TermOrdStorage::General(
                vec![None; num_terms.div_ceil(MEMO_PAGE_ELEMS)].into_boxed_slice(),
            )
        };
        TermOrdResults {
            storage,
            no_value: MemoSlot::Unknown,
            num_evaluated: 0,
        }
    }

    #[inline]
    fn get_ord(&self, term_ord: u64) -> MemoSlot {
        let idx = term_ord as usize;
        match &self.storage {
            TermOrdStorage::General(pages) => pages[idx / MEMO_PAGE_ELEMS]
                .as_deref()
                .map_or(MemoSlot::Unknown, |page| page[idx % MEMO_PAGE_ELEMS]),
            TermOrdStorage::Bool(pages) => {
                let Some(page) = pages[idx / BOOL_MEMO_PAGE_ELEMS].as_deref() else {
                    return MemoSlot::Unknown;
                };
                let in_page = idx % BOOL_MEMO_PAGE_ELEMS;
                let bits = (page[in_page >> 2] >> ((in_page & 3) << 1)) & 0b11;
                decode_bool_slot(bits)
            }
        }
    }

    #[inline]
    fn is_unknown(&self, term_ord: u64) -> bool {
        matches!(self.get_ord(term_ord), MemoSlot::Unknown)
    }

    #[inline]
    fn get(&self, input_value: Option<u64>) -> MemoSlot {
        match input_value {
            Some(ord) => self.get_ord(ord),
            None => self.no_value,
        }
    }

    #[inline]
    fn set(&mut self, input_value: Option<u64>, value: Option<u64>) {
        let Some(ord) = input_value else {
            self.no_value = MemoSlot::Value(value);
            return;
        };
        let idx = ord as usize;
        let was_unknown = match &mut self.storage {
            TermOrdStorage::General(pages) => {
                let page = pages[idx / MEMO_PAGE_ELEMS]
                    .get_or_insert_with(|| Box::new([MemoSlot::Unknown; MEMO_PAGE_ELEMS]));
                let slot = &mut page[idx % MEMO_PAGE_ELEMS];
                let unknown = matches!(*slot, MemoSlot::Unknown);
                *slot = MemoSlot::Value(value);
                unknown
            }
            TermOrdStorage::Bool(pages) => {
                let page = pages[idx / BOOL_MEMO_PAGE_ELEMS]
                    .get_or_insert_with(|| Box::new([0u8; MEMO_PAGE_SIZE]));
                let in_page = idx % BOOL_MEMO_PAGE_ELEMS;
                let byte = &mut page[in_page >> 2];
                let shift = (in_page & 3) << 1;
                let unknown = ((*byte >> shift) & 0b11) == 0;
                *byte = (*byte & !(0b11 << shift)) | (encode_bool_slot(value) << shift);
                unknown
            }
        };
        if was_unknown {
            self.num_evaluated += 1;
        }
    }

    /// Returns the memoized result for `input_value`, computing it with `eval` on first access.
    #[inline]
    fn get_or_eval(
        &mut self,
        input_value: Option<u64>,
        eval: impl FnOnce() -> Option<u64>,
    ) -> Option<u64> {
        if let MemoSlot::Value(val) = self.get(input_value) {
            return val;
        }
        let val = eval();
        self.set(input_value, val);
        val
    }

    fn clear(&mut self) {
        match &mut self.storage {
            TermOrdStorage::General(pages) => {
                for page in pages.iter_mut().flatten() {
                    page.fill(MemoSlot::Unknown);
                }
            }
            TermOrdStorage::Bool(pages) => {
                for page in pages.iter_mut().flatten() {
                    page.fill(0);
                }
            }
        }
        self.no_value = MemoSlot::Unknown;
        self.num_evaluated = 0;
    }

    #[cfg(test)]
    fn num_pages(&self) -> usize {
        match &self.storage {
            TermOrdStorage::General(pages) => pages.len(),
            TermOrdStorage::Bool(pages) => pages.len(),
        }
    }

    #[cfg(test)]
    fn num_allocated_pages(&self) -> usize {
        match &self.storage {
            TermOrdStorage::General(pages) => pages.iter().filter(|p| p.is_some()).count(),
            TermOrdStorage::Bool(pages) => pages.iter().filter(|p| p.is_some()).count(),
        }
    }
}

/// Evaluates a single-input `compiled_fn` on `value` and encodes its result.
///
/// # Safety
///
/// `compiled_fn` must take a single input whose type matches `value`.
#[inline]
unsafe fn eval_single_value(
    compiled_fn: &mut CompiledFnCtx,
    args: &mut VersatileBuffer<VariableValue<'static>>,
    term_dictionary: &mut DynamicTermDictionary,
    value: VariableValue<'_>,
) -> Option<u64> {
    let result_type: VarType = compiled_fn.result_type();
    let mut args = args.borrow::<VariableValue>();
    args.push(value);
    // SAFETY: guaranteed by the caller.
    let result: VariableValue = unsafe { compiled_fn.call(&args) };
    // SAFETY: `result` has `compiled_fn.result_type()`.
    unsafe { encode_result(result, result_type, term_dictionary) }
}

/// Returns the single dictionary-encoded text input of a `PerTermOrd` evaluation.
///
/// Panics if `inputs` is not a single dictionary-encoded text input: `select_evaluation` only
/// selects `PerTermOrd` for those.
fn expect_dictionary_encoded(inputs: &mut [InputColumn]) -> &mut DictionaryEncodedValues {
    match inputs {
        [input] => input
            .as_dictionary_encoded_mut()
            .expect("`PerTermOrd` requires a dictionary-encoded text input"),
        _ => panic!("`PerTermOrd` requires a single input"),
    }
}

fn select_evaluation(
    inputs: &[InputColumn],
    column_type: ColumnType,
    max_num_terms: usize,
) -> Evaluation {
    match inputs {
        [input] => match input.as_dictionary_encoded() {
            Some(values) if values.num_terms() <= max_num_terms => {
                Evaluation::PerTermOrd(TermOrdResults::new(column_type, values.num_terms()))
            }
            // Not a dictionary-encoded text input, or a large dictionary.
            _ => Evaluation::PerDoc,
        },
        _ => Evaluation::PerDoc,
    }
}

impl JitExprValueSource {
    /// Precondition: `column_type` is the column type of the result type of `compiled_fn`.
    ///
    /// Panics if `inputs` do not match the inputs of `compiled_fn`.
    pub(super) fn new(
        compiled_fn: CompiledFnCtx,
        column_type: ColumnType,
        inputs: Vec<InputColumn>,
    ) -> JitExprValueSource {
        // Evaluating the function with inputs of the wrong type is undefined behavior.
        assert_eq!(compiled_fn.inputs().len(), inputs.len());
        for (compiled_input, input) in compiled_fn.inputs().iter().zip(&inputs) {
            assert_eq!(compiled_input.r#type, input.var_type());
        }
        let num_inputs = inputs.len();
        let max_num_terms = if column_type == ColumnType::Bool {
            BOOL_TERM_ORD_RESULTS_MAX_NUM_TERMS
        } else {
            TERM_ORD_RESULTS_MAX_NUM_TERMS
        };
        let evaluation = select_evaluation(&inputs, column_type, max_num_terms);
        JitExprValueSource {
            compiled_fn,
            column_type,
            inputs,
            term_dictionary: DynamicTermDictionary::default(),
            args: VersatileBuffer::with_capacity(num_inputs),
            evaluation,
        }
    }

    /// Evaluates the expression on `doc`, without going through `load_block`.
    ///
    /// Returns the value in the monotonic `u64` mapping (e.g. `true` is 1), or `None` if the
    /// result is null.
    ///
    /// Panics if a text column is corrupted, or if a plain-encoded column cannot be read.
    pub(crate) fn eval_single_doc(&mut self, doc: DocId) -> Option<u64> {
        let JitExprValueSource {
            compiled_fn,
            inputs,
            term_dictionary,
            args,
            evaluation,
            ..
        } = self;
        match evaluation {
            Evaluation::PerTermOrd(results) => {
                let input = expect_dictionary_encoded(inputs);
                let term_ord = input.first_value(doc);
                if let MemoSlot::Value(val) = results.get(term_ord) {
                    return val;
                }
                if results.num_evaluated >= EAGER_BLOCK_EVAL_THRESHOLD {
                    if let Some(ord) = term_ord {
                        // Amortize Zstd SSTable block decompression across every term in the block
                        // directly into `TermOrdResults`, avoiding string-cache thrashing on large
                        // dictionaries.
                        input.for_each_term_in_block(ord, |block_ord, term_str| {
                            if results.is_unknown(block_ord) {
                                let val = unsafe {
                                    eval_single_value(
                                        compiled_fn,
                                        args,
                                        term_dictionary,
                                        VariableValue::from(term_str),
                                    )
                                };
                                results.set(Some(block_ord), val);
                            }
                        });
                        let MemoSlot::Value(val) = results.get(Some(ord)) else {
                            unreachable!("block containing `ord` must have populated `ord`");
                        };
                        return val;
                    }
                }
                results.get_or_eval(term_ord, || {
                    let value = input.decode_single_str(term_ord);
                    // SAFETY: `PerTermOrd` is only selected for a single `Str` input (see `new`).
                    unsafe { eval_single_value(compiled_fn, args, term_dictionary, value) }
                })
            }
            Evaluation::PerDoc => {
                let result_type: VarType = compiled_fn.result_type();
                let mut args = args.borrow::<VariableValue>();
                // Each input is borrowed once: the values can borrow their input.
                for input in inputs.iter_mut() {
                    args.push(input.value_for_doc(doc));
                }
                // SAFETY: `args` follow the compiled inputs, with their types (see `new`). The
                // strings are borrowed from `inputs`, which are not modified during the call.
                let result: VariableValue = unsafe { compiled_fn.call(&args) };
                // SAFETY: `result` has the result type of the compiled function.
                unsafe { encode_result(result, result_type, term_dictionary) }
            }
        }
    }

    /// Returns the variable name and the column index of each input.
    pub(crate) fn input_column_indexes(&self) -> impl Iterator<Item = (&str, &ColumnIndex)> {
        self.compiled_fn
            .inputs()
            .iter()
            .zip(&self.inputs)
            .map(|(compiled_input, input)| {
                (compiled_input.variable_name.as_ref(), input.column_index())
            })
    }
}

impl std::fmt::Debug for JitExprValueSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("JitExprValueSource")
            .field("column_type", &self.column_type)
            .field("num_inputs", &self.inputs.len())
            .finish()
    }
}

impl ValueSource for JitExprValueSource {
    fn column_type(&self) -> ColumnType {
        self.column_type
    }

    fn load_block(
        &mut self,
        docs: &[DocId],
        values: &mut Vec<u64>,
        docids: &mut Vec<DocId>,
        _row_ids: &mut Vec<RowId>,
    ) -> Cardinality {
        values.clear();
        docids.clear();
        let JitExprValueSource {
            compiled_fn,
            inputs,
            term_dictionary,
            args,
            evaluation,
            ..
        } = self;
        match evaluation {
            Evaluation::PerTermOrd(results) => {
                let input = expect_dictionary_encoded(inputs);
                if results.num_evaluated >= EAGER_BLOCK_EVAL_THRESHOLD {
                    if input.collect_missing_block_ords(docs, |ord| results.is_unknown(ord)) {
                        input.for_each_term_in_collected_blocks(|block_ord, term_str| {
                            if results.is_unknown(block_ord) {
                                let val = unsafe {
                                    eval_single_value(
                                        compiled_fn,
                                        args,
                                        term_dictionary,
                                        VariableValue::from(term_str),
                                    )
                                };
                                results.set(Some(block_ord), val);
                            }
                        });
                    }
                    for (&doc, &term_ord) in docs.iter().zip(input.first_values()) {
                        let value_opt = results.get_or_eval(term_ord, || {
                            let value = input.get_decoded_str(term_ord);
                            unsafe { eval_single_value(compiled_fn, args, term_dictionary, value) }
                        });
                        if let Some(value) = value_opt {
                            values.push(value);
                            docids.push(doc);
                        }
                    }
                } else {
                    input.load_block_ords(docs, |ord| results.is_unknown(ord));
                    for (&doc, &term_ord) in docs.iter().zip(input.first_values()) {
                        let value_opt = results.get_or_eval(term_ord, || {
                            let value = input.get_decoded_str(term_ord);
                            // SAFETY: `PerTermOrd` is only selected for a single `Str` input.
                            unsafe { eval_single_value(compiled_fn, args, term_dictionary, value) }
                        });
                        if let Some(value) = value_opt {
                            values.push(value);
                            docids.push(doc);
                        }
                    }
                }
            }
            Evaluation::PerDoc => {
                for input in inputs.iter_mut() {
                    input.load_block(docs);
                }
                let result_type: VarType = compiled_fn.result_type();
                let mut args = args.borrow::<VariableValue>();
                for (doc_pos, &doc) in docs.iter().enumerate() {
                    args.clear();
                    for input in inputs.iter() {
                        args.push(input.value(doc_pos));
                    }
                    // SAFETY: `args` follow the compiled inputs, with their types (see `new`). The
                    // strings are borrowed from `inputs`, which are not modified during the call.
                    let result: VariableValue = unsafe { compiled_fn.call(&args) };
                    // SAFETY: `result` has the result type of the compiled function.
                    let value_opt: Option<u64> =
                        unsafe { encode_result(result, result_type, term_dictionary) };
                    if let Some(value) = value_opt {
                        values.push(value);
                        docids.push(doc);
                    }
                }
            }
        }
        if values.len() == docs.len() {
            // Each doc has exactly one value, in the order of `docs`.
            Cardinality::Full
        } else {
            Cardinality::Optional
        }
    }

    fn to_f64(mut self: Box<Self>) -> Box<dyn ValueSource> {
        if !matches!(self.column_type, ColumnType::U64 | ColumnType::I64) {
            return self;
        }
        // The expression wrapped in a coercion to `f64`, compiled once per compiled function.
        let coerced_fn = match self.compiled_fn.compiled_fn().coerce_result_to_f64() {
            Ok(coerced_fn) => coerced_fn,
            // Should not happen for an `i64` / `u64` result. We still have a correct (slower)
            // fallback: converting the values after evaluation.
            Err(_) => return coerce_to_f64(self),
        };
        // The coerced function has the same inputs: `self.inputs` stay bound to it.
        debug_assert!(coerced_fn.inputs() == self.compiled_fn.inputs());
        self.compiled_fn = coerced_fn.context();
        self.column_type = ColumnType::F64;
        // Memoized results are encoded for the previous result type.
        match &mut self.evaluation {
            Evaluation::PerTermOrd(results) => results.clear(),
            Evaluation::PerDoc => {}
        }
        self
    }

    fn term_dictionary(&self) -> Option<&dyn ValueSourceDictionary> {
        if self.column_type != ColumnType::Str {
            return None;
        }
        Some(&self.term_dictionary)
    }

    fn supports_deferred_single_dict_str(&self) -> bool {
        self.column_type == ColumnType::Str
            && matches!(self.inputs.as_slice(), [input] if input.as_dictionary_encoded().is_some())
    }

    fn as_deferred_single_dict_str(&mut self) -> Option<&mut dyn DeferredSingleDictStr> {
        if self.supports_deferred_single_dict_str() {
            Some(self)
        } else {
            None
        }
    }
}

impl DeferredSingleDictStr for JitExprValueSource {
    fn input_column(&self) -> &Column<u64> {
        self.inputs[0]
            .as_dictionary_encoded()
            .expect("`DeferredSingleDictStr` requires a single dictionary-encoded text input")
            .term_ords_column()
    }

    fn input_num_terms(&self) -> u64 {
        self.inputs[0]
            .as_dictionary_encoded()
            .expect("`DeferredSingleDictStr` requires a single dictionary-encoded text input")
            .num_terms() as u64
    }

    fn eval_sorted_input_ords(
        &mut self,
        sorted_input_ords: &[u64],
        cb: &mut dyn FnMut(u64, Option<&str>),
    ) -> io::Result<()> {
        debug_assert_eq!(self.column_type, ColumnType::Str);
        let JitExprValueSource {
            compiled_fn,
            inputs,
            ..
        } = self;
        let input = inputs[0]
            .as_dictionary_encoded()
            .expect("`DeferredSingleDictStr` requires a single dictionary-encoded text input");
        input.for_each_sorted_ord(sorted_input_ords, |ord, term_str| {
            let arg = [VariableValue::from(term_str)];
            // SAFETY: `supports_deferred_single_dict_str` guarantees a single `Str` input and a
            // `Str` output. `term_str` stays live for the duration of `call` and `cb`.
            let result = unsafe { compiled_fn.call(&arg) };
            let out_str = unsafe { result.as_str() };
            cb(ord, out_str);
        })
    }

    fn eval_null_input(&mut self, cb: &mut dyn FnMut(Option<&str>)) {
        debug_assert_eq!(self.column_type, ColumnType::Str);
        let arg = [VariableValue::none()];
        // SAFETY: `supports_deferred_single_dict_str` guarantees a single `Str` input and a `Str`
        // output.
        let result = unsafe { self.compiled_fn.call(&arg) };
        let out_str = unsafe { result.as_str() };
        cb(out_str);
    }
}

/// A source with the same value for all of the docs.
#[derive(Debug)]
pub(crate) struct ConstantValueSource {
    column_type: ColumnType,
    /// In the monotonic `u64` mapping. For `Str`, the term ord of the only term of
    /// `term_dictionary`.
    value: u64,
    term_dictionary: DynamicTermDictionary,
}

impl ConstantValueSource {
    /// Evaluates a compiled function without any input. Returns `None` if the result is null.
    ///
    /// Precondition: `column_type` is the column type of the result type of `compiled_fn`.
    pub(super) fn evaluate(
        mut compiled_fn: CompiledFnCtx,
        column_type: ColumnType,
    ) -> Option<ConstantValueSource> {
        assert!(compiled_fn.inputs().is_empty());
        let result_type: VarType = compiled_fn.result_type();
        let mut term_dictionary = DynamicTermDictionary::default();
        // SAFETY: the function has no input.
        let result: VariableValue = unsafe { compiled_fn.call(&[]) };
        // SAFETY: `result` has the result type of the compiled function.
        let value = unsafe { encode_result(result, result_type, &mut term_dictionary) }?;
        Some(ConstantValueSource {
            column_type,
            value,
            term_dictionary,
        })
    }

    /// Returns the value of all of the docs, in the monotonic `u64` mapping.
    pub(crate) fn value(&self) -> u64 {
        self.value
    }
}

impl ValueSource for ConstantValueSource {
    fn column_type(&self) -> ColumnType {
        self.column_type
    }

    fn load_block(
        &mut self,
        docs: &[DocId],
        values: &mut Vec<u64>,
        _docids: &mut Vec<DocId>,
        _row_ids: &mut Vec<RowId>,
    ) -> Cardinality {
        values.clear();
        values.resize(docs.len(), self.value);
        Cardinality::Full
    }

    fn to_f64(mut self: Box<Self>) -> Box<dyn ValueSource> {
        if matches!(self.column_type, ColumnType::U64 | ColumnType::I64) {
            self.value = f64_from_fastfield_u64(self.value, self.column_type).to_u64();
            self.column_type = ColumnType::F64;
        }
        self
    }

    fn term_dictionary(&self) -> Option<&dyn ValueSourceDictionary> {
        if self.column_type != ColumnType::Str {
            return None;
        }
        Some(&self.term_dictionary)
    }
}

/// Encodes a result in the monotonic `u64` mapping. Returns `None` for a null result.
///
/// `Str` results are interned in `term_dictionary`, and encoded as their term ord.
///
/// # Safety
///
/// `result` must have the type `result_type`.
unsafe fn encode_result(
    result: VariableValue,
    result_type: VarType,
    term_dictionary: &mut DynamicTermDictionary,
) -> Option<u64> {
    // SAFETY: guaranteed by the caller.
    unsafe {
        match result_type {
            VarType::Bool => result.as_bool().map(bool::to_u64),
            VarType::I64 => result.as_i64().map(i64::to_u64),
            VarType::U64 => result.as_u64(),
            VarType::F64 => result.as_f64().map(f64::to_u64),
            VarType::Str => result
                .as_str()
                .map(|term: &str| term_dictionary.intern(term.as_bytes())),
            VarType::None => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregation::jitexpr_value_source::{
        JitExprSegmentSource, JitExprValueSourceProvider,
    };
    use crate::aggregation::ValueSourceProvider;
    use crate::schema::{Schema, FAST, STRING};
    use crate::Index;

    /// One segment: doc `i` has `number = i` and `label = labels[i]`, except for the docs of
    /// `null_docs`, which have neither.
    fn create_index(labels: &[&str], null_docs: &[usize]) -> Index {
        let mut schema_builder = Schema::builder();
        let number = schema_builder.add_u64_field("number", FAST);
        let label = schema_builder.add_text_field("label", STRING | FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        for (doc_pos, label_value) in labels.iter().enumerate() {
            if null_docs.contains(&doc_pos) {
                writer.add_document(doc!()).unwrap();
            } else {
                writer
                    .add_document(doc!(number => doc_pos as u64, label => *label_value))
                    .unwrap();
            }
        }
        writer.commit().unwrap();
        index
    }

    fn open_source(index: &Index, expression: &str) -> Box<dyn ValueSource> {
        let expression = jitexpr::ast::deserialize(expression).unwrap();
        let provider = JitExprValueSourceProvider::new(expression).unwrap();
        let searcher = index.reader().unwrap().searcher();
        provider
            .for_segment(searcher.segment_reader(0), None)
            .unwrap()
            .expect("a jitexpr field always returns a source")
    }

    /// Returns the values and docids of a block. `docids` is only filled for a non-full block.
    fn load_block(
        source: &mut dyn ValueSource,
        docs: &[DocId],
    ) -> (Cardinality, Vec<u64>, Vec<DocId>) {
        let mut values = Vec::new();
        let mut docids = Vec::new();
        let mut row_ids = Vec::new();
        let cardinality = source.load_block(docs, &mut values, &mut docids, &mut row_ids);
        if cardinality.is_full() {
            docids.clear();
        }
        (cardinality, values, docids)
    }

    fn terms(source: &dyn ValueSource, term_ords: &[u64]) -> Vec<String> {
        let mut terms = Vec::new();
        let all_found = source
            .term_dictionary()
            .unwrap()
            .sorted_ords_to_term_cb(term_ords, &mut |term| {
                terms.push(String::from_utf8(term.to_vec()).unwrap())
            })
            .unwrap();
        assert!(all_found);
        terms
    }

    #[test]
    fn test_block_cardinality() {
        let index = create_index(&["a", "b", "c", "d"], &[2]);
        let mut source = open_source(&index, "(ADD number 10u64)");
        assert_eq!(source.column_type(), ColumnType::U64);
        assert!(source.term_dictionary().is_none());

        // All of the docs have a value.
        let (cardinality, values, _) = load_block(&mut *source, &[0, 1, 3]);
        assert_eq!(cardinality, Cardinality::Full);
        assert_eq!(values, vec![10, 11, 13]);

        // Doc 2 has no value. The buffers of the previous block are cleared.
        let (cardinality, values, docids) = load_block(&mut *source, &[1, 2, 3]);
        assert_eq!(cardinality, Cardinality::Optional);
        assert_eq!(values, vec![11, 13]);
        assert_eq!(docids, vec![1, 3]);

        let (cardinality, values, docids) = load_block(&mut *source, &[2]);
        assert_eq!(cardinality, Cardinality::Optional);
        assert!(values.is_empty());
        assert!(docids.is_empty());
    }

    #[test]
    fn test_text_term_ords_are_stable_across_blocks() {
        let index = create_index(&["b", "a", "b", "c", "a"], &[]);
        let mut source = open_source(&index, "(UPPER label)");
        assert_eq!(source.column_type(), ColumnType::Str);

        let (cardinality, first_block_ords, _) = load_block(&mut *source, &[0, 1, 2]);
        assert_eq!(cardinality, Cardinality::Full);
        // Ords are assigned in first-seen order.
        assert_eq!(first_block_ords, vec![0, 1, 0]);

        let (_, second_block_ords, _) = load_block(&mut *source, &[3, 4]);
        assert_eq!(second_block_ords, vec![2, 1]);
        assert_eq!(source.term_dictionary().unwrap().num_terms(), 3);
        assert_eq!(terms(&*source, &[0, 1, 2]), vec!["B", "A", "C"]);
    }

    #[test]
    fn test_constant_source() {
        let index = create_index(&["a", "b"], &[]);
        let mut source = open_source(&index, r#"(UPPER "x")"#);
        assert_eq!(source.column_type(), ColumnType::Str);
        let (cardinality, values, _) = load_block(&mut *source, &[0, 1]);
        assert_eq!(cardinality, Cardinality::Full);
        assert_eq!(values, vec![0, 0]);
        assert_eq!(terms(&*source, &[0]), vec!["X"]);

        // A null constant is a source without any value.
        let mut source = open_source(&index, "(ADD absent 1u64)");
        let (cardinality, values, docids) = load_block(&mut *source, &[0, 1]);
        assert!(!cardinality.is_full());
        assert!(values.is_empty());
        assert!(docids.is_empty());
    }

    #[test]
    fn test_eval_single_doc_matches_load_block() {
        let index = create_index(&["a", "b", "c", "b"], &[2]);
        let searcher = index.reader().unwrap().searcher();
        let docs: Vec<DocId> = vec![0, 1, 2, 3];
        let expressions = [
            "(ADD number 10u64)",
            "(UPPER label)",
            r#"(EQ label "b")"#,
            // Null for the docs whose label does not match.
            r#"(REGEXP_EXTRACT label "(b)" 1u64)"#,
        ];
        for expression in expressions {
            let provider =
                JitExprValueSourceProvider::new(jitexpr::ast::deserialize(expression).unwrap())
                    .unwrap();
            let segment_source = provider
                .open_segment(searcher.segment_reader(0), None)
                .unwrap();
            let JitExprSegmentSource::Variable(mut source) = segment_source else {
                panic!("expected a variable source for `{expression}`");
            };
            let (cardinality, block_values, block_docids) = load_block(&mut source, &docs);
            let mut expected: Vec<Option<u64>> = vec![None; docs.len()];
            if cardinality.is_full() {
                for (doc_pos, value) in block_values.iter().enumerate() {
                    expected[doc_pos] = Some(*value);
                }
            } else {
                for (doc, value) in block_docids.iter().zip(&block_values) {
                    expected[*doc as usize] = Some(*value);
                }
            }
            // `Str` results are interned in first-seen order: the block path saw them first.
            let single_doc_values: Vec<Option<u64>> = docs
                .iter()
                .map(|&doc| source.eval_single_doc(doc))
                .collect();
            assert_eq!(single_doc_values, expected, "expression `{expression}`");
            assert_eq!(single_doc_values[2], None, "doc 2 has no value");
        }
    }

    fn open_value_source(index: &Index, expression: &str) -> JitExprValueSource {
        let provider =
            JitExprValueSourceProvider::new(jitexpr::ast::deserialize(expression).unwrap())
                .unwrap();
        let searcher = index.reader().unwrap().searcher();
        match provider
            .open_segment(searcher.segment_reader(0), None)
            .unwrap()
        {
            JitExprSegmentSource::Variable(source) => source,
            _ => panic!("expected a variable source for `{expression}`"),
        }
    }

    #[test]
    fn test_term_ord_results_is_limited_to_a_single_small_text_input() {
        let small = create_index(&["b", "a", "b", "c"], &[]);
        assert!(matches!(
            open_value_source(&small, "(UPPER label)").evaluation,
            Evaluation::PerTermOrd(_)
        ));
        // A numeric input.
        assert!(matches!(
            open_value_source(&small, "(ADD number 1u64)").evaluation,
            Evaluation::PerDoc
        ));
        // Several inputs.
        assert!(matches!(
            open_value_source(&small, r#"(IF (EQ number 1u64) label "x")"#).evaluation,
            Evaluation::PerDoc
        ));
        // At and above the dictionary size limit (`small` has 3 distinct terms: "a", "b", "c").
        let single_text = open_value_source(&small, "(UPPER label)");
        assert!(matches!(
            select_evaluation(&single_text.inputs, ColumnType::Str, 3),
            Evaluation::PerTermOrd(_)
        ));
        assert!(matches!(
            select_evaluation(&single_text.inputs, ColumnType::Str, 2),
            Evaluation::PerDoc
        ));
        assert!(matches!(
            select_evaluation(&single_text.inputs, ColumnType::Bool, 3),
            Evaluation::PerTermOrd(TermOrdResults {
                storage: TermOrdStorage::Bool(_),
                ..
            })
        ));
    }

    #[test]
    fn test_term_ord_results_matches_per_doc_evaluation() {
        let index = create_index(&["b_1", "a_2", "b_1", "c", "a_2", "b_1", "c"], &[3, 5]);
        let expressions = [
            "(UPPER label)",
            r#"(REGEXP_EXTRACT label "^([^_]+)_" 1u64)"#,
            r#"(EQ label "b_1")"#,
            "(IS_NULL label)",
            r#"(IF (EQ label "a_2") 1i64 2i64)"#,
        ];
        let blocks: [&[DocId]; 3] = [&[0, 1, 2, 3], &[4, 5, 6], &[6, 0, 3, 1]];
        for expression in expressions {
            let mut memoized = open_value_source(&index, expression);
            assert!(
                matches!(memoized.evaluation, Evaluation::PerTermOrd(_)),
                "`{expression}`"
            );
            let mut per_doc = open_value_source(&index, expression);
            per_doc.evaluation = Evaluation::PerDoc;
            for docs in blocks {
                assert_eq!(
                    load_block(&mut memoized, docs),
                    load_block(&mut per_doc, docs),
                    "`{expression}` on {docs:?}"
                );
            }
            for doc in 0..7 {
                assert_eq!(
                    memoized.eval_single_doc(doc),
                    per_doc.eval_single_doc(doc),
                    "`{expression}` on doc {doc}"
                );
            }
            if memoized.column_type == ColumnType::Str {
                // Same terms, interned in the same first-seen order.
                let num_terms = per_doc.term_dictionary.num_terms();
                assert_eq!(memoized.term_dictionary.num_terms(), num_terms);
                let all_ords: Vec<u64> = (0..num_terms).collect();
                assert_eq!(
                    terms(&memoized, &all_ords),
                    terms(&per_doc, &all_ords),
                    "`{expression}`"
                );
            }
        }
    }

    #[test]
    fn test_term_ord_results_null_input() {
        let index = create_index(&["a", "b", "a"], &[1]);
        let mut source = open_value_source(&index, "(IS_NULL label)");
        assert!(matches!(source.evaluation, Evaluation::PerTermOrd(_)));
        // Doc 1 has no label. The second block only reads memoized results.
        for _ in 0..2 {
            let (cardinality, values, _) = load_block(&mut source, &[0, 1, 2]);
            assert_eq!(cardinality, Cardinality::Full);
            assert_eq!(values, vec![0, 1, 0]);
        }
        // A null result for a null input.
        let mut source = open_value_source(&index, "(UPPER label)");
        let (cardinality, values, docids) = load_block(&mut source, &[0, 1, 2]);
        assert_eq!(cardinality, Cardinality::Optional);
        assert_eq!(values, vec![0, 0]);
        assert_eq!(docids, vec![0, 2]);
    }

    #[test]
    fn test_to_f64_after_memoized_block() {
        let index = create_index(&["a", "b", "a"], &[]);
        let mut source = open_value_source(&index, r#"(IF (EQ label "a") 1i64 2i64)"#);
        assert!(matches!(source.evaluation, Evaluation::PerTermOrd(_)));
        // Memoizes the `i64` encodings.
        let (_, values, _) = load_block(&mut source, &[0, 1, 2]);
        let decoded: Vec<i64> = values.iter().map(|value| i64::from_u64(*value)).collect();
        assert_eq!(decoded, vec![1, 2, 1]);
        let mut source = Box::new(source).to_f64();
        assert_eq!(source.column_type(), ColumnType::F64);
        let (_, values, _) = load_block(&mut *source, &[0, 1, 2]);
        let decoded: Vec<f64> = values.iter().map(|value| f64::from_u64(*value)).collect();
        assert_eq!(decoded, vec![1.0, 2.0, 1.0]);
    }

    #[test]
    fn test_term_ord_results_with_cached_term_resolver() {
        // More than `FULL_DECODE_MAX_NUM_TERMS` (1024) but <= `TERM_ORD_RESULTS_MAX_NUM_TERMS`:
        // exercises `TermResolver::Cached` together with `Evaluation::PerTermOrd`.
        let mut schema_builder = Schema::builder();
        let label = schema_builder.add_text_field("label", STRING | FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_with_num_threads(1, 50_000_000).unwrap();
        let num_terms = 1_500u32;
        for i in 0..num_terms {
            writer
                .add_document(doc!(label => format!("term_{i:04}")))
                .unwrap();
        }
        // Duplicate some terms and add a null doc.
        writer.add_document(doc!()).unwrap();
        writer.add_document(doc!(label => "term_0042")).unwrap();
        writer.commit().unwrap();
        assert_eq!(index.searchable_segment_ids().unwrap().len(), 1);

        let mut memoized = open_value_source(&index, "(UPPER label)");
        assert!(matches!(memoized.evaluation, Evaluation::PerTermOrd(_)));
        assert!(memoized.inputs[0].is_cached_terms());
        // Pages are lazily allocated: none allocated before the first non-null lookup.
        if let Evaluation::PerTermOrd(ref results) = memoized.evaluation {
            assert_eq!(results.num_allocated_pages(), 0);
        }
        let mut per_doc = open_value_source(&index, "(UPPER label)");
        per_doc.evaluation = Evaluation::PerDoc;

        let blocks: [&[DocId]; 3] = [
            &[1400, 10, 1500, 42, 10],
            &[1501, 42, 1400, 777],
            &[1500, 1501],
        ];
        for docs in blocks {
            assert_eq!(
                load_block(&mut memoized, docs),
                load_block(&mut per_doc, docs),
                "on {docs:?}"
            );
        }
        // Also exercise `eval_single_doc` on `TermResolver::Cached` (unmemoized, memoized, null).
        for doc in [500, 1400, 1500, 500] {
            assert_eq!(
                memoized.eval_single_doc(doc),
                per_doc.eval_single_doc(doc),
                "eval_single_doc on doc {doc}"
            );
        }
        let num_out = per_doc.term_dictionary.num_terms();
        let all_ords: Vec<u64> = (0..num_out).collect();
        assert_eq!(terms(&memoized, &all_ords), terms(&per_doc, &all_ords));
        // Only touched 256-slot pages (0, 1, 3, 5 out of 6) should be allocated.
        if let Evaluation::PerTermOrd(ref results) = memoized.evaluation {
            assert_eq!(results.num_allocated_pages(), 4);
            assert_eq!(results.num_pages(), 6);
        }
    }

    #[test]
    fn test_bool_term_ord_results_packed_storage_and_eager_block_eval() {
        // Direct unit test of 2-bit packed `Bool` storage across page boundaries.
        let mut results = TermOrdResults::new(ColumnType::Bool, BOOL_MEMO_PAGE_ELEMS * 2 + 7);
        assert_eq!(results.num_pages(), 3);
        assert_eq!(results.num_allocated_pages(), 0);
        let probes: [(u64, Option<u64>); 7] = [
            (0, None),
            (1, Some(0)),
            (2, Some(1)),
            (3, None),
            (BOOL_MEMO_PAGE_ELEMS as u64 - 1, Some(1)),
            (BOOL_MEMO_PAGE_ELEMS as u64, Some(0)),
            ((BOOL_MEMO_PAGE_ELEMS * 2 + 6) as u64, Some(1)),
        ];
        for &(ord, val) in &probes {
            assert!(results.is_unknown(ord));
            results.set(Some(ord), val);
            assert!(!results.is_unknown(ord));
        }
        assert_eq!(results.num_evaluated, probes.len());
        assert_eq!(results.num_allocated_pages(), 3);
        for &(ord, expected) in &probes {
            assert!(matches!(results.get(Some(ord)), MemoSlot::Value(v) if v == expected));
        }
        results.clear();
        assert_eq!(results.num_evaluated, 0);
        for &(ord, _) in &probes {
            assert!(results.is_unknown(ord));
        }

        // End-to-end `eval_single_doc` over a >1024-term cached dictionary past
        // `EAGER_BLOCK_EVAL_THRESHOLD` (matching `JitExprPredicate`'s hot path).
        let mut schema_builder = Schema::builder();
        let label = schema_builder.add_text_field("label", STRING | FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_with_num_threads(1, 50_000_000).unwrap();
        for i in 0..1_500u32 {
            let val = if i % 3 == 0 {
                format!("https://a.com/v1/ep{i}")
            } else {
                format!("plain-{i}")
            };
            writer.add_document(doc!(label => val)).unwrap();
        }
        writer.add_document(doc!()).unwrap();
        writer.commit().unwrap();

        let expr = r#"(IS_NOT_NULL (REGEXP_EXTRACT label "https://[^/]+/v1/(ep\\d+)" 1u64))"#;
        let mut memoized = open_value_source(&index, expr);
        assert!(matches!(
            memoized.evaluation,
            Evaluation::PerTermOrd(TermOrdResults {
                storage: TermOrdStorage::Bool(_),
                ..
            })
        ));
        let mut per_doc = open_value_source(&index, expr);
        per_doc.evaluation = Evaluation::PerDoc;

        // Visit docs in scattered order so eager whole-block eval triggers after 16 misses.
        for step in 0..200u32 {
            let doc = (step * 37) % 1_501;
            assert_eq!(
                memoized.eval_single_doc(doc),
                per_doc.eval_single_doc(doc),
                "doc {doc}"
            );
        }
    }

    #[test]
    fn test_term_ord_results_output_collision_and_empty_dict() {
        // Distinct input terms collapsing to the same output string preserve first-seen ord.
        let index = create_index(&["b", "a", "A", "B", "a"], &[]);
        let mut memoized = open_value_source(&index, "(UPPER label)");
        let mut per_doc = open_value_source(&index, "(UPPER label)");
        per_doc.evaluation = Evaluation::PerDoc;
        assert_eq!(
            load_block(&mut memoized, &[0, 1, 2, 3, 4]),
            load_block(&mut per_doc, &[0, 1, 2, 3, 4])
        );
        assert_eq!(terms(&memoized, &[0, 1]), vec!["B", "A"]);

        // Empty text column (`num_terms == 0`): pages slice is empty and null slot works.
        let empty_index = create_index(&["x", "y"], &[0, 1]);
        let mut source = open_value_source(&empty_index, "(IS_NULL label)");
        assert!(matches!(source.evaluation, Evaluation::PerTermOrd(_)));
        let (cardinality, values, _) = load_block(&mut source, &[0, 1]);
        assert_eq!(cardinality, Cardinality::Full);
        assert_eq!(values, vec![1, 1]);
        if let Evaluation::PerTermOrd(ref results) = source.evaluation {
            assert_eq!(results.num_pages(), 0);
        }
    }

    #[test]
    fn test_to_f64() {
        let index = create_index(&["a", "b", "c"], &[1]);
        let searcher = index.reader().unwrap().searcher();
        let docs: Vec<DocId> = vec![0, 1, 2];
        for expression in ["(ADD number 10u64)", "(ADD 1i64 2i64)"] {
            let provider =
                JitExprValueSourceProvider::new(jitexpr::ast::deserialize(expression).unwrap())
                    .unwrap();
            let source: Box<dyn ValueSource> = provider
                .for_segment(searcher.segment_reader(0), None)
                .unwrap()
                .expect("a jitexpr field always returns a source");
            assert_ne!(source.column_type(), ColumnType::F64);
            let mut source = source.to_f64();
            assert_eq!(source.column_type(), ColumnType::F64, "`{expression}`");
            let (_, values, docids) = load_block(&mut *source, &docs);
            let decoded: Vec<f64> = values.iter().map(|value| f64::from_u64(*value)).collect();
            if expression == "(ADD 1i64 2i64)" {
                // A constant: all of the docs have the value.
                assert_eq!(decoded, vec![3.0, 3.0, 3.0]);
            } else {
                // Doc 1 has no `number`.
                assert_eq!(docids, vec![0, 2]);
                assert_eq!(decoded, vec![10.0, 12.0]);
            }
        }
    }
}
