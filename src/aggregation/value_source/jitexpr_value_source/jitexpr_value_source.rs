//! The value sources of a jitexpr expression on a segment.

use columnar::{ColumnIndex, ColumnType, MonotonicallyMappableToU64};
use common::{StrictlySortedU32Slice, StrictlySortedU32Vec, VersatileBuffer};
use jitexpr::ast::VariablePresenceCondition;
use jitexpr::compile::{CompiledFnCtx, TypedVariable};
use jitexpr::types::{VarType, VariableValue};

use super::dynamic_term_dictionary::DynamicTermDictionary;
use super::input_column::{DictionaryEncodedValues, InputColumn};
use crate::aggregation::value_source::{
    DocValueBlock, ValueSource, ValueSourceBuffers, ValueSourceDictionary,
};
use crate::DocId;

/// Maximum input dictionary size eligible for per-term-ord memoization ([`TermOrdResults`]).
const TERM_ORD_RESULTS_MAX_NUM_TERMS: usize = 5_000_000;
/// Byte size of each lazily allocated [`TermOrdResults`] page.
const MEMO_PAGE_SIZE: usize = 4_096;
/// Number of [`MemoSlot`]s per page.
const MEMO_PAGE_ELEMS: usize = MEMO_PAGE_SIZE / std::mem::size_of::<MemoSlot>();
// Keep `/` and `%` compiling to bit-shift and mask.
const _: () = assert!(MEMO_PAGE_ELEMS.is_power_of_two());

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
    /// Positions in `inputs` of the required inputs to pre-filter on (at most
    /// `PRESENCE_FILTER_MAX_FILL_PERCENT` filled), ordered sparsest-first.
    filter_inputs: Box<[usize]>,
    /// Two scratch buffers for the filtered doc ids of the current block: each filter step reads
    /// one and writes the other.
    present_docs: [StrictlySortedU32Vec; 2],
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

struct TermOrdResults {
    /// Directory of lazily allocated 4 KiB pages.
    pages: Box<[Option<Box<[MemoSlot; MEMO_PAGE_ELEMS]>>]>,
    /// Cached result for null inputs.
    no_value: MemoSlot,
}

impl TermOrdResults {
    fn new(num_terms: usize) -> TermOrdResults {
        TermOrdResults {
            pages: vec![None; num_terms.div_ceil(MEMO_PAGE_ELEMS)].into_boxed_slice(),
            no_value: MemoSlot::Unknown,
        }
    }

    #[inline]
    fn is_unknown(&self, term_ord: u64) -> bool {
        let idx = term_ord as usize;
        self.pages[idx / MEMO_PAGE_ELEMS]
            .as_deref()
            .is_none_or(|page| matches!(page[idx % MEMO_PAGE_ELEMS], MemoSlot::Unknown))
    }

    #[inline]
    fn get_or_create_page(&mut self, page_id: usize) -> &mut [MemoSlot; MEMO_PAGE_ELEMS] {
        self.pages[page_id].get_or_insert_with(|| Box::new([MemoSlot::Unknown; MEMO_PAGE_ELEMS]))
    }

    #[inline]
    fn get_slot_mut(&mut self, term_ord: u64) -> &mut MemoSlot {
        let idx = term_ord as usize;
        &mut self.get_or_create_page(idx / MEMO_PAGE_ELEMS)[idx % MEMO_PAGE_ELEMS]
    }

    /// Returns the memoized result for `input_value`, computing it with `eval` on first access.
    #[inline]
    fn get_or_eval(
        &mut self,
        input_value: Option<u64>,
        eval: impl FnOnce() -> Option<u64>,
    ) -> Option<u64> {
        let slot: &mut MemoSlot = match input_value {
            Some(ord) => self.get_slot_mut(ord),
            None => &mut self.no_value,
        };
        if let MemoSlot::Value(val) = *slot {
            return val;
        }
        let val = eval();
        *slot = MemoSlot::Value(val);
        val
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

fn select_evaluation(inputs: &[InputColumn], max_num_terms: usize) -> Evaluation {
    match inputs {
        [input] => match input.as_dictionary_encoded() {
            Some(values) if values.num_terms() <= max_num_terms => {
                Evaluation::PerTermOrd(TermOrdResults::new(values.num_terms()))
            }
            // Not a dictionary-encoded text input, or a large dictionary.
            _ => Evaluation::PerDoc,
        },
        _ => Evaluation::PerDoc,
    }
}

/// Maximum fill, in percent, of a required input for pre-filtering it in `load_block`.
///
/// Pre-filtering costs one more index lookup per doc. It saves the loading of the inputs and the
/// call to the compiled function for each doc without a value. Measured on 2M docs with `u64`
/// inputs: pre-filtering is faster up to 80% fill, even at 85%, and slower from 90% fill.
const PRESENCE_FILTER_MAX_FILL_PERCENT: u64 = 80;

/// Segment-level presence-filter plan produced by [`plan_presence_filter`].
///
/// Presence filtering runs in three phases:
/// 1. Query setup (`JitExprValueSourceProvider::new`): computes `required_presence` once.
/// 2. Segment open (`open_segment` -> [`plan_presence_filter`]): collapses segments with an empty
///    required input to `AlwaysNull`, or selects the required inputs to pre-filter.
/// 3. Block load (`JitExprValueSource::load_block` -> [`filter_present_docs`]): narrows each block
///    before reading input columns or calling the compiled function.
pub(super) enum SegmentPresenceFilter {
    /// A required input is empty on this segment, or the condition is `Never`. The segment
    /// collapses to `AlwaysNull`.
    AlwaysNull,
    /// Positions (`inputs[pos]`) of the required inputs filled at most
    /// `PRESENCE_FILTER_MAX_FILL_PERCENT`, ordered sparsest-first. Empty when no input needs
    /// pre-filtering.
    Filter(Box<[usize]>),
}

/// Returns whether `variable_name` is required by the top-level conjunction of `condition`
/// (ignoring disjunctions).
fn is_required_var(condition: &VariablePresenceCondition, variable_name: &str) -> bool {
    match condition {
        VariablePresenceCondition::Present(name) => name.as_ref() == variable_name,
        VariablePresenceCondition::All(conds) => {
            conds.iter().any(|c| is_required_var(c, variable_name))
        }
        _ => false,
    }
}

/// Plans block-level presence filtering for a segment from `required_presence` and its opened
/// `inputs`.
pub(super) fn plan_presence_filter(
    compiled_inputs: &[TypedVariable],
    inputs: &[InputColumn],
    required_presence: &VariablePresenceCondition,
) -> SegmentPresenceFilter {
    if *required_presence == VariablePresenceCondition::Never {
        return SegmentPresenceFilter::AlwaysNull;
    }
    let mut filter_candidates: Vec<(usize, u32)> = Vec::new();
    for (pos, compiled_input) in compiled_inputs.iter().enumerate() {
        if !is_required_var(required_presence, &compiled_input.variable_name) {
            continue;
        }
        let (num_vals, num_docs) = match inputs[pos].column_index() {
            ColumnIndex::Full => continue,
            ColumnIndex::Empty { .. } => return SegmentPresenceFilter::AlwaysNull,
            ColumnIndex::Optional(opt) => (opt.num_non_nulls(), opt.num_docs()),
            ColumnIndex::Multivalued(mv) => {
                (mv.get_start_index_column().max_value(), mv.num_docs())
            }
        };
        if num_vals == 0 {
            return SegmentPresenceFilter::AlwaysNull;
        }
        if u64::from(num_vals) * 100 <= u64::from(num_docs) * PRESENCE_FILTER_MAX_FILL_PERCENT {
            filter_candidates.push((pos, num_vals));
        }
    }
    filter_candidates.sort_by_key(|&(_, num_vals)| num_vals);
    SegmentPresenceFilter::Filter(filter_candidates.into_iter().map(|(pos, _)| pos).collect())
}

/// Appends to `out` the docs of `docs` that have a value in `column_index`.
///
/// Precondition: `out` is empty, or its last doc is lower than the first doc of `docs`. Only
/// checked in debug builds, by `StrictlySortedU32Vec::push`.
fn push_docs_with_value(
    column_index: &ColumnIndex,
    docs: StrictlySortedU32Slice<'_>,
    out: &mut StrictlySortedU32Vec,
) {
    match column_index {
        ColumnIndex::Optional(opt) => opt.for_each_rank_if_exists(docs, |doc, _| out.push(doc)),
        index => {
            for &doc in docs {
                if index.has_value(doc) {
                    out.push(doc);
                }
            }
        }
    }
}

/// Filters `docs` to documents present in every input of `filter_inputs`.
///
/// Returns `docs` directly when `filter_inputs` is empty. Otherwise returns one of the
/// `present_docs` buffers.
fn filter_present_docs<'a>(
    docs: StrictlySortedU32Slice<'a>,
    inputs: &[InputColumn],
    filter_inputs: &[usize],
    present_docs: &'a mut [StrictlySortedU32Vec; 2],
) -> StrictlySortedU32Slice<'a> {
    let Some((&head_filter_input_id, tail_filter_input_ids)) = filter_inputs.split_first() else {
        return docs;
    };
    let [mut current, mut next] = present_docs.each_mut();
    // Seed `current` from the sparsest required input.
    current.clear();
    push_docs_with_value(inputs[head_filter_input_id].column_index(), docs, current);
    // Intersect with the remaining required inputs: read `current`, write `next`, swap.
    for &input_pos in tail_filter_input_ids {
        if current.is_empty() {
            break;
        }
        next.clear();
        push_docs_with_value(
            inputs[input_pos].column_index(),
            current.as_sorted_ref(),
            next,
        );
        std::mem::swap(&mut current, &mut next);
    }
    let current: &'a StrictlySortedU32Vec = current;
    current.as_sorted_ref()
}

impl JitExprValueSource {
    /// Precondition: `column_type` matches `compiled_fn`, and every doc producing a value is
    /// present in all `filter_inputs`.
    ///
    /// Panics if `inputs` do not match the inputs of `compiled_fn`.
    pub(super) fn new(
        compiled_fn: CompiledFnCtx,
        column_type: ColumnType,
        inputs: Vec<InputColumn>,
        filter_inputs: Box<[usize]>,
    ) -> JitExprValueSource {
        // Evaluating the function with inputs of the wrong type is undefined behavior.
        assert_eq!(compiled_fn.inputs().len(), inputs.len());
        for (compiled_input, input) in compiled_fn.inputs().iter().zip(&inputs) {
            assert_eq!(compiled_input.r#type, input.var_type());
        }
        let num_inputs = inputs.len();
        let evaluation = select_evaluation(&inputs, TERM_ORD_RESULTS_MAX_NUM_TERMS);
        JitExprValueSource {
            compiled_fn,
            column_type,
            inputs,
            term_dictionary: DynamicTermDictionary::default(),
            args: VersatileBuffer::with_capacity(num_inputs),
            evaluation,
            filter_inputs,
            present_docs: Default::default(),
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

    fn load_block<'a>(
        &mut self,
        docs: StrictlySortedU32Slice<'a>,
        buffers: &'a mut ValueSourceBuffers,
    ) -> DocValueBlock<'a> {
        let values: &'a mut Vec<u64> = buffers.values.borrow_cleared();
        let doc_ids: &'a mut Vec<DocId> = buffers.doc_ids.borrow_cleared();
        let JitExprValueSource {
            compiled_fn,
            inputs,
            term_dictionary,
            args,
            evaluation,
            filter_inputs,
            present_docs,
            ..
        } = self;
        let eval_docs = filter_present_docs(docs, inputs, filter_inputs, present_docs);
        match evaluation {
            Evaluation::PerTermOrd(results) => {
                let input = expect_dictionary_encoded(inputs);
                input.load_block_ords(eval_docs, |ord| results.is_unknown(ord));
                for (&doc, &term_ord) in eval_docs.iter().zip(input.first_values()) {
                    let value_opt = results.get_or_eval(term_ord, || {
                        let value = input.get_decoded_str(term_ord);
                        // SAFETY: `PerTermOrd` is only selected for a single `Str` input.
                        unsafe { eval_single_value(compiled_fn, args, term_dictionary, value) }
                    });
                    if let Some(value) = value_opt {
                        values.push(value);
                        doc_ids.push(doc);
                    }
                }
            }
            Evaluation::PerDoc => {
                for input in inputs.iter_mut() {
                    input.load_block(eval_docs);
                }
                let result_type: VarType = compiled_fn.result_type();
                let mut args = args.borrow::<VariableValue>();
                for (doc_pos, &doc) in eval_docs.iter().enumerate() {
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
                        doc_ids.push(doc);
                    }
                }
            }
        }
        if values.len() == docs.len() {
            // Each doc has exactly one value, in the order of `docs`.
            DocValueBlock::Full { docs, values }
        } else {
            DocValueBlock::Optional {
                requested_docs: docs,
                docs: doc_ids,
                values,
            }
        }
    }

    fn term_dictionary(&self) -> Option<&dyn ValueSourceDictionary> {
        if self.column_type != ColumnType::Str {
            return None;
        }
        Some(&self.term_dictionary)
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

    fn load_block<'a>(
        &mut self,
        docs: StrictlySortedU32Slice<'a>,
        buffers: &'a mut ValueSourceBuffers,
    ) -> DocValueBlock<'a> {
        let values: &'a mut Vec<u64> = buffers.values.borrow_cleared();
        values.resize(docs.len(), self.value);
        DocValueBlock::Full { docs, values }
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
    use columnar::Cardinality;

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
        let mut buffers = ValueSourceBuffers::default();
        let block = source.load_block(StrictlySortedU32Slice::try_new(docs).unwrap(), &mut buffers);
        match block {
            DocValueBlock::Full { values, .. } => (Cardinality::Full, values.clone(), Vec::new()),
            DocValueBlock::Optional { docs, values, .. } => {
                (Cardinality::Optional, values.clone(), docs.clone())
            }
            DocValueBlock::Multivalued { docs, values, .. } => {
                (Cardinality::Multivalued, values.clone(), docs.clone())
            }
        }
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
            select_evaluation(&single_text.inputs, 3),
            Evaluation::PerTermOrd(_)
        ));
        assert!(matches!(
            select_evaluation(&single_text.inputs, 2),
            Evaluation::PerDoc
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
        let blocks: [&[DocId]; 3] = [&[0, 1, 2, 3], &[4, 5, 6], &[0, 1, 3, 6]];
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
            assert!(results.pages.iter().all(Option::is_none));
        }
        let mut per_doc = open_value_source(&index, "(UPPER label)");
        per_doc.evaluation = Evaluation::PerDoc;

        let blocks: [&[DocId]; 3] = [&[10, 42, 1400, 1500], &[42, 777, 1400, 1501], &[1500, 1501]];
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
            let allocated = results.pages.iter().filter(|p| p.is_some()).count();
            assert_eq!(allocated, 4);
            assert_eq!(results.pages.len(), 6);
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
            assert!(results.pages.is_empty());
        }
    }

    fn create_sparse_index(docs: &[(Option<u64>, Option<u64>)]) -> Index {
        let mut schema_builder = Schema::builder();
        let (a, b) = (
            schema_builder.add_u64_field("a", FAST),
            schema_builder.add_u64_field("b", FAST),
        );
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        for &(av, bv) in docs {
            let mut doc = crate::TantivyDocument::default();
            if let Some(v) = av {
                doc.add_u64(a, v);
            }
            if let Some(v) = bv {
                doc.add_u64(b, v);
            }
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();
        index
    }

    #[test]
    fn test_presence_filter_threshold_and_equivalence() {
        let sparse = create_sparse_index(&[
            (Some(1), Some(10)),
            (Some(2), None),
            (None, Some(30)),
            (None, None),
            (Some(5), Some(50)),
            (None, None),
        ]);
        let req_len = |idx: &Index, expr: &str| open_value_source(idx, expr).filter_inputs.len();
        assert_eq!(req_len(&sparse, "(ADD a b)"), 2);
        assert_eq!(req_len(&sparse, "(ADD a 1u64)"), 1);
        assert_eq!(req_len(&sparse, "(IS_NULL a)"), 0);
        assert_eq!(req_len(&sparse, "(IF (IS_NULL a) b a)"), 0);

        // Full `a` and >80%-filled Optional `a` are skipped; <=80% inputs are kept.
        let full_a = create_sparse_index(&[(Some(1), Some(10)), (Some(2), None)]);
        assert_eq!(req_len(&full_a, "(ADD a b)"), 1);
        let filled_75_a = create_sparse_index(&[
            (Some(1), Some(10)),
            (Some(2), None),
            (Some(3), None),
            (None, None),
        ]);
        assert_eq!(req_len(&filled_75_a, "(ADD a 1u64)"), 1);
        let filled_83_a = create_sparse_index(&[
            (Some(1), Some(10)),
            (Some(2), None),
            (Some(3), None),
            (Some(4), None),
            (Some(5), None),
            (None, None),
        ]);
        assert_eq!(req_len(&filled_83_a, "(ADD a 1u64)"), 0);
        assert_eq!(req_len(&filled_83_a, "(ADD a b)"), 1);

        // Filtered output matches unfiltered across full, partial, and empty blocks.
        for expr in [
            "(ADD a b)",
            "(ADD a 1u64)",
            "(IS_NULL a)",
            "(IF (IS_NULL a) b a)",
        ] {
            let mut filtered = open_value_source(&sparse, expr);
            let mut unfiltered = open_value_source(&sparse, expr);
            unfiltered.filter_inputs = Box::new([]);
            for docs in [
                &[0, 1, 2, 3, 4, 5][..],
                &[1, 2, 3],
                &[0, 4],
                &[0, 1, 3, 4],
                &[],
            ] {
                assert_eq!(
                    load_block(&mut filtered, docs),
                    load_block(&mut unfiltered, docs),
                    "`{expr}` on {docs:?}"
                );
            }
        }
        let mut src = open_value_source(&sparse, "(ADD a b)");
        assert_eq!(load_block(&mut src, &[0, 4]).0, Cardinality::Full);
        assert_eq!(load_block(&mut src, &[1, 2, 3]).0, Cardinality::Optional);
    }

    #[test]
    fn test_presence_filter_empty_and_multivalued() {
        // Empty required input collapses segment source to `AlwaysNull`.
        let empty = create_sparse_index(&[(None, Some(10)), (None, Some(20))]);
        let provider =
            JitExprValueSourceProvider::new(jitexpr::ast::deserialize("(ADD a b)").unwrap())
                .unwrap();
        let searcher = empty.reader().unwrap().searcher();
        assert!(matches!(
            provider
                .open_segment(searcher.segment_reader(0), None)
                .unwrap(),
            JitExprSegmentSource::AlwaysNull(ColumnType::U64)
        ));

        // Sparse multivalued text input (3 vals / 6 docs) with PerTermOrd + mixed All/Any.
        let mut sb = Schema::builder();
        let (tags, a, b, c) = (
            sb.add_text_field("tags", STRING | FAST),
            sb.add_u64_field("a", FAST),
            sb.add_u64_field("b", FAST),
            sb.add_u64_field("c", FAST),
        );
        let index = Index::create_in_ram(sb.build());
        let mut writer = index.writer_for_tests().unwrap();
        writer
            .add_document(doc!(tags => "b", tags => "a", a => 1u64, b => 10u64))
            .unwrap();
        writer.add_document(doc!(b => 20u64, c => 30u64)).unwrap();
        writer
            .add_document(doc!(tags => "c", a => 3u64, c => 40u64))
            .unwrap();
        for _ in 0..3 {
            writer.add_document(doc!()).unwrap();
        }
        writer.commit().unwrap();

        for expr in ["(UPPER tags)", "(ADD a (IF (IS_NULL b) c b))"] {
            let mut filtered = open_value_source(&index, expr);
            assert_eq!(filtered.filter_inputs.len(), 1);
            let mut unfiltered = open_value_source(&index, expr);
            unfiltered.filter_inputs = Box::new([]);
            for docs in [&[0, 1, 2, 3, 4, 5][..], &[0, 1, 2, 3], &[1, 3]] {
                assert_eq!(
                    load_block(&mut filtered, docs),
                    load_block(&mut unfiltered, docs),
                    "`{expr}` on {docs:?}"
                );
            }
        }
        let mut source = open_value_source(&index, "(ADD a (IF (IS_NULL b) c b))");
        let (_, values, docids) = load_block(&mut source, &[0, 1, 2, 3]);
        assert_eq!(docids, vec![0, 2]);
        assert_eq!(values, vec![11, 43]);
    }
}
