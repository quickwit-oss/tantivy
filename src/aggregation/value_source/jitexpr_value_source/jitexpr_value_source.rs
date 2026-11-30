//! The value sources of a jitexpr expression on a segment.

use columnar::{Cardinality, ColumnIndex, ColumnType, MonotonicallyMappableToU64, RowId};
use common::VersatileBuffer;
use jitexpr::compile::CompiledFnCtx;
use jitexpr::types::{VarType, VariableValue};

use super::dynamic_term_dictionary::DynamicTermDictionary;
use super::input_column::InputColumn;
use crate::DocId;
use crate::aggregation::f64_from_fastfield_u64;
use crate::aggregation::value_source::{ValueSource, ValueSourceDictionary, coerce_to_f64};

/// An expression of a single text input whose dictionary has at most this many terms gets its
/// results memoized per input term ord, see [`TermOrdResults`].
const TERM_ORD_RESULTS_MAX_NUM_TERMS: usize = 65_536;

/// The value source of a jitexpr expression on a segment.
///
/// Each input takes the first value of the doc. A doc without a value for an input gets null for
/// that input. The expression is evaluated once per doc, and a null result means that the doc has
/// no value. A doc therefore has at most one value.
///
/// Why the first value only: using all of the values of multivalued inputs would require
/// evaluating the cartesian product of the values of the inputs, which explodes with several
/// multivalued inputs.
///
/// Values use the monotonic `u64` mapping of fast fields. `Str` results are interned in a
/// [`DynamicTermDictionary`] owned by the source: their values are term ords in first-seen order.
///
/// An expression of a single text input with a small dictionary is evaluated once per input
/// term instead of once per doc, see [`TermOrdResults`].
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
    /// Whether the expression is evaluated once per doc, or once per input term ord.
    evaluation: Evaluation,
    /// Positions in `inputs` of the inputs without a value in some docs, that every doc producing
    /// a value has a value for. `load_block` only evaluates the docs having a value for all of
    /// them.
    required_inputs: Vec<usize>,
    /// Scratch buffers of `load_block`: the docs of the block having a value for the required
    /// inputs...
    present_docs: Vec<DocId>,
    /// ... and the output of `ColumnIndex::docids_to_rowids`.
    scratch_docs: Vec<DocId>,
    scratch_row_ids: Vec<RowId>,
}

/// How a [`JitExprValueSource`] evaluates its expression.
enum Evaluation {
    /// Once per doc.
    PerDoc,
    /// Once per term ord of the input, for an expression of a single text input whose
    /// dictionary has at most `TERM_ORD_RESULTS_MAX_NUM_TERMS` terms.
    PerTermOrd(TermOrdResults),
}

/// The results of an expression of a single text input, per term ord of the input.
///
/// jitexpr functions are deterministic, so the result of a doc only depends on the term of its
/// input: the expression is evaluated on the first doc of each term, and later docs reuse the
/// result. Text inputs are dictionary encoded and typically have few distinct terms per segment
/// (service names, hosts, statuses), while evaluating the expression can be expensive (regular
/// expressions).
///
/// The results are the encoded results: `Str` results are interned when first evaluated, in the
/// order of the docs, so term ords are assigned in the same first-seen order as without
/// memoization.
///
/// It has one slot per term of the input dictionary, 9 bytes each, lazily allocated zeroed on
/// the first non-null term lookup (so segments with no matching docs allocate nothing), and a
/// separate slot for the docs without a value, which the expression can still turn into a value
/// (e.g. `IS_NULL`). It is limited to dictionaries of at most `TERM_ORD_RESULTS_MAX_NUM_TERMS`
/// terms: larger dictionaries tend to be identifiers, with few repeated terms.
struct TermOrdResults {
    /// Number of terms of the input dictionary.
    num_terms: usize,
    /// `states[term_ord]` tells whether the result of `term_ord` is unknown, null, or a value.
    /// Empty until the first non-null term is evaluated.
    states: Box<[u8]>,
    /// `values[term_ord]` is the result of `term_ord` if its state is `RESULT_VALUE`.
    /// Empty until the first non-null term is evaluated.
    values: Box<[u64]>,
    /// Scratch buffer for collecting uncomputed term ords in a block when resolving cached terms.
    scratch_ords: Vec<u64>,
    /// The state and the value of the result for the docs without a value, like `states` and
    /// `values`.
    no_value_state: u8,
    no_value_value: u64,
}

const RESULT_UNKNOWN: u8 = 0;
const RESULT_NULL: u8 = 1;
const RESULT_VALUE: u8 = 2;

impl TermOrdResults {
    fn new(num_terms: usize) -> TermOrdResults {
        TermOrdResults {
            num_terms,
            states: Box::default(),
            values: Box::default(),
            scratch_ords: Vec::new(),
            no_value_state: RESULT_UNKNOWN,
            no_value_value: 0,
        }
    }

    #[inline]
    fn is_unknown(&self, term_ord: u64) -> bool {
        self.states.is_empty() || self.states[term_ord as usize] == RESULT_UNKNOWN
    }

    #[cold]
    fn allocate(&mut self) {
        // `vec!` of zeroes allocates zeroed memory, and its capacity is its length: converting it
        // to a boxed slice does not reallocate.
        self.states = vec![RESULT_UNKNOWN; self.num_terms].into_boxed_slice();
        self.values = vec![0; self.num_terms].into_boxed_slice();
    }

    /// Returns the result for `input_value`, computing it with `eval` the first time.
    ///
    /// Panics if `input_value` is not a term ord of the input dictionary.
    #[inline]
    fn get_or_eval(
        &mut self,
        input_value: Option<u64>,
        eval: impl FnOnce() -> Option<u64>,
    ) -> Option<u64> {
        let Some(term_ord) = input_value else {
            match self.no_value_state {
                RESULT_VALUE => return Some(self.no_value_value),
                RESULT_NULL => return None,
                _ => {}
            }
            let result = eval();
            match result {
                Some(result_value) => {
                    self.no_value_state = RESULT_VALUE;
                    self.no_value_value = result_value;
                }
                None => self.no_value_state = RESULT_NULL,
            }
            return result;
        };
        let idx = term_ord as usize;
        if !self.states.is_empty() {
            match self.states[idx] {
                RESULT_VALUE => return Some(self.values[idx]),
                RESULT_NULL => return None,
                _ => {}
            }
        }
        let result = eval();
        if self.states.is_empty() {
            self.allocate();
        }
        match result {
            Some(result_value) => {
                self.states[idx] = RESULT_VALUE;
                self.values[idx] = result_value;
            }
            None => self.states[idx] = RESULT_NULL,
        }
        result
    }

    /// Forgets all of the results.
    fn clear(&mut self) {
        if !self.states.is_empty() {
            self.states.fill(RESULT_UNKNOWN);
        }
        self.no_value_state = RESULT_UNKNOWN;
    }
}

/// Sets `present_docs` to the docs of `docs` having a value for each input of `required_inputs`,
/// in the order of `docs`.
///
/// Batches the lookups in the column indexes, like the value sources of fast fields, instead of
/// looking up each doc in each input.
fn retain_docs_with_values(
    docs: &[DocId],
    inputs: &[InputColumn],
    required_inputs: &[usize],
    present_docs: &mut Vec<DocId>,
    scratch_docs: &mut Vec<DocId>,
    scratch_row_ids: &mut Vec<RowId>,
) {
    present_docs.clear();
    present_docs.extend_from_slice(docs);
    for &input_pos in required_inputs {
        if present_docs.is_empty() {
            return;
        }
        match &inputs[input_pos].column.index {
            ColumnIndex::Empty { .. } => {
                present_docs.clear();
                return;
            }
            ColumnIndex::Full => {}
            ColumnIndex::Optional(optional_index) => {
                scratch_docs.clear();
                scratch_row_ids.clear();
                optional_index.rank_if_exists_batch(present_docs, scratch_docs, scratch_row_ids);
                std::mem::swap(present_docs, scratch_docs);
            }
            ColumnIndex::Multivalued(_) => {
                // Check presence directly instead of expanding every value via `docids_to_rowids`.
                let index = &inputs[input_pos].column.index;
                present_docs.retain(|&doc| index.has_value(doc));
            }
        }
    }
}

/// Evaluates an expression of a single input on `input_value`, the value of `input` in its
/// monotonic `u64` mapping, and returns the encoded result.
///
/// Precondition: `input` is the only input of `compiled_fn`, with the same type.
fn eval_single_input(
    compiled_fn: &mut CompiledFnCtx,
    args: &mut VersatileBuffer<VariableValue<'static>>,
    term_dictionary: &mut DynamicTermDictionary,
    input: &mut InputColumn,
    input_value: Option<u64>,
) -> Option<u64> {
    let result_type: VarType = compiled_fn.result_type();
    let mut args = args.borrow::<VariableValue>();
    args.push(input.value_of(input_value));
    // SAFETY: `args` follow the compiled inputs, with their types (precondition). The string is
    // borrowed from `input`, which is not modified during the call.
    let result: VariableValue = unsafe { compiled_fn.call(&args) };
    // SAFETY: `result` has the result type of the compiled function.
    unsafe { encode_result(result, result_type, term_dictionary) }
}

/// Same as `eval_single_input`, reading the term from `load_transient_ords` (or `Full`).
fn eval_single_input_transient(
    compiled_fn: &mut CompiledFnCtx,
    args: &mut VersatileBuffer<VariableValue<'static>>,
    term_dictionary: &mut DynamicTermDictionary,
    input: &InputColumn,
    input_value: Option<u64>,
) -> Option<u64> {
    let result_type: VarType = compiled_fn.result_type();
    let mut args = args.borrow::<VariableValue>();
    args.push(input.transient_value_of(input_value));
    // SAFETY: `args` follow the compiled inputs, with their types (precondition). The string is
    // borrowed from `input`, which is not modified during the call.
    let result: VariableValue = unsafe { compiled_fn.call(&args) };
    // SAFETY: `result` has the result type of the compiled function.
    unsafe { encode_result(result, result_type, term_dictionary) }
}

impl JitExprValueSource {
    /// Precondition: `column_type` is the column type of the result type of `compiled_fn`, and
    /// every doc for which the expression produces a value has a value for each input of
    /// `required_inputs` (positions in `inputs`).
    ///
    /// Panics if `inputs` do not match the inputs of `compiled_fn`.
    pub(super) fn new(
        compiled_fn: CompiledFnCtx,
        column_type: ColumnType,
        inputs: Vec<InputColumn>,
        mut required_inputs: Vec<usize>,
    ) -> JitExprValueSource {
        // Evaluating the function with inputs of the wrong type is undefined behavior.
        assert_eq!(compiled_fn.inputs().len(), inputs.len());
        for (compiled_input, input) in compiled_fn.inputs().iter().zip(&inputs) {
            assert_eq!(compiled_input.r#type, input.var_type());
        }
        let num_inputs = inputs.len();
        let evaluation = match inputs.as_slice() {
            [input] => match input.num_terms() {
                Some(num_terms) if num_terms <= TERM_ORD_RESULTS_MAX_NUM_TERMS => {
                    Evaluation::PerTermOrd(TermOrdResults::new(num_terms))
                }
                // Not a text input, or a large dictionary.
                _ => Evaluation::PerDoc,
            },
            _ => Evaluation::PerDoc,
        };
        // Every doc has a value for a full column: filtering on it is a no-op.
        // Order remaining inputs sparsest-first so the most selective column short-circuits first.
        required_inputs
            .retain(|&input_pos| !matches!(inputs[input_pos].column.index, ColumnIndex::Full));
        required_inputs
            .sort_unstable_by_key(|&input_pos| inputs[input_pos].column.values.num_vals());
        JitExprValueSource {
            compiled_fn,
            column_type,
            inputs,
            term_dictionary: DynamicTermDictionary::default(),
            args: VersatileBuffer::with_capacity(num_inputs),
            evaluation,
            required_inputs,
            present_docs: Vec::new(),
            scratch_docs: Vec::new(),
            scratch_row_ids: Vec::new(),
        }
    }

    /// Evaluates the expression on `doc`, without going through `load_block`.
    ///
    /// Returns the value in the monotonic `u64` mapping (e.g. `true` is 1), or `None` if the
    /// result is null.
    ///
    /// Panics if the dictionary of a text input is corrupted.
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
                let input = &mut inputs[0];
                let input_value = input.column.first(doc);
                results.get_or_eval(input_value, || {
                    eval_single_input(compiled_fn, args, term_dictionary, input, input_value)
                })
            }
            Evaluation::PerDoc => {
                let result_type: VarType = compiled_fn.result_type();
                let mut args = args.borrow::<VariableValue>();
                // Each input is borrowed once: the values can borrow their input.
                for input in inputs.iter_mut() {
                    args.push(input.value_of(input.column.first(doc)));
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
                (compiled_input.variable_name.as_ref(), &input.column.index)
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
        let num_docs = docs.len();
        let JitExprValueSource {
            compiled_fn,
            inputs,
            term_dictionary,
            args,
            evaluation,
            required_inputs,
            present_docs,
            scratch_docs,
            scratch_row_ids,
            ..
        } = self;
        // The other docs have no value: they are not evaluated, nor are their inputs read.
        let docs: &[DocId] = if required_inputs.is_empty() {
            docs
        } else {
            retain_docs_with_values(
                docs,
                inputs,
                required_inputs,
                present_docs,
                scratch_docs,
                scratch_row_ids,
            );
            present_docs
        };
        if docs.is_empty() {
            return if num_docs == 0 {
                Cardinality::Full
            } else {
                Cardinality::Optional
            };
        }
        match evaluation {
            Evaluation::PerTermOrd(results) => {
                let input = &mut inputs[0];
                // Terms are only resolved for the term ords evaluated for the first time.
                input.load_block_values(docs);
                if input.is_cached_terms() {
                    // Batch-resolve only the uncomputed term ords of this block in a single sorted
                    // dictionary scan, without growing the term cache across blocks.
                    results.scratch_ords.clear();
                    for &term_ord in input.first_values.iter().flatten() {
                        if results.is_unknown(term_ord) {
                            results.scratch_ords.push(term_ord);
                        }
                    }
                    if !results.scratch_ords.is_empty() {
                        input.load_transient_ords(&mut results.scratch_ords);
                    }
                }
                for (doc_pos, &doc) in docs.iter().enumerate() {
                    let input_value = input.first_values[doc_pos];
                    let value_opt = results.get_or_eval(input_value, || {
                        eval_single_input_transient(
                            compiled_fn,
                            args,
                            term_dictionary,
                            input,
                            input_value,
                        )
                    });
                    if let Some(value) = value_opt {
                        values.push(value);
                        docids.push(doc);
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
        if values.len() == num_docs {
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
        // The memoized results are encoded for the previous result type.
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
    use crate::Index;
    use crate::aggregation::ValueSourceProvider;
    use crate::aggregation::jitexpr_value_source::{
        JitExprSegmentSource, JitExprValueSourceProvider,
    };
    use crate::schema::{FAST, STRING, Schema};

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
            let (cardinality, block_values, block_docids) = load_block(&mut *source, &docs);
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

    fn open_variable_source(index: &Index, expression: &str) -> JitExprValueSource {
        let provider =
            JitExprValueSourceProvider::new(jitexpr::ast::deserialize(expression).unwrap())
                .unwrap();
        let searcher = index.reader().unwrap().searcher();
        match provider
            .open_segment(searcher.segment_reader(0), None)
            .unwrap()
        {
            JitExprSegmentSource::Variable(source) => *source,
            _ => panic!("expected a variable source for `{expression}`"),
        }
    }

    #[test]
    fn test_term_ord_results_is_limited_to_a_single_small_text_input() {
        let small = create_index(&["b", "a", "b", "c"], &[]);
        assert!(matches!(
            open_variable_source(&small, "(UPPER label)").evaluation,
            Evaluation::PerTermOrd(_)
        ));
        // A numeric input.
        assert!(matches!(
            open_variable_source(&small, "(ADD number 1u64)").evaluation,
            Evaluation::PerDoc
        ));
        // Several inputs.
        assert!(matches!(
            open_variable_source(&small, r#"(IF (EQ number 1u64) label "x")"#).evaluation,
            Evaluation::PerDoc
        ));
        // One term more than `TERM_ORD_RESULTS_MAX_NUM_TERMS`, in a single segment: the minimal
        // memory budget of `create_index` would split the docs.
        let mut schema_builder = Schema::builder();
        let label = schema_builder.add_text_field("label", STRING | FAST);
        let large = Index::create_in_ram(schema_builder.build());
        let mut writer = large.writer_with_num_threads(1, 100_000_000).unwrap();
        for term_pos in 0..=TERM_ORD_RESULTS_MAX_NUM_TERMS {
            writer
                .add_document(doc!(label => format!("label{term_pos}")))
                .unwrap();
        }
        writer.commit().unwrap();
        assert_eq!(large.searchable_segment_ids().unwrap().len(), 1);
        assert!(matches!(
            open_variable_source(&large, "(UPPER label)").evaluation,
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
        let blocks: [&[DocId]; 3] = [&[0, 1, 2, 3], &[4, 5, 6], &[6, 0, 3, 1]];
        for expression in expressions {
            let mut memoized = open_variable_source(&index, expression);
            assert!(
                matches!(memoized.evaluation, Evaluation::PerTermOrd(_)),
                "`{expression}`"
            );
            let mut per_doc = open_variable_source(&index, expression);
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
        let mut source = open_variable_source(&index, "(IS_NULL label)");
        assert!(matches!(source.evaluation, Evaluation::PerTermOrd(_)));
        // Doc 1 has no label. The second block only reads memoized results.
        for _ in 0..2 {
            let (cardinality, values, _) = load_block(&mut source, &[0, 1, 2]);
            assert_eq!(cardinality, Cardinality::Full);
            assert_eq!(values, vec![0, 1, 0]);
        }
        // A null result for a null input.
        let mut source = open_variable_source(&index, "(UPPER label)");
        let (cardinality, values, docids) = load_block(&mut source, &[0, 1, 2]);
        assert_eq!(cardinality, Cardinality::Optional);
        assert_eq!(values, vec![0, 0]);
        assert_eq!(docids, vec![0, 2]);
    }

    /// One segment: doc `i` has `a = docs[i].0` and `b = docs[i].1`, when present.
    fn create_sparse_index(docs: &[(Option<u64>, Option<u64>)]) -> Index {
        let mut schema_builder = Schema::builder();
        let a = schema_builder.add_u64_field("a", FAST);
        let b = schema_builder.add_u64_field("b", FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        for &(a_value, b_value) in docs {
            let mut doc = crate::TantivyDocument::default();
            if let Some(a_value) = a_value {
                doc.add_u64(a, a_value);
            }
            if let Some(b_value) = b_value {
                doc.add_u64(b, b_value);
            }
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();
        index
    }

    #[test]
    fn test_required_inputs() {
        let sparse = create_sparse_index(&[
            (Some(1), Some(10)),
            (Some(2), None),
            (None, Some(30)),
            (None, None),
        ]);
        let num_required_inputs = |index: &Index, expression: &str| {
            open_variable_source(index, expression)
                .required_inputs
                .len()
        };
        // Every input is required.
        assert_eq!(num_required_inputs(&sparse, "(ADD a b)"), 2);
        assert_eq!(num_required_inputs(&sparse, "(ADD a 1u64)"), 1);
        // A null input produces a value.
        assert_eq!(num_required_inputs(&sparse, "(IS_NULL a)"), 0);
        // Either input can produce the value.
        assert_eq!(num_required_inputs(&sparse, "(IF (IS_NULL a) b a)"), 0);
        // A full column has a value for every doc: there is nothing to filter.
        let full = create_sparse_index(&[(Some(1), Some(10)), (Some(2), None)]);
        assert_eq!(num_required_inputs(&full, "(ADD a b)"), 1);
    }

    #[test]
    fn test_presence_filter_matches_unfiltered_evaluation() {
        let index = create_sparse_index(&[
            (Some(1), Some(10)),
            (Some(2), None),
            (None, Some(30)),
            (None, None),
            (Some(5), Some(50)),
            (Some(6), None),
        ]);
        let blocks: [&[DocId]; 5] = [&[0, 1, 2, 3, 4, 5], &[1, 2, 3], &[3], &[0, 4], &[]];
        for expression in [
            "(ADD a b)",
            "(ADD a 1u64)",
            "(IS_NULL a)",
            "(IF (IS_NULL a) b a)",
        ] {
            let mut filtered = open_variable_source(&index, expression);
            let mut unfiltered = open_variable_source(&index, expression);
            unfiltered.required_inputs.clear();
            for docs in blocks {
                assert_eq!(
                    load_block(&mut filtered, docs),
                    load_block(&mut unfiltered, docs),
                    "`{expression}` on {docs:?}"
                );
            }
        }
        // The docs having all of the required values are a full block.
        let mut source = open_variable_source(&index, "(ADD a b)");
        let (cardinality, values, _) = load_block(&mut source, &[0, 4]);
        assert_eq!(cardinality, Cardinality::Full);
        assert_eq!(values, vec![11, 55]);
        let (cardinality, values, docids) = load_block(&mut source, &[1, 2, 3]);
        assert_eq!(cardinality, Cardinality::Optional);
        assert!(values.is_empty());
        assert!(docids.is_empty());
    }

    #[test]
    fn test_presence_filter_on_multivalued_text_input() {
        let mut schema_builder = Schema::builder();
        let tags = schema_builder.add_text_field("tags", STRING | FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        writer.add_document(doc!(tags => "b", tags => "a")).unwrap();
        writer.add_document(doc!()).unwrap();
        writer.add_document(doc!(tags => "c")).unwrap();
        writer.add_document(doc!(tags => "a", tags => "c")).unwrap();
        writer.commit().unwrap();
        let mut filtered = open_variable_source(&index, "(UPPER tags)");
        assert_eq!(filtered.required_inputs.len(), 1);
        assert!(matches!(filtered.evaluation, Evaluation::PerTermOrd(_)));
        let mut unfiltered = open_variable_source(&index, "(UPPER tags)");
        unfiltered.required_inputs.clear();
        for docs in [&[0, 1, 2, 3][..], &[1], &[0, 3]] {
            assert_eq!(
                load_block(&mut filtered, docs),
                load_block(&mut unfiltered, docs),
                "{docs:?}"
            );
        }
        // One value per doc with tags: the first one.
        let (_, values, docids) = load_block(&mut filtered, &[0, 1, 2, 3]);
        assert_eq!(docids, vec![0, 2, 3]);
        assert_eq!(values.len(), 3);
    }

    #[test]
    fn test_presence_filter_empty_required_input_and_unsorted_and_mixed_all_any() {
        // An empty required input collapses the segment source to `AlwaysNull`.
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

        // Mixed All + Any (`a` is required, `b` or `c` is a disjunction) and unsorted docs.
        let mut schema_builder = Schema::builder();
        let a = schema_builder.add_u64_field("a", FAST);
        let b = schema_builder.add_u64_field("b", FAST);
        let c = schema_builder.add_u64_field("c", FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        writer.add_document(doc!(a => 1u64, b => 10u64)).unwrap();
        writer.add_document(doc!(b => 20u64, c => 30u64)).unwrap();
        writer.add_document(doc!(a => 3u64, c => 40u64)).unwrap();
        writer.add_document(doc!(a => 4u64)).unwrap();
        writer.commit().unwrap();

        let expr = "(ADD a (IF (IS_NULL b) c b))";
        let mut filtered = open_variable_source(&index, expr);
        assert_eq!(filtered.required_inputs.len(), 1);
        let mut unfiltered = open_variable_source(&index, expr);
        unfiltered.required_inputs.clear();
        for docs in [&[3, 0, 2, 1][..], &[0, 1, 2, 3], &[1, 3]] {
            assert_eq!(
                load_block(&mut filtered, docs),
                load_block(&mut unfiltered, docs),
                "on {docs:?}"
            );
        }

        // `to_f64` preserves `required_inputs` filtering.
        let mut coerced = Box::new(open_variable_source(&index, expr)).to_f64();
        let (cardinality, values, docids) = load_block(&mut *coerced, &[0, 1, 2, 3]);
        assert_eq!(cardinality, Cardinality::Optional);
        assert_eq!(docids, vec![0, 2]);
        let decoded: Vec<f64> = values.iter().map(|&v| f64::from_u64(v)).collect();
        assert_eq!(decoded, vec![11.0, 43.0]);
    }

    #[test]
    fn test_to_f64_after_memoized_block() {
        let index = create_index(&["a", "b", "a"], &[]);
        let mut source = open_variable_source(&index, r#"(IF (EQ label "a") 1i64 2i64)"#);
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

        let mut memoized = open_variable_source(&index, "(UPPER label)");
        assert!(matches!(memoized.evaluation, Evaluation::PerTermOrd(_)));
        assert!(memoized.inputs[0].is_cached_terms());
        // Lazily allocated: nothing allocated before the first non-null lookup.
        if let Evaluation::PerTermOrd(ref results) = memoized.evaluation {
            assert!(results.states.is_empty());
        }
        let mut per_doc = open_variable_source(&index, "(UPPER label)");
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
        let num_out = per_doc.term_dictionary.num_terms();
        let all_ords: Vec<u64> = (0..num_out).collect();
        assert_eq!(terms(&memoized, &all_ords), terms(&per_doc, &all_ords));
    }

    #[test]
    fn test_term_ord_results_output_collision_and_empty_dict() {
        // Distinct input terms collapsing to the same output string preserve first-seen ord.
        let index = create_index(&["b", "a", "A", "B", "a"], &[]);
        let mut memoized = open_variable_source(&index, "(UPPER label)");
        let mut per_doc = open_variable_source(&index, "(UPPER label)");
        per_doc.evaluation = Evaluation::PerDoc;
        assert_eq!(
            load_block(&mut memoized, &[0, 1, 2, 3, 4]),
            load_block(&mut per_doc, &[0, 1, 2, 3, 4])
        );
        assert_eq!(terms(&memoized, &[0, 1]), vec!["B", "A"]);

        // Empty text column (`num_terms == 0`): lazy slices stay empty and null slot works.
        let empty_index = create_index(&["x", "y"], &[0, 1]);
        let mut source = open_variable_source(&empty_index, "(IS_NULL label)");
        assert!(matches!(source.evaluation, Evaluation::PerTermOrd(_)));
        let (cardinality, values, _) = load_block(&mut source, &[0, 1]);
        assert_eq!(cardinality, Cardinality::Full);
        assert_eq!(values, vec![1, 1]);
        if let Evaluation::PerTermOrd(ref results) = source.evaluation {
            assert!(results.states.is_empty());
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
