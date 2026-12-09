// RegexpExtract extracts a regular-expression match from a string.
//
// It takes two or three arguments:
// - string: the input string
// - const string: a regular-expression pattern literal. This one CANNOT be the result of another
//   expression
// - optional const u64: capture index literal. It defaults to 0 during conversion to the typed
//   expression. Capture index 0 returns the full match, while indexes 1 and above return the
//   corresponding explicit capture group.
//
// It returns None when the input is None, the pattern does not match, or the requested capture
// group is absent or did not participate in the match.

use std::collections::HashMap;
use std::mem::MaybeUninit;
use std::sync::Arc;

use cranelift::codegen::ir::{
    FuncRef, Function as CraneliftFunction, StackSlot, StackSlotData, StackSlotKind, Type, types,
};
use cranelift::frontend::FunctionBuilder;
use cranelift::prelude::{AbiParam, InstBuilder};
use cranelift_jit::{JITBuilder, JITModule};
use cranelift_module::{Linkage, Module};
use regex::Regex;

use crate::ast::{Function, InferredTypeSet, Literal, TypeError, UntypedExpr};
use crate::compile::{
    CompileError, CompileFnBuilder, EvalContext, LoweredValue, LoweringContext, TypedExpr,
    TypedExprAst, TypedLiteral,
};
use crate::functions::{FnCall, FnCallEnum, InvalidFnCall};
use crate::types::VarType;

const SYMBOL: &str = "jitexpr_regexp_extract";
const GROUPS_SYMBOL: &str = "jitexpr_regexp_extract_groups";
/// Upper bound on capture-group slots (`0..num_groups`) stored in a shared Cranelift stack slot,
/// keeping per-match stack usage <= 1 KiB even for pathological patterns with many groups.
const MAX_SHARED_GROUPS: usize = 64;

#[derive(Clone, Debug)]
pub(crate) struct RegexpExtractFnCall {
    regex_id: usize,
    regex: Arc<Regex>,
    haystack: Box<TypedExpr>,
    capture_index: u64,
}

impl PartialEq for RegexpExtractFnCall {
    fn eq(&self, other: &Self) -> bool {
        self.regex.as_str() == other.regex.as_str()
            && self.haystack == other.haystack
            && self.capture_index == other.capture_index
    }
}

impl FnCall for RegexpExtractFnCall {
    const ARG_COUNT: super::ArgumentCount = super::ArgumentCount::Between { min: 2, max: 3 };

    fn validate_args(args: &[UntypedExpr]) -> Result<(), InvalidFnCall> {
        Self::ARG_COUNT.validate(args)?;
        super::validate_literal(args, 1, VarType::Str, |literal| {
            matches!(literal, Literal::String(_))
        })?;
        if args.len() == 3 {
            super::validate_literal(args, 2, VarType::U64, |literal| {
                matches!(literal, Literal::U64(_))
            })?;
        }
        Ok(())
    }

    fn infer_types<'a>(
        args: &'a [UntypedExpr],
        target_type: InferredTypeSet,
        inferred_types: &mut HashMap<&'a str, InferredTypeSet>,
    ) -> Result<InferredTypeSet, TypeError> {
        let return_type = super::infer_str_return_type(Function::RegexpExtract, target_type)?;
        if !(2..=3).contains(&args.len()) {
            return Err(TypeError::InvalidNumberOfArguments {
                function: Function::RegexpExtract,
                expected: 3,
                got: args.len(),
            });
        }
        crate::ast::infer_types_aux(&args[0], InferredTypeSet::STRING, inferred_types)?;
        crate::ast::infer_types_aux(&args[1], InferredTypeSet::STRING, inferred_types)?;
        if let Some(capture_index) = args.get(2) {
            crate::ast::infer_types_aux(capture_index, InferredTypeSet::NUMERICAL, inferred_types)?;
        }
        Ok(return_type)
    }

    fn build_typed(args: Vec<TypedExpr>) -> Result<TypedExpr, CompileError> {
        let mut iter = args.into_iter();
        let haystack = iter.next().unwrap();
        let pattern = iter.next().unwrap();
        let TypedExprAst::Literal(TypedLiteral::String(pattern)) = pattern.ast else {
            return Err(InvalidFnCall::ExpectedLiteral {
                argument: 2,
                expected: VarType::Str,
            }
            .into());
        };
        let capture_index = parse_capture_index(iter.next())?;
        let regex =
            Arc::new(
                Regex::new(&pattern).map_err(|source| CompileError::InvalidRegex {
                    pattern: pattern.to_string(),
                    source,
                })?,
            );
        if haystack.return_type != VarType::Str {
            return Ok(TypedExpr::none());
        }

        Ok(TypedExpr {
            return_type: VarType::Str,
            ast: TypedExprAst::from_fn_call(RegexpExtractFnCall {
                regex_id: 0,
                regex,
                haystack: Box::new(haystack),
                capture_index,
            }),
        })
    }

    fn args(&self) -> &[TypedExpr] {
        std::slice::from_ref(self.haystack.as_ref())
    }

    fn args_mut(&mut self) -> &mut [TypedExpr] {
        std::slice::from_mut(&mut self.haystack)
    }

    fn serialize(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(formatter, "REGEXP_EXTRACT {} ", self.haystack)?;
        crate::compile::format_string_literal(self.regex.as_str(), formatter)?;
        write!(formatter, " {}u64", self.capture_index)
    }

    /// Produce CraneLift IR for the given function call.
    fn emit_cranelift_ir(
        &self,
        return_type: VarType,
        context: &mut LoweringContext<'_>,
        builder: &mut FunctionBuilder<'_>,
    ) -> Result<LoweredValue, CompileError> {
        debug_assert_eq!(return_type, VarType::Str);

        // Groups absent from the compiled pattern always evaluate to null; avoid any FFI call.
        if self.capture_index >= self.regex.captures_len() as u64 {
            let zero_ptr = builder.ins().iconst(context.pointer_type(), 0);
            let zero_len = builder.ins().iconst(types::I64, 0);
            let absent = builder.ins().iconst(types::I8, 0);
            return Ok(LoweredValue {
                value: zero_ptr,
                is_present: absent,
                string_len: zero_len,
            });
        }

        // Deduplication fast path: when multiple `REGEXP_EXTRACT` calls in this expression share
        // the same `(haystack, regex)`, the first call runs the regex once and saves all needed
        // capture groups into a stack slot (`SharedMatchPlan::Emit`), and subsequent calls load
        // their capture group from that slot (`SharedMatchPlan::Reuse`). See `SharedMatchPlan`.
        if let Some(plan) = context.shared_regex_matches().plan(self) {
            let groups = match plan {
                SharedMatchPlan::Reuse(groups) => groups,
                SharedMatchPlan::Emit { id, num_groups } => {
                    let groups = self.emit_match_groups(num_groups, context, builder)?;
                    context.shared_regex_matches().set_slot(id, groups);
                    groups
                }
            };
            return Ok(self.load_group(groups, context, builder));
        }

        let haystack = context.compile_expr(&self.haystack, builder)?;
        let null = builder.ins().iconst(context.pointer_type(), 0);
        let haystack_ptr = builder
            .ins()
            .select(haystack.is_present, haystack.value, null);
        let regex_ptr = builder
            .ins()
            .iconst(context.pointer_type(), Arc::as_ptr(&self.regex) as i64);
        let eval_context_ptr = context.eval_context_ptr();
        let regex_id = builder.ins().iconst(types::I64, self.regex_id as i64);
        let capture_index = builder.ins().iconst(types::I64, self.capture_index as i64);
        let call = builder.ins().call(
            context.native_functions().regexp_extract(),
            &[
                regex_ptr,
                eval_context_ptr,
                regex_id,
                haystack_ptr,
                haystack.string_len,
                capture_index,
            ],
        );
        let value = builder.inst_results(call)[0];
        let string_len = builder.inst_results(call)[1];
        let is_present = builder
            .ins()
            .icmp_imm_u(cranelift::prelude::IntCC::NotEqual, value, 0);
        Ok(LoweredValue {
            value,
            is_present,
            string_len,
        })
    }
}

fn parse_capture_index(arg: Option<TypedExpr>) -> Result<u64, CompileError> {
    match arg {
        None => Ok(0),
        Some(expr) => match expr.ast {
            TypedExprAst::Literal(TypedLiteral::I64(v)) if v >= 0 => Ok(v as u64),
            TypedExprAst::Literal(TypedLiteral::U64(v)) => Ok(v),
            _ => Err(InvalidFnCall::ExpectedLiteral {
                argument: 3,
                expected: VarType::U64,
            }
            .into()),
        },
    }
}

impl RegexpExtractFnCall {
    pub(crate) fn build_typed_with_context(
        args: Vec<TypedExpr>,
        context: &mut CompileFnBuilder<'_, '_>,
    ) -> Result<TypedExpr, CompileError> {
        let mut iter = args.into_iter();
        let haystack = iter.next().unwrap();
        let pattern = iter.next().unwrap();
        let TypedExprAst::Literal(TypedLiteral::String(pattern)) = pattern.ast else {
            return Err(InvalidFnCall::ExpectedLiteral {
                argument: 2,
                expected: VarType::Str,
            }
            .into());
        };
        let capture_index = parse_capture_index(iter.next())?;
        if haystack.return_type != VarType::Str {
            // Still validate regex syntax even when the haystack is absent/non-Str.
            let _ = context.intern_regex(&pattern)?;
            return Ok(TypedExpr::none());
        }
        let (regex_id, regex) = context.intern_regex(&pattern)?;
        Ok(TypedExpr {
            return_type: VarType::Str,
            ast: TypedExprAst::from_fn_call(RegexpExtractFnCall {
                regex_id,
                regex,
                haystack: Box::new(haystack),
                capture_index,
            }),
        })
    }

    /// Emits the single match shared by the calls on this `(haystack, regex_id)`, storing
    /// capture groups `0..num_groups` in a new Cranelift stack slot.
    fn emit_match_groups(
        &self,
        num_groups: usize,
        context: &mut LoweringContext<'_>,
        builder: &mut FunctionBuilder<'_>,
    ) -> Result<StackSlot, CompileError> {
        let haystack = context.compile_expr(&self.haystack, builder)?;
        let null = builder.ins().iconst(context.pointer_type(), 0);
        let haystack_ptr = builder
            .ins()
            .select(haystack.is_present, haystack.value, null);
        let size = u32::try_from(num_groups * size_of::<RawStr>())
            .expect("MAX_SHARED_GROUPS bounds the stack slot size");
        let groups = builder.create_sized_stack_slot(StackSlotData::new(
            StackSlotKind::ExplicitSlot,
            size,
            3,
        ));
        let groups_ptr = builder.ins().stack_addr(context.pointer_type(), groups, 0);
        let regex_ptr = builder
            .ins()
            .iconst(context.pointer_type(), Arc::as_ptr(&self.regex) as i64);
        let eval_context_ptr = context.eval_context_ptr();
        let regex_id = builder.ins().iconst(types::I64, self.regex_id as i64);
        let num_groups = builder.ins().iconst(types::I64, num_groups as i64);
        builder.ins().call(
            context.native_functions().regexp_extract_groups(),
            &[
                regex_ptr,
                eval_context_ptr,
                regex_id,
                haystack_ptr,
                haystack.string_len,
                groups_ptr,
                num_groups,
            ],
        );
        Ok(groups)
    }

    /// Loads this call's capture group from the stack slot filled by `emit_match_groups`.
    fn load_group(
        &self,
        groups: StackSlot,
        context: &LoweringContext<'_>,
        builder: &mut FunctionBuilder<'_>,
    ) -> LoweredValue {
        let pointer_type = context.pointer_type();
        let base_offset = i32::try_from(self.capture_index as usize * size_of::<RawStr>())
            .expect("MAX_SHARED_GROUPS bounds the stack slot offset");
        let len_offset = base_offset + std::mem::offset_of!(RawStr, len) as i32;
        let value = builder
            .ins()
            .stack_load(pointer_type, pointer_type, groups, base_offset);
        let string_len = builder
            .ins()
            .stack_load(pointer_type, types::I64, groups, len_offset);
        let is_present = builder
            .ins()
            .icmp_imm_u(cranelift::prelude::IntCC::NotEqual, value, 0);
        LoweredValue {
            value,
            is_present,
            string_len,
        }
    }
}

/// Identifies a shared `(haystack, regex)` entry in [`SharedRegexMatches`].
#[derive(Clone, Copy)]
struct SharedMatchId(usize);

enum SharedMatchPlan {
    /// First occurrence: emit the match for `0..num_groups` and record the resulting stack slot.
    Emit {
        id: SharedMatchId,
        num_groups: usize,
    },
    /// Subsequent occurrence: load directly from the already-emitted stack slot.
    Reuse(StackSlot),
}

/// Deduplication state for `REGEXP_EXTRACT` calls that share their `(haystack, regex)` with
/// another call in the same expression.
///
/// The first call lowered emits the match into a stack slot; the others load their group from it.
/// This is sound because every sub-expression is lowered on the unconditional control-flow spine
/// (internal diamonds such as `str_to_f64` rejoin before lowering continues), so the first
/// occurrence strictly dominates every later read.
pub(crate) struct SharedRegexMatches {
    shared: Vec<SharedMatch>,
}

struct SharedMatch {
    haystack: TypedExpr,
    regex: Arc<Regex>,
    /// One more than the highest capture index extracted in this group.
    num_groups: usize,
    /// The stack slot holding `0..num_groups`, once emitted by the first call.
    groups: Option<StackSlot>,
}

struct RegexCallGroup {
    haystack: TypedExpr,
    regex: Arc<Regex>,
    num_groups: usize,
    num_calls: usize,
}

impl SharedRegexMatches {
    /// Walks `expression` and collects every `(haystack, regex)` pair called at least twice.
    pub(crate) fn collect(expression: &TypedExpr) -> Self {
        let mut groups = Vec::new();
        collect_shared_regexes(expression, &mut groups);
        let shared = groups
            .into_iter()
            .filter(|group| group.num_calls >= 2)
            .map(|group| SharedMatch {
                haystack: group.haystack,
                regex: group.regex,
                num_groups: group.num_groups,
                groups: None,
            })
            .collect();
        SharedRegexMatches { shared }
    }

    fn plan(&self, call: &RegexpExtractFnCall) -> Option<SharedMatchPlan> {
        let (index, shared) = self.shared.iter().enumerate().find(|(_, shared)| {
            Arc::ptr_eq(&shared.regex, &call.regex) && shared.haystack == *call.haystack
        })?;
        if call.capture_index >= shared.num_groups as u64 {
            return None;
        }
        Some(match shared.groups {
            Some(groups) => SharedMatchPlan::Reuse(groups),
            None => SharedMatchPlan::Emit {
                id: SharedMatchId(index),
                num_groups: shared.num_groups,
            },
        })
    }

    fn set_slot(&mut self, id: SharedMatchId, groups: StackSlot) {
        self.shared[id.0].groups = Some(groups);
    }
}

fn collect_shared_regexes(expression: &TypedExpr, groups: &mut Vec<RegexCallGroup>) {
    match &expression.ast {
        TypedExprAst::Literal(_) | TypedExprAst::Variable(_) => {}
        TypedExprAst::Coerce { expr, .. } => collect_shared_regexes(expr, groups),
        TypedExprAst::FnCall(fn_call) => {
            for arg in fn_call.args() {
                collect_shared_regexes(arg, groups);
            }
            if let FnCallEnum::RegexpExtract(call) = fn_call {
                record_regex_call(call, groups);
            }
        }
    }
}

fn record_regex_call(call: &RegexpExtractFnCall, groups: &mut Vec<RegexCallGroup>) {
    let max_group = call.regex.captures_len().min(MAX_SHARED_GROUPS);
    if call.capture_index >= max_group as u64 {
        return;
    }
    let num_groups = call.capture_index as usize + 1;
    if let Some(group) = groups
        .iter_mut()
        .find(|group| Arc::ptr_eq(&group.regex, &call.regex) && group.haystack == *call.haystack)
    {
        group.num_groups = group.num_groups.max(num_groups);
        group.num_calls += 1;
    } else {
        groups.push(RegexCallGroup {
            haystack: (*call.haystack).clone(),
            regex: Arc::clone(&call.regex),
            num_groups,
            num_calls: 1,
        });
    }
}

pub(super) fn register_jit_symbol(jit_builder: &mut JITBuilder) {
    jit_builder.symbol(SYMBOL, regexp_extract as *const u8);
    jit_builder.symbol(GROUPS_SYMBOL, regexp_extract_groups as *const u8);
}

pub(super) fn declare_groups_native_function(
    module: &mut JITModule,
    function: &mut CraneliftFunction,
    pointer_type: Type,
) -> Result<FuncRef, CompileError> {
    let mut signature = module.make_signature();
    signature.params.push(AbiParam::new(pointer_type)); // regex_ptr
    signature.params.push(AbiParam::new(pointer_type)); // eval_context
    signature.params.push(AbiParam::new(types::I64)); // regex_id
    signature.params.push(AbiParam::new(pointer_type)); // haystack_ptr
    signature.params.push(AbiParam::new(types::I64)); // haystack_len
    signature.params.push(AbiParam::new(pointer_type)); // groups_ptr
    signature.params.push(AbiParam::new(types::I64)); // num_groups
    let function_id = module.declare_function(GROUPS_SYMBOL, Linkage::Import, &signature)?;
    Ok(module.declare_func_in_func(function_id, function))
}

pub(super) fn declare_native_function(
    module: &mut JITModule,
    function: &mut CraneliftFunction,
    pointer_type: Type,
) -> Result<FuncRef, CompileError> {
    let mut signature = module.make_signature();
    signature.params.push(AbiParam::new(pointer_type)); // regex_ptr
    signature.params.push(AbiParam::new(pointer_type)); // eval_context
    signature.params.push(AbiParam::new(types::I64)); // regex_id
    signature.params.push(AbiParam::new(pointer_type)); // haystack_ptr
    signature.params.push(AbiParam::new(types::I64)); // haystack_len
    signature.params.push(AbiParam::new(types::I64)); // capture_index
    signature.returns.push(AbiParam::new(pointer_type));
    signature.returns.push(AbiParam::new(types::I64));
    let function_id = module.declare_function(SYMBOL, Linkage::Import, &signature)?;
    Ok(module.declare_func_in_func(function_id, function))
}

/// Raw two-word string result returned to generated code.
#[repr(C)]
#[derive(Clone, Copy)]
struct RawStr {
    ptr: *const u8,
    len: usize,
}

impl RawStr {
    fn none() -> Self {
        Self {
            ptr: std::ptr::null(),
            len: 0,
        }
    }

    fn some(value: &str) -> Self {
        Self {
            ptr: value.as_ptr(),
            len: value.len(),
        }
    }
}

/// Runtime implementation called by generated code for single-use `RegexpExtract`.
///
/// The JIT forwards a nullable UTF-8 pointer and byte length. The returned
/// pointer and length borrow directly from the haystack.
///
/// # Safety
///
/// - `regex_ptr` must be an [`Arc::as_ptr`] pointer to a live `Arc<Regex>` (strong count >= 1) for
///   the duration of this call.
/// - `eval_context` must point to a valid [`EvalContext`] whose `capture_locations` field is
///   exclusively accessible for the duration of this call.
/// - If `haystack_ptr` is non-null, it must point to `haystack_len` valid UTF-8 bytes that remain
///   live for the duration of this call (and at least as long as the caller uses the returned
///   `RawStr`).
unsafe extern "C" fn regexp_extract(
    regex_ptr: *const Regex,
    eval_context: *mut EvalContext,
    regex_id: usize,
    haystack_ptr: *const u8,
    haystack_len: usize,
    capture_index: usize,
) -> RawStr {
    if haystack_ptr.is_null() {
        return RawStr::none();
    }
    // SAFETY: Generated code embeds `Arc::as_ptr` for an `Arc<Regex>` stored in
    // `CompiledFn::typed_expr`, so it is live with strong count >= 1 during this call.
    let regex = unsafe { &*regex_ptr };
    // SAFETY: Project directly to `capture_locations` without creating `&mut EvalContext`,
    // keeping any `string_arena`-backed `haystack_ptr` valid under Stacked Borrows.
    let locations = unsafe {
        (*eval_context)
            .capture_locations
            .get_mut(regex_id, regex_ptr)
    };
    // SAFETY: The contract of CompiledFn::call requires a live UTF-8 string
    // pointer and its exact byte length for every present string input.
    let haystack = unsafe {
        std::str::from_utf8_unchecked(std::slice::from_raw_parts(haystack_ptr, haystack_len))
    };
    if regex.captures_read(locations, haystack).is_none() {
        return RawStr::none();
    }
    let Some((start, end)) = locations.get(capture_index) else {
        return RawStr::none();
    };
    RawStr::some(&haystack[start..end])
}

/// Runtime implementation called by generated code for the match shared by several
/// `RegexpExtract` calls.
///
/// Stores capture groups `0..num_groups` in `groups_ptr`, borrowed from the haystack like
/// `regexp_extract` results.
///
/// # Safety
///
/// - `regex_ptr` must be an [`Arc::as_ptr`] pointer to a live `Arc<Regex>` (strong count >= 1) for
///   the duration of this call.
/// - `eval_context` must point to a valid [`EvalContext`] whose `capture_locations` field is
///   exclusively accessible for the duration of this call.
/// - If `haystack_ptr` is non-null, it must point to `haystack_len` valid UTF-8 bytes that remain
///   live for the duration of this call (and at least as long as the caller reads the written
///   `RawStr` results).
/// - `groups_ptr` must be properly aligned and valid for writes of `num_groups` `RawStr` values
///   (the memory need not be initialized on entry; all `num_groups` slots are initialized on
///   return).
unsafe extern "C" fn regexp_extract_groups(
    regex_ptr: *const Regex,
    eval_context: *mut EvalContext,
    regex_id: usize,
    haystack_ptr: *const u8,
    haystack_len: usize,
    groups_ptr: *mut MaybeUninit<RawStr>,
    num_groups: usize,
) {
    // SAFETY: Generated code passes an aligned stack slot valid for writes of `num_groups`
    // `RawStr` values; using `MaybeUninit<RawStr>` avoids UB on the uninitialized stack slot.
    let groups = unsafe { std::slice::from_raw_parts_mut(groups_ptr, num_groups) };
    if haystack_ptr.is_null() {
        groups.fill(MaybeUninit::new(RawStr::none()));
        return;
    }
    // SAFETY: Generated code embeds `Arc::as_ptr` for an `Arc<Regex>` stored in
    // `CompiledFn::typed_expr`, so it is live with strong count >= 1 during this call.
    let regex = unsafe { &*regex_ptr };
    // SAFETY: Project directly to `capture_locations` without creating `&mut EvalContext`,
    // keeping any `string_arena`-backed `haystack_ptr` valid under Stacked Borrows.
    let locations = unsafe {
        (*eval_context)
            .capture_locations
            .get_mut(regex_id, regex_ptr)
    };
    // SAFETY: The contract of CompiledFn::call requires a live UTF-8 string
    // pointer and its exact byte length for every present string input.
    let haystack = unsafe {
        std::str::from_utf8_unchecked(std::slice::from_raw_parts(haystack_ptr, haystack_len))
    };
    if regex.captures_read(locations, haystack).is_none() {
        groups.fill(MaybeUninit::new(RawStr::none()));
        return;
    }
    for (index, group) in groups.iter_mut().enumerate() {
        group.write(
            locations
                .get(index)
                .map_or_else(RawStr::none, |(start, end)| {
                    RawStr::some(&haystack[start..end])
                }),
        );
    }
}

impl From<RegexpExtractFnCall> for FnCallEnum {
    fn from(call: RegexpExtractFnCall) -> Self {
        FnCallEnum::RegexpExtract(call)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::ast::{self, infer_types};
    use crate::compile::compile;
    use crate::types::VariableValue;

    #[test]
    fn test_infer_types_constrains_haystack_to_string() {
        let expression = ast::deserialize(r#"(REGEXP_EXTRACT message "([a-z]+)")"#).unwrap();

        let inferred_types = infer_types(&expression).unwrap();

        assert_eq!(
            inferred_types.get("message"),
            Some(&InferredTypeSet::STRING)
        );
    }

    #[test]
    fn test_infer_types_accepts_optional_capture_index() {
        for expression in [
            r#"(REGEXP_EXTRACT message "([a-z]+)")"#,
            r#"(REGEXP_EXTRACT message "([a-z]+)" 1u64)"#,
        ] {
            let expression = ast::deserialize(expression).unwrap();
            assert!(infer_types(&expression).is_ok());
        }

        for args in [
            vec![UntypedExpr::variable("message")],
            vec![
                UntypedExpr::variable("message"),
                UntypedExpr::literal("([a-z]+)"),
                UntypedExpr::literal(0u64),
                UntypedExpr::literal(1u64),
            ],
        ] {
            // Bypass call validation to exercise type inference on an invalid AST.
            let invalid_fn_call: InvalidFnCall =
                UntypedExpr::new_fn_call(Function::RegexpExtract, args).unwrap_err();
            assert!(matches!(
                invalid_fn_call,
                InvalidFnCall::InvalidNumberOfArguments { .. }
            ));
        }
    }

    #[test]
    fn test_compile_returns_borrowed_capture() {
        let expression =
            ast::deserialize(r#"(REGEXP_EXTRACT message "([a-z]+)-(\\d+)" 1u64)"#).unwrap();
        let variable_types = HashMap::from([("message", VarType::Str)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let haystack = "prefix user-123 suffix";
        let input = [VariableValue::some(haystack)];
        let output = unsafe { compiled.call(&input) };

        let extracted = unsafe { output.as_str() }.unwrap();
        assert_eq!(extracted, "user");
        assert_eq!(extracted.as_ptr(), haystack[7..].as_ptr());
    }

    #[test]
    fn test_compile_selects_capture_by_index() {
        let expression =
            ast::deserialize(r#"(REGEXP_EXTRACT message "([a-z]+)-(\\d+)" 2u64)"#).unwrap();
        let variable_types = HashMap::from([("message", VarType::Str)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let input = [VariableValue::some("user-123")];
        let output = unsafe { compiled.call(&input) };

        assert_eq!(unsafe { output.as_str() }, Some("123"));
    }

    #[test]
    fn test_compile_returns_none_without_capture() {
        let expression =
            ast::deserialize(r#"(REGEXP_EXTRACT message "([a-z]+)-(\\d+)" 0u64)"#).unwrap();
        let variable_types = HashMap::from([("message", VarType::Str)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let input = [VariableValue::some("no digits here")];
        let output = unsafe { compiled.call(&input) };

        assert_eq!(unsafe { output.as_str() }, None);
    }

    #[test]
    fn test_compile_propagates_none_haystack() {
        let expression = ast::deserialize(r#"(REGEXP_EXTRACT message "([a-z]+)" 0u64)"#).unwrap();
        let variable_types = HashMap::from([("message", VarType::Str)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let input = [VariableValue::none()];
        let output = unsafe { compiled.call(&input) };

        assert_eq!(unsafe { output.as_str() }, None);
    }

    #[test]
    fn test_compile_propagates_compile_time_none_haystack() {
        let expression = ast::deserialize(r#"(REGEXP_EXTRACT missing "([a-z]+)" 0u64)"#).unwrap();
        let mut compiled = compile(&expression, &HashMap::new()).unwrap().context();
        assert_eq!(compiled.result_type(), VarType::None);
        let output = unsafe { compiled.call(&[]) };

        assert_eq!(unsafe { output.as_str() }, None);
    }

    #[test]
    fn test_compile_distinguishes_empty_capture_from_none() {
        let expression = ast::deserialize(r#"(REGEXP_EXTRACT "b" "(a*)b" 1u64)"#).unwrap();
        let mut compiled = compile(&expression, &HashMap::new()).unwrap().context();
        let output = unsafe { compiled.call(&[]) };

        assert_eq!(unsafe { output.as_str() }, Some(""));
    }

    #[test]
    fn test_compile_omitted_group_defaults_to_full_match() {
        let expression = ast::deserialize(r#"(REGEXP_EXTRACT message "[a-z]+-\\d+")"#).unwrap();
        let variable_types = HashMap::from([("message", VarType::Str)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let input = [VariableValue::some("prefix user-123 suffix")];
        let output = unsafe { compiled.call(&input) };

        assert_eq!(unsafe { output.as_str() }, Some("user-123"));
    }

    #[test]
    fn test_compile_group_zero_returns_full_match_without_capture_groups() {
        let expression =
            ast::deserialize(r#"(REGEXP_EXTRACT message "[a-z]+-\\d+" 0u64)"#).unwrap();
        let variable_types = HashMap::from([("message", VarType::Str)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let input = [VariableValue::some("prefix user-123 suffix")];
        let output = unsafe { compiled.call(&input) };

        assert_eq!(unsafe { output.as_str() }, Some("user-123"));
    }

    #[test]
    fn test_compile_nested_calls_use_their_own_regexes() {
        let expression = ast::deserialize(
            r#"(REGEXP_EXTRACT
            (REGEXP_EXTRACT message "([a-z]+-\\d+)" 1u64)
            "([a-z]+)"
            1u64)"#,
        )
        .unwrap();
        let variable_types = HashMap::from([("message", VarType::Str)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let input = [VariableValue::some("id=user-123!")];
        let output = unsafe { compiled.call(&input) };

        assert_eq!(unsafe { output.as_str() }, Some("user"));
    }

    #[test]
    fn test_shared_match_extracts_each_group() {
        let pattern = r#"^(\\d+)\\.(\\d+)\\.(\\d+)\\.(\\d+)$"#;
        let expression = ast::deserialize(&format!(
            r#"(ADD (REGEXP_EXTRACT host "{pattern}" 1u64) (REGEXP_EXTRACT host "{pattern}" 2u64)
                (REGEXP_EXTRACT host "{pattern}" 3u64) (REGEXP_EXTRACT host "{pattern}" 4u64))"#
        ))
        .unwrap();
        let variable_types = HashMap::from([("host", VarType::Str)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let mut sum = |host| unsafe { compiled.call(&[host]).as_f64() };

        assert_eq!(sum(VariableValue::some("10.20.30.40")), Some(100.0));
        assert_eq!(sum(VariableValue::some("not-an-ip")), None);
        assert_eq!(sum(VariableValue::none()), None);
    }

    #[test]
    fn test_shared_match_handles_optional_repeated_and_missing_groups() {
        let expression = ast::deserialize(
            r#"(CONCAT "-" "false"
                (REGEXP_EXTRACT s "([a-z]+)(?:=(\\d+))?" 1u64)
                (REGEXP_EXTRACT s "([a-z]+)(?:=(\\d+))?" 2u64)
                (REGEXP_EXTRACT s "([a-z]+)(?:=(\\d+))?" 1u64))"#,
        )
        .unwrap();
        let variable_types = HashMap::from([("s", VarType::Str)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some("foo=42")]).as_str() },
            Some("foo-42-foo")
        );
        // Group 2 does not participate in the match.
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some("foo")]).as_str() },
            None
        );

        // Group 99 does not exist, and the remaining group 1 is not shared.
        let expression = ast::deserialize(
            r#"(IF (IS_NULL (REGEXP_EXTRACT s "([a-z]+)" 99u64))
                (REGEXP_EXTRACT s "([a-z]+)" 1u64)
                "bad")"#,
        )
        .unwrap();
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some("abc")]).as_str() },
            Some("abc")
        );
    }

    #[test]
    fn test_distinct_haystacks_are_not_shared() {
        let expression = ast::deserialize(
            r#"(CONCAT "-" "false" (REGEXP_EXTRACT a "([a-z]+)" 1u64) (REGEXP_EXTRACT b "([a-z]+)" 1u64))"#,
        )
        .unwrap();
        let variable_types = HashMap::from([("a", VarType::Str), ("b", VarType::Str)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        assert_eq!(
            unsafe {
                compiled
                    .call(&[VariableValue::some("foo1"), VariableValue::some("bar2")])
                    .as_str()
            },
            Some("foo-bar")
        );
    }

    #[test]
    fn test_high_capture_index_falls_back_to_unshared() {
        let empty_groups = "()".repeat(MAX_SHARED_GROUPS);
        let pattern = format!(r#"{empty_groups}(\\d+)-(\\d+)"#);
        let idx1 = MAX_SHARED_GROUPS + 1;
        let idx2 = MAX_SHARED_GROUPS + 2;
        let expression = ast::deserialize(&format!(
            r#"(ADD (REGEXP_EXTRACT s "{pattern}" {idx1}u64) (REGEXP_EXTRACT s "{pattern}" {idx2}u64))"#
        ))
        .unwrap();
        let variable_types = HashMap::from([("s", VarType::Str)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some("12-30")]).as_f64() },
            Some(42.0)
        );
    }

    #[test]
    fn test_concurrent_calls_use_their_own_capture_buffers() {
        let pattern = r#"^(\\d+)\\.(\\d+)$"#;
        let expression = ast::deserialize(&format!(
            r#"(ADD (REGEXP_EXTRACT s "{pattern}" 1u64) (REGEXP_EXTRACT s "{pattern}" 2u64))"#
        ))
        .unwrap();
        let variable_types = HashMap::from([("s", VarType::Str)]);
        let compiled = compile(&expression, &variable_types).unwrap();
        std::thread::scope(|scope| {
            for thread in 0..4u64 {
                let compiled = &compiled;
                scope.spawn(move || {
                    let mut compiled = compiled.context();
                    for row in 0..1_000u64 {
                        let input = format!("{thread}.{row}");
                        let sum = unsafe {
                            compiled
                                .call(&[VariableValue::some(input.as_str())])
                                .as_f64()
                        };
                        assert_eq!(sum, Some((thread + row) as f64));
                    }
                });
            }
        });
    }

    #[test]
    fn test_eval_context_reused_across_different_compiled_fns_and_drops() {
        let var_types = HashMap::from([("s", VarType::Str)]);
        let mut eval_ctx = EvalContext::new();

        let expr_two_groups = ast::deserialize(
            r#"(ADD (REGEXP_EXTRACT s "(\\d+)-(\\d+)" 1u64) (REGEXP_EXTRACT s "(\\d+)-(\\d+)" 2u64))"#,
        )
        .unwrap();
        let expr_four_groups = ast::deserialize(
            r#"(ADD (REGEXP_EXTRACT s "(\\d+)\\.(\\d+)\\.(\\d+)\\.(\\d+)" 1u64)
                    (REGEXP_EXTRACT s "(\\d+)\\.(\\d+)\\.(\\d+)\\.(\\d+)" 4u64))"#,
        )
        .unwrap();

        let fn_two = compile(&expr_two_groups, &var_types).unwrap();
        assert_eq!(
            unsafe {
                fn_two
                    .call(&[VariableValue::some("10-20")], &mut eval_ctx)
                    .as_f64()
            },
            Some(30.0)
        );
        // Drop `fn_two` before compiling `fn_four` to exercise Weak-guarded slot replacement.
        drop(fn_two);

        let fn_four = compile(&expr_four_groups, &var_types).unwrap();
        assert_eq!(
            unsafe {
                fn_four
                    .call(&[VariableValue::some("1.2.3.4")], &mut eval_ctx)
                    .as_f64()
            },
            Some(5.0)
        );
    }

    #[test]
    fn test_compile_rejects_invalid_pattern() {
        let expression = ast::deserialize(r#"(REGEXP_EXTRACT "anything" "(" 0u64)"#).unwrap();
        let error = compile(&expression, &HashMap::new()).err().unwrap();
        assert!(matches!(
            error,
            CompileError::InvalidRegex { pattern, .. } if pattern == "("
        ));
    }
}
