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

use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use cranelift::codegen::ir::{
    FuncRef, Function as CraneliftFunction, MemFlagsData, StackSlot, StackSlotData, StackSlotKind,
    Type, types,
};
use cranelift::frontend::FunctionBuilder;
use cranelift::prelude::{AbiParam, InstBuilder};
use cranelift_jit::{JITBuilder, JITModule};
use cranelift_module::{Linkage, Module};
use regex::{CaptureLocations, Regex};

use crate::ast::{Function, InferredTypeSet, Literal, TypeError, UntypedExpr};
use crate::compile::{
    CompileError, CompileFnBuilder, LoweredValue, LoweringContext, TypedExpr, TypedExprAst,
};
use crate::functions::{FnCall, FnCallEnum, InvalidFnCall};
use crate::types::VarType;

const SYMBOL: &str = "jitexpr_regexp_extract";
const MULTI_SYMBOL: &str = "jitexpr_regexp_extract_multi";
const CAPTURE_CACHE_SLOTS: usize = 8;

static NEXT_REGEX_ID: AtomicU64 = AtomicU64::new(1);

/// Compiled regex paired with a process-unique monotonic id so thread-local `CaptureLocations`
/// scratch entries cannot collide after a `Regex` is dropped and its address is reused.
#[derive(Debug)]
struct CompiledRegex {
    id: u64,
    regex: Regex,
}

impl CompiledRegex {
    fn new(regex: Regex) -> Self {
        let id = NEXT_REGEX_ID.fetch_add(1, Ordering::Relaxed);
        Self { id, regex }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct RegexpExtractFnCall {
    regex: Arc<CompiledRegex>,
    haystack: Box<TypedExpr>,
    capture_index: u64,
}

impl PartialEq for RegexpExtractFnCall {
    fn eq(&self, other: &Self) -> bool {
        self.regex.regex.as_str() == other.regex.regex.as_str()
            && self.haystack == other.haystack
            && self.capture_index == other.capture_index
    }
}

/// Pre-scanned deduplication plan for `REGEXP_EXTRACT` calls that share the same
/// `(haystack, pattern)` within one compiled expression.
///
/// Groups with 2+ calls run the regex once per evaluation into a Cranelift stack slot and let
/// every call in the group read its capture `(ptr, len)` directly from that slot.
pub(crate) struct RegexMatchPlan {
    groups: Vec<RegexMatchGroup>,
}

struct RegexMatchGroup {
    haystack: TypedExpr,
    pattern: String,
    capture_indices: Box<[u64]>,
    stack_slot: Option<StackSlot>,
}

struct MatchLookup {
    group_idx: usize,
    slot_idx: usize,
    indices_ptr: *const u64,
    num_indices: usize,
    stack_slot: Option<StackSlot>,
}

impl RegexMatchPlan {
    pub(crate) fn from_expr(expr: &mut TypedExpr) -> Self {
        let mut raw_groups: Vec<(TypedExpr, String, usize, Vec<u64>)> = Vec::new();
        collect_regexp_extracts(expr, &mut raw_groups);
        let groups = raw_groups
            .into_iter()
            .filter(|(_, _, count, _)| *count >= 2)
            .map(|(haystack, pattern, _, indices)| RegexMatchGroup {
                haystack,
                pattern,
                capture_indices: indices.into_boxed_slice(),
                stack_slot: None,
            })
            .collect();
        Self { groups }
    }

    /// Transfers ownership of the embedded capture-index tables so `CompiledFn` keeps them live.
    pub(crate) fn into_capture_index_tables(self) -> Vec<Box<[u64]>> {
        self.groups
            .into_iter()
            .map(|group| group.capture_indices)
            .collect()
    }

    fn lookup(
        &self,
        haystack: &TypedExpr,
        pattern: &str,
        capture_index: u64,
    ) -> Option<MatchLookup> {
        let (group_idx, group) = self
            .groups
            .iter()
            .enumerate()
            .find(|(_, g)| g.pattern == pattern && g.haystack == *haystack)?;
        let slot_idx = group
            .capture_indices
            .iter()
            .position(|&idx| idx == capture_index)?;
        Some(MatchLookup {
            group_idx,
            slot_idx,
            indices_ptr: group.capture_indices.as_ptr(),
            num_indices: group.capture_indices.len(),
            stack_slot: group.stack_slot,
        })
    }

    fn set_stack_slot(&mut self, group_idx: usize, stack_slot: StackSlot) {
        self.groups[group_idx].stack_slot = Some(stack_slot);
    }
}

fn collect_regexp_extracts(
    expr: &mut TypedExpr,
    groups: &mut Vec<(TypedExpr, String, usize, Vec<u64>)>,
) {
    match &mut expr.ast {
        TypedExprAst::Literal(_) | TypedExprAst::Variable(_) => {}
        TypedExprAst::Coerce { expr, .. } => collect_regexp_extracts(expr, groups),
        TypedExprAst::FnCall(fn_call) => {
            if let FnCallEnum::RegexpExtract(call) = fn_call {
                // Visit nested haystacks first so inner groups are registered before outer ones.
                collect_regexp_extracts(&mut call.haystack, groups);
                let pattern = call.regex.regex.as_str();
                if let Some((_, _, count, indices)) = groups
                    .iter_mut()
                    .find(|(h, p, _, _)| p == pattern && h == call.haystack.as_ref())
                {
                    *count += 1;
                    if !indices.contains(&call.capture_index) {
                        indices.push(call.capture_index);
                    }
                } else {
                    groups.push((
                        (*call.haystack).clone(),
                        pattern.to_string(),
                        1,
                        vec![call.capture_index],
                    ));
                }
            } else {
                for arg in fn_call.args_mut() {
                    collect_regexp_extracts(arg, groups);
                }
            }
        }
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

    fn call_with_types(
        args: &[UntypedExpr],
        _target_type_set: InferredTypeSet,
        context: &mut CompileFnBuilder<'_, '_>,
    ) -> Result<TypedExpr, CompileError> {
        Self::ARG_COUNT.validate(args)?;
        // Haystack is always STRING even when the parent coerces output to F64.
        let haystack = context.apply_types(&args[0], InferredTypeSet::STRING)?;
        if haystack.return_type != VarType::Str {
            return Ok(TypedExpr::none());
        }
        let UntypedExpr::Literal(Literal::String(pattern)) = &args[1] else {
            return Err(InvalidFnCall::ExpectedLiteral {
                argument: 2,
                expected: VarType::Str,
            }
            .into());
        };
        let regex = Arc::new(CompiledRegex::new(Regex::new(pattern).map_err(
            |source| CompileError::InvalidRegex {
                pattern: pattern.to_string(),
                source,
            },
        )?));

        let capture_index = match args.get(2) {
            None => 0,
            Some(UntypedExpr::Literal(Literal::U64(capture_index))) => *capture_index,
            Some(_) => {
                return Err(InvalidFnCall::ExpectedLiteral {
                    argument: 3,
                    expected: VarType::U64,
                }
                .into());
            }
        };

        Ok(TypedExpr {
            return_type: VarType::Str,
            ast: TypedExprAst::from_fn_call(RegexpExtractFnCall {
                regex,
                haystack: Box::new(haystack),
                capture_index,
            }),
        })
    }

    fn args_mut(&mut self) -> &mut [TypedExpr] {
        std::slice::from_mut(&mut self.haystack)
    }

    fn serialize(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(formatter, "REGEXP_EXTRACT {} ", self.haystack)?;
        crate::compile::format_string_literal(self.regex.regex.as_str(), formatter)?;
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

        if let Some(lookup) = context.regex_match_plan().lookup(
            &self.haystack,
            self.regex.regex.as_str(),
            self.capture_index,
        ) {
            let stack_slot = match lookup.stack_slot {
                Some(slot) => slot,
                None => {
                    let haystack = context.compile_expr(&self.haystack, builder)?;
                    let null = builder.ins().iconst(context.pointer_type(), 0);
                    let haystack_ptr =
                        builder
                            .ins()
                            .select(haystack.is_present, haystack.value, null);
                    let stack_size = lookup
                        .num_indices
                        .checked_mul(size_of::<RawStr>())
                        .and_then(|size| u32::try_from(size).ok())
                        .expect("REGEXP_EXTRACT multi-capture stack slot exceeds Cranelift limit");
                    let stack_slot = builder.create_sized_stack_slot(StackSlotData::new(
                        StackSlotKind::ExplicitSlot,
                        stack_size,
                        3,
                    ));
                    context
                        .regex_match_plan_mut()
                        .set_stack_slot(lookup.group_idx, stack_slot);
                    let out_slots_ptr =
                        builder
                            .ins()
                            .stack_addr(context.pointer_type(), stack_slot, 0);
                    let regex_ptr = builder
                        .ins()
                        .iconst(context.pointer_type(), Arc::as_ptr(&self.regex) as i64);
                    let indices_ptr = builder
                        .ins()
                        .iconst(context.pointer_type(), lookup.indices_ptr as usize as i64);
                    let num_indices = builder.ins().iconst(types::I64, lookup.num_indices as i64);
                    builder.ins().call(
                        context.native_functions().regexp_extract_multi(),
                        &[
                            regex_ptr,
                            haystack_ptr,
                            haystack.string_len,
                            indices_ptr,
                            num_indices,
                            out_slots_ptr,
                        ],
                    );
                    stack_slot
                }
            };
            let offset = i32::try_from(lookup.slot_idx * size_of::<RawStr>())
                .expect("REGEXP_EXTRACT slot offset exceeds i32");
            let slot_addr = builder
                .ins()
                .stack_addr(context.pointer_type(), stack_slot, offset);
            let value = builder.ins().load(
                context.pointer_type(),
                MemFlagsData::trusted(),
                slot_addr,
                0,
            );
            let string_len = builder
                .ins()
                .load(types::I64, MemFlagsData::trusted(), slot_addr, 8);
            let is_present =
                builder
                    .ins()
                    .icmp_imm_u(cranelift::prelude::IntCC::NotEqual, value, 0);
            return Ok(LoweredValue {
                value,
                is_present,
                string_len,
            });
        }

        let haystack = context.compile_expr(&self.haystack, builder)?;
        let null = builder.ins().iconst(context.pointer_type(), 0);
        let haystack_ptr = builder
            .ins()
            .select(haystack.is_present, haystack.value, null);
        let regex_ptr = builder
            .ins()
            .iconst(context.pointer_type(), Arc::as_ptr(&self.regex) as i64);
        let capture_index = builder.ins().iconst(types::I64, self.capture_index as i64);
        let call = builder.ins().call(
            context.native_functions().regexp_extract(),
            &[regex_ptr, haystack_ptr, haystack.string_len, capture_index],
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

pub(super) struct RegexpExtractNativeFunctions {
    pub(super) single: FuncRef,
    pub(super) multi: FuncRef,
}

pub(super) fn register_jit_symbol(jit_builder: &mut JITBuilder) {
    jit_builder.symbol(SYMBOL, regexp_extract as *const u8);
    jit_builder.symbol(MULTI_SYMBOL, regexp_extract_multi as *const u8);
}

pub(super) fn declare_native_functions(
    module: &mut JITModule,
    function: &mut CraneliftFunction,
    pointer_type: Type,
) -> Result<RegexpExtractNativeFunctions, CompileError> {
    let mut single_sig = module.make_signature();
    single_sig
        .params
        .extend(std::iter::repeat_n(AbiParam::new(pointer_type), 2));
    single_sig.params.push(AbiParam::new(types::I64));
    single_sig.params.push(AbiParam::new(types::I64));
    single_sig.returns.push(AbiParam::new(pointer_type));
    single_sig.returns.push(AbiParam::new(types::I64));
    let single_id = module.declare_function(SYMBOL, Linkage::Import, &single_sig)?;
    let single = module.declare_func_in_func(single_id, function);

    let mut multi_sig = module.make_signature();
    multi_sig.params.push(AbiParam::new(pointer_type)); // regex
    multi_sig.params.push(AbiParam::new(pointer_type)); // haystack_ptr
    multi_sig.params.push(AbiParam::new(types::I64)); // haystack_len
    multi_sig.params.push(AbiParam::new(pointer_type)); // capture_indices_ptr
    multi_sig.params.push(AbiParam::new(types::I64)); // num_indices
    multi_sig.params.push(AbiParam::new(pointer_type)); // out_slots_ptr
    let multi_id = module.declare_function(MULTI_SYMBOL, Linkage::Import, &multi_sig)?;
    let multi = module.declare_func_in_func(multi_id, function);

    Ok(RegexpExtractNativeFunctions { single, multi })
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

thread_local! {
    static CAPTURE_LOCATIONS_CACHE: RefCell<Vec<(u64, CaptureLocations)>> =
        const { RefCell::new(Vec::new()) };
}

/// Runs `f` with a reusable thread-local `CaptureLocations` buffer sized for `compiled`, avoiding
/// per-call heap allocations.
fn with_capture_locations<R>(
    compiled: &CompiledRegex,
    f: impl FnOnce(&mut CaptureLocations) -> R,
) -> R {
    CAPTURE_LOCATIONS_CACHE.with(|cache| {
        let mut cache = cache.borrow_mut();
        if let Some(pos) = cache.iter().position(|(id, _)| *id == compiled.id) {
            if pos != 0 {
                let entry = cache.remove(pos);
                cache.insert(0, entry);
            }
            return f(&mut cache[0].1);
        }
        if cache.len() >= CAPTURE_CACHE_SLOTS {
            cache.pop();
        }
        cache.insert(0, (compiled.id, compiled.regex.capture_locations()));
        f(&mut cache[0].1)
    })
}

/// Runtime implementation called by generated code for single-use `RegexpExtract`.
///
/// The JIT forwards a nullable UTF-8 pointer and byte length. The returned
/// pointer and length borrow directly from the haystack.
unsafe extern "C" fn regexp_extract(
    regex: *const CompiledRegex,
    haystack_ptr: *const u8,
    haystack_len: usize,
    capture_index: u64,
) -> RawStr {
    if haystack_ptr.is_null() {
        return RawStr::none();
    }
    let Ok(capture_index) = usize::try_from(capture_index) else {
        return RawStr::none();
    };
    // SAFETY: Generated code embeds a pointer to the Arc-owned CompiledRegex stored in
    // the typed expression retained by CompiledFn.
    let compiled = unsafe { &*regex };
    // SAFETY: The contract of CompiledFn::call requires a live UTF-8 string
    // pointer and its exact byte length for every present string input.
    let haystack = unsafe {
        std::str::from_utf8_unchecked(std::slice::from_raw_parts(haystack_ptr, haystack_len))
    };
    with_capture_locations(compiled, |locs| {
        compiled
            .regex
            .captures_read(locs, haystack)
            .and_then(|_| locs.get(capture_index))
            .map_or_else(RawStr::none, |(start, end)| {
                RawStr::some(&haystack[start..end])
            })
    })
}

/// Runtime implementation for deduplicated multi-capture `RegexpExtract` groups.
///
/// Runs `captures_read` once on `haystack` and writes one `RawStr` per requested capture index
/// into `out_slots_ptr`.
unsafe extern "C" fn regexp_extract_multi(
    regex: *const CompiledRegex,
    haystack_ptr: *const u8,
    haystack_len: usize,
    capture_indices_ptr: *const u64,
    num_indices: usize,
    out_slots_ptr: *mut RawStr,
) {
    // SAFETY: Generated code passes a live stack slot sized for `num_indices` RawStr entries.
    let out_slots = unsafe { std::slice::from_raw_parts_mut(out_slots_ptr, num_indices) };
    if haystack_ptr.is_null() {
        out_slots.fill(RawStr::none());
        return;
    }
    // SAFETY: Generated code passes a live Box<[u64]> slice owned by CompiledFn.
    let indices = unsafe { std::slice::from_raw_parts(capture_indices_ptr, num_indices) };
    // SAFETY: Generated code embeds a pointer to the Arc-owned CompiledRegex retained by
    // CompiledFn.
    let compiled = unsafe { &*regex };
    // SAFETY: The contract of CompiledFn::call requires a live UTF-8 string pointer and its exact
    // byte length for every present string input.
    let haystack = unsafe {
        std::str::from_utf8_unchecked(std::slice::from_raw_parts(haystack_ptr, haystack_len))
    };
    with_capture_locations(compiled, |locs| {
        if compiled.regex.captures_read(locs, haystack).is_none() {
            out_slots.fill(RawStr::none());
            return;
        }
        for (slot, &capture_index) in out_slots.iter_mut().zip(indices.iter()) {
            *slot = usize::try_from(capture_index)
                .ok()
                .and_then(|idx| locs.get(idx))
                .map_or_else(RawStr::none, |(start, end)| {
                    RawStr::some(&haystack[start..end])
                });
        }
    });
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
    fn test_multi_capture_cse_deduplicates_ipv4_sum() {
        let pat = r#"^(\\d+)\\.(\\d+)\\.(\\d+)\\.(\\d+)$"#;
        let expr_str = format!(
            r#"(ADD (REGEXP_EXTRACT host "{pat}" 1u64) (REGEXP_EXTRACT host "{pat}" 2u64) (REGEXP_EXTRACT host "{pat}" 3u64) (REGEXP_EXTRACT host "{pat}" 4u64))"#
        );
        let expression = ast::deserialize(&expr_str).unwrap();
        let variable_types = HashMap::from([("host", VarType::Str)]);

        let mut builder = CompileFnBuilder::new(&variable_types);
        let mut typed = builder.build_typed_expr(&expression).unwrap();
        let plan = RegexMatchPlan::from_expr(&mut typed);
        assert_eq!(plan.groups.len(), 1);
        assert_eq!(plan.groups[0].capture_indices.as_ref(), &[1, 2, 3, 4]);

        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        assert_eq!(
            unsafe {
                compiled
                    .call(&[VariableValue::some("10.20.30.40")])
                    .as_f64()
            },
            Some(100.0)
        );
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some("not-an-ip")]).as_f64() },
            None
        );
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::none()]).as_f64() },
            None
        );
    }

    #[test]
    fn test_multi_capture_cse_handles_optional_duplicate_and_oob_groups() {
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
        // Group 2 does not participate -> None propagates through CONCAT.
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some("foo")]).as_str() },
            None
        );

        // Out-of-bounds group paired with valid group returns None for the OOB group.
        let oob_expr = ast::deserialize(
            r#"(IF (IS_NULL (REGEXP_EXTRACT s "([a-z]+)" 99u64))
                (REGEXP_EXTRACT s "([a-z]+)" 1u64)
                "bad")"#,
        )
        .unwrap();
        let mut oob_compiled = compile(&oob_expr, &variable_types).unwrap().context();
        assert_eq!(
            unsafe { oob_compiled.call(&[VariableValue::some("abc")]).as_str() },
            Some("abc")
        );
    }

    #[test]
    fn test_distinct_haystacks_are_not_merged() {
        let expression = ast::deserialize(
            r#"(CONCAT "-" "false"
                (REGEXP_EXTRACT a "([a-z]+)" 1u64)
                (REGEXP_EXTRACT b "([a-z]+)" 1u64))"#,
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
    fn test_compile_rejects_invalid_pattern() {
        let expression = ast::deserialize(r#"(REGEXP_EXTRACT "anything" "(" 0u64)"#).unwrap();
        let error = compile(&expression, &HashMap::new()).err().unwrap();
        assert!(matches!(
            error,
            CompileError::InvalidRegex { pattern, .. } if pattern == "("
        ));
    }
}
