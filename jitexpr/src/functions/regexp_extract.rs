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
use std::ops::Deref;
use std::sync::Arc;

use cranelift::codegen::ir::{
    FuncRef, Function as CraneliftFunction, StackSlot, StackSlotData, StackSlotKind, Type, types,
};
use cranelift::frontend::FunctionBuilder;
use cranelift::prelude::{AbiParam, InstBuilder};
use cranelift_jit::{JITBuilder, JITModule};
use cranelift_module::{Linkage, Module};
use regex::{CaptureLocations, Regex};
use thread_local::ThreadLocal;

use crate::ast::{Function, InferredTypeSet, Literal, TypeError, UntypedExpr};
use crate::compile::{
    CompileError, CompileFnBuilder, LoweredValue, LoweringContext, TypedExpr, TypedExprAst,
};
use crate::functions::{FnCall, FnCallEnum, InvalidFnCall};
use crate::types::VarType;

const SYMBOL: &str = "jitexpr_regexp_extract";
const GROUPS_SYMBOL: &str = "jitexpr_regexp_extract_groups";

/// A regex with one reusable `CaptureLocations` buffer per thread, so matching does not allocate.
#[derive(Debug)]
struct CachedRegex {
    regex: Regex,
    locations: ThreadLocal<RefCell<CaptureLocations>>,
}

impl CachedRegex {
    fn new(regex: Regex) -> Self {
        Self {
            regex,
            locations: ThreadLocal::new(),
        }
    }

    /// Matches `haystack` and calls `f` with the capture groups, or `None` if it does not match.
    fn with_captures<R>(
        &self,
        haystack: &str,
        f: impl FnOnce(Option<&CaptureLocations>) -> R,
    ) -> R {
        let mut locations = self
            .locations
            .get_or(|| RefCell::new(self.regex.capture_locations()))
            .borrow_mut();
        let matched = self.regex.captures_read(&mut locations, haystack).is_some();
        f(matched.then_some(&*locations))
    }
}

impl Deref for CachedRegex {
    type Target = Regex;

    fn deref(&self) -> &Regex {
        &self.regex
    }
}

#[derive(Clone, Debug)]
pub(crate) struct RegexpExtractFnCall {
    regex: Arc<CachedRegex>,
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
        let regex = Arc::new(CachedRegex::new(Regex::new(pattern).map_err(|source| {
            CompileError::InvalidRegex {
                pattern: pattern.to_string(),
                source,
            }
        })?));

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

        if let Some(index) = context.regex_matches().find(self) {
            let shared = &context.regex_matches().shared[index];
            let groups = match shared.groups {
                Some(groups) => groups,
                None => {
                    let groups = self.emit_match_groups(shared.num_groups, context, builder)?;
                    context.regex_matches().shared[index].groups = Some(groups);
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

impl RegexpExtractFnCall {
    /// Emits the single match shared by the calls on this `(haystack, pattern)`, which stores
    /// capture groups `0..num_groups` in a new stack slot.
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
            .expect("the regex size limit bounds the number of capture groups");
        let groups = builder.create_sized_stack_slot(StackSlotData::new(
            StackSlotKind::ExplicitSlot,
            size,
            3,
        ));
        let groups_ptr = builder.ins().stack_addr(context.pointer_type(), groups, 0);
        let regex_ptr = builder
            .ins()
            .iconst(context.pointer_type(), Arc::as_ptr(&self.regex) as i64);
        let num_groups = builder.ins().iconst(types::I64, num_groups as i64);
        builder.ins().call(
            context.native_functions().regexp_extract_groups(),
            &[
                regex_ptr,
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
        let offset = self.capture_index as usize * size_of::<RawStr>();
        let value = builder
            .ins()
            .stack_load(pointer_type, pointer_type, groups, offset as i32);
        let string_len =
            builder
                .ins()
                .stack_load(pointer_type, types::I64, groups, (offset + 8) as i32);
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

/// The `REGEXP_EXTRACT` calls of an expression that share their `(haystack, pattern)` with
/// another call, so that each such pair is matched once per evaluation instead of once per call.
///
/// The first call lowered emits the match into a stack slot; the others load their group from it.
/// This is sound because lowering emits straight-line code, so the match dominates every later
/// call (see `LoweringContext::string_arena_ptr`).
pub(crate) struct RegexMatches {
    shared: Vec<SharedMatch>,
}

struct SharedMatch {
    haystack: TypedExpr,
    pattern: Arc<CachedRegex>,
    /// One more than the highest capture index extracted.
    num_groups: usize,
    num_calls: usize,
    /// The stack slot holding the groups, once the match is emitted.
    groups: Option<StackSlot>,
}

impl RegexMatches {
    /// Collects the shared matches of `expression`, which is not modified.
    pub(crate) fn new(expression: &mut TypedExpr) -> Self {
        let mut matches = RegexMatches { shared: Vec::new() };
        matches.collect(expression);
        matches.shared.retain(|shared| shared.num_calls >= 2);
        matches
    }

    fn collect(&mut self, expression: &mut TypedExpr) {
        match &mut expression.ast {
            TypedExprAst::Literal(_) | TypedExprAst::Variable(_) => {}
            TypedExprAst::Coerce { expr, .. } => self.collect(expr),
            TypedExprAst::FnCall(fn_call) => {
                for arg in fn_call.args_mut() {
                    self.collect(arg);
                }
                if let FnCallEnum::RegexpExtract(call) = fn_call {
                    self.add(call);
                }
            }
        }
    }

    fn add(&mut self, call: &RegexpExtractFnCall) {
        // Groups the pattern does not have are always null: such calls keep the unshared path.
        let Some(num_groups) = usize::try_from(call.capture_index)
            .ok()
            .filter(|&index| index < call.regex.captures_len())
            .map(|index| index + 1)
        else {
            return;
        };
        if let Some(index) = self.position(call) {
            let shared = &mut self.shared[index];
            shared.num_groups = shared.num_groups.max(num_groups);
            shared.num_calls += 1;
        } else {
            self.shared.push(SharedMatch {
                haystack: (*call.haystack).clone(),
                pattern: Arc::clone(&call.regex),
                num_groups,
                num_calls: 1,
                groups: None,
            });
        }
    }

    fn position(&self, call: &RegexpExtractFnCall) -> Option<usize> {
        self.shared.iter().position(|shared| {
            shared.pattern.as_str() == call.regex.as_str() && shared.haystack == *call.haystack
        })
    }

    /// Returns the shared match providing the group extracted by `call`, if any.
    fn find(&self, call: &RegexpExtractFnCall) -> Option<usize> {
        self.position(call)
            .filter(|&index| call.capture_index < self.shared[index].num_groups as u64)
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
    signature
        .params
        .extend(std::iter::repeat_n(AbiParam::new(pointer_type), 2));
    signature.params.push(AbiParam::new(types::I64));
    signature.params.push(AbiParam::new(pointer_type));
    signature.params.push(AbiParam::new(types::I64));
    let function_id = module.declare_function(GROUPS_SYMBOL, Linkage::Import, &signature)?;
    Ok(module.declare_func_in_func(function_id, function))
}

pub(super) fn declare_native_function(
    module: &mut JITModule,
    function: &mut CraneliftFunction,
    pointer_type: Type,
) -> Result<FuncRef, CompileError> {
    let mut signature = module.make_signature();
    signature
        .params
        .extend(std::iter::repeat_n(AbiParam::new(pointer_type), 2));
    signature.params.push(AbiParam::new(types::I64));
    signature.params.push(AbiParam::new(types::I64));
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

/// Runtime implementation called by generated code for `RegexpExtract`.
///
/// The JIT forwards a nullable UTF-8 pointer and byte length. The returned
/// pointer and length borrow directly from the haystack.
unsafe extern "C" fn regexp_extract(
    regex: *const CachedRegex,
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
    // SAFETY: Generated code embeds a pointer to the Arc-owned regex stored in
    // the typed expression retained by CompiledFn.
    let regex = unsafe { &*regex };
    // SAFETY: The contract of CompiledFn::call requires a live UTF-8 string
    // pointer and its exact byte length for every present string input.
    let haystack = unsafe {
        std::str::from_utf8_unchecked(std::slice::from_raw_parts(haystack_ptr, haystack_len))
    };
    regex.with_captures(haystack, |captures| {
        captures
            .and_then(|captures| captures.get(capture_index))
            .map_or_else(RawStr::none, |(start, end)| {
                RawStr::some(&haystack[start..end])
            })
    })
}

/// Runtime implementation called by generated code for the match shared by several
/// `RegexpExtract` calls.
///
/// Stores capture groups `0..num_groups` in `groups_ptr`, borrowed from the haystack like
/// `regexp_extract` results.
unsafe extern "C" fn regexp_extract_groups(
    regex: *const CachedRegex,
    haystack_ptr: *const u8,
    haystack_len: usize,
    groups_ptr: *mut RawStr,
    num_groups: usize,
) {
    // SAFETY: Generated code passes a stack slot sized for `num_groups` results.
    let groups = unsafe { std::slice::from_raw_parts_mut(groups_ptr, num_groups) };
    groups.fill(RawStr::none());
    if haystack_ptr.is_null() {
        return;
    }
    // SAFETY: Generated code embeds a pointer to the Arc-owned regex stored in
    // the typed expression retained by CompiledFn.
    let regex = unsafe { &*regex };
    // SAFETY: The contract of CompiledFn::call requires a live UTF-8 string
    // pointer and its exact byte length for every present string input.
    let haystack = unsafe {
        std::str::from_utf8_unchecked(std::slice::from_raw_parts(haystack_ptr, haystack_len))
    };
    regex.with_captures(haystack, |captures| {
        let Some(captures) = captures else {
            return;
        };
        for (index, group) in groups.iter_mut().enumerate() {
            if let Some((start, end)) = captures.get(index) {
                *group = RawStr::some(&haystack[start..end]);
            }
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
    fn test_compile_rejects_invalid_pattern() {
        let expression = ast::deserialize(r#"(REGEXP_EXTRACT "anything" "(" 0u64)"#).unwrap();
        let error = compile(&expression, &HashMap::new()).err().unwrap();
        assert!(matches!(
            error,
            CompileError::InvalidRegex { pattern, .. } if pattern == "("
        ));
    }
}
