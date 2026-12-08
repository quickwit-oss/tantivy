//! `SUBSTRING_COUNT(haystack, needle)` counts non-overlapping substring occurrences.
//!
//! Both arguments are strings and null propagates. Matching is case-sensitive and byte-based;
//! `SUBSTRING_COUNT("aaaa", "aa")` is 2. An empty needle returns zero rather than counting string
//! boundaries.

use std::collections::HashMap;

use cranelift::codegen::ir::{FuncRef, Function as CraneliftFunction, Type, types};
use cranelift::frontend::FunctionBuilder;
use cranelift::prelude::{AbiParam, InstBuilder};
use cranelift_jit::{JITBuilder, JITModule};
use cranelift_module::{Linkage, Module};

use crate::ast::{Function, InferredTypeSet, TypeError, UntypedExpr};
use crate::compile::{
    CompileError, CompileFnBuilder, LoweredValue, LoweringContext, TypedExpr, TypedExprAst,
};
use crate::functions::{FnCall, FnCallEnum};
use crate::types::VarType;

const SYMBOL: &str = "jitexpr_substring_count";
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SubstringCountFnCall {
    args: Box<[TypedExpr]>,
}

impl FnCall for SubstringCountFnCall {
    const ARG_COUNT: super::ArgumentCount = super::ArgumentCount::Exactly(2);

    fn infer_types<'a>(
        args: &'a [UntypedExpr],
        target: InferredTypeSet,
        inferred: &mut HashMap<&'a str, InferredTypeSet>,
    ) -> Result<InferredTypeSet, TypeError> {
        let return_type = if target.i64 {
            InferredTypeSet::I64
        } else if target.f64 {
            // I64 results widen to F64 via apply_types when the parent requires F64.
            InferredTypeSet::F64
        } else {
            return Err(TypeError::WrongFunctionReturnType {
                function: Function::SubstringCount,
                expected: target,
                got: InferredTypeSet::I64,
            });
        };
        if args.len() != 2 {
            return Err(TypeError::InvalidNumberOfArguments {
                function: Function::SubstringCount,
                expected: 2,
                got: args.len(),
            });
        }
        for arg in args {
            crate::ast::infer_types_aux(arg, InferredTypeSet::STRING, inferred)?;
        }
        Ok(return_type)
    }
    fn call_with_types(
        args: &[UntypedExpr],
        _target: InferredTypeSet,
        context: &mut CompileFnBuilder<'_, '_>,
    ) -> Result<TypedExpr, CompileError> {
        Self::ARG_COUNT.validate(args)?;
        let args = args
            .iter()
            .map(|arg| context.apply_types(arg, InferredTypeSet::STRING))
            .collect::<Result<Vec<_>, _>>()?;
        // Guard against absent or incompatible argument types before emitting IR.
        if args.iter().any(|arg| arg.return_type != VarType::Str) {
            return Ok(TypedExpr::none());
        }
        Ok(TypedExpr {
            return_type: VarType::I64,
            ast: TypedExprAst::from_fn_call(SubstringCountFnCall {
                args: args.into_boxed_slice(),
            }),
        })
    }
    fn args_mut(&mut self) -> &mut [TypedExpr] {
        &mut self.args
    }
    fn serialize(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        crate::compile::format_fn_call("SUBSTRING_COUNT", self.args.iter(), formatter)
    }
    fn emit_cranelift_ir(
        &self,
        _return_type: VarType,
        context: &mut LoweringContext<'_>,
        builder: &mut FunctionBuilder<'_>,
    ) -> Result<LoweredValue, CompileError> {
        let haystack = context.compile_expr(&self.args[0], builder)?;
        let needle = context.compile_expr(&self.args[1], builder)?;
        // The native helper relies on absent strings being passed as null pointers.
        let null = builder.ins().iconst(context.pointer_type(), 0);
        let haystack_ptr = builder
            .ins()
            .select(haystack.is_present, haystack.value, null);
        let needle_ptr = builder.ins().select(needle.is_present, needle.value, null);
        let call = builder.ins().call(
            context.native_functions().substring_count(),
            &[
                haystack_ptr,
                haystack.string_len,
                needle_ptr,
                needle.string_len,
            ],
        );
        let value = builder.inst_results(call)[0];
        let is_present = builder.ins().band(haystack.is_present, needle.is_present);
        Ok(LoweredValue {
            value,
            is_present,
            string_len: builder.ins().iconst(types::I64, 0),
        })
    }
}
pub(super) fn register_jit_symbol(builder: &mut JITBuilder) {
    builder.symbol(SYMBOL, substring_count as *const u8);
}
pub(super) fn declare_native_function(
    module: &mut JITModule,
    function: &mut CraneliftFunction,
    pointer: Type,
) -> Result<FuncRef, CompileError> {
    let mut signature = module.make_signature();
    signature.params.extend([
        AbiParam::new(pointer),
        AbiParam::new(types::I64),
        AbiParam::new(pointer),
        AbiParam::new(types::I64),
    ]);
    signature.returns.push(AbiParam::new(types::I64));
    let id = module.declare_function(SYMBOL, Linkage::Import, &signature)?;
    Ok(module.declare_func_in_func(id, function))
}
/// # Safety
///
/// Each pointer is either null (absent string) or points to `len` readable bytes.
/// The result is ignored by generated code when either argument is absent.
unsafe extern "C" fn substring_count(
    haystack: *const u8,
    haystack_len: usize,
    needle: *const u8,
    needle_len: usize,
) -> i64 {
    if haystack.is_null() || needle.is_null() || needle_len == 0 {
        return 0;
    }
    // SAFETY: Both pointers are non-null, so generated code passes live strings with
    // their exact byte lengths.
    let haystack = unsafe { std::slice::from_raw_parts(haystack, haystack_len) };
    // SAFETY: See above.
    let needle = unsafe { std::slice::from_raw_parts(needle, needle_len) };
    let mut count = 0i64;
    let mut rest = haystack;
    while needle.len() <= rest.len() {
        let Some(pos) = rest
            .windows(needle.len())
            .position(|window| window == needle)
        else {
            break;
        };
        count += 1;
        rest = &rest[pos + needle.len()..];
    }
    count
}
impl From<SubstringCountFnCall> for FnCallEnum {
    fn from(call: SubstringCountFnCall) -> Self {
        FnCallEnum::SubstringCount(call)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::deserialize;
    use crate::compile::compile;
    use crate::types::VariableValue;
    fn eval(expr: &str) -> Option<i64> {
        let expr = deserialize(expr).unwrap();
        let mut compiled = compile(&expr, &HashMap::new()).unwrap().context();
        unsafe { compiled.call(&[]).as_i64() }
    }
    #[test]
    fn test_signature_and_counts() {
        assert!(deserialize("(SUBSTRING_COUNT \"a\")").is_err());
        assert_eq!(eval("(SUBSTRING_COUNT \"aaaa\" \"aa\")"), Some(2));
        assert_eq!(eval("(SUBSTRING_COUNT \"Abab\" \"ab\")"), Some(1));
        assert_eq!(eval("(SUBSTRING_COUNT \"abc\" \"\")"), Some(0));
    }
    #[test]
    fn test_runtime_null() {
        let expr = deserialize("(SUBSTRING_COUNT text needle)").unwrap();
        let mut compiled = compile(
            &expr,
            &HashMap::from([("text", VarType::Str), ("needle", VarType::Str)]),
        )
        .unwrap()
        .context();
        assert_eq!(
            unsafe {
                compiled
                    .call(&[VariableValue::some("abc"), VariableValue::none()])
                    .as_i64()
            },
            None
        );
    }
    #[test]
    fn test_runtime_null_haystack() {
        let expr = deserialize("(SUBSTRING_COUNT text \"a\")").unwrap();
        let mut compiled = compile(&expr, &HashMap::from([("text", VarType::Str)]))
            .unwrap()
            .context();
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::none()]).as_i64() },
            None
        );
    }
}
