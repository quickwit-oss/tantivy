//! `SUBTRACT` subtracts one numeric expression from another.
//!
//! It accepts exactly two numeric arguments, `left` and `right`, and computes `left - right`.
//! Both operands are coerced to one common numeric type using the same rules as `ADD`: prefer a
//! common `i64`, then `u64`, and fall back to `f64` when the operands cannot be represented by one
//! integer type. Integer arithmetic uses two's-complement wrapping at 64 bits; floating-point
//! arithmetic preserves IEEE values such as NaN.
//!
//! Null propagation is strict: if either operand is absent, the result is absent.

use std::collections::HashMap;

use cranelift::prelude::{FunctionBuilder, InstBuilder, types};

use super::add::{coerce_numerical_args, fold_f64_literal, with_float_fallback};
use crate::ast::{Function, InferredTypeSet, TypeError, UntypedExpr};
use crate::compile::{
    CompileError, LoweredValue, LoweringContext, TypedExpr, TypedExprAst, TypedLiteral,
};
use crate::functions::{FnCall, FnCallEnum};
use crate::types::VarType;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SubtractFnCall {
    pub(crate) args: Box<[TypedExpr]>,
}

impl FnCall for SubtractFnCall {
    const ARG_COUNT: super::ArgumentCount = super::ArgumentCount::Exactly(2);

    fn infer_types<'a>(
        args: &'a [UntypedExpr],
        target_type: InferredTypeSet,
        inferred_types: &mut HashMap<&'a str, InferredTypeSet>,
    ) -> Result<InferredTypeSet, TypeError> {
        if target_type.intersect(InferredTypeSet::NUMERICAL).is_none() {
            return Err(TypeError::WrongFunctionReturnType {
                function: Function::Subtract,
                expected: target_type,
                got: InferredTypeSet::NUMERICAL,
            });
        }
        if args.len() != 2 {
            return Err(TypeError::InvalidNumberOfArguments {
                function: Function::Subtract,
                expected: 2,
                got: args.len(),
            });
        }

        let mut return_types = InferredTypeSet::NUMERICAL;
        for arg in args {
            let arg_types =
                crate::ast::infer_types_aux(arg, InferredTypeSet::NUMERICAL, inferred_types)?;
            return_types = return_types.intersect(arg_types);
        }
        return_types = with_float_fallback(return_types);
        let constrained_return_types = return_types.intersect(target_type);
        if constrained_return_types.is_none() {
            return Err(TypeError::WrongFunctionReturnType {
                function: Function::Subtract,
                expected: target_type,
                got: return_types,
            });
        }
        Ok(constrained_return_types)
    }

    fn build_typed(args: Vec<TypedExpr>) -> Result<TypedExpr, CompileError> {
        let Some((return_type, typed_args)) = coerce_numerical_args(args) else {
            return Ok(TypedExpr::none());
        };
        let folded = match (&typed_args[0].ast, &typed_args[1].ast) {
            (
                TypedExprAst::Literal(TypedLiteral::I64(a)),
                TypedExprAst::Literal(TypedLiteral::I64(b)),
            ) => Some(TypedExpr::from_typed_literal(TypedLiteral::I64(
                a.wrapping_sub(*b),
            ))),
            (
                TypedExprAst::Literal(TypedLiteral::U64(a)),
                TypedExprAst::Literal(TypedLiteral::U64(b)),
            ) => Some(TypedExpr::from_typed_literal(TypedLiteral::U64(
                a.wrapping_sub(*b),
            ))),
            (
                TypedExprAst::Literal(TypedLiteral::F64(a)),
                TypedExprAst::Literal(TypedLiteral::F64(b)),
            ) => fold_f64_literal(a.get() - b.get()),
            _ => None,
        };
        if let Some(folded) = folded {
            return Ok(folded);
        }
        Ok(TypedExpr {
            return_type,
            ast: TypedExprAst::from_fn_call(SubtractFnCall {
                args: typed_args.into_boxed_slice(),
            }),
        })
    }

    fn args(&self) -> &[TypedExpr] {
        &self.args
    }

    fn args_mut(&mut self) -> &mut [TypedExpr] {
        &mut self.args
    }

    fn serialize(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        crate::compile::format_fn_call("SUBTRACT", self.args.iter(), formatter)
    }

    fn emit_cranelift_ir(
        &self,
        return_type: VarType,
        context: &mut LoweringContext<'_>,
        builder: &mut FunctionBuilder<'_>,
    ) -> Result<LoweredValue, CompileError> {
        let left = context.compile_expr(&self.args[0], builder)?;
        let right = context.compile_expr(&self.args[1], builder)?;
        let value = match return_type {
            VarType::U64 | VarType::I64 => builder.ins().isub(left.value, right.value),
            VarType::F64 => builder.ins().fsub(left.value, right.value),
            _ => {
                return Err(CompileError::UnsupportedFunctionType {
                    function: Function::Subtract,
                    return_type,
                });
            }
        };
        let is_present = builder.ins().band(left.is_present, right.is_present);
        Ok(LoweredValue {
            value,
            is_present,
            string_len: builder.ins().iconst(types::I64, 0),
        })
    }
}

impl From<SubtractFnCall> for FnCallEnum {
    fn from(call: SubtractFnCall) -> Self {
        FnCallEnum::Subtract(call)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::{deserialize, infer_types};
    use crate::compile::compile;
    use crate::types::VariableValue;

    #[test]
    fn test_infer_types_requires_two_numeric_arguments() {
        let expression = deserialize("(SUBTRACT left right)").unwrap();
        let inferred_types = infer_types(&expression).unwrap();
        assert_eq!(
            inferred_types.get("left"),
            Some(&InferredTypeSet::NUMERICAL)
        );
        assert_eq!(
            inferred_types.get("right"),
            Some(&InferredTypeSet::NUMERICAL)
        );

        for expression in ["(SUBTRACT 1i64)", "(SUBTRACT 1i64 2i64 3i64)"] {
            assert!(deserialize(expression).is_err());
        }
    }

    #[test]
    fn test_signed_unsigned_and_float_subtraction() {
        let expression = deserialize("(SUBTRACT 7i64 10i64)").unwrap();
        let mut compiled = compile(&expression, &HashMap::new()).unwrap().context();
        assert_eq!(compiled.result_type(), VarType::I64);
        // SAFETY: The expression has no inputs and returns i64.
        assert_eq!(unsafe { compiled.call(&[]).as_i64() }, Some(-3));

        let expression = deserialize("(SUBTRACT 9223372036854775810u64 1u64)").unwrap();
        let mut compiled = compile(&expression, &HashMap::new()).unwrap().context();
        assert_eq!(compiled.result_type(), VarType::U64);
        // SAFETY: The expression has no inputs and returns u64.
        assert_eq!(
            unsafe { compiled.call(&[]).as_u64() },
            Some(9223372036854775809)
        );

        let expression = deserialize("(SUBTRACT 7.5f64 2f64)").unwrap();
        let mut compiled = compile(&expression, &HashMap::new()).unwrap().context();
        assert_eq!(compiled.result_type(), VarType::F64);
        // SAFETY: The expression has no inputs and returns f64.
        assert_eq!(unsafe { compiled.call(&[]).as_f64() }, Some(5.5));
    }

    #[test]
    fn test_unsigned_subtraction_wraps() {
        let expression = deserialize("(SUBTRACT value 1u64)").unwrap();
        let variable_types = HashMap::from([("value", VarType::U64)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();

        // SAFETY: The input and output types match the compiled signature.
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some(0u64)]).as_u64() },
            Some(u64::MAX)
        );
    }

    #[test]
    fn test_runtime_null_propagation_and_mixed_literal_coercion() {
        let expression = deserialize("(SUBTRACT value 1i64)").unwrap();
        let variable_types = HashMap::from([("value", VarType::U64)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        assert_eq!(compiled.result_type(), VarType::U64);

        // SAFETY: The input and output types match the compiled signature.
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some(5u64)]).as_u64() },
            Some(4)
        );
        // SAFETY: The input and output types match the compiled signature.
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::none()]).as_u64() },
            None
        );
    }

    #[test]
    fn test_compile_time_none_propagates() {
        let expression = deserialize("(SUBTRACT none 1i64)").unwrap();
        let mut compiled = compile(&expression, &HashMap::new()).unwrap().context();

        assert_eq!(compiled.result_type(), VarType::None);
        // SAFETY: The expression has no inputs and returns an absent value.
        assert_eq!(unsafe { compiled.call(&[]).as_i64() }, None);
    }

    #[test]
    fn test_compile_time_i64() {
        let expression = deserialize("(SUBTRACT 1u64 10u64)").unwrap();
        let mut compiled = compile(&expression, &HashMap::new()).unwrap().context();

        assert_eq!(compiled.result_type(), VarType::I64);
        // SAFETY: The expression has no inputs and returns an absent value.
        assert_eq!(unsafe { compiled.call(&[]).as_i64() }, Some(-9i64));
    }
}
