// Adds takes an arbitrary number of arguments and adds them.
//
// The type of the addition is rather complex.
// We consider the possible types of all arguments, make an intersection of those, and
// pick the first available type with the order of priority i64, u64, f64.
//
// For instance (ADD mycol 1f64) where mycol is i64 will coerce
// 1f64 to 1i64 at compile time (because we have detected that the conversion was lossless), and the
// operation will run over integer.
//
// On the other hand, (ADD mycol 1.2f64) where mycol is i64 will coerce
// mycol to float dynamically (because 1.2f64 cannot be converted to u64 with loss).
//
// If any of the values of the arguments is NaN, the function return NaN.

use std::collections::HashMap;

use cranelift::prelude::{FunctionBuilder, InstBuilder, types};

use crate::ast::{Function, InferredTypeSet, TypeError, UntypedExpr};
use crate::compile::{
    CompileError, LoweredValue, LoweringContext, TypedExpr, TypedExprAst, TypedLiteral,
};
use crate::functions::{FnCall, FnCallEnum};
use crate::types::{SafeF64, VarType};

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct AddFnCall {
    pub(crate) args: Box<[TypedExpr]>,
}

impl FnCall for AddFnCall {
    const ARG_COUNT: super::ArgumentCount = super::ArgumentCount::Any;

    fn infer_types<'a>(
        args: &'a [UntypedExpr],
        target_type: InferredTypeSet,
        inferred_types: &mut HashMap<&'a str, InferredTypeSet>,
    ) -> Result<InferredTypeSet, TypeError> {
        if target_type.intersect(InferredTypeSet::NUMERICAL).is_none() {
            return Err(TypeError::WrongFunctionReturnType {
                function: Function::Add,
                expected: target_type,
                got: InferredTypeSet::NUMERICAL,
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
                function: Function::Add,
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
        if let Some(folded) = fold_add(return_type, &typed_args) {
            return Ok(folded);
        }
        Ok(TypedExpr {
            return_type,
            ast: TypedExprAst::from_fn_call(AddFnCall {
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
        crate::compile::format_fn_call("ADD", self.args.iter(), formatter)
    }

    fn emit_cranelift_ir(
        &self,
        return_type: VarType,
        context: &mut LoweringContext<'_>,
        builder: &mut FunctionBuilder<'_>,
    ) -> Result<LoweredValue, CompileError> {
        let mut sum = match return_type {
            VarType::U64 | VarType::I64 => builder.ins().iconst(types::I64, 0),
            VarType::F64 => builder.ins().f64const(0.0),
            _ => {
                return Err(CompileError::UnsupportedFunctionType {
                    function: Function::Add,
                    return_type,
                });
            }
        };
        let mut is_present = builder.ins().iconst(types::I8, 1);

        for arg in &self.args {
            let lowered = context.compile_expr(arg, builder)?;
            sum = match return_type {
                VarType::U64 | VarType::I64 => builder.ins().iadd(sum, lowered.value),
                VarType::F64 => builder.ins().fadd(sum, lowered.value),
                _ => unreachable!("the return type was checked above"),
            };
            is_present = builder.ins().band(is_present, lowered.is_present);
        }
        Ok(LoweredValue {
            value: sum,
            is_present,
            string_len: builder.ins().iconst(types::I64, 0),
        })
    }
}

/// Checks that every argument is numeric (or a string function coercible to `F64`), selects one
/// common numeric `VarType` (preferring `I64`, then `U64`, then `F64`), and coerces each argument
/// to that type. Returns `None` if any argument is absent or non-numeric.
pub(super) fn coerce_numerical_args(args: Vec<TypedExpr>) -> Option<(VarType, Vec<TypedExpr>)> {
    if args.iter().any(|arg| !arg.is_numeric_or_str_fn()) {
        return None;
    }
    let mut return_types = InferredTypeSet::NUMERICAL;
    for arg in &args {
        return_types = return_types.intersect(arg.compatible_numerical_types());
    }
    let return_type = select_return_type(with_float_fallback(return_types));
    let coerced = args
        .into_iter()
        .map(|arg| arg.coerce(return_type))
        .collect();
    Some((return_type, coerced))
}

pub(super) fn fold_f64_literal(val: f64) -> Option<TypedExpr> {
    // Preserve IEEE-754 signed zero (-0.0) and non-finite values by skipping folding.
    if val == 0.0 && val.is_sign_negative() {
        return None;
    }
    SafeF64::new(val).map(|safe| TypedExpr::from_typed_literal(TypedLiteral::F64(safe)))
}

fn fold_add(return_type: VarType, args: &[TypedExpr]) -> Option<TypedExpr> {
    if args.is_empty() {
        return Some(TypedExpr::from_typed_literal(TypedLiteral::I64(0)));
    }
    match return_type {
        VarType::I64 => {
            let mut sum = 0i64;
            for arg in args {
                let TypedExprAst::Literal(TypedLiteral::I64(v)) = arg.ast else {
                    return None;
                };
                sum = sum.wrapping_add(v);
            }
            Some(TypedExpr::from_typed_literal(TypedLiteral::I64(sum)))
        }
        VarType::U64 => {
            let mut sum = 0u64;
            for arg in args {
                let TypedExprAst::Literal(TypedLiteral::U64(v)) = arg.ast else {
                    return None;
                };
                sum = sum.wrapping_add(v);
            }
            Some(TypedExpr::from_typed_literal(TypedLiteral::U64(sum)))
        }
        VarType::F64 => {
            let mut sum = 0.0f64;
            for arg in args {
                let TypedExprAst::Literal(TypedLiteral::F64(v)) = arg.ast else {
                    return None;
                };
                sum += v.get();
            }
            fold_f64_literal(sum)
        }
        _ => None,
    }
}

pub(super) fn with_float_fallback(inferred_types: InferredTypeSet) -> InferredTypeSet {
    if inferred_types.is_none() {
        InferredTypeSet::F64
    } else {
        inferred_types
    }
}

pub(super) fn select_return_type(inferred_types: InferredTypeSet) -> VarType {
    if inferred_types.i64 {
        VarType::I64
    } else if inferred_types.u64 {
        VarType::U64
    } else {
        debug_assert!(inferred_types.f64);
        VarType::F64
    }
}

impl From<AddFnCall> for FnCallEnum {
    fn from(call: AddFnCall) -> Self {
        FnCallEnum::Add(call)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::ast::{Literal, infer_types};
    use crate::compile::{TypedExprAst, compile};
    use crate::types::VariableValue;

    #[test]
    fn test_infer_types_rejects_string_argument() {
        let expr = UntypedExpr::new_fn_call(
            Function::Add,
            vec![
                UntypedExpr::literal(Literal::try_from(1.0).unwrap()),
                UntypedExpr::literal("hello"),
            ],
        )
        .unwrap();
        let error = infer_types(&expr).unwrap_err();
        assert!(matches!(
            error,
            TypeError::InvalidLiteralType {
                literal: Literal::String(_),
                expected: InferredTypeSet::NUMERICAL,
            }
        ));
    }

    #[test]
    fn test_infer_types_constrains_variables_to_numerical() {
        let expr = UntypedExpr::new_fn_call(
            Function::Add,
            vec![UntypedExpr::variable("a"), UntypedExpr::variable("b")],
        )
        .unwrap();
        let inferred_types = infer_types(&expr).unwrap();
        assert_eq!(inferred_types.get("a"), Some(&InferredTypeSet::NUMERICAL));
        assert_eq!(inferred_types.get("b"), Some(&InferredTypeSet::NUMERICAL));
    }

    #[test]
    fn test_call_with_types_preserves_u64() {
        let variable_types = HashMap::from([("present", VarType::U64)]);
        let typed_expr = crate::typed_expr_from_str("(ADD present 1u64)", &variable_types);
        assert_eq!(typed_expr.return_type, VarType::U64);
        assert_eq!(
            typed_expr,
            TypedExpr {
                return_type: VarType::U64,
                ast: TypedExprAst::from_fn_call(AddFnCall {
                    args: vec![
                        TypedExprAst::variable("present", VarType::U64).with_type(VarType::U64),
                        TypedExpr::literal(1u64),
                    ]
                    .into_boxed_slice()
                }),
            }
        );
    }

    #[test]
    fn test_call_with_types_rematerializes_compatible_literal_as_u64() {
        let variable_types = HashMap::from([("present", VarType::U64)]);
        let typed_expr = crate::typed_expr_from_str("(ADD present 1i64)", &variable_types);

        assert_eq!(typed_expr.return_type, VarType::U64);
        assert_eq!(
            typed_expr,
            TypedExpr {
                return_type: VarType::U64,
                ast: TypedExprAst::from_fn_call(AddFnCall {
                    args: vec![
                        TypedExprAst::variable("present", VarType::U64).with_type(VarType::U64),
                        TypedExpr::literal(1u64),
                    ]
                    .into_boxed_slice()
                }),
            }
        );
    }

    #[test]
    fn test_call_with_types_rematerializes_integral_f64_literal_as_u64() {
        let variable_types = HashMap::from([("present", VarType::U64)]);
        let typed_expr = crate::typed_expr_from_str("(ADD 1.0f64 present)", &variable_types);

        assert_eq!(typed_expr.return_type, VarType::U64);
        let TypedExprAst::FnCall(FnCallEnum::Add(call)) = typed_expr.ast else {
            panic!("expected an ADD call");
        };
        assert_eq!(call.args[0], TypedExpr::literal(1u64));
    }

    #[test]
    fn test_call_with_types_rematerializes_compatible_literal_as_i64() {
        let variable_types = HashMap::from([("present", VarType::I64)]);
        let typed_expr = crate::typed_expr_from_str("(ADD present 1u64)", &variable_types);

        assert_eq!(typed_expr.return_type, VarType::I64);
        let TypedExprAst::FnCall(FnCallEnum::Add(call)) = typed_expr.ast else {
            panic!("expected an ADD call");
        };
        assert_eq!(call.args[1], TypedExpr::literal(1i64));
    }

    #[test]
    fn test_build_typed_folds_compatible_literals_to_i64() {
        let variable_types = HashMap::new();
        let typed_expr = crate::typed_expr_from_str("(ADD 1u64 2.0f64)", &variable_types);

        assert_eq!(typed_expr, TypedExpr::literal(3i64));
    }

    #[test]
    fn test_build_typed_nested_folded_literal_stays_u64() {
        let variable_types = HashMap::from([("present", VarType::U64)]);
        let typed_expr =
            crate::typed_expr_from_str("(ADD present (ADD 1i64 2i64))", &variable_types);

        assert_eq!(typed_expr.return_type, VarType::U64);
        let TypedExprAst::FnCall(FnCallEnum::Add(call)) = typed_expr.ast else {
            panic!("expected an ADD call");
        };
        assert_eq!(call.args[1], TypedExpr::literal(3u64));
    }

    #[test]
    fn test_build_typed_uses_u64_when_i64_is_not_possible() {
        let variable_types = HashMap::new();
        let expression = crate::ast::deserialize("(ADD 9223372036854775808u64)").unwrap();
        let typed_expr =
            crate::typed_expr_from_str("(ADD 9223372036854775808u64)", &variable_types);
        assert_eq!(typed_expr, TypedExpr::literal(9223372036854775808u64));

        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let output = unsafe { compiled.call(&[]) };

        assert_eq!(unsafe { output.as_u64() }, Some(9223372036854775808u64));
    }

    #[test]
    fn test_call_with_types_coerces_mixed_numbers_to_f64() {
        let variable_types = HashMap::from([("present", VarType::U64)]);
        let typed_expr = crate::typed_expr_from_str("(ADD present 1.2f64)", &variable_types);

        assert_eq!(typed_expr.return_type, VarType::F64);
        assert!(matches!(typed_expr.ast, TypedExprAst::FnCall(_)));
    }

    #[test]
    fn test_call_with_types_propagates_missing_variable() {
        let variable_types = HashMap::from([("present", VarType::U64)]);
        let typed_expr =
            crate::typed_expr_from_str("(ADD present (ADD 1u64 missing))", &variable_types);

        assert_eq!(typed_expr, TypedExpr::none());
    }

    #[test]
    fn test_compile_signed_add() {
        let expression = UntypedExpr::new_fn_call(
            Function::Add,
            vec![
                UntypedExpr::literal(-4i64),
                UntypedExpr::variable("myfield"),
            ],
        )
        .unwrap();
        let variable_types = HashMap::from([("myfield", VarType::I64)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let input = [VariableValue::some(-8i64)];
        let output = unsafe { compiled.call(&input) };

        assert_eq!(unsafe { output.as_i64() }, Some(-12));
    }

    #[test]
    fn test_compile_adds_i64_literal_to_u64_variable_without_float_coercion() {
        let variable_types = HashMap::from([("myfield", VarType::U64)]);
        let argument_orders = [
            vec![UntypedExpr::variable("myfield"), UntypedExpr::literal(1i64)],
            vec![UntypedExpr::literal(1i64), UntypedExpr::variable("myfield")],
        ];

        for args in argument_orders {
            let expression = UntypedExpr::new_fn_call(Function::Add, args).unwrap();
            let mut compiled = compile(&expression, &variable_types).unwrap().context();
            let input = [VariableValue::some(41u64)];
            let output = unsafe { compiled.call(&input) };
            assert_eq!(unsafe { output.as_u64() }, Some(42));
        }
    }

    #[test]
    fn test_compile_coerces_compatible_nested_add_to_u64() {
        let nested_literals = UntypedExpr::new_fn_call(
            Function::Add,
            vec![UntypedExpr::literal(1i64), UntypedExpr::literal(2u64)],
        )
        .unwrap();
        let expression = UntypedExpr::new_fn_call(
            Function::Add,
            vec![UntypedExpr::variable("myfield"), nested_literals],
        )
        .unwrap();
        let variable_types = HashMap::from([("myfield", VarType::U64)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let input = [VariableValue::some(39u64)];
        let output = unsafe { compiled.call(&input) };

        assert_eq!(unsafe { output.as_u64() }, Some(42));
    }

    #[test]
    fn test_compile_coerces_integers_to_float() {
        let expression = UntypedExpr::new_fn_call(
            Function::Add,
            vec![
                UntypedExpr::variable("myfield"),
                UntypedExpr::literal(-2i64),
                UntypedExpr::literal(Literal::try_from(0.5f64).unwrap()),
            ],
        )
        .unwrap();
        let variable_types = HashMap::from([("myfield", VarType::U64)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let input = [VariableValue::some(10u64)];
        let output = unsafe { compiled.call(&input) };

        assert_eq!(unsafe { output.as_f64() }, Some(8.5));
    }

    #[test]
    fn test_compile_loads_multiple_variable_slots() {
        let expression = UntypedExpr::new_fn_call(
            Function::Add,
            vec![UntypedExpr::variable("x"), UntypedExpr::variable("y")],
        )
        .unwrap();
        let variable_types = HashMap::from([("x", VarType::U64), ("y", VarType::F64)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let input = [VariableValue::some(10u64), VariableValue::some(0.5f64)];
        let output = unsafe { compiled.call(&input) };

        assert_eq!(unsafe { output.as_f64() }, Some(10.5));
    }

    #[test]
    fn test_compile_add_propagates_none_input() {
        let expression = crate::ast::deserialize(r#"(ADD x 0.5f64)"#).unwrap();
        let variable_types = HashMap::from([("x", VarType::U64)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let input = [VariableValue::none()];
        let output = unsafe { compiled.call(&input) };
        assert_eq!(unsafe { output.as_f64() }, None);
    }

    #[test]
    fn test_compile_u64_to_float_coercion_is_unsigned() {
        let expression = UntypedExpr::new_fn_call(
            Function::Add,
            vec![
                UntypedExpr::variable("x"),
                UntypedExpr::literal(Literal::try_from(0.5f64).unwrap()),
            ],
        )
        .unwrap();
        let variable_types = HashMap::from([("x", VarType::U64)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let input = [VariableValue::some(u64::MAX)];
        let output = unsafe { compiled.call(&input) };

        assert_eq!(unsafe { output.as_f64() }, Some(u64::MAX as f64 + 0.5));
    }

    #[test]
    fn test_compile_reuses_repeated_variable_slot() {
        let expression = UntypedExpr::new_fn_call(
            Function::Add,
            vec![
                UntypedExpr::variable("x"),
                UntypedExpr::variable("x"),
                UntypedExpr::literal(1u64),
            ],
        )
        .unwrap();
        let variable_types = HashMap::from([("x", VarType::U64)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let input = [VariableValue::some(4i64)];
        assert_eq!(compiled.inputs().len(), 1);
        assert_eq!(compiled.inputs()[0].variable_name.as_ref(), "x");
        assert_eq!(compiled.inputs()[0].r#type, VarType::U64);
        assert_eq!(compiled.inputs()[0].variable_id, 0);
        assert_eq!(compiled.result_type(), VarType::U64);
        let output = unsafe { compiled.call(&input) };

        assert_eq!(unsafe { output.as_u64() }, Some(9));
    }

    #[test]
    fn test_compile_can_coerce_variable_when_necessary() {
        let expression = UntypedExpr::new_fn_call(
            Function::Add,
            vec![
                UntypedExpr::variable("x"),
                UntypedExpr::literal(Literal::try_from(1.2f64).unwrap()),
            ],
        )
        .unwrap();
        let variable_types = HashMap::from([("x", VarType::U64)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        let input = [VariableValue::some(4u64)];
        assert_eq!(compiled.inputs().len(), 1);
        assert_eq!(compiled.inputs()[0].variable_name.as_ref(), "x");
        assert_eq!(compiled.inputs()[0].r#type, VarType::U64);
        assert_eq!(compiled.inputs()[0].variable_id, 0);
        assert_eq!(compiled.result_type(), VarType::F64);
        let output = unsafe { compiled.call(&input) };

        assert_eq!(unsafe { output.as_f64() }, Some(5.2f64));
    }

    #[test]
    fn test_compile_empty_add_uses_zero_identity() {
        let variable_types = HashMap::new();
        let typed_expr = crate::typed_expr_from_str("(ADD)", &variable_types);
        assert_eq!(typed_expr.return_type, VarType::I64);

        let expression = UntypedExpr::new_fn_call(Function::Add, Vec::new()).unwrap();
        let mut compiled = compile(&expression, &HashMap::new()).unwrap().context();
        let output = unsafe { compiled.call(&[]) };
        assert_eq!(unsafe { output.as_i64() }, Some(0));
    }

    #[test]
    fn test_no_variable_works() {
        let args = vec![
            UntypedExpr::literal(Literal::try_from(1.2f64).unwrap()),
            UntypedExpr::literal(1u64),
        ];
        let variable_types = HashMap::new();
        let typed_expr = crate::typed_expr_from_str("(ADD 1.2f64 1u64)", &variable_types);
        assert_eq!(typed_expr.return_type, VarType::F64);
        let expression = UntypedExpr::new_fn_call(Function::Add, args).unwrap();
        let mut compiled = compile(&expression, &HashMap::new()).unwrap().context();
        let output = unsafe { compiled.call(&[]) };
        assert_eq!(unsafe { output.as_f64() }, Some(2.2f64));
    }
}
