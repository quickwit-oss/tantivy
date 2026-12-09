//! `IF(condition, when_true, when_false)` selects one branch.
//!
//! The condition must be boolean and both branches are coerced to one common bool, string, or
//! numeric type. A null condition returns null. Otherwise only the selected branch's presence bit
//! controls the result; a null in the unselected branch is ignored. Both branch expressions are
//! lowered eagerly.

use std::collections::HashMap;

use cranelift::codegen::ir::Value as CraneliftValue;
use cranelift::frontend::FunctionBuilder;
use cranelift::prelude::{InstBuilder, types};

use super::add::with_float_fallback;
use crate::ast::{Function, InferredTypeSet, TypeError, UntypedExpr};
use crate::compile::{CompileError, LoweredValue, LoweringContext, TypedExpr, TypedExprAst};
use crate::functions::{FnCall, FnCallEnum};
use crate::types::VarType;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct IfFnCall {
    pub(crate) args: Box<[TypedExpr]>,
}

fn common_types(left: InferredTypeSet, right: InferredTypeSet) -> InferredTypeSet {
    if left.is_none() {
        return right;
    }
    if right.is_none() {
        return left;
    }
    let direct = left.intersect(right);
    if direct.is_none()
        && !left.intersect(InferredTypeSet::NUMERICAL).is_none()
        && !right.intersect(InferredTypeSet::NUMERICAL).is_none()
    {
        InferredTypeSet::F64
    } else {
        direct
    }
}
fn common_types_for_branches(
    left_expr: &UntypedExpr,
    left: InferredTypeSet,
    right_expr: &UntypedExpr,
    right: InferredTypeSet,
    target: InferredTypeSet,
) -> InferredTypeSet {
    let common = common_types(left, right);
    if !common.is_none() || !target.f64 {
        return common;
    }
    // Bridge a string function with a numeric branch (e.g. IF(flag, REGEXP_EXTRACT(...), 0)).
    let left_str_fn =
        left == InferredTypeSet::STRING && super::comparison::is_str_fn_expr(left_expr);
    let right_str_fn =
        right == InferredTypeSet::STRING && super::comparison::is_str_fn_expr(right_expr);
    if (left_str_fn && !right.intersect(InferredTypeSet::NUMERICAL).is_none())
        || (right_str_fn && !left.intersect(InferredTypeSet::NUMERICAL).is_none())
    {
        InferredTypeSet::F64
    } else {
        InferredTypeSet::NONE
    }
}

fn select_type(types: InferredTypeSet) -> VarType {
    if types.string {
        VarType::Str
    } else if types.boolean {
        VarType::Bool
    } else {
        super::add::select_return_type(with_float_fallback(
            types.intersect(InferredTypeSet::NUMERICAL),
        ))
    }
}

impl FnCall for IfFnCall {
    const ARG_COUNT: super::ArgumentCount = super::ArgumentCount::Exactly(3);

    fn infer_types<'a>(
        args: &'a [UntypedExpr],
        target: InferredTypeSet,
        inferred: &mut HashMap<&'a str, InferredTypeSet>,
    ) -> Result<InferredTypeSet, TypeError> {
        if args.len() != 3 {
            return Err(TypeError::InvalidNumberOfArguments {
                function: Function::If,
                expected: 3,
                got: args.len(),
            });
        }
        crate::ast::infer_types_aux(&args[0], InferredTypeSet::BOOLEAN, inferred)?;
        let left = crate::ast::infer_types_aux(&args[1], target, inferred)?;
        let right = crate::ast::infer_types_aux(&args[2], target, inferred)?;
        let combined = common_types_for_branches(&args[1], left, &args[2], right, target);
        let result = combined.intersect(target);
        if result.is_none() {
            return Err(TypeError::WrongFunctionReturnType {
                function: Function::If,
                expected: target,
                got: combined,
            });
        }
        Ok(result)
    }

    fn build_typed(args: Vec<TypedExpr>) -> Result<TypedExpr, CompileError> {
        let mut iter = args.into_iter();
        let condition = iter.next().unwrap();
        let when_true = iter.next().unwrap();
        let when_false = iter.next().unwrap();
        if condition.return_type != VarType::Bool {
            return Ok(TypedExpr::none());
        }
        let mut branch_types =
            common_types(when_true.compatible_types(), when_false.compatible_types());
        if branch_types.is_none()
            && ((when_true.is_str_fn() && when_false.return_type.is_numerical())
                || (when_false.is_str_fn() && when_true.return_type.is_numerical()))
        {
            // Bridge a string function with a numeric branch via Str -> F64 coercion.
            branch_types = InferredTypeSet::F64;
        }
        if branch_types.is_none() {
            return Ok(TypedExpr::none());
        }
        let return_type = select_type(branch_types);
        let coerce_branch = |branch: TypedExpr| {
            if branch.return_type == VarType::None {
                branch
            } else {
                branch.coerce(return_type)
            }
        };
        let when_true = coerce_branch(when_true);
        let when_false = coerce_branch(when_false);
        Ok(TypedExpr {
            return_type,
            ast: TypedExprAst::from_fn_call(IfFnCall {
                args: vec![condition, when_true, when_false].into_boxed_slice(),
            }),
        })
    }

    fn args_mut(&mut self) -> &mut [TypedExpr] {
        &mut self.args
    }

    fn serialize(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
        crate::compile::format_fn_call("IF", self.args.iter(), formatter)
    }
    fn emit_cranelift_ir(
        &self,
        return_type: VarType,
        context: &mut LoweringContext<'_>,
        builder: &mut FunctionBuilder<'_>,
    ) -> Result<LoweredValue, CompileError> {
        let condition = context.compile_expr(&self.args[0], builder)?;
        let when_true = context.compile_expr(&self.args[1], builder)?;
        let when_false = context.compile_expr(&self.args[2], builder)?;
        let true_value = branch_value(&self.args[1], when_true, return_type, builder);
        let false_value = branch_value(&self.args[2], when_false, return_type, builder);
        let value = builder
            .ins()
            .select(condition.value, true_value, false_value);
        let branch_present =
            builder
                .ins()
                .select(condition.value, when_true.is_present, when_false.is_present);
        let is_present = builder.ins().band(condition.is_present, branch_present);
        let string_len = if return_type == VarType::Str {
            builder
                .ins()
                .select(condition.value, when_true.string_len, when_false.string_len)
        } else {
            builder.ins().iconst(types::I64, 0)
        };
        Ok(LoweredValue {
            value,
            is_present,
            string_len,
        })
    }
}

/// Replaces an absent (`None` -> `I64`) branch value with a typed zero matching `return_type`.
fn branch_value(
    branch: &TypedExpr,
    lowered: LoweredValue,
    return_type: VarType,
    builder: &mut FunctionBuilder<'_>,
) -> CraneliftValue {
    if branch.return_type != VarType::None {
        return lowered.value;
    }
    match return_type {
        VarType::Bool => builder.ins().iconst(types::I8, 0),
        VarType::F64 => builder.ins().f64const(0.0),
        VarType::I64 | VarType::U64 | VarType::Str | VarType::None => lowered.value,
    }
}
impl From<IfFnCall> for FnCallEnum {
    fn from(call: IfFnCall) -> Self {
        FnCallEnum::If(call)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::deserialize;
    use crate::compile::compile;
    use crate::types::VariableValue;

    #[test]
    fn test_signature_and_values() {
        assert!(deserialize("(IF true 1i64)").is_err());
        for (expr, expected) in [("(IF true 7i64 9i64)", 7), ("(IF false 7i64 9i64)", 9)] {
            let expr = deserialize(expr).unwrap();
            let mut compiled = compile(&expr, &HashMap::new()).unwrap().context();
            assert_eq!(unsafe { compiled.call(&[]).as_i64() }, Some(expected));
        }
        let expr = deserialize("(IF true \"yes\" \"no\")").unwrap();
        let mut compiled = compile(&expr, &HashMap::new()).unwrap().context();
        assert_eq!(unsafe { compiled.call(&[]).as_str() }, Some("yes"));
    }

    #[test]
    fn test_only_selected_null_and_null_condition_propagate() {
        let expr = deserialize("(IF condition yes no)").unwrap();
        let types = HashMap::from([
            ("condition", VarType::Bool),
            ("yes", VarType::I64),
            ("no", VarType::I64),
        ]);
        let mut compiled = compile(&expr, &types).unwrap().context();
        assert_eq!(
            unsafe {
                compiled
                    .call(&[
                        VariableValue::some(true),
                        VariableValue::some(1i64),
                        VariableValue::none(),
                    ])
                    .as_i64()
            },
            Some(1)
        );
        assert_eq!(
            unsafe {
                compiled
                    .call(&[
                        VariableValue::some(false),
                        VariableValue::some(1i64),
                        VariableValue::none(),
                    ])
                    .as_i64()
            },
            None
        );
        assert_eq!(
            unsafe {
                compiled
                    .call(&[
                        VariableValue::none(),
                        VariableValue::some(1i64),
                        VariableValue::some(2i64),
                    ])
                    .as_i64()
            },
            None
        );
    }

    #[test]
    fn test_if_with_none_branch_and_absent_string_return() {
        let expression = deserialize("(IF cond \"abc\" none)").unwrap();
        let variable_types = HashMap::from([("cond", VarType::Bool)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some(true)]).as_str() },
            Some("abc")
        );
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some(false)]).as_str() },
            None
        );

        let expression = deserialize("(IF cond none 1.5f64)").unwrap();
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some(true)]).as_f64() },
            None
        );
        assert_eq!(
            unsafe { compiled.call(&[VariableValue::some(false)]).as_f64() },
            Some(1.5)
        );
    }
}
