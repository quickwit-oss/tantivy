//! `IF(condition, when_true, when_false)` selects one branch.
//!
//! The condition must be boolean and both branches are coerced to one common bool, string, or
//! numeric type. A null condition returns null. Otherwise only the selected branch's presence bit
//! controls the result; a null in the unselected branch is ignored. Both branch expressions are
//! lowered eagerly.

use std::collections::HashMap;

use cranelift::frontend::FunctionBuilder;
use cranelift::prelude::{InstBuilder, types};

use super::add::with_float_fallback;
use crate::ast::{Function, InferredTypeSet, TypeError, UntypedExpr};
use crate::compile::{
    CompileError, CompileFnBuilder, LoweredValue, LoweringContext, TypedExpr, TypedExprAst,
};
use crate::functions::{FnCall, FnCallEnum};
use crate::types::VarType;

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct IfFnCall {
    args: Box<[TypedExpr]>,
}

/// Returns the types both branches can be converted to.
///
/// An absent branch (missing column) takes the other branch's types. Numerical branches without a
/// common type meet at `F64`.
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
    // This checks `target.f64` even when `target.string` is also set: root compilation uses
    // `InferredTypeSet::ALL` (no `compile_with_target`), so `IF` must bridge string-function +
    // numeric branches under `ALL` for `stats` and predicates like `GT`.
    let left_str_fn =
        left == InferredTypeSet::STRING && super::comparison::is_function_result(left_expr);
    let right_str_fn =
        right == InferredTypeSet::STRING && super::comparison::is_function_result(right_expr);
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
        // Both branches absent on this segment: propagate NONE instead of a type error.
        if left.is_none() && right.is_none() {
            return Ok(InferredTypeSet::NONE);
        }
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

    fn call_with_types(
        args: &[UntypedExpr],
        target: InferredTypeSet,
        context: &mut CompileFnBuilder<'_, '_>,
    ) -> Result<TypedExpr, CompileError> {
        Self::ARG_COUNT.validate(args)?;
        let condition = context.apply_types(&args[0], InferredTypeSet::BOOLEAN)?;
        // Absent or non-bool condition makes IF unconditionally null.
        if condition.return_type != VarType::Bool {
            return Ok(TypedExpr::none());
        }
        // When `target` accepts `f64`, allow any numerical branch (`i64`/`u64` columns or `CEIL`)
        // to infer and widen to `f64` instead of being dropped.
        let branch_target = if target.f64 {
            target.union(InferredTypeSet::NUMERICAL)
        } else {
            target
        };
        // A nested `IF` whose column has a mismatched type on this segment can fail branch
        // inference under a broad target (e.g. `ALL`); treat it as absent (`NONE`) on this
        // segment, matching top-level `IF` degradation below.
        let infer_branch = |branch: &UntypedExpr| match crate::ast::infer_type_with_variable_types(
            branch,
            branch_target,
            context.variable_types(),
        ) {
            Ok(types) => Ok(types),
            Err(TypeError::WrongFunctionReturnType { .. }) => Ok(InferredTypeSet::NONE),
            Err(err) => Err(err),
        };
        let left = infer_branch(&args[1])?;
        let right = infer_branch(&args[2])?;
        let combined = common_types_for_branches(&args[1], left, &args[2], right, target);
        let return_types = if !combined.intersect(target).is_none() {
            combined.intersect(target)
        } else if target.f64 && !combined.intersect(InferredTypeSet::NUMERICAL).is_none() {
            InferredTypeSet::F64
        } else {
            InferredTypeSet::NONE
        };
        // Incompatible or absent branches make IF absent on this segment.
        if return_types.is_none() {
            return Ok(TypedExpr::none());
        }
        let return_type = select_type(return_types);
        let branch_target = InferredTypeSet::singleton(return_type);
        // `coerce` gives absent branches the type of the other branch.
        let when_true = context
            .apply_types(&args[1], branch_target)?
            .coerce(return_type);
        let when_false = context
            .apply_types(&args[2], branch_target)?
            .coerce(return_type);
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
        let value = builder
            .ins()
            .select(condition.value, when_true.value, when_false.value);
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
    fn test_nested_if_with_mismatched_column_degrades_to_none() {
        let expression = deserialize(r#"(IF false (IF flag s0 "abc") "")"#).unwrap();
        let variable_types = HashMap::from([("s0", VarType::I64)]);
        let mut compiled = compile(&expression, &variable_types).unwrap().context();
        assert_eq!(unsafe { compiled.call(&[]).as_str() }, Some(""));
    }
}
