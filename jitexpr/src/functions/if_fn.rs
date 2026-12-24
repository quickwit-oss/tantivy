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

/// Converts a typed branch to `return_type`, or makes it absent if its type cannot be converted.
///
/// An absent branch gets the type of the other branch.
fn coerce_branch(branch: TypedExpr, return_type: VarType) -> TypedExpr {
    let branch_type = branch.return_type;
    let convertible = branch_type == return_type
        || branch_type == VarType::None
        || (branch_type.is_numerical() && return_type.is_numerical())
        || (branch_type == VarType::Str && return_type == VarType::F64);
    if convertible {
        branch.coerce(return_type)
    } else {
        TypedExpr::none().coerce(return_type)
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
        // Propagate the resolved branch type back into the branches so variables constrained by
        // their sibling branch (e.g. `s0` in `(IF flag s0 "abc")`) receive the narrowed type.
        // Numerical results widen to `NUMERICAL` because any numeric column can promote to `f64`,
        // and a coercible string-function branch can bridge with a numeric sibling when
        // `target.f64` (including across nested `IF`s).
        let has_coercible_str = target.f64
            && ((left == InferredTypeSet::STRING
                && super::comparison::is_function_result(&args[1]))
                || (right == InferredTypeSet::STRING
                    && super::comparison::is_function_result(&args[2])));
        let narrowed_target =
            if !result.intersect(InferredTypeSet::NUMERICAL).is_none() || has_coercible_str {
                result.union(InferredTypeSet::NUMERICAL)
            } else {
                result
            };
        if narrowed_target != target {
            crate::ast::infer_types_aux(&args[1], narrowed_target, inferred)?;
            crate::ast::infer_types_aux(&args[2], narrowed_target, inferred)?;
        }
        Ok(result)
    }

    fn call_with_types(
        args: &[UntypedExpr],
        target: InferredTypeSet,
        context: &mut CompileFnBuilder<'_, '_>,
    ) -> Result<TypedExpr, CompileError> {
        Self::ARG_COUNT.validate(args)?;
        let condition = context.apply_types_or_none(&args[0], InferredTypeSet::BOOLEAN)?;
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
        // A branch that cannot be typed with the column types of this segment is absent.
        let left = context.segment_types(&args[1], branch_target);
        let right = context.segment_types(&args[2], branch_target);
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
        let when_true = coerce_branch(
            context.apply_types_or_none(&args[1], branch_target)?,
            return_type,
        );
        let when_false = coerce_branch(
            context.apply_types_or_none(&args[2], branch_target)?,
            return_type,
        );
        Ok(TypedExpr {
            return_type,
            ast: TypedExprAst::from_fn_call(IfFnCall {
                args: vec![condition, when_true, when_false].into_boxed_slice(),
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

    /// Evaluates `expression` with `columns` (name, type, value), and passes the result type and
    /// value to `check`.
    fn eval_with_columns(
        expression: &str,
        columns: &[(&str, VarType, VariableValue)],
        check: impl FnOnce(VarType, VariableValue),
    ) {
        let expression = deserialize(expression).unwrap();
        assert!(crate::ast::infer_types(&expression).is_ok());
        let variable_types: HashMap<&str, VarType> =
            columns.iter().map(|(name, ty, _)| (*name, *ty)).collect();
        let compiled = compile(&expression, &variable_types).unwrap();
        let args: Vec<VariableValue> = compiled
            .inputs()
            .iter()
            .map(|input| {
                columns
                    .iter()
                    .find(|(name, ..)| *name == input.variable_name.as_ref())
                    .map(|(.., value)| *value)
                    .unwrap()
            })
            .collect();
        let result_type = compiled.result_type();
        let mut compiled = compiled.context();
        // SAFETY: `args` follows `compiled.inputs()`, with values matching the column types.
        check(result_type, unsafe { compiled.call(&args) });
    }

    // Found by the property tests: a column whose segment type violates the expression's static
    // type constraints is dropped (treated as missing on this segment) so enclosing `IF`s keep
    // their static return type instead of failing compilation or hijacking to the mismatched type.
    #[test]
    fn test_nested_if_with_unexpected_column_types_is_absent() {
        // `s0` is statically Str (paired with `"-3.5"`), so a Bool column `s0` is absent on this
        // segment and the expression stays Str (not Bool).
        eval_with_columns(
            r#"(IF false (IF true "-3.5" s0) s0)"#,
            &[("s0", VarType::Bool, VariableValue::some(true))],
            |result_type, value| {
                assert_eq!(result_type, VarType::Str);
                assert_eq!(unsafe { value.as_str() }, None);
            },
        );
        eval_with_columns(
            r#"(IF true (IF true "-3.5" s0) s0)"#,
            &[("s0", VarType::Bool, VariableValue::some(true))],
            |result_type, value| {
                assert_eq!(result_type, VarType::Str);
                assert_eq!(unsafe { value.as_str() }, Some("-3.5"));
            },
        );

        // `b1` is statically Bool (paired with `true`), so a U64 column `b1` is absent and the
        // expression stays Bool (not U64).
        for (b0, expected) in [(false, None), (true, None)] {
            eval_with_columns(
                "(IF b0 (IF false true b1) b1)",
                &[
                    ("b0", VarType::Bool, VariableValue::some(b0)),
                    ("b1", VarType::U64, VariableValue::some(7u64)),
                ],
                |result_type, value| {
                    assert_eq!(result_type, VarType::Bool);
                    assert_eq!(unsafe { value.as_bool() }, expected);
                },
            );
        }

        // `b1` is statically Bool (paired with `LT_EQ`), so `b1: U64` is absent and the comparison
        // branch is typed as Bool (no `debug_assert!` panic in `lt_eq.rs`).
        eval_with_columns(
            "(IF b0 (IF true b1 (LT_EQ 1u64 n2)) b1)",
            &[
                ("b0", VarType::Bool, VariableValue::some(false)),
                ("b1", VarType::U64, VariableValue::some(3u64)),
                ("n2", VarType::F64, VariableValue::some(2.0)),
            ],
            |result_type, value| {
                assert_eq!(result_type, VarType::Bool);
                assert_eq!(unsafe { value.as_bool() }, None);
            },
        );

        // `s1` is statically Str (paired with `"x"`), so `s1: U64` is absent; when `b0` is true
        // the inner IF is absent and `REGEXP_LIKE` returns false -> outer IF picks `1.5f64`.
        eval_with_columns(
            r#"(ABS (IF (REGEXP_LIKE (IF b0 s1 "x") "a") n2 1.5f64))"#,
            &[
                ("b0", VarType::Bool, VariableValue::some(true)),
                ("s1", VarType::U64, VariableValue::some(1u64)),
                ("n2", VarType::F64, VariableValue::some(-4.0)),
            ],
            |result_type, value| {
                assert_eq!(result_type, VarType::F64);
                assert_eq!(unsafe { value.as_f64() }, Some(1.5));
            },
        );

        // `s0` is statically Str, so `s0: I64` is absent and the fallback `"abc"` / `""` works.
        eval_with_columns(
            r#"(IF false s0 "abc")"#,
            &[("s0", VarType::I64, VariableValue::some(1i64))],
            |result_type, value| {
                assert_eq!(result_type, VarType::Str);
                assert_eq!(unsafe { value.as_str() }, Some("abc"));
            },
        );
        eval_with_columns(
            r#"(IF false (IF flag s0 "abc") "")"#,
            &[
                ("flag", VarType::Bool, VariableValue::some(true)),
                ("s0", VarType::I64, VariableValue::some(1i64)),
            ],
            |result_type, value| {
                assert_eq!(result_type, VarType::Str);
                assert_eq!(unsafe { value.as_str() }, Some(""));
            },
        );

        // Genuinely polymorphic variables (`x`, `y`, `z` all have static type `ALL`): on a segment
        // where `x: Str` and `y: I64`, the inner IF has no common type and degrades to absent, so
        // the outer IF takes `z`'s type (`Bool`).
        eval_with_columns(
            "(IF b0 (IF b1 x y) z)",
            &[
                ("b0", VarType::Bool, VariableValue::some(false)),
                ("b1", VarType::Bool, VariableValue::some(true)),
                ("x", VarType::Str, VariableValue::some("hi")),
                ("y", VarType::I64, VariableValue::some(1i64)),
                ("z", VarType::Bool, VariableValue::some(true)),
            ],
            |result_type, value| {
                assert_eq!(result_type, VarType::Bool);
                assert_eq!(unsafe { value.as_bool() }, Some(true));
            },
        );
    }
}
