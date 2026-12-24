mod cache;
mod compile_fn_builder;
mod compiled_fn;
mod error;
mod eval_context;
mod fast_regex;
mod str_to_f64;
mod string_arena;
mod typed_expr;
mod typed_expr_serialize;

use std::collections::HashMap;
use std::sync::Arc;

pub use cache::ExprCompilationCache;
pub(crate) use compile_fn_builder::CompileFnBuilder;
pub use compiled_fn::{CompiledFn, CompiledFnCtx};
use cranelift::codegen::ir::{
    types as cranelift_types, InstBuilder as _, MemFlagsData, Type, Value as CraneliftValue,
};
use cranelift::frontend::FunctionBuilder;
pub use error::CompileError;
pub(crate) use eval_context::CompiledRegex;
pub use eval_context::EvalContext;
pub(crate) use str_to_f64::{
    declare_native_function as declare_str_to_f64, register_jit_symbol as register_str_to_f64,
};
pub(crate) use string_arena::StringArena;
#[cfg(test)]
pub(crate) use string_arena::STRING_ARENA_CAPACITY;
pub use typed_expr::TypedVariable;
pub(crate) use typed_expr::{TypedExpr, TypedExprAst, TypedLiteral};
pub(crate) use typed_expr_serialize::{format_fn_call, format_string_literal};

use crate::ast::UntypedExpr;
use crate::functions::{NativeFunctions, SharedRegexMatches};
use crate::types::{VarType, VariablePrimitiveOpt, VariableValue};

/// Compiles an expression into an immutable, shareable native function.
pub fn compile(
    untyped_expr: &UntypedExpr,
    var_types: &HashMap<&str, VarType>,
) -> Result<Arc<CompiledFn>, CompileError> {
    let mut builder = CompileFnBuilder::new(var_types);
    let typed_expr = builder.build_typed_expr(untyped_expr)?;
    builder.compile_typed_expr(typed_expr).map(Arc::new)
}

/// Applies concrete variable types and serializes the resulting typed expression.
pub fn serialize(
    untyped_expr: &UntypedExpr,
    var_types: &HashMap<&str, VarType>,
) -> Result<String, CompileError> {
    let mut builder = CompileFnBuilder::new(var_types);
    let typed_expr = builder.build_typed_expr(untyped_expr)?;
    Ok(typed_expr_serialize::serialize(&typed_expr))
}

/// Compiles an expression and returns Cranelift's assembly listing for the host target.
pub fn compile_to_assembly(
    untyped_expr: &UntypedExpr,
    var_types: &HashMap<&str, VarType>,
) -> Result<String, CompileError> {
    let mut builder = CompileFnBuilder::new(var_types);
    let typed_expr = builder.build_typed_expr(untyped_expr)?;
    builder.compile_typed_expr_to_assembly(typed_expr)
}

pub(crate) struct LoweringContext<'a> {
    args_ptr: CraneliftValue,
    eval_context_ptr: CraneliftValue,
    string_arena_was_reset: bool,
    pointer_type: Type,
    native_functions: &'a NativeFunctions,
    shared_regex_matches: SharedRegexMatches,
}

/// The two SSA values used to represent a nullable expression result.
#[derive(Clone, Copy)]
pub(crate) struct LoweredValue {
    pub(crate) value: CraneliftValue,
    pub(crate) is_present: CraneliftValue,
    pub(crate) string_len: CraneliftValue,
}

impl LoweringContext<'_> {
    pub(crate) fn compile_expr(
        &mut self,
        expression: &TypedExpr,
        builder: &mut FunctionBuilder<'_>,
    ) -> Result<LoweredValue, CompileError> {
        match &expression.ast {
            TypedExprAst::Literal(literal) => Ok(lower_literal(
                literal,
                expression.return_type,
                self,
                builder,
            )),
            TypedExprAst::Variable(variable) => {
                let slot_offset = variable.variable_id * std::mem::size_of::<VariableValue>();
                let value_offset = slot_offset as i32;
                let second_word_offset =
                    (slot_offset + std::mem::offset_of!(VariablePrimitiveOpt, is_present)) as i32;
                let value = builder.ins().load(
                    cranelift_type(variable.r#type, self.pointer_type),
                    MemFlagsData::trusted(),
                    self.args_ptr,
                    value_offset,
                );
                let (is_present, string_len) = if variable.r#type == VarType::Str {
                    let string_len = builder.ins().load(
                        cranelift_types::I64,
                        MemFlagsData::trusted(),
                        self.args_ptr,
                        second_word_offset,
                    );
                    let is_present =
                        builder
                            .ins()
                            .icmp_imm_u(cranelift::prelude::IntCC::NotEqual, value, 0);
                    (is_present, string_len)
                } else {
                    let is_present = builder.ins().load(
                        cranelift_types::I8,
                        MemFlagsData::trusted(),
                        self.args_ptr,
                        second_word_offset,
                    );
                    let string_len = builder.ins().iconst(cranelift_types::I64, 0);
                    (is_present, string_len)
                };
                Ok(LoweredValue {
                    value,
                    is_present,
                    string_len,
                })
            }
            TypedExprAst::Coerce { target_type, expr } => {
                let source_type = expr.return_type;
                let lowered = self.compile_expr(expr, builder)?;
                lower_coercion(lowered, source_type, *target_type, self, builder)
            }
            TypedExprAst::FnCall(fn_call) => fn_call.lower(expression.return_type, self, builder),
        }
    }

    pub(crate) fn pointer_type(&self) -> Type {
        self.pointer_type
    }

    pub(crate) fn eval_context_ptr(&self) -> CraneliftValue {
        self.eval_context_ptr
    }

    pub(crate) fn string_arena_ptr(&mut self, builder: &mut FunctionBuilder<'_>) -> CraneliftValue {
        if !self.string_arena_was_reset {
            let zero = builder.ins().iconst(cranelift_types::I64, 0);
            builder.ins().store(
                MemFlagsData::trusted(),
                zero,
                self.eval_context_ptr,
                StringArena::CURSOR_OFFSET,
            );
            self.string_arena_was_reset = true;
        }
        self.eval_context_ptr
    }

    pub(crate) fn native_functions(&self) -> &NativeFunctions {
        self.native_functions
    }

    pub(crate) fn shared_regex_matches(&mut self) -> &mut SharedRegexMatches {
        &mut self.shared_regex_matches
    }
}

fn lower_literal(
    literal: &TypedLiteral,
    return_type: VarType,
    context: &mut LoweringContext<'_>,
    builder: &mut FunctionBuilder<'_>,
) -> LoweredValue {
    let value = match literal {
        // Emit a typed zero so folded `None` literals match `return_type` (e.g. F64).
        TypedLiteral::None => match return_type {
            VarType::F64 => builder.ins().f64const(0.0),
            VarType::Bool => builder.ins().iconst(cranelift_types::I8, 0),
            VarType::Str => builder.ins().iconst(context.pointer_type, 0),
            VarType::U64 | VarType::I64 | VarType::None => {
                builder.ins().iconst(cranelift_types::I64, 0)
            }
        },
        TypedLiteral::Bool(value) => builder.ins().iconst(cranelift_types::I8, i64::from(*value)),
        TypedLiteral::U64(value) => builder.ins().iconst(cranelift_types::I64, *value as i64),
        TypedLiteral::I64(value) => builder.ins().iconst(cranelift_types::I64, *value),
        TypedLiteral::F64(value) => {
            builder
                .ins()
                .f64const(cranelift::codegen::ir::immediates::Ieee64::with_bits(
                    value.get().to_bits(),
                ))
        }
        TypedLiteral::String(value) => {
            let string_ptr = value.as_ptr() as usize;
            builder
                .ins()
                .iconst(context.pointer_type, string_ptr as i64)
        }
    };
    let is_present = builder.ins().iconst(
        cranelift_types::I8,
        i64::from(!matches!(literal, TypedLiteral::None)),
    );
    let string_len = match literal {
        TypedLiteral::String(value) => builder
            .ins()
            .iconst(cranelift_types::I64, value.len() as i64),
        _ => builder.ins().iconst(cranelift_types::I64, 0),
    };
    LoweredValue {
        value,
        is_present,
        string_len,
    }
}

fn lower_coercion(
    lowered: LoweredValue,
    source: VarType,
    target: VarType,
    context: &mut LoweringContext<'_>,
    builder: &mut FunctionBuilder<'_>,
) -> Result<LoweredValue, CompileError> {
    let value = match (source, target) {
        (source, target) if source == target => lowered.value,
        (VarType::Str, VarType::F64) => {
            // Str -> F64 calls a native parser and can clear is_present on failure.
            return Ok(str_to_f64::lower_str_to_f64(lowered, context, builder));
        }
        (VarType::U64, VarType::F64) => builder
            .ins()
            .fcvt_from_uint(cranelift_types::F64, lowered.value),
        (VarType::I64, VarType::F64) => builder
            .ins()
            .fcvt_from_sint(cranelift_types::F64, lowered.value),
        // Cranelift integers do not carry signedness. These two coercions have
        // the same machine representation and therefore need no instruction.
        (VarType::U64, VarType::I64) | (VarType::I64, VarType::U64) => lowered.value,
        _ => {
            return Err(CompileError::UnsupportedCoercion {
                from_type: source,
                target,
            });
        }
    };
    Ok(LoweredValue {
        value,
        is_present: lowered.is_present,
        string_len: lowered.string_len,
    })
}

fn cranelift_type(var_type: VarType, pointer_type: Type) -> Type {
    match var_type {
        VarType::Bool => cranelift_types::I8,
        VarType::F64 => cranelift_types::F64,
        VarType::U64 | VarType::I64 | VarType::None => cranelift_types::I64,
        VarType::Str => pointer_type,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::ast::{Function, UntypedExpr};
    use crate::types::{VarType, VariableValue};

    #[test]
    fn test_compile_bool_variable() {
        let untyped_expr = UntypedExpr::variable("flag");
        let variable_types = HashMap::from([("flag", VarType::Bool)]);
        let compiled_fn = compile(&untyped_expr, &variable_types).unwrap();
        let mut eval_context = EvalContext::new();
        assert!(eval_context.string_arena.allocate(1).is_some());
        let input = [VariableValue::some(true)];
        let output = unsafe { compiled_fn.call(&input, &mut eval_context) };

        assert_eq!(unsafe { output.as_bool() }, Some(true));
        assert_eq!(eval_context.string_arena.used_bytes(), 1);
    }

    #[test]
    fn test_coerce_result_to_f64() {
        let untyped_expr = crate::ast::deserialize("(ADD number 1i64)").unwrap();
        let variable_types = HashMap::from([("number", VarType::I64)]);
        let compiled_fn = compile(&untyped_expr, &variable_types).unwrap();
        assert_eq!(compiled_fn.result_type(), VarType::I64);

        let coerced_fn = compiled_fn.coerce_result_to_f64().unwrap();
        assert_eq!(coerced_fn.result_type(), VarType::F64);
        assert!(coerced_fn.inputs() == compiled_fn.inputs());
        let mut string_arena = EvalContext::new();
        let output = unsafe { coerced_fn.call(&[VariableValue::some(-3i64)], &mut string_arena) };
        assert_eq!(unsafe { output.as_f64() }, Some(-2.0));
        // A null result stays null.
        let output = unsafe { coerced_fn.call(&[VariableValue::none()], &mut string_arena) };
        assert_eq!(unsafe { output.as_f64() }, None);

        // Memoized.
        assert!(Arc::ptr_eq(
            &coerced_fn,
            &compiled_fn.coerce_result_to_f64().unwrap()
        ));
        // Already `f64`.
        assert!(Arc::ptr_eq(
            &coerced_fn,
            &coerced_fn.coerce_result_to_f64().unwrap()
        ));
        // Not numerical, and not a string.
        let bool_fn = compile(
            &UntypedExpr::variable("flag"),
            &HashMap::from([("flag", VarType::Bool)]),
        )
        .unwrap();
        assert!(bool_fn.coerce_result_to_f64().is_err());
        let none_fn = compile(
            &UntypedExpr::literal(crate::ast::Literal::None),
            &HashMap::new(),
        )
        .unwrap();
        assert!(none_fn.coerce_result_to_f64().is_err());
    }

    fn eval_str_coerced_to_f64(compiled_fn: &Arc<CompiledFn>, input: Option<&str>) -> Option<f64> {
        let coerced_fn = compiled_fn.coerce_result_to_f64().unwrap();
        assert_eq!(coerced_fn.result_type(), VarType::F64);
        let mut string_arena = EvalContext::new();
        let input = match input {
            Some(input) => VariableValue::some(input),
            None => VariableValue::none(),
        };
        // SAFETY: the function has a single `Str` input, and returns a nullable f64.
        unsafe { coerced_fn.call(&[input], &mut string_arena).as_f64() }
    }

    #[test]
    fn test_coerce_str_result_to_f64() {
        let compiled_fn = compile(
            &UntypedExpr::variable("label"),
            &HashMap::from([("label", VarType::Str)]),
        )
        .unwrap();
        assert_eq!(
            eval_str_coerced_to_f64(&compiled_fn, Some("12.5")),
            Some(12.5)
        );
        assert_eq!(
            eval_str_coerced_to_f64(&compiled_fn, Some("-3")),
            Some(-3.0)
        );
        assert_eq!(
            eval_str_coerced_to_f64(&compiled_fn, Some("1e3")),
            Some(1000.0)
        );
        for neg_zero in ["-0", "-0.0", "-1e-400"] {
            let value = eval_str_coerced_to_f64(&compiled_fn, Some(neg_zero)).unwrap();
            assert_eq!(value, 0.0, "{neg_zero:?}");
            assert!(value.is_sign_positive(), "{neg_zero:?}");
        }
        for unparsable in [
            "", " 1", "1 ", "abc", "NaN", "nan", "inf", "-inf", "+inf", "Infinity", "1e309",
            "-1e309",
        ] {
            assert_eq!(
                eval_str_coerced_to_f64(&compiled_fn, Some(unparsable)),
                None,
                "{unparsable:?}"
            );
        }
        assert_eq!(eval_str_coerced_to_f64(&compiled_fn, None), None);
        let coerced_fn = compiled_fn.coerce_result_to_f64().unwrap();
        assert!(coerced_fn.inputs() == compiled_fn.inputs());
        // Memoized.
        assert!(Arc::ptr_eq(
            &coerced_fn,
            &compiled_fn.coerce_result_to_f64().unwrap()
        ));
    }

    #[test]
    fn test_coerce_regexp_extract_result_to_f64() {
        let untyped_expr =
            crate::ast::deserialize(r#"(REGEXP_EXTRACT msg "latency=(\\w+)" 1u64)"#).unwrap();
        let compiled_fn = compile(&untyped_expr, &HashMap::from([("msg", VarType::Str)])).unwrap();
        assert_eq!(compiled_fn.result_type(), VarType::Str);
        assert_eq!(
            eval_str_coerced_to_f64(&compiled_fn, Some("GET latency=12 ok")),
            Some(12.0)
        );
        assert_eq!(
            eval_str_coerced_to_f64(&compiled_fn, Some("GET latency=abc ok")),
            None
        );
        assert_eq!(
            eval_str_coerced_to_f64(&compiled_fn, Some("no match")),
            None
        );
        assert_eq!(eval_str_coerced_to_f64(&compiled_fn, None), None);
    }

    #[test]
    fn test_coerce_str_literal_result_to_f64() {
        let mut string_arena = EvalContext::new();
        // Valid finite literal is constant-folded.
        let compiled_fn = compile(&UntypedExpr::literal("42"), &HashMap::new()).unwrap();
        let coerced_fn = compiled_fn.coerce_result_to_f64().unwrap();
        // SAFETY: the function has no input, and returns a nullable f64.
        let output = unsafe { coerced_fn.call(&[], &mut string_arena) };
        assert_eq!(unsafe { output.as_f64() }, Some(42.0));

        // Negative zero literal is folded to +0.0.
        let neg_zero_fn = compile(&UntypedExpr::literal("-0.0"), &HashMap::new())
            .unwrap()
            .coerce_result_to_f64()
            .unwrap();
        let neg_zero = unsafe { neg_zero_fn.call(&[], &mut string_arena).as_f64() }.unwrap();
        assert_eq!(neg_zero, 0.0);
        assert!(neg_zero.is_sign_positive());

        // Unparseable and non-finite literals fall through `TypedExpr::coerce` and return None.
        for bad in ["abc", "NaN", "inf", "1e309"] {
            let compiled_fn = compile(&UntypedExpr::literal(bad), &HashMap::new()).unwrap();
            let coerced_fn = compiled_fn.coerce_result_to_f64().unwrap();
            assert_eq!(
                unsafe { coerced_fn.call(&[], &mut string_arena).as_f64() },
                None,
                "{bad:?}"
            );
        }
    }

    #[test]
    fn test_str_fn_coerced_to_f64_inside_numeric_expressions() {
        let var_types = HashMap::from([("msg", VarType::Str)]);
        let eval_f64 = |expr: &str, input: Option<&str>| -> Option<f64> {
            let untyped = crate::ast::deserialize(expr).unwrap();
            let compiled = compile(&untyped, &var_types).unwrap();
            assert_eq!(compiled.result_type(), VarType::F64, "{expr}");
            let mut arena = EvalContext::new();
            let arg = match input {
                Some(s) => VariableValue::some(s),
                None => VariableValue::none(),
            };
            // SAFETY: single Str input, nullable F64 output.
            unsafe { compiled.call(&[arg], &mut arena).as_f64() }
        };

        let add = r#"(ADD (REGEXP_EXTRACT msg "latency=(\\S+)" 1u64) 1i64)"#;
        assert_eq!(eval_f64(add, Some("latency=12.5")), Some(13.5));
        assert_eq!(eval_f64(add, Some("latency=-3")), Some(-2.0));
        assert_eq!(eval_f64(add, Some("latency=abc")), None);
        assert_eq!(eval_f64(add, Some("latency=NaN")), None);
        assert_eq!(eval_f64(add, Some("latency=inf")), None);
        assert_eq!(eval_f64(add, Some("latency=1e309")), None);
        assert_eq!(eval_f64(add, Some("no match")), None);
        assert_eq!(eval_f64(add, None), None);

        // Negative zero is folded to +0.0.
        let abs = r#"(ABS (REGEXP_EXTRACT msg "v=(\\S+)" 1u64))"#;
        assert_eq!(eval_f64(abs, Some("v=-4.5")), Some(4.5));
        let zero = eval_f64(abs, Some("v=-0.0")).unwrap();
        assert_eq!(zero, 0.0);
        assert!(zero.is_sign_positive());

        // Division and trimmed strings (`TRIM` strips its delimiter once per side).
        let div = r#"(DIVIDE (TRIM msg " " "both") 2i64)"#;
        assert_eq!(eval_f64(div, Some(" 10 ")), Some(5.0));
        assert_eq!(eval_f64(div, Some("  10  ")), None);
        assert_eq!(eval_f64(div, Some(" nope ")), None);

        // Two arena-allocated string coercions (`CONCAT`) in one expression.
        let both = r#"(ADD (CONCAT "" "false" msg ".5") (CONCAT "" "false" msg ".5"))"#;
        assert_eq!(eval_f64(both, Some("7")), Some(15.0));

        // Integer-returning numeric functions (`CEIL`) also accept coerced strings.
        let ceil_expr =
            crate::ast::deserialize(r#"(CEIL (REGEXP_EXTRACT msg "v=(\\S+)" 1u64))"#).unwrap();
        let ceil_fn = compile(&ceil_expr, &var_types).unwrap();
        assert_eq!(ceil_fn.result_type(), VarType::I64);
        let mut arena = EvalContext::new();
        assert_eq!(
            unsafe {
                ceil_fn
                    .call(&[VariableValue::some("v=2.3")], &mut arena)
                    .as_i64()
            },
            Some(3)
        );
        assert_eq!(
            unsafe {
                ceil_fn
                    .call(&[VariableValue::some("v=bad")], &mut arena)
                    .as_i64()
            },
            None
        );

        // Bare variables are NOT coerced from Str to F64 (including inside ABS).
        for bare in ["(ADD msg 1i64)", "(ABS msg)"] {
            let bare_expr = crate::ast::deserialize(bare).unwrap();
            let bare_fn = compile(&bare_expr, &var_types).unwrap();
            assert_eq!(bare_fn.result_type(), VarType::None, "{bare}");
        }

        // Missing column inside a coerced string function propagates VarType::None.
        let missing_expr =
            crate::ast::deserialize(r#"(ADD (REGEXP_EXTRACT missing "(\\d+)" 1u64) 1i64)"#)
                .unwrap();
        assert_eq!(
            compile(&missing_expr, &var_types).unwrap().result_type(),
            VarType::None
        );

        // `REGEXP_EXTRACT` with a string literal or nested string function haystack inside a
        // numeric op must keep its haystack target as `STRING`.
        let lit_haystack = crate::ast::deserialize(
            r#"(ADD (REGEXP_EXTRACT "latency=12" "latency=(\\d+)" 1u64) 1i64)"#,
        )
        .unwrap();
        let lit_fn = compile(&lit_haystack, &HashMap::new()).unwrap();
        assert_eq!(unsafe { lit_fn.call(&[], &mut arena).as_f64() }, Some(13.0));

        let nested_haystack =
            r#"(ADD (REGEXP_EXTRACT (TRIM msg " " "both") "latency=(\\d+)" 1u64) 1i64)"#;
        assert_eq!(eval_f64(nested_haystack, Some(" latency=12 ")), Some(13.0));

        // Typed serialization shows the explicit `COERCE`.
        let serialized = serialize(
            &crate::ast::deserialize(r#"(ADD (REGEXP_EXTRACT msg "(\\d+)" 1u64) 1i64)"#).unwrap(),
            &var_types,
        )
        .unwrap();
        assert_eq!(
            serialized,
            r#"[float64: ADD [float64: COERCE [string: REGEXP_EXTRACT [string: msg] "(\\d+)" 1u64]] 1f64]"#
        );

        // All 11 string functions coerce inside numeric ops.
        let str_fn_cases: &[(&str, &str, f64)] = &[
            (r#"(ADD (CONCAT "" "false" msg "5") 1i64)"#, "1", 16.0),
            (r#"(ADD (TEXT_JOIN "" "false" msg "5") 1i64)"#, "1", 16.0),
            (r#"(ADD (LEFT msg 2i64) 1i64)"#, "12ms", 13.0),
            (r#"(ADD (RIGHT msg 2i64) 1i64)"#, "v=12", 13.0),
            (r#"(ADD (LOWER msg) 1i64)"#, "1E2", 101.0),
            (r#"(ADD (UPPER msg) 1i64)"#, "1e2", 101.0),
            (
                r#"(ADD (REGEXP_EXTRACT msg "(\\d+)" 1u64) 1i64)"#,
                "x12y",
                13.0,
            ),
            (r#"(ADD (SPLIT_AFTER msg "=") 1i64)"#, "v=12", 13.0),
            (r#"(ADD (SPLIT_BEFORE msg "ms") 1i64)"#, "12ms", 13.0),
            (r#"(ADD (SUBSTRING msg 2i64 2i64) 1i64)"#, "v=12ms", 13.0),
            (r#"(ADD (TRIM msg "$" "leading") 1i64)"#, "$12", 13.0),
        ];
        for &(expr, input, expected) in str_fn_cases {
            assert_eq!(eval_f64(expr, Some(input)), Some(expected), "{expr}");
        }

        // Remaining numeric ops with a coerced string argument.
        let num_op_cases: &[(&str, &str, f64)] = &[
            (r#"(SUBTRACT (SPLIT_AFTER msg "=") 2i64)"#, "v=10", 8.0),
            (r#"(MULTIPLY (SPLIT_AFTER msg "=") 3i64)"#, "v=4", 12.0),
            (r#"(MIN (SPLIT_AFTER msg "=") 5f64)"#, "v=3", 3.0),
            (r#"(MAX (SPLIT_AFTER msg "=") 5f64)"#, "v=9", 9.0),
            (r#"(POW (SPLIT_AFTER msg "=") 2i64)"#, "v=3", 9.0),
            (r#"(SQRT (SPLIT_AFTER msg "="))"#, "v=9", 3.0),
            (r#"(INT_MOD (SPLIT_AFTER msg "=") 4i64)"#, "v=10", 2.0),
            (r#"(ROUND (SPLIT_AFTER msg "=") 1i64)"#, "v=1.26", 1.3),
        ];
        for &(expr, input, expected) in num_op_cases {
            assert_eq!(eval_f64(expr, Some(input)), Some(expected), "{expr}");
        }
        for (expr, input, expected) in [
            (r#"(FLOOR (SPLIT_AFTER msg "="))"#, "v=2.9", 2i64),
            (r#"(ROUND (SPLIT_AFTER msg "="))"#, "v=2.6", 3i64),
        ] {
            let untyped = crate::ast::deserialize(expr).unwrap();
            let compiled = compile(&untyped, &var_types).unwrap();
            assert_eq!(compiled.result_type(), VarType::I64, "{expr}");
            assert_eq!(
                unsafe {
                    compiled
                        .call(&[VariableValue::some(input)], &mut arena)
                        .as_i64()
                },
                Some(expected),
                "{expr}"
            );
        }

        // `IF` with a string function and a missing column compiles cleanly both at root (`Str`)
        // and inside a numeric op (`F64`).
        let if_types = HashMap::from([("flag", VarType::Bool), ("msg", VarType::Str)]);
        let if_root =
            crate::ast::deserialize(r#"(IF flag (REGEXP_EXTRACT msg "(\\d+)" 1u64) missing)"#)
                .unwrap();
        let if_root_fn = compile(&if_root, &if_types).unwrap();
        assert_eq!(if_root_fn.result_type(), VarType::Str);
        assert_eq!(
            unsafe {
                if_root_fn
                    .call(
                        &[VariableValue::some(true), VariableValue::some("x12")],
                        &mut arena,
                    )
                    .as_str()
            },
            Some("12")
        );
        assert_eq!(
            unsafe {
                if_root_fn
                    .call(
                        &[VariableValue::some(false), VariableValue::some("x12")],
                        &mut arena,
                    )
                    .as_str()
            },
            None
        );

        let if_num = crate::ast::deserialize(
            r#"(ADD (IF flag (REGEXP_EXTRACT msg "(\\d+)" 1u64) missing) 1i64)"#,
        )
        .unwrap();
        let if_num_fn = compile(&if_num, &if_types).unwrap();
        assert_eq!(if_num_fn.result_type(), VarType::F64);
        assert_eq!(
            unsafe {
                if_num_fn
                    .call(
                        &[VariableValue::some(true), VariableValue::some("x12")],
                        &mut arena,
                    )
                    .as_f64()
            },
            Some(13.0)
        );
        assert_eq!(
            unsafe {
                if_num_fn
                    .call(
                        &[VariableValue::some(false), VariableValue::some("x12")],
                        &mut arena,
                    )
                    .as_f64()
            },
            None
        );

        // `IF` bridging a string function with a numeric default at root (`target = ALL`).
        for expr in [
            r#"(IF flag (REGEXP_EXTRACT msg "(\\d+)" 1u64) 0i64)"#,
            r#"(IF flag (REGEXP_EXTRACT msg "(\\d+)" 1u64) 0f64)"#,
        ] {
            let untyped = crate::ast::deserialize(expr).unwrap();
            assert!(crate::ast::infer_types(&untyped).is_ok(), "{expr}");
            let compiled = compile(&untyped, &if_types).unwrap();
            assert_eq!(compiled.result_type(), VarType::F64, "{expr}");
            assert_eq!(
                unsafe {
                    compiled
                        .call(
                            &[VariableValue::some(true), VariableValue::some("x12")],
                            &mut arena,
                        )
                        .as_f64()
                },
                Some(12.0),
                "{expr}"
            );
            assert_eq!(
                unsafe {
                    compiled
                        .call(
                            &[VariableValue::some(false), VariableValue::some("x12")],
                            &mut arena,
                        )
                        .as_f64()
                },
                Some(0.0),
                "{expr}"
            );
        }
        // String literal + numeric branch in `IF` is still rejected.
        assert!(crate::ast::infer_types(
            &crate::ast::deserialize(r#"(IF flag "10" 0i64)"#).unwrap()
        )
        .is_err());

        // Comparisons coerce string functions against numeric operands while leaving string
        // comparisons and string literals unchanged.
        for (expr, input, expected) in [
            (
                r#"(GT (REGEXP_EXTRACT msg "(\\w+)" 1u64) 20f64)"#,
                "100",
                Some(true),
            ),
            (
                r#"(GT (REGEXP_EXTRACT msg "(\\w+)" 1u64) 20i64)"#,
                "12",
                Some(false),
            ),
            (
                r#"(GT (REGEXP_EXTRACT msg "(\\w+)" 1u64) 20i64)"#,
                "abc",
                None,
            ),
            (
                r#"(LT 20i64 (REGEXP_EXTRACT msg "(\\w+)" 1u64))"#,
                "100",
                Some(true),
            ),
            (
                r#"(EQ (REGEXP_EXTRACT msg "(\\w+)" 1u64) 30i64)"#,
                "30",
                Some(true),
            ),
            (
                r#"(EQ (REGEXP_EXTRACT msg "(\\w+)" 1u64) 30i64)"#,
                "12",
                Some(false),
            ),
            (
                r#"(NEQ (REGEXP_EXTRACT msg "(\\w+)" 1u64) 30i64)"#,
                "30",
                Some(false),
            ),
            (
                r#"(NEQ (REGEXP_EXTRACT msg "(\\w+)" 1u64) 30i64)"#,
                "abc",
                Some(true),
            ),
            // String vs string stays lexicographic ("100" < "20").
            (
                r#"(GT (REGEXP_EXTRACT msg "(\\w+)" 1u64) "20")"#,
                "100",
                Some(false),
            ),
            // Bare Str variable vs number is not coerced.
            ("(EQ msg 30i64)", "30", Some(false)),
        ] {
            let untyped = crate::ast::deserialize(expr).unwrap();
            let compiled = compile(&untyped, &var_types).unwrap();
            assert_eq!(compiled.result_type(), VarType::Bool, "{expr}");
            assert_eq!(
                unsafe {
                    compiled
                        .call(&[VariableValue::some(input)], &mut arena)
                        .as_bool()
                },
                expected,
                "{expr} on {input:?}"
            );
        }

        // Nested ABS on a missing column degrades to VarType::None instead of failing.
        let nested_abs = crate::ast::deserialize("(ABS (ABS price))").unwrap();
        assert_eq!(
            compile(&nested_abs, &HashMap::new()).unwrap().result_type(),
            VarType::None
        );

        // Bridging a string function with fixed-integer-returning functions (`CEIL`, `FLOOR`,
        // integer `ROUND`) in `IF` coerces the integer branch to `F64`.
        for (expr, expected_false) in [
            ("(IF flag (LOWER msg) (CEIL 0.5f64))", 1.0),
            ("(IF flag (LOWER msg) (FLOOR 1.9f64))", 1.0),
            ("(IF flag (LOWER msg) (ROUND 1.6f64))", 2.0),
        ] {
            let untyped = crate::ast::deserialize(expr).unwrap();
            let compiled = compile(&untyped, &if_types).unwrap();
            assert_eq!(compiled.result_type(), VarType::F64, "{expr}");
            assert_eq!(
                unsafe {
                    compiled
                        .call(
                            &[VariableValue::some(true), VariableValue::some("12.5")],
                            &mut arena,
                        )
                        .as_f64()
                },
                Some(12.5),
                "{expr}"
            );
            assert_eq!(
                unsafe {
                    compiled
                        .call(
                            &[VariableValue::some(false), VariableValue::some("12.5")],
                            &mut arena,
                        )
                        .as_f64()
                },
                Some(expected_false),
                "{expr}"
            );
        }

        // `IF` returning `Str` with a null condition returns `None` (not the false branch).
        let if_str_null = crate::ast::deserialize(r#"(IF flag "yes" "no")"#).unwrap();
        let if_str_fn = compile(&if_str_null, &HashMap::from([("flag", VarType::Bool)])).unwrap();
        assert_eq!(
            unsafe {
                if_str_fn
                    .call(&[VariableValue::none()], &mut arena)
                    .as_str()
            },
            None
        );

        // `NEQ` over absent strings returns `true` (`NOT(EQ(None, None))`).
        let neq_str = crate::ast::deserialize("(NEQ msg msg)").unwrap();
        let neq_fn = compile(&neq_str, &var_types).unwrap();
        assert_eq!(
            unsafe { neq_fn.call(&[VariableValue::none()], &mut arena).as_bool() },
            Some(true)
        );
    }

    #[test]
    fn test_if_u64_branch_widened_with_str_fn_in_numeric_op() {
        // A `u64` column in an `IF` branch paired with a string function inside a numeric op is
        // widened to `F64`, not dropped.
        let mut arena = EvalContext::new();
        let if_u64_types = HashMap::from([
            ("msg", VarType::Str),
            ("flag", VarType::Bool),
            ("count", VarType::U64),
        ]);
        let if_u64_expr = crate::ast::deserialize(
            r#"(MIN (IF flag (REGEXP_EXTRACT msg "v=(\\S+)" 1u64) count))"#,
        )
        .unwrap();
        let if_u64 = compile(&if_u64_expr, &if_u64_types).unwrap();
        assert_eq!(if_u64.result_type(), VarType::F64);
        let args = |flag: bool| -> Vec<VariableValue<'static>> {
            if_u64
                .inputs()
                .iter()
                .map(|input| match input.variable_name.as_ref() {
                    "flag" => VariableValue::some(flag),
                    "msg" => VariableValue::some("v=2.5"),
                    _ => VariableValue::some(7u64),
                })
                .collect()
        };
        assert_eq!(
            unsafe { if_u64.call(&args(true), &mut arena).as_f64() },
            Some(2.5)
        );
        assert_eq!(
            unsafe { if_u64.call(&args(false), &mut arena).as_f64() },
            Some(7.0)
        );
    }

    #[test]
    fn test_compiled_fn_is_send_and_sync() {
        fn assert_send_and_sync<T: Send + Sync>() {}

        assert_send_and_sync::<CompiledFn>();
    }

    #[test]
    fn test_repeated_compile_and_drop_frees_jit_memory() {
        // `CompiledFn::drop` must call `JITModule::free_memory` rather than
        // silently leaking the module's executable allocation, since
        // `JITModule` itself does not release it on drop. This test does not
        // measure process memory directly, but it does drive many compile and
        // drop cycles so a use-after-free from freeing the module too early
        // (e.g. while `entry` is still reachable) would reliably crash or
        // produce wrong results here.
        let untyped_expr = UntypedExpr::variable("flag");
        let variable_types = HashMap::from([("flag", VarType::Bool)]);
        for _ in 0..10_000 {
            let compiled_fn = compile(&untyped_expr, &variable_types).unwrap();
            let mut string_arena = EvalContext::new();
            let input = [VariableValue::some(true)];
            let output = unsafe { compiled_fn.call(&input, &mut string_arena) };
            assert_eq!(unsafe { output.as_bool() }, Some(true));
            drop(compiled_fn);
        }
    }

    #[test]
    fn test_contexts_have_independent_string_arenas() {
        let untyped_expr = Function::Lower
            .call(vec![UntypedExpr::variable("value")])
            .unwrap();
        let variable_types = HashMap::from([("value", VarType::Str)]);
        let compiled_fn = compile(&untyped_expr, &variable_types).unwrap();
        let mut first_ctx = compiled_fn.context();
        let mut second_ctx = CompiledFnCtx::from(compiled_fn);

        let first = unsafe { first_ctx.call(&[VariableValue::some("FIRST")]) };
        assert_eq!(unsafe { first.as_str() }, Some("first"));
        assert_eq!(first_ctx.string_arena().used_bytes(), 5);

        let second = unsafe { second_ctx.call(&[VariableValue::some("SECOND")]) };
        assert_eq!(unsafe { second.as_str() }, Some("second"));
        assert_eq!(second_ctx.string_arena().used_bytes(), 6);
        assert_eq!(first_ctx.string_arena().used_bytes(), 5);
    }

    #[test]
    fn test_compile_none_variable() {
        let untyped_expr = UntypedExpr::variable("value");
        let variable_types = HashMap::from([("value", VarType::U64)]);
        let mut compiled_fn = compile(&untyped_expr, &variable_types).unwrap().context();
        let input = [VariableValue::none()];
        assert_eq!(compiled_fn.result_type(), VarType::U64);
        let output = unsafe { compiled_fn.call(&input) };

        assert_eq!(unsafe { output.as_u64() }, None);
    }

    #[test]
    fn test_compile_string_literal_keeps_backing_data_alive() {
        let untyped_expr = UntypedExpr::literal("hello");
        let mut compiled_fn = compile(&untyped_expr, &HashMap::new()).unwrap().context();
        drop(untyped_expr);
        let output = unsafe { compiled_fn.call(&[]) };

        assert_eq!(unsafe { output.as_str() }, Some("hello"));
    }

    #[test]
    fn test_compile_returns_borrowed_string_variable_directly() {
        let untyped_expr = UntypedExpr::variable("value");
        let variable_types = HashMap::from([("value", VarType::Str)]);
        let mut compiled_fn = compile(&untyped_expr, &variable_types).unwrap().context();
        let value = String::from("hello from an input");
        let input = [VariableValue::some(value.as_str())];
        let output = unsafe { compiled_fn.call(&input) };

        let output = unsafe { output.as_str() }.unwrap();
        assert_eq!(output, value);
        assert_eq!(output.as_ptr(), value.as_ptr());
    }

    #[test]
    fn test_compile_none_literal_returns_absent_value() {
        let untyped_expr = UntypedExpr::literal(crate::ast::Literal::None);
        let mut compiled_fn = compile(&untyped_expr, &HashMap::new()).unwrap().context();
        assert_eq!(compiled_fn.result_type(), VarType::None);
        let output = unsafe { compiled_fn.call(&[]) };

        assert_eq!(unsafe { output.as_u64() }, None);
    }

    #[test]
    fn test_compile_to_assembly() {
        let untyped_expr = UntypedExpr::variable("value");
        let variable_types = HashMap::from([("value", VarType::F64)]);

        let assembly = compile_to_assembly(&untyped_expr, &variable_types).unwrap();

        assert!(assembly.contains("block0:"));
        assert!(!assembly.trim().is_empty());
    }

    #[test]
    fn test_compile_native_call_to_assembly() {
        let untyped_expr = UntypedExpr::new_fn_call(
            Function::RegexpExtract,
            vec![
                UntypedExpr::variable("message"),
                UntypedExpr::literal("([a-z]+)"),
                UntypedExpr::literal(0u64),
            ],
        )
        .unwrap();
        let variable_types = HashMap::from([("message", VarType::Str)]);

        let assembly = compile_to_assembly(&untyped_expr, &variable_types).unwrap();

        assert!(assembly.contains("block0:"));
        assert!(!assembly.trim().is_empty());
    }

    #[cfg(target_arch = "aarch64")]
    #[test]
    fn test_compile_to_assembly_does_not_sign_return_address() {
        let untyped_expr =
            UntypedExpr::new_fn_call(Function::Lower, vec![UntypedExpr::variable("value")])
                .unwrap();
        let variable_types = HashMap::from([("value", VarType::Str)]);

        let assembly = compile_to_assembly(&untyped_expr, &variable_types).unwrap();

        assert!(!assembly.contains("pacibsp"));
        assert!(!assembly.contains("retabsp"));
    }
}
