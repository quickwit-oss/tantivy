//! Shared exhaustive, fuel-based expression and multi-row generators for `jitexpr` property tests.
//!
//! Included both by the integration suite (`jitexpr/tests/property_tests.rs`) and by the internal
//! Cranelift codegen property tests (`jitexpr/src/compile/cranelift_proptests.rs`).

#![allow(dead_code)]

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;

use ephyra::{BoxGen, Config, GenExt, Source};

use super::jitexpr::ast::{Function, Literal, UntypedExpr, infer_types};
use super::jitexpr::compile::{CompiledFn, StringArena};
use super::jitexpr::types::{VarType, VariablePrimitive, VariablePrimitiveOpt, VariableValue};

/// Target kind used to generate well-typed expressions by construction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExprKind {
    Bool,
    Num,
    Str,
}

/// Exhaustive list of all `Function` variants.
///
/// Kept in sync with `jitexpr::ast::Function` by [`function_return_kind`], which has no wildcard
/// arm and will fail to compile if a new variant is added.
pub const ALL_FUNCTIONS: &[Function] = &[
    Function::Abs,
    Function::Add,
    Function::And,
    Function::Ceil,
    Function::Concat,
    Function::Divide,
    Function::Eq,
    Function::Floor,
    Function::Gt,
    Function::GtEq,
    Function::If,
    Function::IntMod,
    Function::IsNotNull,
    Function::IsNull,
    Function::Left,
    Function::Lower,
    Function::Lt,
    Function::LtEq,
    Function::Max,
    Function::Min,
    Function::Multiply,
    Function::Neq,
    Function::Not,
    Function::Or,
    Function::Pow,
    Function::RegexpExtract,
    Function::RegexpLike,
    Function::Right,
    Function::Round,
    Function::SplitAfter,
    Function::SplitBefore,
    Function::Sqrt,
    Function::Substring,
    Function::SubstringCount,
    Function::Subtract,
    Function::TextJoin,
    Function::Trim,
    Function::Upper,
];

/// Exhaustive classification of every `Function` variant (`None` = polymorphic, i.e. `If`).
pub const fn function_return_kind(func: Function) -> Option<ExprKind> {
    match func {
        Function::And
        | Function::Or
        | Function::Not
        | Function::IsNull
        | Function::IsNotNull
        | Function::Eq
        | Function::Neq
        | Function::Gt
        | Function::GtEq
        | Function::Lt
        | Function::LtEq
        | Function::RegexpLike => Some(ExprKind::Bool),

        Function::Add
        | Function::Subtract
        | Function::Multiply
        | Function::Divide
        | Function::IntMod
        | Function::Abs
        | Function::Ceil
        | Function::Floor
        | Function::Round
        | Function::Pow
        | Function::Sqrt
        | Function::Min
        | Function::Max
        | Function::SubstringCount => Some(ExprKind::Num),

        Function::Lower
        | Function::Upper
        | Function::Trim
        | Function::Left
        | Function::Right
        | Function::Substring
        | Function::SplitAfter
        | Function::SplitBefore
        | Function::Concat
        | Function::TextJoin
        | Function::RegexpExtract => Some(ExprKind::Str),

        Function::If => None,
    }
}

pub const BOOL_FUNCTIONS: &[Function] = &[
    Function::And,
    Function::Or,
    Function::Not,
    Function::IsNull,
    Function::IsNotNull,
    Function::Eq,
    Function::Neq,
    Function::Gt,
    Function::GtEq,
    Function::Lt,
    Function::LtEq,
    Function::RegexpLike,
    Function::If,
];

pub const NUM_FUNCTIONS: &[Function] = &[
    Function::Add,
    Function::Subtract,
    Function::Multiply,
    Function::Divide,
    Function::IntMod,
    Function::Abs,
    Function::Ceil,
    Function::Floor,
    Function::Round,
    Function::Pow,
    Function::Sqrt,
    Function::Min,
    Function::Max,
    Function::SubstringCount,
    Function::If,
];

pub const STR_FUNCTIONS: &[Function] = &[
    Function::Lower,
    Function::Upper,
    Function::Trim,
    Function::Left,
    Function::Right,
    Function::Substring,
    Function::SplitAfter,
    Function::SplitBefore,
    Function::Concat,
    Function::TextJoin,
    Function::RegexpExtract,
    Function::If,
];

/// The 11 concrete string-returning functions (excluding polymorphic `If`).
pub const CONCRETE_STR_FUNCTIONS: &[Function] = &[
    Function::Lower,
    Function::Upper,
    Function::Trim,
    Function::Left,
    Function::Right,
    Function::Substring,
    Function::SplitAfter,
    Function::SplitBefore,
    Function::Concat,
    Function::TextJoin,
    Function::RegexpExtract,
];

pub const VARS_BOOL: &[&str] = &["b0", "b1"];
pub const VARS_NUM: &[&str] = &["n0", "n1", "n2"];
pub const VARS_STR: &[&str] = &["s0", "s1"];
pub const ALL_VARS: &[&str] = &["b0", "b1", "n0", "n1", "n2", "s0", "s1"];

pub const EDGE_I64: &[i64] = &[
    0,
    1,
    -1,
    2,
    -2,
    7,
    -42,
    100,
    (1i64 << 53) - 1,
    1i64 << 53,
    (1i64 << 53) + 1,
    i64::MIN,
    i64::MIN + 1,
    -i64::MAX,
    i64::MAX,
];

pub const EDGE_U64: &[u64] = &[
    0,
    1,
    2,
    10,
    100,
    (1u64 << 53) - 1,
    1u64 << 53,
    (1u64 << 53) + 1,
    i64::MAX as u64,
    (i64::MAX as u64) + 1,
    u64::MAX - 1,
    u64::MAX,
];

/// Curated finite floats for AST literals (`SafeF64` excludes `-0.0`, `NaN`, `±inf`).
pub const EDGE_F64_LIT: &[f64] = &[
    0.0,
    1.0,
    -1.0,
    0.5,
    -2.5,
    10.0,
    9_007_199_254_740_992.0, // 2^53
    1e10,
    -1e10,
    1e-5,
    1e308,
    -1e308,
    1e-308,
    f64::MIN_POSITIVE,
    5e-324, // smallest positive subnormal
    f64::MAX,
    f64::MIN,
];

/// Curated runtime floats (includes `-0.0`, which can arrive from fast fields).
pub const EDGE_F64_RUNTIME: &[f64] = &[
    0.0,
    -0.0,
    1.0,
    -1.0,
    0.5,
    -2.5,
    10.0,
    9_007_199_254_740_992.0,
    1e10,
    -1e10,
    1e-5,
    1e308,
    -1e308,
    1e-308,
    f64::MIN_POSITIVE,
    5e-324,
    f64::MAX,
    f64::MIN,
];

pub const EDGE_STR: &[&str] = &[
    "",
    "a",
    "ABC",
    "abc",
    "0",
    "-0.0",
    "12",
    "+12",
    "000",
    ".5",
    "1.",
    "-3.5",
    "1e2",
    " 12",
    "12 ",
    "\t5\n",
    "NaN",
    "inf",
    "-inf",
    "+inf",
    "1e309",
    "1e-400",
    "latency=42",
    "12-34",
    "a.b.c",
    "  x  ",
    "\"quoted\"\\n(paren)",
    "café",
    "🦀a🦀",
    "中",
];

pub const EDGE_REGEXES: &[&str] = &[
    "([a-z]+)",
    "(\\d+)",
    "(\\d+)-(\\w+)",
    "(a)?(\\d+)",
    "latency=(\\w+)",
    "^a",
    "z+",
    "[\\p{L}]+",
];

pub const EDGE_DELIMS: &[&str] = &[".", " ", "=", "", "x", "-", "🦀", "\""];

fn gen_random_string(g: &mut Source) -> String {
    const ALPHABET: &[char] = &[
        'a', 'b', 'Z', '0', '1', '9', '-', '.', '+', ' ', '\t', '\n', '"', '\\', '(', ')', 'é',
        '中', '🦀',
    ];
    let len = g.int(0usize..=14);
    let mut out = String::with_capacity(len);
    for _ in 0..len {
        out.push(*g.pick(ALPHABET));
    }
    out
}

fn gen_i64_value(g: &mut Source) -> i64 {
    if g.bool_with(0.6) {
        *g.pick(EDGE_I64)
    } else if g.bool_with(0.5) {
        g.int(-10_000i64..=10_000)
    } else {
        g.int(i64::MIN..=i64::MAX)
    }
}

fn gen_u64_value(g: &mut Source) -> u64 {
    if g.bool_with(0.6) {
        *g.pick(EDGE_U64)
    } else if g.bool_with(0.5) {
        g.int(0u64..=10_000)
    } else {
        g.int(0u64..=u64::MAX)
    }
}

fn gen_finite_f64_value(g: &mut Source, allow_neg_zero: bool) -> f64 {
    if g.bool_with(0.65) {
        if allow_neg_zero {
            *g.pick(EDGE_F64_RUNTIME)
        } else {
            *g.pick(EDGE_F64_LIT)
        }
    } else {
        // Construct an open-ended finite float from a random mantissa and exponent.
        let sign = if g.bool() { 1.0 } else { -1.0 };
        let mantissa = g.int(0i64..=1_000_000) as f64 / 1000.0;
        let exp = g.int(-20i32..=20);
        let val = sign * mantissa * 10f64.powi(exp);
        if val == 0.0 && !allow_neg_zero {
            0.0
        } else if val.is_finite() {
            val
        } else {
            0.0
        }
    }
}

fn gen_str_value(g: &mut Source) -> String {
    if g.bool_with(0.65) {
        (*g.pick(EDGE_STR)).to_string()
    } else {
        gen_random_string(g)
    }
}

pub fn gen_literal(g: &mut Source, kind: ExprKind) -> UntypedExpr {
    if g.bool_with(0.1) {
        return UntypedExpr::literal(Literal::None);
    }
    match kind {
        ExprKind::Bool => UntypedExpr::literal(g.bool()),
        ExprKind::Num => match g.index(3) {
            0 => UntypedExpr::literal(gen_i64_value(g)),
            1 => UntypedExpr::literal(gen_u64_value(g)),
            _ => {
                let v = gen_finite_f64_value(g, false);
                UntypedExpr::literal(Literal::try_from(v).unwrap())
            }
        },
        ExprKind::Str => UntypedExpr::literal(gen_str_value(g)),
    }
}

pub fn gen_variable(g: &mut Source, kind: ExprKind) -> UntypedExpr {
    match kind {
        ExprKind::Bool => UntypedExpr::variable(*g.pick(VARS_BOOL)),
        ExprKind::Num => UntypedExpr::variable(*g.pick(VARS_NUM)),
        ExprKind::Str => UntypedExpr::variable(*g.pick(VARS_STR)),
    }
}

fn gen_const_i64_arg(g: &mut Source, small_range: std::ops::RangeInclusive<i64>) -> UntypedExpr {
    match g.index(10) {
        0 => UntypedExpr::literal(Literal::None),
        1 => UntypedExpr::literal(*g.pick(&[-5i64, -1, 0, 100, i64::MIN, i64::MAX])),
        _ => UntypedExpr::literal(g.int(small_range)),
    }
}

/// Splits `total` budget across `n` children (each getting at least 1).
///
/// When `skewed` is true, concentrates almost all budget into one randomly chosen child to produce
/// deep chains (depth 6–10) that stress Cranelift register allocation without exponential width.
fn split_budget(g: &mut Source, total: usize, n: usize, skewed: bool) -> Vec<usize> {
    if n == 0 {
        return Vec::new();
    }
    let mut parts = vec![1usize; n];
    let mut rem = total.saturating_sub(n);
    if rem == 0 {
        return parts;
    }
    if skewed {
        let hot = g.index(n);
        parts[hot] += rem;
        return parts;
    }
    for (i, part) in parts.iter_mut().enumerate() {
        if rem == 0 {
            break;
        }
        if i + 1 == n {
            *part += rem;
        } else {
            let take = g.int(0usize..=rem);
            *part += take;
            rem -= take;
        }
    }
    parts
}

fn is_str_fn_call(expr: &UntypedExpr) -> bool {
    match expr {
        // Under a numerical target, every branch of an `IF` is typed against `NUMERICAL`, so all
        // branches must be string-function calls (or `Literal::None`), never a string literal or
        // bare string variable.
        UntypedExpr::FnCall {
            function: Function::If,
            args,
        } => args.iter().skip(1).all(is_str_fn_call),
        UntypedExpr::FnCall { .. } => true,
        UntypedExpr::Literal(Literal::None) => true,
        UntypedExpr::Literal(_) | UntypedExpr::Variable(_) => false,
    }
}

/// Generates a guaranteed string-function call whose branches are all coercible to `f64` in
/// numeric contexts.
pub fn gen_coercible_str_fn(g: &mut Source, budget: usize, skewed: bool) -> UntypedExpr {
    let b = budget.max(2);
    let candidate = gen_fn_call_of_kind(g, ExprKind::Str, b, skewed);
    if is_str_fn_call(&candidate) && matches!(candidate, UntypedExpr::FnCall { .. }) {
        candidate
    } else {
        let inner = gen_expr_with_budget(g, ExprKind::Str, b.saturating_sub(1).max(1), skewed);
        let func = *g.pick(CONCRETE_STR_FUNCTIONS);
        gen_concrete_str_fn(g, func, inner)
    }
}

fn gen_concrete_str_fn(g: &mut Source, func: Function, input: UntypedExpr) -> UntypedExpr {
    let res = match func {
        Function::Lower | Function::Upper => UntypedExpr::new_fn_call(func, vec![input]),
        Function::Trim => UntypedExpr::new_fn_call(
            Function::Trim,
            vec![
                input,
                UntypedExpr::literal(*g.pick(EDGE_DELIMS)),
                UntypedExpr::literal(*g.pick(&["leading", "trailing", "both"])),
            ],
        ),
        Function::Left | Function::Right => {
            UntypedExpr::new_fn_call(func, vec![input, gen_const_i64_arg(g, 0i64..=12)])
        }
        Function::Substring => UntypedExpr::new_fn_call(
            Function::Substring,
            vec![
                input,
                gen_const_i64_arg(g, 0i64..=8),
                gen_const_i64_arg(g, 0i64..=8),
            ],
        ),
        Function::SplitAfter | Function::SplitBefore => {
            let mut args = vec![input, UntypedExpr::literal(*g.pick(EDGE_DELIMS))];
            if g.bool() {
                args.push(gen_const_i64_arg(g, 0i64..=4));
            }
            UntypedExpr::new_fn_call(func, args)
        }
        Function::Concat | Function::TextJoin => UntypedExpr::new_fn_call(
            func,
            vec![
                UntypedExpr::literal(*g.pick(EDGE_DELIMS)),
                UntypedExpr::literal(*g.pick(&["true", "false"])),
                input,
                gen_variable(g, ExprKind::Str),
            ],
        ),
        Function::RegexpExtract => UntypedExpr::new_fn_call(
            Function::RegexpExtract,
            vec![
                input,
                UntypedExpr::literal(*g.pick(EDGE_REGEXES)),
                UntypedExpr::literal(g.int(0u64..=2)),
            ],
        ),
        _ => unreachable!("non-string function passed to gen_concrete_str_fn: {func:?}"),
    };
    res.expect("gen_concrete_str_fn always builds valid FnCall")
}

/// Generates a numeric operand: either a `Num` expression or (25% of the time when budget >= 2) a
/// coercible string-function expression.
pub fn gen_num_arg(g: &mut Source, budget: usize, skewed: bool) -> UntypedExpr {
    if budget >= 2 && g.bool_with(0.25) {
        return gen_coercible_str_fn(g, budget, skewed);
    }
    gen_expr_with_budget(g, ExprKind::Num, budget, skewed)
}

/// Generates a well-typed expression of `kind` using at most `budget` AST nodes.
pub fn gen_expr_with_budget(
    g: &mut Source,
    kind: ExprKind,
    budget: usize,
    skewed: bool,
) -> UntypedExpr {
    if budget <= 1 {
        return if g.bool_with(0.6) {
            gen_variable(g, kind)
        } else {
            gen_literal(g, kind)
        };
    }
    gen_fn_call_of_kind(g, kind, budget, skewed)
}

fn gen_fn_call_of_kind(g: &mut Source, kind: ExprKind, budget: usize, skewed: bool) -> UntypedExpr {
    let child_budget = budget.saturating_sub(1).max(1);
    let func = match kind {
        ExprKind::Bool => *g.pick(BOOL_FUNCTIONS),
        ExprKind::Num => *g.pick(NUM_FUNCTIONS),
        ExprKind::Str => *g.pick(STR_FUNCTIONS),
    };
    let res = match func {
        // ---- Bool producers ----
        Function::And | Function::Or => {
            let max_n = child_budget.clamp(1, 5);
            let n = g.int(1usize..=max_n);
            let parts = split_budget(g, child_budget, n, skewed);
            let args = parts
                .into_iter()
                .map(|b| gen_expr_with_budget(g, ExprKind::Bool, b, skewed))
                .collect();
            UntypedExpr::new_fn_call(func, args)
        }
        Function::Not => UntypedExpr::new_fn_call(
            Function::Not,
            vec![gen_expr_with_budget(
                g,
                ExprKind::Bool,
                child_budget,
                skewed,
            )],
        ),
        Function::IsNull | Function::IsNotNull => {
            let k = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
            UntypedExpr::new_fn_call(func, vec![gen_expr_with_budget(g, k, child_budget, skewed)])
        }
        Function::Eq | Function::Neq => {
            let parts = split_budget(g, child_budget, 2, skewed);
            // 30% of the time explicitly pair a coercible string fn with a numeric operand.
            let (lhs, rhs) = if parts[0] >= 2 && g.bool_with(0.3) {
                let s = gen_coercible_str_fn(g, parts[0], skewed);
                let n = gen_expr_with_budget(g, ExprKind::Num, parts[1], skewed);
                if g.bool() { (s, n) } else { (n, s) }
            } else {
                let k1 = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
                let k2 = if g.bool_with(0.65) {
                    k1
                } else {
                    *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str])
                };
                (
                    gen_expr_with_budget(g, k1, parts[0], skewed),
                    gen_expr_with_budget(g, k2, parts[1], skewed),
                )
            };
            UntypedExpr::new_fn_call(func, vec![lhs, rhs])
        }
        Function::Gt | Function::GtEq | Function::Lt | Function::LtEq => {
            let parts = split_budget(g, child_budget, 2, skewed);
            // 35% of the time mix a coercible string fn with a numeric operand.
            let (lhs, rhs) = if parts[0] >= 2 && g.bool_with(0.35) {
                let s = gen_coercible_str_fn(g, parts[0], skewed);
                let n = gen_expr_with_budget(g, ExprKind::Num, parts[1], skewed);
                if g.bool() { (s, n) } else { (n, s) }
            } else {
                let k = *g.pick(&[ExprKind::Num, ExprKind::Str]);
                (
                    gen_expr_with_budget(g, k, parts[0], skewed),
                    gen_expr_with_budget(g, k, parts[1], skewed),
                )
            };
            UntypedExpr::new_fn_call(func, vec![lhs, rhs])
        }
        Function::RegexpLike => UntypedExpr::new_fn_call(
            Function::RegexpLike,
            vec![
                gen_expr_with_budget(g, ExprKind::Str, child_budget, skewed),
                UntypedExpr::literal(*g.pick(EDGE_REGEXES)),
            ],
        ),

        // ---- Num producers ----
        Function::Add => {
            let max_n = child_budget.clamp(1, 5);
            let n = if g.bool_with(0.08) {
                0
            } else {
                g.int(1usize..=max_n)
            };
            let parts = split_budget(g, child_budget, n, skewed);
            let args = parts
                .into_iter()
                .map(|b| gen_num_arg(g, b, skewed))
                .collect();
            UntypedExpr::new_fn_call(Function::Add, args)
        }
        Function::Subtract
        | Function::Multiply
        | Function::Divide
        | Function::IntMod
        | Function::Pow => {
            let parts = split_budget(g, child_budget, 2, skewed);
            UntypedExpr::new_fn_call(
                func,
                vec![
                    gen_num_arg(g, parts[0], skewed),
                    gen_num_arg(g, parts[1], skewed),
                ],
            )
        }
        Function::Abs | Function::Ceil | Function::Floor | Function::Sqrt => {
            UntypedExpr::new_fn_call(func, vec![gen_num_arg(g, child_budget, skewed)])
        }
        Function::Round => {
            let mut args = vec![gen_num_arg(g, child_budget, skewed)];
            if g.bool() {
                args.push(match g.index(10) {
                    0 => UntypedExpr::literal(Literal::None),
                    1 => {
                        UntypedExpr::literal(*g.pick(&[-400i64, -20, 20, 400, i64::MIN, i64::MAX]))
                    }
                    _ => UntypedExpr::literal(g.int(-3i64..=4)),
                });
            }
            UntypedExpr::new_fn_call(Function::Round, args)
        }
        Function::Min | Function::Max => {
            let max_n = child_budget.clamp(1, 5);
            let n = g.int(1usize..=max_n);
            let parts = split_budget(g, child_budget, n, skewed);
            let args = parts
                .into_iter()
                .map(|b| gen_num_arg(g, b, skewed))
                .collect();
            UntypedExpr::new_fn_call(func, args)
        }
        Function::SubstringCount => {
            let parts = split_budget(g, child_budget, 2, skewed);
            UntypedExpr::new_fn_call(
                Function::SubstringCount,
                vec![
                    gen_expr_with_budget(g, ExprKind::Str, parts[0], skewed),
                    gen_expr_with_budget(g, ExprKind::Str, parts[1], skewed),
                ],
            )
        }

        // ---- Str producers ----
        Function::Lower | Function::Upper => UntypedExpr::new_fn_call(
            func,
            vec![gen_expr_with_budget(g, ExprKind::Str, child_budget, skewed)],
        ),
        Function::Trim => UntypedExpr::new_fn_call(
            Function::Trim,
            vec![
                gen_expr_with_budget(g, ExprKind::Str, child_budget, skewed),
                UntypedExpr::literal(*g.pick(EDGE_DELIMS)),
                UntypedExpr::literal(*g.pick(&["leading", "trailing", "both", "LEADING", "Both"])),
            ],
        ),
        Function::Left | Function::Right => UntypedExpr::new_fn_call(
            func,
            vec![
                gen_expr_with_budget(g, ExprKind::Str, child_budget, skewed),
                gen_const_i64_arg(g, 0i64..=12),
            ],
        ),
        Function::Substring => UntypedExpr::new_fn_call(
            Function::Substring,
            vec![
                gen_expr_with_budget(g, ExprKind::Str, child_budget, skewed),
                gen_const_i64_arg(g, 0i64..=8),
                gen_const_i64_arg(g, 0i64..=8),
            ],
        ),
        Function::SplitAfter | Function::SplitBefore => {
            let delim = if g.bool_with(0.1) {
                UntypedExpr::literal(Literal::None)
            } else {
                UntypedExpr::literal(*g.pick(EDGE_DELIMS))
            };
            let mut args = vec![
                gen_expr_with_budget(g, ExprKind::Str, child_budget, skewed),
                delim,
            ];
            if g.bool() {
                args.push(gen_const_i64_arg(g, 0i64..=4));
            }
            UntypedExpr::new_fn_call(func, args)
        }
        Function::Concat | Function::TextJoin => {
            let max_n = child_budget.clamp(2, 5);
            let n = g.int(2usize..=max_n);
            let parts = split_budget(g, child_budget, n, skewed);
            let mut args = vec![
                UntypedExpr::literal(*g.pick(EDGE_DELIMS)),
                UntypedExpr::literal(*g.pick(&["true", "false", "TRUE", "other"])),
            ];
            for b in parts {
                args.push(gen_expr_with_budget(g, ExprKind::Str, b, skewed));
            }
            UntypedExpr::new_fn_call(func, args)
        }
        Function::RegexpExtract => {
            let mut args = vec![
                gen_expr_with_budget(g, ExprKind::Str, child_budget, skewed),
                UntypedExpr::literal(*g.pick(EDGE_REGEXES)),
            ];
            if g.bool() {
                args.push(UntypedExpr::literal(g.int(0u64..=3)));
            }
            UntypedExpr::new_fn_call(Function::RegexpExtract, args)
        }

        // ---- Polymorphic IF (covers Bool, Num, Str, and Num+Str-fn bridging) ----
        Function::If => {
            let parts = split_budget(g, child_budget, 3, skewed);
            let cond = gen_expr_with_budget(g, ExprKind::Bool, parts[0], skewed);
            let (when_true, when_false) = match kind {
                ExprKind::Num if parts[1].max(parts[2]) >= 2 && g.bool_with(0.35) => {
                    // Explicitly generate IF bridging a string function with a numeric branch.
                    let s = gen_coercible_str_fn(g, parts[1].max(2), skewed);
                    let n = gen_expr_with_budget(g, ExprKind::Num, parts[2], skewed);
                    if g.bool() { (s, n) } else { (n, s) }
                }
                _ => (
                    gen_expr_with_budget(g, kind, parts[1], skewed),
                    gen_expr_with_budget(g, kind, parts[2], skewed),
                ),
            };
            UntypedExpr::new_fn_call(Function::If, vec![cond, when_true, when_false])
        }
    };
    res.expect("generator always builds valid FnCall arguments")
}

/// Generates a well-typed expression with budgeted size and occasional deep skewed spines.
pub fn gen_valid_expr(g: &mut Source) -> UntypedExpr {
    let kind = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
    gen_valid_expr_of_kind(g, kind)
}

pub fn gen_valid_expr_of_kind(g: &mut Source, kind: ExprKind) -> UntypedExpr {
    let skewed = g.bool_with(0.2);
    let max_budget = (g.size() * 2 + 1).clamp(1, 22);
    let budget = if skewed {
        g.int(6usize..=max_budget.max(10))
    } else if g.bool_with(0.08) {
        1
    } else {
        g.int(2usize..=max_budget.max(2))
    };
    gen_expr_with_budget(g, kind, budget, skewed)
}

pub fn expr_size(expr: &UntypedExpr) -> u64 {
    match expr {
        UntypedExpr::Literal(_) | UntypedExpr::Variable(_) => 1,
        UntypedExpr::FnCall { args, .. } => 1 + args.iter().map(expr_size).sum::<u64>(),
    }
}

pub fn expr_depth(expr: &UntypedExpr) -> usize {
    match expr {
        UntypedExpr::Literal(_) | UntypedExpr::Variable(_) => 0,
        UntypedExpr::FnCall { args, .. } => 1 + args.iter().map(expr_depth).max().unwrap_or(0),
    }
}

/// Returns a `Config` with `tests` iterations and `.no_regressions()` so `cargo test` never
/// writes `.ephyra/regressions/*.jsonl` into the working tree.
pub fn test_config(tests: u64) -> Config {
    Config::default().tests(tests).no_regressions()
}

#[ephyra::generator]
pub fn is_valid_expr(expr: &UntypedExpr) -> bool {
    infer_types(expr).is_ok()
}

pub fn expr_metrics(expr: &UntypedExpr, _size: usize) -> Vec<(&'static str, f64)> {
    vec![
        ("nodes", expr_size(expr) as f64),
        ("depth", expr_depth(expr) as f64),
    ]
}

#[ephyra::generator(is_valid_expr, metrics = expr_metrics)]
pub fn valid_expr_gen() -> BoxGen<UntypedExpr> {
    (|g: &mut Source| gen_valid_expr(g))
        .with_shrink(shrink_expr_full)
        .boxed()
}

/// Shrinks an `UntypedExpr` while keeping every candidate strictly smaller in `expr_size` and
/// well-typed.
///
/// Written against ephyra's visitor API directly because recursive argument shrinking must filter
/// out candidates that fail `UntypedExpr::new_fn_call` or `infer_types` (which
/// `#[ephyra::shrinker]` does not support inside recursive `map` pipelines). Used by
/// `check_shrinker`; for failure minimization, [`shrink_expr_full`] also shrinks literals in place.
pub fn shrink_expr_size(
    expr: &UntypedExpr,
    visitor: &mut dyn FnMut(UntypedExpr) -> ControlFlow<()>,
) -> ControlFlow<()> {
    match expr {
        UntypedExpr::Literal(_) | UntypedExpr::Variable(_) => ControlFlow::Continue(()),
        UntypedExpr::FnCall { function, args } => {
            // 1. Replace the whole call with a well-typed sub-expression.
            for arg in args {
                if infer_types(arg).is_ok() {
                    visitor(arg.clone())?;
                }
            }
            // 2. Drop one argument from variadic functions.
            let min_variadic_start = match function {
                Function::Add => Some((0usize, 0usize)),
                Function::And | Function::Or | Function::Min | Function::Max => Some((0usize, 1)),
                Function::Concat | Function::TextJoin => Some((2usize, 4)),
                _ => None,
            };
            if let Some((start_idx, min_len)) = min_variadic_start
                && args.len() > min_len
            {
                for drop_idx in start_idx..args.len() {
                    let mut new_args = args.clone();
                    new_args.remove(drop_idx);
                    if let Ok(candidate) = UntypedExpr::new_fn_call(*function, new_args)
                        && infer_types(&candidate).is_ok()
                    {
                        visitor(candidate)?;
                    }
                }
            }
            // 3. Shrink individual arguments in place.
            for (idx, arg) in args.iter().enumerate() {
                shrink_expr_size(arg, &mut |shrunk_arg| {
                    let mut new_args = args.clone();
                    new_args[idx] = shrunk_arg;
                    if let Ok(candidate) = UntypedExpr::new_fn_call(*function, new_args)
                        && infer_types(&candidate).is_ok()
                    {
                        return visitor(candidate);
                    }
                    ControlFlow::Continue(())
                })?;
            }
            ControlFlow::Continue(())
        }
    }
}

fn shrink_literal_candidates(lit: &Literal) -> Vec<Literal> {
    let mut out = Vec::new();
    match lit {
        Literal::Bool(true) => out.push(Literal::Bool(false)),
        Literal::I64(v) if *v != 0 => {
            out.push(Literal::I64(0));
            if *v != 1 && *v != -1 {
                out.push(Literal::I64(v / 2));
            }
        }
        Literal::U64(v) if *v != 0 => {
            out.push(Literal::U64(0));
            if *v != 1 {
                out.push(Literal::U64(v / 2));
            }
        }
        Literal::F64(v) if v.get() != 0.0 => out.push(Literal::try_from(0.0).unwrap()),
        Literal::String(s) if !s.is_empty() => out.push(Literal::from("")),
        _ => {}
    }
    out
}

/// Shrinks an `UntypedExpr` structurally (like [`shrink_expr_size`]) and also simplifies literals.
pub fn shrink_expr_full(
    expr: &UntypedExpr,
    visitor: &mut dyn FnMut(UntypedExpr) -> ControlFlow<()>,
) -> ControlFlow<()> {
    shrink_expr_size(expr, visitor)?;
    match expr {
        UntypedExpr::Literal(lit) => {
            for smaller in shrink_literal_candidates(lit) {
                let candidate = UntypedExpr::literal(smaller);
                if infer_types(&candidate).is_ok() {
                    visitor(candidate)?;
                }
            }
            ControlFlow::Continue(())
        }
        UntypedExpr::Variable(_) => ControlFlow::Continue(()),
        UntypedExpr::FnCall { function, args } => {
            for (idx, arg) in args.iter().enumerate() {
                if let UntypedExpr::Literal(lit) = arg {
                    for smaller in shrink_literal_candidates(lit) {
                        let mut new_args = args.clone();
                        new_args[idx] = UntypedExpr::literal(smaller);
                        if let Ok(candidate) = UntypedExpr::new_fn_call(*function, new_args)
                            && infer_types(&candidate).is_ok()
                        {
                            visitor(candidate)?;
                        }
                    }
                }
            }
            ControlFlow::Continue(())
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum OwnedValue {
    None,
    Bool(bool),
    I64(i64),
    U64(u64),
    F64(f64),
    Str(String),
}

impl OwnedValue {
    pub fn as_var_value(&self) -> VariableValue<'_> {
        match self {
            OwnedValue::None => VariableValue::none(),
            OwnedValue::Bool(v) => VariableValue::some(*v),
            OwnedValue::I64(v) => VariableValue::some(*v),
            OwnedValue::U64(v) => VariableValue::some(*v),
            OwnedValue::F64(v) => VariableValue::some(*v),
            OwnedValue::Str(v) => VariableValue::some(v.as_str()),
        }
    }

    /// Returns a `VariableValue` where `OwnedValue::None` carries poisoned payload bits
    /// (`0xDEAD_BEEF_DEAD_BEEF` for primitives; null ptr + `usize::MAX` len for strings).
    ///
    /// Any compiled code that erroneously reads payload bits or length when absent will misbehave
    /// or diverge from clean `VariableValue::none()`.
    pub fn as_poisoned_var_value(&self, declared_type: VarType) -> VariableValue<'_> {
        match self {
            OwnedValue::None => poisoned_none(declared_type),
            _ => self.as_var_value(),
        }
    }
}

pub fn poisoned_none(declared_type: VarType) -> VariableValue<'static> {
    match declared_type {
        VarType::Str => {
            // Null pointer in word 0 (the `Option<&str>::None` niche), poisoned len in word 1.
            let words: [u64; 2] = [0u64, u64::MAX];
            // SAFETY: `[0, _]` is the valid `Option<&str>::None` niche verified by compile-time
            // assertions in `jitexpr::types`.
            unsafe { std::mem::transmute::<[u64; 2], VariableValue<'static>>(words) }
        }
        VarType::Bool | VarType::I64 | VarType::U64 | VarType::F64 | VarType::None => {
            VariableValue {
                primitive: VariablePrimitiveOpt {
                    value: VariablePrimitive {
                        int_u64: 0xDEAD_BEEF_DEAD_BEEF,
                    },
                    is_present: false,
                },
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct EvalBatch {
    pub expr: UntypedExpr,
    /// Declared column types for the segment.
    pub var_types: Vec<(String, VarType)>,
    /// Sequence of rows (each row maps variable name -> runtime value matching `var_types`).
    pub rows: Vec<Vec<(String, OwnedValue)>>,
}

pub fn gen_value_for_type(g: &mut Source, var_type: VarType) -> OwnedValue {
    if g.bool_with(0.22) {
        return OwnedValue::None;
    }
    match var_type {
        VarType::Bool => OwnedValue::Bool(g.bool()),
        VarType::I64 => OwnedValue::I64(gen_i64_value(g)),
        VarType::U64 => OwnedValue::U64(gen_u64_value(g)),
        VarType::F64 => OwnedValue::F64(gen_finite_f64_value(g, true)),
        VarType::Str => OwnedValue::Str(gen_str_value(g)),
        VarType::None => OwnedValue::None,
    }
}

pub fn default_type_for_var(g: &mut Source, name: &str) -> VarType {
    if name.starts_with('b') {
        VarType::Bool
    } else if name.starts_with('s') {
        VarType::Str
    } else {
        *g.pick(&[VarType::I64, VarType::U64, VarType::F64])
    }
}

pub fn gen_eval_batch(
    g: &mut Source,
    allow_mismatched_types: bool,
    kind_opt: Option<ExprKind>,
    row_count: usize,
) -> EvalBatch {
    let kind = kind_opt.unwrap_or_else(|| *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]));
    let expr = gen_valid_expr_of_kind(g, kind);
    let mut var_types = Vec::new();
    for &var in ALL_VARS {
        if g.bool_with(0.18) {
            continue;
        }
        let var_type = if allow_mismatched_types && g.bool_with(0.25) {
            *g.pick(&[
                VarType::Bool,
                VarType::I64,
                VarType::U64,
                VarType::F64,
                VarType::Str,
            ])
        } else {
            default_type_for_var(g, var)
        };
        var_types.push((var.to_string(), var_type));
    }
    let mut rows = Vec::with_capacity(row_count);
    for _ in 0..row_count {
        let row = var_types
            .iter()
            .map(|(name, ty)| (name.clone(), gen_value_for_type(g, *ty)))
            .collect();
        rows.push(row);
    }
    EvalBatch {
        expr,
        var_types,
        rows,
    }
}

#[ephyra::generator]
pub fn is_valid_eval_batch(batch: &EvalBatch) -> bool {
    infer_types(&batch.expr).is_ok() && !batch.rows.is_empty()
}

pub fn eval_batch_metrics(batch: &EvalBatch, _size: usize) -> Vec<(&'static str, f64)> {
    vec![
        ("nodes", expr_size(&batch.expr) as f64),
        ("depth", expr_depth(&batch.expr) as f64),
        ("rows", batch.rows.len() as f64),
    ]
}

pub fn eval_batch_gen(
    allow_mismatched_types: bool,
    kind_opt: Option<ExprKind>,
    row_count: usize,
) -> BoxGen<EvalBatch> {
    (move |g: &mut Source| gen_eval_batch(g, allow_mismatched_types, kind_opt, row_count))
        .with_shrink(shrink_eval_batch)
        .boxed()
}

#[ephyra::generator(is_valid_eval_batch, metrics = eval_batch_metrics)]
pub fn eval_batch_matching_gen() -> BoxGen<EvalBatch> {
    eval_batch_gen(false, None, 8)
}

#[ephyra::generator(is_valid_eval_batch, metrics = eval_batch_metrics)]
pub fn eval_batch_mismatched_gen() -> BoxGen<EvalBatch> {
    eval_batch_gen(true, None, 8)
}

#[ephyra::generator(is_valid_eval_batch, metrics = eval_batch_metrics)]
pub fn bool_expr_batch_gen() -> BoxGen<EvalBatch> {
    eval_batch_gen(false, Some(ExprKind::Bool), 8)
}

#[ephyra::shrinker]
pub fn shrink_eval_batch(batch: &EvalBatch) -> Vec<EvalBatch> {
    let mut out = Vec::new();
    // 1. Reduce row count down to 1.
    if batch.rows.len() > 1 {
        for idx in 0..batch.rows.len() {
            let mut rows = batch.rows.clone();
            rows.remove(idx);
            out.push(EvalBatch {
                expr: batch.expr.clone(),
                var_types: batch.var_types.clone(),
                rows,
            });
        }
    }
    // 2. Drop one declared variable (simulating a missing column).
    for idx in 0..batch.var_types.len() {
        let mut var_types = batch.var_types.clone();
        let (removed_name, _) = var_types.remove(idx);
        let rows = batch
            .rows
            .iter()
            .map(|row| {
                row.iter()
                    .filter(|(n, _)| n != &removed_name)
                    .cloned()
                    .collect()
            })
            .collect();
        out.push(EvalBatch {
            expr: batch.expr.clone(),
            var_types,
            rows,
        });
    }
    // 3. Simplify individual cell values inside rows.
    for (r_idx, row) in batch.rows.iter().enumerate() {
        for (c_idx, (name, val)) in row.iter().enumerate() {
            let simpler = match val {
                OwnedValue::None => None,
                OwnedValue::Bool(true) => Some(OwnedValue::Bool(false)),
                OwnedValue::I64(v) if *v != 0 => Some(OwnedValue::I64(0)),
                OwnedValue::U64(v) if *v != 0 => Some(OwnedValue::U64(0)),
                OwnedValue::F64(v) if v.to_bits() != 0.0f64.to_bits() => Some(OwnedValue::F64(0.0)),
                OwnedValue::Str(s) if !s.is_empty() => Some(OwnedValue::Str(String::new())),
                _ => Some(OwnedValue::None),
            };
            if let Some(new_val) = simpler {
                let mut rows = batch.rows.clone();
                rows[r_idx][c_idx] = (name.clone(), new_val);
                out.push(EvalBatch {
                    expr: batch.expr.clone(),
                    var_types: batch.var_types.clone(),
                    rows,
                });
            }
        }
    }
    // 4. Shrink AST.
    let mut expr_candidates = Vec::new();
    let _ = shrink_expr_full(&batch.expr, &mut |shrunk_expr| {
        expr_candidates.push(shrunk_expr);
        ControlFlow::Continue(())
    });
    for shrunk_expr in expr_candidates {
        out.push(EvalBatch {
            expr: shrunk_expr,
            var_types: batch.var_types.clone(),
            rows: batch.rows.clone(),
        });
    }
    out
}

/// Evaluates `compiled` on `row`, returning the decoded value and the raw 2-word ABI output.
///
/// Also verifies raw ABI invariants on the returned `VariableValue`:
/// - `Bool`: `is_present` is `0` or `1`, and when present `word0` is `0` or `1` (no dirty upper
///   bits).
/// - `I64`/`U64`/`F64`: `is_present` is `0` or `1`.
/// - `None`: `is_present` is `0`.
/// - `Str`: when absent `word0 == 0`; when present `as_str()` is valid UTF-8.
pub fn eval_compiled_checked(
    compiled: &CompiledFn,
    row: &[(String, OwnedValue)],
    arena: &mut StringArena,
    poison_absent: bool,
) -> (OwnedValue, [u64; 2]) {
    let value_map: HashMap<&str, &OwnedValue> = row
        .iter()
        .map(|(name, value)| (name.as_str(), value))
        .collect();
    let args: Vec<VariableValue<'_>> = compiled
        .inputs()
        .iter()
        .map(|input| match value_map.get(input.variable_name.as_ref()) {
            Some(v) if poison_absent => v.as_poisoned_var_value(input.r#type),
            Some(v) => v.as_var_value(),
            None if poison_absent => poisoned_none(input.r#type),
            None => VariableValue::none(),
        })
        .collect();
    // SAFETY: Each slot in `args` matches `compiled.inputs()` by construction (same VarType or
    // valid absent niche).
    let output = unsafe { compiled.call(&args, arena) };
    // SAFETY: `VariableValue` is `#[repr(C)]` 16 bytes (two `u64` words).
    let raw: [u64; 2] = unsafe { std::mem::transmute::<VariableValue<'_>, [u64; 2]>(output) };

    let decoded = unsafe {
        match compiled.result_type() {
            VarType::Bool => {
                assert!(
                    raw[1] <= 1,
                    "Bool return has invalid is_present word: {raw:#x?}"
                );
                if raw[1] == 1 {
                    assert!(
                        raw[0] <= 1,
                        "Bool return has dirty upper bits in value word: {raw:#x?}"
                    );
                }
                output.as_bool().map_or(OwnedValue::None, OwnedValue::Bool)
            }
            VarType::I64 => {
                assert!(
                    raw[1] <= 1,
                    "I64 return has invalid is_present word: {raw:#x?}"
                );
                output.as_i64().map_or(OwnedValue::None, OwnedValue::I64)
            }
            VarType::U64 => {
                assert!(
                    raw[1] <= 1,
                    "U64 return has invalid is_present word: {raw:#x?}"
                );
                output.as_u64().map_or(OwnedValue::None, OwnedValue::U64)
            }
            VarType::F64 => {
                assert!(
                    raw[1] <= 1,
                    "F64 return has invalid is_present word: {raw:#x?}"
                );
                output.as_f64().map_or(OwnedValue::None, OwnedValue::F64)
            }
            VarType::Str => {
                if raw[0] == 0 {
                    OwnedValue::None
                } else {
                    let ptr = raw[0] as *const u8;
                    let len = raw[1] as usize;
                    let bytes = std::slice::from_raw_parts(ptr, len);
                    let s = std::str::from_utf8(bytes)
                        .expect("compiled Str return must be valid UTF-8");
                    assert_eq!(output.as_str(), Some(s));
                    OwnedValue::Str(s.to_string())
                }
            }
            VarType::None => {
                assert_eq!(
                    raw[1], 0,
                    "None return must have is_present == 0: {raw:#x?}"
                );
                OwnedValue::None
            }
        }
    };
    (decoded, raw)
}

/// Bit-exact equality for `OwnedValue` (distinguishes `-0.0` vs `+0.0`, treats `NaN == NaN`).
pub fn values_bit_equal(a: &OwnedValue, b: &OwnedValue) -> bool {
    match (a, b) {
        (OwnedValue::F64(x), OwnedValue::F64(y)) => {
            (x.is_nan() && y.is_nan()) || x.to_bits() == y.to_bits()
        }
        _ => a == b,
    }
}

/// Collects all `Function` variants appearing anywhere in `expr`.
pub fn collect_functions(expr: &UntypedExpr, out: &mut HashSet<Function>) {
    if let UntypedExpr::FnCall { function, args } = expr {
        out.insert(*function);
        for arg in args {
            collect_functions(arg, out);
        }
    }
}
