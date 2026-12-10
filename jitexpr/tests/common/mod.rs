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
    // Patterns matching most strings, repeated to be picked more often.
    "(.*)",
    "(.*)",
    "(\\S+)",
    "(\\S+)",
    "([^=]*)=(.*)",
    "([-+]?\\d+(?:\\.\\d+)?(?:e[-+]?\\d+)?)",
    "([-+]?\\d+(?:\\.\\d+)?(?:e[-+]?\\d+)?)",
];

/// The capture group to extract with `pattern`: mostly an existing group.
fn gen_capture_group(g: &mut Source, pattern: &str) -> u64 {
    let groups = regex::Regex::new(pattern).unwrap().captures_len() as u64 - 1;
    if g.bool_with(0.85) {
        g.int(0u64..=groups)
    } else {
        g.int(0u64..=groups + 2)
    }
}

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

/// Generates a string that parses as a number (or almost does), to exercise the `Str -> F64`
/// coercion of string functions.
fn gen_numeric_string(g: &mut Source) -> String {
    let number = match g.index(4) {
        0 => gen_i64_value(g).to_string(),
        1 => gen_u64_value(g).to_string(),
        2 => format!("{}", gen_finite_f64_value(g, true)),
        _ => format!("{:e}", gen_finite_f64_value(g, true)),
    };
    match g.index(8) {
        0 => format!("latency={number}"),
        1 => format!("v={number}ms"),
        2 => format!(" {number}"),
        3 => format!("+{number}"),
        4 => format!("{number}-{}", g.int(0u32..=99)),
        _ => number,
    }
}

/// Generates a long string (64 bytes to 4 KiB), repeating a short pattern.
fn gen_long_string(g: &mut Source) -> String {
    let pattern = if g.bool() {
        gen_random_string(g)
    } else {
        gen_numeric_string(g)
    };
    let pattern = if pattern.is_empty() {
        "a".to_string()
    } else {
        pattern
    };
    let target_len = g.int(64usize..=4096);
    let mut out = String::with_capacity(target_len + pattern.len());
    while out.len() < target_len {
        out.push_str(&pattern);
    }
    out
}

fn gen_str_value(g: &mut Source) -> String {
    match g.index(20) {
        0..=8 => (*g.pick(EDGE_STR)).to_string(),
        9..=14 => gen_numeric_string(g),
        15 if g.bool_with(0.3) => gen_long_string(g),
        _ => gen_random_string(g),
    }
}

/// Same as [`gen_str_value`], without long strings.
pub fn gen_short_str_value(g: &mut Source) -> String {
    match g.index(20) {
        0..=8 => (*g.pick(EDGE_STR)).to_string(),
        9..=14 => gen_numeric_string(g),
        _ => gen_random_string(g),
    }
}

pub fn gen_literal(g: &mut Source, kind: ExprKind) -> UntypedExpr {
    if g.bool_with(0.02) {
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
        ExprKind::Str => UntypedExpr::literal(gen_short_str_value(g)),
    }
}

pub fn gen_variable(g: &mut Source, kind: ExprKind) -> UntypedExpr {
    match kind {
        ExprKind::Bool => UntypedExpr::variable(*g.pick(VARS_BOOL)),
        ExprKind::Num => UntypedExpr::variable(*g.pick(VARS_NUM)),
        ExprKind::Str => UntypedExpr::variable(*g.pick(VARS_STR)),
    }
}

/// Generates an integer constant argument (e.g. the length of `LEFT`), in any of the literal forms
/// accepted for an `i64` constant: `i64`, `u64` or integral `f64`, or `none`.
fn gen_const_i64_arg(g: &mut Source, small_range: std::ops::RangeInclusive<i64>) -> UntypedExpr {
    let value = match g.index(25) {
        0 => return UntypedExpr::literal(Literal::None),
        1 | 2 => *g.pick(&[-5i64, -1, 0, 100, i64::MIN, i64::MAX]),
        _ => g.int(small_range),
    };
    match g.index(5) {
        0 if value >= 0 => UntypedExpr::literal(value as u64),
        1 if value.unsigned_abs() < 1 << 53 => {
            UntypedExpr::literal(Literal::try_from(value as f64).unwrap())
        }
        _ => UntypedExpr::literal(value),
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
    let rem = total.saturating_sub(n);
    if rem == 0 {
        return parts;
    }
    if skewed {
        let hot = g.index(n);
        parts[hot] += rem;
        return parts;
    }
    // Uniform random cut points, so that no argument position is favored.
    let mut cuts: Vec<usize> = (0..n - 1).map(|_| g.int(0usize..=rem)).collect();
    cuts.sort_unstable();
    let mut previous = 0;
    for (part, cut) in parts.iter_mut().zip(cuts.iter().copied().chain([rem])) {
        *part += cut - previous;
        previous = cut;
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
        Function::RegexpExtract => {
            let pattern = *g.pick(EDGE_REGEXES);
            let group = gen_capture_group(g, pattern);
            UntypedExpr::new_fn_call(
                Function::RegexpExtract,
                vec![
                    input,
                    UntypedExpr::literal(pattern),
                    UntypedExpr::literal(group),
                ],
            )
        }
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
    // Half of the time, the string input of a single-input string function gets a fraction of the
    // budget: chains of string functions would otherwise dominate the generated expressions.
    let str_input_budget = if skewed || g.bool() {
        child_budget
    } else {
        g.int(1usize..=(child_budget / 2).max(1))
    };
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
            vec![gen_expr_with_budget(
                g,
                ExprKind::Str,
                str_input_budget,
                skewed,
            )],
        ),
        Function::Trim => UntypedExpr::new_fn_call(
            Function::Trim,
            vec![
                gen_expr_with_budget(g, ExprKind::Str, str_input_budget, skewed),
                UntypedExpr::literal(*g.pick(EDGE_DELIMS)),
                UntypedExpr::literal(*g.pick(&["leading", "trailing", "both", "LEADING", "Both"])),
            ],
        ),
        Function::Left | Function::Right => UntypedExpr::new_fn_call(
            func,
            vec![
                gen_expr_with_budget(g, ExprKind::Str, str_input_budget, skewed),
                gen_const_i64_arg(g, 0i64..=12),
            ],
        ),
        Function::Substring => UntypedExpr::new_fn_call(
            Function::Substring,
            vec![
                gen_expr_with_budget(g, ExprKind::Str, str_input_budget, skewed),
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
                gen_expr_with_budget(g, ExprKind::Str, str_input_budget, skewed),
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
            let pattern = *g.pick(EDGE_REGEXES);
            let mut args = vec![
                gen_expr_with_budget(g, ExprKind::Str, str_input_budget, skewed),
                UntypedExpr::literal(pattern),
            ];
            if g.bool() {
                args.push(UntypedExpr::literal(gen_capture_group(g, pattern)));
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

/// Generates a well-typed expression of `kind`, where a variable is sometimes used in a context of
/// another kind (e.g. the string variable `s0` in `(ADD s0 1i64)`).
pub fn gen_valid_expr_of_kind(g: &mut Source, kind: ExprKind) -> UntypedExpr {
    let expr = gen_unaliased_expr_of_kind(g, kind);
    if g.bool_with(0.1) {
        alias_variable(g, expr)
    } else {
        expr
    }
}

/// Generates a well-typed expression of `kind`, where variables are only used in a context of their
/// kind (`b*` booleans, `n*` numbers, `s*` strings).
pub fn gen_unaliased_expr_of_kind(g: &mut Source, kind: ExprKind) -> UntypedExpr {
    let skewed = g.bool_with(0.2);
    // The budget does not depend on the size of ephyra only: `cargo test` runs a few hundred
    // tests, and the size of ephyra stays below 9.
    let max_budget = (10 + g.size() * 2).min(26);
    let budget = if skewed {
        g.int(6usize..=max_budget)
    } else if g.bool_with(0.06) {
        1
    } else {
        g.int(2usize..=max_budget)
    };
    gen_expr_with_budget(g, kind, budget, skewed)
}

/// Renames one variable of `expr` to a variable of another kind, if the result is well typed.
fn alias_variable(g: &mut Source, expr: UntypedExpr) -> UntypedExpr {
    let mut variables = Vec::new();
    collect_variables(&expr, &mut variables);
    if variables.is_empty() {
        return expr;
    }
    let from = variables[g.index(variables.len())].clone();
    let to = *g.pick(ALL_VARS);
    let aliased = rename_variable(&expr, &from, to);
    if infer_types(&aliased).is_ok() {
        aliased
    } else {
        expr
    }
}

fn collect_variables(expr: &UntypedExpr, out: &mut Vec<String>) {
    match expr {
        UntypedExpr::Variable(name) => out.push(name.to_string()),
        UntypedExpr::Literal(_) => {}
        UntypedExpr::FnCall { args, .. } => args.iter().for_each(|arg| collect_variables(arg, out)),
    }
}

fn rename_variable(expr: &UntypedExpr, from: &str, to: &str) -> UntypedExpr {
    match expr {
        UntypedExpr::Variable(name) if name.as_ref() == from => UntypedExpr::variable(to),
        UntypedExpr::Variable(_) | UntypedExpr::Literal(_) => expr.clone(),
        UntypedExpr::FnCall { function, args } => UntypedExpr::new_fn_call(
            *function,
            args.iter()
                .map(|arg| rename_variable(arg, from, to))
                .collect(),
        )
        .expect("renaming a variable keeps the arguments valid"),
    }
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
///
/// The seed comes from `EPHYRA_SEED` when it is set (CI sets it, so that runs are reproducible).
pub fn test_config(tests: u64) -> Config {
    Config::default().tests(tests).no_regressions()
}

/// The values generated by the generators of expressions: well-typed expressions.
pub fn is_valid_expr(expr: &UntypedExpr) -> bool {
    infer_types(expr).is_ok()
}

pub fn expr_metrics(expr: &UntypedExpr, _size: usize) -> Vec<(&'static str, f64)> {
    vec![
        ("nodes", expr_size(expr) as f64),
        ("depth", expr_depth(expr) as f64),
    ]
}

/// Well-typed expressions, shrunk with [`shrink_expr_full`].
pub fn valid_expr_boxgen() -> BoxGen<UntypedExpr> {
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

/// Simpler literals than `lit`: smaller magnitudes, shorter strings, `false`.
///
/// Every candidate is strictly simpler, so that shrinking terminates.
pub fn shrink_literal_candidates(lit: &Literal) -> Vec<Literal> {
    match lit {
        Literal::None | Literal::Bool(false) => Vec::new(),
        Literal::Bool(true) => vec![Literal::Bool(false)],
        Literal::I64(v) => shrink_i64(*v).into_iter().map(Literal::I64).collect(),
        Literal::U64(v) => shrink_u64(*v).into_iter().map(Literal::U64).collect(),
        Literal::F64(v) => shrink_f64(v.get())
            .into_iter()
            .filter_map(|value| Literal::try_from(value).ok())
            .collect(),
        Literal::String(s) => shrink_string(s).into_iter().map(Literal::from).collect(),
    }
}

/// Integers closer to zero: 0, ±1, half, and a power of ten with half the digits.
pub fn shrink_i64(v: i64) -> Vec<i64> {
    let mut candidates = vec![0, v.signum(), v / 2];
    let magnitude = v.unsigned_abs();
    if magnitude >= 100 {
        let digits = magnitude.ilog10();
        candidates.push(v.signum() * 10i64.pow(digits / 2));
    }
    dedup_simpler(candidates, |c| c.unsigned_abs() < magnitude)
}

pub fn shrink_u64(v: u64) -> Vec<u64> {
    let mut candidates = vec![0, 1, v / 2];
    if v >= 100 {
        candidates.push(10u64.pow(v.ilog10() / 2));
    }
    dedup_simpler(candidates, |c| *c < v)
}

/// Floats closer to zero: 0, ±1, the integral part, a power of ten with half the exponent, half.
pub fn shrink_f64(v: f64) -> Vec<f64> {
    if v.is_nan() || v.is_infinite() {
        return vec![0.0];
    }
    if v == 0.0 {
        // `-0.0` shrinks to `0.0`.
        return if v.is_sign_negative() {
            vec![0.0]
        } else {
            Vec::new()
        };
    }
    let magnitude = v.abs();
    let mut candidates = vec![0.0, 1.0f64.copysign(v), v.trunc()];
    if magnitude >= 100.0 {
        let exponent = magnitude.log10().floor() as i32;
        candidates.push(10f64.powi(exponent / 2).copysign(v));
    }
    if magnitude < 1e6 {
        candidates.push(v / 2.0);
    }
    dedup_simpler(candidates, |c| c.abs() < magnitude)
}

/// Shorter strings: empty, halves, without the first or last character; and the same string with
/// non-ASCII characters replaced by `a`.
pub fn shrink_string(s: &str) -> Vec<String> {
    if s.is_empty() {
        return Vec::new();
    }
    let chars: Vec<char> = s.chars().collect();
    let mut candidates = vec![String::new()];
    if chars.len() > 1 {
        let half = chars.len() / 2;
        candidates.push(chars[..half].iter().collect());
        candidates.push(chars[half..].iter().collect());
        candidates.push(chars[1..].iter().collect());
        candidates.push(chars[..chars.len() - 1].iter().collect());
    }
    let mut candidates = dedup_simpler(candidates, |c| c.chars().count() < chars.len());
    if !s.is_ascii() {
        candidates.push(
            chars
                .iter()
                .map(|c| if c.is_ascii() { *c } else { 'a' })
                .collect(),
        );
    }
    candidates
}

fn dedup_simpler<T: PartialEq>(candidates: Vec<T>, is_simpler: impl Fn(&T) -> bool) -> Vec<T> {
    let mut out: Vec<T> = Vec::new();
    for candidate in candidates {
        if is_simpler(&candidate) && !out.contains(&candidate) {
            out.push(candidate);
        }
    }
    out
}

/// Leaves that may replace a call returning `kind`: `none`, and a literal and a variable of `kind`.
fn replacement_leaves(function: Function) -> Vec<UntypedExpr> {
    let mut leaves = vec![UntypedExpr::literal(Literal::None)];
    match function_return_kind(function) {
        Some(ExprKind::Bool) => {
            leaves.push(UntypedExpr::literal(false));
            leaves.push(UntypedExpr::variable(VARS_BOOL[0]));
        }
        Some(ExprKind::Num) => {
            leaves.push(UntypedExpr::literal(0i64));
            leaves.push(UntypedExpr::variable(VARS_NUM[0]));
        }
        Some(ExprKind::Str) => {
            leaves.push(UntypedExpr::literal(""));
            leaves.push(UntypedExpr::variable(VARS_STR[0]));
        }
        None => {}
    }
    leaves
}

/// Candidates replacing one node of `expr` (at any depth) by the result of `rewrite`, rebuilding
/// the parents. Candidates are not type-checked.
fn rewrite_one_node(
    expr: &UntypedExpr,
    rewrite: &dyn Fn(&UntypedExpr) -> Vec<UntypedExpr>,
    out: &mut Vec<UntypedExpr>,
) {
    out.extend(rewrite(expr));
    if let UntypedExpr::FnCall { function, args } = expr {
        for (idx, arg) in args.iter().enumerate() {
            let mut rewritten_args = Vec::new();
            rewrite_one_node(arg, rewrite, &mut rewritten_args);
            for rewritten_arg in rewritten_args {
                let mut new_args = args.clone();
                new_args[idx] = rewritten_arg;
                if let Ok(candidate) = UntypedExpr::new_fn_call(*function, new_args) {
                    out.push(candidate);
                }
            }
        }
    }
}

/// Shrinks an `UntypedExpr` structurally (like [`shrink_expr_size`]), then replaces calls by leaves
/// (`none`, or a literal or variable of the same kind) and simplifies literals, at any depth.
///
/// Every candidate is well typed, and simpler: smaller, or the same size with simpler literals.
pub fn shrink_expr_full(
    expr: &UntypedExpr,
    visitor: &mut dyn FnMut(UntypedExpr) -> ControlFlow<()>,
) -> ControlFlow<()> {
    shrink_expr_size(expr, visitor)?;
    let mut candidates = Vec::new();
    // Calls replaced by leaves: smaller.
    rewrite_one_node(
        expr,
        &|node| match node {
            UntypedExpr::FnCall { function, .. } => replacement_leaves(*function),
            _ => Vec::new(),
        },
        &mut candidates,
    );
    // Simpler literals: same size.
    rewrite_one_node(
        expr,
        &|node| match node {
            UntypedExpr::Literal(lit) => shrink_literal_candidates(lit)
                .into_iter()
                .map(UntypedExpr::literal)
                .collect(),
            _ => Vec::new(),
        },
        &mut candidates,
    );
    for candidate in candidates {
        if infer_types(&candidate).is_ok() {
            visitor(candidate)?;
        }
    }
    ControlFlow::Continue(())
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

/// Generates a value of `var_type`, absent with probability `null_rate`.
pub fn gen_value_for_type(g: &mut Source, var_type: VarType, null_rate: f64) -> OwnedValue {
    if null_rate > 0.0 && g.bool_with(null_rate) {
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

/// The rate of absent values of a batch: most batches have few absent values, so that expressions
/// (which propagate absent values) are present on most rows.
pub fn gen_null_rate(g: &mut Source) -> f64 {
    *g.pick(&[0.0, 0.05, 0.05, 0.15, 0.4])
}

/// The kind of the values of the variable `name` (`b*`, `n*` or `s*`).
pub fn kind_of_variable(name: &str) -> ExprKind {
    if name.starts_with('b') {
        ExprKind::Bool
    } else if name.starts_with('s') {
        ExprKind::Str
    } else {
        ExprKind::Num
    }
}

/// Whether `var_type` is a type of the kind of the variable `name`.
pub fn is_default_type(name: &str, var_type: VarType) -> bool {
    match kind_of_variable(name) {
        ExprKind::Bool => var_type == VarType::Bool,
        ExprKind::Str => var_type == VarType::Str,
        ExprKind::Num => var_type.is_numerical(),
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
        if g.bool_with(0.08) {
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
    let null_rate = gen_null_rate(g);
    let mut rows = Vec::with_capacity(row_count);
    for row_index in 0..row_count {
        // The first row has all of its values.
        let row_null_rate = if row_index == 0 { 0.0 } else { null_rate };
        let row = var_types
            .iter()
            .map(|(name, ty)| (name.clone(), gen_value_for_type(g, *ty, row_null_rate)))
            .collect();
        rows.push(row);
    }
    EvalBatch {
        expr,
        var_types,
        rows,
    }
}

/// Whether `value` can be passed for a column of `var_type`.
pub fn value_matches_type(value: &OwnedValue, var_type: VarType) -> bool {
    matches!(
        (value, var_type),
        (OwnedValue::None, _)
            | (OwnedValue::Bool(_), VarType::Bool)
            | (OwnedValue::I64(_), VarType::I64)
            | (OwnedValue::U64(_), VarType::U64)
            | (OwnedValue::Str(_), VarType::Str)
    ) || matches!((value, var_type), (OwnedValue::F64(f), VarType::F64) if f.is_finite())
}

/// The values generated by the generators of batches.
///
/// Besides a well-typed expression, every row has a value for each declared column, in the declared
/// order, of the declared type: `eval_compiled_checked` relies on it to call the compiled function.
pub fn is_valid_eval_batch(batch: &EvalBatch) -> bool {
    let mut names = HashSet::new();
    infer_types(&batch.expr).is_ok()
        && !batch.rows.is_empty()
        && batch
            .var_types
            .iter()
            .all(|(name, _)| names.insert(name.as_str()))
        && batch.rows.iter().all(|row| {
            row.len() == batch.var_types.len()
                && row.iter().zip(&batch.var_types).all(
                    |((name, value), (declared_name, var_type))| {
                        name == declared_name && value_matches_type(value, *var_type)
                    },
                )
        })
}

pub fn eval_batch_metrics(batch: &EvalBatch, _size: usize) -> Vec<(&'static str, f64)> {
    let values = batch.rows.iter().flatten().count().max(1);
    let absent = batch
        .rows
        .iter()
        .flatten()
        .filter(|(_, value)| *value == OwnedValue::None)
        .count();
    vec![
        ("nodes", expr_size(&batch.expr) as f64),
        ("depth", expr_depth(&batch.expr) as f64),
        ("rows", batch.rows.len() as f64),
        ("absent_values", absent as f64 / values as f64),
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

/// Simpler values than `value`, of the same type: absent, smaller magnitudes, shorter strings.
fn shrink_value(value: &OwnedValue) -> Vec<OwnedValue> {
    let mut candidates = Vec::new();
    match value {
        OwnedValue::None => return candidates,
        OwnedValue::Bool(true) => candidates.push(OwnedValue::Bool(false)),
        OwnedValue::Bool(false) => {}
        OwnedValue::I64(v) => candidates.extend(shrink_i64(*v).into_iter().map(OwnedValue::I64)),
        OwnedValue::U64(v) => candidates.extend(shrink_u64(*v).into_iter().map(OwnedValue::U64)),
        OwnedValue::F64(v) => candidates.extend(shrink_f64(*v).into_iter().map(OwnedValue::F64)),
        OwnedValue::Str(s) => candidates.extend(shrink_string(s).into_iter().map(OwnedValue::Str)),
    }
    candidates.push(OwnedValue::None);
    candidates
}

#[ephyra::shrinker]
pub fn shrink_eval_batch(batch: &EvalBatch) -> Vec<EvalBatch> {
    let mut out = Vec::new();
    // 1. Fewer rows, down to 1.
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
    // 2. Fewer columns: a column missing from the segment.
    for idx in 0..batch.var_types.len() {
        let mut var_types = batch.var_types.clone();
        var_types.remove(idx);
        let rows = batch
            .rows
            .iter()
            .map(|row| {
                let mut row = row.clone();
                row.remove(idx);
                row
            })
            .collect();
        out.push(EvalBatch {
            expr: batch.expr.clone(),
            var_types,
            rows,
        });
    }
    // 3. A column of an unexpected type back to the type of its kind, with absent values.
    for (idx, (name, var_type)) in batch.var_types.iter().enumerate() {
        if !is_default_type(name, *var_type) {
            let default_type = match kind_of_variable(name) {
                ExprKind::Bool => VarType::Bool,
                ExprKind::Str => VarType::Str,
                ExprKind::Num => VarType::F64,
            };
            let mut var_types = batch.var_types.clone();
            var_types[idx].1 = default_type;
            let rows = batch
                .rows
                .iter()
                .map(|row| {
                    let mut row = row.clone();
                    row[idx].1 = OwnedValue::None;
                    row
                })
                .collect();
            out.push(EvalBatch {
                expr: batch.expr.clone(),
                var_types,
                rows,
            });
        }
    }
    // 4. Simpler values.
    for (r_idx, row) in batch.rows.iter().enumerate() {
        for (c_idx, (name, value)) in row.iter().enumerate() {
            for simpler in shrink_value(value) {
                let mut rows = batch.rows.clone();
                rows[r_idx][c_idx] = (name.clone(), simpler);
                out.push(EvalBatch {
                    expr: batch.expr.clone(),
                    var_types: batch.var_types.clone(),
                    rows,
                });
            }
        }
    }
    // 5. A simpler expression.
    let mut expr_candidates = Vec::new();
    let _ = shrink_expr_full(&batch.expr, &mut |shrunk_expr| {
        expr_candidates.push(shrunk_expr);
        ControlFlow::Continue(())
    });
    out.extend(expr_candidates.into_iter().map(|expr| EvalBatch {
        expr,
        var_types: batch.var_types.clone(),
        rows: batch.rows.clone(),
    }));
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
