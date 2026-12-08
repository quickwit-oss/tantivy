//! Property-based tests for `jitexpr` using `ephyra`.
//!
//! Verifies:
//! 1. Generator & shrinker invariants via `ephyra::check_generator` / `check_shrinker`.
//! 2. AST serialization / deserialization round-trips across all 38 functions and edge-case atoms.
//! 3. Compiler & Cranelift verifier soundness across matching, missing, and mismatched column types
//!    (including `coerce_result_to_f64` consistency).
//! 4. Soundness of `required_presence_for_true` against compiled evaluation.
//! 5. Differential equivalence against a pure-Rust reference evaluator.

use std::collections::{HashMap, HashSet};

use ephyra::{Config, GenExt, Source, check, check_generator, check_shrinker, classify};
use jitexpr::ast::{
    Function, Literal, UntypedExpr, VariablePresenceCondition, deserialize, infer_types,
    required_presence_for_true, serialize,
};
use jitexpr::compile::{StringArena, compile};
use jitexpr::types::{SafeF64, VarType, VariableValue};

/// Target kind used to generate well-typed expressions by construction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExprKind {
    Bool,
    Num,
    Str,
}

const VARS_BOOL: &[&str] = &["b0", "b1"];
const VARS_NUM: &[&str] = &["n0", "n1", "n2"];
const VARS_STR: &[&str] = &["s0", "s1"];
const ALL_VARS: &[&str] = &["b0", "b1", "n0", "n1", "n2", "s0", "s1"];

const EDGE_I64: &[i64] = &[0, 1, -1, 2, -2, 7, -42, 100, i64::MIN, i64::MAX];
const EDGE_U64: &[u64] = &[0, 1, 2, 10, 100, i64::MAX as u64, u64::MAX];
const EDGE_F64: &[f64] = &[0.0, 1.0, -1.0, 0.5, -2.5, 10.0, 1e10, -1e10, 1e-5];
const EDGE_STR: &[&str] = &[
    "",
    "a",
    "ABC",
    "abc",
    "12",
    "-3.5",
    "-0.0",
    "NaN",
    "inf",
    "latency=42",
    "a.b.c",
    "  x  ",
    "café",
];
const EDGE_REGEXES: &[&str] = &["([a-z]+)", "(\\d+)", "latency=(\\w+)", "^a", "z+"];
const EDGE_DELIMS: &[&str] = &[".", " ", "=", "", "x"];

fn gen_literal(g: &mut Source, kind: ExprKind) -> UntypedExpr {
    if g.bool_with(0.1) {
        return UntypedExpr::literal(Literal::None);
    }
    match kind {
        ExprKind::Bool => UntypedExpr::literal(g.bool()),
        ExprKind::Num => match g.index(3) {
            0 => UntypedExpr::literal(*g.pick(EDGE_I64)),
            1 => UntypedExpr::literal(*g.pick(EDGE_U64)),
            _ => UntypedExpr::literal(Literal::try_from(*g.pick(EDGE_F64)).unwrap()),
        },
        ExprKind::Str => UntypedExpr::literal(*g.pick(EDGE_STR)),
    }
}

fn gen_variable(g: &mut Source, kind: ExprKind) -> UntypedExpr {
    match kind {
        ExprKind::Bool => UntypedExpr::variable(*g.pick(VARS_BOOL)),
        ExprKind::Num => UntypedExpr::variable(*g.pick(VARS_NUM)),
        ExprKind::Str => UntypedExpr::variable(*g.pick(VARS_STR)),
    }
}

fn gen_expr_of_kind(g: &mut Source, kind: ExprKind, depth: usize) -> UntypedExpr {
    if depth == 0 || g.bool_with(0.35) {
        return if g.bool_with(0.55) {
            gen_variable(g, kind)
        } else {
            gen_literal(g, kind)
        };
    }
    let d = depth - 1;
    let res = match kind {
        ExprKind::Bool => match g.index(12) {
            0 => {
                let n = g.int(1usize..=3);
                let args = (0..n)
                    .map(|_| gen_expr_of_kind(g, ExprKind::Bool, d))
                    .collect();
                UntypedExpr::new_fn_call(Function::And, args)
            }
            1 => {
                let n = g.int(1usize..=3);
                let args = (0..n)
                    .map(|_| gen_expr_of_kind(g, ExprKind::Bool, d))
                    .collect();
                UntypedExpr::new_fn_call(Function::Or, args)
            }
            2 => UntypedExpr::new_fn_call(
                Function::Not,
                vec![gen_expr_of_kind(g, ExprKind::Bool, d)],
            ),
            3 => {
                let k = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
                UntypedExpr::new_fn_call(Function::IsNull, vec![gen_expr_of_kind(g, k, d)])
            }
            4 => {
                let k = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
                UntypedExpr::new_fn_call(Function::IsNotNull, vec![gen_expr_of_kind(g, k, d)])
            }
            5 => {
                let k1 = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
                let k2 = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
                UntypedExpr::new_fn_call(
                    Function::Eq,
                    vec![gen_expr_of_kind(g, k1, d), gen_expr_of_kind(g, k2, d)],
                )
            }
            6 => {
                let k1 = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
                let k2 = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
                UntypedExpr::new_fn_call(
                    Function::Neq,
                    vec![gen_expr_of_kind(g, k1, d), gen_expr_of_kind(g, k2, d)],
                )
            }
            7..=10 => {
                let func = match g.index(4) {
                    0 => Function::Gt,
                    1 => Function::GtEq,
                    2 => Function::Lt,
                    _ => Function::LtEq,
                };
                let k = *g.pick(&[ExprKind::Num, ExprKind::Str]);
                UntypedExpr::new_fn_call(
                    func,
                    vec![gen_expr_of_kind(g, k, d), gen_expr_of_kind(g, k, d)],
                )
            }
            11 => UntypedExpr::new_fn_call(
                Function::RegexpLike,
                vec![
                    gen_expr_of_kind(g, ExprKind::Str, d),
                    UntypedExpr::literal(*g.pick(EDGE_REGEXES)),
                ],
            ),
            _ => unreachable!(),
        },
        ExprKind::Num => match g.index(15) {
            0 => {
                let n = g.int(0usize..=3);
                let args = (0..n).map(|_| gen_num_arg(g, d)).collect();
                UntypedExpr::new_fn_call(Function::Add, args)
            }
            1 => UntypedExpr::new_fn_call(
                Function::Subtract,
                vec![gen_num_arg(g, d), gen_num_arg(g, d)],
            ),
            2 => UntypedExpr::new_fn_call(
                Function::Multiply,
                vec![gen_num_arg(g, d), gen_num_arg(g, d)],
            ),
            3 => UntypedExpr::new_fn_call(
                Function::Divide,
                vec![gen_num_arg(g, d), gen_num_arg(g, d)],
            ),
            4 => UntypedExpr::new_fn_call(
                Function::IntMod,
                vec![gen_num_arg(g, d), gen_num_arg(g, d)],
            ),
            5 => UntypedExpr::new_fn_call(Function::Abs, vec![gen_num_arg(g, d)]),
            6 => UntypedExpr::new_fn_call(Function::Ceil, vec![gen_num_arg(g, d)]),
            7 => UntypedExpr::new_fn_call(Function::Floor, vec![gen_num_arg(g, d)]),
            8 => {
                let mut args = vec![gen_num_arg(g, d)];
                if g.bool() {
                    args.push(UntypedExpr::literal(g.int(-2i64..=3)));
                }
                UntypedExpr::new_fn_call(Function::Round, args)
            }
            9 => {
                UntypedExpr::new_fn_call(Function::Pow, vec![gen_num_arg(g, d), gen_num_arg(g, d)])
            }
            10 => UntypedExpr::new_fn_call(Function::Sqrt, vec![gen_num_arg(g, d)]),
            11 => {
                let n = g.int(1usize..=3);
                let args = (0..n).map(|_| gen_num_arg(g, d)).collect();
                UntypedExpr::new_fn_call(Function::Min, args)
            }
            12 => {
                let n = g.int(1usize..=3);
                let args = (0..n).map(|_| gen_num_arg(g, d)).collect();
                UntypedExpr::new_fn_call(Function::Max, args)
            }
            13 => UntypedExpr::new_fn_call(
                Function::SubstringCount,
                vec![
                    gen_expr_of_kind(g, ExprKind::Str, d),
                    gen_expr_of_kind(g, ExprKind::Str, d),
                ],
            ),
            _ => UntypedExpr::new_fn_call(
                Function::If,
                vec![
                    gen_expr_of_kind(g, ExprKind::Bool, d),
                    gen_expr_of_kind(g, ExprKind::Num, d),
                    gen_expr_of_kind(g, ExprKind::Num, d),
                ],
            ),
        },
        ExprKind::Str => match g.index(12) {
            0 => UntypedExpr::new_fn_call(
                Function::Lower,
                vec![gen_expr_of_kind(g, ExprKind::Str, d)],
            ),
            1 => UntypedExpr::new_fn_call(
                Function::Upper,
                vec![gen_expr_of_kind(g, ExprKind::Str, d)],
            ),
            2 => UntypedExpr::new_fn_call(
                Function::Trim,
                vec![
                    gen_expr_of_kind(g, ExprKind::Str, d),
                    UntypedExpr::literal(*g.pick(EDGE_DELIMS)),
                    UntypedExpr::literal(*g.pick(&["leading", "trailing", "both"])),
                ],
            ),
            3 => UntypedExpr::new_fn_call(
                Function::Left,
                vec![
                    gen_expr_of_kind(g, ExprKind::Str, d),
                    UntypedExpr::literal(g.int(0i64..=8)),
                ],
            ),
            4 => UntypedExpr::new_fn_call(
                Function::Right,
                vec![
                    gen_expr_of_kind(g, ExprKind::Str, d),
                    UntypedExpr::literal(g.int(0i64..=8)),
                ],
            ),
            5 => UntypedExpr::new_fn_call(
                Function::Substring,
                vec![
                    gen_expr_of_kind(g, ExprKind::Str, d),
                    UntypedExpr::literal(g.int(0i64..=5)),
                    UntypedExpr::literal(g.int(0i64..=5)),
                ],
            ),
            6 | 7 => {
                let func = if g.bool() {
                    Function::SplitAfter
                } else {
                    Function::SplitBefore
                };
                let mut args = vec![
                    gen_expr_of_kind(g, ExprKind::Str, d),
                    UntypedExpr::literal(*g.pick(EDGE_DELIMS)),
                ];
                if g.bool() {
                    args.push(UntypedExpr::literal(g.int(0i64..=3)));
                }
                UntypedExpr::new_fn_call(func, args)
            }
            8 | 9 => {
                let func = if g.bool() {
                    Function::Concat
                } else {
                    Function::TextJoin
                };
                let mut args = vec![
                    UntypedExpr::literal(*g.pick(EDGE_DELIMS)),
                    UntypedExpr::literal(*g.pick(&["true", "false"])),
                ];
                let n = g.int(2usize..=3);
                for _ in 0..n {
                    args.push(gen_expr_of_kind(g, ExprKind::Str, d));
                }
                UntypedExpr::new_fn_call(func, args)
            }
            10 => {
                let mut args = vec![
                    gen_expr_of_kind(g, ExprKind::Str, d),
                    UntypedExpr::literal(*g.pick(EDGE_REGEXES)),
                ];
                if g.bool() {
                    args.push(UntypedExpr::literal(g.int(0u64..=2)));
                }
                UntypedExpr::new_fn_call(Function::RegexpExtract, args)
            }
            _ => UntypedExpr::new_fn_call(
                Function::If,
                vec![
                    gen_expr_of_kind(g, ExprKind::Bool, d),
                    gen_expr_of_kind(g, ExprKind::Str, d),
                    gen_expr_of_kind(g, ExprKind::Str, d),
                ],
            ),
        },
    };
    res.expect("generator always builds valid FnCall arguments")
}

fn gen_num_arg(g: &mut Source, depth: usize) -> UntypedExpr {
    if g.bool_with(0.25) {
        let s_expr = gen_expr_of_kind(g, ExprKind::Str, depth.max(1));
        if matches!(s_expr, UntypedExpr::FnCall { function, .. } if function != Function::If) {
            return s_expr;
        }
        return UntypedExpr::new_fn_call(
            Function::RegexpExtract,
            vec![
                gen_expr_of_kind(g, ExprKind::Str, depth),
                UntypedExpr::literal(*g.pick(EDGE_REGEXES)),
                UntypedExpr::literal(g.int(0u64..=1)),
            ],
        )
        .unwrap();
    }
    gen_expr_of_kind(g, ExprKind::Num, depth)
}

fn expr_size(expr: &UntypedExpr) -> u64 {
    match expr {
        UntypedExpr::Literal(_) | UntypedExpr::Variable(_) => 1,
        UntypedExpr::FnCall { args, .. } => 1 + args.iter().map(expr_size).sum::<u64>(),
    }
}

/// Shrinks an `UntypedExpr` while keeping every candidate strictly smaller and well-typed.
fn shrink_expr(
    expr: &UntypedExpr,
    visitor: &mut dyn FnMut(UntypedExpr) -> std::ops::ControlFlow<()>,
) -> std::ops::ControlFlow<()> {
    match expr {
        UntypedExpr::Literal(_) | UntypedExpr::Variable(_) => std::ops::ControlFlow::Continue(()),
        UntypedExpr::FnCall { function, args } => {
            // Try replacing the whole call with one of its well-typed sub-expressions.
            for arg in args {
                if infer_types(arg).is_ok() {
                    visitor(arg.clone())?;
                }
            }
            // Try shrinking individual arguments in place.
            for (idx, arg) in args.iter().enumerate() {
                shrink_expr(arg, &mut |shrunk_arg| {
                    let mut new_args = args.clone();
                    new_args[idx] = shrunk_arg;
                    if let Ok(candidate) = UntypedExpr::new_fn_call(*function, new_args)
                        && infer_types(&candidate).is_ok()
                    {
                        return visitor(candidate);
                    }
                    std::ops::ControlFlow::Continue(())
                })?;
            }
            std::ops::ControlFlow::Continue(())
        }
    }
}

fn gen_valid_expr(g: &mut Source) -> UntypedExpr {
    let kind = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
    let max_depth = g.size().min(3);
    gen_expr_of_kind(g, kind, max_depth)
}

#[derive(Clone, Debug, PartialEq)]
enum OwnedValue {
    None,
    Bool(bool),
    I64(i64),
    U64(u64),
    F64(f64),
    Str(String),
}

impl OwnedValue {
    fn as_var_value(&self) -> VariableValue<'_> {
        match self {
            OwnedValue::None => VariableValue::none(),
            OwnedValue::Bool(v) => VariableValue::some(*v),
            OwnedValue::I64(v) => VariableValue::some(*v),
            OwnedValue::U64(v) => VariableValue::some(*v),
            OwnedValue::F64(v) => VariableValue::some(*v),
            OwnedValue::Str(v) => VariableValue::some(v.as_str()),
        }
    }
}

#[derive(Clone, Debug)]
struct EvalCase {
    expr: UntypedExpr,
    /// Variable -> (declared column type, runtime value matching that type or None).
    bindings: Vec<(String, VarType, OwnedValue)>,
}

fn gen_value_for_type(g: &mut Source, var_type: VarType) -> OwnedValue {
    if g.bool_with(0.25) {
        return OwnedValue::None;
    }
    match var_type {
        VarType::Bool => OwnedValue::Bool(g.bool()),
        VarType::I64 => OwnedValue::I64(*g.pick(EDGE_I64)),
        VarType::U64 => OwnedValue::U64(*g.pick(EDGE_U64)),
        VarType::F64 => OwnedValue::F64(*g.pick(EDGE_F64)),
        VarType::Str => OwnedValue::Str((*g.pick(EDGE_STR)).to_string()),
        VarType::None => OwnedValue::None,
    }
}

fn default_type_for_var(g: &mut Source, name: &str) -> VarType {
    if name.starts_with('b') {
        VarType::Bool
    } else if name.starts_with('s') {
        VarType::Str
    } else {
        *g.pick(&[VarType::I64, VarType::U64, VarType::F64])
    }
}

fn gen_eval_case(
    g: &mut Source,
    allow_mismatched_types: bool,
    kind_opt: Option<ExprKind>,
) -> EvalCase {
    let kind = kind_opt.unwrap_or_else(|| *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]));
    let max_depth = g.size().min(3);
    let expr = gen_expr_of_kind(g, kind, max_depth);
    let mut bindings = Vec::new();
    for &var in ALL_VARS {
        // Sometimes leave a variable unbound (missing column in a segment).
        if g.bool_with(0.2) {
            continue;
        }
        let var_type = if allow_mismatched_types && g.bool_with(0.2) {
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
        let value = gen_value_for_type(g, var_type);
        bindings.push((var.to_string(), var_type, value));
    }
    EvalCase { expr, bindings }
}

fn shrink_eval_case(
    case: &EvalCase,
    visitor: &mut dyn FnMut(EvalCase) -> std::ops::ControlFlow<()>,
) -> std::ops::ControlFlow<()> {
    // Drop bindings one at a time.
    for idx in 0..case.bindings.len() {
        let mut bindings = case.bindings.clone();
        bindings.remove(idx);
        visitor(EvalCase {
            expr: case.expr.clone(),
            bindings,
        })?;
    }
    // Shrink expression AST.
    shrink_expr(&case.expr, &mut |shrunk_expr| {
        visitor(EvalCase {
            expr: shrunk_expr,
            bindings: case.bindings.clone(),
        })
    })
}

fn eval_compiled(
    compiled: &jitexpr::compile::CompiledFn,
    bindings: &[(String, VarType, OwnedValue)],
    arena: &mut StringArena,
) -> OwnedValue {
    let value_map: HashMap<&str, &OwnedValue> = bindings
        .iter()
        .map(|(name, _, value)| (name.as_str(), value))
        .collect();
    let args: Vec<VariableValue<'_>> = compiled
        .inputs()
        .iter()
        .map(|input| {
            value_map
                .get(input.variable_name.as_ref())
                .map_or_else(VariableValue::none, |v| v.as_var_value())
        })
        .collect();
    // SAFETY: Each slot in `args` matches `compiled.inputs()` by construction (same VarType or
    // None).
    let output = unsafe { compiled.call(&args, arena) };
    // SAFETY: `output` matches `compiled.result_type()`.
    unsafe {
        match compiled.result_type() {
            VarType::Bool => output.as_bool().map_or(OwnedValue::None, OwnedValue::Bool),
            VarType::I64 => output.as_i64().map_or(OwnedValue::None, OwnedValue::I64),
            VarType::U64 => output.as_u64().map_or(OwnedValue::None, OwnedValue::U64),
            VarType::F64 => output.as_f64().map_or(OwnedValue::None, OwnedValue::F64),
            VarType::Str => output
                .as_str()
                .map_or(OwnedValue::None, |s| OwnedValue::Str(s.to_string())),
            VarType::None => OwnedValue::None,
        }
    }
}

fn presence_holds(cond: &VariablePresenceCondition, present: &HashSet<&str>) -> bool {
    match cond {
        VariablePresenceCondition::Always => true,
        VariablePresenceCondition::Never => false,
        VariablePresenceCondition::Present(name) => present.contains(name.as_ref()),
        VariablePresenceCondition::All(children) => {
            children.iter().all(|c| presence_holds(c, present))
        }
        VariablePresenceCondition::Any(children) => {
            children.iter().any(|c| presence_holds(c, present))
        }
    }
}

#[test]
fn test_generator_and_shrinker_valid() {
    let generator = (|g: &mut Source| gen_valid_expr(g))
        .with_shrink(shrink_expr)
        .boxed();
    let config = Config::default().tests(300).no_regressions();
    check_generator(&config, generator.clone(), |expr| infer_types(expr).is_ok()).assert_passed();
    check_shrinker(
        &config,
        generator,
        |expr| infer_types(expr).is_ok(),
        expr_size,
    )
    .assert_passed();
}

#[test]
fn prop_ast_serde_roundtrip() {
    let generator = (|g: &mut Source| gen_valid_expr(g))
        .with_shrink(shrink_expr)
        .boxed();
    check(
        &Config::default().tests(500).no_regressions(),
        generator,
        |expr| {
            let serialized = serialize(&expr);
            assert_eq!(expr.to_string(), serialized);
            let reparsed = deserialize(&serialized).expect("serialized AST must deserialize");
            reparsed == expr
        },
    )
    .assert_passed();
}

#[test]
fn prop_compile_and_eval_sound_matching_types() {
    let generator = (|g: &mut Source| gen_eval_case(g, false, None))
        .with_shrink(shrink_eval_case)
        .boxed();
    check(
        &Config::default().tests(250).no_regressions(),
        generator,
        |case| {
            let var_types: HashMap<&str, VarType> = case
                .bindings
                .iter()
                .map(|(name, ty, _)| (name.as_str(), *ty))
                .collect();
            let compiled = compile(&case.expr, &var_types).expect("valid expr must compile");
            classify(compiled.result_type() == VarType::None, "result_none");
            let mut arena = StringArena::new();
            let result = eval_compiled(&compiled, &case.bindings, &mut arena);

            // Verify `coerce_result_to_f64` contract matches the uncoerced result.
            match compiled.result_type() {
                VarType::I64 | VarType::U64 | VarType::F64 | VarType::Str => {
                    let coerced = compiled
                        .coerce_result_to_f64()
                        .expect("numeric or string result must coerce to f64");
                    let coerced_result = eval_compiled(&coerced, &case.bindings, &mut arena);
                    match (&result, &coerced_result) {
                        (OwnedValue::None, OwnedValue::None) => {}
                        (OwnedValue::I64(v), OwnedValue::F64(f)) => assert_eq!(*v as f64, *f),
                        (OwnedValue::U64(v), OwnedValue::F64(f)) => assert_eq!(*v as f64, *f),
                        (OwnedValue::F64(a), OwnedValue::F64(b)) => {
                            assert_eq!(a.to_bits(), b.to_bits());
                        }
                        (OwnedValue::Str(s), coerced_val) => {
                            let expected = s
                                .parse::<f64>()
                                .ok()
                                .and_then(SafeF64::new)
                                .map(SafeF64::get);
                            match (expected, coerced_val) {
                                (None, OwnedValue::None) => {}
                                (Some(e), OwnedValue::F64(a)) => {
                                    assert_eq!(e.to_bits(), a.to_bits(), "str={s:?}");
                                }
                                _ => panic!(
                                    "str coercion mismatch for {s:?}: expected {expected:?}, got \
                                     {coerced_val:?}"
                                ),
                            }
                        }
                        _ => panic!("unexpected coerced pair: {result:?} vs {coerced_result:?}"),
                    }
                }
                VarType::Bool | VarType::None => {
                    assert!(compiled.coerce_result_to_f64().is_err());
                }
            }
        },
    )
    .assert_passed();
}

#[test]
fn prop_compile_and_eval_sound_mismatched_types() {
    let generator = (|g: &mut Source| gen_eval_case(g, true, None))
        .with_shrink(shrink_eval_case)
        .boxed();
    check(
        &Config::default().tests(250).no_regressions(),
        generator,
        |case| {
            let var_types: HashMap<&str, VarType> = case
                .bindings
                .iter()
                .map(|(name, ty, _)| (name.as_str(), *ty))
                .collect();
            if let Ok(compiled) = compile(&case.expr, &var_types) {
                let mut arena = StringArena::new();
                let _ = eval_compiled(&compiled, &case.bindings, &mut arena);
            }
        },
    )
    .assert_passed();
}

#[test]
fn prop_required_presence_for_true_sound() {
    let generator = (|g: &mut Source| gen_eval_case(g, false, Some(ExprKind::Bool)))
        .with_shrink(shrink_eval_case)
        .boxed();
    check(
        &Config::default().tests(250).no_regressions(),
        generator,
        |case| {
            let var_types: HashMap<&str, VarType> = case
                .bindings
                .iter()
                .map(|(name, ty, _)| (name.as_str(), *ty))
                .collect();
            let compiled = compile(&case.expr, &var_types).expect("bool expr must compile");
            let mut arena = StringArena::new();
            let result = eval_compiled(&compiled, &case.bindings, &mut arena);
            if result == OwnedValue::Bool(true) {
                let present: HashSet<&str> = case
                    .bindings
                    .iter()
                    .filter(|(_, _, v)| *v != OwnedValue::None)
                    .map(|(name, _, _)| name.as_str())
                    .collect();
                let cond = required_presence_for_true(&case.expr);
                assert!(
                    presence_holds(&cond, &present),
                    "expr `{}` returned true with present={present:?}, but \
                     required_presence_for_true={cond:?}",
                    case.expr
                );
            }
        },
    )
    .assert_passed();
}

/// Generates expressions restricted to a subset with a straightforward pure-Rust reference
/// evaluator (using `f64` numbers so integer overflow semantics don't diverge).
fn gen_ref_expr(g: &mut Source, kind: ExprKind, depth: usize) -> UntypedExpr {
    if depth == 0 || g.bool_with(0.35) {
        if g.bool_with(0.55) {
            return gen_variable(g, kind);
        }
        return match kind {
            ExprKind::Bool => UntypedExpr::literal(g.bool()),
            ExprKind::Num => UntypedExpr::literal(
                Literal::try_from(*g.pick(&[-10.0, -2.5, 0.0, 1.5, 4.0, 10.0])).unwrap(),
            ),
            ExprKind::Str => UntypedExpr::literal(*g.pick(&["", "a", "ABC", "abc", "hello"])),
        };
    }
    let d = depth - 1;
    let res = match kind {
        ExprKind::Bool => match g.index(8) {
            0 => UntypedExpr::new_fn_call(
                Function::And,
                vec![
                    gen_ref_expr(g, ExprKind::Bool, d),
                    gen_ref_expr(g, ExprKind::Bool, d),
                ],
            ),
            1 => UntypedExpr::new_fn_call(
                Function::Or,
                vec![
                    gen_ref_expr(g, ExprKind::Bool, d),
                    gen_ref_expr(g, ExprKind::Bool, d),
                ],
            ),
            2 => UntypedExpr::new_fn_call(Function::Not, vec![gen_ref_expr(g, ExprKind::Bool, d)]),
            3 => {
                let k = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
                UntypedExpr::new_fn_call(Function::IsNull, vec![gen_ref_expr(g, k, d)])
            }
            4 => {
                let k = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
                UntypedExpr::new_fn_call(Function::IsNotNull, vec![gen_ref_expr(g, k, d)])
            }
            5 => {
                let k = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
                UntypedExpr::new_fn_call(
                    Function::Eq,
                    vec![gen_ref_expr(g, k, d), gen_ref_expr(g, k, d)],
                )
            }
            6 => {
                let k = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
                UntypedExpr::new_fn_call(
                    Function::Neq,
                    vec![gen_ref_expr(g, k, d), gen_ref_expr(g, k, d)],
                )
            }
            _ => {
                let func = *g.pick(&[Function::Gt, Function::GtEq, Function::Lt, Function::LtEq]);
                let k = *g.pick(&[ExprKind::Num, ExprKind::Str]);
                UntypedExpr::new_fn_call(func, vec![gen_ref_expr(g, k, d), gen_ref_expr(g, k, d)])
            }
        },
        ExprKind::Num => match g.index(7) {
            0 => UntypedExpr::new_fn_call(
                Function::Add,
                vec![gen_ref_num_arg(g, d), gen_ref_num_arg(g, d)],
            ),
            1 => UntypedExpr::new_fn_call(
                Function::Subtract,
                vec![gen_ref_num_arg(g, d), gen_ref_num_arg(g, d)],
            ),
            2 => UntypedExpr::new_fn_call(
                Function::Multiply,
                vec![gen_ref_num_arg(g, d), gen_ref_num_arg(g, d)],
            ),
            3 => UntypedExpr::new_fn_call(
                Function::Divide,
                vec![gen_ref_num_arg(g, d), gen_ref_num_arg(g, d)],
            ),
            4 => UntypedExpr::new_fn_call(Function::Abs, vec![gen_ref_num_arg(g, d)]),
            5 => UntypedExpr::new_fn_call(
                Function::Min,
                vec![gen_ref_num_arg(g, d), gen_ref_num_arg(g, d)],
            ),
            _ => UntypedExpr::new_fn_call(
                Function::If,
                vec![
                    gen_ref_expr(g, ExprKind::Bool, d),
                    gen_ref_expr(g, ExprKind::Num, d),
                    gen_ref_expr(g, ExprKind::Num, d),
                ],
            ),
        },
        ExprKind::Str => match g.index(3) {
            0 => UntypedExpr::new_fn_call(Function::Lower, vec![gen_ref_expr(g, ExprKind::Str, d)]),
            1 => UntypedExpr::new_fn_call(Function::Upper, vec![gen_ref_expr(g, ExprKind::Str, d)]),
            _ => UntypedExpr::new_fn_call(
                Function::If,
                vec![
                    gen_ref_expr(g, ExprKind::Bool, d),
                    gen_ref_expr(g, ExprKind::Str, d),
                    gen_ref_expr(g, ExprKind::Str, d),
                ],
            ),
        },
    };
    res.unwrap()
}

fn gen_ref_num_arg(g: &mut Source, depth: usize) -> UntypedExpr {
    if g.bool_with(0.3) {
        let func = if g.bool() {
            Function::Lower
        } else {
            Function::Upper
        };
        return UntypedExpr::new_fn_call(func, vec![gen_ref_expr(g, ExprKind::Str, depth)])
            .unwrap();
    }
    gen_ref_expr(g, ExprKind::Num, depth)
}

fn as_f64(val: &OwnedValue) -> Option<f64> {
    match val {
        OwnedValue::F64(v) => Some(*v),
        OwnedValue::Str(s) => s
            .parse::<f64>()
            .ok()
            .and_then(SafeF64::new)
            .map(SafeF64::get),
        _ => None,
    }
}

fn eval_ref(expr: &UntypedExpr, env: &HashMap<&str, OwnedValue>) -> OwnedValue {
    match expr {
        UntypedExpr::Literal(lit) => match lit {
            Literal::None => OwnedValue::None,
            Literal::Bool(v) => OwnedValue::Bool(*v),
            Literal::I64(v) => OwnedValue::F64(*v as f64),
            Literal::U64(v) => OwnedValue::F64(*v as f64),
            Literal::F64(v) => OwnedValue::F64(v.get()),
            Literal::String(v) => OwnedValue::Str(v.to_string()),
        },
        UntypedExpr::Variable(name) => env.get(name.as_ref()).cloned().unwrap_or(OwnedValue::None),
        UntypedExpr::FnCall { function, args } => {
            let vals: Vec<OwnedValue> = args.iter().map(|a| eval_ref(a, env)).collect();
            match function {
                Function::And => {
                    let mut acc = true;
                    for v in vals {
                        match v {
                            OwnedValue::Bool(b) => acc &= b,
                            _ => return OwnedValue::None,
                        }
                    }
                    OwnedValue::Bool(acc)
                }
                Function::Or => {
                    let mut any_present = false;
                    let mut acc = false;
                    for v in vals {
                        if let OwnedValue::Bool(b) = v {
                            any_present = true;
                            acc |= b;
                        }
                    }
                    if any_present {
                        OwnedValue::Bool(acc)
                    } else {
                        OwnedValue::None
                    }
                }
                Function::Not => match vals[0] {
                    OwnedValue::Bool(b) => OwnedValue::Bool(!b),
                    OwnedValue::None => OwnedValue::Bool(true),
                    _ => OwnedValue::None,
                },
                Function::IsNull => OwnedValue::Bool(vals[0] == OwnedValue::None),
                Function::IsNotNull => OwnedValue::Bool(vals[0] != OwnedValue::None),
                Function::If => match vals[0] {
                    OwnedValue::Bool(true) => vals[1].clone(),
                    OwnedValue::Bool(false) => vals[2].clone(),
                    _ => OwnedValue::None,
                },
                Function::Add => match (as_f64(&vals[0]), as_f64(&vals[1])) {
                    (Some(a), Some(b)) => OwnedValue::F64(a + b),
                    _ => OwnedValue::None,
                },
                Function::Subtract => match (as_f64(&vals[0]), as_f64(&vals[1])) {
                    (Some(a), Some(b)) => OwnedValue::F64(a - b),
                    _ => OwnedValue::None,
                },
                Function::Multiply => match (as_f64(&vals[0]), as_f64(&vals[1])) {
                    (Some(a), Some(b)) => OwnedValue::F64(a * b),
                    _ => OwnedValue::None,
                },
                Function::Divide => match (as_f64(&vals[0]), as_f64(&vals[1])) {
                    (Some(_), Some(0.0)) => OwnedValue::None,
                    (Some(a), Some(b)) => OwnedValue::F64(a / b),
                    _ => OwnedValue::None,
                },
                Function::Abs => match as_f64(&vals[0]) {
                    Some(a) => OwnedValue::F64(a.abs()),
                    None => OwnedValue::None,
                },
                Function::Min => match (as_f64(&vals[0]), as_f64(&vals[1])) {
                    (Some(a), Some(b)) => OwnedValue::F64(if a < b { a } else { b }),
                    _ => OwnedValue::None,
                },
                Function::Lower => match &vals[0] {
                    OwnedValue::Str(s) => OwnedValue::Str(s.to_lowercase()),
                    _ => OwnedValue::None,
                },
                Function::Upper => match &vals[0] {
                    OwnedValue::Str(s) => OwnedValue::Str(s.to_uppercase()),
                    _ => OwnedValue::None,
                },
                Function::Eq => match (&vals[0], &vals[1]) {
                    (OwnedValue::None, _) | (_, OwnedValue::None) => OwnedValue::None,
                    (OwnedValue::Bool(a), OwnedValue::Bool(b)) => OwnedValue::Bool(a == b),
                    (OwnedValue::F64(a), OwnedValue::F64(b)) => OwnedValue::Bool(a == b),
                    (OwnedValue::Str(a), OwnedValue::Str(b)) => OwnedValue::Bool(a == b),
                    _ => OwnedValue::Bool(false),
                },
                Function::Neq => {
                    // `NEQ` uses `NOT(EQ(...))` semantics: an absent operand yields `true`.
                    let eq = match (&vals[0], &vals[1]) {
                        (OwnedValue::None, _) | (_, OwnedValue::None) => {
                            return OwnedValue::Bool(true);
                        }
                        (OwnedValue::Bool(a), OwnedValue::Bool(b)) => a == b,
                        (OwnedValue::F64(a), OwnedValue::F64(b)) => a == b,
                        (OwnedValue::Str(a), OwnedValue::Str(b)) => a == b,
                        _ => false,
                    };
                    OwnedValue::Bool(!eq)
                }
                Function::Gt | Function::GtEq | Function::Lt | Function::LtEq => {
                    let ord = match (&vals[0], &vals[1]) {
                        (OwnedValue::None, _) | (_, OwnedValue::None) => return OwnedValue::None,
                        (OwnedValue::F64(a), OwnedValue::F64(b)) => a.partial_cmp(b),
                        (OwnedValue::Str(a), OwnedValue::Str(b)) => Some(a.cmp(b)),
                        _ => return OwnedValue::Bool(false),
                    };
                    let Some(ord) = ord else {
                        return OwnedValue::None;
                    };
                    let res = match function {
                        Function::Gt => ord.is_gt(),
                        Function::GtEq => ord.is_ge(),
                        Function::Lt => ord.is_lt(),
                        Function::LtEq => ord.is_le(),
                        _ => unreachable!(),
                    };
                    OwnedValue::Bool(res)
                }
                _ => unreachable!("unexpected function in ref generator: {function:?}"),
            }
        }
    }
}

#[test]
fn prop_compile_matches_reference_evaluator() {
    let generator = (|g: &mut Source| {
        let kind = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
        let expr = gen_ref_expr(g, kind, g.size().min(3));
        let mut bindings = Vec::new();
        for &var in ALL_VARS {
            if g.bool_with(0.15) {
                continue;
            }
            let (ty, val) = if var.starts_with('b') {
                let v = if g.bool_with(0.25) {
                    OwnedValue::None
                } else {
                    OwnedValue::Bool(g.bool())
                };
                (VarType::Bool, v)
            } else if var.starts_with('s') {
                let v = if g.bool_with(0.25) {
                    OwnedValue::None
                } else {
                    OwnedValue::Str(
                        (*g.pick(&["", "a", "12", "-3.5", "-0.0", "1e2", "NaN", "inf"]))
                            .to_string(),
                    )
                };
                (VarType::Str, v)
            } else {
                let v = if g.bool_with(0.25) {
                    OwnedValue::None
                } else {
                    OwnedValue::F64(*g.pick(&[-10.0, -2.5, 0.0, 1.5, 4.0, 10.0]))
                };
                (VarType::F64, v)
            };
            bindings.push((var.to_string(), ty, val));
        }
        EvalCase { expr, bindings }
    })
    .with_shrink(shrink_eval_case)
    .boxed();

    check(
        &Config::default().tests(300).no_regressions(),
        generator,
        |case| {
            let var_types: HashMap<&str, VarType> = case
                .bindings
                .iter()
                .map(|(name, ty, _)| (name.as_str(), *ty))
                .collect();
            let compiled = compile(&case.expr, &var_types).expect("ref expr must compile");
            let mut arena = StringArena::new();
            let actual = eval_compiled(&compiled, &case.bindings, &mut arena);
            let env: HashMap<&str, OwnedValue> = case
                .bindings
                .iter()
                .map(|(name, _, val)| (name.as_str(), val.clone()))
                .collect();
            let expected = eval_ref(&case.expr, &env);
            let actual_norm = match actual {
                OwnedValue::I64(v) => OwnedValue::F64(v as f64),
                OwnedValue::U64(v) => OwnedValue::F64(v as f64),
                other => other,
            };
            match (&actual_norm, &expected) {
                (OwnedValue::F64(a), OwnedValue::F64(b)) if a.is_nan() && b.is_nan() => {}
                (OwnedValue::F64(a), OwnedValue::F64(b)) => {
                    assert_eq!(
                        a, b,
                        "mismatch for `{}` with bindings {:?}",
                        case.expr, case.bindings
                    );
                }
                _ => assert_eq!(
                    actual_norm, expected,
                    "mismatch for `{}` with bindings {:?}",
                    case.expr, case.bindings
                ),
            }
        },
    )
    .assert_passed();
}
