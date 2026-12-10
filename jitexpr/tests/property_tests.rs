//! Property-based tests for `jitexpr` using `ephyra`.
//!
//! Verifies:
//! 1. Exhaustive `Function` registry, generator/shrinker invariants (`check_generator` /
//!    `check_shrinker`), and generator coverage gates (all 38 functions, deep nesting, coercions).
//! 2. Deterministic exhaustive matrix across all 38 functions and all 11 string-function coercion
//!    paths.
//! 3. AST serialization / deserialization round-trips, and `deserialize` on arbitrary input.
//! 4. Multi-row compiler & runtime soundness across matching, missing, and mismatched column types
//!    (shared `StringArena`, poisoned absent inputs, raw ABI invariants, and `coerce_result_to_f64`
//!    consistency), typed serialization, and the compilation cache.
//! 5. Soundness of `required_presence_for_true` against compiled evaluation.
//! 6. Equivalence with a reference evaluator over columns of any type (`reference`), metamorphic
//!    relations, and exact mixed `i64`/`u64`/`f64` comparisons.

#[allow(clippy::single_component_path_imports)]
use jitexpr;

mod common;
mod reference;

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use common::{
    ALL_FUNCTIONS, ALL_VARS, BOOL_FUNCTIONS, CONCRETE_STR_FUNCTIONS, EDGE_F64_RUNTIME, EDGE_I64,
    EDGE_U64, EvalBatch, ExprKind, NUM_FUNCTIONS, OwnedValue, STR_FUNCTIONS, collect_functions,
    default_type_for_var, eval_batch_gen, eval_batch_metrics, eval_compiled_checked, expr_depth,
    expr_metrics, expr_size, function_return_kind, gen_eval_batch, gen_expr_with_budget,
    gen_null_rate, gen_short_str_value, gen_unaliased_expr_of_kind, gen_valid_expr,
    gen_value_for_type, is_valid_eval_batch, is_valid_expr, shrink_eval_batch, shrink_expr_size,
    test_config, valid_expr_boxgen, values_bit_equal,
};
use ephyra::{BoxGen, Config, GenExt, Source, check, check_generator, check_shrinker, classify};
use jitexpr::ast::{
    Function, Literal, UntypedExpr, VariablePresenceCondition, deserialize, infer_types,
    required_presence_for_true, serialize,
};
use jitexpr::compile::{ExprCompilationCache, StringArena, compile};
use jitexpr::types::{SafeF64, VarType};
use reference::Reference;

// The generators checked by `ephyra check` (the ignored `__ephyra_check_*` tests).

#[ephyra::generator(is_valid_expr, metrics = expr_metrics)]
fn valid_expr_gen() -> BoxGen<UntypedExpr> {
    valid_expr_boxgen()
}

#[ephyra::generator(is_valid_eval_batch, metrics = eval_batch_metrics)]
fn eval_batch_matching_gen() -> BoxGen<EvalBatch> {
    eval_batch_gen(false, None, 8)
}

#[ephyra::generator(is_valid_eval_batch, metrics = eval_batch_metrics)]
fn eval_batch_mismatched_gen() -> BoxGen<EvalBatch> {
    eval_batch_gen(true, None, 8)
}

#[ephyra::generator(is_valid_eval_batch, metrics = eval_batch_metrics)]
fn bool_expr_batch_gen() -> BoxGen<EvalBatch> {
    eval_batch_gen(false, Some(ExprKind::Bool), 8)
}

fn var_type_map(batch: &EvalBatch) -> HashMap<&str, VarType> {
    batch
        .var_types
        .iter()
        .map(|(name, ty)| (name.as_str(), *ty))
        .collect()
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

fn is_str_fn_expr(expr: &UntypedExpr) -> bool {
    match expr {
        UntypedExpr::FnCall {
            function: Function::If,
            args,
        } => args.iter().skip(1).any(is_str_fn_expr),
        UntypedExpr::FnCall { function, .. } => {
            function_return_kind(*function) == Some(ExprKind::Str)
        }
        UntypedExpr::Literal(_) | UntypedExpr::Variable(_) => false,
    }
}

fn is_num_expr(expr: &UntypedExpr) -> bool {
    match expr {
        UntypedExpr::Literal(Literal::I64(_) | Literal::U64(_) | Literal::F64(_)) => true,
        UntypedExpr::Variable(v) => v.starts_with('n'),
        UntypedExpr::FnCall {
            function: Function::If,
            args,
        } => args.iter().skip(1).any(is_num_expr),
        UntypedExpr::FnCall { function, .. } => {
            function_return_kind(*function) == Some(ExprKind::Num)
        }
        _ => false,
    }
}

fn is_bool_expr(expr: &UntypedExpr) -> bool {
    match expr {
        UntypedExpr::Literal(Literal::Bool(_)) => true,
        UntypedExpr::Variable(v) => v.starts_with('b'),
        UntypedExpr::FnCall { function, .. } => {
            function_return_kind(*function) == Some(ExprKind::Bool)
        }
        _ => false,
    }
}

#[derive(Default)]
struct CoverageStats {
    seen_funcs: HashSet<Function>,
    saw_if_bridge: bool,
    saw_if_bool: bool,
    saw_str_in_ord_cmp: bool,
    saw_str_in_eq_cmp: bool,
    saw_str_in_num_op: bool,
    saw_literal_none: bool,
}

fn scan_coverage(expr: &UntypedExpr, stats: &mut CoverageStats) {
    match expr {
        UntypedExpr::Literal(Literal::None) => stats.saw_literal_none = true,
        UntypedExpr::Literal(_) | UntypedExpr::Variable(_) => {}
        UntypedExpr::FnCall { function, args } => {
            stats.seen_funcs.insert(*function);
            match function {
                Function::If if args.len() == 3 => {
                    if (is_str_fn_expr(&args[1]) && is_num_expr(&args[2]))
                        || (is_str_fn_expr(&args[2]) && is_num_expr(&args[1]))
                    {
                        stats.saw_if_bridge = true;
                    }
                    if is_bool_expr(&args[1]) && is_bool_expr(&args[2]) {
                        stats.saw_if_bool = true;
                    }
                }
                Function::Gt | Function::GtEq | Function::Lt | Function::LtEq
                    if args.len() == 2 =>
                {
                    if (is_str_fn_expr(&args[0]) && is_num_expr(&args[1]))
                        || (is_str_fn_expr(&args[1]) && is_num_expr(&args[0]))
                    {
                        stats.saw_str_in_ord_cmp = true;
                    }
                }
                Function::Eq | Function::Neq if args.len() == 2 => {
                    if (is_str_fn_expr(&args[0]) && is_num_expr(&args[1]))
                        || (is_str_fn_expr(&args[1]) && is_num_expr(&args[0]))
                    {
                        stats.saw_str_in_eq_cmp = true;
                    }
                }
                f if function_return_kind(*f) == Some(ExprKind::Num)
                    && *f != Function::SubstringCount
                    && args.iter().any(is_str_fn_expr) =>
                {
                    stats.saw_str_in_num_op = true;
                }
                _ => {}
            }
            for arg in args {
                scan_coverage(arg, stats);
            }
        }
    }
}

#[test]
fn test_generator_coverage_and_shrinker_valid() {
    // Verify registry consistency with the exhaustive `function_return_kind` match.
    let all_set: HashSet<Function> = ALL_FUNCTIONS.iter().copied().collect();
    assert_eq!(
        all_set.len(),
        ALL_FUNCTIONS.len(),
        "duplicate in ALL_FUNCTIONS"
    );
    let covered_by_lists: HashSet<Function> = BOOL_FUNCTIONS
        .iter()
        .chain(NUM_FUNCTIONS)
        .chain(STR_FUNCTIONS)
        .copied()
        .collect();
    assert_eq!(all_set, covered_by_lists);
    for &f in CONCRETE_STR_FUNCTIONS {
        assert_eq!(function_return_kind(f), Some(ExprKind::Str));
    }

    let expr_gen = (|g: &mut Source| gen_valid_expr(g))
        .with_shrink(shrink_expr_size)
        .boxed();
    let config = Config::default().tests(300).no_regressions();
    check_generator(&config, expr_gen.clone(), |expr| infer_types(expr).is_ok()).assert_passed();
    check_shrinker(
        &config,
        expr_gen,
        |expr| infer_types(expr).is_ok(),
        expr_size,
    )
    .assert_passed();

    let batch_gen = (|g: &mut Source| gen_eval_batch(g, true, None, 4))
        .with_shrink(shrink_eval_batch)
        .boxed();
    // Shrink candidates are checked against the predicate; that shrink chains settle is checked by
    // `ephyra check` (the ignored `__ephyra_check_*` tests).
    check_generator(
        &Config::default().tests(200).no_regressions(),
        batch_gen,
        is_valid_eval_batch,
    )
    .assert_passed();

    // Distribution / coverage gate across 1,000 generated expressions.
    let mut stats = CoverageStats::default();
    let mut max_depth = 0usize;

    let mut collected = Vec::new();
    let cov_gen = (|g: &mut Source| gen_valid_expr(g)).boxed();
    check(
        &Config::default()
            .tests(1000)
            .seed(0xC0DE_5EED)
            .no_regressions(),
        cov_gen,
        |expr| {
            collected.push(expr);
            true
        },
    )
    .assert_passed();

    for expr in &collected {
        max_depth = max_depth.max(expr_depth(expr));
        scan_coverage(expr, &mut stats);
    }

    let missing_funcs: Vec<Function> = ALL_FUNCTIONS
        .iter()
        .copied()
        .filter(|f| !stats.seen_funcs.contains(f))
        .collect();
    assert!(
        missing_funcs.is_empty(),
        "generator missed functions: {missing_funcs:?}"
    );
    assert!(
        max_depth >= 6,
        "expected deep skewed expressions (depth >= 6), got max_depth={max_depth}"
    );
    assert!(
        stats.saw_if_bridge,
        "generator never produced IF(str_fn, num)"
    );
    assert!(stats.saw_if_bool, "generator never produced IF over Bool");
    assert!(
        stats.saw_str_in_ord_cmp,
        "generator never produced ordered comparison mixing str_fn and num"
    );
    assert!(
        stats.saw_str_in_eq_cmp,
        "generator never produced EQ/NEQ mixing str_fn and num"
    );
    assert!(
        stats.saw_str_in_num_op,
        "generator never produced str_fn inside numeric op"
    );
    assert!(
        stats.saw_literal_none,
        "generator never produced Literal::None"
    );
}

fn sample_call_for_function(func: Function) -> UntypedExpr {
    let res = match func {
        Function::And => UntypedExpr::new_fn_call(
            Function::And,
            vec![UntypedExpr::variable("b0"), UntypedExpr::variable("b1")],
        ),
        Function::Or => UntypedExpr::new_fn_call(
            Function::Or,
            vec![UntypedExpr::variable("b0"), UntypedExpr::variable("b1")],
        ),
        Function::Not => UntypedExpr::new_fn_call(Function::Not, vec![UntypedExpr::variable("b0")]),
        Function::IsNull => {
            UntypedExpr::new_fn_call(Function::IsNull, vec![UntypedExpr::variable("n0")])
        }
        Function::IsNotNull => {
            UntypedExpr::new_fn_call(Function::IsNotNull, vec![UntypedExpr::variable("s0")])
        }
        Function::Eq => UntypedExpr::new_fn_call(
            Function::Eq,
            vec![UntypedExpr::variable("n0"), UntypedExpr::variable("n1")],
        ),
        Function::Neq => UntypedExpr::new_fn_call(
            Function::Neq,
            vec![UntypedExpr::variable("s0"), UntypedExpr::variable("s1")],
        ),
        Function::Gt => UntypedExpr::new_fn_call(
            Function::Gt,
            vec![UntypedExpr::variable("n0"), UntypedExpr::variable("n2")],
        ),
        Function::GtEq => UntypedExpr::new_fn_call(
            Function::GtEq,
            vec![UntypedExpr::variable("n1"), UntypedExpr::variable("n0")],
        ),
        Function::Lt => UntypedExpr::new_fn_call(
            Function::Lt,
            vec![UntypedExpr::variable("s0"), UntypedExpr::variable("s1")],
        ),
        Function::LtEq => UntypedExpr::new_fn_call(
            Function::LtEq,
            vec![UntypedExpr::variable("n2"), UntypedExpr::variable("n0")],
        ),
        Function::RegexpLike => UntypedExpr::new_fn_call(
            Function::RegexpLike,
            vec![UntypedExpr::variable("s0"), UntypedExpr::literal("(\\d+)")],
        ),
        Function::Add => UntypedExpr::new_fn_call(
            Function::Add,
            vec![
                UntypedExpr::variable("n0"),
                UntypedExpr::variable("n1"),
                UntypedExpr::variable("n2"),
            ],
        ),
        Function::Subtract => UntypedExpr::new_fn_call(
            Function::Subtract,
            vec![UntypedExpr::variable("n0"), UntypedExpr::variable("n2")],
        ),
        Function::Multiply => UntypedExpr::new_fn_call(
            Function::Multiply,
            vec![UntypedExpr::variable("n0"), UntypedExpr::variable("n1")],
        ),
        Function::Divide => UntypedExpr::new_fn_call(
            Function::Divide,
            vec![UntypedExpr::variable("n0"), UntypedExpr::variable("n2")],
        ),
        Function::IntMod => UntypedExpr::new_fn_call(
            Function::IntMod,
            vec![UntypedExpr::variable("n0"), UntypedExpr::variable("n2")],
        ),
        Function::Abs => UntypedExpr::new_fn_call(Function::Abs, vec![UntypedExpr::variable("n0")]),
        Function::Ceil => {
            UntypedExpr::new_fn_call(Function::Ceil, vec![UntypedExpr::variable("n2")])
        }
        Function::Floor => {
            UntypedExpr::new_fn_call(Function::Floor, vec![UntypedExpr::variable("n2")])
        }
        Function::Round => UntypedExpr::new_fn_call(
            Function::Round,
            vec![UntypedExpr::variable("n2"), UntypedExpr::literal(1i64)],
        ),
        Function::Pow => UntypedExpr::new_fn_call(
            Function::Pow,
            vec![UntypedExpr::variable("n0"), UntypedExpr::variable("n2")],
        ),
        Function::Sqrt => {
            UntypedExpr::new_fn_call(Function::Sqrt, vec![UntypedExpr::variable("n2")])
        }
        Function::Min => UntypedExpr::new_fn_call(
            Function::Min,
            vec![UntypedExpr::variable("n0"), UntypedExpr::variable("n1")],
        ),
        Function::Max => UntypedExpr::new_fn_call(
            Function::Max,
            vec![UntypedExpr::variable("n1"), UntypedExpr::variable("n2")],
        ),
        Function::SubstringCount => UntypedExpr::new_fn_call(
            Function::SubstringCount,
            vec![UntypedExpr::variable("s0"), UntypedExpr::literal("1")],
        ),
        Function::Lower => {
            UntypedExpr::new_fn_call(Function::Lower, vec![UntypedExpr::variable("s0")])
        }
        Function::Upper => {
            UntypedExpr::new_fn_call(Function::Upper, vec![UntypedExpr::variable("s0")])
        }
        Function::Trim => UntypedExpr::new_fn_call(
            Function::Trim,
            vec![
                UntypedExpr::variable("s0"),
                UntypedExpr::literal(" "),
                UntypedExpr::literal("both"),
            ],
        ),
        Function::Left => UntypedExpr::new_fn_call(
            Function::Left,
            vec![UntypedExpr::variable("s0"), UntypedExpr::literal(2i64)],
        ),
        Function::Right => UntypedExpr::new_fn_call(
            Function::Right,
            vec![UntypedExpr::variable("s0"), UntypedExpr::literal(2i64)],
        ),
        Function::Substring => UntypedExpr::new_fn_call(
            Function::Substring,
            vec![
                UntypedExpr::variable("s0"),
                UntypedExpr::literal(0i64),
                UntypedExpr::literal(2i64),
            ],
        ),
        Function::SplitAfter => UntypedExpr::new_fn_call(
            Function::SplitAfter,
            vec![UntypedExpr::variable("s0"), UntypedExpr::literal("=")],
        ),
        Function::SplitBefore => UntypedExpr::new_fn_call(
            Function::SplitBefore,
            vec![UntypedExpr::variable("s0"), UntypedExpr::literal(".")],
        ),
        Function::Concat => UntypedExpr::new_fn_call(
            Function::Concat,
            vec![
                UntypedExpr::literal(""),
                UntypedExpr::literal("false"),
                UntypedExpr::variable("s0"),
                UntypedExpr::variable("s1"),
            ],
        ),
        Function::TextJoin => UntypedExpr::new_fn_call(
            Function::TextJoin,
            vec![
                UntypedExpr::literal(""),
                UntypedExpr::literal("true"),
                UntypedExpr::variable("s0"),
                UntypedExpr::variable("s1"),
            ],
        ),
        Function::RegexpExtract => UntypedExpr::new_fn_call(
            Function::RegexpExtract,
            vec![
                UntypedExpr::variable("s0"),
                UntypedExpr::literal("(\\d+)"),
                UntypedExpr::literal(1u64),
            ],
        ),
        Function::If => UntypedExpr::new_fn_call(
            Function::If,
            vec![
                UntypedExpr::variable("b0"),
                UntypedExpr::variable("n0"),
                UntypedExpr::variable("n2"),
            ],
        ),
    };
    res.expect("sample call must be valid")
}

/// Deterministic exhaustive matrix: guarantees every one of the 38 functions and all 11 string
/// coercion sites compile, pass ABI checks, and handle absent / poisoned rows cleanly.
#[test]
fn test_exhaustive_function_and_coercion_matrix() {
    let var_types = HashMap::from([
        ("b0", VarType::Bool),
        ("b1", VarType::Bool),
        ("n0", VarType::I64),
        ("n1", VarType::U64),
        ("n2", VarType::F64),
        ("s0", VarType::Str),
        ("s1", VarType::Str),
    ]);
    let rows: Vec<Vec<(String, OwnedValue)>> = vec![
        vec![
            ("b0".into(), OwnedValue::Bool(true)),
            ("b1".into(), OwnedValue::Bool(false)),
            ("n0".into(), OwnedValue::I64(-7)),
            ("n1".into(), OwnedValue::U64(42)),
            ("n2".into(), OwnedValue::F64(2.5)),
            ("s0".into(), OwnedValue::Str("12".into())),
            ("s1".into(), OwnedValue::Str("34".into())),
        ],
        vec![
            ("b0".into(), OwnedValue::Bool(false)),
            ("b1".into(), OwnedValue::None),
            ("n0".into(), OwnedValue::None),
            ("n1".into(), OwnedValue::None),
            ("n2".into(), OwnedValue::F64(-0.0)),
            ("s0".into(), OwnedValue::Str("latency=42".into())),
            ("s1".into(), OwnedValue::None),
        ],
        vec![
            ("b0".into(), OwnedValue::None),
            ("b1".into(), OwnedValue::None),
            ("n0".into(), OwnedValue::None),
            ("n1".into(), OwnedValue::None),
            ("n2".into(), OwnedValue::None),
            ("s0".into(), OwnedValue::None),
            ("s1".into(), OwnedValue::None),
        ],
    ];

    let check_expr = |expr: &UntypedExpr| {
        assert!(
            infer_types(expr).is_ok(),
            "matrix expr failed infer_types: `{expr}`"
        );
        let serialized = serialize(expr);
        assert_eq!(deserialize(&serialized).unwrap(), *expr);

        let compiled = compile(expr, &var_types)
            .unwrap_or_else(|e| panic!("matrix expr failed compile: `{expr}`: {e}"));
        let mut arena_clean = StringArena::new();
        let mut arena_poison = StringArena::new();
        for row in &rows {
            let (v1, _) = eval_compiled_checked(&compiled, row, &mut arena_clean, false);
            let (v2, _) = eval_compiled_checked(&compiled, row, &mut arena_poison, true);
            assert!(
                values_bit_equal(&v1, &v2),
                "poison mismatch for `{expr}`: {v1:?} vs {v2:?}"
            );
        }
        if matches!(
            compiled.result_type(),
            VarType::I64 | VarType::U64 | VarType::F64 | VarType::Str
        ) {
            let coerced = compiled.coerce_result_to_f64().unwrap();
            let mut arena = StringArena::new();
            for row in &rows {
                let _ = eval_compiled_checked(&coerced, row, &mut arena, true);
            }
        }
    };

    // 1. Every one of the 38 functions: root, IF with present & absent sibling, EQ/NEQ/IS_NULL.
    let mut covered = HashSet::new();
    for &func in ALL_FUNCTIONS {
        let call = sample_call_for_function(func);
        collect_functions(&call, &mut covered);
        check_expr(&call);

        // IF with missing/absent sibling.
        let if_missing = UntypedExpr::new_fn_call(
            Function::If,
            vec![
                UntypedExpr::variable("b0"),
                call.clone(),
                UntypedExpr::variable("missing_col"),
            ],
        )
        .unwrap();
        check_expr(&if_missing);

        // EQ / NEQ / IS_NULL / IS_NOT_NULL.
        for unary in [Function::IsNull, Function::IsNotNull] {
            check_expr(&UntypedExpr::new_fn_call(unary, vec![call.clone()]).unwrap());
        }
        for eq_fn in [Function::Eq, Function::Neq] {
            check_expr(&UntypedExpr::new_fn_call(eq_fn, vec![call.clone(), call.clone()]).unwrap());
        }
    }
    assert_eq!(covered.len(), ALL_FUNCTIONS.len());

    // 2. Every one of the 11 concrete string functions in every numeric/coercion context.
    for &str_fn in CONCRETE_STR_FUNCTIONS {
        let call = sample_call_for_function(str_fn);
        let numeric_contexts = vec![
            UntypedExpr::new_fn_call(
                Function::Add,
                vec![call.clone(), UntypedExpr::literal(1i64)],
            )
            .unwrap(),
            UntypedExpr::new_fn_call(
                Function::Divide,
                vec![
                    call.clone(),
                    UntypedExpr::literal(Literal::try_from(2.0f64).unwrap()),
                ],
            )
            .unwrap(),
            UntypedExpr::new_fn_call(
                Function::Min,
                vec![call.clone(), UntypedExpr::variable("n1")],
            )
            .unwrap(),
            UntypedExpr::new_fn_call(Function::Abs, vec![call.clone()]).unwrap(),
            UntypedExpr::new_fn_call(Function::Ceil, vec![call.clone()]).unwrap(),
            UntypedExpr::new_fn_call(Function::Floor, vec![call.clone()]).unwrap(),
            UntypedExpr::new_fn_call(Function::Round, vec![call.clone()]).unwrap(),
            UntypedExpr::new_fn_call(
                Function::Pow,
                vec![
                    call.clone(),
                    UntypedExpr::literal(Literal::try_from(2.0f64).unwrap()),
                ],
            )
            .unwrap(),
            UntypedExpr::new_fn_call(Function::Sqrt, vec![call.clone()]).unwrap(),
            UntypedExpr::new_fn_call(
                Function::IntMod,
                vec![call.clone(), UntypedExpr::literal(5i64)],
            )
            .unwrap(),
            // IF bridging with i64, u64 variable, f64, and CEIL.
            UntypedExpr::new_fn_call(
                Function::If,
                vec![
                    UntypedExpr::variable("b0"),
                    call.clone(),
                    UntypedExpr::literal(0i64),
                ],
            )
            .unwrap(),
            UntypedExpr::new_fn_call(
                Function::If,
                vec![
                    UntypedExpr::variable("b0"),
                    call.clone(),
                    UntypedExpr::variable("n1"),
                ],
            )
            .unwrap(),
            UntypedExpr::new_fn_call(
                Function::If,
                vec![
                    UntypedExpr::variable("b0"),
                    call.clone(),
                    UntypedExpr::new_fn_call(Function::Ceil, vec![UntypedExpr::variable("n2")])
                        .unwrap(),
                ],
            )
            .unwrap(),
            // Numeric comparisons (GT, LT, EQ, NEQ).
            UntypedExpr::new_fn_call(
                Function::Gt,
                vec![call.clone(), UntypedExpr::literal(10i64)],
            )
            .unwrap(),
            UntypedExpr::new_fn_call(
                Function::Lt,
                vec![
                    UntypedExpr::literal(Literal::try_from(10.0f64).unwrap()),
                    call.clone(),
                ],
            )
            .unwrap(),
            UntypedExpr::new_fn_call(
                Function::Eq,
                vec![call.clone(), UntypedExpr::literal(12u64)],
            )
            .unwrap(),
            UntypedExpr::new_fn_call(
                Function::Neq,
                vec![call.clone(), UntypedExpr::literal(12i64)],
            )
            .unwrap(),
        ];
        for ctx_expr in &numeric_contexts {
            check_expr(ctx_expr);
        }
    }
}

#[ephyra::test(config = test_config(500), gen = valid_expr_gen())]
fn prop_ast_serde_roundtrip(expr: UntypedExpr) -> bool {
    let serialized = serialize(&expr);
    assert_eq!(expr.to_string(), serialized);
    let reparsed = deserialize(&serialized).expect("serialized AST must deserialize");
    reparsed == expr
}

#[ephyra::test(config = test_config(250), gen = eval_batch_matching_gen())]
fn prop_compile_and_eval_sound_matching_types(batch: EvalBatch) {
    let var_types: HashMap<&str, VarType> = batch
        .var_types
        .iter()
        .map(|(name, ty)| (name.as_str(), *ty))
        .collect();
    let compiled = compile(&batch.expr, &var_types).expect("valid expr must compile");
    classify(compiled.result_type() == VarType::None, "result_none");
    let mut arena = StringArena::new();
    let mut poisoned_arena = StringArena::new();
    let mut coerced_arena = StringArena::new();

    let coerced_res = compiled.coerce_result_to_f64();
    match compiled.result_type() {
        VarType::I64 | VarType::U64 | VarType::F64 | VarType::Str => {
            assert!(
                coerced_res.is_ok(),
                "numeric or string result must coerce to f64"
            );
        }
        VarType::Bool | VarType::None => {
            assert!(coerced_res.is_err());
        }
    }

    for row in &batch.rows {
        let (result, _) = eval_compiled_checked(&compiled, row, &mut arena, false);
        let (poisoned, _) = eval_compiled_checked(&compiled, row, &mut poisoned_arena, true);
        assert!(
            values_bit_equal(&result, &poisoned),
            "poisoned absent inputs diverged for `{}`: {result:?} vs {poisoned:?}",
            batch.expr
        );

        if let Ok(ref coerced) = coerced_res {
            let (coerced_result, _) = eval_compiled_checked(coerced, row, &mut coerced_arena, true);
            match (&result, &coerced_result) {
                (OwnedValue::None, OwnedValue::None) => {}
                (OwnedValue::I64(v), OwnedValue::F64(f)) => {
                    assert_eq!((*v as f64).to_bits(), f.to_bits());
                }
                (OwnedValue::U64(v), OwnedValue::F64(f)) => {
                    assert_eq!((*v as f64).to_bits(), f.to_bits());
                }
                (OwnedValue::F64(a), OwnedValue::F64(b)) => {
                    assert!(
                        (a.is_nan() && b.is_nan()) || a.to_bits() == b.to_bits(),
                        "f64 coercion mismatch: {a:?} vs {b:?}"
                    );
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
    }
}

#[ephyra::test(config = test_config(250), gen = eval_batch_mismatched_gen())]
fn prop_compile_and_eval_sound_mismatched_types(batch: EvalBatch) {
    let var_types: HashMap<&str, VarType> = batch
        .var_types
        .iter()
        .map(|(name, ty)| (name.as_str(), *ty))
        .collect();
    // Valid expressions with mismatched column types must still compile (degrading incompatible
    // columns to absent rather than failing compilation).
    let compiled = compile(&batch.expr, &var_types).unwrap_or_else(|err| {
        panic!(
            "mismatched-column compile unexpectedly failed for `{}` with {:?}: {err}",
            batch.expr, batch.var_types
        )
    });
    let mut arena = StringArena::new();
    let mut poisoned_arena = StringArena::new();
    for row in &batch.rows {
        let (v1, _) = eval_compiled_checked(&compiled, row, &mut arena, false);
        let (v2, _) = eval_compiled_checked(&compiled, row, &mut poisoned_arena, true);
        assert!(
            values_bit_equal(&v1, &v2),
            "poisoned absent inputs diverged on mismatched types for `{}`: {v1:?} vs {v2:?}",
            batch.expr
        );
    }
}

#[ephyra::test(config = test_config(250), gen = bool_expr_batch_gen())]
fn prop_required_presence_for_true_sound(batch: EvalBatch) {
    let var_types: HashMap<&str, VarType> = batch
        .var_types
        .iter()
        .map(|(name, ty)| (name.as_str(), *ty))
        .collect();
    let compiled = compile(&batch.expr, &var_types).expect("bool expr must compile");
    let cond = required_presence_for_true(&batch.expr);
    let mut arena = StringArena::new();
    for row in &batch.rows {
        let (result, _) = eval_compiled_checked(&compiled, row, &mut arena, false);
        if result == OwnedValue::Bool(true) {
            let present: HashSet<&str> = row
                .iter()
                .filter(|(_, v)| *v != OwnedValue::None)
                .map(|(name, _)| name.as_str())
                .collect();
            assert!(
                presence_holds(&cond, &present),
                "expr `{}` returned true with present={present:?}, but \
                 required_presence_for_true={cond:?}",
                batch.expr
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Reference evaluator
// ---------------------------------------------------------------------------

/// Batches for the reference evaluator: columns of the types of their kind (numerical columns of
/// any numerical type), short strings (the reference does not model the capacity of the string
/// arena), and variables only used in a context of their kind.
fn gen_reference_batch(g: &mut Source) -> EvalBatch {
    let kind = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
    let expr = gen_unaliased_expr_of_kind(g, kind);
    let mut var_types = Vec::new();
    for &var in ALL_VARS {
        if g.bool_with(0.08) {
            continue;
        }
        var_types.push((var.to_string(), default_type_for_var(g, var)));
    }
    let null_rate = gen_null_rate(g);
    let rows = (0..6)
        .map(|row_index| {
            var_types
                .iter()
                .map(|(name, var_type)| {
                    let value = if row_index > 0 && g.bool_with(null_rate) {
                        OwnedValue::None
                    } else if *var_type == VarType::Str {
                        OwnedValue::Str(gen_short_str_value(g))
                    } else {
                        gen_value_for_type(g, *var_type, 0.0)
                    };
                    (name.clone(), value)
                })
                .collect()
        })
        .collect();
    EvalBatch {
        expr,
        var_types,
        rows,
    }
}

#[ephyra::generator(is_valid_eval_batch, metrics = eval_batch_metrics)]
fn reference_batch_gen() -> BoxGen<EvalBatch> {
    (|g: &mut Source| gen_reference_batch(g))
        .with_shrink(shrink_eval_batch)
        .boxed()
}

/// The compiled expression has the type and the values of the reference evaluator, on columns of
/// any numerical type: integer arithmetic (wrapping), `f64` arithmetic, conversions between them,
/// and the `Str -> F64` coercion of string functions.
#[ephyra::test(config = test_config(400), gen = reference_batch_gen())]
fn prop_compile_matches_reference_evaluator(batch: EvalBatch) {
    let var_types: HashMap<&str, VarType> = batch
        .var_types
        .iter()
        .map(|(name, ty)| (name.as_str(), *ty))
        .collect();
    let compiled = compile(&batch.expr, &var_types).expect("valid expr must compile");
    let mut arena = StringArena::new();
    for row in &batch.rows {
        let (actual, _) = eval_compiled_checked(&compiled, row, &mut arena, true);
        let values: HashMap<&str, OwnedValue> =
            row.iter().map(|(n, v)| (n.as_str(), v.clone())).collect();
        let reference = Reference {
            columns: &var_types,
            row: &values,
        };
        let (expected_type, expected) = reference.eval(&batch.expr);
        classify(expected == OwnedValue::None, "absent");
        assert!(
            values_bit_equal(&actual, &expected),
            "value mismatch for `{}` with columns {:?} and row {row:?}: compiled {actual:?} \
             ({:?}), reference {expected:?} ({expected_type:?})",
            batch.expr,
            batch.var_types,
            compiled.result_type(),
        );
        if expected != OwnedValue::None {
            assert_eq!(
                compiled.result_type(),
                expected_type,
                "type mismatch for `{}` with columns {:?}",
                batch.expr,
                batch.var_types
            );
        }
    }
}

/// Exact comparison between any pair of (`i64`, `u64`, `f64`) matching IEEE-754 + exact integer
/// ordering used by `jitexpr`'s `f64_i64_compare` and `f64_u64_compare`.
fn exact_num_cmp(a: &OwnedValue, b: &OwnedValue) -> Option<Ordering> {
    fn cmp_f64_i128(f: f64, i: i128) -> Option<Ordering> {
        if f.is_nan() {
            return None;
        }
        if f.is_infinite() {
            return Some(if f.is_sign_positive() {
                Ordering::Greater
            } else {
                Ordering::Less
            });
        }
        // Any f64 with |f| >= 2^127 is strictly outside i64/u64 range.
        const LIMIT: f64 = 170_141_183_460_469_231_731_687_303_715_884_105_728.0; // 2^127
        if f >= LIMIT {
            return Some(Ordering::Greater);
        }
        if f < -LIMIT {
            return Some(Ordering::Less);
        }
        let trunc = f.trunc() as i128;
        match trunc.cmp(&i) {
            Ordering::Equal => {
                let frac = f.fract();
                if frac > 0.0 {
                    Some(Ordering::Greater)
                } else if frac < 0.0 {
                    Some(Ordering::Less)
                } else {
                    Some(Ordering::Equal)
                }
            }
            ord => Some(ord),
        }
    }

    match (a, b) {
        (OwnedValue::I64(x), OwnedValue::I64(y)) => Some(x.cmp(y)),
        (OwnedValue::U64(x), OwnedValue::U64(y)) => Some(x.cmp(y)),
        (OwnedValue::I64(x), OwnedValue::U64(y)) => Some(i128::from(*x).cmp(&i128::from(*y))),
        (OwnedValue::U64(x), OwnedValue::I64(y)) => Some(i128::from(*x).cmp(&i128::from(*y))),
        (OwnedValue::F64(x), OwnedValue::F64(y)) => x.partial_cmp(y),
        (OwnedValue::F64(x), OwnedValue::I64(y)) => cmp_f64_i128(*x, i128::from(*y)),
        (OwnedValue::I64(x), OwnedValue::F64(y)) => {
            cmp_f64_i128(*y, i128::from(*x)).map(Ordering::reverse)
        }
        (OwnedValue::F64(x), OwnedValue::U64(y)) => cmp_f64_i128(*x, i128::from(*y)),
        (OwnedValue::U64(x), OwnedValue::F64(y)) => {
            cmp_f64_i128(*y, i128::from(*x)).map(Ordering::reverse)
        }
        _ => None,
    }
}

#[ephyra::generator(is_valid_eval_batch, metrics = eval_batch_metrics)]
fn mixed_numeric_cmp_batch_gen() -> BoxGen<EvalBatch> {
    let cmp_funcs = [
        Function::Eq,
        Function::Neq,
        Function::Gt,
        Function::GtEq,
        Function::Lt,
        Function::LtEq,
    ];
    (move |g: &mut Source| {
        let func = *g.pick(&cmp_funcs);
        let t0 = *g.pick(&[VarType::I64, VarType::U64, VarType::F64]);
        let t1 = *g.pick(&[VarType::I64, VarType::U64, VarType::F64]);
        let expr = UntypedExpr::new_fn_call(
            func,
            vec![UntypedExpr::variable("n0"), UntypedExpr::variable("n1")],
        )
        .unwrap();
        let var_types = vec![("n0".to_string(), t0), ("n1".to_string(), t1)];
        let pick_val = |g: &mut Source, ty: VarType| -> OwnedValue {
            if g.bool_with(0.15) {
                return OwnedValue::None;
            }
            match ty {
                VarType::I64 => OwnedValue::I64(*g.pick(EDGE_I64)),
                VarType::U64 => OwnedValue::U64(*g.pick(EDGE_U64)),
                VarType::F64 => OwnedValue::F64(*g.pick(EDGE_F64_RUNTIME)),
                _ => unreachable!(),
            }
        };
        let rows = (0..12)
            .map(|_| {
                vec![
                    ("n0".to_string(), pick_val(g, t0)),
                    ("n1".to_string(), pick_val(g, t1)),
                ]
            })
            .collect();
        EvalBatch {
            expr,
            var_types,
            rows,
        }
    })
    .with_shrink(shrink_eval_batch)
    .boxed()
}

/// Dedicated differential test for mixed `i64`/`u64`/`f64` boundary comparisons (`2^53 ± 1`,
/// `i64::MIN`, `i64::MAX`, `u64::MAX`, `-0.0`, `1e308`), directly exercising `f64_i64_compare`,
/// `f64_u64_compare`, and signed-vs-unsigned integer comparisons.
#[ephyra::test(config = test_config(250), gen = mixed_numeric_cmp_batch_gen())]
fn prop_mixed_numeric_comparisons_exact(batch: EvalBatch) {
    let UntypedExpr::FnCall { function, .. } = batch.expr else {
        return;
    };
    let var_types: HashMap<&str, VarType> = batch
        .var_types
        .iter()
        .map(|(name, ty)| (name.as_str(), *ty))
        .collect();
    let compiled = compile(&batch.expr, &var_types).unwrap();
    let mut arena = StringArena::new();

    for row in &batch.rows {
        let (actual, _) = eval_compiled_checked(&compiled, row, &mut arena, true);
        let a = &row[0].1;
        let b = &row[1].1;
        let expected = if *a == OwnedValue::None || *b == OwnedValue::None {
            if function == Function::Neq {
                OwnedValue::Bool(true)
            } else {
                OwnedValue::None
            }
        } else {
            let ord = exact_num_cmp(a, b);
            let res = match (function, ord) {
                (Function::Eq, Some(o)) => o.is_eq(),
                (Function::Neq, Some(o)) => o.is_ne(),
                (Function::Gt, Some(o)) => o.is_gt(),
                (Function::GtEq, Some(o)) => o.is_ge(),
                (Function::Lt, Some(o)) => o.is_lt(),
                (Function::LtEq, Some(o)) => o.is_le(),
                (Function::Neq, None) => true,
                (_, None) => false,
                _ => unreachable!(),
            };
            OwnedValue::Bool(res)
        };
        assert_eq!(
            actual, expected,
            "mixed numeric cmp mismatch for `{}` ({:?}) on {a:?} vs {b:?}",
            batch.expr, batch.var_types
        );
    }
}

// ---------------------------------------------------------------------------
// Metamorphic relations
// ---------------------------------------------------------------------------

/// An expression, a relation between it and another expression, and rows.
#[derive(Clone, Debug)]
struct MetamorphicCase {
    relation: Relation,
    batch: EvalBatch,
}

#[derive(Clone, Copy, Debug)]
enum Relation {
    /// `(IF c x x)` is `x` when `c` is present, absent otherwise.
    IfSameBranches,
    /// `(F a b)` is `(F b a)` for commutative functions.
    Commutative(Function),
    /// `(F (F x))` is `(F x)` for idempotent functions.
    Idempotent(Function),
    /// `(IS_NULL x)` is `(NOT (IS_NOT_NULL x))`.
    IsNullIsNotIsNotNull,
}

fn gen_metamorphic_case(g: &mut Source) -> MetamorphicCase {
    let relation = match g.index(4) {
        0 => Relation::IfSameBranches,
        1 => Relation::Commutative(*g.pick(&[
            Function::Add,
            Function::Multiply,
            Function::Min,
            Function::Max,
            Function::And,
            Function::Or,
            Function::Eq,
            Function::Neq,
        ])),
        2 => Relation::Idempotent(*g.pick(&[Function::Lower, Function::Upper, Function::Abs])),
        _ => Relation::IsNullIsNotIsNotNull,
    };
    let mismatched = g.bool_with(0.3);
    let mut batch = gen_eval_batch(g, mismatched, None, 6);
    let budget = g.int(1usize..=10);
    let kind = match relation {
        Relation::Commutative(Function::And | Function::Or) => ExprKind::Bool,
        Relation::Commutative(Function::Eq | Function::Neq) => {
            *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str])
        }
        Relation::Commutative(_) | Relation::Idempotent(Function::Abs) => ExprKind::Num,
        Relation::Idempotent(_) => ExprKind::Str,
        Relation::IfSameBranches | Relation::IsNullIsNotIsNotNull => {
            *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str])
        }
    };
    let a = gen_expr_with_budget(g, kind, budget, false);
    let b = gen_expr_with_budget(g, kind, budget, false);
    let c = gen_expr_with_budget(g, ExprKind::Bool, budget, false);
    // The relation is checked on `(IF c a b)`-like expressions built from `a`, `b` and `c`; the
    // batch expression holds them as `(IF c a b)` so that shrinking applies to all of them.
    batch.expr = UntypedExpr::new_fn_call(Function::If, vec![c, a, b]).unwrap();
    if infer_types(&batch.expr).is_err() {
        batch.expr = UntypedExpr::new_fn_call(
            Function::If,
            vec![
                UntypedExpr::literal(true),
                UntypedExpr::variable("b0"),
                UntypedExpr::variable("b1"),
            ],
        )
        .unwrap();
    }
    MetamorphicCase { relation, batch }
}

fn shrink_metamorphic_case(
    case: &MetamorphicCase,
    visitor: &mut dyn FnMut(MetamorphicCase) -> std::ops::ControlFlow<()>,
) -> std::ops::ControlFlow<()> {
    let relation = case.relation;
    shrink_eval_batch(&case.batch, &mut |batch| {
        // Keep the `(IF c a b)` shape that holds the operands.
        if matches!(
            &batch.expr,
            UntypedExpr::FnCall {
                function: Function::If,
                ..
            }
        ) {
            visitor(MetamorphicCase { relation, batch })
        } else {
            std::ops::ControlFlow::Continue(())
        }
    })
}

fn has_repeated_variable(expr: &UntypedExpr) -> bool {
    fn collect<'e>(expr: &'e UntypedExpr, seen: &mut HashSet<&'e str>, repeated: &mut bool) {
        match expr {
            UntypedExpr::Variable(name) => *repeated |= !seen.insert(name.as_ref()),
            UntypedExpr::Literal(_) => {}
            UntypedExpr::FnCall { args, .. } => {
                args.iter().for_each(|arg| collect(arg, seen, repeated));
            }
        }
    }
    let mut repeated = false;
    collect(expr, &mut HashSet::new(), &mut repeated);
    repeated
}

fn eval_expr(expr: &UntypedExpr, batch: &EvalBatch) -> Option<Vec<OwnedValue>> {
    infer_types(expr).ok()?;
    let compiled = compile(expr, &var_type_map(batch)).expect("valid expr must compile");
    let mut arena = StringArena::new();
    Some(
        batch
            .rows
            .iter()
            .map(|row| eval_compiled_checked(&compiled, row, &mut arena, true).0)
            .collect(),
    )
}

#[ephyra::test(
    config = test_config(300),
    gen = (|g: &mut Source| gen_metamorphic_case(g)).with_shrink(shrink_metamorphic_case).boxed()
)]
fn prop_metamorphic_relations(case: MetamorphicCase) {
    let UntypedExpr::FnCall { args, .. } = &case.batch.expr else {
        unreachable!("the case holds `(IF c a b)`");
    };
    let (c, a, b) = (&args[0], &args[1], &args[2]);
    let call = |function: Function, args: Vec<UntypedExpr>| {
        UntypedExpr::new_fn_call(function, args).unwrap()
    };
    if matches!(case.relation, Relation::IfSameBranches)
        && has_repeated_variable(&call(
            Function::If,
            vec![c.clone(), a.clone(), UntypedExpr::literal(Literal::None)],
        ))
    {
        // A variable shared with `c` (or repeated in `a`) can be narrowed by `c`'s static type
        // constraints when compiling `(IF c a a)` vs compiling `a` alone.
        return;
    }
    let (lhs, rhs) = match case.relation {
        Relation::IfSameBranches => (
            call(Function::If, vec![c.clone(), a.clone(), a.clone()]),
            None,
        ),
        Relation::Commutative(function) => (
            call(function, vec![a.clone(), b.clone()]),
            Some(call(function, vec![b.clone(), a.clone()])),
        ),
        Relation::Idempotent(function) => (
            call(function, vec![call(function, vec![a.clone()])]),
            Some(call(function, vec![a.clone()])),
        ),
        Relation::IsNullIsNotIsNotNull => (
            call(Function::IsNull, vec![a.clone()]),
            Some(call(
                Function::Not,
                vec![call(Function::IsNotNull, vec![a.clone()])],
            )),
        ),
    };
    let Some(lhs_values) = eval_expr(&lhs, &case.batch) else {
        return;
    };
    let rhs_values = match (&case.relation, rhs) {
        (Relation::IfSameBranches, _) => {
            // `x` where `c` is present, absent elsewhere. `c` is typed as a condition (a call
            // may only be typed as a boolean as a condition), as in `(IF c true false)`.
            let condition = call(
                Function::If,
                vec![
                    c.clone(),
                    UntypedExpr::literal(true),
                    UntypedExpr::literal(false),
                ],
            );
            let (Some(a_values), Some(c_values)) = (
                eval_expr(a, &case.batch),
                eval_expr(&condition, &case.batch),
            ) else {
                return;
            };
            // `IF` converts its branches to its type, which is the type of `x` here.
            a_values
                .into_iter()
                .zip(c_values)
                .map(|(a, c)| {
                    if matches!(c, OwnedValue::Bool(_)) {
                        a
                    } else {
                        OwnedValue::None
                    }
                })
                .collect()
        }
        (_, Some(rhs)) => match eval_expr(&rhs, &case.batch) {
            Some(values) => values,
            None => return,
        },
        (_, None) => unreachable!(),
    };
    // `MIN` and `MAX` keep the first of `0.0` and `-0.0`.
    let ignore_zero_sign = matches!(
        case.relation,
        Relation::Commutative(Function::Min | Function::Max)
    );
    for (row, (l, r)) in case
        .batch
        .rows
        .iter()
        .zip(lhs_values.iter().zip(&rhs_values))
    {
        let equal = match (l, r) {
            (OwnedValue::F64(x), OwnedValue::F64(y))
                if ignore_zero_sign && *x == 0.0 && *y == 0.0 =>
            {
                true
            }
            _ => values_bit_equal(l, r),
        };
        assert!(
            equal,
            "{:?} does not hold for `{lhs}` on {row:?}: {l:?} vs {r:?}",
            case.relation
        );
    }
}

// ---------------------------------------------------------------------------
// Deserialization of arbitrary input
// ---------------------------------------------------------------------------

/// Serialized expressions with a few random edits, and random strings over the characters of the
/// syntax.
fn gen_expression_text(g: &mut Source) -> String {
    const ALPHABET: &[char] = &[
        '(', ')', ' ', '"', '\\', '`', 'i', 'u', 'f', '6', '4', '0', '1', '-', '.', 'e', 'A', 'D',
        'N', 'O', 'T', 'I', 'F', 'n', 'o', 'é', '🦀',
    ];
    if g.bool_with(0.2) {
        let len = g.int(0usize..=40);
        return (0..len).map(|_| *g.pick(ALPHABET)).collect();
    }
    let mut chars: Vec<char> = serialize(&gen_valid_expr(g)).chars().collect();
    for _ in 0..g.int(0usize..=4) {
        let position = g.int(0usize..=chars.len());
        match g.index(3) {
            0 => chars.insert(position, *g.pick(ALPHABET)),
            1 if position < chars.len() => {
                chars.remove(position);
            }
            _ if position < chars.len() => chars[position] = *g.pick(ALPHABET),
            _ => {}
        }
    }
    chars.into_iter().collect()
}

/// `deserialize` never panics, and what it accepts serializes back to text it deserializes to the
/// same expression.
#[ephyra::test(config = test_config(2000), gen = (|g: &mut Source| gen_expression_text(g)).boxed())]
fn prop_deserialize_arbitrary_text(text: String) {
    if let Ok(expr) = deserialize(&text) {
        let serialized = serialize(&expr);
        let reparsed = deserialize(&serialized).unwrap_or_else(|err| {
            panic!("`{serialized}` (from `{text}`) does not deserialize: {err}")
        });
        assert_eq!(reparsed, expr, "`{text}` serialized to `{serialized}`");
    }
}

// ---------------------------------------------------------------------------
// Typed serialization and compilation cache
// ---------------------------------------------------------------------------

/// The typed serialization (`jitexpr::compile::serialize`) and the assembly are deterministic and
/// fail exactly when the compilation fails.
#[ephyra::test(config = test_config(200), gen = eval_batch_gen(true, None, 1))]
fn prop_typed_serialization_is_deterministic(batch: EvalBatch) {
    let var_types = var_type_map(&batch);
    let compiled = compile(&batch.expr, &var_types);
    let typed = jitexpr::compile::serialize(&batch.expr, &var_types);
    assert_eq!(compiled.is_ok(), typed.is_ok(), "`{}`", batch.expr);
    if let Ok(typed) = typed {
        assert_eq!(
            typed,
            jitexpr::compile::serialize(&batch.expr, &var_types).unwrap()
        );
        assert!(!typed.is_empty());
        let assembly = jitexpr::compile::compile_to_assembly(&batch.expr, &var_types).unwrap();
        assert!(!assembly.is_empty());
    }
}

/// A function compiled through the cache behaves like a function compiled directly, and the cache
/// returns the same function for the same expression and column types.
#[ephyra::test(config = test_config(150), gen = eval_batch_gen(true, None, 4))]
fn prop_compilation_cache_matches_compile(batch: EvalBatch) {
    let var_types = var_type_map(&batch);
    let cache = ExprCompilationCache::with_capacity(16);
    let cached = cache
        .compile(&batch.expr, &var_types)
        .expect("valid expr must compile");
    let direct = compile(&batch.expr, &var_types).expect("valid expr must compile");
    let reparsed = deserialize(&serialize(&batch.expr)).unwrap();
    assert!(Arc::ptr_eq(
        &cached,
        &cache.compile(&reparsed, &var_types).unwrap()
    ));
    assert_eq!(cached.result_type(), direct.result_type());
    let mut cached_arena = StringArena::new();
    let mut direct_arena = StringArena::new();
    for row in &batch.rows {
        let (cached_value, _) = eval_compiled_checked(&cached, row, &mut cached_arena, true);
        let (direct_value, _) = eval_compiled_checked(&direct, row, &mut direct_arena, false);
        assert!(
            values_bit_equal(&cached_value, &direct_value),
            "`{}` on {row:?}",
            batch.expr
        );
    }
}
