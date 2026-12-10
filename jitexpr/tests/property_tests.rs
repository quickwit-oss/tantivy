//! Property-based tests for `jitexpr` using `ephyra`.
//!
//! Verifies:
//! 1. Exhaustive `Function` registry, generator/shrinker invariants (`check_generator` /
//!    `check_shrinker`), and generator coverage gates (all 38 functions, deep nesting, coercions).
//! 2. Deterministic exhaustive matrix across all 38 functions and all 11 string-function coercion
//!    paths.
//! 3. AST serialization / deserialization round-trips across all 38 functions and edge-case atoms
//!    (including escaped characters, UTF-8, `Literal::None`, and deep trees).
//! 4. Multi-row compiler & runtime soundness across matching, missing, and mismatched column types
//!    (shared `StringArena`, poisoned absent inputs, raw ABI invariants, and `coerce_result_to_f64`
//!    consistency).
//! 5. Soundness of `required_presence_for_true` against compiled evaluation.
//! 6. Full 38-function differential equivalence against a pure-Rust reference evaluator, plus
//!    dedicated integer / mixed `i64`/`u64`/`f64` comparison differential testing.

#[allow(clippy::single_component_path_imports)]
use jitexpr;

mod common;

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use common::{
    ALL_FUNCTIONS, ALL_VARS, BOOL_FUNCTIONS, CONCRETE_STR_FUNCTIONS, EDGE_F64_RUNTIME, EDGE_I64,
    EDGE_STR, EDGE_U64, EvalBatch, ExprKind, NUM_FUNCTIONS, OwnedValue, STR_FUNCTIONS,
    bool_expr_batch_gen, collect_functions, eval_batch_matching_gen, eval_batch_metrics,
    eval_batch_mismatched_gen, eval_compiled_checked, expr_depth, expr_size, function_return_kind,
    gen_eval_batch, gen_valid_expr, is_valid_eval_batch, shrink_eval_batch, shrink_expr_size,
    test_config, valid_expr_gen, values_bit_equal,
};
use ephyra::{BoxGen, Config, GenExt, Source, check, check_generator, check_shrinker, classify};
use jitexpr::ast::{
    Function, Literal, UntypedExpr, VariablePresenceCondition, deserialize, infer_types,
    required_presence_for_true, serialize,
};
use jitexpr::compile::{StringArena, compile};
use jitexpr::types::{SafeF64, VarType};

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
    check_generator(
        &Config::default().tests(200).no_regressions(),
        batch_gen,
        |b| {
            if infer_types(&b.expr).is_err() {
                return false;
            }
            let type_map: HashMap<&str, VarType> =
                b.var_types.iter().map(|(n, t)| (n.as_str(), *t)).collect();
            if type_map.len() != b.var_types.len() {
                return false;
            }
            b.rows.iter().all(|row| {
                row.iter()
                    .all(|(name, val)| match (type_map.get(name.as_str()), val) {
                        (Some(_), OwnedValue::None) => true,
                        (Some(VarType::Bool), OwnedValue::Bool(_)) => true,
                        (Some(VarType::I64), OwnedValue::I64(_)) => true,
                        (Some(VarType::U64), OwnedValue::U64(_)) => true,
                        (Some(VarType::F64), OwnedValue::F64(f)) => f.is_finite(),
                        (Some(VarType::Str), OwnedValue::Str(_)) => true,
                        _ => false,
                    })
            })
        },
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
// Full 38-function reference evaluator (f64 numeric domain + exact Str & Bool)
// ---------------------------------------------------------------------------

fn ref_as_f64(val: &OwnedValue) -> Option<f64> {
    match val {
        OwnedValue::F64(v) => Some(*v),
        OwnedValue::I64(v) => Some(*v as f64),
        OwnedValue::U64(v) => Some(*v as f64),
        OwnedValue::Str(s) => s
            .parse::<f64>()
            .ok()
            .and_then(SafeF64::new)
            .map(SafeF64::get),
        _ => None,
    }
}

fn ref_round_f64(value: f64, precision: i64) -> f64 {
    if !value.is_finite() {
        return value;
    }
    if precision == 0 {
        return value.round();
    }
    if precision > 0 {
        if precision > 308 {
            return value;
        }
        let factor = 10f64.powi(precision as i32);
        let scaled = value * factor;
        if scaled.is_finite() {
            scaled.round() / factor
        } else {
            value
        }
    } else {
        let abs_p = precision.unsigned_abs();
        if abs_p > 308 {
            return if value.is_sign_negative() { -0.0 } else { 0.0 };
        }
        let factor = 10f64.powi(abs_p as i32);
        (value / factor).round() * factor
    }
}

fn ref_f64_to_i64_checked(rounded: f64) -> Option<i64> {
    if !rounded.is_finite() || rounded < i64::MIN as f64 || rounded >= -(i64::MIN as f64) {
        None
    } else {
        Some(rounded as i64)
    }
}

fn ref_eval_const_i64(expr: &UntypedExpr) -> Option<i64> {
    match expr {
        UntypedExpr::Literal(Literal::I64(v)) => Some(*v),
        UntypedExpr::Literal(Literal::U64(v)) => i64::try_from(*v).ok(),
        UntypedExpr::Literal(Literal::F64(v)) => {
            let f = v.get();
            if f.is_finite() && f.fract() == 0.0 && f >= i64::MIN as f64 && f < -(i64::MIN as f64) {
                Some(f as i64)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Returns `true` if `expr` has a statically known numeric type on a segment with `var_types`
/// (i.e., it is a numeric expression that does not degrade to `VarType::None` due to a missing
/// column).
fn is_present_num_expr(expr: &UntypedExpr, var_types: &HashMap<&str, VarType>) -> bool {
    match expr {
        UntypedExpr::Literal(Literal::I64(_) | Literal::U64(_) | Literal::F64(_)) => true,
        UntypedExpr::Variable(name) => var_types
            .get(name.as_ref())
            .is_some_and(VarType::is_numerical),
        UntypedExpr::FnCall { function, args } => match function {
            Function::If if args.len() == 3 => {
                !is_statically_absent_var(&args[0], var_types)
                    && (is_present_num_expr(&args[1], var_types)
                        || is_present_num_expr(&args[2], var_types))
            }
            Function::Add
            | Function::Subtract
            | Function::Multiply
            | Function::Divide
            | Function::IntMod
            | Function::Min
            | Function::Max
            | Function::Pow
            | Function::Sqrt
            | Function::Abs
            | Function::Ceil
            | Function::Floor => args.iter().all(|a| !is_statically_absent_var(a, var_types)),
            Function::Round => {
                !is_statically_absent_var(&args[0], var_types)
                    && args
                        .get(1)
                        .is_none_or(|p| !matches!(p, UntypedExpr::Literal(Literal::None)))
            }
            Function::SubstringCount => {
                args.iter().all(|a| !is_statically_absent_var(a, var_types))
            }
            _ => false,
        },
        _ => false,
    }
}

fn is_statically_absent_var(expr: &UntypedExpr, var_types: &HashMap<&str, VarType>) -> bool {
    match expr {
        UntypedExpr::Literal(Literal::None) => true,
        UntypedExpr::Variable(name) => !var_types.contains_key(name.as_ref()),
        UntypedExpr::FnCall { function, args } => match function {
            Function::IsNull
            | Function::IsNotNull
            | Function::Eq
            | Function::Neq
            | Function::Gt
            | Function::GtEq
            | Function::Lt
            | Function::LtEq
            | Function::And
            | Function::Or
            | Function::Not
            | Function::RegexpLike => false,
            Function::If if args.len() == 3 => {
                is_statically_absent_var(&args[0], var_types)
                    || (is_statically_absent_var(&args[1], var_types)
                        && is_statically_absent_var(&args[2], var_types))
            }
            Function::Concat | Function::TextJoin => args[2..]
                .iter()
                .any(|a| is_statically_absent_var(a, var_types)),
            Function::Left
            | Function::Right
            | Function::Substring
            | Function::SplitAfter
            | Function::SplitBefore
            | Function::Trim
            | Function::RegexpExtract => {
                is_statically_absent_var(&args[0], var_types)
                    || args[1..]
                        .iter()
                        .any(|a| matches!(a, UntypedExpr::Literal(Literal::None)))
            }
            Function::Round => {
                is_statically_absent_var(&args[0], var_types)
                    || args
                        .get(1)
                        .is_some_and(|p| matches!(p, UntypedExpr::Literal(Literal::None)))
            }
            _ => args.iter().any(|a| is_statically_absent_var(a, var_types)),
        },
        _ => false,
    }
}

/// Evaluates any well-typed expression over an environment where numeric columns are `F64` (so
/// numeric ops run in IEEE-754 `f64`, while `CEIL`/`FLOOR`/int-`ROUND`/`SUBSTRING_COUNT` return
/// `I64`). Covers all 38 `Function` variants.
fn eval_ref_all_38(
    expr: &UntypedExpr,
    env: &HashMap<&str, OwnedValue>,
    var_types: &HashMap<&str, VarType>,
) -> OwnedValue {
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
            let vals: Vec<OwnedValue> = args
                .iter()
                .map(|a| eval_ref_all_38(a, env, var_types))
                .collect();
            match function {
                // ---- Boolean ----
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
                Function::RegexpLike => {
                    let UntypedExpr::Literal(Literal::String(pat)) = &args[1] else {
                        return OwnedValue::Bool(false);
                    };
                    match &vals[0] {
                        OwnedValue::Str(s) => {
                            let re = regex::Regex::new(pat).unwrap();
                            OwnedValue::Bool(re.is_match(s))
                        }
                        _ => OwnedValue::Bool(false),
                    }
                }

                // ---- Comparisons (including str-fn vs num coercion) ----
                Function::Eq | Function::Neq => {
                    let lhs_str_fn = is_str_fn_expr(&args[0]);
                    let rhs_str_fn = is_str_fn_expr(&args[1]);
                    let lhs_is_num = is_num_expr(&args[0]);
                    let rhs_is_num = is_num_expr(&args[1]);
                    let lhs = if lhs_str_fn && rhs_is_num {
                        ref_as_f64(&vals[0]).map_or(OwnedValue::None, OwnedValue::F64)
                    } else {
                        vals[0].clone()
                    };
                    let rhs = if rhs_str_fn && lhs_is_num {
                        ref_as_f64(&vals[1]).map_or(OwnedValue::None, OwnedValue::F64)
                    } else {
                        vals[1].clone()
                    };
                    let eq_opt = match (&lhs, &rhs) {
                        (OwnedValue::None, _) | (_, OwnedValue::None) => None,
                        (OwnedValue::Bool(a), OwnedValue::Bool(b)) => Some(a == b),
                        (OwnedValue::Str(a), OwnedValue::Str(b)) => Some(a == b),
                        (a, b)
                            if ref_as_f64_strict(a).is_some() && ref_as_f64_strict(b).is_some() =>
                        {
                            Some(ref_as_f64_strict(a).unwrap() == ref_as_f64_strict(b).unwrap())
                        }
                        _ => Some(false),
                    };
                    match (function, eq_opt) {
                        (Function::Eq, None) => OwnedValue::None,
                        (Function::Eq, Some(b)) => OwnedValue::Bool(b),
                        (Function::Neq, None) => OwnedValue::Bool(true),
                        (Function::Neq, Some(b)) => OwnedValue::Bool(!b),
                        _ => unreachable!(),
                    }
                }
                Function::Gt | Function::GtEq | Function::Lt | Function::LtEq => {
                    let lhs_str_fn = is_str_fn_expr(&args[0]);
                    let rhs_str_fn = is_str_fn_expr(&args[1]);
                    let lhs_is_num = is_num_expr(&args[0]);
                    let rhs_is_num = is_num_expr(&args[1]);
                    let lhs = if lhs_str_fn && rhs_is_num {
                        ref_as_f64(&vals[0]).map_or(OwnedValue::None, OwnedValue::F64)
                    } else {
                        vals[0].clone()
                    };
                    let rhs = if rhs_str_fn && lhs_is_num {
                        ref_as_f64(&vals[1]).map_or(OwnedValue::None, OwnedValue::F64)
                    } else {
                        vals[1].clone()
                    };
                    let ord = match (&lhs, &rhs) {
                        // Ordered comparisons type operands against `ORDERED_TYPES` (excludes
                        // `Bool`), so a `Bool` variable degrades to `None`.
                        (OwnedValue::None, _)
                        | (_, OwnedValue::None)
                        | (OwnedValue::Bool(_), _)
                        | (_, OwnedValue::Bool(_)) => return OwnedValue::None,
                        (OwnedValue::Str(a), OwnedValue::Str(b)) => Some(a.cmp(b)),
                        (a, b)
                            if ref_as_f64_strict(a).is_some() && ref_as_f64_strict(b).is_some() =>
                        {
                            ref_as_f64_strict(a)
                                .unwrap()
                                .partial_cmp(&ref_as_f64_strict(b).unwrap())
                        }
                        _ => return OwnedValue::Bool(false),
                    };
                    let Some(ord) = ord else {
                        return OwnedValue::Bool(false);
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

                // ---- Conditional ----
                Function::If => {
                    let branch_is_bridged = (is_str_fn_expr(&args[1])
                        && is_present_num_expr(&args[2], var_types))
                        || (is_str_fn_expr(&args[2]) && is_present_num_expr(&args[1], var_types));
                    let chosen = match vals[0] {
                        OwnedValue::Bool(true) => &vals[1],
                        OwnedValue::Bool(false) => &vals[2],
                        _ => return OwnedValue::None,
                    };
                    if branch_is_bridged {
                        ref_as_f64(chosen).map_or(OwnedValue::None, OwnedValue::F64)
                    } else {
                        chosen.clone()
                    }
                }

                // ---- Arithmetic ----
                Function::Add => {
                    if vals.is_empty() {
                        return OwnedValue::F64(0.0);
                    }
                    let mut sum = 0.0f64;
                    for v in &vals {
                        let Some(x) = ref_as_f64(v) else {
                            return OwnedValue::None;
                        };
                        sum += x;
                    }
                    OwnedValue::F64(sum)
                }
                Function::Subtract => match (ref_as_f64(&vals[0]), ref_as_f64(&vals[1])) {
                    (Some(a), Some(b)) => OwnedValue::F64(a - b),
                    _ => OwnedValue::None,
                },
                Function::Multiply => match (ref_as_f64(&vals[0]), ref_as_f64(&vals[1])) {
                    (Some(a), Some(b)) => OwnedValue::F64(a * b),
                    _ => OwnedValue::None,
                },
                Function::Divide => match (ref_as_f64(&vals[0]), ref_as_f64(&vals[1])) {
                    (Some(_), Some(0.0)) => OwnedValue::None,
                    (Some(a), Some(b)) => OwnedValue::F64(a / b),
                    _ => OwnedValue::None,
                },
                Function::IntMod => match (ref_as_f64(&vals[0]), ref_as_f64(&vals[1])) {
                    (Some(_), Some(0.0)) => OwnedValue::None,
                    (Some(a), Some(b)) => {
                        let rem = a % b;
                        let adj = if (b > 0.0 && rem < 0.0) || (b < 0.0 && rem > 0.0) {
                            rem + b
                        } else {
                            rem
                        };
                        OwnedValue::F64(adj)
                    }
                    _ => OwnedValue::None,
                },
                Function::Abs => match ref_as_f64(&vals[0]) {
                    // `ABS` on `f64` uses `x < 0.0 ? -x : x`, preserving `-0.0` and NaN payload
                    // bits (see `abs::tests::test_float_preserves_negative_zero_and_nan_bits`).
                    Some(a) => OwnedValue::F64(if a < 0.0 { -a } else { a }),
                    None => OwnedValue::None,
                },
                Function::Ceil => match ref_as_f64(&vals[0]) {
                    Some(a) => {
                        ref_f64_to_i64_checked(a.ceil()).map_or(OwnedValue::None, OwnedValue::I64)
                    }
                    None => OwnedValue::None,
                },
                Function::Floor => match ref_as_f64(&vals[0]) {
                    Some(a) => {
                        ref_f64_to_i64_checked(a.floor()).map_or(OwnedValue::None, OwnedValue::I64)
                    }
                    None => OwnedValue::None,
                },
                Function::Round => {
                    let precision = if args.len() == 2 {
                        let Some(p) = ref_eval_const_i64(&args[1]) else {
                            return OwnedValue::None;
                        };
                        p
                    } else {
                        0
                    };
                    let Some(a) = ref_as_f64(&vals[0]) else {
                        return OwnedValue::None;
                    };
                    let rounded = ref_round_f64(a, precision);
                    if precision > 0 {
                        OwnedValue::F64(rounded)
                    } else {
                        ref_f64_to_i64_checked(rounded).map_or(OwnedValue::None, OwnedValue::I64)
                    }
                }
                Function::Pow => match (ref_as_f64(&vals[0]), ref_as_f64(&vals[1])) {
                    (Some(a), Some(b)) => {
                        if a < 0.0 && b.is_finite() && b.fract() != 0.0 {
                            OwnedValue::None
                        } else {
                            OwnedValue::F64(a.powf(b))
                        }
                    }
                    _ => OwnedValue::None,
                },
                Function::Sqrt => match ref_as_f64(&vals[0]) {
                    Some(a) => {
                        let r = a.sqrt();
                        if r.is_nan() {
                            OwnedValue::None
                        } else {
                            OwnedValue::F64(r)
                        }
                    }
                    None => OwnedValue::None,
                },
                Function::Min => {
                    let mut best = f64::INFINITY;
                    for v in &vals {
                        let Some(x) = ref_as_f64(v) else {
                            return OwnedValue::None;
                        };
                        if x < best {
                            best = x;
                        }
                    }
                    OwnedValue::F64(best)
                }
                Function::Max => {
                    let mut best = f64::NEG_INFINITY;
                    for v in &vals {
                        let Some(x) = ref_as_f64(v) else {
                            return OwnedValue::None;
                        };
                        if x > best {
                            best = x;
                        }
                    }
                    OwnedValue::F64(best)
                }
                Function::SubstringCount => match (&vals[0], &vals[1]) {
                    (OwnedValue::Str(hay), OwnedValue::Str(needle)) => {
                        if needle.is_empty() {
                            OwnedValue::I64(0)
                        } else {
                            OwnedValue::I64(hay.matches(needle.as_str()).count() as i64)
                        }
                    }
                    _ => OwnedValue::None,
                },

                // ---- String ----
                Function::Lower => match &vals[0] {
                    OwnedValue::Str(s) => OwnedValue::Str(s.to_lowercase()),
                    _ => OwnedValue::None,
                },
                Function::Upper => match &vals[0] {
                    OwnedValue::Str(s) => OwnedValue::Str(s.to_uppercase()),
                    _ => OwnedValue::None,
                },
                Function::Trim => {
                    let (
                        OwnedValue::Str(s),
                        UntypedExpr::Literal(Literal::String(delim)),
                        UntypedExpr::Literal(Literal::String(mode)),
                    ) = (&vals[0], &args[1], &args[2])
                    else {
                        return OwnedValue::None;
                    };
                    let mut out: &str = s.as_str();
                    if !delim.is_empty() {
                        if mode.eq_ignore_ascii_case("leading") || mode.eq_ignore_ascii_case("both")
                        {
                            out = out.strip_prefix(delim.as_ref()).unwrap_or(out);
                        }
                        if mode.eq_ignore_ascii_case("trailing")
                            || mode.eq_ignore_ascii_case("both")
                        {
                            out = out.strip_suffix(delim.as_ref()).unwrap_or(out);
                        }
                    }
                    OwnedValue::Str(out.to_string())
                }
                Function::Left => {
                    let (OwnedValue::Str(s), Some(n)) = (&vals[0], ref_eval_const_i64(&args[1]))
                    else {
                        return OwnedValue::None;
                    };
                    if n < 0 {
                        return OwnedValue::None;
                    }
                    let end = (n as usize).min(s.len());
                    if !s.is_char_boundary(end) {
                        OwnedValue::None
                    } else {
                        OwnedValue::Str(s[..end].to_string())
                    }
                }
                Function::Right => {
                    let (OwnedValue::Str(s), Some(n)) = (&vals[0], ref_eval_const_i64(&args[1]))
                    else {
                        return OwnedValue::None;
                    };
                    if n < 0 {
                        return OwnedValue::None;
                    }
                    let start = s.len().saturating_sub(n as usize);
                    if !s.is_char_boundary(start) {
                        OwnedValue::None
                    } else {
                        OwnedValue::Str(s[start..].to_string())
                    }
                }
                Function::Substring => {
                    let (OwnedValue::Str(s), Some(start), Some(len)) = (
                        &vals[0],
                        ref_eval_const_i64(&args[1]),
                        ref_eval_const_i64(&args[2]),
                    ) else {
                        return OwnedValue::None;
                    };
                    if start < 0 || len < 0 {
                        return OwnedValue::None;
                    }
                    let start = start as usize;
                    let len = len as usize;
                    if start >= s.len() || len == 0 {
                        return OwnedValue::Str(String::new());
                    }
                    let end = start.saturating_add(len).min(s.len());
                    if !s.is_char_boundary(start) || !s.is_char_boundary(end) {
                        OwnedValue::None
                    } else {
                        OwnedValue::Str(s[start..end].to_string())
                    }
                }
                Function::SplitBefore | Function::SplitAfter => {
                    let OwnedValue::Str(s) = &vals[0] else {
                        return OwnedValue::None;
                    };
                    let UntypedExpr::Literal(Literal::String(sep)) = &args[1] else {
                        return OwnedValue::None;
                    };
                    let occ = if args.len() == 3 {
                        let Some(o) = ref_eval_const_i64(&args[2]) else {
                            return OwnedValue::None;
                        };
                        if o < 0 {
                            return OwnedValue::None;
                        }
                        o as usize
                    } else {
                        0
                    };
                    if sep.is_empty() {
                        return if *function == Function::SplitBefore {
                            OwnedValue::Str(String::new())
                        } else {
                            OwnedValue::Str(s.clone())
                        };
                    }
                    match s.match_indices(sep.as_ref()).nth(occ) {
                        Some((idx, matched)) => {
                            if *function == Function::SplitBefore {
                                OwnedValue::Str(s[..idx].to_string())
                            } else {
                                OwnedValue::Str(s[idx + matched.len()..].to_string())
                            }
                        }
                        None => OwnedValue::Str(String::new()),
                    }
                }
                Function::Concat | Function::TextJoin => {
                    let (
                        UntypedExpr::Literal(Literal::String(delim)),
                        UntypedExpr::Literal(Literal::String(ignore_empty)),
                    ) = (&args[0], &args[1])
                    else {
                        return OwnedValue::None;
                    };
                    let skip_empty = ignore_empty.eq_ignore_ascii_case("true");
                    let mut out = String::new();
                    for v in &vals[2..] {
                        let OwnedValue::Str(part) = v else {
                            return OwnedValue::None;
                        };
                        if skip_empty && part.is_empty() {
                            continue;
                        }
                        if !out.is_empty() {
                            out.push_str(delim);
                        }
                        out.push_str(part);
                    }
                    OwnedValue::Str(out)
                }
                Function::RegexpExtract => {
                    let (OwnedValue::Str(s), UntypedExpr::Literal(Literal::String(pat))) =
                        (&vals[0], &args[1])
                    else {
                        return OwnedValue::None;
                    };
                    let group = if args.len() == 3 {
                        let UntypedExpr::Literal(Literal::U64(g)) = &args[2] else {
                            return OwnedValue::None;
                        };
                        *g as usize
                    } else {
                        0
                    };
                    let re = regex::Regex::new(pat).unwrap();
                    match re.captures(s).and_then(|c| c.get(group)) {
                        Some(m) => OwnedValue::Str(m.as_str().to_string()),
                        None => OwnedValue::None,
                    }
                }
            }
        }
    }
}

fn ref_as_f64_strict(val: &OwnedValue) -> Option<f64> {
    match val {
        OwnedValue::F64(v) => Some(*v),
        OwnedValue::I64(v) => Some(*v as f64),
        OwnedValue::U64(v) => Some(*v as f64),
        _ => None,
    }
}

fn gen_ref_f64_batch(g: &mut Source) -> EvalBatch {
    let kind = *g.pick(&[ExprKind::Bool, ExprKind::Num, ExprKind::Str]);
    // Restrict numeric literals to f64 so `eval_ref_all_38` (which computes numeric ops in f64)
    // matches compiled evaluation with exact bit-for-bit semantics across all 38 functions.
    let expr = rewrite_num_literals_to_pure_f64(common::gen_valid_expr_of_kind(g, kind));
    let mut var_types = Vec::new();
    for &var in ALL_VARS {
        if g.bool_with(0.15) {
            continue;
        }
        let ty = if var.starts_with('b') {
            VarType::Bool
        } else if var.starts_with('s') {
            VarType::Str
        } else {
            VarType::F64
        };
        var_types.push((var.to_string(), ty));
    }
    let mut rows = Vec::with_capacity(6);
    for _ in 0..6 {
        let row = var_types
            .iter()
            .map(|(name, ty)| {
                let val = if g.bool_with(0.22) {
                    OwnedValue::None
                } else {
                    match ty {
                        VarType::Bool => OwnedValue::Bool(g.bool()),
                        VarType::F64 => OwnedValue::F64(*g.pick(EDGE_F64_RUNTIME)),
                        VarType::Str => OwnedValue::Str((*g.pick(EDGE_STR)).to_string()),
                        _ => OwnedValue::None,
                    }
                };
                (name.clone(), val)
            })
            .collect();
        rows.push(row);
    }
    EvalBatch {
        expr,
        var_types,
        rows,
    }
}

/// Replaces non-constant-parameter numeric literals that could narrow to `I64`/`U64` (i.e. integer
/// literals and integral `f64` literals like `0.0` or `10.0`) with pure-`F64` literals (fractional
/// or outside integer range) so every arithmetic node compiles in `F64` (matching
/// `eval_ref_all_38` without wrapping integer overflow), while keeping required integer-constant
/// parameters (`LEFT`, `RIGHT`, `SUBSTRING`, `SPLIT_*`, `ROUND`, `REGEXP_EXTRACT`) intact.
fn rewrite_num_literals_to_pure_f64(expr: UntypedExpr) -> UntypedExpr {
    fn to_pure_f64(v: f64) -> UntypedExpr {
        let pure = if !v.is_finite() {
            0.5
        } else if v.fract() != 0.0 || v.abs() >= (u64::MAX as f64) {
            v
        } else if v.abs() < 1e15 {
            // Shift by 0.5 so `fract() != 0.0` -> `Literal::types() == {F64}` only.
            v + 0.5
        } else {
            // Large integral float: scale into `> u64::MAX` pure-f64 range.
            v.signum() * 1e20
        };
        UntypedExpr::literal(Literal::try_from(pure).unwrap())
    }

    match expr {
        UntypedExpr::Literal(Literal::I64(v)) => to_pure_f64(v as f64),
        UntypedExpr::Literal(Literal::U64(v)) => to_pure_f64(v as f64),
        UntypedExpr::Literal(Literal::F64(v)) => to_pure_f64(v.get()),
        UntypedExpr::FnCall { function, args } => {
            let new_args: Vec<UntypedExpr> = args
                .into_iter()
                .enumerate()
                .map(|(idx, arg)| {
                    let keep_const = matches!(
                        (function, idx),
                        (Function::Left | Function::Right | Function::Round, 1)
                            | (Function::Substring, 1 | 2)
                            | (
                                Function::SplitAfter
                                    | Function::SplitBefore
                                    | Function::RegexpExtract,
                                2
                            )
                    );
                    if keep_const {
                        arg
                    } else {
                        rewrite_num_literals_to_pure_f64(arg)
                    }
                })
                .collect();
            UntypedExpr::new_fn_call(function, new_args).unwrap()
        }
        other => other,
    }
}

#[ephyra::generator(is_valid_eval_batch, metrics = eval_batch_metrics)]
fn ref_f64_batch_gen() -> BoxGen<EvalBatch> {
    (|g: &mut Source| gen_ref_f64_batch(g))
        .with_shrink(shrink_eval_batch)
        .boxed()
}

#[ephyra::test(config = test_config(350), gen = ref_f64_batch_gen())]
fn prop_compile_matches_reference_evaluator_all_38_functions(batch: EvalBatch) {
    let var_types: HashMap<&str, VarType> = batch
        .var_types
        .iter()
        .map(|(name, ty)| (name.as_str(), *ty))
        .collect();
    let compiled = compile(&batch.expr, &var_types).expect("ref expr must compile");
    let mut arena = StringArena::new();

    for row in &batch.rows {
        let (actual, _) = eval_compiled_checked(&compiled, row, &mut arena, true);
        let env: HashMap<&str, OwnedValue> =
            row.iter().map(|(n, v)| (n.as_str(), v.clone())).collect();
        let expected = eval_ref_all_38(&batch.expr, &env, &var_types);

        // Normalize `I64` -> `F64` only when compiled result is `F64` (e.g. `ADD(CEIL(x), 1f64)`
        // or `IF(flag, CEIL(x), 1f64)`).
        let expected_norm = match (&actual, &expected) {
            (OwnedValue::F64(_), OwnedValue::I64(v)) => OwnedValue::F64(*v as f64),
            _ => expected,
        };
        let actual_norm = match (&actual, &expected_norm) {
            (OwnedValue::I64(v), OwnedValue::F64(_)) => OwnedValue::F64(*v as f64),
            _ => actual,
        };

        assert!(
            values_bit_equal(&actual_norm, &expected_norm),
            "mismatch for `{}` with var_types={:?}, row={:?}: actual={actual_norm:?} vs \
             expected={expected_norm:?}",
            batch.expr,
            batch.var_types,
            row
        );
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
