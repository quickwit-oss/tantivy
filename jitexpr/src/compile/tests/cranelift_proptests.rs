//! Property-based tests targeting generated Cranelift CLIF IR, register allocation,
//! optimization-level equivalence, raw ABI / poisoned-input safety, `StringArena` invariants,
//! and cross-ISA (`x86_64` + `aarch64`) compilation.

use std::collections::HashMap;
use std::mem;

use cranelift::codegen::control::ControlPlane;
use cranelift::codegen::dominator_tree::DominatorTree;
use cranelift::codegen::flowgraph::ControlFlowGraph;
use cranelift::codegen::ir::{InstructionData, Opcode};
use cranelift::codegen::{isa, settings, verify_function};
use cranelift::prelude::{Configurable, types as cranelift_types};
use cranelift_jit::JITBuilder;
use cranelift_module::default_libcall_names;

use crate as jitexpr;
#[path = "../../../tests/common/mod.rs"]
mod common;

use common::{
    EvalBatch, OwnedValue, eval_batch_gen, eval_compiled_checked, test_config, valid_expr_boxgen,
    values_bit_equal,
};

use super::super::compile_fn_builder::CompileFnBuilder;
use super::super::{EvalContext, STRING_ARENA_CAPACITY, StringArena};
use crate::ast::{Function, UntypedExpr};
use crate::types::{VarType, VariableValue};

fn var_type_map(var_types: &[(String, VarType)]) -> HashMap<&str, VarType> {
    var_types
        .iter()
        .map(|(name, ty)| (name.as_str(), *ty))
        .collect()
}

/// Whether two results are the same: the same bits for present primitive values (NaN payloads
/// included), the same string for strings.
fn same_result(
    result_type: VarType,
    (lhs, lhs_raw): (&OwnedValue, [u64; 2]),
    (rhs, rhs_raw): (&OwnedValue, [u64; 2]),
) -> bool {
    match result_type {
        VarType::Str => lhs == rhs,
        _ => lhs_raw[1] == rhs_raw[1] && (lhs_raw[1] == 0 || lhs_raw[0] == rhs_raw[0]),
    }
}

fn make_test_jit_builder(opt_level: &str, regalloc_checker: bool) -> JITBuilder {
    let mut shared_flags = settings::builder();
    shared_flags.set("opt_level", opt_level).unwrap();
    shared_flags.set("use_colocated_libcalls", "false").unwrap();
    shared_flags.set("is_pic", "false").unwrap();
    if regalloc_checker {
        shared_flags.set("enable_verifier", "true").unwrap();
        shared_flags.set("regalloc_checker", "true").unwrap();
    }
    let isa_builder = cranelift_native::builder().expect("host machine must be supported");
    #[cfg(target_arch = "aarch64")]
    let isa_builder = {
        let mut isa_builder = isa_builder;
        isa_builder.set("sign_return_address", "false").unwrap();
        isa_builder.set("sign_return_address_all", "false").unwrap();
        isa_builder
    };
    let isa = isa_builder
        .finish(settings::Flags::new(shared_flags))
        .unwrap();
    JITBuilder::with_isa(isa, default_libcall_names())
}

/// Checks static safety invariants on the lowered Cranelift CLIF IR before machine codegen.
fn assert_clif_ir_invariants(
    func: &cranelift::codegen::ir::Function,
    input_count: usize,
    expr_display: &str,
) {
    let mut flag_builder = settings::builder();
    flag_builder.set("enable_verifier", "true").unwrap();
    let flags = settings::Flags::new(flag_builder);
    verify_function(func, &flags).unwrap_or_else(|err| {
        panic!("CLIF verifier failed for `{expr_display}`:\n{err}\nIR:\n{func}");
    });

    let entry_block = func
        .layout
        .entry_block()
        .expect("lowered function must have an entry block");
    let entry_params = func.dfg.block_params(entry_block);
    assert_eq!(
        entry_params.len(),
        2,
        "entry block must take (args_ptr, string_arena_ptr) for `{expr_display}`"
    );
    let args_ptr = entry_params[0];
    let string_arena_ptr = entry_params[1];

    let max_args_byte_offset = (input_count * mem::size_of::<VariableValue<'static>>()) as i32;
    let mut arena_reset_block = None;
    let mut arena_reset_count = 0usize;
    let mut arena_use_blocks = Vec::new();
    let mut return_count = 0usize;

    for block in func.layout.blocks() {
        for inst in func.layout.block_insts(block) {
            let data = &func.dfg.insts[inst];
            let opcode = data.opcode();

            // 1. No unguarded trapping integer/float/trap instructions.
            assert!(
                !matches!(
                    opcode,
                    Opcode::Sdiv
                        | Opcode::Udiv
                        | Opcode::Srem
                        | Opcode::Urem
                        | Opcode::FcvtToSint
                        | Opcode::FcvtToUint
                        | Opcode::Trap
                        | Opcode::Trapz
                        | Opcode::Trapnz
                ),
                "unexpected trapping opcode {opcode:?} in `{expr_display}`:\n{func}"
            );

            // 2. Every return must return exactly two I64 ABI words.
            if opcode == Opcode::Return {
                return_count += 1;
                let args = func.dfg.inst_args(inst);
                assert_eq!(
                    args.len(),
                    2,
                    "Return must yield 2 ABI words in `{expr_display}`"
                );
                for &val in args {
                    assert_eq!(
                        func.dfg.value_type(val),
                        cranelift_types::I64,
                        "Return ABI word must be I64 in `{expr_display}`"
                    );
                }
            }

            // 3. Track `StringArena` cursor reset and every call using `string_arena_ptr`.
            if let InstructionData::Store {
                opcode: Opcode::Store,
                args: [_, addr],
                offset,
                ..
            } = *data
                && addr == string_arena_ptr
                && i32::from(offset) == StringArena::CURSOR_OFFSET
            {
                arena_reset_count += 1;
                arena_reset_block = Some(block);
            }
            // `string_arena_ptr` shares the same base address as `eval_context_ptr`; string-arena
            // helpers pass it as their last argument, whereas `regexp_extract*` pass
            // `eval_context_ptr` at index 1 to access `capture_locations` without touching the
            // arena.
            if opcode == Opcode::Call
                && func.dfg.inst_args(inst).last() == Some(&string_arena_ptr)
            {
                arena_use_blocks.push(block);
            }

            // 4. Every load directly off `args_ptr` must stay within `[0, input_count * 16)`.
            if let InstructionData::Load {
                opcode: Opcode::Load,
                arg,
                offset,
                ..
            } = *data
                && arg == args_ptr
            {
                let off = i32::from(offset);
                assert!(
                    off >= 0 && off < max_args_byte_offset,
                    "out-of-bounds args_ptr load at offset {off} (max {max_args_byte_offset}) for \
                     `{expr_display}`:\n{func}"
                );
            }
        }
    }

    assert!(
        return_count >= 1,
        "lowered function must have at least one Return for `{expr_display}`"
    );
    assert!(
        arena_reset_count <= 1,
        "StringArena cursor reset emitted {arena_reset_count} times for `{expr_display}`:\n{func}"
    );
    if !arena_use_blocks.is_empty() {
        let reset_block = arena_reset_block.unwrap_or_else(|| {
            panic!("StringArena used without cursor reset for `{expr_display}`:\n{func}")
        });
        let cfg = ControlFlowGraph::with_function(func);
        let domtree = DominatorTree::with_function(func, &cfg);
        for use_block in arena_use_blocks {
            assert!(
                domtree.dominates(reset_block, use_block, &func.layout),
                "StringArena cursor reset in {reset_block:?} does not dominate use in \
                 {use_block:?} for `{expr_display}`:\n{func}"
            );
        }
    }
}

/// Property 1: CLIF IR static invariants, deterministic IR generation, and `regalloc_checker`.
#[ephyra::test(config = test_config(200), gen = eval_batch_gen(true, None, 1))]
fn prop_cranelift_ir_invariants_and_determinism(batch: EvalBatch) {
    let var_types = var_type_map(&batch.var_types);
    let expr_str = batch.expr.to_string();

    let mut b1 = CompileFnBuilder::new(&var_types);
    let typed1 = b1
        .build_typed_expr(&batch.expr)
        .expect("valid expr must typecheck");
    let lowered1 = b1
        .lower_typed_expr_with_builder(typed1, make_test_jit_builder("speed", true))
        .expect("lowering must succeed");
    assert_clif_ir_invariants(&lowered1.context.func, lowered1.input_vars.len(), &expr_str);
    let ir1 = lowered1.context.func.display().to_string();

    // Compiling with `regalloc_checker = true` verifies register allocation on native ISA.
    let _compiled = lowered1
        .into_compiled_fn()
        .expect("regalloc_checker + JIT compile must succeed");

    // Second lowering of a freshly typed expression must produce identical CLIF IR up to embedded
    // heap-pointer addresses (e.g. boxed string literals or compiled `Regex` pointers). Lowering
    // the exact same `TypedExpr` twice must match byte-for-byte.
    let mut b2 = CompileFnBuilder::new(&var_types);
    let typed2 = b2.build_typed_expr(&batch.expr).unwrap();
    let typed2_clone = typed2.clone();
    let lowered2 = b2
        .lower_typed_expr_with_builder(typed2, make_test_jit_builder("speed", false))
        .unwrap();
    let ir2 = lowered2.context.func.display().to_string();
    assert_eq!(
        normalize_clif_pointers(&ir1),
        normalize_clif_pointers(&ir2),
        "CLIF IR structure must be deterministic across fresh builds for `{expr_str}`"
    );

    let mut b3 = CompileFnBuilder::new(&var_types);
    let mut typed3 = typed2_clone;
    b3.assign_variable_ids(&mut typed3);
    let lowered3 = b3
        .lower_typed_expr_with_builder(typed3, make_test_jit_builder("speed", false))
        .unwrap();
    let ir3 = lowered3.context.func.display().to_string();
    assert_eq!(
        normalize_clif_pointers(&ir2),
        normalize_clif_pointers(&ir3),
        "CLIF IR must be deterministic for `{expr_str}`"
    );
}

/// Replaces 64-bit hex pointer immediates (8+ hex digits with optional `_` separators, such as
/// embedded string literal or `Regex` pointers) with `<PTR>` so structural CLIF determinism can be
/// compared across independent allocations.
fn normalize_clif_pointers(clif: &str) -> String {
    let re = regex::Regex::new(r"0x[0-9a-fA-F_]{8,}").unwrap();
    re.replace_all(clif, "<PTR>").into_owned()
}

/// Property 2: `opt_level = "none"` vs `"speed"` vs `"speed_and_size"` produce bit-exact results,
/// poisoned absent inputs never leak or crash, and multi-row `StringArena` reuse matches fresh
/// per-row arenas (including pointer-provenance checks).
#[ephyra::test(config = test_config(150), gen = eval_batch_gen(true, None, 10))]
fn prop_cranelift_opt_level_equivalence_and_abi(batch: EvalBatch) {
    let var_types = var_type_map(&batch.var_types);
    let expr_str = batch.expr.to_string();

    let compile_opt = |opt_level: &str| {
        let mut builder = CompileFnBuilder::new(&var_types);
        let typed = builder.build_typed_expr(&batch.expr).unwrap();
        builder
            .lower_typed_expr_with_builder(typed, make_test_jit_builder(opt_level, true))
            .unwrap()
            .into_compiled_fn()
            .unwrap_or_else(|e| {
                panic!("compile failed at opt_level={opt_level} for `{expr_str}`: {e}")
            })
    };

    let fn_none = compile_opt("none");
    let fn_speed = compile_opt("speed");
    let fn_size = compile_opt("speed_and_size");

    assert_eq!(fn_none.result_type(), fn_speed.result_type());
    assert_eq!(fn_none.result_type(), fn_size.result_type());

    let mut shared_arena_none = EvalContext::new();
    let mut shared_arena_speed = EvalContext::new();
    let mut shared_arena_size = EvalContext::new();
    let mut shared_arena_poisoned = EvalContext::new();

    for (row_idx, row) in batch.rows.iter().enumerate() {
        let (v_none, raw_none) =
            eval_compiled_checked(&fn_none, row, &mut shared_arena_none, false);
        let (v_speed, raw_speed) =
            eval_compiled_checked(&fn_speed, row, &mut shared_arena_speed, false);
        let (v_size, raw_size) =
            eval_compiled_checked(&fn_size, row, &mut shared_arena_size, false);
        let (v_poisoned, _) =
            eval_compiled_checked(&fn_speed, row, &mut shared_arena_poisoned, true);

        // Fresh-arena isolation check: shared arena across rows must never drift.
        let mut fresh_arena = EvalContext::new();
        let (v_fresh, _) = eval_compiled_checked(&fn_speed, row, &mut fresh_arena, false);

        assert!(
            same_result(
                fn_speed.result_type(),
                (&v_none, raw_none),
                (&v_speed, raw_speed)
            ),
            "opt_level none vs speed mismatch on row {row_idx} for `{expr_str}`: none={v_none:?} \
             ({raw_none:#x?}) vs speed={v_speed:?} ({raw_speed:#x?}), row={row:?}"
        );
        assert!(
            same_result(
                fn_speed.result_type(),
                (&v_none, raw_none),
                (&v_size, raw_size)
            ),
            "opt_level none vs speed_and_size mismatch on row {row_idx} for `{expr_str}`: \
             none={v_none:?} vs size={v_size:?} ({raw_size:#x?}), row={row:?}"
        );
        assert!(
            values_bit_equal(&v_speed, &v_poisoned),
            "poisoned absent inputs diverged on row {row_idx} for `{expr_str}`: clean={v_speed:?} \
             vs poisoned={v_poisoned:?}, row={row:?}"
        );
        assert!(
            values_bit_equal(&v_speed, &v_fresh),
            "shared StringArena diverged from fresh arena on row {row_idx} for `{expr_str}`: \
             shared={v_speed:?} vs fresh={v_fresh:?}, row={row:?}"
        );

        assert!(
            shared_arena_speed.string_arena.used_bytes() <= STRING_ARENA_CAPACITY,
            "arena used_bytes {} exceeds capacity {} for `{expr_str}`",
            shared_arena_speed.string_arena.used_bytes(),
            STRING_ARENA_CAPACITY
        );
    }
}

fn build_test_isas() -> Vec<(String, std::sync::Arc<dyn isa::TargetIsa>)> {
    let configs: &[(&str, &str, &str, &str, &str)] = &[
        ("host-pic-fp", "speed", "true", "true", "true"),
        ("host-nopic-noalias", "speed", "false", "false", "false"),
        ("host-size-pic", "speed_and_size", "true", "false", "true"),
        ("host-none-fp", "none", "false", "true", "false"),
    ];
    let mut isas = Vec::new();
    for &(label, opt_level, is_pic, preserve_fp, alias_analysis) in configs {
        let mut flag_builder = settings::builder();
        flag_builder.set("opt_level", opt_level).unwrap();
        flag_builder.set("enable_verifier", "true").unwrap();
        flag_builder.set("regalloc_checker", "true").unwrap();
        flag_builder.set("is_pic", is_pic).unwrap();
        flag_builder
            .set("preserve_frame_pointers", preserve_fp)
            .unwrap();
        flag_builder
            .set("enable_alias_analysis", alias_analysis)
            .unwrap();
        let isa_builder = cranelift_native::builder().expect("host ISA must be supported");
        let target_isa = isa_builder
            .finish(settings::Flags::new(flag_builder))
            .unwrap_or_else(|e| panic!("failed to finish ISA {label}: {e}"));
        isas.push((label.to_string(), target_isa));
    }

    // The production targets, whatever the host: the `x86` and `arm64` features of
    // `cranelift-codegen` are enabled for the tests (see the dev-dependencies of `jitexpr`).
    for triple in [
        "x86_64-unknown-linux-gnu",
        "aarch64-unknown-linux-gnu",
        "aarch64-apple-darwin",
    ] {
        let isa_builder = isa::lookup_by_name(triple)
            .unwrap_or_else(|e| panic!("the tests must compile for {triple}: {e}"));
        let mut flag_builder = settings::builder();
        flag_builder.set("opt_level", "speed").unwrap();
        flag_builder.set("enable_verifier", "true").unwrap();
        flag_builder.set("regalloc_checker", "true").unwrap();
        flag_builder.set("is_pic", "false").unwrap();
        let target_isa = isa_builder
            .finish(settings::Flags::new(flag_builder))
            .unwrap_or_else(|e| panic!("failed to finish ISA {triple}: {e}"));
        isas.push((triple.to_string(), target_isa));
    }
    isas
}

/// Property 3: Cranelift backend/flag matrix compilation (varying `is_pic`,
/// `preserve_frame_pointers`, `enable_alias_analysis`, `opt_level`, plus the `x86_64` and `aarch64`
/// targets) with `enable_verifier = true` and `regalloc_checker = true`.
#[ephyra::test(config = test_config(150), gen = valid_expr_boxgen())]
fn prop_cranelift_isa_flag_matrix_and_regalloc(expr: UntypedExpr) {
    static ISAS: std::sync::OnceLock<Vec<(String, std::sync::Arc<dyn isa::TargetIsa>)>> =
        std::sync::OnceLock::new();
    let isas = ISAS.get_or_init(build_test_isas);

    let default_var_types: HashMap<&str, VarType> = HashMap::from([
        ("b0", VarType::Bool),
        ("b1", VarType::Bool),
        ("n0", VarType::I64),
        ("n1", VarType::U64),
        ("n2", VarType::F64),
        ("s0", VarType::Str),
        ("s1", VarType::Str),
    ]);

    let expr_str = expr.to_string();
    let mut builder = CompileFnBuilder::new(&default_var_types);
    let typed = builder.build_typed_expr(&expr).unwrap();
    let lowered = builder
        .lower_typed_expr_with_builder(typed, make_test_jit_builder("speed", true))
        .unwrap();

    for (label, target_isa) in isas {
        // The function was lowered for the host: use the calling convention of the target.
        let mut func = lowered.context.func.clone();
        let call_conv = target_isa.default_call_conv();
        func.signature.call_conv = call_conv;
        for signature in func.dfg.signatures.values_mut() {
            signature.call_conv = call_conv;
        }
        let mut ctx = cranelift::codegen::Context::for_function(func);
        ctx.compile(target_isa.as_ref(), &mut ControlPlane::default())
            .unwrap_or_else(|err| {
                panic!(
                    "ISA compilation ({label}) failed for `{expr_str}`:\n{err:?}\nIR:\n{}",
                    lowered.context.func
                );
            });
    }
}

/// Verifies `StringArena` exhaustion returns `None` cleanly and does not corrupt subsequent rows.
#[test]
fn test_string_arena_exhaustion_and_recovery_across_rows() {
    let expr = UntypedExpr::new_fn_call(
        Function::Concat,
        vec![
            UntypedExpr::literal("-"),
            UntypedExpr::literal("false"),
            UntypedExpr::variable("s0"),
            UntypedExpr::variable("s1"),
        ],
    )
    .unwrap();
    let var_types = HashMap::from([("s0", VarType::Str), ("s1", VarType::Str)]);
    let compiled = super::super::compile(&expr, &var_types).unwrap();

    let huge = "a".repeat(STRING_ARENA_CAPACITY / 2 + 100);
    let mut arena = EvalContext::new();

    // Row 1: normal small strings succeed.
    let row_ok = vec![
        ("s0".to_string(), OwnedValue::Str("hi".to_string())),
        ("s1".to_string(), OwnedValue::Str("there".to_string())),
    ];
    let (v1, _) = eval_compiled_checked(&compiled, &row_ok, &mut arena, false);
    assert_eq!(v1, OwnedValue::Str("hi-there".to_string()));

    // Row 2: exceeds 256 KiB arena capacity -> cleanly returns None.
    let row_huge = vec![
        ("s0".to_string(), OwnedValue::Str(huge.clone())),
        ("s1".to_string(), OwnedValue::Str(huge)),
    ];
    let (v2, raw2) = eval_compiled_checked(&compiled, &row_huge, &mut arena, false);
    assert_eq!(v2, OwnedValue::None);
    assert_eq!(raw2[0], 0);

    // Row 3: cursor resets on next call -> small strings succeed again.
    let (v3, _) = eval_compiled_checked(&compiled, &row_ok, &mut arena, false);
    assert_eq!(v3, OwnedValue::Str("hi-there".to_string()));
}
