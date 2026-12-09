//! Lowering of the `Str -> F64` coercion.
//!
//! The string is parsed with `str::parse::<f64>()`, without trimming. The result is null if the
//! string is null, cannot be parsed, or is not finite (`"NaN"`, `"inf"`, overflow). Negative zero
//! is folded to `0.0` via [`SafeF64::new`].

use cranelift::codegen::ir::{BlockArg, FuncRef, Function as CraneliftFunction, Type, types};
use cranelift::frontend::FunctionBuilder;
use cranelift::prelude::{AbiParam, FloatCC, InstBuilder};
use cranelift_jit::{JITBuilder, JITModule};
use cranelift_module::{Linkage, Module};

use crate::compile::{CompileError, LoweredValue, LoweringContext};
use crate::types::SafeF64;

const SYMBOL: &str = "jitexpr_str_to_f64";

/// Emits the coercion of the lowered string `string` to `f64`.
///
/// Branches around the native call when `string` is absent so non-matching/missing rows do not
/// pay C-ABI call overhead.
pub(super) fn lower_str_to_f64(
    string: LoweredValue,
    context: &mut LoweringContext<'_>,
    builder: &mut FunctionBuilder<'_>,
) -> LoweredValue {
    let parse_block = builder.create_block();
    let absent_block = builder.create_block();
    let merge_block = builder.create_block();
    builder.append_block_param(merge_block, types::F64);
    builder.append_block_param(merge_block, types::I8);

    // Skip the native call when absent so non-matching rows pay no C-ABI overhead.
    builder
        .ins()
        .brif(string.is_present, parse_block, &[], absent_block, &[]);

    builder.switch_to_block(parse_block);
    builder.seal_block(parse_block);
    let call = builder.ins().call(
        context.native_functions().str_to_f64(),
        &[string.value, string.string_len],
    );
    let parsed = builder.inst_results(call)[0];
    // NaN from str_to_f64 signals absent (unparseable or non-finite).
    let parsed_is_present = builder.ins().fcmp(FloatCC::Ordered, parsed, parsed);
    builder.ins().jump(
        merge_block,
        &[BlockArg::from(parsed), BlockArg::from(parsed_is_present)],
    );

    builder.switch_to_block(absent_block);
    builder.seal_block(absent_block);
    // Emit a dummy F64 with is_present = 0 so merge_block receives matching types.
    let zero_f64 = builder.ins().f64const(0.0);
    let zero_i8 = builder.ins().iconst(types::I8, 0);
    builder.ins().jump(
        merge_block,
        &[BlockArg::from(zero_f64), BlockArg::from(zero_i8)],
    );

    builder.switch_to_block(merge_block);
    builder.seal_block(merge_block);
    let value = builder.block_params(merge_block)[0];
    let is_present = builder.block_params(merge_block)[1];
    LoweredValue {
        value,
        is_present,
        string_len: builder.ins().iconst(types::I64, 0),
    }
}

pub(crate) fn register_jit_symbol(jit_builder: &mut JITBuilder) {
    jit_builder.symbol(SYMBOL, str_to_f64 as *const u8);
}

pub(crate) fn declare_native_function(
    module: &mut JITModule,
    function: &mut CraneliftFunction,
    pointer_type: Type,
) -> Result<FuncRef, CompileError> {
    let mut signature = module.make_signature();
    signature.params.push(AbiParam::new(pointer_type));
    signature.params.push(AbiParam::new(types::I64));
    signature.returns.push(AbiParam::new(types::F64));
    let function_id = module.declare_function(SYMBOL, Linkage::Import, &signature)?;
    Ok(module.declare_func_in_func(function_id, function))
}

/// Parses `value` as a finite `f64` (without trimming), folding `-0.0` to `0.0`.
#[inline]
pub(super) fn parse_str_to_f64(value: &str) -> Option<SafeF64> {
    value.parse::<f64>().ok().and_then(SafeF64::new)
}

/// Runtime implementation called by generated code for the `Str -> F64` coercion.
///
/// Returns NaN for a null pointer, a string that cannot be parsed, or a non-finite value.
/// Negative zero is folded to `0.0`. The generated code relies on this: NaN means absent.
unsafe extern "C" fn str_to_f64(string_ptr: *const u8, string_len: usize) -> f64 {
    if string_ptr.is_null() {
        return f64::NAN;
    }
    // SAFETY: The contract of CompiledFn::call requires a live UTF-8 string pointer and its exact
    // byte length for every present string input. Strings built by the generated code follow the
    // same contract.
    let string = unsafe {
        std::str::from_utf8_unchecked(std::slice::from_raw_parts(string_ptr, string_len))
    };
    parse_str_to_f64(string).map_or(f64::NAN, SafeF64::get)
}
