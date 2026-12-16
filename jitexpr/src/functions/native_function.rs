use cranelift::codegen::ir::{FuncRef, Function as CraneliftFunction, Type};
use cranelift_jit::{JITBuilder, JITModule};

use super::{
    comparison, concat, eq, int_mod, lower, pow, regexp_extract, regexp_like, round, split_after,
    split_before, substring, substring_count, trim, upper,
};
use crate::compile::{CompileError, declare_str_to_f64, register_str_to_f64};

/// References to native functions imported into the current Cranelift function.
pub(crate) struct NativeFunctions {
    string_eq: FuncRef,
    string_lowercase: FuncRef,
    string_uppercase: FuncRef,
    string_trim: FuncRef,
    substring_count: FuncRef,
    substring: FuncRef,
    split_after: FuncRef,
    split_before: FuncRef,
    string_concat: FuncRef,
    float_mod: FuncRef,
    float_pow: FuncRef,
    round_float: FuncRef,
    round_int_to_i64: FuncRef,
    round_float_to_i64: FuncRef,
    regexp_extract: FuncRef,
    regexp_extract_groups: FuncRef,
    regexp_like: FuncRef,
    string_compare: FuncRef,
    f64_i64_compare: FuncRef,
    f64_u64_compare: FuncRef,
    str_to_f64: FuncRef,
}

impl NativeFunctions {
    pub(crate) fn string_eq(&self) -> FuncRef {
        self.string_eq
    }

    pub(crate) fn string_lowercase(&self) -> FuncRef {
        self.string_lowercase
    }

    pub(crate) fn string_uppercase(&self) -> FuncRef {
        self.string_uppercase
    }
    pub(crate) fn string_trim(&self) -> FuncRef {
        self.string_trim
    }
    pub(crate) fn substring_count(&self) -> FuncRef {
        self.substring_count
    }

    pub(crate) fn substring(&self) -> FuncRef {
        self.substring
    }

    pub(crate) fn split_after(&self) -> FuncRef {
        self.split_after
    }

    pub(crate) fn split_before(&self) -> FuncRef {
        self.split_before
    }

    pub(crate) fn string_concat(&self) -> FuncRef {
        self.string_concat
    }

    pub(crate) fn float_mod(&self) -> FuncRef {
        self.float_mod
    }

    pub(crate) fn float_pow(&self) -> FuncRef {
        self.float_pow
    }

    pub(crate) fn round_float(&self) -> FuncRef {
        self.round_float
    }

    pub(crate) fn round_int_to_i64(&self) -> FuncRef {
        self.round_int_to_i64
    }

    pub(crate) fn round_float_to_i64(&self) -> FuncRef {
        self.round_float_to_i64
    }

    pub(crate) fn regexp_extract(&self) -> FuncRef {
        self.regexp_extract
    }

    pub(crate) fn regexp_extract_groups(&self) -> FuncRef {
        self.regexp_extract_groups
    }

    pub(crate) fn regexp_like(&self) -> FuncRef {
        self.regexp_like
    }

    pub(crate) fn string_compare(&self) -> FuncRef {
        self.string_compare
    }

    pub(crate) fn f64_i64_compare(&self) -> FuncRef {
        self.f64_i64_compare
    }

    pub(crate) fn f64_u64_compare(&self) -> FuncRef {
        self.f64_u64_compare
    }

    pub(crate) fn str_to_f64(&self) -> FuncRef {
        self.str_to_f64
    }
}

/// Registers the process symbols that native calls may reference from generated code.
pub(crate) fn register_jit_symbols(jit_builder: &mut JITBuilder) {
    eq::register_jit_symbol(jit_builder);
    comparison::register_jit_symbols(jit_builder);
    lower::register_jit_symbol(jit_builder);
    upper::register_jit_symbol(jit_builder);
    trim::register_jit_symbol(jit_builder);
    substring_count::register_jit_symbol(jit_builder);
    substring::register_jit_symbol(jit_builder);
    split_after::register_jit_symbol(jit_builder);
    split_before::register_jit_symbol(jit_builder);
    concat::register_jit_symbol(jit_builder);
    int_mod::register_jit_symbol(jit_builder);
    pow::register_jit_symbol(jit_builder);
    round::register_jit_symbols(jit_builder);
    regexp_extract::register_jit_symbol(jit_builder);
    regexp_like::register_jit_symbol(jit_builder);
    register_str_to_f64(jit_builder);
}

/// Declares every native function imported by the expression being compiled.
pub(crate) fn declare_native_functions(
    module: &mut JITModule,
    function: &mut CraneliftFunction,
    pointer_type: Type,
) -> Result<NativeFunctions, CompileError> {
    let comparison = comparison::declare_native_functions(module, function, pointer_type)?;
    let round = round::declare_native_functions(module, function)?;
    Ok(NativeFunctions {
        string_eq: eq::declare_native_function(module, function, pointer_type)?,
        string_lowercase: lower::declare_native_function(module, function, pointer_type)?,
        string_uppercase: upper::declare_native_function(module, function, pointer_type)?,
        string_trim: trim::declare_native_function(module, function, pointer_type)?,
        substring_count: substring_count::declare_native_function(module, function, pointer_type)?,
        substring: substring::declare_native_function(module, function, pointer_type)?,
        split_after: split_after::declare_native_function(module, function, pointer_type)?,
        split_before: split_before::declare_native_function(module, function, pointer_type)?,
        string_concat: concat::declare_native_function(module, function, pointer_type)?,
        float_mod: int_mod::declare_native_function(module, function)?,
        float_pow: pow::declare_native_function(module, function)?,
        round_float: round.round_float,
        round_int_to_i64: round.round_int_to_i64,
        round_float_to_i64: round.round_float_to_i64,
        regexp_extract: regexp_extract::declare_native_function(module, function, pointer_type)?,
        regexp_extract_groups: regexp_extract::declare_groups_native_function(
            module,
            function,
            pointer_type,
        )?,
        regexp_like: regexp_like::declare_native_function(module, function, pointer_type)?,
        string_compare: comparison.string_compare,
        f64_i64_compare: comparison.f64_i64_compare,
        f64_u64_compare: comparison.f64_u64_compare,
        str_to_f64: declare_str_to_f64(module, function, pointer_type)?,
    })
}
