use std::ops::Deref;
use std::sync::{Arc, OnceLock};

use cranelift_jit::JITModule;

use super::{CompileError, CompileFnBuilder, StringArena, TypedExpr, TypedVariable};
use crate::types::{VarType, VariableValue};

#[cfg(not(any(
    all(target_arch = "x86_64", not(target_os = "windows")),
    target_arch = "aarch64"
)))]
// Windows is not supported because apparently returning more than one 64 bits word throught
// registers is not supported by its ABI.
compile_error!(
    "the direct VariableValue JIT return ABI is only implemented for x86-64 System V and AArch64"
);

// On the supported targets, VariableValue's two eightbytes are returned in two
// integer registers by the platform C ABI. The lifetime is selected by
// CompiledFn::call so that it is bounded by all possible sources of strings.
// This is a Rust-to-JIT boundary whose VariableValue layout is asserted in
// types.rs, not an interface intended for C callers.
#[allow(improper_ctypes_definitions)]
pub(crate) type JitEntry =
    for<'a> unsafe extern "C" fn(*const VariableValue<'a>, *mut StringArena) -> VariableValue<'a>;

/// An expression compiled to native machine code.
///
/// This object owns the JIT module containing its executable memory and every
/// resource referenced by the generated code.
pub struct CompiledFn {
    entry: JitEntry,
    // Always `Some` outside of `Drop::drop`, which takes the module to free its
    // executable memory.
    module: Option<JITModule>,
    inputs: Vec<TypedVariable>,
    // This AST owns the Arc-backed literals and regexes embedded in generated code.
    typed_expr: Box<TypedExpr>,
    // Owns capture-index tables embedded in generated code for deduplicated multi-capture regexes.
    _regex_capture_index_tables: Vec<Box<[u64]>>,
    // Memoizes `coerce_result_to_f64`.
    coerced_to_f64: OnceLock<Result<Arc<CompiledFn>, CompileError>>,
}

// `JITModule` is not `Sync` because it supports lazily looking up symbols through
// interior mutability. A `CompiledFn` only retains a finalized module to keep its
// executable allocation alive and never invokes those mutable APIs. Its entry
// point and the immutable resources referenced by the generated code can be
// called concurrently when each caller supplies a distinct `StringArena`.
unsafe impl Sync for CompiledFn {}

impl Drop for CompiledFn {
    fn drop(&mut self) {
        let Some(module) = self.module.take() else {
            return;
        };
        // SAFETY: `self` is being dropped, so by the invariants documented on
        // `CompiledFn`, no function from `module` can be executing and none
        // will be called after this point.
        unsafe { module.free_memory() };
    }
}

impl CompiledFn {
    pub(super) fn new(
        entry: JitEntry,
        module: JITModule,
        inputs: Vec<TypedVariable>,
        typed_expr: Box<TypedExpr>,
        regex_capture_index_tables: Vec<Box<[u64]>>,
    ) -> Self {
        CompiledFn {
            entry,
            module: Some(module),
            inputs,
            typed_expr,
            _regex_capture_index_tables: regex_capture_index_tables,
            coerced_to_f64: OnceLock::new(),
        }
    }

    /// Returns the input slots in the exact order expected by [`CompiledFn::call`].
    pub fn inputs(&self) -> &[TypedVariable] {
        &self.inputs
    }

    /// Returns the concrete result type selected during compilation.
    pub fn result_type(&self) -> VarType {
        self.typed_expr.return_type
    }

    /// Returns the same function, with its result coerced to `f64`.
    ///
    /// Returns an error if the result type is not `I64`, `U64`, `F64` or `Str`. For `F64`, returns
    /// `self`.
    ///
    /// A `Str` result is parsed as `f64` (without trimming, folding `-0.0` to `0.0`). The result is
    /// null if the string cannot be parsed or is not finite.
    ///
    /// The coerced function is compiled on the first call, and memoized.
    pub fn coerce_result_to_f64(self: &Arc<Self>) -> Result<Arc<CompiledFn>, CompileError> {
        let result_type = self.result_type();
        match result_type {
            VarType::F64 => return Ok(Arc::clone(self)),
            VarType::I64 | VarType::U64 | VarType::Str => {}
            VarType::Bool | VarType::None => {
                return Err(CompileError::UnsupportedCoercion {
                    from_type: result_type,
                    target: VarType::F64,
                });
            }
        }
        self.coerced_to_f64
            .get_or_init(|| {
                let typed_expr: TypedExpr = (*self.typed_expr).clone().coerce(VarType::F64);
                CompileFnBuilder::compile_with_inputs(self.inputs.clone(), typed_expr).map(Arc::new)
            })
            .clone()
    }

    /// Creates an evaluation context with a private string arena.
    pub fn context(self: &Arc<Self>) -> CompiledFnCtx {
        CompiledFnCtx::new(Arc::clone(self))
    }

    /// Evaluates the compiled expression using the supplied string arena.
    ///
    /// The mutable arena borrow prevents another evaluation from clearing the
    /// arena while an arena-backed result from this call is still live.
    ///
    /// # Safety
    ///
    /// `args` must follow [`CompiledFn::inputs`] exactly: every present slot must
    /// contain the union member corresponding to that variable's type. Absent
    /// slots must use [`VariableValue::none`], and any borrowed strings must
    /// remain alive for the duration of this call.
    ///
    /// The result cannot outlive the compiled function, the string arena, or
    /// the passed arguments' lifetime.
    #[inline(always)]
    pub unsafe fn call<'args, 'compiled, 'arena, 'output>(
        &'compiled self,
        args: &[VariableValue<'args>],
        string_arena: &'arena mut StringArena,
    ) -> VariableValue<'output>
    where
        'args: 'output,
        'compiled: 'output,
        'arena: 'output,
    {
        debug_assert_eq!(args.len(), self.inputs.len());
        let args: &[VariableValue<'output>] = args;
        let string_arena = &raw mut *string_arena;
        // SAFETY: Guaranteed by the caller. The input, compiled-function, and
        // arena lifetimes outlive the lifetime selected for the returned value.
        unsafe { (self.entry)(args.as_ptr(), string_arena) }
    }
}

/// Per-caller mutable state used to evaluate a shared [`CompiledFn`].
pub struct CompiledFnCtx {
    compiled_fn: Arc<CompiledFn>,
    pub(crate) string_arena: StringArena,
}

impl CompiledFnCtx {
    /// Creates an evaluation context for `compiled_fn`.
    pub fn new(compiled_fn: Arc<CompiledFn>) -> Self {
        Self {
            compiled_fn,
            string_arena: StringArena::new(),
        }
    }

    /// Evaluates the compiled expression using this context's string arena.
    ///
    /// The mutable borrow prevents another evaluation from clearing the string
    /// arena while an arena-backed result from this call is still live.
    ///
    /// # Safety
    ///
    /// `args` must follow [`CompiledFn::inputs`] exactly: every present slot must
    /// contain the union member corresponding to that variable's type. Absent
    /// slots must use [`VariableValue::none`], and any borrowed strings must
    /// remain alive for the duration of this call.
    ///
    /// The result cannot outlive this context nor the passed arguments'
    /// lifetime.
    #[inline(always)]
    pub unsafe fn call<'args, 'ctx, 'output>(
        &'ctx mut self,
        args: &[VariableValue<'args>],
    ) -> VariableValue<'output>
    where
        'args: 'output,
        'ctx: 'output,
    {
        // SAFETY: Guaranteed by the caller. The context owns both the compiled
        // function and arena for the lifetime selected for the returned value.
        unsafe { self.compiled_fn.call(args, &mut self.string_arena) }
    }

    /// Returns the shared compiled expression owned by this context.
    pub fn compiled_fn(&self) -> &Arc<CompiledFn> {
        &self.compiled_fn
    }
}

impl From<Arc<CompiledFn>> for CompiledFnCtx {
    fn from(compiled_fn: Arc<CompiledFn>) -> Self {
        Self::new(compiled_fn)
    }
}

impl Deref for CompiledFnCtx {
    type Target = CompiledFn;

    fn deref(&self) -> &Self::Target {
        &self.compiled_fn
    }
}
