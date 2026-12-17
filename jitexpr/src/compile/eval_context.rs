use super::StringArena;

/// Per-caller mutable execution context passed to [`super::CompiledFn::call`].
///
/// Owns the call-scoped string arena. Can be reused across calls to the same or different
/// compiled expressions.
///
/// `string_arena` is placed first so `*mut EvalContext` and `*mut StringArena` share the same
/// base address, avoiding extra pointer arithmetic for string-allocating helpers.
#[repr(C)]
pub struct EvalContext {
    pub(crate) string_arena: StringArena,
}

const _: () = assert!(std::mem::offset_of!(EvalContext, string_arena) == 0);

impl EvalContext {
    /// Creates an empty evaluation context.
    pub fn new() -> Self {
        Self {
            string_arena: StringArena::new(),
        }
    }
}

impl Default for EvalContext {
    fn default() -> Self {
        Self::new()
    }
}
