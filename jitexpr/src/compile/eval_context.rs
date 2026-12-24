use std::sync::{Arc, Weak};

use super::fast_regex::{CachedEngineState, CompiledRegexEngine};
use super::{CompileError, StringArena};

/// A compiled `REGEXP_EXTRACT` regular expression backed by [`CompiledRegexEngine`].
///
/// Storing the execution engine directly alongside per-[`EvalContext`] mutable scratch lets
/// callers run specialized SIMD / anchored-onepass fast paths or
/// `meta::Regex::search_captures_with` without any cross-thread contention on `regex::Regex`'s
/// internal cache pool.
#[derive(Debug)]
pub(crate) struct CompiledRegex {
    pattern: String,
    engine: CompiledRegexEngine,
}

impl CompiledRegex {
    /// Compiles `pattern` with the exact same matching semantics as [`regex::Regex::new`].
    pub(crate) fn new(pattern: &str) -> Result<Self, CompileError> {
        let engine = CompiledRegexEngine::compile(pattern)?;
        Ok(Self {
            pattern: pattern.to_string(),
            engine,
        })
    }

    #[inline(always)]
    pub(crate) fn as_str(&self) -> &str {
        &self.pattern
    }

    #[inline(always)]
    pub(crate) fn captures_len(&self) -> usize {
        self.engine.captures_len()
    }

    #[inline(always)]
    pub(crate) fn search_captures(&self, state: &mut CachedRegexState, haystack: &str) -> bool {
        self.engine.search(&mut state.engine_state, haystack)
    }

    #[inline(always)]
    pub(crate) fn get_group(state: &CachedRegexState, index: usize) -> Option<(usize, usize)> {
        CompiledRegexEngine::get_group(&state.engine_state, index)
    }
}

/// Reusable per-[`EvalContext`] search scratch tagged with its owning [`CompiledRegex`].
pub(crate) struct CachedRegexState {
    /// Guards against ABA pointer reuse after the owning `CompiledRegex` drops, without retaining
    /// it.
    owner: Weak<CompiledRegex>,
    engine_state: CachedEngineState,
}

impl CachedRegexState {
    /// Creates a cache entry for `regex_ptr`.
    ///
    /// # Safety
    ///
    /// `regex_ptr` must be an [`Arc::as_ptr`] pointer to a live `Arc<CompiledRegex>` (strong count
    /// >= 1) for the duration of this call.
    unsafe fn from_regex_ptr(regex_ptr: *const CompiledRegex) -> Self {
        // SAFETY: `regex_ptr` comes from `Arc::as_ptr` with strong count >= 1. Taking a `Weak`
        // prevents ABA address reuse after drop while still letting the `CompiledRegex` itself
        // drop as soon as its owning `CompiledFn` is dropped.
        unsafe {
            Arc::increment_strong_count(regex_ptr);
            let arc = Arc::from_raw(regex_ptr);
            let owner = Arc::downgrade(&arc);
            let engine_state = arc.engine.create_state();
            Self {
                owner,
                engine_state,
            }
        }
    }

    #[inline(always)]
    fn belongs_to(&self, regex_ptr: *const CompiledRegex) -> bool {
        std::ptr::eq(self.owner.as_ptr(), regex_ptr)
    }
}

/// Lazily populated per-`EvalContext` table of reusable regex scratch buffers.
///
/// Kept as a dedicated field on [`EvalContext`] so FFI helpers can project directly to
/// `regex_states` without creating `&mut EvalContext` (which would overlap `string_arena` and
/// invalidate arena-backed haystack pointers under Stacked Borrows).
pub(crate) struct RegexStateCache {
    slots: Vec<Option<CachedRegexState>>,
}

impl RegexStateCache {
    fn new() -> Self {
        Self { slots: Vec::new() }
    }

    /// Returns a reusable [`CachedRegexState`] belonging to `regex_ptr`.
    ///
    /// # Safety
    ///
    /// `regex_ptr` must be an [`Arc::as_ptr`] pointer to a live `Arc<CompiledRegex>` (strong count
    /// >= 1) for the duration of this call.
    #[inline(always)]
    pub(crate) unsafe fn get_mut(
        &mut self,
        regex_id: usize,
        regex_ptr: *const CompiledRegex,
    ) -> &mut CachedRegexState {
        let hit = matches!(
            self.slots.get(regex_id),
            Some(Some(entry)) if entry.belongs_to(regex_ptr)
        );
        if !hit {
            // SAFETY: Forwarded from caller.
            unsafe { self.init(regex_id, regex_ptr) };
        }
        // Either `hit` proved slot `regex_id` is `Some`, or `init` populated it above.
        self.slots[regex_id]
            .as_mut()
            .expect("regex state slot initialized")
    }

    /// Initializes (or replaces) the cached regex-state slot `regex_id` for `regex_ptr`.
    ///
    /// # Safety
    ///
    /// `regex_ptr` must be an [`Arc::as_ptr`] pointer to a live `Arc<CompiledRegex>` (strong count
    /// >= 1) for the duration of this call.
    #[cold]
    #[inline(never)]
    unsafe fn init(&mut self, regex_id: usize, regex_ptr: *const CompiledRegex) {
        if self.slots.len() <= regex_id {
            self.slots.resize_with(regex_id + 1, || None);
        }
        // SAFETY: Forwarded from caller.
        self.slots[regex_id] = Some(unsafe { CachedRegexState::from_regex_ptr(regex_ptr) });
    }
}

/// Per-caller mutable execution context passed to [`super::CompiledFn::call`].
///
/// Owns the call-scoped string arena and reusable regex search scratch buffers. Can be reused
/// across calls to the same or different compiled expressions.
///
/// `string_arena` is placed first so `*mut EvalContext` and `*mut StringArena` share the same
/// base address, avoiding extra pointer arithmetic for string-allocating helpers.
#[repr(C)]
pub struct EvalContext {
    pub(crate) string_arena: StringArena,
    pub(crate) regex_states: RegexStateCache,
}

const _: () = assert!(std::mem::offset_of!(EvalContext, string_arena) == 0);

impl EvalContext {
    /// Creates an empty evaluation context.
    pub fn new() -> Self {
        Self {
            string_arena: StringArena::new(),
            regex_states: RegexStateCache::new(),
        }
    }
}

impl Default for EvalContext {
    fn default() -> Self {
        Self::new()
    }
}
