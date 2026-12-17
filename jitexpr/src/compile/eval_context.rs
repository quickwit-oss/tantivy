use std::sync::{Arc, Weak};

use regex::{CaptureLocations, Regex};

use super::StringArena;

/// A reusable [`CaptureLocations`] buffer tagged with its owning [`Regex`].
struct CachedCaptureLocations {
    /// Guards against ABA pointer reuse after the owning `Regex` drops, without retaining it.
    owner: Weak<Regex>,
    locations: CaptureLocations,
}

impl CachedCaptureLocations {
    /// Creates a cache entry for `regex_ptr`.
    ///
    /// # Safety
    ///
    /// `regex_ptr` must be an [`Arc::as_ptr`] pointer to a live `Arc<Regex>` (strong count >= 1)
    /// for the duration of this call.
    unsafe fn from_regex_ptr(regex_ptr: *const Regex) -> Self {
        // SAFETY: `regex_ptr` comes from `Arc::as_ptr` with strong count >= 1. Taking a `Weak`
        // prevents ABA address reuse after drop while still letting the `Regex` itself drop as
        // soon as its owning `CompiledFn` is dropped.
        unsafe {
            Arc::increment_strong_count(regex_ptr);
            let arc = Arc::from_raw(regex_ptr);
            let owner = Arc::downgrade(&arc);
            let locations = arc.capture_locations();
            Self { owner, locations }
        }
    }

    #[inline(always)]
    fn belongs_to(&self, regex_ptr: *const Regex) -> bool {
        std::ptr::eq(self.owner.as_ptr(), regex_ptr)
    }
}

/// Lazily populated per-`EvalContext` table of reusable regex [`CaptureLocations`] buffers.
///
/// Kept as a dedicated field on [`EvalContext`] so FFI helpers can project directly to
/// `capture_locations` without creating `&mut EvalContext` (which would overlap `string_arena`
/// and invalidate arena-backed haystack pointers under Stacked Borrows).
pub(crate) struct CaptureLocationsCache {
    slots: Vec<Option<CachedCaptureLocations>>,
}

impl CaptureLocationsCache {
    fn new() -> Self {
        Self { slots: Vec::new() }
    }

    /// Returns a reusable [`CaptureLocations`] buffer belonging to `regex_ptr`.
    ///
    /// # Safety
    ///
    /// `regex_ptr` must be an [`Arc::as_ptr`] pointer to a live `Arc<Regex>` (strong count >= 1)
    /// for the duration of this call.
    #[inline(always)]
    pub(crate) unsafe fn get_mut(
        &mut self,
        regex_id: usize,
        regex_ptr: *const Regex,
    ) -> &mut CaptureLocations {
        let hit = matches!(
            self.slots.get(regex_id),
            Some(Some(entry)) if entry.belongs_to(regex_ptr)
        );
        if !hit {
            // SAFETY: Forwarded from caller.
            unsafe { self.init(regex_id, regex_ptr) };
        }
        // Either `hit` proved slot `regex_id` is `Some`, or `init` populated it above.
        &mut self.slots[regex_id]
            .as_mut()
            .expect("capture locations slot initialized")
            .locations
    }

    /// Initializes (or replaces) the cached capture-locations slot `regex_id` for `regex_ptr`.
    ///
    /// # Safety
    ///
    /// `regex_ptr` must be an [`Arc::as_ptr`] pointer to a live `Arc<Regex>` (strong count >= 1)
    /// for the duration of this call.
    #[cold]
    #[inline(never)]
    unsafe fn init(&mut self, regex_id: usize, regex_ptr: *const Regex) {
        if self.slots.len() <= regex_id {
            self.slots.resize_with(regex_id + 1, || None);
        }
        // SAFETY: Forwarded from caller.
        self.slots[regex_id] = Some(unsafe { CachedCaptureLocations::from_regex_ptr(regex_ptr) });
    }
}

/// Per-caller mutable execution context passed to [`super::CompiledFn::call`].
///
/// Owns the call-scoped string arena and reusable regex capture buffers. Can be reused across
/// calls to the same or different compiled expressions.
///
/// `string_arena` is placed first so `*mut EvalContext` and `*mut StringArena` share the same
/// base address, avoiding extra pointer arithmetic for string-allocating helpers.
#[repr(C)]
pub struct EvalContext {
    pub(crate) string_arena: StringArena,
    pub(crate) capture_locations: CaptureLocationsCache,
}

const _: () = assert!(std::mem::offset_of!(EvalContext, string_arena) == 0);

impl EvalContext {
    /// Creates an empty evaluation context.
    pub fn new() -> Self {
        Self {
            string_arena: StringArena::new(),
            capture_locations: CaptureLocationsCache::new(),
        }
    }
}

impl Default for EvalContext {
    fn default() -> Self {
        Self::new()
    }
}
