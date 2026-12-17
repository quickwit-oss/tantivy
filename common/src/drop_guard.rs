use std::fmt::{self, Debug};
use std::mem::ManuallyDrop;
use std::ops::{Deref, DerefMut};

/// Wraps a value and runs a closure on it when the guard is dropped.
///
/// The closure also runs if the code holding the guard panics or returns early with `?`.
/// Call [`DropGuard::dismiss`] to get the value back without running the closure.
///
/// This copies `core::mem::DropGuard`, which is unstable in std at the time of writing.
/// Once it is stable and within our MSRV, this type should be replaced by the std one.
///
/// ```
/// use tantivy_common::DropGuard;
///
/// let mut buffer = vec![1u8, 2];
/// {
///     let mut guard = DropGuard::new(&mut buffer, |buffer| buffer.truncate(2));
///     guard.push(3);
/// }
/// assert_eq!(buffer, [1, 2]);
/// ```
pub struct DropGuard<T, F>
where F: FnOnce(T)
{
    // Both fields are only taken in `drop` or `dismiss`, which consume the guard.
    inner: ManuallyDrop<T>,
    on_drop: ManuallyDrop<F>,
}

impl<T, F> DropGuard<T, F>
where F: FnOnce(T)
{
    /// Creates a guard that calls `on_drop(inner)` when dropped.
    #[inline]
    #[must_use]
    pub const fn new(inner: T, on_drop: F) -> Self {
        DropGuard {
            inner: ManuallyDrop::new(inner),
            on_drop: ManuallyDrop::new(on_drop),
        }
    }

    /// Consumes the guard and returns the wrapped value. The closure is not called.
    ///
    /// This is an associated function, not a method, so it cannot clash with a method of `T`
    /// reached through `Deref`. Call it as `DropGuard::dismiss(guard)`.
    #[inline]
    pub fn dismiss(guard: Self) -> T {
        let mut guard = ManuallyDrop::new(guard);
        // SAFETY: `guard` is wrapped in `ManuallyDrop`, so `Drop::drop` will not run and read
        // the fields again. Each field is taken exactly once.
        let inner: T = unsafe { ManuallyDrop::take(&mut guard.inner) };
        // The closure is dropped without being called.
        unsafe { ManuallyDrop::drop(&mut guard.on_drop) };
        inner
    }
}

impl<T, F> Deref for DropGuard<T, F>
where F: FnOnce(T)
{
    type Target = T;

    #[inline]
    fn deref(&self) -> &T {
        &self.inner
    }
}

impl<T, F> DerefMut for DropGuard<T, F>
where F: FnOnce(T)
{
    #[inline]
    fn deref_mut(&mut self) -> &mut T {
        &mut self.inner
    }
}

impl<T, F> Drop for DropGuard<T, F>
where F: FnOnce(T)
{
    #[inline]
    fn drop(&mut self) {
        // SAFETY: `drop` runs at most once, and `dismiss` prevents it from running at all,
        // so the fields have not been taken yet.
        let inner: T = unsafe { ManuallyDrop::take(&mut self.inner) };
        let on_drop: F = unsafe { ManuallyDrop::take(&mut self.on_drop) };
        on_drop(inner);
    }
}

impl<T: Debug, F> Debug for DropGuard<T, F>
where F: FnOnce(T)
{
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        Debug::fmt(&**self, formatter)
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::DropGuard;

    #[test]
    fn test_drop_guard_runs_closure_on_drop() {
        let num_calls = Cell::new(0);
        {
            let _guard = DropGuard::new(5, |value| {
                assert_eq!(value, 5);
                num_calls.set(num_calls.get() + 1);
            });
            assert_eq!(num_calls.get(), 0);
        }
        assert_eq!(num_calls.get(), 1);
    }

    #[test]
    fn test_drop_guard_dismiss_skips_closure() {
        let num_calls = Cell::new(0);
        let guard = DropGuard::new(String::from("hello"), |_| {
            num_calls.set(num_calls.get() + 1)
        });
        let value: String = DropGuard::dismiss(guard);
        assert_eq!(value, "hello");
        assert_eq!(num_calls.get(), 0);
    }

    #[test]
    fn test_drop_guard_deref_mut() {
        let mut buffer: Vec<u8> = vec![1, 2];
        {
            let mut guard = DropGuard::new(&mut buffer, |buffer| buffer.truncate(2));
            guard.push(3);
            assert_eq!(&guard[..], &[1, 2, 3]);
        }
        assert_eq!(buffer, [1, 2]);
    }

    #[test]
    fn test_drop_guard_runs_closure_on_panic() {
        let num_calls = Cell::new(0);
        let panic_result = catch_unwind(AssertUnwindSafe(|| {
            let _guard = DropGuard::new((), |()| num_calls.set(num_calls.get() + 1));
            panic!("test panic");
        }));
        assert!(panic_result.is_err());
        assert_eq!(num_calls.get(), 1);
    }
}
