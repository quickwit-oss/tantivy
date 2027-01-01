/// A buffer reused to avoid allocations, which is cleared when it is borrowed, so that the data of
/// its previous use is not exposed.
#[derive(Clone, Debug, Default)]
pub struct ClearOnBorrow<T>(Vec<T>);

impl<T> ClearOnBorrow<T> {
    /// Clears the buffer and returns it.
    #[inline]
    pub fn borrow_cleared(&mut self) -> &mut Vec<T> {
        self.0.clear();
        &mut self.0
    }
}

impl<T: Clone + Default> ClearOnBorrow<T> {
    /// Returns the buffer with `len` items, without clearing it: the items are unspecified, and the
    /// caller must overwrite all of them.
    ///
    /// Clearing the buffer means filling it with zeros again for each block, just before
    /// overwriting them. This makes simple aggregations on full columns up to 20% slower.
    #[inline]
    pub(super) fn borrow_uncleared(&mut self, len: usize) -> &mut Vec<T> {
        // Blocks usually have the same length.
        if self.0.len() != len {
            self.0.resize(len, T::default());
        }
        &mut self.0
    }
}
