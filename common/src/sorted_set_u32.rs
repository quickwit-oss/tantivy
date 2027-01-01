use std::ops::Deref;

/// A strictly increasing (sorted, duplicate-free) slice of `u32`, typically doc ids.
///
/// See [`StrictlySortedU32Vec`] for the owned version.
#[derive(Clone, Copy, Debug)]
pub struct StrictlySortedU32Slice<'a>(&'a [u32]);

impl<'a> StrictlySortedU32Slice<'a> {
    /// Checks the order in `O(n)`. Returns `None` if `vals` is not strictly increasing.
    #[inline]
    pub fn try_new(vals: &'a [u32]) -> Option<StrictlySortedU32Slice<'a>> {
        if vals.is_sorted_by(|left, right| left < right) {
            Some(StrictlySortedU32Slice(vals))
        } else {
            None
        }
    }

    /// Precondition: `vals` is strictly increasing. Only checked in debug builds.
    #[inline]
    #[track_caller]
    pub fn assume_sorted(vals: &'a [u32]) -> StrictlySortedU32Slice<'a> {
        debug_assert!(
            vals.is_sorted_by(|left, right| left < right),
            "doc ids must be strictly increasing"
        );
        StrictlySortedU32Slice(vals)
    }

    /// Unlike `Deref`, the returned slice is not tied to the lifetime of `self`.
    #[inline]
    pub fn as_slice(self) -> &'a [u32] {
        self.0
    }
}

impl Deref for StrictlySortedU32Slice<'_> {
    type Target = [u32];
    #[inline]
    fn deref(&self) -> &[u32] {
        self.0
    }
}

impl<'a> IntoIterator for StrictlySortedU32Slice<'a> {
    type Item = &'a u32;
    type IntoIter = std::slice::Iter<'a, u32>;
    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        self.0.iter()
    }
}

/// A strictly increasing (sorted, duplicate-free) `Vec<u32>`, typically doc ids.
///
/// This is the owned version of [`StrictlySortedU32Slice`]. The values can be read as a slice, but
/// not modified in place, as this could break the order.
#[derive(Clone, Debug, Default)]
pub struct StrictlySortedU32Vec(Vec<u32>);

impl StrictlySortedU32Vec {
    #[inline]
    pub fn with_capacity(capacity: usize) -> StrictlySortedU32Vec {
        StrictlySortedU32Vec(Vec::with_capacity(capacity))
    }

    #[inline]
    fn value_can_be_pushed(&self, val: u32) -> bool {
        if let Some(&last_val) = self.0.last() {
            last_val < val
        } else {
            true
        }
    }

    /// Precondition: `val` is greater than the last value. Only checked in debug builds.
    #[inline]
    #[track_caller]
    pub fn push(&mut self, val: u32) {
        debug_assert!(
            self.value_can_be_pushed(val),
            "values must be strictly increasing"
        );
        self.0.push(val);
    }

    /// Precondition: the first value of `vals` is greater than the last value of `self`. Only
    /// checked in debug builds. The order within `vals` is guaranteed by its type.
    #[inline]
    #[track_caller]
    pub fn extend(&mut self, vals: StrictlySortedU32Slice<'_>) {
        debug_assert!(
            vals.first()
                .map(|val| self.value_can_be_pushed(*val))
                .unwrap_or(true),
            "values must be strictly increasing"
        );
        self.0.extend_from_slice(vals.as_slice());
    }

    #[inline]
    pub fn clear(&mut self) {
        self.0.clear();
    }

    #[inline]
    pub fn as_sorted_ref(&self) -> StrictlySortedU32Slice<'_> {
        StrictlySortedU32Slice(&self.0)
    }
}

impl Deref for StrictlySortedU32Vec {
    type Target = [u32];
    #[inline]
    fn deref(&self) -> &[u32] {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::{StrictlySortedU32Slice, StrictlySortedU32Vec};

    #[test]
    fn test_sorted_set_u32() {
        let mut vals = StrictlySortedU32Vec::with_capacity(4);
        vals.push(1);
        vals.extend(StrictlySortedU32Slice::try_new(&[3, 7]).unwrap());
        vals.extend(StrictlySortedU32Slice::try_new(&[]).unwrap());
        vals.push(8);
        assert_eq!(vals.as_sorted_ref().as_slice(), [1, 3, 7, 8]);
        vals.clear();
        assert!(vals.is_empty());
        // The order starts over after `clear`.
        vals.push(0);
        assert_eq!(&*vals, [0]);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "strictly increasing")]
    fn test_sorted_set_u32_push_panics_in_debug() {
        let mut vals = StrictlySortedU32Vec::default();
        vals.push(1);
        vals.push(1);
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "strictly increasing")]
    fn test_sorted_set_u32_extend_panics_in_debug() {
        let mut vals = StrictlySortedU32Vec::default();
        vals.push(3);
        vals.extend(StrictlySortedU32Slice::try_new(&[3, 4]).unwrap());
    }

    #[test]
    fn test_sorted_set_u32_try_new() {
        assert!(StrictlySortedU32Slice::try_new(&[]).is_some());
        assert_eq!(
            StrictlySortedU32Slice::try_new(&[1, 2, 5])
                .unwrap()
                .as_slice(),
            [1, 2, 5]
        );
        // Duplicates are rejected too.
        assert!(StrictlySortedU32Slice::try_new(&[1, 1, 2]).is_none());
        assert!(StrictlySortedU32Slice::try_new(&[2, 1]).is_none());
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "strictly increasing")]
    fn test_sorted_set_u32_assume_sorted_panics_in_debug() {
        StrictlySortedU32Slice::assume_sorted(&[0, 0, 2]);
    }
}
