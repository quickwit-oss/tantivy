//! `(min, max)` of a slice of `u64`.
//!
//! The kernel is one portable function written over fixed-width lane arrays, so that LLVM
//! vectorizes it with the target's baseline SIMD (SSE2 on x86_64, NEON on aarch64). It needs
//! neither runtime CPU detection nor `unsafe`.

/// Returns `(min, max)` of `vals`, or `None` if `vals` is empty.
#[inline]
pub(crate) fn min_max_u64(vals: &[u64]) -> Option<(u64, u64)> {
    if vals.is_empty() {
        return None;
    }
    Some(min_max_portable(vals))
}

/// The min/max kernel.
///
/// Returns `(u64::MAX, 0)` for an empty slice.
#[inline(always)]
pub(crate) fn min_max_portable(vals: &[u64]) -> (u64, u64) {
    const LANES: usize = 8;
    let (chunks, remainder) = vals.as_chunks::<LANES>();
    let mut mins = [u64::MAX; LANES];
    let mut maxs = [u64::MIN; LANES];
    for chunk in chunks {
        for lane in 0..LANES {
            mins[lane] = mins[lane].min(chunk[lane]);
            maxs[lane] = maxs[lane].max(chunk[lane]);
        }
    }
    let mut min = u64::MAX;
    let mut max = u64::MIN;
    for lane in 0..LANES {
        min = min.min(mins[lane]);
        max = max.max(maxs[lane]);
    }
    for &val in remainder {
        min = min.min(val);
        max = max.max(val);
    }
    (min, max)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn reference(vals: &[u64]) -> Option<(u64, u64)> {
        Some((*vals.iter().min()?, *vals.iter().max()?))
    }

    #[test]
    fn test_min_max_edges() {
        assert_eq!(min_max_u64(&[]), None);
        assert_eq!(min_max_u64(&[7]), Some((7, 7)));
        assert_eq!(min_max_u64(&[u64::MAX, 0]), Some((0, u64::MAX)));
        let mut vals = vec![5u64; 200];
        assert_eq!(min_max_u64(&vals), Some((5, 5)));
        vals[199] = u64::MAX;
        vals[3] = 1 << 63;
        assert_eq!(min_max_u64(&vals), Some((5, u64::MAX)));
        vals[100] = 0;
        assert_eq!(min_max_u64(&vals), Some((0, u64::MAX)));
    }

    proptest! {
        #[test]
        fn test_min_max_proptest(
            vals in proptest::collection::vec(
                prop_oneof![any::<u64>(), Just(0u64), Just(u64::MAX), Just(1u64 << 63)],
                0..300,
            )
        ) {
            prop_assert_eq!(min_max_u64(&vals), reference(&vals));
            prop_assert_eq!(min_max_portable(&vals), reference(&vals).unwrap_or((u64::MAX, 0)));
        }
    }
}
