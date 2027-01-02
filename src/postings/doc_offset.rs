//! Adds a constant to a run of doc ids.
//!
//! Used by the merge fast path: when a source segment is stacked into the merged segment
//! without deletes, its doc ids map to the merged doc ids by a plain offset
//! (`new = old + base`), so a whole decoded block can be remapped at once.
//!
//! The loop is portable and the compiler vectorizes it with the target's baseline SIMD
//! (SSE2 on x86_64, NEON on aarch64), so it needs neither runtime CPU detection nor
//! `unsafe`. An explicit AVX2 kernel behind `is_x86_feature_detected!` was measured
//! slower than this loop on 128-doc blocks and is not used.

use crate::DocId;

/// Writes `src[i].wrapping_add(offset)` into `dst[i]` for every `i`.
///
/// # Panics
///
/// Panics if `dst` and `src` do not have the same length.
#[inline]
pub(crate) fn add_offset(dst: &mut [DocId], src: &[DocId], offset: DocId) {
    assert_eq!(dst.len(), src.len());
    for (d, &s) in dst.iter_mut().zip(src) {
        *d = s.wrapping_add(offset);
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn check(src: &[DocId], offset: DocId) {
        let expected: Vec<DocId> = src.iter().map(|&s| s.wrapping_add(offset)).collect();
        let mut dst = vec![0xDEAD_BEEF; src.len()];
        add_offset(&mut dst, src, offset);
        assert_eq!(dst, expected);
    }

    #[test]
    fn edge_cases() {
        check(&[], 0);
        check(&[], u32::MAX);
        check(&[0], 0);
        check(&[u32::MAX], 1);
        check(&[u32::MAX - 1], 1);
        for len in [
            1, 3, 4, 5, 7, 8, 9, 15, 16, 17, 127, 128, 129, 255, 256, 257,
        ] {
            let src: Vec<DocId> = (0..len as u32).collect();
            check(&src, 0);
            check(&src, 1);
            check(&src, u32::MAX);
            check(&src, i32::MAX as u32);
            let src: Vec<DocId> = (0..len as u32).map(|i| u32::MAX - i).collect();
            check(&src, 12345);
        }
    }

    #[test]
    #[should_panic]
    fn length_mismatch_panics() {
        let mut dst = [0u32; 3];
        add_offset(&mut dst, &[1, 2], 1);
    }

    proptest! {
        #[test]
        fn add_offset_matches_reference(
            src in proptest::collection::vec(any::<u32>(), 0..300),
            offset in prop_oneof![Just(0u32), Just(u32::MAX), any::<u32>()],
        ) {
            check(&src, offset);
        }
    }
}
