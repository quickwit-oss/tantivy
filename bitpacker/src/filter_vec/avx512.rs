//! AVX-512F in-place vector filtering using `vpcmpud` and `vpcompressd`.
//! <https://quickwit.io/blog/filtering%20a%20vector%20with%20simd%20instructions%20avx-2%20and%20avx-512>

use std::arch::x86_64::{
    __m512i, _mm512_add_epi32, _mm512_cmple_epu32_mask, _mm512_loadu_si512,
    _mm512_maskz_compress_epi32, _mm512_set1_epi32, _mm512_setr_epi32, _mm512_storeu_si512,
    _mm512_sub_epi32,
};
use std::ops::RangeInclusive;

const NUM_LANES: usize = 16;

/// # Safety
/// The caller must guarantee that the CPU supports `avx512f` and `popcnt`.
pub unsafe fn filter_vec_in_place(range: RangeInclusive<u32>, offset: u32, output: &mut Vec<u32>) {
    if range.is_empty() {
        output.clear();
        return;
    }
    let range_start = *range.start();
    let range_width = *range.end() - range_start;
    let num_words = output.len() / NUM_LANES;
    // SAFETY: Caller guarantees `avx512f` and `popcnt`; `output` holds at least `num_words *
    // NUM_LANES` items.
    let mut output_len = unsafe {
        filter_vec_avx512_aux(
            output.as_ptr(),
            range_start,
            range_width,
            output.as_mut_ptr(),
            offset,
            num_words,
        )
    };
    let remainder_start = num_words * NUM_LANES;
    for i in remainder_start..output.len() {
        let val = output[i];
        output[output_len] = offset.wrapping_add(i as u32);
        output_len += usize::from(val.wrapping_sub(range_start) <= range_width);
    }
    output.truncate(output_len);
}

#[target_feature(enable = "avx512f", enable = "popcnt")]
unsafe fn filter_vec_avx512_aux(
    mut input: *const u32,
    range_start: u32,
    range_width: u32,
    output: *mut u32,
    offset: u32,
    num_words: usize,
) -> usize {
    let mut output_tail = output;
    let v_start = _mm512_set1_epi32(range_start as i32);
    let v_width = _mm512_set1_epi32(range_width as i32);

    let mut ids_a: __m512i = _mm512_setr_epi32(
        offset as i32,
        offset.wrapping_add(1) as i32,
        offset.wrapping_add(2) as i32,
        offset.wrapping_add(3) as i32,
        offset.wrapping_add(4) as i32,
        offset.wrapping_add(5) as i32,
        offset.wrapping_add(6) as i32,
        offset.wrapping_add(7) as i32,
        offset.wrapping_add(8) as i32,
        offset.wrapping_add(9) as i32,
        offset.wrapping_add(10) as i32,
        offset.wrapping_add(11) as i32,
        offset.wrapping_add(12) as i32,
        offset.wrapping_add(13) as i32,
        offset.wrapping_add(14) as i32,
        offset.wrapping_add(15) as i32,
    );
    let step1 = _mm512_set1_epi32(NUM_LANES as i32);
    let step2 = _mm512_set1_epi32((2 * NUM_LANES) as i32);
    let mut ids_b = _mm512_add_epi32(ids_a, step1);

    let num_pairs = num_words / 2;
    for _ in 0..num_pairs {
        // SAFETY: `input` points to at least `2 * NUM_LANES` readable `u32` elements.
        // Both words are loaded into registers before either compacted store runs, and
        // `output_tail` advances by at most `NUM_LANES` per word read, so stores never
        // overwrite unread input elements or exceed the input buffer.
        unsafe {
            let word_a = _mm512_loadu_si512(input.cast());
            let word_b = _mm512_loadu_si512(input.add(NUM_LANES).cast());

            let mask_a = _mm512_cmple_epu32_mask(_mm512_sub_epi32(word_a, v_start), v_width);
            let mask_b = _mm512_cmple_epu32_mask(_mm512_sub_epi32(word_b, v_start), v_width);

            let comp_a = _mm512_maskz_compress_epi32(mask_a, ids_a);
            let comp_b = _mm512_maskz_compress_epi32(mask_b, ids_b);

            let added_a = mask_a.count_ones() as usize;
            let added_b = mask_b.count_ones() as usize;

            _mm512_storeu_si512(output_tail.cast(), comp_a);
            output_tail = output_tail.add(added_a);
            _mm512_storeu_si512(output_tail.cast(), comp_b);
            output_tail = output_tail.add(added_b);

            input = input.add(2 * NUM_LANES);
        }
        ids_a = _mm512_add_epi32(ids_a, step2);
        ids_b = _mm512_add_epi32(ids_b, step2);
    }

    if num_words % 2 == 1 {
        // SAFETY: `input` points to one remaining readable 16-element word and `output_tail <=
        // input`.
        unsafe {
            let word = _mm512_loadu_si512(input.cast());
            let mask = _mm512_cmple_epu32_mask(_mm512_sub_epi32(word, v_start), v_width);
            let comp = _mm512_maskz_compress_epi32(mask, ids_a);
            let added = mask.count_ones() as usize;
            _mm512_storeu_si512(output_tail.cast(), comp);
            output_tail = output_tail.add(added);
        }
    }

    // SAFETY: `output_tail` starts at `output` and only advances within the same allocation.
    unsafe { output_tail.offset_from(output) as usize }
}
