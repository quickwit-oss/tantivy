use std::io;
use std::ops::{Range, RangeInclusive};

use bitpacking::{BitPacker as ExternalBitPackerTrait, BitPacker1x};

pub struct BitPacker {
    mini_buffer: u64,
    mini_buffer_written: usize,
}

impl Default for BitPacker {
    fn default() -> Self {
        BitPacker::new()
    }
}
impl BitPacker {
    pub fn new() -> BitPacker {
        BitPacker {
            mini_buffer: 0u64,
            mini_buffer_written: 0,
        }
    }

    #[inline]
    pub fn write<TWrite: io::Write + ?Sized>(
        &mut self,
        val: u64,
        num_bits: u8,
        output: &mut TWrite,
    ) -> io::Result<()> {
        let num_bits = num_bits as usize;
        let written = self.mini_buffer_written;
        self.mini_buffer |= val.wrapping_shl(written as u32);
        let new_written = written + num_bits;
        if new_written < 64 {
            self.mini_buffer_written = new_written;
            return Ok(());
        }
        output.write_all(&self.mini_buffer.to_le_bytes())?;
        if new_written == 64 {
            self.mini_buffer = 0;
            self.mini_buffer_written = 0;
        } else {
            self.mini_buffer = val.wrapping_shr((64 - written) as u32);
            self.mini_buffer_written = new_written - 64;
        }
        Ok(())
    }

    pub fn flush<TWrite: io::Write + ?Sized>(&mut self, output: &mut TWrite) -> io::Result<()> {
        if self.mini_buffer_written > 0 {
            let num_bytes = self.mini_buffer_written.div_ceil(8);
            let bytes = self.mini_buffer.to_le_bytes();
            output.write_all(&bytes[..num_bytes])?;
            self.mini_buffer_written = 0;
            self.mini_buffer = 0;
        }
        Ok(())
    }

    pub fn close<TWrite: io::Write + ?Sized>(&mut self, output: &mut TWrite) -> io::Result<()> {
        self.flush(output)?;
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Copy)]
pub struct BitUnpacker {
    num_bits: usize,
    mask: u64,
}

impl BitUnpacker {
    /// Creates a bit unpacker, that assumes the same bitwidth for all values.
    ///
    /// The bitunpacker works by doing an unaligned read of 8 bytes.
    /// For this reason, values of `num_bits` between
    /// [57..63] are forbidden.
    #[inline]
    pub fn new(num_bits: u8) -> BitUnpacker {
        assert!(num_bits <= 7 * 8 || num_bits == 64);
        let mask: u64 = if num_bits == 64 {
            !0u64
        } else {
            (1u64 << num_bits) - 1u64
        };
        BitUnpacker {
            num_bits: usize::from(num_bits),
            mask,
        }
    }

    #[inline]
    pub fn bit_width(&self) -> u8 {
        self.num_bits as u8
    }

    #[inline]
    pub fn get(&self, idx: u32, data: &[u8]) -> u64 {
        let addr_in_bits = idx as usize * self.num_bits;
        let addr = addr_in_bits >> 3;
        if let Some(bytes) = data.get(addr..addr + 8) {
            let bit_shift = addr_in_bits & 7;
            let bytes: [u8; 8] = bytes.try_into().unwrap();
            let val_unshifted_unmasked: u64 = u64::from_le_bytes(bytes);
            let val_shifted = val_unshifted_unmasked >> bit_shift;
            return val_shifted & self.mask;
        }
        if self.num_bits == 0 {
            return 0;
        }
        let bit_shift = addr_in_bits & 7;
        Self::get_slow_path(self.mask, addr, bit_shift as u32, data)
    }

    #[cold]
    #[inline(never)]
    fn get_pair_slow_path(&self, idx: u32, data: &[u8]) -> (u64, u64) {
        (self.get(idx, data), self.get(idx + 1, data))
    }

    /// Reads two consecutive bit-packed values at `idx` and `idx + 1`.
    #[inline(always)]
    pub fn get_pair(&self, idx: u32, data: &[u8]) -> (u64, u64) {
        let addr_in_bits = idx as usize * self.num_bits;
        let addr = addr_in_bits >> 3;
        // Two consecutive values fit in a single 8-byte load when `num_bits <= 28`
        // (`7 + 2 * 28 = 63 <= 64` bits).
        if self.num_bits <= 28
            && let Some(bytes) = data.get(addr..addr + 8)
        {
            let bit_shift = addr_in_bits & 7;
            let bytes: [u8; 8] = bytes.try_into().unwrap();
            let shifted = u64::from_le_bytes(bytes) >> bit_shift;
            let first = shifted & self.mask;
            let second = (shifted >> self.num_bits) & self.mask;
            return (first, second);
        }
        self.get_pair_slow_path(idx, data)
    }

    /// Decodes consecutive values into `output`.
    ///
    /// Panics if the requested bits are outside `data`.
    #[inline(always)]
    pub fn get_range(&self, start_idx: u32, data: &[u8], output: &mut [u64]) {
        if output.is_empty() {
            return;
        }
        let num_bits = self.num_bits;
        if num_bits == 0 {
            output.fill(0);
            return;
        }
        // The bound computations are done in u64, so they cannot overflow on 32-bit targets:
        // `(u32::MAX + output.len()) * 64` fits in a u64. On 64-bit targets, this is the same
        // code as with usize.
        let end_bit: u64 = (start_idx as u64 + output.len() as u64) * num_bits as u64;
        debug_assert!(
            end_bit.div_ceil(8) <= data.len() as u64,
            "Requested range is out of bounds"
        );

        // Route byte-aligned widths (8, 16, 32, 48, 64) to a dedicated out-of-line helper so they
        // auto-vectorize cleanly (even for fixed-size 64-element buffers) without bloating callers.
        const FAST_BIT_WIDTHS: u64 =
            (1u64 << 7) | (1u64 << 15) | (1u64 << 31) | (1u64 << 47) | (1u64 << 63);
        if (FAST_BIT_WIDTHS >> (num_bits - 1)) & 1 != 0 {
            Self::get_range_fast_path(num_bits, start_idx, data, output);
            return;
        }

        let mask = self.mask;
        let start_idx = start_idx as usize;

        // Fall back for ranges overlapping the end, where an eight-byte load would be partial.
        let last_bit_addr: u64 = (start_idx as u64 + output.len() as u64 - 1) * num_bits as u64;
        if (last_bit_addr >> 3) + 8 > data.len() as u64 {
            for (offset, out) in output.iter_mut().enumerate() {
                *out = self.get((start_idx + offset) as u32, data);
            }
            return;
        }

        /// # Safety
        /// Eight bytes starting at `bit_addr >> 3` must fit in `data`.
        #[inline(always)]
        unsafe fn load(data: &[u8], bit_addr: usize) -> u64 {
            // SAFETY: the caller guarantees that this load fits in `data`.
            let packed = unsafe {
                data.as_ptr()
                    .add(bit_addr >> 3)
                    .cast::<u64>()
                    .read_unaligned()
            };
            u64::from_le(packed) >> (bit_addr & 7)
        }

        let mut bit_addr = start_idx * num_bits;
        if num_bits <= 8 {
            const VALUES_PER_CHUNK: usize = 8;
            let (chunks, remainder) = output.as_chunks_mut::<VALUES_PER_CHUNK>();
            for chunk in chunks {
                // SAFETY: the range-end check above guarantees that this load fits in `data`.
                let packed = unsafe { load(data, bit_addr) };
                for (i, out) in chunk.iter_mut().enumerate() {
                    *out = (packed >> (i * num_bits)) & mask;
                }
                bit_addr += VALUES_PER_CHUNK * num_bits;
            }
            for out in remainder {
                // SAFETY: the range-end check above guarantees that this load fits in `data`.
                *out = unsafe { load(data, bit_addr) } & mask;
                bit_addr += num_bits;
            }
        } else if num_bits <= 14 {
            const VALUES_PER_CHUNK: usize = 4;
            let (chunks, remainder) = output.as_chunks_mut::<VALUES_PER_CHUNK>();
            for chunk in chunks {
                // SAFETY: the range-end check above guarantees that this load fits in `data`.
                let packed = unsafe { load(data, bit_addr) };
                for (i, out) in chunk.iter_mut().enumerate() {
                    *out = (packed >> (i * num_bits)) & mask;
                }
                bit_addr += VALUES_PER_CHUNK * num_bits;
            }
            for out in remainder {
                // SAFETY: the range-end check above guarantees that this load fits in `data`.
                *out = unsafe { load(data, bit_addr) } & mask;
                bit_addr += num_bits;
            }
        } else if num_bits <= 28 {
            const VALUES_PER_CHUNK: usize = 2;
            let (chunks, remainder) = output.as_chunks_mut::<VALUES_PER_CHUNK>();
            for chunk in chunks {
                // SAFETY: the range-end check above guarantees that this load fits in `data`.
                let packed = unsafe { load(data, bit_addr) };
                chunk[0] = packed & mask;
                chunk[1] = (packed >> num_bits) & mask;
                bit_addr += VALUES_PER_CHUNK * num_bits;
            }
            for out in remainder {
                // SAFETY: the range-end check above guarantees that this load fits in `data`.
                *out = unsafe { load(data, bit_addr) } & mask;
                bit_addr += num_bits;
            }
        } else {
            for out in output {
                // SAFETY: the range-end check above guarantees that this load fits in `data`.
                *out = unsafe { load(data, bit_addr) } & mask;
                bit_addr += num_bits;
            }
        }
    }

    #[inline(never)]
    fn get_range_fast_path(num_bits: usize, start_idx: u32, data: &[u8], output: &mut [u64]) {
        let start_idx_usize = start_idx as usize;
        match num_bits {
            8 => {
                let src = &data[start_idx_usize..start_idx_usize + output.len()];
                for (out, &b) in output.iter_mut().zip(src) {
                    *out = u64::from(b);
                }
            }
            16 => {
                let src = &data[start_idx_usize * 2..(start_idx_usize + output.len()) * 2];
                let (pairs, _) = src.as_chunks::<2>();
                for (out, &bytes) in output.iter_mut().zip(pairs) {
                    *out = u64::from(u16::from_le_bytes(bytes));
                }
            }
            32 => {
                let src = &data[start_idx_usize * 4..(start_idx_usize + output.len()) * 4];
                let (quads, _) = src.as_chunks::<4>();
                for (out, &bytes) in output.iter_mut().zip(quads) {
                    *out = u64::from(u32::from_le_bytes(bytes));
                }
            }
            48 => {
                let src = &data[start_idx_usize * 6..(start_idx_usize + output.len()) * 6];
                let (out_chunks, out_rem) = output.as_chunks_mut::<4>();
                let (src_chunks, src_rem) = src.as_chunks::<24>();
                const MASK48: u64 = (1u64 << 48) - 1;
                for (out, chunk) in out_chunks.iter_mut().zip(src_chunks) {
                    let w0 = u64::from_le_bytes(chunk[0..8].try_into().unwrap());
                    let w1 = u64::from_le_bytes(chunk[8..16].try_into().unwrap());
                    let w2 = u64::from_le_bytes(chunk[16..24].try_into().unwrap());
                    out[0] = w0 & MASK48;
                    out[1] = (w0 >> 48) | ((w1 & 0xFFFF_FFFF) << 16);
                    out[2] = (w1 >> 32) | ((w2 & 0xFFFF) << 32);
                    out[3] = w2 >> 16;
                }
                let (rem_sixes, _) = src_rem.as_chunks::<6>();
                for (out, &bytes) in out_rem.iter_mut().zip(rem_sixes) {
                    *out = u64::from_le_bytes([
                        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], 0, 0,
                    ]);
                }
            }
            64 => {
                let src = &data[start_idx_usize * 8..(start_idx_usize + output.len()) * 8];
                let (octs, _) = src.as_chunks::<8>();
                for (out, &bytes) in output.iter_mut().zip(octs) {
                    *out = u64::from_le_bytes(bytes);
                }
            }
            _ => unreachable!(),
        }
    }

    // Pass the mask by value so specialized callers don't need to materialize a
    // temporary BitUnpacker on the stack just to pass &self to this non-inlined helper.
    #[cold]
    #[inline(never)]
    fn get_slow_path(mask: u64, addr: usize, bit_shift: u32, data: &[u8]) -> u64 {
        let mut bytes: [u8; 8] = [0u8; 8];
        let available_bytes = data.len() - addr;
        // This function is meant to only be called if we did not have 8 bytes to load.
        debug_assert!(available_bytes < 8);
        bytes[..available_bytes].copy_from_slice(&data[addr..]);
        let val_unshifted_unmasked: u64 = u64::from_le_bytes(bytes);
        let val_shifted = val_unshifted_unmasked >> bit_shift;
        val_shifted & mask
    }

    // Decodes the range of bitpacked `u32` values with idx
    // in [start_idx, start_idx + output.len()).
    //
    // #Panics
    //
    // This methods panics if `num_bits` is > 32.
    fn get_batch_u32s(&self, start_idx: u32, data: &[u8], output: &mut [u32]) {
        assert!(
            self.bit_width() <= 32,
            "Bitwidth must be <= 32 to use this method."
        );

        let num_bits = self.num_bits;
        let end_idx: u32 = start_idx + output.len() as u32;

        // We use `usize` here to avoid overflow issues.
        let end_bit_read = (end_idx as usize) * num_bits;
        let end_byte_read = end_bit_read.div_ceil(8);
        assert!(
            end_byte_read <= data.len(),
            "Requested index is out of bounds."
        );

        if num_bits == 0 {
            output.fill(0);
            return;
        }

        // Simple slow implementation of get_batch_u32s, to deal with our ramps.
        let get_batch_ramp = |start_idx: u32, output: &mut [u32]| {
            for (out, idx) in output.iter_mut().zip(start_idx..) {
                *out = self.get(idx, data) as u32;
            }
        };

        // We use an unrolled routine to decode 32 values at once.
        // We therefore decompose our range of values to decode into three ranges:
        // - Entrance ramp: [start_idx, fast_track_start) (up to 7 values)
        // - Highway: [fast_track_start, fast_track_end) (a length multiple of 32s)
        // - Exit ramp: [fast_track_end, start_idx + output.len()) (up to 31 values)

        // We want the start of the fast track to align with bytes.
        // A sufficient condition is to start with an idx that is a multiple of 8,
        // so highway start is the closest multiple of 8 that is >= start_idx.
        let entrance_ramp_len: u32 = start_idx.wrapping_neg() & 7;

        let highway_start: u32 = start_idx + entrance_ramp_len;

        if highway_start + (BitPacker1x::BLOCK_LEN as u32) > end_idx {
            // We don't have enough values to have even a single block of highway.
            // Let's just supply the values the simple way.
            get_batch_ramp(start_idx, output);
            return;
        }

        let num_blocks: usize = (end_idx - highway_start) as usize / BitPacker1x::BLOCK_LEN;

        // Entrance ramp
        if entrance_ramp_len > 0 {
            get_batch_ramp(start_idx, &mut output[..entrance_ramp_len as usize]);
        }

        // Highway
        let mut offset = (highway_start as usize * num_bits) / 8;
        let mut output_cursor = entrance_ramp_len as usize;
        for _ in 0..num_blocks {
            offset += BitPacker1x.decompress(
                &data[offset..],
                &mut output[output_cursor..],
                self.bit_width(),
            );
            output_cursor += 32;
        }

        // Exit ramp
        if output_cursor < output.len() {
            let highway_end: u32 = highway_start + (num_blocks * BitPacker1x::BLOCK_LEN) as u32;
            get_batch_ramp(highway_end, &mut output[output_cursor..]);
        }
    }

    pub fn get_ids_for_value_range(
        &self,
        range: RangeInclusive<u64>,
        id_range: Range<u32>,
        data: &[u8],
        positions: &mut Vec<u32>,
    ) {
        if id_range.is_empty() || range.is_empty() || *range.start() > self.mask {
            positions.clear();
            return;
        }
        if *range.start() == 0 && *range.end() >= self.mask {
            positions.clear();
            positions.extend(id_range);
            return;
        }
        if self.bit_width() > 32 {
            self.get_ids_for_value_range_slow(range, id_range, data, positions)
        } else {
            let range_u32 = (*range.start() as u32)..=(*range.end()).min(u32::MAX as u64) as u32;
            self.get_ids_for_value_range_fast(range_u32, id_range, data, positions)
        }
    }

    fn get_ids_for_value_range_slow(
        &self,
        range: RangeInclusive<u64>,
        id_range: Range<u32>,
        data: &[u8],
        positions: &mut Vec<u32>,
    ) {
        positions.clear();
        const CHUNK_LEN: usize = 128;
        let mut buf = [0u64; CHUNK_LEN];
        let mut cursor = id_range.start;
        let end = id_range.end;
        while cursor < end {
            let chunk_len = ((end - cursor) as usize).min(CHUNK_LEN);
            let slice = &mut buf[..chunk_len];
            self.get_range(cursor, data, slice);
            for (offset, &val) in slice.iter().enumerate() {
                if range.contains(&val) {
                    positions.push(cursor + offset as u32);
                }
            }
            cursor += chunk_len as u32;
        }
    }

    fn get_ids_for_value_range_fast(
        &self,
        value_range: RangeInclusive<u32>,
        id_range: Range<u32>,
        data: &[u8],
        positions: &mut Vec<u32>,
    ) {
        positions.resize(id_range.len(), 0u32);
        self.get_batch_u32s(id_range.start, data, positions);
        crate::filter_vec::filter_vec_in_place(value_range, id_range.start, positions)
    }
}

#[cfg(test)]
mod test {
    use super::{BitPacker, BitUnpacker};

    fn create_bitpacker(len: usize, num_bits: u8) -> (BitUnpacker, Vec<u64>, Vec<u8>) {
        let mut data = Vec::new();
        let mut bitpacker = BitPacker::new();
        let max_val: u64 = (1u64 << num_bits as u64) - 1u64;
        let vals: Vec<u64> = (0u64..len as u64)
            .map(|i| if max_val == 0 { 0 } else { i % max_val })
            .collect();
        for &val in &vals {
            bitpacker.write(val, num_bits, &mut data).unwrap();
        }
        bitpacker.close(&mut data).unwrap();
        assert_eq!(data.len(), ((num_bits as usize) * len).div_ceil(8));
        let bitunpacker = BitUnpacker::new(num_bits);
        (bitunpacker, vals, data)
    }

    fn test_bitpacker_util(len: usize, num_bits: u8) {
        let (bitunpacker, vals, data) = create_bitpacker(len, num_bits);
        for (i, val) in vals.iter().enumerate() {
            assert_eq!(bitunpacker.get(i as u32, &data), *val);
        }
    }

    #[test]
    fn test_bitpacker() {
        test_bitpacker_util(10, 3);
        test_bitpacker_util(10, 0);
        test_bitpacker_util(10, 1);
        test_bitpacker_util(6, 14);
        test_bitpacker_util(1000, 14);
    }

    use proptest::prelude::*;

    fn num_bits_strategy() -> impl Strategy<Value = u8> {
        prop_oneof!(Just(0), Just(1), 2u8..56u8, Just(56), Just(64),)
    }

    fn vals_strategy() -> impl Strategy<Value = (u8, Vec<u64>)> {
        (num_bits_strategy(), 0usize..100usize).prop_flat_map(|(num_bits, len)| {
            let max_val = if num_bits == 64 {
                u64::MAX
            } else {
                (1u64 << num_bits as u32) - 1
            };
            let vals = proptest::collection::vec(0..=max_val, len);
            vals.prop_map(move |vals| (num_bits, vals))
        })
    }

    fn test_bitpacker_aux(num_bits: u8, vals: &[u64]) {
        let mut buffer: Vec<u8> = Vec::new();
        let mut bitpacker = BitPacker::new();
        for &val in vals {
            bitpacker.write(val, num_bits, &mut buffer).unwrap();
        }
        bitpacker.flush(&mut buffer).unwrap();
        assert_eq!(buffer.len(), (vals.len() * num_bits as usize).div_ceil(8));
        let bitunpacker = BitUnpacker::new(num_bits);
        let max_val = if num_bits == 64 {
            u64::MAX
        } else {
            (1u64 << num_bits) - 1
        };
        for (i, val) in vals.iter().copied().enumerate() {
            assert!(val <= max_val);
            assert_eq!(bitunpacker.get(i as u32, &buffer), val);
        }
        for start in 0..=vals.len() {
            let remaining = vals.len() - start;
            for len in [0, remaining.min(1), remaining / 2, remaining] {
                let mut output = vec![u64::MAX; len];
                bitunpacker.get_range(start as u32, &buffer, &mut output);
                assert_eq!(output, vals[start..start + len]);
            }
        }
    }

    #[test]
    fn test_get_range_all_bit_widths() {
        for num_bits in (0..=56).chain(std::iter::once(64)) {
            let mask = u64::MAX.checked_shr(64 - num_bits as u32).unwrap_or(0);
            for len in [0, 1, 2, 7, 8, 9, 31, 32, 33, 63, 64, 65, 255, 256, 257] {
                let vals: Vec<u64> = (0..len)
                    .map(|i| (i as u64).wrapping_mul(0x9e3779b97f4a7c15) & mask)
                    .collect();
                test_bitpacker_aux(num_bits, &vals);
            }
        }
    }

    #[test]
    #[should_panic(expected = "Requested range is out of bounds")]
    fn test_get_range_out_of_bounds() {
        BitUnpacker::new(3).get_range(2, &[0], &mut [0]);
    }

    proptest::proptest! {
        #[test]
        fn test_bitpacker_proptest((num_bits, vals) in vals_strategy()) {
            test_bitpacker_aux(num_bits, &vals);
        }
    }

    #[test]
    #[should_panic]
    fn test_get_batch_panics_over_32_bits() {
        let bitunpacker = BitUnpacker::new(33);
        let mut output: [u32; 1] = [0u32];
        bitunpacker.get_batch_u32s(0, &[0, 0, 0, 0, 0, 0, 0, 0], &mut output[..]);
    }

    #[test]
    fn test_get_batch_limit() {
        let bitunpacker = BitUnpacker::new(1);
        let mut output: [u32; 3] = [0u32, 0u32, 0u32];
        bitunpacker.get_batch_u32s(8 * 4 - 3, &[0u8, 0u8, 0u8, 0u8], &mut output[..]);
    }

    #[test]
    #[should_panic]
    fn test_get_batch_panics_when_off_scope() {
        let bitunpacker = BitUnpacker::new(1);
        let mut output: [u32; 3] = [0u32, 0u32, 0u32];
        // We are missing exactly one bit.
        bitunpacker.get_batch_u32s(8 * 4 - 2, &[0u8, 0u8, 0u8, 0u8], &mut output[..]);
    }

    proptest::proptest! {
        #[test]
        fn test_get_batch_u32s_proptest(num_bits in 0u8..=32u8) {
            let mask =
                if num_bits == 32u8 {
                    u32::MAX
                } else {
                    (1u32 << num_bits) - 1
                };
            let mut buffer: Vec<u8> = Vec::new();
            let mut bitpacker = BitPacker::new();
            for val in 0..100 {
                bitpacker.write(val & mask as u64, num_bits, &mut buffer).unwrap();
            }
            bitpacker.flush(&mut buffer).unwrap();
            let bitunpacker = BitUnpacker::new(num_bits);
            let mut output: Vec<u32> = Vec::new();
            for len in [0, 1, 2, 32, 33, 34, 64] {
                for start_idx in 0u32..32u32 {
                    output.resize(len, 0);
                    bitunpacker.get_batch_u32s(start_idx, &buffer, &mut output);
                    for (i, output_byte) in output.iter().enumerate() {
                        let expected = (start_idx + i as u32) & mask;
                        assert_eq!(*output_byte, expected);
                    }
                }
            }
        }
    }

    #[test]
    fn test_get_pair_all_bit_widths() {
        for num_bits in (0u8..=56).chain(std::iter::once(64)) {
            let mask: u64 = if num_bits == 64 {
                u64::MAX
            } else {
                (1u64 << num_bits) - 1
            };
            for len in [2usize, 3, 7, 8, 9, 32, 65] {
                let vals: Vec<u64> = (0..len)
                    .map(|i| (i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) & mask)
                    .collect();
                let mut buffer: Vec<u8> = Vec::new();
                let mut bitpacker = BitPacker::new();
                for &val in &vals {
                    bitpacker.write(val, num_bits, &mut buffer).unwrap();
                }
                bitpacker.close(&mut buffer).unwrap();
                let bitunpacker = BitUnpacker::new(num_bits);
                for i in 0..len - 1 {
                    assert_eq!(
                        bitunpacker.get_pair(i as u32, &buffer),
                        (vals[i], vals[i + 1]),
                        "mismatch for num_bits={num_bits}, len={len}, i={i}"
                    );
                }
            }
        }
    }

    proptest::proptest! {
        #[test]
        fn test_get_ids_for_value_range_proptest(
            (num_bits, vals) in vals_strategy(),
            start_frac in 0u32..=100,
            end_frac in 0u32..=100,
            lo_raw in proptest::prelude::any::<u64>(),
            hi_raw in proptest::prelude::any::<u64>(),
        ) {
            let mut buffer: Vec<u8> = Vec::new();
            let mut bitpacker = BitPacker::new();
            for &val in &vals {
                bitpacker.write(val, num_bits, &mut buffer).unwrap();
            }
            bitpacker.close(&mut buffer).unwrap();
            let bitunpacker = BitUnpacker::new(num_bits);

            let max_val = if num_bits == 64 {
                u64::MAX
            } else {
                (1u64 << num_bits) - 1
            };
            let lo = lo_raw & max_val;
            let hi = hi_raw & max_val;
            let val_range = lo..=hi;

            let n = vals.len() as u32;
            let a = (start_frac as usize * vals.len() / 100) as u32;
            let b = (end_frac as usize * vals.len() / 100) as u32;
            let id_range = a.min(b)..a.max(b).min(n);

            // Pre-fill `positions` with garbage to verify `get_ids_for_value_range` clears it.
            let mut positions = vec![999_999u32, 888_888u32];
            bitunpacker.get_ids_for_value_range(val_range.clone(), id_range.clone(), &buffer, &mut positions);

            let expected: Vec<u32> = id_range
                .filter(|&id| val_range.contains(&vals[id as usize]))
                .collect();
            proptest::prop_assert_eq!(positions, expected);
        }
    }

    #[test]
    fn test_bitpacker_mixed_bit_widths_and_u64_max() {
        let items: &[(u64, u8)] = &[
            (0, 0),
            (1, 1),
            (u64::MAX, 64),
            (0x7F, 7),
            ((1u64 << 56) - 1, 56),
            (0, 0),
            (u64::MAX, 64),
            (0xDEAD_BEEF, 32),
            (0x1FFF, 13),
            (0, 64),
            (1, 1),
            (0xFFFF_FFFF_FFFF, 48),
        ];
        let mut buf = Vec::new();
        let mut packer = BitPacker::new();
        let mut total_bits = 0usize;
        for &(val, bits) in items {
            packer.write(val, bits, &mut buf).unwrap();
            total_bits += bits as usize;
        }
        packer.close(&mut buf).unwrap();
        assert_eq!(buf.len(), total_bits.div_ceil(8));

        // Verify bit-by-bit against reference extraction.
        let mut bit_pos = 0usize;
        for &(expected, bits) in items {
            let mut actual = 0u64;
            for b in 0..bits as usize {
                let byte = buf[(bit_pos + b) >> 3];
                let bit = (byte >> ((bit_pos + b) & 7)) & 1;
                actual |= (bit as u64) << b;
            }
            assert_eq!(
                actual, expected,
                "mismatch at bit_pos={bit_pos}, bits={bits}"
            );
            bit_pos += bits as usize;
        }
    }

    #[test]
    fn test_get_pair_and_get_range_boundaries_and_u64_max() {
        for num_bits in (0u8..=56).chain(std::iter::once(64)) {
            let mask: u64 = if num_bits == 64 {
                u64::MAX
            } else {
                (1u64 << num_bits) - 1
            };
            // Cover 0..=16, word/block boundaries, and large ranges.
            for len in [
                0usize, 1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 31, 32, 33, 63, 64, 65, 127, 128, 129,
            ] {
                let vals: Vec<u64> = (0..len)
                    .map(|i| match i % 4 {
                        0 => 0,
                        1 => mask,
                        2 => mask >> 1,
                        _ => ((i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)) & mask,
                    })
                    .collect();
                let mut buffer = Vec::new();
                let mut packer = BitPacker::new();
                for &v in &vals {
                    packer.write(v, num_bits, &mut buffer).unwrap();
                }
                packer.close(&mut buffer).unwrap();
                let unpacker = BitUnpacker::new(num_bits);

                for (i, &v) in vals.iter().enumerate() {
                    assert_eq!(unpacker.get(i as u32, &buffer), v);
                }
                if len >= 2 {
                    for i in [0, 1, len - 2] {
                        if i + 1 < len {
                            assert_eq!(
                                unpacker.get_pair(i as u32, &buffer),
                                (vals[i], vals[i + 1]),
                                "get_pair mismatch num_bits={num_bits} len={len} i={i}"
                            );
                        }
                    }
                }
                for start in [0, 1, 7, 8, 9, 31, 32, 33] {
                    if start <= len {
                        let rem = len - start;
                        let mut out = vec![u64::MAX; rem];
                        unpacker.get_range(start as u32, &buffer, &mut out);
                        assert_eq!(
                            out,
                            vals[start..],
                            "get_range mismatch num_bits={num_bits} len={len} start={start}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn test_get_ids_for_value_range_edge_cases_and_large() {
        for num_bits in [0u8, 1, 5, 8, 10, 16, 24, 32, 48, 56, 64] {
            let mask: u64 = if num_bits == 64 {
                u64::MAX
            } else {
                (1u64 << num_bits) - 1
            };
            let len = 5_003usize;
            let vals: Vec<u64> = (0..len)
                .map(|i| match i % 11 {
                    0 => 0,
                    1 => mask,
                    _ => ((i as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)) & mask,
                })
                .collect();
            let mut buffer = Vec::new();
            let mut packer = BitPacker::new();
            for &v in &vals {
                packer.write(v, num_bits, &mut buffer).unwrap();
            }
            packer.close(&mut buffer).unwrap();
            let unpacker = BitUnpacker::new(num_bits);

            #[allow(clippy::reversed_empty_ranges)]
            let ranges: Vec<std::ops::RangeInclusive<u64>> = vec![
                0..=0,
                0..=mask,
                0..=u64::MAX,
                mask..=mask,
                (mask / 4)..=((mask / 4) * 3),
                10..=5, // reversed empty range
                mask.saturating_add(1)..=u64::MAX,
            ];
            let id_ranges = [
                0u32..0u32,
                0..1,
                1..len as u32,
                7..(len as u32 - 3),
                0..len as u32,
                63..131,
            ];

            for val_range in &ranges {
                for id_range in &id_ranges {
                    let mut positions = vec![123_456u32];
                    unpacker.get_ids_for_value_range(
                        val_range.clone(),
                        id_range.clone(),
                        &buffer,
                        &mut positions,
                    );
                    let expected: Vec<u32> = id_range
                        .clone()
                        .filter(|&id| val_range.contains(&vals[id as usize]))
                        .collect();
                    assert_eq!(
                        positions, expected,
                        "mismatch for num_bits={num_bits} val_range={val_range:?} \
                         id_range={id_range:?}"
                    );
                }
            }
        }
    }
}
