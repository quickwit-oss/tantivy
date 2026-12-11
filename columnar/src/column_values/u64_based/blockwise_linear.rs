use std::io;
use std::io::Write;
use std::sync::Arc;

use common::{BinarySerializable, CountingWriter, DeserializeFrom, OwnedBytes};
use fastdivide::DividerU64;
use tantivy_bitpacker::{BitPacker, BitUnpacker, compute_num_bits};

use crate::column_values::ColumnValues;
#[cfg(test)]
use crate::column_values::VecColumn;
use crate::column_values::u64_based::line::Line;
use crate::column_values::u64_based::{
    ColumnCodec, ColumnCodecEstimator, ColumnStats, for_each_block_of_iter,
};
use crate::iterable::Iterable;

const BLOCK_SIZE: u32 = 512u32;

#[derive(Debug, Default)]
struct Block {
    line: Line,
    bit_unpacker: BitUnpacker,
    data_start_offset: usize,
}

impl BinarySerializable for Block {
    fn serialize<W: Write + ?Sized>(&self, writer: &mut W) -> io::Result<()> {
        self.line.serialize(writer)?;
        self.bit_unpacker.bit_width().serialize(writer)?;
        Ok(())
    }

    fn deserialize<R: io::Read>(reader: &mut R) -> io::Result<Self> {
        let line = Line::deserialize(reader)?;
        let bit_width = u8::deserialize(reader)?;
        Ok(Block {
            line,
            bit_unpacker: BitUnpacker::new(bit_width),
            data_start_offset: 0,
        })
    }
}

fn compute_num_blocks(num_vals: u32) -> u32 {
    num_vals.div_ceil(BLOCK_SIZE)
}

pub struct BlockwiseLinearEstimator {
    block: Vec<u64>,
    values_num_bytes: u64,
    meta_num_bytes: u64,
}

impl Default for BlockwiseLinearEstimator {
    fn default() -> Self {
        Self {
            block: Vec::with_capacity(BLOCK_SIZE as usize),
            values_num_bytes: 0u64,
            meta_num_bytes: 0u64,
        }
    }
}

impl BlockwiseLinearEstimator {
    fn flush_block_estimate(&mut self) {
        if self.block.is_empty() {
            return;
        }
        let line = Line::train_from_slice(&self.block);

        let mut max_value = 0u64;
        for (i, buffer_val) in self.block.iter().enumerate() {
            let interpolated_val = line.eval(i as u32);
            let val = buffer_val.wrapping_sub(interpolated_val);
            max_value = val.max(max_value);
        }
        let bit_width = compute_num_bits(max_value) as usize;
        self.values_num_bytes += (bit_width * self.block.len() + 7) as u64 / 8;
        self.meta_num_bytes += 1 + line.num_bytes();
    }
}

impl ColumnCodecEstimator for BlockwiseLinearEstimator {
    fn collect(&mut self, value: u64) {
        self.block.push(value);
        if self.block.len() == BLOCK_SIZE as usize {
            self.flush_block_estimate();
            self.block.clear();
        }
    }

    fn collect_block(&mut self, mut values: &[u64]) {
        while !values.is_empty() {
            let len = values.len().min(BLOCK_SIZE as usize - self.block.len());
            let (head, rest) = values.split_at(len);
            self.block.extend_from_slice(head);
            values = rest;
            if self.block.len() == BLOCK_SIZE as usize {
                self.flush_block_estimate();
                self.block.clear();
            }
        }
    }
    fn estimate(&self, stats: &ColumnStats) -> Option<u64> {
        let mut estimate = 4 + stats.num_bytes() + self.meta_num_bytes + self.values_num_bytes;
        if stats.gcd.get() > 1 {
            let estimate_gain_from_gcd =
                (stats.gcd.get() as f32).log2().floor() * stats.num_rows as f32 / 8.0f32;
            estimate = estimate.saturating_sub(estimate_gain_from_gcd as u64);
        }
        Some(estimate)
    }

    fn finalize(&mut self) {
        self.flush_block_estimate();
    }

    fn serialize(
        &self,
        stats: &ColumnStats,
        vals: &mut dyn Iterator<Item = u64>,
        wrt: &mut dyn Write,
    ) -> io::Result<()> {
        // The estimate is not needed to serialize the column.
        BlockwiseLinearCodec::serialize(stats, vals, wrt)
    }

    fn serialize_blocks(
        &self,
        stats: &ColumnStats,
        vals: &dyn Iterable<u64>,
        wrt: &mut dyn Write,
    ) -> io::Result<()> {
        BlockwiseLinearCodec::serialize_with(stats, wrt, &mut |sink| vals.try_for_each_block(sink))
    }
}

type BlockSink<'a> = dyn FnMut(&[u64]) -> io::Result<()> + 'a;

pub struct BlockwiseLinearCodec;

impl BlockwiseLinearCodec {
    /// Serializes `vals` with the blockwise linear codec, without an estimation pass.
    ///
    /// Precondition: `vals` yields exactly `stats.num_rows` values, every value is at least
    /// `stats.min_value`, and `stats.gcd` divides every `value - stats.min_value`.
    /// `stats.max_value` is only stored, for `ColumnValues::max_value`: it should be exact.
    ///
    /// No codec type byte is written: see `load_u64_based_column_values` for the tagged format.
    pub fn serialize(
        stats: &ColumnStats,
        mut vals: impl Iterator<Item = u64>,
        wrt: &mut dyn Write,
    ) -> io::Result<()> {
        Self::serialize_with(stats, wrt, &mut |sink| {
            for_each_block_of_iter(&mut vals, sink)
        })
    }

    /// `serialize`, with the values fed block by block by `for_each_block` to the sink it is
    /// given. Values past `stats.num_rows` are ignored, as `serialize` ignores them.
    fn serialize_with(
        stats: &ColumnStats,
        wrt: &mut dyn Write,
        for_each_block: &mut dyn FnMut(&mut BlockSink<'_>) -> io::Result<()>,
    ) -> io::Result<()> {
        stats.serialize(wrt)?;
        let num_blocks = compute_num_blocks(stats.num_rows) as usize;
        let mut encoder = BlockEncoder {
            stats,
            gcd_divider: DividerU64::divide_by(stats.gcd.get()),
            buffer: Vec::with_capacity(stats.num_rows.min(BLOCK_SIZE) as usize),
            blocks: Vec::with_capacity(num_blocks),
            num_blocks,
            bit_packer: BitPacker::new(),
        };
        for_each_block(&mut |mut values: &[u64]| {
            while !values.is_empty() && encoder.blocks.len() < num_blocks {
                let len = values.len().min(BLOCK_SIZE as usize - encoder.buffer.len());
                let (head, rest) = values.split_at(len);
                encoder.buffer.extend_from_slice(head);
                values = rest;
                if encoder.buffer.len() == BLOCK_SIZE as usize {
                    encoder.encode_block(wrt)?;
                }
            }
            Ok(())
        })?;
        // The last block is partial unless `num_rows` is a multiple of `BLOCK_SIZE`; with
        // fewer values than `stats.num_rows`, this panics as `serialize` always did.
        while encoder.blocks.len() < num_blocks {
            encoder.encode_block(wrt)?;
        }
        let BlockEncoder {
            blocks,
            mut bit_packer,
            ..
        } = encoder;

        bit_packer.close(wrt)?;

        assert_eq!(blocks.len(), num_blocks);

        let mut counting_wrt = CountingWriter::wrap(wrt);
        for block in &blocks {
            block.serialize(&mut counting_wrt)?;
        }
        let footer_len = counting_wrt.written_bytes();
        (footer_len as u32).serialize(&mut counting_wrt)?;

        Ok(())
    }
}

/// The serializer as it was before block-wise encoding (per-value `BitPacker::write`), kept
/// verbatim as the oracle of the byte-parity tests.
#[cfg(test)]
pub(super) fn serialize_scalar_reference(
    stats: &ColumnStats,
    mut vals: impl Iterator<Item = u64>,
    wrt: &mut dyn Write,
) -> io::Result<()> {
    stats.serialize(wrt)?;
    let mut buffer = Vec::with_capacity(stats.num_rows.min(BLOCK_SIZE) as usize);
    let num_blocks = compute_num_blocks(stats.num_rows) as usize;
    let mut blocks = Vec::with_capacity(num_blocks);

    let mut bit_packer = BitPacker::new();

    let gcd_divider = DividerU64::divide_by(stats.gcd.get());

    for _ in 0..num_blocks {
        buffer.clear();
        buffer.extend((&mut vals).take(BLOCK_SIZE as usize));

        for buffer_val in buffer.iter_mut() {
            *buffer_val = gcd_divider.divide(*buffer_val - stats.min_value);
        }

        // Avoid copying the buffer: it is moved into the `VecColumn`, and back.
        let column = VecColumn::from(std::mem::take(&mut buffer));
        let line = Line::train(&column);
        buffer = column.into();

        assert!(!buffer.is_empty());

        for (i, buffer_val) in buffer.iter_mut().enumerate() {
            let interpolated_val = line.eval(i as u32);
            *buffer_val = buffer_val.wrapping_sub(interpolated_val);
        }

        let bit_width = buffer.iter().copied().map(compute_num_bits).max().unwrap();

        for &buffer_val in &buffer {
            bit_packer.write(buffer_val, bit_width, wrt)?;
        }

        blocks.push(Block {
            line,
            bit_unpacker: BitUnpacker::new(bit_width),
            data_start_offset: 0,
        });
    }

    bit_packer.close(wrt)?;

    assert_eq!(blocks.len(), num_blocks);

    let mut counting_wrt = CountingWriter::wrap(wrt);
    for block in &blocks {
        block.serialize(&mut counting_wrt)?;
    }
    let footer_len = counting_wrt.written_bytes();
    (footer_len as u32).serialize(&mut counting_wrt)?;

    Ok(())
}

/// The state of `BlockwiseLinearCodec::serialize_with` between two blocks of the column.
struct BlockEncoder<'a> {
    stats: &'a ColumnStats,
    gcd_divider: DividerU64,
    /// The values of the block being filled, up to `BLOCK_SIZE`.
    buffer: Vec<u64>,
    /// The metadata of the blocks encoded so far.
    blocks: Vec<Block>,
    num_blocks: usize,
    bit_packer: BitPacker,
}

impl BlockEncoder<'_> {
    /// Encodes the values in `buffer` as one block, and empties it.
    fn encode_block(&mut self, wrt: &mut dyn Write) -> io::Result<()> {
        debug_assert!(self.blocks.len() < self.num_blocks);
        let stats = self.stats;
        if stats.gcd.get() == 1 {
            // Dividing by 1 is the identity: skip the division.
            for buffer_val in self.buffer.iter_mut() {
                *buffer_val -= stats.min_value;
            }
        } else {
            for buffer_val in self.buffer.iter_mut() {
                *buffer_val = self.gcd_divider.divide(*buffer_val - stats.min_value);
            }
        }

        assert!(!self.buffer.is_empty());
        let line = Line::train_from_slice(&self.buffer);

        for (i, buffer_val) in self.buffer.iter_mut().enumerate() {
            let interpolated_val = line.eval(i as u32);
            *buffer_val = buffer_val.wrapping_sub(interpolated_val);
        }

        // `compute_num_bits` is monotonic: the width of the largest value is the largest width.
        let max_val = super::min_max::min_max_u64(&self.buffer)
            .map(|(_, max)| max)
            .unwrap();
        let bit_width = compute_num_bits(max_val);

        self.bit_packer.write_batch(&self.buffer, bit_width, wrt)?;

        self.blocks.push(Block {
            line,
            bit_unpacker: BitUnpacker::new(bit_width),
            data_start_offset: 0,
        });
        self.buffer.clear();
        Ok(())
    }
}

impl ColumnCodec<u64> for BlockwiseLinearCodec {
    type ColumnValues = BlockwiseLinearReader;

    type Estimator = BlockwiseLinearEstimator;

    fn load(mut bytes: OwnedBytes) -> io::Result<Self::ColumnValues> {
        let stats = ColumnStats::deserialize(&mut bytes)?;
        let footer_len: u32 = (&bytes[bytes.len() - 4..]).deserialize()?;
        let footer_offset = bytes.len() - 4 - footer_len as usize;
        let num_blocks = compute_num_blocks(stats.num_rows) as usize;
        let mut blocks = Arc::<[Block]>::new_uninit_slice(num_blocks);
        let mut start_offset = 0;
        {
            let mut footer: &[u8] = &bytes.as_slice()[footer_offset..bytes.len() - 4];
            let blocks_slice = Arc::get_mut(&mut blocks).unwrap();
            for block_slot in blocks_slice.iter_mut() {
                let mut block = Block::deserialize(&mut footer)?;
                block.data_start_offset = start_offset;
                start_offset += (block.bit_unpacker.bit_width() as usize) * BLOCK_SIZE as usize / 8;
                block_slot.write(block);
            }
        }
        // SAFETY: every element of `blocks` was initialized in the loop above.
        let blocks = unsafe { blocks.assume_init() };
        Ok(BlockwiseLinearReader {
            blocks,
            data: bytes,
            stats,
        })
    }
}

#[derive(Clone)]
pub struct BlockwiseLinearReader {
    blocks: Arc<[Block]>,
    data: OwnedBytes,
    stats: ColumnStats,
}

impl ColumnValues for BlockwiseLinearReader {
    #[inline(always)]
    fn get_val(&self, idx: u32) -> u64 {
        let block_id = (idx / BLOCK_SIZE) as usize;
        let idx_within_block = idx % BLOCK_SIZE;
        let block = &self.blocks[block_id];
        let interpoled_val: u64 = block.line.eval(idx_within_block);
        let block_bytes = &self.data[block.data_start_offset..];
        let bitpacked_diff = block.bit_unpacker.get(idx_within_block, block_bytes);
        // TODO optimize me! the line parameters could be tweaked to include the multiplication and
        // remove the dependency.
        self.stats.min_value
            + self
                .stats
                .gcd
                .get()
                .wrapping_mul(interpoled_val.wrapping_add(bitpacked_diff))
    }

    #[inline(always)]
    fn get_pair(&self, idx: u32) -> (u64, u64) {
        let block_id = (idx / BLOCK_SIZE) as usize;
        let idx_within_block = idx % BLOCK_SIZE;
        if idx_within_block + 1 < BLOCK_SIZE {
            let block = &self.blocks[block_id];
            let block_bytes = &self.data[block.data_start_offset..];
            let interp0 = block.line.eval(idx_within_block);
            let interp1 = block.line.eval(idx_within_block + 1);
            let diff0 = block.bit_unpacker.get(idx_within_block, block_bytes);
            let diff1 = block.bit_unpacker.get(idx_within_block + 1, block_bytes);
            let gcd = self.stats.gcd.get();
            let min_val = self.stats.min_value;
            (
                min_val + gcd.wrapping_mul(interp0.wrapping_add(diff0)),
                min_val + gcd.wrapping_mul(interp1.wrapping_add(diff1)),
            )
        } else {
            (self.get_val(idx), self.get_val(idx + 1))
        }
    }

    #[inline(always)]
    fn min_value(&self) -> u64 {
        self.stats.min_value
    }

    #[inline(always)]
    fn max_value(&self) -> u64 {
        self.stats.max_value
    }

    #[inline(always)]
    fn num_vals(&self) -> u32 {
        self.stats.num_rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_values::u64_based::tests::create_and_validate;

    // A block boundary where a high run ends and a low run begins: y0 ≈ 2^32, y511 ≈ 0.
    // This large jump used to cause an overflow which made us render all value on 64b
    // when 32 was enough.
    fn large_descending_jump_vals() -> Vec<u64> {
        let high_start: u64 = 4_294_967_039; // ≈ 2^32 - 257
        (0u64..256)
            .map(|i| high_start + i)
            .chain(0u64..256)
            .collect()
    }

    #[test]
    fn test_blockwise_linear_large_descending_jump_uses_at_most_32bit() {
        let vals = large_descending_jump_vals();
        let (_, actual_rate) =
            create_and_validate::<BlockwiseLinearCodec>(&vals, "large descending jump").unwrap();
        assert!(
            actual_rate <= 0.6,
            "compression rate {actual_rate:.3} is too high (bug: 64-bit residuals)"
        );
    }

    #[test]
    fn test_with_codec_data_sets_simple() {
        create_and_validate::<BlockwiseLinearCodec>(
            &[11, 20, 40, 20, 10, 10, 10, 10, 10, 10],
            "simple test",
        )
        .unwrap();
    }

    #[test]
    fn test_with_codec_data_sets_simple_gcd() {
        let (_, actual_compression_rate) = create_and_validate::<BlockwiseLinearCodec>(
            &[10, 20, 40, 20, 10, 10, 10, 10, 10, 10],
            "name",
        )
        .unwrap();
        assert_eq!(actual_compression_rate, 0.175);
    }

    #[test]
    fn test_with_codec_data_sets() {
        let data_sets = crate::column_values::u64_based::tests::get_codec_test_datasets();
        for (mut data, name) in data_sets {
            create_and_validate::<BlockwiseLinearCodec>(&data, name);
            data.reverse();
            create_and_validate::<BlockwiseLinearCodec>(&data, name);
        }
    }

    #[test]
    fn test_blockwise_linear_fast_field_rand() {
        for _ in 0..500 {
            let mut data = (0..1 + rand::random::<u8>() as usize)
                .map(|_| rand::random::<i64>() as u64 / 2)
                .collect::<Vec<_>>();
            create_and_validate::<BlockwiseLinearCodec>(&data, "rand");
            data.reverse();
            create_and_validate::<BlockwiseLinearCodec>(&data, "rand");
        }
    }

    #[test]
    fn test_blockwise_linear_get_pair_and_arc_forwarding() {
        use crate::column_values::{CodecType, serialize_and_load_u64_based_column_values};

        // Spans more than 2 blocks (BLOCK_SIZE = 512) to cover within-block pairs and exact
        // block boundaries (511 -> 512, 1023 -> 1024).
        let offsets: Vec<u64> = (0..1_200u64).map(|i| i * 3 + (i % 7)).collect();
        let column_u32: Arc<dyn ColumnValues<u32>> = serialize_and_load_u64_based_column_values::<
            u32,
        >(
            &&offsets[..], &[CodecType::BlockwiseLinear]
        );
        for idx in 0..(offsets.len() as u32 - 1) {
            let expected = (
                offsets[idx as usize] as u32,
                offsets[idx as usize + 1] as u32,
            );
            assert_eq!(column_u32.get_pair(idx), expected, "idx={idx}");
        }
    }
}
