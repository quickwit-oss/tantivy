use std::cmp::Ordering;
use std::io::{self, BufWriter, Write};
use std::ops::Range;

use common::{CountingWriter, OwnedBytes};
#[cfg(feature = "zstd-compression")]
use zstd::bulk::Compressor;

use super::value::ValueWriter;
use super::{BlockReader, value, vint};
use crate::common_prefix_len;

const FOUR_BIT_LIMITS: usize = 1 << 4;
const VINT_MODE: u8 = 1u8;
const BLOCK_LEN: usize = 4_000;

/// SSTable v4 keys store a per-block common prefix so `(keep, add)` usually
/// fits in one nibble-packed byte instead of a 3-byte vint header.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum KeyFormat {
    Legacy,
    BlockPrefix,
}

impl KeyFormat {
    pub(crate) fn from_sstable_version(version: u32) -> Self {
        if version >= 4 {
            KeyFormat::BlockPrefix
        } else {
            KeyFormat::Legacy
        }
    }
}

/// Incrementally compares delta-encoded keys with a fixed target key.
pub(crate) struct DeltaKeyComparator {
    num_matching_bytes: usize,
}

impl DeltaKeyComparator {
    pub(crate) fn new() -> Self {
        DeltaKeyComparator {
            num_matching_bytes: 0,
        }
    }

    #[inline(always)]
    pub(crate) fn compare(
        &mut self,
        target: &[u8],
        common_prefix_len: usize,
        suffix: &[u8],
    ) -> Ordering {
        match common_prefix_len.cmp(&self.num_matching_bytes) {
            // popped bytes already matched => too far
            Ordering::Less => return Ordering::Greater,
            Ordering::Equal => (),
            // the ok prefix is less than current entry prefix => continue to next element
            Ordering::Greater => return Ordering::Less,
        }

        for (key_byte, target_byte) in suffix.iter().zip(&target[self.num_matching_bytes..]) {
            match key_byte.cmp(target_byte) {
                Ordering::Equal => self.num_matching_bytes += 1,
                ordering => return ordering,
            }
        }

        (common_prefix_len + suffix.len()).cmp(&target.len())
    }

    #[inline(always)]
    pub(crate) fn compare_across_blocks(
        &mut self,
        target: &[u8],
        common_prefix_len: usize,
        suffix: &[u8],
    ) -> Ordering {
        // blocks are independent. On each new block we get a common_prefix_len=0 entry.
        // reset our state with it
        if common_prefix_len == 0 {
            let num_matching_bytes = crate::common_prefix_len(target, suffix);
            self.num_matching_bytes = num_matching_bytes;
            // cannot panicm at worth we might compare empty slices if num_matching_bytes==len()
            return suffix[num_matching_bytes..].cmp(&target[num_matching_bytes..]);
        }
        self.compare(target, common_prefix_len, suffix)
    }

    /// Compares the key `prefix + suffix` with `target`.
    ///
    /// Like a call to `compare_across_blocks` with a zero `common_prefix_len`, this resets the
    /// comparator: subsequent keys can then be compared incrementally.
    pub(crate) fn compare_prefix_and_suffix(
        &mut self,
        target: &[u8],
        prefix: &[u8],
        suffix: &[u8],
    ) -> Ordering {
        if self.compare_across_blocks(target, 0, prefix) == Ordering::Greater {
            // `prefix` is already past `target`, and so is any key starting with it.
            return Ordering::Greater;
        }
        self.compare(target, prefix.len(), suffix)
    }
}

pub struct DeltaWriter<W, TValueWriter>
where
    W: io::Write,
{
    block: Vec<u8>,
    write: CountingWriter<BufWriter<W>>,
    value_writer: TValueWriter,
    // Only here to avoid allocations.
    stateless_buffer: Vec<u8>,
    block_len: usize,
    pending_keys: Vec<u8>,
    pending_key_ends: Vec<usize>,
    pending_encoded_len: usize,
}

impl<W, TValueWriter> DeltaWriter<W, TValueWriter>
where
    W: io::Write,
    TValueWriter: ValueWriter,
{
    pub fn new(wrt: W) -> Self {
        DeltaWriter {
            block: Vec::with_capacity(BLOCK_LEN * 2),
            write: CountingWriter::wrap(BufWriter::new(wrt)),
            value_writer: TValueWriter::default(),
            stateless_buffer: Vec::new(),
            block_len: BLOCK_LEN,
            pending_keys: Vec::new(),
            pending_key_ends: Vec::new(),
            pending_encoded_len: 0,
        }
    }

    pub fn set_block_len(&mut self, block_len: usize) {
        self.block_len = block_len
    }

    pub fn flush_block(&mut self) -> io::Result<Option<Range<usize>>> {
        self.encode_pending_keys();
        if self.block.is_empty() {
            return Ok(None);
        }
        let start_offset = self.write.written_bytes() as usize;

        let buffer: &mut Vec<u8> = &mut self.stateless_buffer;
        self.value_writer.serialize_block(buffer);
        self.value_writer.clear();

        let block_len = buffer.len() + self.block.len();

        if cfg!(feature = "zstd-compression") && block_len > 2048 {
            #[cfg(feature = "zstd-compression")]
            {
                buffer.extend_from_slice(&self.block);
                self.block.clear();

                let max_len = zstd::zstd_safe::compress_bound(buffer.len());
                self.block.reserve(max_len);
                Compressor::new(3)?.compress_to_buffer(buffer, &mut self.block)?;

                // verify compression had a positive impact
                if self.block.len() < buffer.len() {
                    self.write
                        .write_all(&(self.block.len() as u32 + 1).to_le_bytes())?;
                    self.write.write_all(&[1])?;
                    self.write.write_all(&self.block[..])?;
                } else {
                    self.write
                        .write_all(&(block_len as u32 + 1).to_le_bytes())?;
                    self.write.write_all(&[0])?;
                    self.write.write_all(&buffer[..])?;
                }
            }
        } else {
            self.write
                .write_all(&(block_len as u32 + 1).to_le_bytes())?;
            self.write.write_all(&[0])?;
            self.write.write_all(&buffer[..])?;
            self.write.write_all(&self.block[..])?;
        }

        let end_offset = self.write.written_bytes() as usize;
        self.block.clear();
        buffer.clear();
        Ok(Some(start_offset..end_offset))
    }

    fn encode_keep_add(&mut self, keep_len: usize, add_len: usize) {
        if keep_len < FOUR_BIT_LIMITS && add_len < FOUR_BIT_LIMITS {
            let b = (keep_len | (add_len << 4)) as u8;
            self.block.extend_from_slice(&[b])
        } else {
            let mut buf = [VINT_MODE; 20];
            let mut len = 1 + vint::serialize(keep_len as u64, &mut buf[1..]);
            len += vint::serialize(add_len as u64, &mut buf[len..]);
            self.block.extend_from_slice(&buf[..len])
        }
    }

    pub(crate) fn write_key(&mut self, key: &[u8]) {
        let extra = if self.pending_key_ends.is_empty() {
            key.len() + 2
        } else {
            let last_end = *self.pending_key_ends.last().unwrap();
            let last_start = if self.pending_key_ends.len() == 1 {
                0
            } else {
                self.pending_key_ends[self.pending_key_ends.len() - 2]
            };
            let keep = common_prefix_len(&self.pending_keys[last_start..last_end], key);
            1 + key.len() - keep
        };
        self.pending_encoded_len += extra;
        self.pending_keys.extend_from_slice(key);
        self.pending_key_ends.push(self.pending_keys.len());
    }

    fn encode_pending_keys(&mut self) {
        if self.pending_key_ends.is_empty() {
            return;
        }
        self.pending_encoded_len = 0;
        let mut keys: Vec<Vec<u8>> = Vec::with_capacity(self.pending_key_ends.len());
        let mut start = 0;
        for &end in &self.pending_key_ends {
            keys.push(self.pending_keys[start..end].to_vec());
            start = end;
        }
        self.pending_keys.clear();
        self.pending_key_ends.clear();

        let prefix_len = common_prefix_len(&keys[0], keys.last().unwrap());
        vint::serialize_into_vec(prefix_len as u64, &mut self.block);
        self.block.extend_from_slice(&keys[0][..prefix_len]);
        let first_add = &keys[0][prefix_len..];
        self.encode_keep_add(0, first_add.len());
        self.block.extend_from_slice(first_add);
        for i in 1..keys.len() {
            let keep_full = common_prefix_len(&keys[i - 1], &keys[i]);
            debug_assert!(keep_full >= prefix_len);
            let keep = keep_full - prefix_len;
            let add = &keys[i][keep_full..];
            self.encode_keep_add(keep, add.len());
            self.block.extend_from_slice(add);
        }
    }

    pub(crate) fn write_value(&mut self, value: &TValueWriter::Value) {
        self.value_writer.write(value);
    }

    pub fn flush_block_if_required(&mut self) -> io::Result<Option<Range<usize>>> {
        if self.pending_encoded_len > self.block_len {
            return self.flush_block();
        }
        Ok(None)
    }

    pub fn finish(self) -> CountingWriter<BufWriter<W>> {
        self.write
    }
}

pub struct DeltaReader<TValueReader> {
    common_prefix_len: usize,
    suffix_range: Range<usize>,
    value_reader: TValueReader,
    block_reader: BlockReader,
    idx: usize,
    values_loaded: bool,
    values_num_bytes: usize,
    key_format: KeyFormat,
    block_prefix: Vec<u8>,
    current_suffix: Vec<u8>,
    first_in_block: bool,
}

impl<TValueReader> DeltaReader<TValueReader>
where
    TValueReader: value::ValueReader,
{
    pub fn new(reader: OwnedBytes) -> Self {
        Self::with_version(reader, crate::SSTABLE_VERSION)
    }

    pub fn with_version(reader: OwnedBytes, version: u32) -> Self {
        let mut value_reader = TValueReader::default();
        value_reader.set_sstable_version(version);
        DeltaReader {
            idx: 0,
            common_prefix_len: 0,
            suffix_range: 0..0,
            value_reader,
            block_reader: BlockReader::new(reader),
            values_loaded: true,
            values_num_bytes: 0,
            key_format: KeyFormat::from_sstable_version(version),
            block_prefix: Vec::new(),
            current_suffix: Vec::new(),
            first_in_block: false,
        }
    }

    /// Build a reader over slices that may not be contiguous, each labelled with the term
    /// ordinal of its first term. See [`DeltaReader::take_first_ordinal`].
    pub fn from_multiple_blocks(reader: Vec<(OwnedBytes, u64)>) -> Self {
        Self::from_multiple_blocks_with_version(reader, crate::SSTABLE_VERSION)
    }

    pub fn from_multiple_blocks_with_version(reader: Vec<(OwnedBytes, u64)>, version: u32) -> Self {
        let mut value_reader = TValueReader::default();
        value_reader.set_sstable_version(version);
        DeltaReader {
            idx: 0,
            common_prefix_len: 0,
            suffix_range: 0..0,
            value_reader,
            block_reader: BlockReader::from_multiple_blocks(reader),
            values_loaded: true,
            values_num_bytes: 0,
            key_format: KeyFormat::from_sstable_version(version),
            block_prefix: Vec::new(),
            current_suffix: Vec::new(),
            first_in_block: false,
        }
    }

    /// The first term ordinal of the slice just moved to, returned once per slice.
    ///
    /// A caller tracking term ordinals must consult this after every [`DeltaReader::advance`]:
    /// when an automaton has pruned blocks the ordinal jumps, and only the slice knows where to.
    pub fn take_first_ordinal(&mut self) -> Option<u64> {
        self.block_reader.take_first_ordinal()
    }

    pub fn empty() -> Self {
        DeltaReader::new(OwnedBytes::empty())
    }

    fn deserialize_vint(&mut self) -> u64 {
        self.block_reader.deserialize_u64()
    }

    #[inline]
    fn read_keep_add(&mut self) -> Option<(usize, usize)> {
        let b = {
            let buf = &self.block_reader.buffer();
            if buf.is_empty() {
                return None;
            }
            buf[0]
        };
        self.block_reader.advance(1);
        match b {
            VINT_MODE => {
                let keep = self.deserialize_vint() as usize;
                let add = self.deserialize_vint() as usize;
                Some((keep, add))
            }
            b => {
                let keep = (b & 0b1111) as usize;
                let add = (b >> 4) as usize;
                Some((keep, add))
            }
        }
    }

    fn read_block_prefix(&mut self) -> io::Result<()> {
        self.first_in_block = true;
        self.block_prefix.clear();
        if self.key_format != KeyFormat::BlockPrefix {
            return Ok(());
        }
        if self.block_reader.buffer().is_empty() {
            return Ok(());
        }
        let prefix_len = self.deserialize_vint() as usize;
        let start = self.block_reader.offset();
        self.block_reader.advance(prefix_len);
        self.block_prefix
            .extend_from_slice(self.block_reader.buffer_from_to(start..start + prefix_len));
        Ok(())
    }

    #[inline]
    fn read_delta_key(&mut self) -> bool {
        let Some((keep, add)) = self.read_keep_add() else {
            return false;
        };
        let suffix_start = self.block_reader.offset();
        self.suffix_range = suffix_start..(suffix_start + add);
        self.block_reader.advance(add);
        if self.key_format == KeyFormat::BlockPrefix {
            let add_bytes = self.block_reader.buffer_from_to(self.suffix_range.clone());
            self.current_suffix.clear();
            if self.first_in_block {
                self.common_prefix_len = 0;
                self.current_suffix.extend_from_slice(&self.block_prefix);
                self.current_suffix.extend_from_slice(add_bytes);
                self.first_in_block = false;
            } else {
                self.common_prefix_len = self.block_prefix.len() + keep;
                self.current_suffix.extend_from_slice(add_bytes);
            }
        } else {
            self.common_prefix_len = keep;
        }
        true
    }

    pub fn advance(&mut self) -> io::Result<bool> {
        self.advance_inner::<false>()
    }

    #[inline(always)]
    pub(crate) fn advance_inner<const LAZY: bool>(&mut self) -> io::Result<bool> {
        if self.block_reader.buffer().is_empty() {
            if !self.block_reader.read_block()? {
                return Ok(false);
            }
            let buf = self.block_reader.buffer();
            if LAZY && let Some(len) = self.value_reader.skip(buf)? {
                self.values_num_bytes = len;
                self.values_loaded = false;
            } else {
                self.values_num_bytes = self.value_reader.load(buf)?;
                self.values_loaded = true;
            }
            self.block_reader.advance(self.values_num_bytes);
            self.idx = 0;
            self.read_block_prefix()?;
        } else {
            self.idx += 1;
        }
        Ok(self.read_delta_key())
    }

    #[inline]
    pub(crate) fn ensure_values_loaded(&mut self) -> io::Result<()> {
        if !self.values_loaded {
            let slice = self.block_reader.buffer_from_to(0..self.values_num_bytes);
            self.value_reader.load(slice)?;
            self.values_loaded = true;
        }
        Ok(())
    }

    pub(crate) fn into_value(mut self) -> io::Result<TValueReader::Value>
    where
        TValueReader::Value: Clone,
    {
        if !self.values_loaded {
            let slice = self.block_reader.buffer_from_to(0..self.values_num_bytes);
            return self.value_reader.load_single(slice, self.idx);
        }
        Ok(self.value_reader.value(self.idx).clone())
    }

    #[inline(always)]
    pub fn common_prefix_len(&self) -> usize {
        self.common_prefix_len
    }

    #[inline(always)]
    pub fn suffix_len(&self) -> usize {
        if self.key_format == KeyFormat::BlockPrefix {
            self.current_suffix.len()
        } else {
            self.suffix_range.len()
        }
    }

    #[inline(always)]
    pub fn suffix(&self) -> &[u8] {
        if self.key_format == KeyFormat::BlockPrefix {
            &self.current_suffix
        } else {
            self.block_reader.buffer_from_to(self.suffix_range.clone())
        }
    }

    /// Returns the value at the current position.
    /// After a lazy advance, callers must call `ensure_values_loaded()` first.
    #[inline(always)]
    pub fn value(&self) -> &TValueReader::Value {
        self.value_reader.value(self.idx)
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::{DeltaKeyComparator, DeltaReader};
    use crate::value::U64MonotonicValueReader;

    #[test]
    fn test_empty() {
        let mut delta_reader: DeltaReader<U64MonotonicValueReader> = DeltaReader::empty();
        assert!(!delta_reader.advance().unwrap());
    }

    #[test]
    fn test_delta_key_comparator_across_block_reset() {
        let mut comparator = DeltaKeyComparator::new();
        let target = b"bba";

        assert_eq!(
            comparator.compare_across_blocks(target, 0, b"baaaaa"),
            Ordering::Less
        );
        assert_eq!(
            comparator.compare_across_blocks(target, 2, b"baaa"),
            Ordering::Less
        );
        // A zero-length common prefix marks a block reset, so the suffix is a complete key.
        assert_eq!(
            comparator.compare_across_blocks(target, 0, b"bbbaaa"),
            Ordering::Greater
        );
    }

    #[test]
    fn test_delta_key_comparator_prefix_and_suffix() {
        let mut keys: Vec<Vec<u8>> = vec![Vec::new()];
        for len in 1..=3 {
            let shorter_keys: Vec<Vec<u8>> = keys
                .iter()
                .filter(|key| key.len() == len - 1)
                .cloned()
                .collect();
            for shorter_key in shorter_keys {
                for &b in b"ab" {
                    let mut key = shorter_key.clone();
                    key.push(b);
                    keys.push(key);
                }
            }
        }
        for target in &keys {
            for key in &keys {
                for split in 0..=key.len() {
                    let mut comparator = DeltaKeyComparator::new();
                    let ordering =
                        comparator.compare_prefix_and_suffix(target, &key[..split], &key[split..]);
                    assert_eq!(ordering, key.cmp(target));
                    if ordering == Ordering::Greater {
                        // A streamer stops at the first key past its target.
                        continue;
                    }
                    // The comparator keeps comparing the following keys incrementally.
                    for next_key in keys.iter().filter(|next_key| *next_key > key) {
                        let mut comparator = DeltaKeyComparator::new();
                        comparator.compare_prefix_and_suffix(target, &key[..split], &key[split..]);
                        let common_prefix_len = crate::common_prefix_len(key, next_key);
                        assert_eq!(
                            comparator.compare(
                                target,
                                common_prefix_len,
                                &next_key[common_prefix_len..]
                            ),
                            next_key.cmp(target)
                        );
                    }
                }
            }
        }
    }
}
