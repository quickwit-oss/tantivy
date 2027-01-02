use std::borrow::Cow;
use std::cmp::Reverse;
use std::io;

use common::BinarySerializable;

use crate::vint;

const TARGET_CHUNK_BYTES: usize = 16_384;
const NO_CHUNK: u8 = u8::MAX;
const NUM_LETTERS: usize = 26;
const NUM_DIGITS: usize = 10;
const NUM_LETTER_TRIGRAMS: usize = NUM_LETTERS.pow(3);
/// Number of trigrams (case-insensitive `[a-z]^3` and `[0-9]^3`) mapped by [`trigram_to_id`].
pub const NUM_TRIGRAMS: usize = NUM_LETTER_TRIGRAMS + NUM_DIGITS.pow(3);

/// Maps an ASCII letter trigram (case-insensitive) or digit trigram to an ID in `0..NUM_TRIGRAMS`.
#[inline]
pub fn trigram_to_id(trigram: [u8; 3]) -> Option<u16> {
    let encode = |base: u8, radix: usize, bytes: [u8; 3]| {
        let [a, b, c] = bytes.map(|byte| (byte - base) as usize);
        ((a * radix + b) * radix + c) as u16
    };
    if trigram.iter().all(u8::is_ascii_alphabetic) {
        Some(encode(
            b'a',
            NUM_LETTERS,
            trigram.map(|b| b.to_ascii_lowercase()),
        ))
    } else if trigram.iter().all(u8::is_ascii_digit) {
        Some(NUM_LETTER_TRIGRAMS as u16 + encode(b'0', NUM_DIGITS, trigram))
    } else {
        None
    }
}

/// Limits controlling which trigrams are stored in the SSTable trigram block index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SSTableTrigramIndexOptions {
    /// Target byte limit for the stored trigram chunks as a percentage of the SSTable size
    /// (`0..=100`).
    ///
    /// At least one trigram is stored whenever any trigram is eligible.
    pub max_size_percent: u8,
    /// Maximum percentage of SSTable blocks a stored trigram may appear in (`0..=100`).
    ///
    /// Trigrams appearing in too many blocks skip too few blocks to be worth storing.
    pub max_occurrence_percent: u8,
}

impl Default for SSTableTrigramIndexOptions {
    fn default() -> Self {
        Self {
            max_size_percent: 2,
            max_occurrence_percent: 50,
        }
    }
}

/// Tracks which SSTable blocks contain each trigram while writing an SSTable,
/// then serializes the highest-count selective trigrams into count-ordered chunks.
///
/// Layout: `[chunk_0]..[chunk_{C-1}][chunk_table][chunk_table_len: u32][is_zstd: u8]`
///
/// Each chunk contains repeated
/// `(trigram_id: u16, encoded_len: vint, delta_vint(block_ids))`.
pub(crate) struct TrigramBlockIndexBuilder {
    options: SSTableTrigramIndexOptions,
    block_ids_by_trigram: Vec<Vec<u32>>,
    trigram_counts: Vec<u32>,
    current_block_id: u32,
}

impl TrigramBlockIndexBuilder {
    pub(crate) fn new(options: SSTableTrigramIndexOptions, trigram_counts: Vec<u32>) -> Self {
        assert!(options.max_size_percent <= 100 && options.max_occurrence_percent <= 100);
        assert_eq!(trigram_counts.len(), NUM_TRIGRAMS);
        Self {
            options,
            block_ids_by_trigram: vec![Vec::new(); NUM_TRIGRAMS],
            trigram_counts,
            current_block_id: 0,
        }
    }

    pub(crate) fn add_key(&mut self, key: &[u8]) {
        let block_id = self.current_block_id;
        for window in key.windows(3) {
            if let Some(id) = trigram_to_id([window[0], window[1], window[2]]) {
                let block_ids = &mut self.block_ids_by_trigram[id as usize];
                if block_ids.last() != Some(&block_id) {
                    block_ids.push(block_id);
                }
            }
        }
    }

    pub(crate) fn finish_block(&mut self) {
        self.current_block_id += 1;
    }

    /// Serializes `(trigram_index_bytes, trigram_counts_bytes)`, or returns `None` when all
    /// trigram counts are zero.
    ///
    /// When no trigram satisfies `max_occurrence_percent`, `trigram_index_bytes` is empty while
    /// `trigram_counts_bytes` still preserves the counts for merging.
    pub(crate) fn finish(self, sstable_num_bytes: u64) -> io::Result<Option<(Vec<u8>, Vec<u8>)>> {
        if self.trigram_counts.iter().all(|&count| count == 0) {
            return Ok(None);
        }
        let counts_bytes = encode_trigram_counts(&self.trigram_counts)?;

        let max_blocks_per_trigram = ((u64::from(self.current_block_id)
            * u64::from(self.options.max_occurrence_percent))
            / 100) as usize;

        let mut eligible: Vec<u16> = (0..NUM_TRIGRAMS)
            .filter(|&id| {
                let blocks = &self.block_ids_by_trigram[id];
                self.trigram_counts[id] > 0
                    && !blocks.is_empty()
                    && blocks.len() <= max_blocks_per_trigram
            })
            .map(|id| id as u16)
            .collect();
        if eligible.is_empty() {
            return Ok(Some((Vec::new(), counts_bytes)));
        }
        eligible.sort_unstable_by_key(|&id| (Reverse(self.trigram_counts[id as usize]), id));

        let max_bytes = (sstable_num_bytes.saturating_mul(u64::from(self.options.max_size_percent))
            / 100) as usize;
        let chunk_target_bytes = TARGET_CHUNK_BYTES.max(max_bytes / 128).min(max_bytes);
        let mut output = Vec::new();
        let mut chunk_offsets = vec![0u32];
        let mut trigram_to_chunk = vec![NO_CHUNK; NUM_TRIGRAMS];
        let mut current_chunk = Vec::new();
        let mut encoded_block_ids = Vec::new();

        for (i, trigram_id) in eligible.iter().copied().enumerate() {
            let chunk_idx = (chunk_offsets.len() - 1) as u8;
            trigram_to_chunk[trigram_id as usize] = chunk_idx;

            encoded_block_ids.clear();
            let mut prev = 0u32;
            for &block_id in &self.block_ids_by_trigram[trigram_id as usize] {
                vint::serialize_into_vec(u64::from(block_id - prev), &mut encoded_block_ids);
                prev = block_id;
            }
            current_chunk.extend_from_slice(&trigram_id.to_le_bytes());
            vint::serialize_into_vec(encoded_block_ids.len() as u64, &mut current_chunk);
            current_chunk.extend_from_slice(&encoded_block_ids);

            if current_chunk.len() >= chunk_target_bytes || i + 1 == eligible.len() {
                output.extend_from_slice(&compress_chunk(&current_chunk)?);
                chunk_offsets.push(output.len() as u32);
                current_chunk.clear();
                if output.len() >= max_bytes || chunk_offsets.len() - 1 == NO_CHUNK as usize {
                    break;
                }
            }
        }

        let mut raw_chunk_table = Vec::new();
        chunk_offsets.serialize(&mut raw_chunk_table)?;
        trigram_to_chunk.serialize(&mut raw_chunk_table)?;
        let chunk_table = compress_chunk(&raw_chunk_table)?;
        output.extend_from_slice(&chunk_table);
        output.extend_from_slice(&(chunk_table.len() as u32).to_le_bytes());
        output.push(u8::from(USE_ZSTD));
        Ok(Some((output, counts_bytes)))
    }
}

fn encode_trigram_counts(trigram_counts: &[u32]) -> io::Result<Vec<u8>> {
    let mut raw = Vec::with_capacity(trigram_counts.len());
    for &count in trigram_counts {
        vint::serialize_into_vec(u64::from(count), &mut raw);
    }
    let mut encoded = compress_chunk(&raw)?;
    encoded.push(u8::from(USE_ZSTD));
    Ok(encoded)
}

pub(crate) fn decode_trigram_counts(bytes: &[u8]) -> io::Result<Vec<u32>> {
    let (&tag, payload) = bytes.split_last().ok_or_else(|| {
        io::Error::new(io::ErrorKind::UnexpectedEof, "empty trigram counts section")
    })?;
    let is_zstd = parse_compression_tag(tag)?;
    let raw = decompress_chunk(payload, is_zstd)?;
    let mut cursor = raw.as_ref();
    let mut counts = Vec::with_capacity(NUM_TRIGRAMS);
    for _ in 0..NUM_TRIGRAMS {
        counts.push(read_vint(&mut cursor) as u32);
    }
    Ok(counts)
}

fn parse_compression_tag(tag: u8) -> io::Result<bool> {
    match tag {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unknown compression tag: {tag}"),
        )),
    }
}

#[cfg(feature = "zstd-compression")]
const USE_ZSTD: bool = true;
#[cfg(not(feature = "zstd-compression"))]
const USE_ZSTD: bool = false;

#[cfg(feature = "zstd-compression")]
fn compress_chunk(raw: &[u8]) -> io::Result<Vec<u8>> {
    zstd::bulk::compress(raw, 3)
}

#[cfg(not(feature = "zstd-compression"))]
fn compress_chunk(raw: &[u8]) -> io::Result<Vec<u8>> {
    Ok(raw.to_vec())
}

#[cfg(feature = "zstd-compression")]
fn decompress_chunk(chunk: &[u8], is_zstd: bool) -> io::Result<Cow<'_, [u8]>> {
    if !is_zstd {
        return Ok(Cow::Borrowed(chunk));
    }
    let capacity = zstd::bulk::Decompressor::upper_bound(chunk).unwrap_or(1024 * 1024);
    let mut out = Vec::with_capacity(capacity);
    zstd::bulk::Decompressor::new()?.decompress_to_buffer(chunk, &mut out)?;
    Ok(Cow::Owned(out))
}

#[cfg(not(feature = "zstd-compression"))]
fn decompress_chunk(chunk: &[u8], is_zstd: bool) -> io::Result<Cow<'_, [u8]>> {
    if is_zstd {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "zstd-compression feature is not enabled",
        ));
    }
    Ok(Cow::Borrowed(chunk))
}

fn read_vint(data: &mut &[u8]) -> u64 {
    let (consumed, value) = vint::deserialize_read(data);
    *data = &data[consumed..];
    value
}

fn substring_trigram_ids(substrings: &[impl AsRef<[u8]>]) -> impl Iterator<Item = u16> + '_ {
    substrings
        .iter()
        .flat_map(|substring| substring.as_ref().windows(3))
        .filter_map(|w| trigram_to_id([w[0], w[1], w[2]]))
}

pub(crate) fn contains_trigram(substrings: &[impl AsRef<[u8]>]) -> bool {
    substring_trigram_ids(substrings).next().is_some()
}

/// Maps stored trigrams to the SSTable block IDs containing them.
///
/// Each stored trigram lists every SSTable block containing it. Trigrams omitted from the
/// table are ignored when filtering blocks.
#[derive(Debug)]
pub(crate) struct TrigramBlockIndex<'a> {
    chunks: &'a [u8],
    is_zstd: bool,
    chunk_offsets: Vec<u32>,
    trigram_to_chunk: Vec<u8>,
}

impl<'a> TrigramBlockIndex<'a> {
    pub(crate) fn open(bytes: &'a [u8]) -> io::Result<Self> {
        let (body, footer) = bytes.split_at(bytes.len() - 5);
        let chunk_table_len = u32::deserialize(&mut &footer[..4])? as usize;
        let is_zstd = parse_compression_tag(footer[4])?;
        let (chunks, compressed_chunk_table) = body.split_at(body.len() - chunk_table_len);

        let chunk_table_bytes = decompress_chunk(compressed_chunk_table, is_zstd)?;
        let mut cursor = chunk_table_bytes.as_ref();
        Ok(Self {
            chunks,
            is_zstd,
            chunk_offsets: Vec::<u32>::deserialize(&mut cursor)?,
            trigram_to_chunk: Vec::<u8>::deserialize(&mut cursor)?,
        })
    }

    /// Returns the sorted SSTable block IDs that contain every stored trigram across `substrings`,
    /// or `None` when none of those trigrams are stored.
    pub(crate) fn candidate_block_ids(
        &self,
        substrings: &[impl AsRef<[u8]>],
    ) -> io::Result<Option<Vec<u32>>> {
        let mut trigrams_by_chunk: Vec<(u8, u16)> = substring_trigram_ids(substrings)
            .filter_map(|trigram_id| {
                let chunk_idx = self.trigram_to_chunk[trigram_id as usize];
                (chunk_idx != NO_CHUNK).then_some((chunk_idx, trigram_id))
            })
            .collect();
        trigrams_by_chunk.sort_unstable();
        trigrams_by_chunk.dedup();

        let mut chunk_groups = trigrams_by_chunk.chunk_by(|a, b| a.0 == b.0);
        let Some(first_chunk_trigrams) = chunk_groups.next() else {
            return Ok(None);
        };
        let mut candidates = self.candidate_block_ids_in_chunk(first_chunk_trigrams)?;
        for chunk_trigrams in chunk_groups {
            if candidates.len() <= 1 {
                break;
            }
            intersect_sorted(
                &mut candidates,
                &self.candidate_block_ids_in_chunk(chunk_trigrams)?,
            );
        }
        Ok(Some(candidates))
    }

    fn candidate_block_ids_in_chunk(&self, wanted_trigrams: &[(u8, u16)]) -> io::Result<Vec<u32>> {
        let chunk_idx = wanted_trigrams[0].0 as usize;
        let start = self.chunk_offsets[chunk_idx] as usize;
        let end = self.chunk_offsets[chunk_idx + 1] as usize;
        let chunk_bytes = decompress_chunk(&self.chunks[start..end], self.is_zstd)?;
        let mut cursor = chunk_bytes.as_ref();
        let mut candidates: Option<Vec<u32>> = None;
        let mut block_ids = Vec::new();
        while !cursor.is_empty() {
            let trigram_id = u16::from_le_bytes([cursor[0], cursor[1]]);
            cursor = &cursor[2..];
            let encoded_len = read_vint(&mut cursor) as usize;
            let (mut encoded, rest) = cursor.split_at(encoded_len);
            cursor = rest;
            if !wanted_trigrams
                .iter()
                .any(|&(_, wanted)| wanted == trigram_id)
            {
                continue;
            }
            block_ids.clear();
            let mut prev = 0u32;
            while !encoded.is_empty() {
                prev += read_vint(&mut encoded) as u32;
                block_ids.push(prev);
            }
            match &mut candidates {
                None => candidates = Some(block_ids.clone()),
                Some(acc) => intersect_sorted(acc, &block_ids),
            }
            if candidates.as_ref().is_some_and(|c| c.len() <= 1) {
                break;
            }
        }
        Ok(candidates.unwrap_or_default())
    }
}

fn intersect_sorted(left: &mut Vec<u32>, right: &[u32]) {
    let mut right_idx = 0;
    left.retain(|&block_id| {
        while right_idx < right.len() && right[right_idx] < block_id {
            right_idx += 1;
        }
        right.get(right_idx) == Some(&block_id)
    });
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::future::Future;
    use std::ops::Range;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use common::file_slice::{FileHandle, FileSlice};
    use common::{HasLen, OwnedBytes};
    use futures_util::FutureExt;
    use tantivy_fst::Automaton;
    use tantivy_fst::automaton::Subsequence;

    use super::*;
    use crate::{Dictionary, MonotonicU64SSTable, SSTable, Streamer};

    #[derive(Debug)]
    struct CountingHandle {
        bytes: OwnedBytes,
        bytes_read: AtomicUsize,
    }

    impl HasLen for CountingHandle {
        fn len(&self) -> usize {
            self.bytes.len()
        }
    }

    impl FileHandle for CountingHandle {
        fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
            self.bytes_read.fetch_add(range.len(), Ordering::Relaxed);
            Ok(self.bytes.slice(range))
        }

        fn read_bytes_async<'life0, 'async_trait>(
            &'life0 self,
            range: Range<usize>,
        ) -> Pin<Box<dyn Future<Output = io::Result<OwnedBytes>> + Send + 'async_trait>>
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move { self.read_bytes(range) })
        }
    }

    fn build_test_sstable(options: Option<SSTableTrigramIndexOptions>) -> Vec<u8> {
        let mut keys: Vec<String> = (0..40usize)
            .flat_map(|g| {
                (0..80usize).map(move |i| {
                    let suffix = match (g, i) {
                        (3, 5) | (27, 11) => "_datadog",
                        (12, 7) => "_98765",
                        (31, 9) => "_gamma",
                        _ if g % 2 == 0 && i == 0 => "_common",
                        _ => "",
                    };
                    format!("grp{g:02}_{i:03}_payload{suffix}")
                })
            })
            .collect();
        keys.sort();

        let mut bytes = Vec::new();
        let mut writer = MonotonicU64SSTable::writer(&mut bytes);
        writer.set_block_len(256);
        if let Some(options) = options {
            let mut trigram_counts = vec![100u32; NUM_TRIGRAMS];
            for tri in [*b"dat", *b"dog", *b"987", *b"gam"] {
                trigram_counts[trigram_to_id(tri).unwrap() as usize] = 10_000;
            }
            writer.enable_trigram_index(options, trigram_counts);
        }
        for (i, key) in keys.iter().enumerate() {
            writer.insert_key(key.as_bytes()).unwrap();
            writer.insert_value(&(i as u64)).unwrap();
        }
        writer.finish().unwrap();
        bytes
    }

    fn collect<A: Automaton>(
        mut s: Streamer<'_, MonotonicU64SSTable, A>,
    ) -> Vec<(Vec<u8>, u64, u64)>
    where A::State: Clone {
        std::iter::from_fn(|| {
            s.advance()
                .then(|| (s.key().to_vec(), *s.value(), s.term_ord()))
        })
        .collect()
    }

    #[test]
    fn test_trigram_to_id() {
        let mut seen = HashSet::with_capacity(NUM_TRIGRAMS);
        for range in [b'a'..=b'z', b'0'..=b'9'] {
            for a in range.clone() {
                for b in range.clone() {
                    for c in range.clone() {
                        let id = trigram_to_id([a, b, c]).unwrap();
                        assert!((id as usize) < NUM_TRIGRAMS && seen.insert(id));
                    }
                }
            }
        }
        assert_eq!(seen.len(), NUM_TRIGRAMS);
        assert_eq!(trigram_to_id(*b"FoO"), trigram_to_id(*b"foo"));
        for invalid in [*b"a1b", *b"a b", *b"a_b"] {
            assert_eq!(trigram_to_id(invalid), None);
        }
    }

    #[test]
    fn test_trigram_index_sync_async_bounds_and_without_keys() {
        let bytes = build_test_sstable(Some(SSTableTrigramIndexOptions {
            max_size_percent: 50,
            max_occurrence_percent: 25,
        }));
        let handle = Arc::new(CountingHandle {
            bytes: OwnedBytes::new(bytes),
            bytes_read: AtomicUsize::new(0),
        });
        let dict = Dictionary::<MonotonicU64SSTable>::open(FileSlice::new(handle.clone())).unwrap();
        let trigram_len = dict.trigram_index_slice.as_ref().unwrap().len();

        for sub in ["datadog", "98765", "common", "da", "a1_b2", "dat_gam"] {
            handle.bytes_read.store(0, Ordering::Relaxed);
            let expected = collect(dict.search(Subsequence::new(sub)).into_stream().unwrap());
            let unpruned = handle.bytes_read.swap(0, Ordering::Relaxed);

            let sync = collect(
                dict.search(Subsequence::new(sub))
                    .filter_blocks_by_substring(sub)
                    .into_stream()
                    .unwrap(),
            );
            let pruned = handle.bytes_read.swap(0, Ordering::Relaxed);
            let async_hits = collect(
                dict.search(Subsequence::new(sub))
                    .filter_blocks_by_substring(sub)
                    .into_stream_async()
                    .now_or_never()
                    .unwrap()
                    .unwrap(),
            );
            assert_eq!(sync, expected, "{sub}");
            assert_eq!(async_hits, expected, "{sub}");
            if sub == "datadog" {
                assert_eq!(sync.len(), 2);
                assert!(pruned - trigram_len < unpruned / 3);
            } else if matches!(sub, "da" | "a1_b2") {
                assert_eq!(pruned, unpruned);
            }
        }

        let bounded = collect(
            dict.search(Subsequence::new("datadog"))
                .ge(b"grp10")
                .lt(b"grp30")
                .filter_blocks_by_substring("datadog")
                .into_stream()
                .unwrap(),
        );
        assert_eq!(bounded.len(), 1);
        assert_eq!(bounded[0].1, bounded[0].2);

        let range_hits = collect(
            dict.range()
                .filter_blocks_by_substring("datadog")
                .into_stream()
                .unwrap(),
        );
        assert!(range_hits.len() < dict.num_terms() / 4);
        assert!(range_hits.iter().all(|(_, val, ord)| val == ord));

        let mut no_keys = dict
            .search(Subsequence::new("datadog"))
            .filter_blocks_by_substring("datadog")
            .without_keys()
            .into_stream()
            .unwrap();
        let mut count = 0;
        while no_keys.advance() {
            assert_eq!(*no_keys.value(), no_keys.term_ord());
            count += 1;
        }
        assert_eq!(count, 2);

        // 1-block range skips fetching the trigram index slice.
        handle.bytes_read.store(0, Ordering::Relaxed);
        let expected_narrow = collect(dict.prefix_range(b"grp12_000").into_stream().unwrap());
        let narrow_bytes = handle.bytes_read.swap(0, Ordering::Relaxed);
        assert_eq!(
            collect(
                dict.prefix_range(b"grp12_000")
                    .filter_blocks_by_substring("grp")
                    .into_stream()
                    .unwrap()
            ),
            expected_narrow,
        );
        assert_eq!(
            collect(
                dict.prefix_range(b"grp12_000")
                    .filter_blocks_by_substring("grp")
                    .into_stream_async()
                    .now_or_never()
                    .unwrap()
                    .unwrap()
            ),
            expected_narrow,
        );
        assert_eq!(
            handle.bytes_read.swap(0, Ordering::Relaxed),
            2 * narrow_bytes
        );
    }

    #[test]
    fn test_trigram_index_size_budget_multi_chunk_and_v3_fallback() {
        let stored_count = |bytes: &[u8]| {
            TrigramBlockIndex::open(bytes)
                .unwrap()
                .trigram_to_chunk
                .iter()
                .filter(|&&c| c != NO_CHUNK)
                .count()
        };

        // Multi-chunk build stops once compressed chunks reach max_size_percent of the SSTable.
        let mut builder = TrigramBlockIndexBuilder::new(
            SSTableTrigramIndexOptions::default(),
            vec![1; NUM_TRIGRAMS],
        );
        for block_id in 0..6_000u32 {
            for offset in 0..20u32 {
                let id = (block_id.wrapping_mul(2_654_435_761)
                    ^ offset.wrapping_mul(2_246_822_519))
                    % 2_000;
                builder.add_key(&[
                    b'a' + (id % 26) as u8,
                    b'a' + ((id / 26) % 26) as u8,
                    b'a' + ((id / 676) % 26) as u8,
                ]);
            }
            builder.finish_block();
        }
        let (multi_chunk, counts_bytes) = builder.finish(1_000_000).unwrap().unwrap();
        let index = TrigramBlockIndex::open(&multi_chunk).unwrap();
        assert!(index.chunk_offsets.len() > 2 && stored_count(&multi_chunk) < 2_000);
        assert_eq!(
            index.candidate_block_ids(&[b"AAA"]).unwrap(),
            index.candidate_block_ids(&[b"aaa"]).unwrap()
        );
        assert_eq!(
            decode_trigram_counts(&counts_bytes).unwrap(),
            vec![1; NUM_TRIGRAMS]
        );

        // 0% size budget still stores 1 trigram; 0% occurrence omits index while keeping counts.
        let open_dict = |opts| {
            Dictionary::<MonotonicU64SSTable>::from_bytes(OwnedBytes::new(build_test_sstable(opts)))
                .unwrap()
        };
        let dat_id = trigram_to_id(*b"dat").unwrap() as usize;
        let tiny = open_dict(Some(SSTableTrigramIndexOptions {
            max_size_percent: 0,
            max_occurrence_percent: 25,
        }));
        assert_eq!(
            stored_count(
                &tiny
                    .trigram_index_slice
                    .as_ref()
                    .unwrap()
                    .read_bytes()
                    .unwrap()
            ),
            1
        );
        assert_eq!(tiny.trigram_counts().unwrap().unwrap()[dat_id], 10_000);

        let no_eligible = open_dict(Some(SSTableTrigramIndexOptions {
            max_size_percent: 50,
            max_occurrence_percent: 0,
        }));
        assert!(no_eligible.trigram_index_slice.is_none());
        assert_eq!(
            no_eligible.trigram_counts().unwrap().unwrap()[dat_id],
            10_000
        );

        // Disabled trigram index falls back to v3.
        let disabled_bytes = build_test_sstable(None);
        assert_eq!(
            u32::from_le_bytes(
                disabled_bytes[disabled_bytes.len() - 4..]
                    .try_into()
                    .unwrap()
            ),
            3
        );
        let disabled =
            Dictionary::<MonotonicU64SSTable>::from_bytes(OwnedBytes::new(disabled_bytes)).unwrap();
        assert!(
            disabled.trigram_index_slice.is_none() && disabled.trigram_counts().unwrap().is_none()
        );
    }
}
