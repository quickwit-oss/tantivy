use std::io::{self, Write};
use std::ops::{Range, RangeInclusive};

use common::{BinarySerializable, OwnedBytes, VInt};

use super::CompactHit;
use crate::RowId;
use crate::column_values::ColumnValues;

/// Minimum average run length required to select `LinearRuns` over `CompactSpace`.
/// Each run takes ~17-20 B (~150 bits), so avg run >= 128 guarantees <= ~1.25 bits/val.
const MIN_AVG_RUN_LEN: usize = 128;

/// Run count threshold after which `detect_runs` checks the running average and bails out early
/// on non-sequential data instead of scanning the entire column.
const EARLY_BAILOUT_RUNS: usize = 1_024;

/// One contiguous `+1` run: `val[start_row + k] = offset + k` for `0 <= k < count`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Run {
    pub(crate) start_row: RowId,
    pub(crate) count: u32,
    pub(crate) offset: u128,
}

impl Run {
    #[inline]
    fn end_val(&self) -> u128 {
        self.offset + (self.count - 1) as u128
    }
}

/// Detects contiguous `+1` runs `(offset, count)` in a single pass.
///
/// Returns `Some((runs, num_vals))` only when the average run length is at least
/// [`MIN_AVG_RUN_LEN`]. Bails out early once [`EARLY_BAILOUT_RUNS`] runs are observed if
/// the running average is well below [`MIN_AVG_RUN_LEN`].
pub(crate) fn detect_runs(iter: impl Iterator<Item = u128>) -> Option<(Vec<(u128, u32)>, u32)> {
    let mut runs: Vec<(u128, u32)> = Vec::new();
    let mut num_vals = 0u32;
    for val in iter {
        num_vals = num_vals.checked_add(1)?;
        if let Some((offset, count)) = runs.last_mut()
            && offset.checked_add(*count as u128) == Some(val)
        {
            *count += 1;
            continue;
        }
        runs.push((val, 1));
        if runs.len() >= EARLY_BAILOUT_RUNS
            && (num_vals as u64) < (runs.len() as u64) * (MIN_AVG_RUN_LEN as u64 / 2)
        {
            return None;
        }
    }
    if (num_vals as usize) < MIN_AVG_RUN_LEN || runs.len() > num_vals as usize / MIN_AVG_RUN_LEN {
        return None;
    }
    Some((runs, num_vals))
}

/// Serializes `(offset, count)` pairs directly.
pub(crate) fn serialize_runs(runs: &[(u128, u32)], wrt: &mut impl Write) -> io::Result<()> {
    VInt(runs.len() as u64).serialize(wrt)?;
    for &(offset, count) in runs {
        offset.serialize(wrt)?;
        VInt(count as u64).serialize(wrt)?;
    }
    Ok(())
}

/// Fast-field reader storing `u128` values as a table of `(offset, count)` runs.
#[derive(Debug, Clone)]
pub(crate) struct LinearRunsDecompressor {
    /// Runs in ascending `start_row` order (partitioning `0..num_vals`).
    runs: Vec<Run>,
    min_value: u128,
    max_value: u128,
    num_vals: u32,
}

impl LinearRunsDecompressor {
    pub(crate) fn open(mut data: OwnedBytes) -> io::Result<Self> {
        let num_runs_u64 = VInt::deserialize(&mut data)?.0;
        let num_runs = usize::try_from(num_runs_u64).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "LinearRunsDecompressor run count overflow",
            )
        })?;
        if num_runs == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "LinearRunsDecompressor invalid run count",
            ));
        }

        let mut runs = Vec::with_capacity(num_runs.min(data.len() / std::mem::size_of::<u128>()));
        let mut start_row: RowId = 0;
        let mut min_value = u128::MAX;
        let mut max_value = 0u128;

        for _ in 0..num_runs {
            let offset = u128::deserialize(&mut data)?;
            let count = u32::try_from(VInt::deserialize(&mut data)?.0).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "LinearRunsDecompressor run count exceeds u32::MAX",
                )
            })?;
            if count == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "LinearRunsDecompressor encountered zero-length run",
                ));
            }
            let end_val = offset.checked_add((count - 1) as u128).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "LinearRunsDecompressor u128 overflow",
                )
            })?;
            min_value = min_value.min(offset);
            max_value = max_value.max(end_val);
            runs.push(Run {
                start_row,
                count,
                offset,
            });
            start_row = start_row.checked_add(count).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "LinearRunsDecompressor row overflow",
                )
            })?;
        }
        if !data.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "LinearRunsDecompressor unexpected trailing bytes",
            ));
        }

        Ok(Self {
            runs,
            min_value,
            max_value,
            num_vals: start_row,
        })
    }

    #[inline]
    fn find_run_idx(&self, doc: RowId) -> usize {
        let pos = self.runs.partition_point(|r| r.start_row <= doc);
        debug_assert!(pos > 0);
        pos - 1
    }
}

impl ColumnValues<u128> for LinearRunsDecompressor {
    #[inline]
    fn get_val(&self, doc: RowId) -> u128 {
        debug_assert!(doc < self.num_vals);
        let run = &self.runs[self.find_run_idx(doc)];
        run.offset + (doc - run.start_row) as u128
    }

    #[inline]
    fn min_value(&self) -> u128 {
        self.min_value
    }

    #[inline]
    fn max_value(&self) -> u128 {
        self.max_value
    }

    #[inline]
    fn num_vals(&self) -> u32 {
        self.num_vals
    }

    fn iter(&self) -> Box<dyn Iterator<Item = u128> + '_> {
        Box::new(self.runs.iter().flat_map(|r| r.offset..=r.end_val()))
    }

    fn get_row_ids_for_value_range(
        &self,
        value_range: RangeInclusive<u128>,
        row_id_range: Range<RowId>,
        row_id_hits: &mut Vec<RowId>,
    ) {
        if value_range.is_empty() {
            return;
        }
        let row_end = row_id_range.end.min(self.num_vals);
        if row_id_range.start >= row_end {
            return;
        }
        let from_value = *value_range.start();
        let to_value = *value_range.end();
        if to_value < self.min_value || from_value > self.max_value {
            return;
        }

        let start_idx = self.find_run_idx(row_id_range.start);
        // Linear scan over runs overlapping `row_id_range`. Could be sped up with an
        // interval tree built at `open()`, but not worth the complexity while run counts are low.
        for run in &self.runs[start_idx..] {
            if run.start_row >= row_end {
                break;
            }
            let run_end_value = run.end_val();
            if run.offset > to_value || run_end_value < from_value {
                continue;
            }
            let overlap_val_start = from_value.max(run.offset);
            let overlap_val_end = to_value.min(run_end_value);

            let matched_start_row =
                (run.start_row + (overlap_val_start - run.offset) as u32).max(row_id_range.start);
            let matched_end_row =
                (run.start_row + (overlap_val_end - run.offset) as u32 + 1).min(row_end);
            if matched_start_row < matched_end_row {
                row_id_hits.extend(matched_start_row..matched_end_row);
            }
        }
    }
}

/// One merged disjoint value interval mapped into compact `u32` space (`1..=max_compact`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CompactRange {
    value_start: u128,
    value_end: u128,
    compact_start: u32,
}

/// Compact-u64 view over [`LinearRunsDecompressor`] so `open_u128_as_compact_u64`
/// (used by Tantivy aggregations) works transparently without changing aggregation APIs.
#[derive(Debug, Clone)]
pub(crate) struct LinearRunsCompactU64 {
    inner: LinearRunsDecompressor,
    /// Merged disjoint sorted value intervals. Compact space starts at 1 (0 is reserved for null).
    compact_ranges: Vec<CompactRange>,
    /// Precomputed `compact_start` for each run in `inner.runs`.
    run_compact_base: Vec<u32>,
    max_compact: u32,
}

impl LinearRunsCompactU64 {
    pub(crate) fn open(data: OwnedBytes) -> io::Result<Self> {
        let inner = LinearRunsDecompressor::open(data)?;

        let mut sorted_intervals: Vec<(u128, u128)> = inner
            .runs
            .iter()
            .map(|run| (run.offset, run.end_val()))
            .collect();
        sorted_intervals.sort_unstable_by_key(|&(value_start, _)| value_start);

        let mut compact_ranges: Vec<CompactRange> = Vec::with_capacity(sorted_intervals.len());
        for (value_start, value_end) in sorted_intervals {
            if let Some(prev) = compact_ranges.last_mut()
                && value_start <= prev.value_end.saturating_add(1)
            {
                prev.value_end = prev.value_end.max(value_end);
            } else {
                compact_ranges.push(CompactRange {
                    value_start,
                    value_end,
                    compact_start: 0,
                });
            }
        }
        let mut next_compact = 1u64;
        for range in &mut compact_ranges {
            range.compact_start = u32::try_from(next_compact).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "compact u32 space overflow")
            })?;
            let len_u128 = (range.value_end - range.value_start)
                .checked_add(1)
                .ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "compact u32 space overflow")
                })?;
            let len = u64::try_from(len_u128).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "compact u32 space overflow")
            })?;
            next_compact = next_compact.checked_add(len).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "compact u32 space overflow")
            })?;
        }
        let max_compact = u32::try_from(next_compact - 1).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidData, "compact u32 space overflow")
        })?;

        let run_compact_base = inner
            .runs
            .iter()
            .map(|r| Self::lookup_compact(&compact_ranges, r.offset).unwrap())
            .collect();

        Ok(Self {
            inner,
            compact_ranges,
            run_compact_base,
            max_compact,
        })
    }

    fn lookup_compact(ranges: &[CompactRange], val: u128) -> Result<u32, usize> {
        ranges
            .binary_search_by(|r| {
                if val < r.value_start {
                    std::cmp::Ordering::Greater
                } else if val > r.value_end {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Equal
                }
            })
            .map(|pos| {
                let r = ranges[pos];
                r.compact_start + (val - r.value_start) as u32
            })
    }

    #[inline]
    pub(crate) fn compact_to_u128(&self, compact: u32) -> u128 {
        assert!(
            (1..=self.max_compact).contains(&compact),
            "compact value {compact} out of range 1..={}",
            self.max_compact
        );
        let pos = self
            .compact_ranges
            .binary_search_by_key(&compact, |r| r.compact_start)
            .unwrap_or_else(|e| e - 1);
        let r = self.compact_ranges[pos];
        r.value_start + (compact - r.compact_start) as u128
    }

    #[inline]
    pub(crate) fn u128_to_next_compact(&self, value: u128) -> CompactHit {
        match Self::lookup_compact(&self.compact_ranges, value) {
            Ok(compact) => CompactHit::Exact(compact),
            Err(pos) => {
                if pos >= self.compact_ranges.len() {
                    CompactHit::AfterLast
                } else {
                    CompactHit::Next(self.compact_ranges[pos].compact_start)
                }
            }
        }
    }

    #[inline]
    pub(crate) fn get_val(&self, doc: RowId) -> u64 {
        let idx = self.inner.find_run_idx(doc);
        let run = &self.inner.runs[idx];
        (self.run_compact_base[idx] + (doc - run.start_row)) as u64
    }

    #[inline]
    pub(crate) fn min_value(&self) -> u64 {
        1
    }

    #[inline]
    pub(crate) fn max_value(&self) -> u64 {
        self.max_compact as u64
    }

    #[inline]
    pub(crate) fn num_vals(&self) -> u32 {
        self.inner.num_vals
    }

    pub(crate) fn iter(&self) -> Box<dyn Iterator<Item = u64> + '_> {
        Box::new(
            self.inner
                .runs
                .iter()
                .zip(self.run_compact_base.iter())
                .flat_map(|(r, &c_base)| (c_base as u64)..(c_base as u64 + r.count as u64)),
        )
    }

    pub(crate) fn get_row_ids_for_value_range(
        &self,
        value_range: RangeInclusive<u64>,
        row_id_range: Range<RowId>,
        row_id_hits: &mut Vec<RowId>,
    ) {
        if value_range.is_empty() {
            return;
        }
        let from_compact = (*value_range.start()).max(1);
        let to_compact = (*value_range.end()).min(self.max_compact as u64);
        if from_compact > to_compact {
            return;
        }
        let u128_range =
            self.compact_to_u128(from_compact as u32)..=self.compact_to_u128(to_compact as u32);
        self.inner
            .get_row_ids_for_value_range(u128_range, row_id_range, row_id_hits);
    }
}
