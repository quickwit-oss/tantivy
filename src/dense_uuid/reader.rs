use std::collections::BTreeMap;
use std::io;
use std::ops::{Range, RangeInclusive};
use std::sync::Arc;

use columnar::ColumnValues;

use crate::{DocId, TantivyError};

/// Largest deleted-ID hole bridged with a dead run before opening a new group.
const MAX_GAP: u128 = 10_000_000;

/// One run-length encoded entry in a segment's [`DenseUuidReader`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DenseUuidRun {
    /// Index into `id_starts`.
    pub start_idx: u16,
    /// `true` emits `len` local `DocId`s; `false` advances the sequence counter past holes.
    pub is_alive: bool,
    /// Number of consecutive IDs in this run (`> 0`).
    pub len: u32,
}

/// Reader for a segment's generated `DenseUuid` field values.
///
/// Internally stores `id_starts` plus `(start_idx, is_alive, len)` runs ordered by
/// local `DocId`, supporting stacked merges, deletes, and `sort_by_field` interleaved merges.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DenseUuidReader {
    id_starts: Vec<u128>,
    /// Inclusive upper bound (`last_alive_id`) for each entry in `id_starts` (fast rejection).
    id_maxes: Vec<u128>,
    runs: Vec<DenseUuidRun>,
    num_docs: u32,
    min_id: u128,
    max_id: u128,
}

/// Stateful cursor for amortized `O(1)` sequential or sorted-batch `doc_id -> dense_uuid` reads.
#[derive(Clone, Debug)]
pub(crate) struct DenseUuidCursor {
    reader: Arc<DenseUuidReader>,
    run_idx: usize,
    first_doc_id: DocId,
    next_ids: Vec<u128>,
}

impl DenseUuidCursor {
    pub(crate) fn new(reader: Arc<DenseUuidReader>) -> Self {
        let next_ids = reader.id_starts.clone();
        Self {
            reader,
            run_idx: 0,
            first_doc_id: 0,
            next_ids,
        }
    }

    fn reset(&mut self) {
        self.run_idx = 0;
        self.first_doc_id = 0;
        self.next_ids.copy_from_slice(&self.reader.id_starts);
    }

    /// Returns `(start_idx, delta_from_id_start, global_id)` for `doc_id`.
    ///
    /// Amortized `O(1)` when called with non-decreasing `doc_id`s.
    #[inline]
    pub(crate) fn get_entry(&mut self, doc_id: DocId) -> (u16, u128, u128) {
        debug_assert!(doc_id < self.reader.num_docs);
        if doc_id < self.first_doc_id {
            self.reset();
        }
        loop {
            let run = self.reader.runs[self.run_idx];
            let next_id = &mut self.next_ids[usize::from(run.start_idx)];
            if run.is_alive {
                let delta = doc_id - self.first_doc_id;
                if delta < run.len {
                    let id = *next_id + u128::from(delta);
                    let start_delta = id - self.reader.id_starts[usize::from(run.start_idx)];
                    return (run.start_idx, start_delta, id);
                }
                self.first_doc_id += run.len;
            }
            *next_id += u128::from(run.len);
            self.run_idx += 1;
        }
    }

    #[inline]
    pub(crate) fn get(&mut self, doc_id: DocId) -> u128 {
        self.get_entry(doc_id).2
    }
}

/// Single-pass encoder turning a stream of alive `dense_uuid`s (in merged `doc_id` order)
/// into a [`DenseUuidReader`].
pub(crate) struct DenseUuidEncoder {
    id_starts: Vec<u128>,
    runs: Vec<DenseUuidRun>,
    /// Next expected `dense_uuid` -> `start_idx`.
    start_by_next_id: BTreeMap<u128, u16>,
}

impl DenseUuidEncoder {
    pub(crate) fn new() -> Self {
        Self {
            id_starts: Vec::new(),
            runs: Vec::new(),
            start_by_next_id: BTreeMap::new(),
        }
    }

    /// Pushes a contiguous alive range `start..start + len`.
    pub(crate) fn push_range(&mut self, start: u128, len: u32) -> crate::Result<()> {
        if len == 0 {
            return Ok(());
        }
        let end = start.checked_add(u128::from(len)).ok_or_else(|| {
            TantivyError::InvalidArgument("DenseUuid range overflows u128".to_string())
        })?;
        let start_idx = match self.closest_start(start) {
            Some((next_id, start_idx)) => {
                self.start_by_next_id.remove(&next_id);
                let gap = (start - next_id) as u32;
                if gap > 0 {
                    self.push_run(start_idx, false, gap);
                }
                start_idx
            }
            None => {
                let new_idx = u16::try_from(self.id_starts.len()).map_err(|_| {
                    TantivyError::InvalidArgument(
                        "DenseUuid exceeded maximum of 65535 id_starts in a single segment"
                            .to_string(),
                    )
                })?;
                self.id_starts.push(start);
                new_idx
            }
        };
        self.push_run(start_idx, true, len);
        self.start_by_next_id.insert(end, start_idx);
        Ok(())
    }

    fn closest_start(&self, id: u128) -> Option<(u128, u16)> {
        let (&next_id, &start_idx) = self.start_by_next_id.range(..=id).next_back()?;
        if id - next_id >= MAX_GAP {
            return None;
        }
        Some((next_id, start_idx))
    }

    fn push_run(&mut self, start_idx: u16, is_alive: bool, len: u32) {
        if let Some(last) = self.runs.last_mut() {
            if last.start_idx == start_idx && last.is_alive == is_alive {
                if let Some(merged) = last.len.checked_add(len) {
                    last.len = merged;
                    return;
                }
            }
        }
        self.runs.push(DenseUuidRun {
            start_idx,
            is_alive,
            len,
        });
    }

    pub(crate) fn finish(self) -> io::Result<DenseUuidReader> {
        DenseUuidReader::from_runs(self.id_starts, self.runs)
    }
}

impl DenseUuidReader {
    /// Builds a `DenseUuidReader` for a single gen-0 segment (`id_start..id_start + num_docs`).
    pub fn single(id_start: u128, num_docs: u32) -> io::Result<Self> {
        if num_docs == 0 {
            return Self::from_runs(Vec::new(), Vec::new());
        }
        Self::from_runs(
            vec![id_start],
            vec![DenseUuidRun {
                start_idx: 0,
                is_alive: true,
                len: num_docs,
            }],
        )
    }

    /// Builds a `DenseUuidReader` from stacked `(id_start, num_docs)` pairs.
    pub fn from_ranges(raw_ranges: Vec<(u128, u32)>) -> Self {
        let mut encoder = DenseUuidEncoder::new();
        for (id_start, num_docs) in raw_ranges {
            encoder
                .push_range(id_start, num_docs)
                .expect("from_ranges input exceeded DenseUuid limits");
        }
        encoder
            .finish()
            .expect("from_ranges produced invalid DenseUuidReader")
    }

    /// Validates and builds a `DenseUuidReader` from raw `(id_starts, runs)`.
    pub fn from_runs(id_starts: Vec<u128>, runs: Vec<DenseUuidRun>) -> io::Result<Self> {
        let num_starts = id_starts.len();
        if num_starts > usize::from(u16::MAX) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "DenseUuidReader id_starts count exceeds u16::MAX",
            ));
        }
        let mut next_ids: Vec<Option<u128>> = id_starts.iter().copied().map(Some).collect();
        let mut id_maxes = id_starts.clone();
        let mut num_docs: u32 = 0;
        let mut min_id = u128::MAX;
        let mut max_id = 0u128;

        for run in &runs {
            if run.len == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "DenseUuidReader encountered zero-length run",
                ));
            }
            let idx = usize::from(run.start_idx);
            if idx >= num_starts {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "DenseUuidReader run start_idx out of bounds",
                ));
            }
            let start = next_ids[idx].ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "DenseUuidReader u128 ID overflow",
                )
            })?;
            let end_inclusive = start.checked_add(u128::from(run.len - 1)).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "DenseUuidReader u128 ID overflow",
                )
            })?;
            next_ids[idx] = end_inclusive.checked_add(1);

            if run.is_alive {
                num_docs = num_docs.checked_add(run.len).ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidData,
                        "DenseUuidReader doc count overflow",
                    )
                })?;
                if start < min_id {
                    min_id = start;
                }
                if end_inclusive > max_id {
                    max_id = end_inclusive;
                }
                if end_inclusive > id_maxes[idx] {
                    id_maxes[idx] = end_inclusive;
                }
            }
        }

        if num_docs == 0 {
            min_id = 0;
        }

        Ok(Self {
            id_starts,
            id_maxes,
            runs,
            num_docs,
            min_id,
            max_id,
        })
    }

    /// Returns the starting IDs for this segment.
    pub fn id_starts(&self) -> &[u128] {
        &self.id_starts
    }

    /// Returns the inclusive max alive ID for each entry in `id_starts`.
    pub(crate) fn id_maxes(&self) -> &[u128] {
        &self.id_maxes
    }

    /// Returns the run-length encoded runs.
    pub fn runs(&self) -> &[DenseUuidRun] {
        &self.runs
    }

    /// Returns the total number of documents covered.
    pub fn max_doc(&self) -> DocId {
        self.num_docs
    }

    /// First starting ID, if non-empty.
    pub fn first_id_start(&self) -> Option<u128> {
        self.id_starts.first().copied()
    }

    pub(crate) fn cursor(self: &Arc<Self>) -> DenseUuidCursor {
        DenseUuidCursor::new(Arc::clone(self))
    }

    /// Returns the `u128` ID for `doc_id`.
    pub fn get(&self, doc_id: DocId) -> u128 {
        debug_assert!(doc_id < self.num_docs);
        if self.runs.len() == 1 && self.runs[0].is_alive {
            return self.id_starts[usize::from(self.runs[0].start_idx)] + u128::from(doc_id);
        }
        let mut next_ids = self.id_starts.clone();
        let mut first_doc_id: DocId = 0;
        for run in &self.runs {
            let idx = usize::from(run.start_idx);
            if run.is_alive {
                let delta = doc_id - first_doc_id;
                if delta < run.len {
                    return next_ids[idx] + u128::from(delta);
                }
                first_doc_id += run.len;
            }
            next_ids[idx] += u128::from(run.len);
        }
        panic!("doc_id {doc_id} out of bounds (max_doc={})", self.num_docs);
    }

    /// Returns the `DocId` matching `target`, if present in this segment.
    ///
    /// Fast-rejects segments where no `[id_start, id_max]` contains `target`, then scans `runs`.
    pub fn find_doc_id(&self, target: u128) -> Option<DocId> {
        if self.num_docs == 0 || target < self.min_id || target > self.max_id {
            return None;
        }
        if self.runs.len() == 1 && self.runs[0].is_alive {
            let start = self.id_starts[usize::from(self.runs[0].start_idx)];
            let delta = target.checked_sub(start)?;
            return (delta < u128::from(self.runs[0].len)).then_some(delta as DocId);
        }
        let maybe_present = self
            .id_starts
            .iter()
            .zip(&self.id_maxes)
            .any(|(&lo, &hi)| target >= lo && target <= hi);
        if !maybe_present {
            return None;
        }

        let mut next_ids = self.id_starts.clone();
        let mut first_doc_id: DocId = 0;
        for run in &self.runs {
            let idx = usize::from(run.start_idx);
            let start = next_ids[idx];
            let end_inclusive = start + u128::from(run.len - 1);
            next_ids[idx] = end_inclusive.wrapping_add(1);
            if !run.is_alive {
                // A dead run does not prove `target` is absent: another start_idx may emit it.
                continue;
            }
            if target >= start && target <= end_inclusive {
                return Some(first_doc_id + (target - start) as DocId);
            }
            first_doc_id += run.len;
        }
        None
    }

    /// Appends all `DocId`s within `doc_id_range` whose ID falls in `value_range`.
    pub fn find_doc_ids_in_range(
        &self,
        value_range: RangeInclusive<u128>,
        doc_id_range: Range<DocId>,
        hits: &mut Vec<DocId>,
    ) {
        let q_lo = *value_range.start();
        let q_hi = *value_range.end();
        let doc_end = doc_id_range.end.min(self.num_docs);
        if self.num_docs == 0
            || q_lo > q_hi
            || q_hi < self.min_id
            || q_lo > self.max_id
            || doc_id_range.start >= doc_end
        {
            return;
        }
        let mut next_ids = self.id_starts.clone();
        let mut first_doc_id: DocId = 0;
        for run in &self.runs {
            if first_doc_id >= doc_end {
                break;
            }
            let idx = usize::from(run.start_idx);
            let id_start = next_ids[idx];
            let id_end = id_start + u128::from(run.len - 1);
            next_ids[idx] = id_end.wrapping_add(1);
            if !run.is_alive {
                continue;
            }
            let run_doc_end = first_doc_id + run.len;
            if run_doc_end > doc_id_range.start {
                let lo = q_lo.max(id_start);
                let hi = q_hi.min(id_end);
                if lo <= hi {
                    let hit_start =
                        (first_doc_id + (lo - id_start) as DocId).max(doc_id_range.start);
                    let hit_end = (first_doc_id + (hi - id_start) as DocId + 1).min(doc_end);
                    if hit_start < hit_end {
                        hits.extend(hit_start..hit_end);
                    }
                }
            }
            first_doc_id = run_doc_end;
        }
    }

    /// Iterates all alive `(start_id, len)` runs in `doc_id` order.
    pub(crate) fn iter_alive_ranges(&self) -> impl Iterator<Item = (u128, u32)> + '_ {
        let mut next_ids = self.id_starts.clone();
        self.runs.iter().filter_map(move |run| {
            let idx = usize::from(run.start_idx);
            let start = next_ids[idx];
            next_ids[idx] = start.wrapping_add(u128::from(run.len));
            run.is_alive.then_some((start, run.len))
        })
    }
}

impl ColumnValues<u128> for DenseUuidReader {
    #[inline]
    fn get_val(&self, idx: u32) -> u128 {
        self.get(idx)
    }

    fn get_vals(&self, indexes: &[u32], output: &mut [u128]) {
        assert_eq!(indexes.len(), output.len());
        if indexes.is_empty() {
            return;
        }
        if self.runs.len() == 1 && self.runs[0].is_alive {
            let base = self.id_starts[usize::from(self.runs[0].start_idx)];
            for (out, &idx) in output.iter_mut().zip(indexes) {
                *out = base + u128::from(idx);
            }
            return;
        }
        let mut run_idx = 0usize;
        let mut first_doc_id: DocId = 0;
        let mut next_ids = self.id_starts.clone();
        for (out, &doc_id) in output.iter_mut().zip(indexes) {
            if doc_id < first_doc_id {
                run_idx = 0;
                first_doc_id = 0;
                next_ids.copy_from_slice(&self.id_starts);
            }
            loop {
                let run = self.runs[run_idx];
                let next_id = &mut next_ids[usize::from(run.start_idx)];
                if run.is_alive {
                    let delta = doc_id - first_doc_id;
                    if delta < run.len {
                        *out = *next_id + u128::from(delta);
                        break;
                    }
                    first_doc_id += run.len;
                }
                *next_id += u128::from(run.len);
                run_idx += 1;
            }
        }
    }

    fn iter(&self) -> Box<dyn Iterator<Item = u128> + '_> {
        Box::new(
            self.iter_alive_ranges()
                .flat_map(|(start, len)| (0..len).map(move |off| start + u128::from(off))),
        )
    }

    fn get_row_ids_for_value_range(
        &self,
        value_range: RangeInclusive<u128>,
        row_id_range: Range<u32>,
        row_id_hits: &mut Vec<u32>,
    ) {
        self.find_doc_ids_in_range(value_range, row_id_range, row_id_hits);
    }

    fn min_value(&self) -> u128 {
        self.min_id
    }

    fn max_value(&self) -> u128 {
        self.max_id
    }

    fn num_vals(&self) -> u32 {
        self.num_docs
    }
}
