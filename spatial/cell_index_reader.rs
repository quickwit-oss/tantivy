//! Cell index deserialization.
//!
//! Reads a serialized cell index from a byte slice. The footer at the end locates the dictionary,
//! and the dictionary provides random access by cell_id. The cursor provides seekable access for
//! the branch-and-bound traversal. The iterator walks cells in sorted order for merge.

use std::io;

use crate::spatial::clipped_shape::ClippedShape;
use crate::spatial::s2cell_id::S2CellId;
use crate::spatial::shape_index::{ShapeCell, CELL_FOOTER_LEN, CELL_MAGIC, CELL_REVISION};

/// The relationship between a target cell and the index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CellRelation {
    /// The target is contained by an index cell (including equality).
    ContainedBy,
    /// The target contains one or more index cells.
    Contains,
    /// The target does not overlap any index cell.
    Disjoint,
}

const DOC_IDS_PER_BLOCK: usize = 1024;
const BLOCK_BYTES: usize = 4 * DOC_IDS_PER_BLOCK;

/// An immutable cell index and its document sidecar. The same identity
/// must always name the same two slices, even after reopening the field.
pub trait CellIndexSource {
    type Id: Eq;
    fn identity(&self) -> Self::Id;
    fn cells_bytes(&self) -> &[u8];
    fn doc_ids_bytes(&self) -> &[u8];
}

struct Lists {
    offsets: Box<[u32]>,
    ids: Box<[u32]>,
}

/// Distinct document IDs in complete blocks of one field's sidecar.
/// Neither the source bytes nor the current live documents are retained.
pub struct DocIdBlocks<S: CellIndexSource> {
    identity: S::Id,
    cells_len: usize,
    doc_ids_len: usize,
    cell_count: u32,
    dir_offset: u64,
    lists: Lists,
}

impl<S: CellIndexSource> DocIdBlocks<S> {
    /// Build once for the immutable field, outside the query.
    pub fn build(field: &S) -> io::Result<Self> {
        let source = field.doc_ids_bytes();
        let reader = CellIndexReader::open_with_doc_ids(field.cells_bytes(), source)?;
        if source.len() % 4 != 0 || reader.cell_count != 0 && source.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "missing or incomplete document sidecar",
            ));
        }
        let mut offsets = Vec::with_capacity(source.len() / BLOCK_BYTES + 1);
        let mut ids = Vec::new();
        let mut block = Vec::with_capacity(DOC_IDS_PER_BLOCK);
        offsets.push(0);
        for bytes in source.chunks_exact(BLOCK_BYTES) {
            block.clear();
            block.extend(
                bytes
                    .chunks_exact(4)
                    .map(|v| u32::from_le_bytes(v.try_into().unwrap())),
            );
            block.sort_unstable();
            block.dedup();
            ids.extend_from_slice(&block);
            offsets.push(u32::try_from(ids.len()).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "too many document IDs in block lists",
                )
            })?);
        }
        Ok(Self {
            identity: field.identity(),
            cells_len: reader.data.len(),
            doc_ids_len: source.len(),
            cell_count: reader.cell_count,
            dir_offset: reader.dir_offset,
            lists: Lists {
                offsets: offsets.into_boxed_slice(),
                ids: ids.into_boxed_slice(),
            },
        })
    }

    /// Heap bytes occupied by the lists and their offsets.
    pub fn num_bytes(&self) -> usize {
        4 * (self.lists.ids.len() + self.lists.offsets.len())
    }

    /// Reopen the original field without requiring the original mapping.
    pub fn open_reader<'a>(&'a self, field: &'a S) -> io::Result<CellIndexReader<'a>> {
        let mut reader =
            CellIndexReader::open_with_doc_ids(field.cells_bytes(), field.doc_ids_bytes())?;
        if self.identity != field.identity()
            || self.cells_len != reader.data.len()
            || self.doc_ids_len != reader.doc_ids_data.len()
            || self.cell_count != reader.cell_count
            || self.dir_offset != reader.dir_offset
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "document blocks do not belong to this field",
            ));
        }
        reader.lists = Some(&self.lists);
        Ok(reader)
    }
}

#[derive(Default)]
pub(super) struct DocIdSlices<'a> {
    pub head: &'a [u8],
    pub lists: &'a [u32],
    pub tail: &'a [u8],
    pub replaced: usize,
}

/// Reads a serialized cell index from a byte slice.
pub struct CellIndexReader<'a> {
    data: &'a [u8],
    doc_ids_data: &'a [u8],
    lists: Option<&'a Lists>,
    cell_count: u32,
    dir_offset: u64,
}

impl<'a> CellIndexReader<'a> {
    /// Opens a cell index reader from the raw bytes of a serialized cell index.
    pub fn open(data: &'a [u8]) -> io::Result<Self> {
        Self::open_with_doc_ids(data, &[])
    }

    /// Opens a cell index reader with an associated doc_id file.
    pub fn open_with_doc_ids(data: &'a [u8], doc_ids_data: &'a [u8]) -> io::Result<Self> {
        if data.is_empty() {
            return Ok(CellIndexReader {
                data,
                doc_ids_data,
                lists: None,
                cell_count: 0,
                dir_offset: 0,
            });
        }
        let n = data.len();
        if n < CELL_FOOTER_LEN || &data[n - 8..n - 4] != CELL_MAGIC {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unrecognized spatial cell format; rebuild the spatial index",
            ));
        }
        let revision = u32::from_le_bytes(data[n - 4..n].try_into().unwrap());
        if revision != CELL_REVISION {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "spatial cell revision {revision} is unsupported (expected {CELL_REVISION}); \
                     rebuild the spatial index"
                ),
            ));
        }
        let start = n - CELL_FOOTER_LEN;
        let cell_count = u32::from_le_bytes(data[start..start + 4].try_into().unwrap());
        let dir_offset = u64::from_le_bytes(data[start + 4..start + 12].try_into().unwrap());
        let dir_end = u64::from(cell_count)
            .checked_mul(24)
            .and_then(|len| dir_offset.checked_add(len));
        if dir_end != Some(start as u64) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid spatial cell directory; rebuild the spatial index",
            ));
        }
        Ok(CellIndexReader {
            data,
            doc_ids_data,
            lists: None,
            cell_count,
            dir_offset,
        })
    }

    /// Whether this reader has a nonempty document sidecar.
    pub fn has_doc_ids(&self) -> bool {
        !self.doc_ids_data.is_empty()
    }

    fn doc_id_offsets(&self, start: u32, end: u32) -> (usize, usize) {
        let (_, _, start_offset) = self.read_dir_entry(start);
        let end_offset = if end < self.cell_count {
            let (_, _, o) = self.read_dir_entry(end);
            o
        } else {
            self.doc_ids_data.len() as u64
        };
        (start_offset as usize, end_offset as usize)
    }

    /// Only complete blocks inside this one accepted range can use the lists.
    pub(super) fn doc_id_slices(&self, start: u32, end: u32) -> DocIdSlices<'_> {
        if self.doc_ids_data.is_empty() || start >= end {
            return DocIdSlices::default();
        }
        let (start, end) = self.doc_id_offsets(start, end);
        if start >= end {
            return DocIdSlices::default();
        }
        let raw = &self.doc_ids_data[start..end];
        if let Some(blocks) = self.lists {
            let first = start.div_ceil(BLOCK_BYTES);
            let last = end / BLOCK_BYTES;
            if first < last && start % 4 == 0 {
                let from = blocks.offsets[first] as usize;
                let to = blocks.offsets[last] as usize;
                return DocIdSlices {
                    head: &self.doc_ids_data[start..first * BLOCK_BYTES],
                    lists: &blocks.ids[from..to],
                    tail: &self.doc_ids_data[last * BLOCK_BYTES..end],
                    replaced: (last - first) * DOC_IDS_PER_BLOCK,
                };
            }
        }
        DocIdSlices {
            head: raw,
            ..DocIdSlices::default()
        }
    }

    /// Visit doc_ids for cells in the range [start, end). Calls the visitor for each doc_id.
    /// The visitor returns true to continue, false to stop.
    pub fn visit_doc_ids(&self, start: u32, end: u32, mut visitor: impl FnMut(u32) -> bool) {
        if self.doc_ids_data.is_empty() || start >= end {
            return;
        }
        let (start, end) = self.doc_id_offsets(start, end);
        let mut pos = start;
        while pos + 4 <= end {
            let doc_id = u32::from_le_bytes(self.doc_ids_data[pos..pos + 4].try_into().unwrap());
            if !visitor(doc_id) {
                return;
            }
            pos += 4;
        }
    }

    /// Number of cells in the index.
    pub fn cell_count(&self) -> u32 {
        self.cell_count
    }

    /// Finds the cell containing the given cell_id using the S2 range containment test.
    pub fn find(&self, target: S2CellId) -> Option<ShapeCell> {
        let mut lo = 0u32;
        let mut hi = self.cell_count;

        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (cell_id, _, _) = self.read_dir_entry(mid);
            let cell_id = S2CellId(cell_id);

            if target < cell_id.range_min() {
                hi = mid;
            } else if target > cell_id.range_max() {
                lo = mid + 1;
            } else {
                let (_, offset, _) = self.read_dir_entry(mid);
                return Some(self.read_cell(offset as usize));
            }
        }

        None
    }

    /// Returns an iterator over all cells in sorted order.
    pub fn iter(&'a self) -> CellIndexIter<'a> {
        CellIndexIter {
            reader: self,
            pos: 0,
            end_at: None,
        }
    }

    /// Returns an iterator over all index cells whose ranges overlap the given target cell's
    /// range. This is the candidate collection step: for a covering cell, find all index cells
    /// that might contain relevant geometry.
    ///
    /// Binary search the dictionary for the first cell whose range_max is at or past the target's
    /// range_min, then yield cells forward until past the target's range_max.
    pub fn scan_range(&'a self, target: S2CellId) -> CellIndexIter<'a> {
        let target_min = target.range_min();
        let mut lo = 0u32;
        let mut hi = self.cell_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (cell_id, _, _) = self.read_dir_entry(mid);
            if S2CellId(cell_id).range_max() < target_min {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }

        CellIndexIter {
            reader: self,
            pos: lo,
            end_at: Some(target.range_max()),
        }
    }

    /// Returns the cell ID at the given directory position.
    pub fn cell_id_at(&self, index: u32) -> S2CellId {
        let (cell_id, _, _) = self.read_dir_entry(index);
        S2CellId(cell_id)
    }

    /// Returns the first position in the directory where an index cell's range overlaps the
    /// target cell, searching only within the given bounds.
    pub fn start_for_cell(&self, target: S2CellId, lo: u32, hi: u32) -> u32 {
        let target_min = target.range_min();
        let mut lo = lo;
        let mut hi = hi;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (cell_id, _, _) = self.read_dir_entry(mid);
            if S2CellId(cell_id).range_max() < target_min {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    /// Returns the start (inclusive) and end (exclusive) positions in the directory for index
    /// cells whose ranges overlap the given target cell, searching only within the given bounds.
    pub fn range_for_cell(
        &self,
        target: S2CellId,
        parent_start: u32,
        parent_end: u32,
    ) -> (u32, u32) {
        let target_min = target.range_min();
        let target_max = target.range_max();

        // Binary search for the first cell whose range_max >= target_min.
        let mut lo = parent_start;
        let mut hi = parent_end;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (cell_id, _, _) = self.read_dir_entry(mid);
            if S2CellId(cell_id).range_max() < target_min {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let start = lo;

        // Binary search for the first cell whose range_min > target_max.
        hi = parent_end;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (cell_id, _, _) = self.read_dir_entry(mid);
            if S2CellId(cell_id).range_min() <= target_max {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }

        (start, lo)
    }

    /// Returns a cursor positioned at the beginning of the cell index.
    pub fn cursor(&'a self) -> CellIndexCursor<'a> {
        CellIndexCursor {
            reader: self,
            pos: 0,
        }
    }

    /// Read the cell at a directory position.
    pub fn cell_at(&self, index: u32) -> ShapeCell {
        let (_, offset, _) = self.read_dir_entry(index);
        self.read_cell(offset as usize)
    }

    fn read_dir_entry(&self, index: u32) -> (u64, u64, u64) {
        let base = self.dir_offset as usize + index as usize * 24;
        let cell_id = u64::from_le_bytes(self.data[base..base + 8].try_into().unwrap());
        let offset = u64::from_le_bytes(self.data[base + 8..base + 16].try_into().unwrap());
        let doc_id_offset = u64::from_le_bytes(self.data[base + 16..base + 24].try_into().unwrap());
        (cell_id, offset, doc_id_offset)
    }

    /// Returns the doc_id offset range for cells between start (inclusive) and end (exclusive).
    pub fn doc_id_range(&self, start: u32, end: u32) -> (u64, u64) {
        let (_, _, start_offset) = self.read_dir_entry(start);
        let end_offset = if end < self.cell_count {
            let (_, _, o) = self.read_dir_entry(end);
            o
        } else {
            // Past the last cell: the doc_id file extends to the end.
            // Use the directory offset as a sentinel; the caller knows the file size.
            // For now, compute from the last cell's offset + shape count * 4.
            let (_, _, last_offset) = self.read_dir_entry(self.cell_count - 1);
            let last_cell = self.cell_at(self.cell_count - 1);
            last_offset + (last_cell.shapes.len() as u64) * 4
        };
        (start_offset, end_offset)
    }

    fn read_cell(&self, offset: usize) -> ShapeCell {
        let mut pos = offset;

        let cell_id = u64::from_le_bytes(self.data[pos..pos + 8].try_into().unwrap());
        pos += 8;

        let shape_count = u32::from_le_bytes(self.data[pos..pos + 4].try_into().unwrap()) as usize;
        pos += 4;

        let mut shapes = Vec::with_capacity(shape_count);
        for _ in 0..shape_count {
            let geometry_id = u32::from_le_bytes(self.data[pos..pos + 4].try_into().unwrap());
            pos += 4;

            let contains_center = self.data[pos] != 0;
            pos += 1;

            let edge_count =
                u32::from_le_bytes(self.data[pos..pos + 4].try_into().unwrap()) as usize;
            pos += 4;

            let mut edge_indices = Vec::with_capacity(edge_count);
            for _ in 0..edge_count {
                let edge_index = u32::from_le_bytes(self.data[pos..pos + 4].try_into().unwrap());
                pos += 4;
                edge_indices.push(edge_index);
            }

            shapes.push(ClippedShape {
                geometry_id: (0, geometry_id),
                contains_center,
                edge_indices,
            });
        }

        ShapeCell {
            cell_id: S2CellId(cell_id),
            shapes,
        }
    }
}

/// Seekable cursor over the cell index dictionary. Provides positioned access without
/// deserialization and can produce an iterator to walk forward from the current position.
pub struct CellIndexCursor<'a> {
    reader: &'a CellIndexReader<'a>,
    pos: u32,
}

impl<'a> CellIndexCursor<'a> {
    /// Returns true if the cursor is past the last cell.
    pub fn done(&self) -> bool {
        self.pos >= self.reader.cell_count
    }

    /// Returns the cell id at the current position without deserializing the cell contents.
    /// Returns None if the cursor is done.
    pub fn id(&self) -> Option<S2CellId> {
        if self.done() {
            return None;
        }
        let (cell_id, _, _) = self.reader.read_dir_entry(self.pos);
        Some(S2CellId(cell_id))
    }

    /// Reads and deserializes the cell at the current position. Panics if the cursor is done.
    pub fn cell(&self) -> ShapeCell {
        assert!(!self.done());
        let (_, offset, _) = self.reader.read_dir_entry(self.pos);
        self.reader.read_cell(offset as usize)
    }

    /// Binary search forward to the first cell whose range_max is at or past the given target.
    pub fn seek(&mut self, target: S2CellId) {
        let mut lo = self.pos;
        let mut hi = self.reader.cell_count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let (cell_id, _, _) = self.reader.read_dir_entry(mid);
            if S2CellId(cell_id).range_max() < target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        self.pos = lo;
    }

    /// Locate a target cell relative to the index.
    ///
    /// If the target is contained by some index cell (including equality), positions the cursor
    /// at that cell and returns Indexed. If the target contains one or more index cells, positions
    /// the cursor at the first such cell and returns Subdivided. Otherwise returns Disjoint.
    ///
    /// S2CellIterator::LocateImpl in s2cell_iterator.h.
    pub fn locate(&mut self, target: S2CellId) -> CellRelation {
        self.seek(target.range_min());
        if !self.done() {
            let id = self.id().unwrap();
            // The target is contained by the cell we landed on.
            if id >= target && id.range_min() <= target {
                return CellRelation::ContainedBy;
            }
            // The cell we landed on is contained by the target.
            if id <= target.range_max() {
                return CellRelation::Contains;
            }
        }
        // Check the previous cell. If it contains the target then it's indexed.
        if self.prev() && self.id().unwrap().range_max() >= target {
            return CellRelation::ContainedBy;
        }
        CellRelation::Disjoint
    }

    /// Move to the previous cell. Returns true if the move succeeded, false if already at the
    /// beginning.
    pub fn prev(&mut self) -> bool {
        if self.pos == 0 {
            return false;
        }
        self.pos -= 1;
        true
    }

    /// Returns an iterator that walks forward from the current position.
    pub fn iter_from_here(&self) -> CellIndexIter<'a> {
        CellIndexIter {
            reader: self.reader,
            pos: self.pos,
            end_at: None,
        }
    }

    /// Returns an iterator that walks forward from the current position, stopping when a cell's
    /// range_min exceeds the given bound.
    pub fn iter_until(&self, range_max: S2CellId) -> CellIndexIter<'a> {
        CellIndexIter {
            reader: self.reader,
            pos: self.pos,
            end_at: Some(range_max),
        }
    }
}

/// Iterates cells in sorted order, optionally bounded by a range_max.
pub struct CellIndexIter<'a> {
    reader: &'a CellIndexReader<'a>,
    pos: u32,
    /// When set, stop yielding cells whose range_min exceeds this value.
    end_at: Option<S2CellId>,
}

impl<'a> Iterator for CellIndexIter<'a> {
    type Item = ShapeCell;

    fn next(&mut self) -> Option<ShapeCell> {
        if self.pos >= self.reader.cell_count {
            return None;
        }
        let (cell_id, offset, _) = self.reader.read_dir_entry(self.pos);
        if let Some(max) = self.end_at {
            if S2CellId(cell_id).range_min() > max {
                return None;
            }
        }
        self.pos += 1;
        Some(self.reader.read_cell(offset as usize))
    }
}
