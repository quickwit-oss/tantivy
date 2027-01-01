//! Dense 128-bit UUID field support.
//!
//! Each newly finalized segment allocates one starting `u128` from an [`IdStartProvider`]
//! and derives `id(doc_id) = id_start + doc_id as u128`. Merging segments preserves IDs as
//! a compact list of `(id_start, num_docs)` ranges and coalesces contiguous ranges.

use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::ops::{Range, RangeInclusive};
use std::sync::{Arc, Mutex};

use columnar::{Column, ColumnIndex, ColumnValues};
use common::{BinarySerializable, HasLen, TerminatingWrite};
use uuid::Uuid;

use crate::directory::error::OpenReadError;
use crate::fastfield::AliveBitSet;
use crate::index::{SegmentComponent, SegmentReader};
use crate::indexer::doc_id_mapping::MappingType;
use crate::plugin::{PluginMergeContext, PluginWriter, PluginWriterContext, SegmentPlugin};
use crate::schema::{Field, FieldType, Schema};
use crate::space_usage::ComponentSpaceUsage;
use crate::{DocId, Segment, TantivyError};

const FORMAT_VERSION: u8 = 1;
const NODE_MASK: u128 = (1u128 << 48) - 1;

/// Formats a `DenseUuid` value as a lowercase hyphenated UUID string.
pub fn format_dense_uuid(id: u128) -> String {
    Uuid::from_u128(id).to_string()
}

/// Parses a UUID string (hyphenated or 32-char hex) into a `DenseUuid` `u128`.
pub fn parse_dense_uuid(s: &str) -> Result<u128, uuid::Error> {
    Uuid::parse_str(s).map(|uuid| uuid.as_u128())
}

/// Allocates starting 128-bit IDs for newly finalized segments.
pub trait IdStartProvider: Send + Sync + 'static {
    /// Allocates a contiguous range of `num_docs` IDs and returns the starting ID.
    fn next_id_start(&self, num_docs: u32) -> crate::Result<u128>;
}

/// Default [`IdStartProvider`] seeded with a random UUIDv4.
///
/// Bumps sequentially inside the low 48 node bits so every generated ID stays a valid
/// RFC 4122 UUIDv4, re-seeding only if adding `num_docs` would carry past bit 47.
pub struct RandomIdStartProvider {
    next: Mutex<u128>,
}

impl Default for RandomIdStartProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl RandomIdStartProvider {
    /// Creates a provider with a fresh random UUIDv4 seed.
    pub fn new() -> Self {
        let seed = fresh_v4_seed();
        Self {
            next: Mutex::new(seed),
        }
    }
}

fn fresh_v4_seed() -> u128 {
    // Clear bit 47 so a fresh seed always has at least 2^47 (~140 trillion) IDs before carrying.
    Uuid::new_v4().as_u128() & !(1u128 << 47)
}

impl IdStartProvider for RandomIdStartProvider {
    fn next_id_start(&self, num_docs: u32) -> crate::Result<u128> {
        let mut next = self.next.lock().unwrap();
        let node = *next & NODE_MASK;
        if node + u128::from(num_docs) > NODE_MASK {
            *next = fresh_v4_seed();
        }
        let start = *next;
        *next = start + u128::from(num_docs);
        Ok(start)
    }
}

/// Compact representation of a segment's `DenseUuid` values as `(id_start, num_docs)` pairs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DenseUuidRanges {
    ranges: Vec<(u128, u32)>,
    doc_id_ends: Vec<u32>,
    min_id: u128,
    max_id: u128,
    /// Populated only when `ranges` is not already sorted by `id_start`.
    unsorted: Option<UnsortedIndex>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct UnsortedIndex {
    /// Indices into `ranges` sorted by `id_start`.
    order: Vec<u32>,
    /// Starting rank (in ID-sorted order) for each range index.
    doc_range_rank_starts: Vec<u32>,
    /// Cumulative document counts in ID-sorted order.
    rank_ends: Vec<u32>,
}

impl DenseUuidRanges {
    /// Builds `DenseUuidRanges` from `(id_start, num_docs)` pairs, coalescing adjacent ranges.
    pub fn from_ranges(raw_ranges: Vec<(u128, u32)>) -> Self {
        let mut ranges: Vec<(u128, u32)> = Vec::with_capacity(raw_ranges.len());
        for (id_start, num_docs) in raw_ranges {
            if num_docs == 0 {
                continue;
            }
            if let Some(last) = ranges.last_mut() {
                if last.0.checked_add(u128::from(last.1)) == Some(id_start) {
                    if let Some(merged_len) = last.1.checked_add(num_docs) {
                        last.1 = merged_len;
                        continue;
                    }
                }
            }
            ranges.push((id_start, num_docs));
        }

        let mut doc_id_ends = Vec::with_capacity(ranges.len());
        let mut acc = 0u32;
        let mut min_id = u128::MAX;
        let mut max_id = 0u128;
        let mut sorted_by_id = true;
        let mut prev_start = 0u128;

        for (i, &(id_start, num_docs)) in ranges.iter().enumerate() {
            acc += num_docs;
            doc_id_ends.push(acc);
            if id_start < min_id {
                min_id = id_start;
            }
            let id_end = id_start + u128::from(num_docs - 1);
            if id_end > max_id {
                max_id = id_end;
            }
            if i > 0 && id_start < prev_start {
                sorted_by_id = false;
            }
            prev_start = id_start;
        }

        if ranges.is_empty() {
            min_id = 0;
        }

        let unsorted = if sorted_by_id {
            None
        } else {
            let mut order: Vec<u32> = (0..ranges.len() as u32).collect();
            order.sort_unstable_by_key(|&idx| ranges[idx as usize].0);
            let mut doc_range_rank_starts = vec![0u32; ranges.len()];
            let mut rank_ends = Vec::with_capacity(ranges.len());
            let mut rank_acc = 0u32;
            for &range_idx in &order {
                doc_range_rank_starts[range_idx as usize] = rank_acc;
                rank_acc += ranges[range_idx as usize].1;
                rank_ends.push(rank_acc);
            }
            Some(UnsortedIndex {
                order,
                doc_range_rank_starts,
                rank_ends,
            })
        };

        Self {
            ranges,
            doc_id_ends,
            min_id,
            max_id,
            unsorted,
        }
    }

    /// Returns the underlying `(id_start, num_docs)` pairs.
    pub fn ranges(&self) -> &[(u128, u32)] {
        &self.ranges
    }

    /// Returns the total number of documents covered.
    pub fn max_doc(&self) -> DocId {
        self.doc_id_ends.last().copied().unwrap_or(0)
    }

    /// First ID of the first range, if non-empty.
    pub fn first_id_start(&self) -> Option<u128> {
        self.ranges.first().map(|&(start, _)| start)
    }

    #[inline]
    fn range_doc_start(&self, idx: usize) -> DocId {
        idx.checked_sub(1).map_or(0, |i| self.doc_id_ends[i])
    }

    /// Returns a dense monotonic rank (`0..max_doc`) ordered by ID value.
    #[inline]
    pub(crate) fn doc_id_to_rank(&self, doc_id: DocId) -> u32 {
        let Some(unsorted) = &self.unsorted else {
            return doc_id;
        };
        let idx = self.doc_id_ends.partition_point(|&end| end <= doc_id);
        unsorted.doc_range_rank_starts[idx] + (doc_id - self.range_doc_start(idx))
    }

    /// Maps a rank from [`Self::doc_id_to_rank`] back to its `u128` ID.
    #[inline]
    pub(crate) fn rank_to_id(&self, rank: u32) -> u128 {
        let Some(unsorted) = &self.unsorted else {
            return self.get(rank);
        };
        let pos = unsorted.rank_ends.partition_point(|&end| end <= rank);
        let rank_start = pos.checked_sub(1).map_or(0, |i| unsorted.rank_ends[i]);
        let range_idx = unsorted.order[pos] as usize;
        self.ranges[range_idx].0 + u128::from(rank - rank_start)
    }

    /// Returns the ID for `doc_id`.
    #[inline]
    pub fn get(&self, doc_id: DocId) -> u128 {
        if self.ranges.len() == 1 {
            debug_assert!(doc_id < self.ranges[0].1);
            return self.ranges[0].0 + u128::from(doc_id);
        }
        let idx = self.doc_id_ends.partition_point(|&end| end <= doc_id);
        self.ranges[idx].0 + u128::from(doc_id - self.range_doc_start(idx))
    }

    /// Returns the `DocId` matching `id`, if present in this segment.
    pub fn find_doc_id(&self, id: u128) -> Option<DocId> {
        if self.ranges.is_empty() || id < self.min_id || id > self.max_id {
            return None;
        }
        if self.ranges.len() == 1 {
            let (start, len) = self.ranges[0];
            let delta = id.checked_sub(start)?;
            return (delta < u128::from(len)).then_some(delta as DocId);
        }
        let range_idx = match &self.unsorted {
            None => {
                let pos = self.ranges.partition_point(|&(start, _)| start <= id);
                pos.checked_sub(1)?
            }
            Some(unsorted) => {
                let pos = unsorted
                    .order
                    .partition_point(|&i| self.ranges[i as usize].0 <= id);
                unsorted.order[pos.checked_sub(1)?] as usize
            }
        };
        let (start, len) = self.ranges[range_idx];
        let delta = id.checked_sub(start)?;
        (delta < u128::from(len)).then(|| self.range_doc_start(range_idx) + delta as DocId)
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
        if self.ranges.is_empty()
            || q_lo > q_hi
            || q_hi < self.min_id
            || q_lo > self.max_id
            || doc_id_range.start >= doc_id_range.end
        {
            return;
        }
        let start_idx = self
            .doc_id_ends
            .partition_point(|&end| end <= doc_id_range.start);
        for idx in start_idx..self.ranges.len() {
            let doc_start = self.range_doc_start(idx);
            if doc_start >= doc_id_range.end {
                break;
            }
            let (id_start, len) = self.ranges[idx];
            let id_end = id_start + u128::from(len - 1);
            let lo = q_lo.max(id_start);
            let hi = q_hi.min(id_end);
            if lo <= hi {
                let hit_start = (doc_start + (lo - id_start) as DocId).max(doc_id_range.start);
                let hit_end = (doc_start + (hi - id_start) as DocId + 1).min(doc_id_range.end);
                if hit_start < hit_end {
                    hits.extend(hit_start..hit_end);
                }
            }
        }
    }

    /// Wraps this range list as a full `Column<u128>`.
    pub fn to_column(self: &Arc<Self>) -> Column<u128> {
        Column {
            index: ColumnIndex::Full,
            values: Arc::clone(self) as Arc<dyn ColumnValues<u128>>,
        }
    }

    /// Merges ranges from stacked source segments, omitting deleted documents.
    pub fn merge(sources: &[(&DenseUuidRanges, Option<&AliveBitSet>)]) -> DenseUuidRanges {
        let mut merged = Vec::new();
        for &(src, alive_opt) in sources {
            match alive_opt {
                None => merged.extend_from_slice(&src.ranges),
                Some(alive) => {
                    let mut doc_start = 0u32;
                    for &(id_start, len) in &src.ranges {
                        let mut run: Option<(u128, u32)> = None;
                        for offset in 0..len {
                            if alive.is_alive(doc_start + offset) {
                                match &mut run {
                                    Some((_, run_len)) => *run_len += 1,
                                    None => run = Some((id_start + u128::from(offset), 1)),
                                }
                            } else if let Some(pair) = run.take() {
                                merged.push(pair);
                            }
                        }
                        if let Some(pair) = run {
                            merged.push(pair);
                        }
                        doc_start += len;
                    }
                }
            }
        }
        DenseUuidRanges::from_ranges(merged)
    }
}

impl ColumnValues<u128> for DenseUuidRanges {
    #[inline]
    fn get_val(&self, idx: u32) -> u128 {
        self.get(idx)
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
        self.max_doc()
    }
}

/// Returns the `DenseUuid` fields declared in `schema`.
pub(crate) fn dense_uuid_fields(schema: &Schema) -> Vec<Field> {
    schema
        .fields()
        .filter_map(|(field, entry)| {
            matches!(entry.field_type(), FieldType::DenseUuid).then_some(field)
        })
        .collect()
}

/// Serializes per-field `DenseUuidRanges` into the `.uuid` segment component.
pub(crate) fn serialize_dense_uuids<W: Write + ?Sized>(
    entries: &[(Field, DenseUuidRanges)],
    wrt: &mut W,
) -> io::Result<()> {
    FORMAT_VERSION.serialize(wrt)?;
    (entries.len() as u32).serialize(wrt)?;
    for (field, ranges) in entries {
        field.field_id().serialize(wrt)?;
        (ranges.ranges().len() as u32).serialize(wrt)?;
        for &(id_start, num_docs) in ranges.ranges() {
            id_start.serialize(wrt)?;
            num_docs.serialize(wrt)?;
        }
    }
    Ok(())
}

/// Deserializes per-field `DenseUuidRanges` from the `.uuid` segment component.
pub(crate) fn deserialize_dense_uuids<R: Read>(
    reader: &mut R,
) -> io::Result<Vec<(Field, Arc<DenseUuidRanges>)>> {
    let version = u8::deserialize(reader)?;
    if version != FORMAT_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Unsupported dense_uuid format version: {version}"),
        ));
    }
    let num_fields = u32::deserialize(reader)? as usize;
    let mut result = Vec::with_capacity(num_fields);
    for _ in 0..num_fields {
        let field = Field::from_field_id(u32::deserialize(reader)?);
        let num_ranges = u32::deserialize(reader)? as usize;
        let mut ranges = Vec::with_capacity(num_ranges);
        for _ in 0..num_ranges {
            let id_start = u128::deserialize(reader)?;
            let num_docs = u32::deserialize(reader)?;
            ranges.push((id_start, num_docs));
        }
        result.push((field, Arc::new(DenseUuidRanges::from_ranges(ranges))));
    }
    Ok(result)
}

/// Writes the `.uuid` component for a newly finalized segment with `max_doc` documents.
pub(crate) fn write_segment_dense_uuids(segment: &Segment, max_doc: DocId) -> crate::Result<()> {
    let fields = dense_uuid_fields(&segment.schema());
    if fields.is_empty() {
        return Ok(());
    }
    let provider = segment.index().id_start_provider();
    let entries: Vec<(Field, DenseUuidRanges)> = fields
        .into_iter()
        .map(|field| {
            let id_start = provider.next_id_start(max_doc)?;
            Ok((
                field,
                DenseUuidRanges::from_ranges(vec![(id_start, max_doc)]),
            ))
        })
        .collect::<crate::Result<Vec<_>>>()?;
    let mut wrt = segment.open_write(SegmentComponent::DenseUuid)?;
    serialize_dense_uuids(&entries, &mut wrt)?;
    wrt.terminate()?;
    Ok(())
}

/// Sorts source segment readers by their first `DenseUuid` start before stacking so
/// contiguous ranges sit adjacent and coalesce.
pub(crate) fn order_readers_for_merge(
    mut readers: Vec<SegmentReader>,
    field: Field,
) -> Vec<SegmentReader> {
    readers.sort_by_key(|r| {
        r.dense_uuid_ranges(field)
            .and_then(|ranges| ranges.first_id_start())
            .unwrap_or(u128::MAX)
    });
    readers
}

/// Built-in segment plugin managing the `.uuid` file for `DenseUuid` fields.
pub struct DenseUuidPlugin;

impl SegmentPlugin for DenseUuidPlugin {
    fn extensions(&self) -> &[&str] {
        &["uuid"]
    }

    fn create_writer(&self, _ctx: &PluginWriterContext) -> crate::Result<Box<dyn PluginWriter>> {
        unimplemented!("DenseUuidPlugin is a built-in; written during SegmentWriter::finalize")
    }

    fn merge(&self, ctx: PluginMergeContext) -> crate::Result<()> {
        let fields = dense_uuid_fields(ctx.schema);
        if fields.is_empty() {
            return Ok(());
        }
        if ctx.doc_id_mapping.mapping_type() == MappingType::Shuffled {
            return Err(TantivyError::InvalidArgument(
                "DenseUuid fields cannot be merged with a shuffled doc_id mapping (index sorting)"
                    .to_string(),
            ));
        }

        let mut merged_entries: Vec<(Field, DenseUuidRanges)> = Vec::with_capacity(fields.len());
        for field in fields {
            let mut sources: Vec<(&DenseUuidRanges, Option<&AliveBitSet>)> =
                Vec::with_capacity(ctx.readers.len());
            for reader in ctx.readers {
                let ranges = reader.dense_uuid_ranges(field).ok_or_else(|| {
                    crate::error::DataCorruption::comment_only(format!(
                        "Missing DenseUuid ranges for field {:?}",
                        ctx.schema.get_field_name(field)
                    ))
                })?;
                sources.push((ranges, reader.alive_bitset()));
            }
            merged_entries.push((field, DenseUuidRanges::merge(&sources)));
        }

        let mut wrt = ctx.target_segment.open_write(SegmentComponent::DenseUuid)?;
        serialize_dense_uuids(&merged_entries, &mut wrt)?;
        wrt.terminate()?;
        Ok(())
    }

    fn space_usage(
        &self,
        segment_reader: &SegmentReader,
    ) -> crate::Result<BTreeMap<String, ComponentSpaceUsage>> {
        let mut usage = BTreeMap::new();
        match segment_reader.open_read(SegmentComponent::DenseUuid) {
            Ok(file) => {
                usage.insert(
                    "dense_uuid".to_string(),
                    ComponentSpaceUsage::Basic(file.len().into()),
                );
            }
            Err(OpenReadError::FileDoesNotExist(_)) => {}
            Err(err) => return Err(err.into()),
        }
        Ok(usage)
    }
}

#[cfg(test)]
mod tests {
    use std::ops::Bound;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use columnar::{Column, ColumnValues};
    use uuid::Uuid;

    use super::*;
    use crate::collector::sort_key::SortByErasedType;
    use crate::collector::{Count, TopDocs};
    use crate::indexer::NoMergePolicy;
    use crate::query::{AllQuery, ExistsQuery, QueryParser, RangeQuery, TermQuery, TermSetQuery};
    use crate::schema::{
        IndexRecordOption, OwnedValue, Schema, TantivyDocument, Term, Value, FAST, STORED, TEXT,
    };
    use crate::{Document, Index, IndexSettings, IndexSortByField, IndexWriter, Order};

    /// Deterministic provider returning pre-configured starting IDs for each finalized segment.
    struct FixedStartsProvider {
        starts: Vec<u128>,
        next: AtomicUsize,
    }

    impl FixedStartsProvider {
        fn new(starts: Vec<u128>) -> Arc<Self> {
            Arc::new(Self {
                starts,
                next: AtomicUsize::new(0),
            })
        }
    }

    impl IdStartProvider for FixedStartsProvider {
        fn next_id_start(&self, _num_docs: u32) -> crate::Result<u128> {
            let idx = self.next.fetch_add(1, Ordering::SeqCst);
            Ok(self.starts[idx])
        }
    }

    #[test]
    fn test_random_provider_produces_valid_v4_and_re_seeds_on_carry() {
        let provider = RandomIdStartProvider::new();
        let a = provider.next_id_start(10).unwrap();
        let b = provider.next_id_start(5).unwrap();
        assert_eq!(b, a + 10);
        for offset in 0..15u128 {
            let u = Uuid::from_u128(a + offset);
            assert_eq!(u.get_version_num(), 4);
            assert_eq!(u.get_variant(), uuid::Variant::RFC4122);
        }

        // Force carry past bit 47 -> provider re-seeds with a fresh valid v4 UUID.
        {
            let mut next = provider.next.lock().unwrap();
            *next = (*next & !NODE_MASK) | (NODE_MASK - 2);
        }
        let c = provider.next_id_start(10).unwrap();
        for offset in 0..10u128 {
            let u = Uuid::from_u128(c + offset);
            assert_eq!(u.get_version_num(), 4);
            assert_eq!(u.get_variant(), uuid::Variant::RFC4122);
        }
    }

    #[test]
    fn test_dense_uuid_fast_field_docstore_and_search() -> crate::Result<()> {
        let mut schema_builder = Schema::builder();
        let id_field = schema_builder.add_dense_uuid_field("id");
        let title_field = schema_builder.add_text_field("title", TEXT | STORED);
        let schema = schema_builder.build();

        let base: u128 = 0x0011_2233_4455_4677_8899_aabb_ccdd_0000;
        let index = Index::builder()
            .schema(schema.clone())
            .id_start_provider(FixedStartsProvider::new(vec![base]))
            .create_in_ram()?;

        let mut writer: IndexWriter = index.writer_with_num_threads(1, 15_000_000)?;
        writer.add_document(doc!(title_field => "alpha"))?;
        writer.add_document(doc!(title_field => "beta"))?;
        writer.add_document(doc!(title_field => "gamma"))?;
        writer.commit()?;

        let reader = index.reader()?;
        let searcher = reader.searcher();
        let seg = &searcher.segment_readers()[0];

        // Stored only in `.uuid`, not in `.fast` columnar file.
        assert!(seg.fast_fields().columnar().read_columns("id")?.is_empty());
        assert!(seg.open_read(SegmentComponent::DenseUuid)?.len() == 33);

        // Column<u128> fast field access.
        let col: Column<u128> = seg.fast_fields().dense_uuid("id")?;
        assert_eq!(col.values.num_vals(), 3);
        assert_eq!(col.first(0), Some(base));
        assert_eq!(col.first(1), Some(base + 1));
        assert_eq!(col.first(2), Some(base + 2));

        // Doc store injects the ID field on `doc()` and `StoreReader::iter()`.
        let doc1: TantivyDocument = searcher.doc(crate::DocAddress::new(0, 1))?;
        assert_eq!(
            doc1.get_first(id_field).and_then(|v| v.as_dense_uuid()),
            Some(base + 1)
        );
        assert_eq!(
            doc1.get_first(title_field).and_then(|v| v.as_str()),
            Some("beta")
        );
        let json_str = doc1.to_json(&schema);
        assert!(json_str.contains(&format_dense_uuid(base + 1)));

        let store_reader = seg.get_store_reader(1)?;
        let iter_ids: Vec<u128> = store_reader
            .iter::<TantivyDocument>(None)
            .map(|d| {
                d.unwrap()
                    .get_first(id_field)
                    .unwrap()
                    .as_dense_uuid()
                    .unwrap()
            })
            .collect();
        assert_eq!(iter_ids, vec![base, base + 1, base + 2]);

        // TermQuery (scored and count).
        let q = TermQuery::new(
            Term::from_field_dense_uuid(id_field, base + 2),
            IndexRecordOption::Basic,
        );
        let hits = searcher.search(&q, &TopDocs::with_limit(10).order_by_score())?;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].1.doc_id, 2);
        assert_eq!(searcher.search(&q, &Count)?, 1);

        let missing = TermQuery::new(
            Term::from_field_dense_uuid(id_field, base + 99),
            IndexRecordOption::Basic,
        );
        assert_eq!(searcher.search(&missing, &Count)?, 0);

        // TermSetQuery.
        let set_q = TermSetQuery::new([
            Term::from_field_dense_uuid(id_field, base),
            Term::from_field_dense_uuid(id_field, base + 2),
            Term::from_field_dense_uuid(id_field, base + 50),
        ]);
        let set_hits = searcher.search(&set_q, &TopDocs::with_limit(10).order_by_score())?;
        let mut set_docs: Vec<u32> = set_hits.into_iter().map(|(_, a)| a.doc_id).collect();
        set_docs.sort_unstable();
        assert_eq!(set_docs, vec![0, 2]);

        // RangeQuery (inclusive & exclusive).
        let range_q = RangeQuery::new(
            Bound::Included(Term::from_field_dense_uuid(id_field, base + 1)),
            Bound::Excluded(Term::from_field_dense_uuid(id_field, base + 3)),
        );
        assert_eq!(searcher.search(&range_q, &Count)?, 2);

        // ExistsQuery.
        let exists_q = ExistsQuery::new("id".to_string(), false);
        assert_eq!(searcher.search(&exists_q, &Count)?, 3);

        // QueryParser (hyphenated UUID + 32-char hex + range).
        let parser = QueryParser::for_index(&index, vec![title_field]);
        let parsed = parser.parse_query(&format!("id:{}", format_dense_uuid(base + 1)))?;
        assert_eq!(searcher.search(&parsed, &Count)?, 1);
        let hex_query = parser.parse_query(&format!("id:{:032x}", base + 2))?;
        assert_eq!(searcher.search(&hex_query, &Count)?, 1);
        let parsed_range = parser.parse_query(&format!(
            "id:[{} TO {}]",
            format_dense_uuid(base),
            format_dense_uuid(base + 1)
        ))?;
        assert_eq!(searcher.search(&parsed_range, &Count)?, 2);

        // Parse JSON ignores user-supplied DenseUuid values.
        let parsed_doc =
            TantivyDocument::parse_json(&schema, r#"{"id": "ignored", "title": "delta"}"#)?;
        assert!(parsed_doc.get_first(id_field).is_none());

        Ok(())
    }

    #[test]
    fn test_merge_reorders_and_coalesces_contiguous_ranges() -> crate::Result<()> {
        let mut schema_builder = Schema::builder();
        let id_field = schema_builder.add_dense_uuid_field("id");
        let title_field = schema_builder.add_text_field("title", TEXT | STORED);
        let schema = schema_builder.build();

        // Commit 3 segments out of ID order: [200..202], [100..103], [103..105]
        // Actually contiguous pair [100..103] + [103..105] + [105..107] -> should coalesce to 1!
        let starts = vec![105u128, 100u128, 103u128];
        let index = Index::builder()
            .schema(schema)
            .id_start_provider(FixedStartsProvider::new(starts))
            .create_in_ram()?;

        let mut writer: IndexWriter = index.writer_with_num_threads(1, 15_000_000)?;
        writer.set_merge_policy(Box::new(NoMergePolicy));

        // Segment 0: 2 docs -> IDs 105, 106
        writer.add_document(doc!(title_field => "d105"))?;
        writer.add_document(doc!(title_field => "d106"))?;
        writer.commit()?;

        // Segment 1: 3 docs -> IDs 100, 101, 102
        writer.add_document(doc!(title_field => "d100"))?;
        writer.add_document(doc!(title_field => "d101"))?;
        writer.add_document(doc!(title_field => "d102"))?;
        writer.commit()?;

        // Segment 2: 2 docs -> IDs 103, 104
        writer.add_document(doc!(title_field => "d103"))?;
        writer.add_document(doc!(title_field => "d104"))?;
        writer.commit()?;

        let seg_ids = index.searchable_segment_ids()?;
        assert_eq!(seg_ids.len(), 3);
        writer.merge(&seg_ids).wait()?;

        let reader = index.reader()?;
        let searcher = reader.searcher();
        assert_eq!(searcher.segment_readers().len(), 1);
        let seg = &searcher.segment_readers()[0];

        // All 3 segments coalesced into a single (100, 7) range!
        let ranges = seg.dense_uuid_ranges(id_field).unwrap();
        assert_eq!(ranges.ranges(), &[(100, 7)]);

        // Verify each ID still maps to the exact original document title!
        for id in 100u128..107 {
            let q = TermQuery::new(
                Term::from_field_dense_uuid(id_field, id),
                IndexRecordOption::Basic,
            );
            let hits = searcher.search(&q, &TopDocs::with_limit(5).order_by_score())?;
            assert_eq!(hits.len(), 1);
            let doc: TantivyDocument = searcher.doc(hits[0].1)?;
            assert_eq!(
                doc.get_first(title_field).and_then(|v| v.as_str()),
                Some(format!("d{id}").as_str())
            );
            assert_eq!(
                doc.get_first(id_field).and_then(|v| v.as_dense_uuid()),
                Some(id)
            );
        }

        Ok(())
    }

    #[test]
    fn test_delete_by_dense_uuid_and_merge_with_deletes() -> crate::Result<()> {
        let mut schema_builder = Schema::builder();
        let id_field = schema_builder.add_dense_uuid_field("id");
        let title_field = schema_builder.add_text_field("title", TEXT | STORED);
        let schema = schema_builder.build();

        let index = Index::builder()
            .schema(schema)
            .id_start_provider(FixedStartsProvider::new(vec![1000, 5000]))
            .create_in_ram()?;

        let mut writer: IndexWriter = index.writer_with_num_threads(1, 15_000_000)?;
        writer.set_merge_policy(Box::new(NoMergePolicy));

        for i in 0..5 {
            writer.add_document(doc!(title_field => format!("a{i}")))?;
        }
        writer.commit()?;

        for i in 0..3 {
            writer.add_document(doc!(title_field => format!("b{i}")))?;
        }
        writer.commit()?;

        // Delete ID 1002 (middle of seg 0) and 5000 (first of seg 1).
        writer.delete_term(Term::from_field_dense_uuid(id_field, 1002));
        writer.delete_term(Term::from_field_dense_uuid(id_field, 5000));
        writer.commit()?;

        let seg_ids = index.searchable_segment_ids()?;
        writer.merge(&seg_ids).wait()?;

        let reader = index.reader()?;
        let searcher = reader.searcher();
        let seg = &searcher.segment_readers()[0];
        let ranges = seg.dense_uuid_ranges(id_field).unwrap();
        assert_eq!(ranges.ranges(), &[(1000, 2), (1003, 2), (5001, 2)]);

        // Deleted IDs are gone; surviving IDs match exact titles.
        for deleted in [1002u128, 5000] {
            let q = TermQuery::new(
                Term::from_field_dense_uuid(id_field, deleted),
                IndexRecordOption::Basic,
            );
            assert_eq!(searcher.search(&q, &Count)?, 0);
        }
        for (id, expected) in [
            (1000u128, "a0"),
            (1001, "a1"),
            (1003, "a3"),
            (1004, "a4"),
            (5001, "b1"),
            (5002, "b2"),
        ] {
            let q = TermQuery::new(
                Term::from_field_dense_uuid(id_field, id),
                IndexRecordOption::Basic,
            );
            let hits = searcher.search(&q, &TopDocs::with_limit(5).order_by_score())?;
            assert_eq!(hits.len(), 1);
            let doc: TantivyDocument = searcher.doc(hits[0].1)?;
            assert_eq!(doc.get_first(title_field).unwrap().as_str(), Some(expected));
        }

        // Sort by DenseUuid column (desc & asc) via SortByErasedType.
        let desc = searcher.search(
            &AllQuery,
            &TopDocs::with_limit(10).order_by((SortByErasedType::Field("id".into()), Order::Desc)),
        )?;
        let desc_ids: Vec<OwnedValue> = desc.into_iter().map(|(k, _)| k).collect();
        assert_eq!(
            desc_ids,
            vec![
                OwnedValue::DenseUuid(5002),
                OwnedValue::DenseUuid(5001),
                OwnedValue::DenseUuid(1004),
                OwnedValue::DenseUuid(1003),
                OwnedValue::DenseUuid(1001),
                OwnedValue::DenseUuid(1000),
            ]
        );

        Ok(())
    }

    #[test]
    fn test_dense_uuid_rejected_with_sort_by_field() {
        let mut schema_builder = Schema::builder();
        schema_builder.add_dense_uuid_field("id");
        schema_builder.add_u64_field("ts", FAST);
        let schema = schema_builder.build();

        for sort_field in ["id", "ts"] {
            let settings = IndexSettings {
                sort_by_field: Some(IndexSortByField {
                    field: sort_field.to_string(),
                    order: Order::Asc,
                }),
                ..Default::default()
            };
            let res = Index::builder()
                .schema(schema.clone())
                .settings(settings)
                .create_in_ram();
            assert!(
                res.is_err(),
                "expected error when sort_by_field={sort_field}"
            );
        }
    }

    #[test]
    fn test_unsorted_ranges_lookup_and_range_query() {
        // Simulates interleaved ranges after multi-writer merges.
        let ranges = DenseUuidRanges::from_ranges(vec![(500, 3), (100, 4), (300, 2)]);
        assert_eq!(ranges.max_doc(), 9);
        assert_eq!(ranges.min_value(), 100);
        assert_eq!(ranges.max_value(), 502);

        for doc_id in 0..9u32 {
            let id = ranges.get(doc_id);
            assert_eq!(ranges.find_doc_id(id), Some(doc_id));
        }
        assert_eq!(ranges.find_doc_id(99), None);
        assert_eq!(ranges.find_doc_id(104), None);
        assert_eq!(ranges.find_doc_id(503), None);

        let mut hits = Vec::new();
        ranges.find_doc_ids_in_range(102..=500, 0..9, &mut hits);
        // Hits must be returned in ascending doc_id order:
        // doc 0 = 500, doc 5 = 102, doc 6 = 103, doc 7 = 300, doc 8 = 301
        assert_eq!(hits, vec![0, 5, 6, 7, 8]);
    }
}
