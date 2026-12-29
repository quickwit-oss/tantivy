use common::StrictlySortedU32Slice;

use super::LoadedValues;
use crate::DocId;

/// The values of a block of docs, returned by [`ValueSource::load_block`].
///
/// Contract for `Optional` and `Multivalued`:
/// - `docs` and `values` have the same length, and `values[i]` is a value of `docs[i]`.
/// - `docs` only contains docs from `requested_docs`, in the same order. The docs without a value
///   are absent.
///
/// The variant is an upper bound: a `Multivalued` block can have at most one value per doc.
///
/// [`ValueSource::load_block`]: super::ValueSource::load_block
#[derive(Debug)]
pub enum DocValueBlock<'a> {
    /// Every requested doc has exactly one value: `values[i]` is the value of `docs[i]`.
    Full {
        /// The requested docs.
        docs: StrictlySortedU32Slice<'a>,
        /// The values, aligned with `docs`.
        values: &'a mut Vec<u64>,
    },
    /// Every requested doc has at most one value.
    Optional {
        /// The requested docs, including the ones without a value.
        requested_docs: StrictlySortedU32Slice<'a>,
        /// The docs that have a value.
        docs: &'a mut Vec<DocId>,
        /// The values, aligned with `docs`.
        values: &'a mut Vec<u64>,
    },
    /// A requested doc can have any number of values.
    Multivalued {
        /// The requested docs, including the ones without a value.
        requested_docs: StrictlySortedU32Slice<'a>,
        /// The doc of each value: a doc is repeated once per value.
        docs: &'a mut Vec<DocId>,
        /// The values, aligned with `docs`.
        values: &'a mut Vec<u64>,
    },
}

impl<'a> DocValueBlock<'a> {
    /// The values, to transform them in place.
    #[inline]
    pub fn values_mut(&mut self) -> &mut [u64] {
        match self {
            DocValueBlock::Full { values, .. }
            | DocValueBlock::Optional { values, .. }
            | DocValueBlock::Multivalued { values, .. } => values,
        }
    }

    /// The distinct (doc, value) pairs, in doc order. If `missing_opt` is set, it is the value of
    /// the docs without a value.
    #[inline]
    pub(crate) fn into_distinct_doc_values(mut self, missing_opt: Option<u64>) -> DocValues<'a> {
        self.debug_check();
        let num_docs: usize = self.requested_docs().len();
        let multivalued: bool = self.dedup();
        if let Some(missing) = missing_opt {
            self = self.fill_missing(missing);
        }
        let (doc_ids, values) = self.into_doc_ids_and_values();
        DocValues {
            doc_ids,
            values,
            multivalued,
            num_docs,
        }
    }

    /// The values, in an unspecified order. A value repeated within one doc is returned once. If
    /// `missing_opt` is set, it is the value of the docs without a value. For doc counts.
    #[inline]
    pub(crate) fn into_distinct_values(mut self, missing_opt: Option<u64>) -> &'a [u64] {
        self.debug_check();
        self.dedup();
        match missing_opt {
            Some(missing) => self.into_values_with_missing(missing),
            None => self.into_doc_ids_and_values().1,
        }
    }

    /// All of the values, duplicates included, without their docs.
    pub(crate) fn into_loaded_values(self) -> LoadedValues<'a> {
        self.debug_check();
        let num_docs_without_value: usize = self.num_docs_without_value();
        let values: &'a mut [u64] = match self {
            DocValueBlock::Full { values, .. }
            | DocValueBlock::Optional { values, .. }
            | DocValueBlock::Multivalued { values, .. } => values,
        };
        LoadedValues {
            values,
            num_docs_without_value,
        }
    }

    /// The docs the block was loaded for, including the ones without a value.
    #[inline]
    fn requested_docs(&self) -> StrictlySortedU32Slice<'a> {
        match self {
            DocValueBlock::Full { docs, .. } => *docs,
            DocValueBlock::Optional { requested_docs, .. }
            | DocValueBlock::Multivalued { requested_docs, .. } => *requested_docs,
        }
    }

    /// The doc of each value, and the values.
    #[inline]
    fn into_doc_ids_and_values(self) -> (&'a [DocId], &'a [u64]) {
        match self {
            DocValueBlock::Full { docs, values } => (docs.as_slice(), values),
            DocValueBlock::Optional { docs, values, .. }
            | DocValueBlock::Multivalued { docs, values, .. } => (docs, values),
        }
    }

    /// Number of requested docs without a value.
    #[inline]
    fn num_docs_without_value(&self) -> usize {
        match self {
            DocValueBlock::Full { .. } => 0,
            DocValueBlock::Optional {
                requested_docs,
                docs,
                ..
            } => requested_docs.len() - docs.len(),
            DocValueBlock::Multivalued {
                requested_docs,
                docs,
                ..
            } => {
                // The values of a doc are consecutive.
                let num_docs_with_value: usize = docs.chunk_by(|left, right| left == right).count();
                requested_docs.len() - num_docs_with_value
            }
        }
    }

    /// Gives the value `missing` to the requested docs without a value, in doc order.
    ///
    /// An `Optional` block becomes `Full`.
    #[inline]
    fn fill_missing(self, missing: u64) -> DocValueBlock<'a> {
        let num_missing: usize = self.num_docs_without_value();
        match self {
            DocValueBlock::Full { .. } => self,
            DocValueBlock::Optional {
                requested_docs,
                docs,
                values,
            } => {
                if num_missing > 0 {
                    fill_missing_optional(requested_docs, docs, values, missing);
                }
                DocValueBlock::Full {
                    docs: requested_docs,
                    values,
                }
            }
            DocValueBlock::Multivalued {
                requested_docs,
                docs,
                values,
            } => {
                if num_missing > 0 {
                    fill_missing_multivalued(requested_docs, docs, values, missing, num_missing);
                }
                DocValueBlock::Multivalued {
                    requested_docs,
                    docs,
                    values,
                }
            }
        }
    }

    /// All of the values, plus one `missing` per requested doc without a value. The order is
    /// unspecified: use [`Self::fill_missing`] if the doc of each value matters.
    #[inline]
    fn into_values_with_missing(self, missing: u64) -> &'a [u64] {
        let num_missing: usize = self.num_docs_without_value();
        match self {
            DocValueBlock::Full { values, .. } => values,
            DocValueBlock::Optional { values, .. } | DocValueBlock::Multivalued { values, .. } => {
                values.resize(values.len() + num_missing, missing);
                values
            }
        }
    }

    /// Removes duplicate (doc, value) pairs, so that a value repeated within a doc is counted
    /// once. Returns whether a doc still has several values.
    ///
    /// Within a doc, the values are then either sorted or at most two.
    #[inline]
    fn dedup(&mut self) -> bool {
        match self {
            DocValueBlock::Full { .. } | DocValueBlock::Optional { .. } => false,
            DocValueBlock::Multivalued { docs, values, .. } => dedup_docid_val_pairs(docs, values),
        }
    }

    /// Checks the contract of the block, in debug builds.
    #[inline]
    fn debug_check(&self) {
        if !cfg!(debug_assertions) {
            return;
        }
        let (docs, values): (&[DocId], &[u64]) = match self {
            DocValueBlock::Full { docs, values } => (docs, values),
            DocValueBlock::Optional { docs, values, .. } => {
                assert!(
                    StrictlySortedU32Slice::try_new(docs).is_some(),
                    "an optional block must have at most one value per doc, in doc order"
                );
                (docs, values)
            }
            DocValueBlock::Multivalued { docs, values, .. } => {
                assert!(docs.is_sorted(), "a block must be in doc order");
                (docs, values)
            }
        };
        let requested_docs: StrictlySortedU32Slice = self.requested_docs();
        assert_eq!(docs.len(), values.len());
        assert!(
            docs.iter()
                .all(|doc| requested_docs.binary_search(doc).is_ok()),
            "a block must only contain requested docs"
        );
    }
}

/// The distinct (doc, value) pairs of a block, in doc order.
///
/// Contract: within a doc, values are either sorted or at most two. So, for any monotonic mapping
/// of the values (e.g. value to histogram bucket), equal results are consecutive.
#[derive(Clone, Copy, Debug)]
pub(crate) struct DocValues<'a> {
    // Invariant: same length as `values`. `values[i]` belongs to `doc_ids[i]`.
    doc_ids: &'a [DocId],
    values: &'a [u64],
    /// Whether at least one doc has several values.
    multivalued: bool,
    /// Number of docs requested, including the docs without a value.
    num_docs: usize,
}

impl<'a> DocValues<'a> {
    #[inline]
    pub(crate) fn iter(self) -> impl Iterator<Item = (DocId, u64)> + 'a {
        self.doc_ids
            .iter()
            .copied()
            .zip(self.values.iter().copied())
    }

    #[inline]
    pub(crate) fn values(self) -> &'a [u64] {
        self.values
    }

    /// Whether at least one doc has several values in this block.
    #[inline]
    pub(crate) fn is_multivalued(self) -> bool {
        self.multivalued
    }

    /// The docs that have a value, aligned with [`Self::values`]. Returns `None` if a doc has
    /// several values.
    #[inline]
    pub(crate) fn distinct_doc_ids(self) -> Option<StrictlySortedU32Slice<'a>> {
        if self.multivalued {
            return None;
        }
        // The pairs are in doc order, and no doc is repeated.
        Some(StrictlySortedU32Slice::assume_sorted(self.doc_ids))
    }

    /// The values aligned with the requested docs: `result[i]` is the value of `docs[i]`.
    /// Returns `None` unless every requested doc has exactly one value.
    #[inline]
    pub(crate) fn one_value_per_doc(self) -> Option<&'a [u64]> {
        // The docs of the pairs are all requested docs. If none is repeated, having as many pairs
        // as requested docs means that no doc is missing.
        if self.multivalued || self.values.len() != self.num_docs {
            return None;
        }
        Some(self.values)
    }
}

/// Inserts `missing` for the docs without a value. On return, `values` is aligned with
/// `requested_docs`.
///
/// Precondition: `docs` is a subset of `requested_docs`, aligned with `values`.
#[inline]
fn fill_missing_optional(
    requested_docs: StrictlySortedU32Slice<'_>,
    docs: &[DocId],
    values: &mut Vec<u64>,
    missing: u64,
) {
    // Rewrite backwards so unread compact values are not overwritten.
    let mut remaining_hits: usize = docs.len();
    values.resize(requested_docs.len(), missing);
    for (target_idx, &doc) in requested_docs.iter().enumerate().rev() {
        let value = if remaining_hits > 0 && docs[remaining_hits - 1] == doc {
            remaining_hits -= 1;
            values[remaining_hits]
        } else {
            missing
        };
        values[target_idx] = value;
    }
    debug_assert_eq!(remaining_hits, 0);
}

/// Inserts a (doc, `missing`) pair for the docs without a value, in doc order.
///
/// Precondition: `num_missing` is the number of docs of `requested_docs` that are not in `docs`.
fn fill_missing_multivalued(
    requested_docs: StrictlySortedU32Slice<'_>,
    docs: &mut Vec<DocId>,
    values: &mut Vec<u64>,
    missing: u64,
    num_missing: usize,
) {
    // Rewrite backwards so that each value moves at most once, without overwriting unread values.
    // The entries before `source_end` are unread, the ones from `target_end` are written.
    let mut source_end: usize = docs.len();
    let mut target_end: usize = source_end + num_missing;
    docs.resize(target_end, 0);
    values.resize(target_end, missing);
    for &doc in requested_docs.iter().rev() {
        if source_end == target_end {
            // No missing doc is left: the remaining entries are already in place.
            return;
        }
        if source_end == 0 || docs[source_end - 1] != doc {
            target_end -= 1;
            docs[target_end] = doc;
            values[target_end] = missing;
            continue;
        }
        while source_end > 0 && docs[source_end - 1] == doc {
            source_end -= 1;
            target_end -= 1;
            docs[target_end] = doc;
            values[target_end] = values[source_end];
        }
    }
    debug_assert_eq!(source_end, target_end);
}

/// Sorts values within each document when needed for deduplication.
/// Entries must already be grouped by document. Groups of at most two values do not
/// need sorting for deduplication, so only larger groups are sorted.
fn sort_values_per_doc_for_dedup(docids: &[DocId], values: &mut [u64]) {
    let mut start = 0;
    while start < docids.len() {
        let doc = docids[start];
        let mut end = start + 1;
        while end < docids.len() && docids[end] == doc {
            end += 1;
        }
        if end - start > 2 {
            values[start..end].sort_unstable();
        }
        start = end;
    }
}

/// Removes duplicate (doc_id, value) pairs, so that a value repeated within a doc is counted
/// once. Returns whether a doc still has several values.
///
/// Entries must be sorted by doc_id, but values within the same doc may not be sorted
/// (e.g. `(0,1), (0,2), (0,1)`).
/// We group consecutive entries by doc_id, sort values within each group
/// if it has more than 2 elements, then deduplicate adjacent pairs.
///
/// Skips entirely if no doc_id appears more than once in the block.
fn dedup_docid_val_pairs(docids: &mut Vec<DocId>, values: &mut Vec<u64>) -> bool {
    let has_repeated_doc: bool = docids.windows(2).any(|pair| pair[0] == pair[1]);
    if !has_repeated_doc {
        return false;
    }

    sort_values_per_doc_for_dedup(docids, values);

    // Now duplicates are adjacent — deduplicate in place.
    let mut write = 0;
    let mut multivalued = false;
    for read in 1..docids.len() {
        if docids[read] != docids[write] || values[read] != values[write] {
            // write has not been incremented yet, so
            // docids[write] is the last written value.
            multivalued |= docids[read] == docids[write];
            write += 1;
            if write != read {
                docids[write] = docids[read];
                values[write] = values[read];
            }
        }
    }
    let new_len = write + 1;
    docids.truncate(new_len);
    values.truncate(new_len);
    multivalued
}

#[cfg(test)]
mod tests {
    use columnar::Cardinality;

    use super::*;
    use crate::aggregation::value_source::ValueSourceBuffers;

    fn sorted(docs: &[DocId]) -> StrictlySortedU32Slice<'_> {
        StrictlySortedU32Slice::try_new(docs).unwrap()
    }

    /// Builds a block of the variant of `cardinality`, holding the (doc, value) pairs `entries`.
    fn new_block<'a>(
        cardinality: Cardinality,
        requested_docs: &'a [DocId],
        entries: &[(DocId, u64)],
        buffers: &'a mut ValueSourceBuffers,
    ) -> DocValueBlock<'a> {
        buffers.clear();
        for &(doc, value) in entries {
            buffers.doc_ids.push(doc);
            buffers.values.push(value);
        }
        let requested_docs: StrictlySortedU32Slice = sorted(requested_docs);
        let docs: &'a mut Vec<DocId> = &mut buffers.doc_ids;
        let values: &'a mut Vec<u64> = &mut buffers.values;
        match cardinality {
            Cardinality::Full => DocValueBlock::Full {
                docs: requested_docs,
                values,
            },
            Cardinality::Optional => DocValueBlock::Optional {
                requested_docs,
                docs,
                values,
            },
            Cardinality::Multivalued => DocValueBlock::Multivalued {
                requested_docs,
                docs,
                values,
            },
        }
    }

    #[test]
    fn test_is_multivalued_checks_loaded_values() {
        let mut buffers = ValueSourceBuffers::default();
        for (entries, expected) in [
            (vec![], false),
            (vec![(0, 12)], false),
            (vec![(0, 12), (1, 15), (2, 25)], false),
            (vec![(0, 12), (2, 25)], false),
            (vec![(0, 12), (0, 15)], true),
            (vec![(0, 12), (2, 25), (2, 28)], true),
        ] {
            let block = new_block(Cardinality::Multivalued, &[0, 1, 2], &entries, &mut buffers);
            let doc_values = block.into_distinct_doc_values(Some(99));
            assert_eq!(doc_values.is_multivalued(), expected);
        }
        // The two values are equal: after dedup, doc 0 has a single value.
        let entries = [(0, 12), (0, 12)];
        let block = new_block(Cardinality::Multivalued, &[0], &entries, &mut buffers);
        assert!(!block.into_distinct_doc_values(None).is_multivalued());
    }

    #[test]
    fn test_full_block_ignores_stale_doc_ids() {
        let mut buffers = ValueSourceBuffers {
            values: vec![20, 40, 80],
            doc_ids: vec![0, 0],
            row_ids: Vec::new(),
        };
        let docs = [2, 4, 8];
        let block = DocValueBlock::Full {
            docs: sorted(&docs),
            values: &mut buffers.values,
        };
        let doc_values = block.into_distinct_doc_values(None);
        assert_eq!(
            doc_values.iter().collect::<Vec<_>>(),
            [(2, 20), (4, 40), (8, 80)]
        );
        assert!(!doc_values.is_multivalued());
    }

    #[test]
    fn test_optional_block_missing() {
        let docs = [0, 1, 2, 4];
        let entries = [(1, 10), (4, 40)];
        let mut buffers = ValueSourceBuffers::default();

        let block = new_block(Cardinality::Optional, &docs, &entries, &mut buffers);
        let doc_values = block.into_distinct_doc_values(None);
        assert_eq!(doc_values.iter().collect::<Vec<_>>(), entries);

        let block = new_block(Cardinality::Optional, &docs, &entries, &mut buffers);
        let doc_values = block.into_distinct_doc_values(Some(99));
        assert_eq!(
            doc_values.iter().collect::<Vec<_>>(),
            [(0, 99), (1, 10), (2, 99), (4, 40)]
        );
        assert_eq!(doc_values.values(), [99, 10, 99, 40]);

        let block = new_block(Cardinality::Optional, &docs, &entries, &mut buffers);
        assert_eq!(block.into_distinct_values(Some(99)), [10, 40, 99, 99]);
    }

    #[test]
    fn test_multivalued_block_deduplication() {
        let docs = [0, 1];
        let entries = [(0, 3), (0, 1), (0, 3), (1, 5), (1, 5)];
        let mut buffers = ValueSourceBuffers::default();

        let block = new_block(Cardinality::Multivalued, &docs, &entries, &mut buffers);
        let doc_values = block.into_distinct_doc_values(None);
        assert_eq!(
            doc_values.iter().collect::<Vec<_>>(),
            [(0, 1), (0, 3), (1, 5)]
        );

        let block = new_block(Cardinality::Multivalued, &docs, &entries, &mut buffers);
        assert_eq!(block.into_distinct_values(None), [1, 3, 5]);

        // Duplicates are kept.
        let block = new_block(Cardinality::Multivalued, &docs, &entries, &mut buffers);
        let loaded: LoadedValues = block.into_loaded_values();
        assert_eq!(loaded.values, [3, 1, 3, 5, 5]);
        assert_eq!(loaded.num_docs_without_value, 0);
    }

    #[test]
    fn test_doc_values_docs() {
        let docs = [1, 3, 5];
        let mut buffers = ValueSourceBuffers::default();

        // One value per doc.
        let entries = [(1, 10), (3, 30), (5, 50)];
        let block = new_block(Cardinality::Optional, &docs, &entries, &mut buffers);
        let doc_values = block.into_distinct_doc_values(None);
        assert_eq!(doc_values.one_value_per_doc(), Some(&[10, 30, 50][..]));
        assert_eq!(&*doc_values.distinct_doc_ids().unwrap(), &[1, 3, 5]);

        // Doc 3 has no value.
        let entries = [(1, 10), (5, 50)];
        let block = new_block(Cardinality::Optional, &docs, &entries, &mut buffers);
        let doc_values = block.into_distinct_doc_values(None);
        assert_eq!(doc_values.one_value_per_doc(), None);
        assert_eq!(&*doc_values.distinct_doc_ids().unwrap(), &[1, 5]);
        let block = new_block(Cardinality::Optional, &docs, &entries, &mut buffers);
        let doc_values = block.into_distinct_doc_values(Some(7));
        assert_eq!(doc_values.one_value_per_doc(), Some(&[10, 7, 50][..]));
        assert_eq!(&*doc_values.distinct_doc_ids().unwrap(), &[1, 3, 5]);

        // As many values as docs, but doc 1 has two values and doc 3 has none.
        let entries = [(1, 10), (1, 11), (5, 50)];
        let block = new_block(Cardinality::Multivalued, &docs, &entries, &mut buffers);
        let doc_values = block.into_distinct_doc_values(None);
        assert_eq!(doc_values.one_value_per_doc(), None);
        assert!(doc_values.distinct_doc_ids().is_none());

        // The two values of doc 1 are equal: it counts as a single value.
        let entries = [(1, 10), (1, 10), (3, 30), (5, 50)];
        let block = new_block(Cardinality::Multivalued, &docs, &entries, &mut buffers);
        let doc_values = block.into_distinct_doc_values(None);
        assert_eq!(doc_values.one_value_per_doc(), Some(&[10, 30, 50][..]));
        assert_eq!(&*doc_values.distinct_doc_ids().unwrap(), &[1, 3, 5]);
    }

    #[test]
    fn test_multivalued_missing_merge() {
        let docs = [0, 2, 5, 9];
        let mut buffers = ValueSourceBuffers::default();
        // Cover missing documents before, between, and after present documents, including
        // entirely missing/present batches. Preserve repeated values and their order.
        for present_docs in 0..1 << docs.len() {
            let mut entries = Vec::new();
            let mut expected = Vec::new();
            for (idx, &doc) in docs.iter().enumerate() {
                if present_docs & (1 << idx) == 0 {
                    expected.push((doc, 99));
                } else {
                    let values = [(doc, 20), (doc, 10), (doc, 20)];
                    entries.extend(values);
                    expected.extend(values);
                }
            }
            let block = new_block(Cardinality::Multivalued, &docs, &entries, &mut buffers);
            let filled: DocValueBlock = block.fill_missing(99);
            assert!(matches!(filled, DocValueBlock::Multivalued { .. }));
            let (doc_ids, values) = filled.into_doc_ids_and_values();
            assert_eq!(doc_ids.len(), values.len());
            let pairs: Vec<(DocId, u64)> = doc_ids
                .iter()
                .copied()
                .zip(values.iter().copied())
                .collect();
            assert_eq!(pairs, expected);
        }

        let block = new_block(Cardinality::Multivalued, &[], &[], &mut buffers);
        let (doc_ids, values) = block.fill_missing(99).into_doc_ids_and_values();
        assert!(doc_ids.is_empty() && values.is_empty());
    }

    /// The checks of the contract only run in debug builds.
    #[cfg(debug_assertions)]
    #[test]
    #[should_panic(expected = "a block must only contain requested docs")]
    fn test_block_with_unrequested_doc_panics() {
        let mut buffers = ValueSourceBuffers::default();
        new_block(Cardinality::Optional, &[1, 3], &[(2, 20)], &mut buffers)
            .into_distinct_values(None);
    }

    #[test]
    fn test_missing_values() {
        let requested_docs = StrictlySortedU32Slice::try_new(&[1, 3, 5, 8]).unwrap();

        let mut values = vec![10, 30, 50, 80];
        let full = DocValueBlock::Full {
            docs: requested_docs,
            values: &mut values,
        };
        assert_eq!(full.num_docs_without_value(), 0);
        let (doc_ids, values) = full.fill_missing(99).into_doc_ids_and_values();
        assert_eq!(doc_ids, [1, 3, 5, 8]);
        assert_eq!(values, [10, 30, 50, 80]);

        let mut docs = vec![3, 8];
        let mut values = vec![30, 80];
        let optional = DocValueBlock::Optional {
            requested_docs,
            docs: &mut docs,
            values: &mut values,
        };
        assert_eq!(optional.num_docs_without_value(), 2);
        let filled = optional.fill_missing(99);
        assert!(matches!(filled, DocValueBlock::Full { .. }));
        let (doc_ids, values) = filled.into_doc_ids_and_values();
        assert_eq!(doc_ids, [1, 3, 5, 8]);
        assert_eq!(values, [99, 30, 99, 80]);

        let mut docs = vec![1, 3, 3, 3];
        let mut values = vec![10, 32, 31, 32];
        let mut multivalued = DocValueBlock::Multivalued {
            requested_docs,
            docs: &mut docs,
            values: &mut values,
        };
        assert!(multivalued.dedup());
        assert_eq!(multivalued.num_docs_without_value(), 2);
        let (doc_ids, values) = multivalued.fill_missing(99).into_doc_ids_and_values();
        assert_eq!(doc_ids, [1, 3, 3, 5, 8]);
        assert_eq!(values, [10, 31, 32, 99, 99]);
    }

    #[test]
    fn test_into_values_with_missing() {
        let mut docs = vec![3, 3];
        let mut values = vec![31, 32];
        let block = DocValueBlock::Multivalued {
            requested_docs: StrictlySortedU32Slice::try_new(&[1, 3, 5]).unwrap(),
            docs: &mut docs,
            values: &mut values,
        };
        assert_eq!(block.into_values_with_missing(99), [31, 32, 99, 99]);
    }

    #[test]
    fn test_sort_values_per_doc_for_dedup() {
        let docids = vec![0, 0, 1, 1, 1, 2, 2, 2, 2];
        let mut values = vec![3, 1, 4, 2, 4, 9, 5, 7, 5];

        sort_values_per_doc_for_dedup(&docids, &mut values);

        assert_eq!(docids, [0, 0, 1, 1, 1, 2, 2, 2, 2]);
        assert_eq!(values, [3, 1, 2, 4, 4, 5, 5, 7, 9]);
    }

    #[test]
    fn test_dedup_docid_val_pairs_consecutive() {
        let mut docids = vec![0, 0, 2, 3];
        let mut values = vec![10, 10, 10, 10];
        let multivalued: bool = dedup_docid_val_pairs(&mut docids, &mut values);
        assert_eq!(docids, [0, 2, 3]);
        assert_eq!(values, [10, 10, 10]);
        assert!(!multivalued);
    }

    #[test]
    fn test_dedup_docid_val_pairs_non_consecutive() {
        // (0,1), (0,2), (0,1) — duplicate value not adjacent
        let mut docids = vec![0, 0, 0];
        let mut values = vec![1, 2, 1];
        let multivalued: bool = dedup_docid_val_pairs(&mut docids, &mut values);
        assert_eq!(docids, [0, 0]);
        assert_eq!(values, [1, 2]);
        assert!(multivalued);
    }

    #[test]
    fn test_dedup_docid_val_pairs_multi_doc() {
        // doc 0: values [3, 1, 3], doc 1: values [5, 5]
        let mut docids = vec![0, 0, 0, 1, 1];
        let mut values = vec![3, 1, 3, 5, 5];
        let multivalued: bool = dedup_docid_val_pairs(&mut docids, &mut values);
        assert_eq!(docids, [0, 0, 1]);
        assert_eq!(values, [1, 3, 5]);
        assert!(multivalued);
    }

    #[test]
    fn test_dedup_docid_val_pairs_no_duplicates() {
        let mut docids = vec![0, 0, 1];
        let mut values = vec![1, 2, 3];
        let multivalued: bool = dedup_docid_val_pairs(&mut docids, &mut values);
        assert_eq!(docids, [0, 0, 1]);
        assert_eq!(values, [1, 2, 3]);
        assert!(multivalued);
    }

    #[test]
    fn test_dedup_docid_val_pairs_single_element() {
        let mut docids = vec![0];
        let mut values = vec![1];
        assert!(!dedup_docid_val_pairs(&mut docids, &mut values));
        assert_eq!(docids, [0]);
        assert_eq!(values, [1]);
    }
}
