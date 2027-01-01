use std::cmp::Ordering;
use std::ops::Range;

use common::StrictlySortedU32Slice;

use super::Scorer;
use crate::docset::{SeekDangerResult, COLLECT_BLOCK_BUFFER_LEN};
use crate::index::SegmentReader;
use crate::query::Explanation;
use crate::{DocId, DocSet, Score, TERMINATED};

/// Iterates through all of the documents and scores matched by the DocSet
/// `DocSet`.
pub(crate) fn for_each_scorer<TScorer: Scorer + ?Sized>(
    scorer: &mut TScorer,
    callback: &mut dyn FnMut(DocId, Score),
) {
    let mut doc = scorer.doc();
    while doc != TERMINATED {
        callback(doc, scorer.score());
        doc = scorer.advance();
    }
}

/// Iterates through all of the documents matched by the DocSet
/// `DocSet`.
#[inline]
pub(crate) fn for_each_docset_buffered<T: DocSet + ?Sized>(
    docset: &mut T,
    buffer: &mut [DocId; COLLECT_BLOCK_BUFFER_LEN],
    mut callback: impl FnMut(StrictlySortedU32Slice<'_>),
) {
    // Only used to check the contract of `DocSet` in debug builds.
    let mut last_doc: Option<DocId> = None;
    loop {
        let num_items = docset.fill_buffer(buffer);
        // `DocSet::fill_buffer` returns strictly increasing docs.
        let docs = StrictlySortedU32Slice::assume_sorted(&buffer[..num_items]);
        if cfg!(debug_assertions) {
            if let (Some(last_doc), Some(&first_doc)) = (last_doc, docs.first()) {
                assert!(last_doc < first_doc, "a DocSet must be strictly increasing");
            }
            last_doc = docs.last().copied().or(last_doc);
        }
        callback(docs);
        if num_items != buffer.len() {
            break;
        }
    }
}

/// Calls `callback` with all of the `(doc, score)` for which score
/// is exceeding a given threshold.
///
/// This method is useful for the [`TopDocs`](crate::collector::TopDocs) collector.
/// For all docsets, the blanket implementation has the benefit
/// of prefiltering (doc, score) pairs, avoiding the
/// virtual dispatch cost.
///
/// More importantly, it makes it possible for scorers to implement
/// important optimization (e.g. BlockWAND for union).
pub(crate) fn for_each_pruning_scorer<TScorer: Scorer + ?Sized>(
    scorer: &mut TScorer,
    mut threshold: Score,
    ranges: impl Iterator<Item = Range<DocId>>,
    callback: &mut dyn FnMut(DocId, Score) -> Score,
) {
    let mut doc = scorer.doc();
    for range in ranges {
        if doc < range.start {
            doc = scorer.seek(range.start);
        }
        while doc < range.end {
            let score = scorer.score();
            if score > threshold {
                threshold = callback(doc, score);
            }
            doc = scorer.advance();
        }
    }
}

// Validate before the first callback. Ignore empty intervals and clip to
// the segment, so even an end beyond TERMINATED is safe.
pub(crate) fn checked_ranges(
    ranges: &[Range<DocId>],
    max_doc: DocId,
) -> crate::Result<impl Iterator<Item = Range<DocId>> + Clone + '_> {
    let mut end = 0;
    for range in ranges.iter().filter(|range| !range.is_empty()) {
        if range.start < end {
            return Err(crate::TantivyError::InvalidArgument(
                "document ranges must be ordered and disjoint".to_string(),
            ));
        }
        end = range.end;
    }
    Ok(ranges
        .iter()
        .map(move |r| r.start..r.end.min(max_doc))
        .filter(|r| !r.is_empty()))
}

/// A Weight is the specialization of a `Query`
/// for a given set of segments.
///
/// See [`Query`](crate::query::Query).
pub trait Weight: Send + Sync + 'static {
    /// Returns the scorer for the given segment.
    ///
    /// `boost` is a multiplier to apply to the score.
    ///
    /// See [`Query`](crate::query::Query).
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> crate::Result<Box<dyn Scorer>>;

    /// !!!Dragons ahead!!!
    /// Returns a scorer initialized around `target` for use in an intersection.
    ///
    /// # Warning
    ///
    /// The result and the state of the returned scorer follow the semantics of
    /// [`DocSet::seek_danger`]. When this method returns
    /// [`SeekDangerResult::SeekLowerBound`], the scorer may be in an invalid state and must only
    /// receive further calls to [`DocSet::seek_danger`] until one returns
    /// [`SeekDangerResult::Found`].
    ///
    /// Some scorer types require substantial CPU work to locate their first matching document.
    /// During intersection initialization, this hook lets them start near the current candidate
    /// instead.
    fn scorer_danger(
        &self,
        reader: &SegmentReader,
        target: DocId,
        boost: Score,
    ) -> crate::Result<(SeekDangerResult, Box<dyn Scorer>)> {
        let mut scorer = self.scorer(reader, boost)?;
        let scorer_doc = scorer.doc();
        let seek_danger_result = match scorer_doc.cmp(&target) {
            Ordering::Less => scorer.seek_danger(target),
            Ordering::Equal => SeekDangerResult::Found,
            Ordering::Greater => SeekDangerResult::SeekLowerBound(scorer_doc),
        };
        Ok((seek_danger_result, scorer))
    }

    /// Returns an [`Explanation`] for the given document.
    fn explain(&self, reader: &SegmentReader, doc: DocId) -> crate::Result<Explanation>;

    /// Returns the number documents within the given [`SegmentReader`].
    fn count(&self, reader: &SegmentReader) -> crate::Result<u32> {
        let mut scorer = self.scorer(reader, 1.0)?;
        if let Some(alive_bitset) = reader.alive_bitset() {
            Ok(scorer.count(alive_bitset))
        } else {
            Ok(scorer.count_including_deleted())
        }
    }

    /// Iterates through all of the document matched by the DocSet
    /// `DocSet` and push the scored documents to the collector.
    fn for_each(
        &self,
        reader: &SegmentReader,
        callback: &mut dyn FnMut(DocId, Score),
    ) -> crate::Result<()> {
        let mut scorer = self.scorer(reader, 1.0)?;
        for_each_scorer(scorer.as_mut(), callback);
        Ok(())
    }

    /// Iterates through all of the documents matched by the `DocSet`, and pushes them to the
    /// callback in blocks, without computing their score.
    ///
    /// Successive blocks are also strictly increasing. The last block may be empty.
    fn for_each_no_score(
        &self,
        reader: &SegmentReader,
        callback: &mut dyn FnMut(StrictlySortedU32Slice<'_>),
    ) -> crate::Result<()> {
        let mut docset = self.scorer(reader, 1.0)?;

        let mut buffer = [0u32; COLLECT_BLOCK_BUFFER_LEN];
        for_each_docset_buffered(&mut docset, &mut buffer, callback);
        Ok(())
    }

    /// Calls `callback` with all of the `(doc, score)` for which score
    /// is exceeding a given threshold.
    ///
    /// This method is useful for the [`TopDocs`](crate::collector::TopDocs) collector.
    /// For all docsets, the blanket implementation has the benefit
    /// of prefiltering (doc, score) pairs, avoiding the
    /// virtual dispatch cost.
    ///
    /// More importantly, it makes it possible for scorers to implement
    /// important optimization (e.g. BlockWAND for union).
    fn for_each_pruning(
        &self,
        threshold: Score,
        reader: &SegmentReader,
        callback: &mut dyn FnMut(DocId, Score) -> Score,
    ) -> crate::Result<()> {
        let mut scorer = self.scorer(reader, 1.0)?;
        for_each_pruning_scorer(
            scorer.as_mut(),
            threshold,
            std::iter::once(0..TERMINATED),
            callback,
        );
        Ok(())
    }

    /// Like [`Weight::for_each_pruning`], restricted to a half-open range of segment-local
    /// document IDs. Only hits in `range` can update the threshold. The range does not
    /// affect scoring statistics or filter deleted documents.
    ///
    /// Empty ranges and ranges outside the segment produce no callbacks. The default
    /// implementation seeks the scorer to the lower bound. Weights with specialized
    /// pruning can override this method to keep their optimizations.
    fn for_each_pruning_in_range(
        &self,
        threshold: Score,
        reader: &SegmentReader,
        range: Range<DocId>,
        callback: &mut dyn FnMut(DocId, Score) -> Score,
    ) -> crate::Result<()> {
        let range = range.start..range.end.min(reader.max_doc());
        if range.is_empty() {
            return Ok(());
        }
        let mut scorer = self.scorer(reader, 1.0)?;
        for_each_pruning_scorer(scorer.as_mut(), threshold, std::iter::once(range), callback);
        Ok(())
    }

    /// Like [`Weight::for_each_pruning_in_range`] over several half-open,
    /// segment-local ranges. Nonempty ranges must be sorted and disjoint.
    /// Invalid input is rejected before any callbacks. Adjacent ranges are
    /// allowed. Empty ranges and documents outside the segment are ignored.
    ///
    /// The scorer and threshold are shared across ranges. Only matches inside
    /// the ranges can update the threshold. A union may traverse a gap when
    /// skipping it could change the order of floating-point additions.
    fn for_each_pruning_in_ranges(
        &self,
        threshold: Score,
        reader: &SegmentReader,
        ranges: &[Range<DocId>],
        callback: &mut dyn FnMut(DocId, Score) -> Score,
    ) -> crate::Result<()> {
        let ranges = checked_ranges(ranges, reader.max_doc())?;
        if ranges.clone().next().is_none() {
            return Ok(());
        }
        let mut scorer = self.scorer(reader, 1.0)?;
        for_each_pruning_scorer(scorer.as_mut(), threshold, ranges, callback);
        Ok(())
    }
}
