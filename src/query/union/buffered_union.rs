use common::TinySet;

use crate::docset::{
    fill_bitset_block_default, DocSet, COLLECT_BLOCK_BUFFER_LEN, TERMINATED,
    UNION_WINDOW_NUM_TINYBITSETS as WINDOW_NUM_TINYBITSETS,
};
use crate::query::score_combiner::{DoNothingCombiner, ScoreCombiner};
use crate::query::size_hint::estimate_union;
use crate::query::Scorer;
use crate::{DocId, Score};

// Number of document IDs covered by one `MatchWindow` (4,096).
const WINDOW_LEN: u32 = WINDOW_NUM_TINYBITSETS as u32 * 64;

// Switch from direct child stepping to `MatchWindow` once this many advanced
// or sought docs fall inside a single 4,096-doc window.
const DOCS_PER_WINDOW_TO_BUFFER: u8 = 16;

/// Precomputed matches and combined scores for a `WINDOW_LEN` (4,096) doc ID range
/// starting at `start_doc`.
///
/// Children are advanced to `start_doc + WINDOW_LEN` in one batch per window,
/// then matches are drained from `bitsets` in doc ID order.
struct MatchWindow<TScoreCombiner> {
    /// Presence bitsets for upcoming matching docs.
    ///
    /// Bucket `i` covers `[start_doc + i*64, start_doc + (i+1)*64)`.
    bitsets: [TinySet; WINDOW_NUM_TINYBITSETS],
    /// Per-doc score combiners for this window.
    scores: [TScoreCombiner; WINDOW_LEN as usize],
    /// Index of the current `TinySet` bucket.
    bucket_idx: usize,
    /// First doc ID (inclusive) covered by this window.
    start_doc: DocId,
}

impl<TScoreCombiner: ScoreCombiner> MatchWindow<TScoreCombiner> {
    #[inline(always)]
    fn advance(&mut self, doc: &mut DocId, score: &mut Score) -> bool {
        while self.bucket_idx < WINDOW_NUM_TINYBITSETS {
            if let Some(val) = self.bitsets[self.bucket_idx].pop_lowest() {
                let delta = val + (self.bucket_idx as u32) * 64;
                *doc = self.start_doc + delta;
                if TScoreCombiner::REQUIRES_SCORING {
                    let score_combiner = &mut self.scores[delta as usize];
                    *score = score_combiner.score();
                    score_combiner.clear();
                }
                return true;
            }
            self.bucket_idx += 1;
        }
        false
    }

    /// Clears all matches at offset `< offset` (pass `WINDOW_LEN` to clear the whole window).
    #[inline]
    fn clear_before(&mut self, offset: u32) {
        let new_bucket_idx = offset as usize / 64;
        self.bitsets[self.bucket_idx..new_bucket_idx].fill(TinySet::empty());
        if TScoreCombiner::REQUIRES_SCORING {
            for score_combiner in &mut self.scores[self.bucket_idx * 64..offset as usize] {
                score_combiner.clear();
            }
        }
        self.bucket_idx = new_bucket_idx;
        if new_bucket_idx < WINDOW_NUM_TINYBITSETS {
            self.bitsets[new_bucket_idx] = self.bitsets[new_bucket_idx]
                .intersect(TinySet::range_greater_or_equal(offset % 64));
        }
    }
}

/// Creates a `DocSet` that iterates through the union of two or more `DocSet`s.
///
/// Starts by stepping child scorers directly. Once enough advanced or sought docs
/// land inside a single 4,096-doc window, lazily allocates and fills a `MatchWindow`.
/// Sparse unions and sparse seeks stay unbuffered.
pub struct BufferedUnionScorer<TScorer, TScoreCombiner = DoNothingCombiner> {
    /// Active child scorers. While `match_window` is `None`, every child is at `>= self.doc`.
    docsets: Vec<TScorer>,
    /// Upcoming matching docs strictly after `self.doc` when buffering is active.
    match_window: Option<Box<MatchWindow<TScoreCombiner>>>,
    docs_in_window: u8,
    window_start: DocId,
    /// Combiner prototype (also used to score matches on demand when `match_window` is `None`).
    score_combiner: TScoreCombiner,
    doc: DocId,
    /// Combined score for `self.doc` when `match_window` is `Some`.
    score: Score,
    num_docs: u32,
}

#[inline]
fn fill_docsets_bitset<TScorer: DocSet>(
    docsets: &mut Vec<TScorer>,
    min_doc: DocId,
    bitset: &mut [TinySet],
) -> DocId {
    let window_end = min_doc + bitset.len() as DocId * 64;
    let mut min_next = TERMINATED;
    let mut any_terminated = false;
    for docset in docsets.iter_mut() {
        let mut doc = docset.doc();
        if doc < window_end {
            doc = docset.fill_bitset_block(min_doc, bitset);
        }
        any_terminated |= doc == TERMINATED;
        min_next = min_next.min(doc);
    }
    if any_terminated {
        docsets.retain(|docset| docset.doc() != TERMINATED);
    }
    min_next
}

impl<TScorer: Scorer, TScoreCombiner: ScoreCombiner> BufferedUnionScorer<TScorer, TScoreCombiner> {
    /// num_docs is the number of documents in the segment.
    pub(crate) fn build(
        mut docsets: Vec<TScorer>,
        score_combiner_fn: impl FnOnce() -> TScoreCombiner,
        num_docs: u32,
    ) -> BufferedUnionScorer<TScorer, TScoreCombiner> {
        docsets.retain(|docset| docset.doc() != TERMINATED);
        let doc = docsets.iter().map(DocSet::doc).min().unwrap_or(TERMINATED);
        BufferedUnionScorer {
            docsets,
            match_window: None,
            docs_in_window: 0,
            window_start: doc,
            score_combiner: score_combiner_fn(),
            doc,
            score: 0.0,
            num_docs,
        }
    }

    #[inline]
    fn record_window_doc(&mut self, doc: DocId) -> bool {
        if doc - self.window_start < WINDOW_LEN {
            self.docs_in_window = self.docs_in_window.saturating_add(1);
            self.docs_in_window >= DOCS_PER_WINDOW_TO_BUFFER
        } else {
            self.window_start = doc;
            self.docs_in_window = 1;
            false
        }
    }

    #[inline]
    fn min_child_doc(&self) -> DocId {
        self.docsets
            .iter()
            .map(DocSet::doc)
            .min()
            .unwrap_or(TERMINATED)
    }

    // Keep out-of-line so `advance` stays small and insensitive to codegen drift.
    #[inline(never)]
    fn fill_match_window(&mut self) -> DocId {
        let min_doc = self.min_child_doc();
        if min_doc == TERMINATED {
            self.docsets.clear();
            self.match_window = None;
            self.doc = TERMINATED;
            return TERMINATED;
        }
        let window = self.match_window.get_or_insert_with(|| {
            self.score_combiner.clear();
            Box::new(MatchWindow {
                bitsets: [TinySet::empty(); WINDOW_NUM_TINYBITSETS],
                scores: [self.score_combiner; WINDOW_LEN as usize],
                bucket_idx: WINDOW_NUM_TINYBITSETS,
                start_doc: 0,
            })
        });
        window.start_doc = min_doc;
        window.bucket_idx = 0;
        if TScoreCombiner::REQUIRES_SCORING {
            let window_end = min_doc + WINDOW_LEN;
            let mut any_terminated = false;
            for scorer in &mut self.docsets {
                let mut doc = scorer.doc();
                while doc < window_end {
                    let delta = doc - min_doc;
                    window.bitsets[(delta / 64) as usize].insert_mut(delta % 64);
                    window.scores[delta as usize].update(scorer);
                    doc = scorer.advance();
                }
                any_terminated |= doc == TERMINATED;
            }
            if any_terminated {
                self.docsets.retain(|scorer| scorer.doc() != TERMINATED);
            }
        } else {
            fill_docsets_bitset(&mut self.docsets, min_doc, &mut window.bitsets);
        }
        self.docs_in_window = 0;
        window.advance(&mut self.doc, &mut self.score);
        self.doc
    }

    fn score_unbuffered(&mut self) -> Score {
        self.score_combiner.clear();
        for scorer in &mut self.docsets {
            if scorer.doc() == self.doc {
                self.score_combiner.update(scorer);
            }
        }
        self.score_combiner.score()
    }
}

impl<TScorer, TScoreCombiner> DocSet for BufferedUnionScorer<TScorer, TScoreCombiner>
where
    TScorer: Scorer,
    TScoreCombiner: ScoreCombiner,
{
    fn advance(&mut self) -> DocId {
        if let Some(window) = self.match_window.as_mut() {
            if window.advance(&mut self.doc, &mut self.score) {
                return self.doc;
            }
            return self.fill_match_window();
        }
        let cur = self.doc;
        if cur == TERMINATED {
            return TERMINATED;
        }
        let mut next = TERMINATED;
        for docset in &mut self.docsets {
            let mut doc = docset.doc();
            if doc <= cur {
                doc = docset.advance();
            }
            next = next.min(doc);
        }
        self.doc = next;
        if next != TERMINATED && self.record_window_doc(next) {
            return self.fill_match_window();
        }
        next
    }

    fn fill_buffer(&mut self, buffer: &mut [DocId; COLLECT_BLOCK_BUFFER_LEN]) -> usize {
        if self.doc == TERMINATED {
            return 0;
        }
        let mut count = 0;
        while self.match_window.is_none() || TScoreCombiner::REQUIRES_SCORING {
            buffer[count] = self.doc;
            count += 1;
            if self.advance() == TERMINATED || count == COLLECT_BLOCK_BUFFER_LEN {
                return count;
            }
        }

        while let Some(window) = self.match_window.as_mut() {
            // `self.doc` has already been popped from `self.match_window`.
            buffer[count] = self.doc;
            count += 1;
            while window.bucket_idx < WINDOW_NUM_TINYBITSETS {
                let mut tinyset = window.bitsets[window.bucket_idx];
                while let Some(val) = tinyset.pop_lowest() {
                    self.doc = window.start_doc + (window.bucket_idx as u32) * 64 + val;
                    if count >= COLLECT_BLOCK_BUFFER_LEN {
                        window.bitsets[window.bucket_idx] = tinyset;
                        return COLLECT_BLOCK_BUFFER_LEN;
                    }
                    buffer[count] = self.doc;
                    count += 1;
                }
                window.bitsets[window.bucket_idx] = TinySet::empty();
                window.bucket_idx += 1;
            }
            if self.fill_match_window() == TERMINATED || count >= COLLECT_BLOCK_BUFFER_LEN {
                return count;
            }
        }
        count
    }

    fn seek(&mut self, target: DocId) -> DocId {
        if self.doc >= target {
            return self.doc;
        }
        if let Some(window) = self.match_window.as_mut() {
            let offset = target - window.start_doc;
            if offset < WINDOW_LEN {
                self.docs_in_window = self.docs_in_window.saturating_add(1);
                window.clear_before(offset);
                return self.advance();
            }
            self.window_start = target;
            // Keep `match_window` across consecutive dense windows; drop on long jumps
            // or sparse windows.
            if self.docs_in_window < DOCS_PER_WINDOW_TO_BUFFER || target - self.doc >= WINDOW_LEN {
                self.match_window = None;
                self.docs_in_window = 0;
            } else {
                window.clear_before(WINDOW_LEN);
            }
        }

        let mut min_doc = TERMINATED;
        for docset in &mut self.docsets {
            let mut doc = docset.doc();
            if doc < target {
                doc = docset.seek(target);
            }
            min_doc = min_doc.min(doc);
        }
        self.doc = min_doc;

        if min_doc == TERMINATED {
            self.match_window = None;
            return TERMINATED;
        }
        if self.record_window_doc(target) {
            return self.fill_match_window();
        }
        min_doc
    }

    // Use the default seek_danger: forwarding to children can leave them invalid
    // when another child matches, making an ordinary seek or refill unsafe (#3086).

    #[inline]
    fn doc(&self) -> DocId {
        self.doc
    }

    fn size_hint(&self) -> u32 {
        estimate_union(self.docsets.iter().map(DocSet::size_hint), self.num_docs)
    }

    fn cost(&self) -> u64 {
        self.docsets.iter().map(|docset| docset.cost()).sum()
    }

    fn fill_bitset_block(&mut self, min_doc: DocId, bitset: &mut [TinySet]) -> DocId {
        if self.match_window.is_none() {
            self.doc = fill_docsets_bitset(&mut self.docsets, min_doc, bitset);
            return self.doc;
        }
        fill_bitset_block_default(self, min_doc, bitset)
    }

    // TODO Also implement `count` with deletes efficiently.
    fn count_including_deleted(&mut self) -> u32 {
        if self.doc == TERMINATED {
            return 0;
        }
        let mut count = 0u32;
        let mut min_doc = self.doc;
        if let Some(window) = self.match_window.take() {
            count = window.bitsets[window.bucket_idx..]
                .iter()
                .map(|bitset| bitset.len())
                .sum::<u32>()
                + 1;
            min_doc = self.min_child_doc();
        }
        let mut bitsets = [TinySet::empty(); WINDOW_NUM_TINYBITSETS];
        while min_doc != TERMINATED {
            min_doc = fill_docsets_bitset(&mut self.docsets, min_doc, &mut bitsets);
            for bitset in &mut bitsets {
                count += bitset.len();
                bitset.clear();
            }
        }
        self.doc = TERMINATED;
        count
    }
}

impl<TScorer, TScoreCombiner> Scorer for BufferedUnionScorer<TScorer, TScoreCombiner>
where
    TScoreCombiner: ScoreCombiner,
    TScorer: Scorer,
{
    #[inline]
    fn score(&mut self) -> Score {
        if !TScoreCombiner::REQUIRES_SCORING {
            return self.score_combiner.score();
        }
        if self.match_window.is_some() {
            return self.score;
        }
        self.score_unbuffered()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use common::TinySet;
    use proptest::prelude::*;

    use super::{BufferedUnionScorer, WINDOW_LEN};
    use crate::docset::{DocSet, COLLECT_BLOCK_BUFFER_LEN, TERMINATED};
    use crate::query::score_combiner::{DoNothingCombiner, SumCombiner};
    use crate::query::{ConstScorer, Scorer, VecDocSet};
    use crate::{DocId, Score};

    #[derive(Clone, Debug)]
    enum Op {
        Advance,
        SeekDelta(u32),
        FillBuffer,
        FillBitset(u32),
    }

    fn arb_op() -> impl Strategy<Value = Op> {
        prop_oneof![
            3 => Just(Op::Advance),
            4 => (1u32..32).prop_map(Op::SeekDelta),
            2 => (32u32..512).prop_map(Op::SeekDelta),
            2 => (512u32..WINDOW_LEN * 2).prop_map(Op::SeekDelta),
            1 => Just(Op::FillBuffer),
            1 => (0u32..512).prop_map(Op::FillBitset),
        ]
    }

    proptest! {
        #[test]
        fn test_buffered_union_adaptive_modes(
            postings in prop::collection::vec(
                (prop::collection::btree_set(0u32..(WINDOW_LEN * 3), 0..40), 1u8..20),
                1..12,
            ),
            ops in prop::collection::vec(arb_op(), 1..40),
        ) {
            let mut expected: BTreeMap<DocId, Score> = BTreeMap::new();
            for (docs, score) in &postings {
                for &doc in docs {
                    *expected.entry(doc).or_insert(0.0) += f32::from(*score);
                }
            }
            let expected_docs: Vec<DocId> = expected.keys().copied().collect();

            let make_scorers = || {
                postings
                    .iter()
                    .map(|(docs, score)| {
                        ConstScorer::new(
                            VecDocSet::from(docs.iter().copied().collect::<Vec<_>>()),
                            f32::from(*score),
                        )
                    })
                    .collect::<Vec<_>>()
            };

            let num_docs = WINDOW_LEN * 3;

            // 1. Full advance + score.
            let mut union =
                BufferedUnionScorer::build(make_scorers(), SumCombiner::default, num_docs);
            for (&doc, &score) in &expected {
                prop_assert_eq!(union.doc(), doc);
                prop_assert_eq!(union.score(), score);
                union.advance();
            }
            prop_assert_eq!(union.doc(), TERMINATED);

            // 2. Full count_including_deleted (unscored & scored).
            let mut count_unscored =
                BufferedUnionScorer::build(make_scorers(), DoNothingCombiner::default, num_docs);
            prop_assert_eq!(count_unscored.count_including_deleted(), expected_docs.len() as u32);
            let mut count_scored =
                BufferedUnionScorer::build(make_scorers(), SumCombiner::default, num_docs);
            prop_assert_eq!(count_scored.count_including_deleted(), expected_docs.len() as u32);

            // 3. Full fill_buffer.
            let mut buf_union =
                BufferedUnionScorer::build(make_scorers(), DoNothingCombiner::default, num_docs);
            let mut collected = Vec::new();
            let mut buf = [0u32; COLLECT_BLOCK_BUFFER_LEN];
            loop {
                let n = buf_union.fill_buffer(&mut buf);
                if n == 0 {
                    break;
                }
                collected.extend_from_slice(&buf[..n]);
            }
            prop_assert_eq!(&collected, &expected_docs);

            // 4. Interleaved advance / seek / fill_buffer / fill_bitset_block / score / count.
            let mut scored =
                BufferedUnionScorer::build(make_scorers(), SumCombiner::default, num_docs);
            let mut unscored =
                BufferedUnionScorer::build(make_scorers(), DoNothingCombiner::default, num_docs);
            let mut idx = 0usize;
            for op in &ops {
                let cur = expected_docs.get(idx).copied().unwrap_or(TERMINATED);
                prop_assert_eq!(scored.doc(), cur);
                prop_assert_eq!(unscored.doc(), cur);
                if cur == TERMINATED {
                    break;
                }
                prop_assert_eq!(scored.score(), expected[&cur]);
                match *op {
                    Op::Advance => {
                        idx += 1;
                        let next = expected_docs.get(idx).copied().unwrap_or(TERMINATED);
                        prop_assert_eq!(scored.advance(), next);
                        prop_assert_eq!(unscored.advance(), next);
                    }
                    Op::SeekDelta(delta) => {
                        let target = cur.saturating_add(delta).min(TERMINATED);
                        idx += expected_docs[idx..].partition_point(|&d| d < target);
                        let next = expected_docs.get(idx).copied().unwrap_or(TERMINATED);
                        prop_assert_eq!(scored.seek(target), next);
                        prop_assert_eq!(unscored.seek(target), next);
                    }
                    Op::FillBuffer => {
                        let mut b1 = [0u32; COLLECT_BLOCK_BUFFER_LEN];
                        let mut b2 = [0u32; COLLECT_BLOCK_BUFFER_LEN];
                        let n1 = scored.fill_buffer(&mut b1);
                        let n2 = unscored.fill_buffer(&mut b2);
                        let end = (idx + COLLECT_BLOCK_BUFFER_LEN).min(expected_docs.len());
                        prop_assert_eq!(n1, end - idx);
                        prop_assert_eq!(n2, end - idx);
                        prop_assert_eq!(&b1[..n1], &expected_docs[idx..end]);
                        prop_assert_eq!(&b2[..n2], &expected_docs[idx..end]);
                        idx = end;
                    }
                    Op::FillBitset(offset) => {
                        let min_doc = cur.saturating_add(offset).min(TERMINATED);
                        let horizon = min_doc.saturating_add(16 * 64).min(TERMINATED);
                        let mut m1 = [TinySet::EMPTY; 16];
                        let mut m2 = [TinySet::EMPTY; 16];
                        let r1 = scored.fill_bitset_block(min_doc, &mut m1);
                        let r2 = unscored.fill_bitset_block(min_doc, &mut m2);
                        let start = idx + expected_docs[idx..].partition_point(|&d| d < min_doc);
                        let end = start + expected_docs[start..].partition_point(|&d| d < horizon);
                        let next = expected_docs.get(end).copied().unwrap_or(TERMINATED);
                        prop_assert_eq!(r1, next);
                        prop_assert_eq!(r2, next);
                        let got1: Vec<DocId> = m1
                            .iter()
                            .enumerate()
                            .flat_map(|(i, ts)| {
                                ts.into_iter().map(move |b| min_doc + i as u32 * 64 + b)
                            })
                            .collect();
                        let got2: Vec<DocId> = m2
                            .iter()
                            .enumerate()
                            .flat_map(|(i, ts)| {
                                ts.into_iter().map(move |b| min_doc + i as u32 * 64 + b)
                            })
                            .collect();
                        prop_assert_eq!(&got1, &expected_docs[start..end]);
                        prop_assert_eq!(&got2, &expected_docs[start..end]);
                        idx = end;
                    }
                }
            }
            let remaining = (expected_docs.len() - idx) as u32;
            prop_assert_eq!(scored.count_including_deleted(), remaining);
            prop_assert_eq!(unscored.count_including_deleted(), remaining);
        }
    }
}
