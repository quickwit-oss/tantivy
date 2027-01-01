use std::ops::{Deref, DerefMut, Range};

use crate::query::term_query::TermScorer;
use crate::query::Scorer;
use crate::{DocId, DocSet, Score, TERMINATED};

/// Takes a term_scorers sorted by their current doc() and a threshold and returns
/// Returns (pivot_len, pivot_ord) defined as follows:
/// - `pivot_doc` lowest document that has a chance of exceeding (>) the threshold score.
/// - `before_pivot_len` number of term_scorers such that term_scorer.doc() < pivot.
/// - `pivot_len` number of term_scorers such that term_scorer.doc() <= pivot.
///
/// We always have `before_pivot_len` < `pivot_len`.
///
/// `None` is returned if we establish that no document can exceed the threshold.
fn find_pivot_doc(
    term_scorers: &[TermScorerWithMaxScore],
    threshold: Score,
) -> Option<(usize, usize, DocId)> {
    let mut max_score = 0.0;
    let mut before_pivot_len = 0;
    let mut pivot_doc = TERMINATED;
    while before_pivot_len < term_scorers.len() {
        let term_scorer = &term_scorers[before_pivot_len];
        max_score += term_scorer.max_score;
        if max_score > threshold {
            pivot_doc = term_scorer.doc();
            break;
        }
        before_pivot_len += 1;
    }
    if pivot_doc == TERMINATED {
        return None;
    }
    // Right now i is an ordinal, we want a len.
    let mut pivot_len = before_pivot_len + 1;
    // Some other term_scorer may be positioned on the same document.
    pivot_len += term_scorers[pivot_len..]
        .iter()
        .take_while(|term_scorer| term_scorer.doc() == pivot_doc)
        .count();
    Some((before_pivot_len, pivot_len, pivot_doc))
}

/// Advance the scorer with best score among the scorers[..pivot_len] to
/// the next doc candidate defined by the min of `last_doc_in_block + 1` for
/// scorer in scorers[..pivot_len] and `scorer.doc()` for scorer in scorers[pivot_len..].
/// Note: before and after calling this method, scorers need to be sorted by their `.doc()`.
fn block_max_was_too_low_advance_one_scorer(
    scorers: &mut [TermScorerWithMaxScore],
    pivot_len: usize,
) {
    debug_assert!(scorers.iter().map(|scorer| scorer.doc()).is_sorted());
    let mut scorer_to_seek = pivot_len - 1;
    let mut global_max_score = scorers[scorer_to_seek].max_score;
    let mut doc_to_seek_after = scorers[scorer_to_seek].last_doc_in_block();
    for scorer_ord in (0..pivot_len - 1).rev() {
        let scorer = &scorers[scorer_ord];
        if scorer.last_doc_in_block() <= doc_to_seek_after {
            doc_to_seek_after = scorer.last_doc_in_block();
        }
        if scorers[scorer_ord].max_score > global_max_score {
            global_max_score = scorers[scorer_ord].max_score;
            scorer_to_seek = scorer_ord;
        }
    }
    // Add +1 to go to the next block unless we are already at the end.
    if doc_to_seek_after != TERMINATED {
        doc_to_seek_after += 1;
    }
    for scorer in &scorers[pivot_len..] {
        if scorer.doc() <= doc_to_seek_after {
            doc_to_seek_after = scorer.doc();
        }
    }
    scorers[scorer_to_seek].seek(doc_to_seek_after);

    restore_ordering(scorers, scorer_to_seek);
    debug_assert!(scorers.iter().map(|scorer| scorer.doc()).is_sorted());
}

// Given a list of term_scorers and a `ord` and assuming that `term_scorers[ord]` is sorted
// except term_scorers[ord] that might be in advance compared to its ranks,
// bubble up term_scorers[ord] in order to restore the ordering.
fn restore_ordering(term_scorers: &mut [TermScorerWithMaxScore], ord: usize) {
    let doc = term_scorers[ord].doc();
    for i in ord + 1..term_scorers.len() {
        if term_scorers[i].doc() >= doc {
            break;
        }
        term_scorers.swap(i, i - 1);
    }
    debug_assert!(term_scorers.iter().map(|scorer| scorer.doc()).is_sorted());
}

// Attempts to advance all term_scorers between `&term_scorers[0..before_len]` to the pivot.
// If this works, return true.
// If this fails (ie: one of the term_scorer does not contain `pivot_doc` and seek goes past the
// pivot), reorder the term_scorers to ensure the list is still sorted and returns `false`.
// If a term_scorer reach TERMINATED in the process return false remove the term_scorer and return.
fn align_scorers(
    term_scorers: &mut Vec<TermScorerWithMaxScore>,
    pivot_doc: DocId,
    before_pivot_len: usize,
) -> bool {
    debug_assert_ne!(pivot_doc, TERMINATED);
    for i in (0..before_pivot_len).rev() {
        let new_doc = term_scorers[i].seek(pivot_doc);
        if new_doc != pivot_doc {
            if new_doc == TERMINATED {
                term_scorers.swap_remove(i);
            }
            // We went past the pivot.
            // We just go through the outer loop mechanic (Note that pivot is
            // still a possible candidate).
            //
            // Termination is still guaranteed since we can only consider the same
            // pivot at most term_scorers.len() - 1 times.
            restore_ordering(term_scorers, i);
            return false;
        }
    }
    true
}

// Assumes terms_scorers[..pivot_len] are positioned on the same doc (pivot_doc).
// Advance term_scorers[..pivot_len] and out of these removes the terminated scores.
// Restores the ordering of term_scorers.
fn advance_all_scorers_on_pivot(term_scorers: &mut Vec<TermScorerWithMaxScore>, pivot_len: usize) {
    for term_scorer in &mut term_scorers[..pivot_len] {
        term_scorer.advance();
    }
    // TODO use drain_filter when available.
    let mut i = 0;
    while i != term_scorers.len() {
        if term_scorers[i].doc() == TERMINATED {
            term_scorers.swap_remove(i);
        } else {
            i += 1;
        }
    }
    term_scorers.sort_by_key(|scorer| scorer.doc());
}

// Given nonnegative per-term upper bounds, summing them in cursor order
// can still underestimate the hit summed in clause order. A bound below
// the cutoff has every partial sum <= threshold (all terms nonnegative).
// Up to the first crossing of threshold in the hit sum, each rounding error
// in either sum is at most half the spacing at threshold. With at most n-1
// additions per sum, reserving n spacings therefore covers both orders.
// A positive cutoff is exact: n * spacing and the difference are multiples
// of that spacing with at most 24 significant bits. For very large n or
// f32::MAX we fall back to zero. The callback always sees the original test.
fn pruning_cutoff(threshold: Score, n: usize) -> Score {
    if n <= 2 || threshold <= 0.0 || !threshold.is_finite() {
        return threshold;
    }
    let spacing = threshold.next_up() - threshold;
    (threshold - n as Score * spacing).max(0.0)
}

/// Implements the WAND (Weak AND) algorithm for dynamic pruning
/// described in the paper "Faster Top-k Document Retrieval Using Block-Max Indexes".
/// Link: <http://engineering.nyu.edu/~suel/papers/bmw.pdf>
pub fn block_wand(
    mut scorers: Vec<TermScorer>,
    mut threshold: Score,
    ranges: impl Iterator<Item = Range<DocId>>,
    callback: &mut dyn FnMut(u32, Score) -> Score,
) {
    scorers.retain(|scorer| scorer.doc() < TERMINATED);
    if scorers.len() == 1 {
        let scorer = scorers.pop().unwrap();
        return block_wand_single_scorer(scorer, threshold, ranges, callback);
    }
    let mut scorers: Vec<TermScorerWithMaxScore> = scorers
        .iter_mut()
        .enumerate()
        .map(|(ordinal, scorer)| TermScorerWithMaxScore {
            max_score: scorer.max_score(),
            ordinal: ordinal as u32,
            scorer,
        })
        .collect();
    let mut cutoff = pruning_cutoff(threshold, scorers.len());
    for range in ranges {
        if range.start > 0 {
            scorers.retain_mut(|s| s.doc() >= range.start || s.seek(range.start) != TERMINATED);
        }
        scorers.sort_by_key(|scorer| scorer.doc());
        loop {
            let Some((before_pivot_len, pivot_len, pivot_doc)) = find_pivot_doc(&scorers, cutoff)
            else {
                // Global term bounds also rule out every later range.
                return;
            };
            if pivot_doc >= range.end {
                break;
            }
            debug_assert!(scorers.iter().map(|scorer| scorer.doc()).is_sorted());
            debug_assert_ne!(pivot_doc, TERMINATED);
            debug_assert!(before_pivot_len < pivot_len);

            let block_max_score_upperbound: Score = scorers[..pivot_len]
                .iter_mut()
                .map(|scorer| {
                    scorer.seek_block(pivot_doc);
                    scorer.block_max_score()
                })
                .sum();

            // Beware after shallow advance, skip readers can be in advance compared to
            // the segment posting lists.
            //
            // `block_segment_postings.load_block()` need to be called separately.
            if block_max_score_upperbound <= cutoff {
                // Block max condition was not reached
                // We could get away by simply advancing the scorers to DocId + 1 but it would
                // be inefficient. The optimization requires proper explanation and was
                // isolated in a different function.
                block_max_was_too_low_advance_one_scorer(&mut scorers, pivot_len);
                continue;
            }

            // Block max condition is observed.
            //
            // Let's try and advance all scorers before the pivot to the pivot.
            if !align_scorers(&mut scorers, pivot_doc, before_pivot_len) {
                // At least of the scorer does not contain the pivot.
                //
                // Let's stop scoring this pivot and go through the pivot selection again.
                // Note that the current pivot is not necessarily a bad candidate and it
                // may be picked again.
                continue;
            }

            // All these scorers are on the same document. Sorting just this
            // prefix preserves doc order and removes any dependence on the
            // path to the pivot. Two summands are already commutative.
            let matching = &mut scorers[..pivot_len];
            if matching.len() > 2 {
                matching.sort_unstable_by_key(|s| s.ordinal);
            }
            let score: Score = matching.iter_mut().map(|s| s.score()).sum();
            if score > threshold {
                threshold = callback(pivot_doc, score);
                cutoff = pruning_cutoff(threshold, scorers.len());
            }
            // let's advance all of the scorers that are currently positioned on the pivot.
            advance_all_scorers_on_pivot(&mut scorers, pivot_len);
        }
    }
}

/// Specialized version of [`block_wand`] for a single scorer.
/// In this case, the algorithm is simple, readable and faster (~ x3)
/// than the generic algorithm.
/// The algorithm behaves as follows:
/// - While we don't hit the end of the docset:
///   - While the block max score is under the `threshold`, go to the next block.
///   - On a block, advance until the end and execute `callback` when the doc score is greater or
///     equal to the `threshold`.
pub fn block_wand_single_scorer(
    mut scorer: TermScorer,
    mut threshold: Score,
    ranges: impl Iterator<Item = Range<DocId>>,
    callback: &mut dyn FnMut(u32, Score) -> Score,
) {
    let mut doc = scorer.doc();
    for range in ranges {
        if doc < range.start {
            doc = range.start;
            scorer.seek_block(doc);
        }
        'blocks: while doc < range.end {
            // We position the scorer on a block that can reach
            // the threshold.
            while scorer.block_max_score() <= threshold {
                let last_doc_in_block = scorer.last_doc_in_block();
                if last_doc_in_block >= range.end - 1 {
                    break 'blocks;
                }
                doc = last_doc_in_block + 1;
                scorer.seek_block(doc);
            }
            // Seek will effectively load that block.
            doc = scorer.seek(doc);
            if doc >= range.end {
                break;
            }
            loop {
                let score = scorer.score();
                if score > threshold {
                    threshold = callback(doc, score);
                }
                debug_assert!(doc <= scorer.last_doc_in_block());
                if doc == scorer.last_doc_in_block() {
                    break;
                }
                doc = scorer.advance();
                if doc >= range.end {
                    break 'blocks;
                }
            }
            doc += 1;
            if doc < range.end {
                scorer.seek_block(doc);
            }
        }
    }
}

struct TermScorerWithMaxScore<'a> {
    scorer: &'a mut TermScorer,
    max_score: Score,
    ordinal: u32,
}

impl Deref for TermScorerWithMaxScore<'_> {
    type Target = TermScorer;

    fn deref(&self) -> &Self::Target {
        self.scorer
    }
}

impl DerefMut for TermScorerWithMaxScore<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.scorer
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;
    use std::collections::BinaryHeap;

    use proptest::prelude::*;

    use crate::query::score_combiner::SumCombiner;
    use crate::query::term_query::TermScorer;
    use crate::query::{Bm25Weight, BufferedUnionScorer, Scorer};
    use crate::{DocId, DocSet, Score, TERMINATED};

    struct Float(Score);

    impl Eq for Float {}

    impl PartialEq for Float {
        fn eq(&self, other: &Self) -> bool {
            self.cmp(other) == Ordering::Equal
        }
    }

    impl PartialOrd for Float {
        fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
            Some(self.cmp(other))
        }
    }

    impl Ord for Float {
        fn cmp(&self, other: &Self) -> Ordering {
            other.0.partial_cmp(&self.0).unwrap_or(Ordering::Equal)
        }
    }

    fn nearly_equals(left: Score, right: Score) -> bool {
        (left - right).abs() < 0.0001 * (left + right).abs()
    }

    fn compute_checkpoints_for_each_pruning(
        mut term_scorers: Vec<TermScorer>,
        n: usize,
    ) -> Vec<(DocId, Score)> {
        let mut heap: BinaryHeap<Float> = BinaryHeap::with_capacity(n);
        let mut checkpoints: Vec<(DocId, Score)> = Vec::new();
        let mut limit: Score = 0.0;

        let callback = &mut |doc, score| {
            heap.push(Float(score));
            if heap.len() > n {
                heap.pop().unwrap();
            }
            if heap.len() == n {
                limit = heap.peek().unwrap().0;
            }
            if !nearly_equals(score, limit) {
                checkpoints.push((doc, score));
            }
            limit
        };

        if term_scorers.len() == 1 {
            let scorer = term_scorers.pop().unwrap();
            super::block_wand_single_scorer(
                scorer,
                Score::MIN,
                std::iter::once(0..TERMINATED),
                callback,
            );
        } else {
            super::block_wand(
                term_scorers,
                Score::MIN,
                std::iter::once(0..TERMINATED),
                callback,
            );
        }
        checkpoints
    }

    fn compute_checkpoints_manual(
        term_scorers: Vec<TermScorer>,
        n: usize,
        max_doc: u32,
    ) -> Vec<(DocId, Score)> {
        let mut heap: BinaryHeap<Float> = BinaryHeap::with_capacity(n);
        let mut checkpoints: Vec<(DocId, Score)> = Vec::new();
        let mut scorer = BufferedUnionScorer::build(term_scorers, SumCombiner::default, max_doc);

        let mut limit = Score::MIN;
        loop {
            if scorer.doc() == TERMINATED {
                break;
            }
            let doc = scorer.doc();
            let score = scorer.score();
            if score > limit {
                heap.push(Float(score));
                if heap.len() > n {
                    heap.pop().unwrap();
                }
                if heap.len() == n {
                    limit = heap.peek().unwrap().0;
                }
                if !nearly_equals(score, limit) {
                    checkpoints.push((doc, score));
                }
            }
            scorer.advance();
        }
        checkpoints
    }

    const MAX_TERM_FREQ: u32 = 100u32;

    fn posting_list(max_doc: u32) -> BoxedStrategy<Vec<(DocId, u32)>> {
        (1..max_doc + 1)
            .prop_flat_map(move |doc_freq| {
                (
                    proptest::bits::bitset::sampled(doc_freq as usize, 0..max_doc as usize),
                    proptest::collection::vec(1u32..MAX_TERM_FREQ, doc_freq as usize),
                )
            })
            .prop_map(|(docset, term_freqs)| {
                docset
                    .iter()
                    .map(|doc| doc as u32)
                    .zip(term_freqs.iter().cloned())
                    .collect::<Vec<_>>()
            })
            .boxed()
    }

    #[expect(clippy::type_complexity)]
    fn gen_term_scorers(num_scorers: usize) -> BoxedStrategy<(Vec<Vec<(DocId, u32)>>, Vec<u32>)> {
        (1u32..100u32)
            .prop_flat_map(move |max_doc: u32| {
                (
                    proptest::collection::vec(posting_list(max_doc), num_scorers),
                    proptest::collection::vec(2u32..10u32 * MAX_TERM_FREQ, max_doc as usize),
                )
            })
            .boxed()
    }

    #[test]
    fn test_union_clause_order_at_pruning_threshold() {
        // The BM25 tf factor is 1/2 for these norms and frequencies.
        let term = |score: f32, postings: &[(DocId, u32)]| {
            let weight = Bm25Weight::new_without_explain(score / 1.1, 9.0);
            TermScorer::create_for_test(postings, &[7; 3], weight)
        };
        let small = term(0.5 * f32::EPSILON, &[(2, 1)]);
        let large = term(1.0, &[(0, 1), (2, 1)]);
        // Clause order gives (half + half) + 1, one ULP above 1.
        // Cursor order after doc 0 gives (1 + half) + half, exactly 1.
        let scorers = vec![small.clone(), small, large];
        let ranges = [0..1, 2..3];
        for intervals in [std::slice::from_ref(&(0..3)), &ranges[..]] {
            let mut hits = Vec::new();
            super::block_wand(
                scorers.clone(),
                0.0,
                intervals.iter().cloned(),
                &mut |doc, score| {
                    hits.push((doc, score.to_bits()));
                    score
                },
            );
            assert_eq!(
                hits,
                [(0, 1.0f32.to_bits()), (2, 1.0f32.next_up().to_bits())]
            );
        }
    }

    #[test]
    fn test_union_stops_at_global_cutoff_across_ranges() {
        let term = |doc, idf| {
            let weight = Bm25Weight::new_without_explain(idf, 9.0);
            TermScorer::create_for_test(&[(doc, 1)], &[7; 5], weight)
        };
        let scorers = vec![term(2, 10.0), term(4, 1.0)];
        let mut ranges = [0..1, 2..3, 4..5].into_iter();
        let mut hits = Vec::new();
        super::block_wand(scorers, 0.0, &mut ranges, &mut |doc, score| {
            hits.push(doc);
            score
        });
        // The first pivot is beyond the first range. Once it scores, the
        // remaining term cannot meet the threshold in any later range.
        assert_eq!(hits, [2]);
        assert_eq!(ranges.next(), Some(4..5));
    }

    #[test]
    fn test_union_pruning_cutoff_extremes() {
        for t in [0.0, f32::from_bits(1), f32::MIN_POSITIVE, 1.0, f32::MAX] {
            assert_eq!(super::pruning_cutoff(t, 2), t);
            assert_eq!(super::pruning_cutoff(t, 1 << 24), 0.0);
        }
        assert_eq!(super::pruning_cutoff(f32::INFINITY, 3), f32::INFINITY);
        assert_eq!(super::pruning_cutoff(-1.0, 3), -1.0);
    }

    proptest! {
        #[test]
        fn test_union_cutoff_covers_reordered_sums(
            bits in proptest::collection::vec(0u32..=f32::MAX.to_bits(), 3..64)
        ) {
            let terms = bits.iter().copied().map(f32::from_bits);
            let score: f32 = terms.clone().sum();
            let bound: f32 = terms.rev().sum();
            // The largest threshold at which this document must be collected.
            let threshold = score.next_down();
            prop_assert!(bound > super::pruning_cutoff(threshold, bits.len()));
        }

        #[test]
        fn test_union_ranges_match_exhaustive_clause_order(
            (postings, norms) in gen_term_scorers(5)
        ) {
            // Repeat the input to also exercise full compressed blocks.
            let stride = norms.len() as DocId;
            let norms = norms.repeat(4);
            let max_doc = norms.len();
            let avg = norms.iter().sum::<u32>() as f32 / max_doc as f32;
            let mut expected_scores = vec![0.0; max_doc];
            let scorers: Vec<_> = postings.iter().map(|list| {
                let docs: Vec<_> = (0..4).flat_map(|i| {
                    list.iter().map(move |&(d, tf)| (d + i * stride, tf))
                }).collect();
                let weight = Bm25Weight::for_one_term(docs.len() as u64, max_doc as u64, avg);
                let scorer = TermScorer::create_for_test(&docs, &norms, weight);
                let mut cursor = scorer.clone();
                while cursor.doc() != TERMINATED {
                    expected_scores[cursor.doc() as usize] += cursor.score();
                    cursor.advance();
                }
                scorer
            }).collect();
            let ranges: Vec<_> = (0..max_doc as u32)
                .step_by(7)
                .map(|d| d..(d + 4).min(max_doc as u32))
                .collect();
            let mut expected = Vec::new();
            let mut threshold = 0.0;
            for doc in ranges.iter().cloned().flatten() {
                let score = expected_scores[doc as usize];
                if score > threshold {
                    expected.push((doc, score.to_bits()));
                    threshold = score.next_down();
                }
            }
            let mut actual = Vec::new();
            super::block_wand(scorers, 0.0, ranges.into_iter(), &mut |doc, score| {
                actual.push((doc, score.to_bits()));
                score.next_down()
            });
            prop_assert_eq!(actual, expected);
        }
    }

    fn test_block_wand_aux(posting_lists: &[Vec<(DocId, u32)>], fieldnorms: &[u32]) {
        // We virtually repeat all docs 64 times in order to emulate blocks of 2 documents
        // and surface blogs more easily.
        const REPEAT: usize = 64;
        let fieldnorms_expanded = fieldnorms
            .iter()
            .cloned()
            .flat_map(|fieldnorm| std::iter::repeat_n(fieldnorm, REPEAT))
            .collect::<Vec<u32>>();

        let postings_lists_expanded: Vec<Vec<(DocId, u32)>> = posting_lists
            .iter()
            .map(|posting_list| {
                posting_list
                    .iter()
                    .cloned()
                    .flat_map(|(doc, term_freq)| {
                        (0_u32..REPEAT as u32).map(move |offset| {
                            (
                                doc * (REPEAT as u32) + offset,
                                if offset == 0 { term_freq } else { 1 },
                            )
                        })
                    })
                    .collect::<Vec<(DocId, u32)>>()
            })
            .collect::<Vec<_>>();

        let total_fieldnorms: u64 = fieldnorms_expanded
            .iter()
            .cloned()
            .map(|fieldnorm| fieldnorm as u64)
            .sum();
        let average_fieldnorm = (total_fieldnorms as Score) / (fieldnorms_expanded.len() as Score);
        let max_doc = fieldnorms_expanded.len();

        let term_scorers: Vec<TermScorer> = postings_lists_expanded
            .iter()
            .map(|postings| {
                let bm25_weight = Bm25Weight::for_one_term(
                    postings.len() as u64,
                    max_doc as u64,
                    average_fieldnorm,
                );
                TermScorer::create_for_test(postings, &fieldnorms_expanded[..], bm25_weight)
            })
            .collect();
        for top_k in 1..4 {
            let checkpoints_for_each_pruning =
                compute_checkpoints_for_each_pruning(term_scorers.clone(), top_k);
            let checkpoints_manual =
                compute_checkpoints_manual(term_scorers.clone(), top_k, max_doc as u32);
            assert_eq!(checkpoints_for_each_pruning.len(), checkpoints_manual.len());
            for (&(left_doc, left_score), &(right_doc, right_score)) in checkpoints_for_each_pruning
                .iter()
                .zip(checkpoints_manual.iter())
            {
                assert_eq!(left_doc, right_doc);
                assert!(nearly_equals(left_score, right_score));
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(500))]
        #[test]
        fn test_block_wand_two_term_scorers((posting_lists, fieldnorms) in gen_term_scorers(2)) {
            test_block_wand_aux(&posting_lists[..], &fieldnorms[..]);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(500))]
        #[test]
        fn test_block_wand_single_term_scorer((posting_lists, fieldnorms) in gen_term_scorers(1)) {
            test_block_wand_aux(&posting_lists[..], &fieldnorms[..]);
        }
    }

    #[test]
    fn test_fn_reproduce_proptest() {
        let postings_lists = &[
            vec![
                (0, 1),
                (1, 1),
                (2, 1),
                (3, 1),
                (4, 1),
                (6, 1),
                (7, 7),
                (8, 1),
                (10, 1),
                (12, 1),
                (13, 1),
                (14, 1),
                (15, 1),
                (16, 1),
                (19, 1),
                (20, 1),
                (21, 1),
                (22, 1),
                (24, 1),
                (25, 1),
                (26, 1),
                (28, 1),
                (30, 1),
                (31, 1),
                (33, 1),
                (34, 1),
                (35, 1),
                (36, 95),
                (37, 1),
                (39, 1),
                (41, 1),
                (44, 1),
                (46, 1),
            ],
            vec![
                (0, 5),
                (2, 1),
                (4, 1),
                (5, 84),
                (6, 47),
                (7, 26),
                (8, 50),
                (9, 34),
                (11, 73),
                (12, 11),
                (13, 51),
                (14, 45),
                (15, 18),
                (18, 60),
                (19, 80),
                (20, 63),
                (23, 79),
                (24, 69),
                (26, 35),
                (28, 82),
                (29, 19),
                (30, 2),
                (31, 7),
                (33, 40),
                (34, 1),
                (35, 33),
                (36, 27),
                (37, 24),
                (38, 65),
                (39, 32),
                (40, 85),
                (41, 1),
                (42, 69),
                (43, 11),
                (45, 45),
                (47, 97),
            ],
            vec![
                (2, 1),
                (4, 1),
                (7, 94),
                (8, 1),
                (9, 1),
                (10, 1),
                (12, 1),
                (15, 1),
                (22, 1),
                (23, 1),
                (26, 1),
                (27, 1),
                (32, 1),
                (33, 1),
                (34, 1),
                (36, 96),
                (39, 1),
                (41, 1),
            ],
        ];
        let fieldnorms = &[
            685, 239, 780, 564, 664, 827, 5, 56, 930, 887, 263, 665, 167, 127, 120, 919, 292, 92,
            489, 734, 814, 724, 700, 304, 128, 779, 311, 877, 774, 15, 866, 368, 894, 371, 982,
            502, 507, 669, 680, 76, 594, 626, 578, 331, 170, 639, 665, 186,
        ][..];
        test_block_wand_aux(postings_lists, fieldnorms);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(500))]
        #[ignore]
        #[test]
        #[ignore]
        fn test_block_wand_three_term_scorers((posting_lists, fieldnorms) in gen_term_scorers(3)) {
            test_block_wand_aux(&posting_lists[..], &fieldnorms[..]);
        }
    }
}
