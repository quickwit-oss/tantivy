#[cfg(test)]
use common::OwnedBytes;
use common::{HasLen, TinySet};

use crate::docset::DocSet;
use crate::fastfield::AliveBitSet;
use crate::positions::PositionReader;
use crate::postings::compression::COMPRESSION_BLOCK_SIZE;
use crate::postings::{BlockSegmentPostings, Postings};
use crate::{DocId, TERMINATED};

/// `SegmentPostings` represents the inverted list or postings associated with
/// a term in a `Segment`.
///
/// As we iterate through the `SegmentPostings`, the frequencies are optionally decoded.
/// Positions on the other hand, are optionally entirely decoded upfront.
#[derive(Clone)]
pub struct SegmentPostings {
    pub(crate) block_cursor: BlockSegmentPostings,
    cur: usize,
    position_reader: Option<PositionReader>,
}

impl SegmentPostings {
    /// Returns an empty segment postings object
    pub fn empty() -> Self {
        SegmentPostings {
            block_cursor: BlockSegmentPostings::empty(),
            cur: 0,
            position_reader: None,
        }
    }

    /// Compute the number of non-deleted documents.
    ///
    /// This method will clone and scan through the posting lists.
    /// (this is a rather expensive operation).
    pub fn doc_freq_given_deletes(&self, alive_bitset: &AliveBitSet) -> u32 {
        let mut docset = self.clone();
        let mut doc_freq = 0;
        loop {
            let doc = docset.doc();
            if doc == TERMINATED {
                return doc_freq;
            }
            if alive_bitset.is_alive(doc) {
                doc_freq += 1u32;
            }
            docset.advance();
        }
    }

    /// Returns the overall number of documents in the block postings.
    /// It does not take in account whether documents are deleted or not.
    pub fn doc_freq(&self) -> u32 {
        self.block_cursor.doc_freq()
    }

    /// Creates a segment postings object with the given documents
    /// and no frequency encoded.
    ///
    /// This method is mostly useful for unit tests.
    ///
    /// It serializes the doc ids using tantivy's codec
    /// and returns a `SegmentPostings` object that embeds a
    /// buffer with the serialized data.
    #[cfg(test)]
    pub fn create_from_docs(docs: &[u32]) -> SegmentPostings {
        use crate::postings::serializer::PostingsSerializer;
        use crate::schema::IndexRecordOption;
        let mut buffer = Vec::new();
        {
            let mut postings_serializer =
                PostingsSerializer::new(0.0, IndexRecordOption::Basic, None);
            postings_serializer.new_term(docs.len() as u32, false);
            for &doc in docs {
                postings_serializer.write_doc(doc, 1u32);
            }
            postings_serializer
                .close_term(docs.len() as u32, &mut buffer)
                .expect("In memory Serialization should never fail.");
        }
        let block_segment_postings = BlockSegmentPostings::open(
            docs.len() as u32,
            OwnedBytes::new(buffer),
            IndexRecordOption::Basic,
            IndexRecordOption::Basic,
        )
        .unwrap();
        SegmentPostings::from_block_postings(block_segment_postings, None)
    }

    /// Helper functions to create `SegmentPostings` for tests.
    #[cfg(test)]
    pub fn create_from_docs_and_tfs(
        doc_and_tfs: &[(u32, u32)],
        fieldnorms: Option<&[u32]>,
    ) -> SegmentPostings {
        use crate::fieldnorm::FieldNormReader;
        use crate::postings::serializer::PostingsSerializer;
        use crate::schema::IndexRecordOption;
        use crate::Score;
        let mut buffer: Vec<u8> = Vec::new();
        let fieldnorm_reader = fieldnorms.map(FieldNormReader::for_test);
        let average_field_norm = fieldnorms
            .map(|fieldnorms| {
                if fieldnorms.is_empty() {
                    return 0.0;
                }
                let total_num_tokens: u64 = fieldnorms
                    .iter()
                    .map(|&fieldnorm| fieldnorm as u64)
                    .sum::<u64>();
                total_num_tokens as Score / fieldnorms.len() as Score
            })
            .unwrap_or(0.0);
        let mut postings_serializer = PostingsSerializer::new(
            average_field_norm,
            IndexRecordOption::WithFreqs,
            fieldnorm_reader,
        );
        postings_serializer.new_term(doc_and_tfs.len() as u32, true);
        for &(doc, tf) in doc_and_tfs {
            postings_serializer.write_doc(doc, tf);
        }
        postings_serializer
            .close_term(doc_and_tfs.len() as u32, &mut buffer)
            .unwrap();
        let block_segment_postings = BlockSegmentPostings::open(
            doc_and_tfs.len() as u32,
            OwnedBytes::new(buffer),
            IndexRecordOption::WithFreqs,
            IndexRecordOption::WithFreqs,
        )
        .unwrap();
        SegmentPostings::from_block_postings(block_segment_postings, None)
    }

    /// Reads a Segment postings from an &[u8]
    ///
    /// * `len` - number of document in the posting lists.
    /// * `data` - data array. The complete data is not necessarily used.
    /// * `freq_handler` - the freq handler is in charge of decoding frequencies and/or positions
    pub(crate) fn from_block_postings(
        segment_block_postings: BlockSegmentPostings,
        position_reader: Option<PositionReader>,
    ) -> SegmentPostings {
        SegmentPostings {
            block_cursor: segment_block_postings,
            cur: 0, // cursor within the block
            position_reader,
        }
    }
}

impl DocSet for SegmentPostings {
    // goes to the next element.
    // next needs to be called a first time to point to the correct element.
    #[inline]
    fn advance(&mut self) -> DocId {
        debug_assert!(self.block_cursor.block_is_loaded());
        if self.cur == COMPRESSION_BLOCK_SIZE - 1 {
            self.cur = 0;
            self.block_cursor.advance();
        } else {
            self.cur += 1;
        }
        self.doc()
    }

    #[inline]
    fn seek(&mut self, target: DocId) -> DocId {
        debug_assert!(self.doc() <= target);
        if self.doc() >= target {
            return self.doc();
        }

        // As an optimization, if the block is already loaded, we can
        // cheaply check the next doc.
        self.cur = (self.cur + 1).min(COMPRESSION_BLOCK_SIZE - 1);
        if self.doc() >= target {
            return self.doc();
        }

        // Delegate block-local search to BlockSegmentPostings::seek, which returns
        // the in-block index of the first doc >= target.
        self.cur = self.block_cursor.seek(target);
        let doc = self.doc();
        debug_assert!(doc >= target);
        doc
    }

    /// Return the current document's `DocId`.
    #[inline]
    fn doc(&self) -> DocId {
        self.block_cursor.doc(self.cur)
    }

    fn size_hint(&self) -> u32 {
        self.len() as u32
    }

    #[inline(always)]
    fn fill_bitset_block(&mut self, min_doc: DocId, bitset: &mut [TinySet]) -> DocId {
        let horizon = (min_doc + bitset.len() as DocId * 64).min(TERMINATED);
        let mut doc = self.doc();
        if doc < min_doc {
            doc = self.seek(min_doc);
        }
        if doc >= horizon {
            return doc;
        }
        if let Ok(bitset) = <&mut [TinySet; 64]>::try_from(&mut *bitset) {
            return self.fill_bitset_array(min_doc, horizon, bitset);
        }
        if let Ok(bitset) = <&mut [TinySet; 16]>::try_from(&mut *bitset) {
            return self.fill_bitset_array(min_doc, horizon, bitset);
        }
        while doc < horizon {
            let delta = doc - min_doc;
            bitset[(delta / 64) as usize].insert_mut(delta % 64);
            doc = self.advance();
        }
        doc
    }
}

impl SegmentPostings {
    fn fill_bitset_array<const N: usize>(
        &mut self,
        min_doc: DocId,
        horizon: DocId,
        bitset: &mut [TinySet; N],
    ) -> DocId {
        // Finish the current block
        for (idx, &doc) in self.block_cursor.docs().iter().enumerate().skip(self.cur) {
            if doc >= horizon {
                self.cur = idx;
                return doc;
            }
            insert_doc_into_bitset(doc, min_doc, bitset);
        }

        // Load and process full blocks until we reach the horizon.
        loop {
            self.block_cursor.advance_block();
            if self.block_cursor.skip_reader().last_doc_in_block() >= horizon {
                break;
            }
            // `last_doc_in_block() < horizon <= TERMINATED` guarantees a full bitpacked block.
            let docs: &[DocId; COMPRESSION_BLOCK_SIZE] = self
                .block_cursor
                .decode_block_docs()
                .try_into()
                .expect("blocks ending before TERMINATED are full bitpacked blocks");
            insert_block_into_bitset(docs, min_doc, bitset);
        }
        self.block_cursor.load_block();

        // Process the last block, which may be partially filled.
        let docs = self.block_cursor.docs();
        for (idx, &doc) in docs.iter().enumerate() {
            if doc >= horizon {
                self.cur = idx;
                return doc;
            }
            insert_doc_into_bitset(doc, min_doc, bitset);
        }
        self.cur = docs.len();
        TERMINATED
    }
}

/// Sets the bit for `doc` (offset from `min_doc`) in `bitset`.
///
/// `% N` exists solely to remove bounds checks.
#[inline(always)]
fn insert_doc_into_bitset<const N: usize>(doc: DocId, min_doc: DocId, bitset: &mut [TinySet; N]) {
    let delta = doc - min_doc;
    bitset[((delta / 64) as usize) % N].insert_mut(delta % 64);
}

/// Inserts all doc IDs of a posting block into `bitset`.
///
/// Caller must ensure every doc fits in the bitset.
#[inline]
fn insert_block_into_bitset<const N: usize>(
    docs: &[DocId; COMPRESSION_BLOCK_SIZE],
    min_doc: DocId,
    bitset: &mut [TinySet; N],
) {
    debug_assert!(docs[0] >= min_doc);
    debug_assert!(docs[COMPRESSION_BLOCK_SIZE - 1] - min_doc < (N * 64) as DocId);
    // Dense fast path: accumulate bits per bucket in a register to avoid L1
    // store-to-load forwarding stalls without mispredicts on sparser blocks.
    if docs[COMPRESSION_BLOCK_SIZE - 1] - docs[0] < 512 {
        let mut bucket = (((docs[0] - min_doc) / 64) as usize) % N;
        let mut bits = TinySet::EMPTY;
        for &doc in docs {
            let delta = doc - min_doc;
            // %N to remove bounds checks
            let next_bucket = ((delta / 64) as usize) % N;
            if next_bucket != bucket {
                bitset[bucket] = bitset[bucket].union(bits);
                bucket = next_bucket;
                bits = TinySet::EMPTY;
            }
            bits.insert_mut(delta % 64);
        }
        bitset[bucket] = bitset[bucket].union(bits);
        return;
    }
    for &doc in docs {
        insert_doc_into_bitset(doc, min_doc, bitset);
    }
}

impl HasLen for SegmentPostings {
    fn len(&self) -> usize {
        self.block_cursor.doc_freq() as usize
    }
}

impl Postings for SegmentPostings {
    /// Returns the frequency associated with the current document.
    /// If the schema is set up so that no frequency have been encoded,
    /// this method should always return 1.
    ///
    /// # Panics
    ///
    /// Will panics if called without having called advance before.
    fn term_freq(&self) -> u32 {
        debug_assert!(
            // Here we do not use the len of `freqs()`
            // because it is actually ok to request for the freq of doc
            // even if no frequency were encoded for the field.
            //
            // In that case we hit the block just as if the frequency had been
            // decoded. The block is simply prefilled by the value 1.
            self.cur < COMPRESSION_BLOCK_SIZE,
            "Have you forgotten to call `.advance()` at least once before calling `.term_freq()`."
        );
        self.block_cursor.freq(self.cur)
    }

    fn append_positions_with_offset(&mut self, offset: u32, output: &mut Vec<u32>) {
        let term_freq = self.term_freq();
        let prev_len = output.len();
        if let Some(position_reader) = self.position_reader.as_mut() {
            debug_assert!(
                !self.block_cursor.freqs().is_empty(),
                "No positions available"
            );
            let read_offset = self.block_cursor.position_offset()
                + (self.block_cursor.freqs()[..self.cur]
                    .iter()
                    .cloned()
                    .sum::<u32>() as u64);
            // TODO: instead of zeroing the output, we could use MaybeUninit or similar.
            output.resize(prev_len + term_freq as usize, 0u32);
            position_reader.read(read_offset, &mut output[prev_len..]);
            let mut cum = offset;
            for output_mut in output[prev_len..].iter_mut() {
                cum += *output_mut;
                *output_mut = cum;
            }
        }
    }
}

#[cfg(test)]
mod tests {

    use common::{HasLen, TinySet};

    use super::SegmentPostings;
    use crate::docset::{DocSet, TERMINATED};
    use crate::fastfield::AliveBitSet;
    use crate::postings::postings::Postings;

    #[test]
    fn test_empty_segment_postings() {
        let mut postings = SegmentPostings::empty();
        assert_eq!(postings.advance(), TERMINATED);
        assert_eq!(postings.advance(), TERMINATED);
        assert_eq!(postings.len(), 0);
    }

    #[test]
    fn test_empty_postings_doc_returns_terminated() {
        let mut postings = SegmentPostings::empty();
        assert_eq!(postings.doc(), TERMINATED);
        assert_eq!(postings.advance(), TERMINATED);
    }

    #[test]
    fn test_empty_postings_doc_term_freq_returns_0() {
        let postings = SegmentPostings::empty();
        assert_eq!(postings.term_freq(), 1);
    }

    #[test]
    fn test_doc_freq() {
        let docs = SegmentPostings::create_from_docs(&[0, 2, 10]);
        assert_eq!(docs.doc_freq(), 3);
        let alive_bitset = AliveBitSet::for_test_from_deleted_docs(&[2], 12);
        assert_eq!(docs.doc_freq_given_deletes(&alive_bitset), 2);
        let all_deleted =
            AliveBitSet::for_test_from_deleted_docs(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], 12);
        assert_eq!(docs.doc_freq_given_deletes(&all_deleted), 0);
    }

    #[test]
    fn test_fill_bitset_block_with_different_window_sizes() {
        for (num_docs, stride) in [(1, 3), (128, 3), (256, 3), (300, 3), (300, 20)] {
            let expected: Vec<u32> = (0..num_docs).map(|i| i * stride + 1).collect();

            for num_buckets in [1, 16, 64] {
                let mut postings = SegmentPostings::create_from_docs(&expected);
                let mut actual = Vec::new();
                let mut min_doc = postings.doc();
                while min_doc != TERMINATED {
                    let mut mask = vec![TinySet::EMPTY; num_buckets];
                    let next_doc = postings.fill_bitset_block(min_doc, &mut mask);
                    for (bucket, bits) in mask.into_iter().enumerate() {
                        actual.extend(
                            bits.into_iter()
                                .map(|bit| min_doc + bucket as u32 * 64 + bit),
                        );
                    }
                    min_doc = next_doc;
                }
                assert_eq!(actual, expected);
            }
        }
    }

    #[test]
    fn test_fill_bitset_block_preserves_existing_bits_and_resumes_with_freqs() {
        let doc_freqs: Vec<(u32, u32)> = (0..600).map(|i| (i * 2 + 5, (i % 7) + 1)).collect();
        let mut postings = SegmentPostings::create_from_docs_and_tfs(&doc_freqs, None);

        // Seek past initial docs and span multiple complete 128-doc blocks.
        let min_doc = 10;
        let horizon = min_doc + 16 * 64;
        let mut mask = vec![TinySet::EMPTY; 16];
        mask[0].insert_mut(0);
        let next_doc = postings.fill_bitset_block(min_doc, &mut mask);

        let expected_next = doc_freqs
            .iter()
            .copied()
            .find(|&(doc, _)| doc >= horizon)
            .unwrap();
        assert_eq!(next_doc, expected_next.0);
        assert_eq!(postings.doc(), expected_next.0);
        assert_eq!(postings.term_freq(), expected_next.1);

        let mut actual = Vec::new();
        for (bucket, bits) in mask.into_iter().enumerate() {
            actual.extend(
                bits.into_iter()
                    .map(|bit| min_doc + bucket as u32 * 64 + bit),
            );
        }
        let mut expected: Vec<u32> = doc_freqs
            .iter()
            .map(|&(doc, _)| doc)
            .filter(|&doc| (min_doc..horizon).contains(&doc))
            .collect();
        expected.insert(0, min_doc);
        assert_eq!(actual, expected);

        // Empty window leaves cursor unchanged.
        let mut empty_mask = [];
        assert_eq!(
            postings.fill_bitset_block(next_doc, &mut empty_mask),
            next_doc
        );
        assert_eq!(postings.doc(), expected_next.0);
        assert_eq!(postings.term_freq(), expected_next.1);
    }

    #[test]
    fn test_fill_bitset_block_empty_postings() {
        let mut postings = SegmentPostings::empty();
        let mut mask = [TinySet::EMPTY; 4];
        assert_eq!(postings.fill_bitset_block(0, &mut mask), TERMINATED);
        assert!(mask.iter().all(|bits| bits.is_empty()));
    }
}
