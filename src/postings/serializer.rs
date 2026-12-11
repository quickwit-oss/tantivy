use std::cmp::Ordering;
use std::io::{self, Write};

use common::{BinarySerializable, CountingWriter, VInt};

use super::TermInfo;
use crate::directory::{CompositeWrite, WritePtr};
use crate::fieldnorm::FieldNormReader;
use crate::index::Segment;
use crate::positions::PositionSerializer;
use crate::postings::compression::{BlockEncoder, VIntEncoder, COMPRESSION_BLOCK_SIZE};
use crate::postings::doc_offset::add_offset;
use crate::postings::skip::SkipSerializer;
use crate::query::Bm25Weight;
use crate::schema::{Field, FieldEntry, IndexRecordOption, Schema};
use crate::termdict::TermDictionaryBuilder;
use crate::{DocId, Score};

/// `InvertedIndexSerializer` is in charge of serializing
/// postings on disk, in the
/// * `.idx` (inverted index)
/// * `.pos` (positions file)
/// * `.term` (term dictionary)
///
/// `PostingsWriter` are in charge of pushing the data to the
/// serializer.
///
/// The serializer expects to receive the following calls
/// in this order :
/// * `set_field(...)`
/// * `new_term(...)`
/// * `write_doc(...)`
/// * `write_doc(...)`
/// * `write_doc(...)`
/// * ...
/// * `close_term()`
/// * `new_term(...)`
/// * `write_doc(...)`
/// * ...
/// * `close_term()`
/// * `set_field(...)`
/// * ...
/// * `close()`
///
/// Terms have to be pushed in a lexicographically-sorted order.
/// Within a term, documents have to be pushed in increasing order.
///
/// A description of the serialization format is
/// [available here](https://fulmicoton.gitbooks.io/tantivy-doc/content/inverted-index.html).
pub struct InvertedIndexSerializer {
    terms_write: CompositeWrite<WritePtr>,
    postings_write: CompositeWrite<WritePtr>,
    positions_write: CompositeWrite<WritePtr>,
    schema: Schema,
}

impl InvertedIndexSerializer {
    /// Open a new `InvertedIndexSerializer` for the given segment
    pub fn open(segment: &Segment) -> crate::Result<InvertedIndexSerializer> {
        use crate::index::SegmentComponent::{Positions, Postings, Terms};
        let inv_index_serializer = InvertedIndexSerializer {
            terms_write: CompositeWrite::wrap(segment.open_write(Terms)?),
            postings_write: CompositeWrite::wrap(segment.open_write(Postings)?),
            positions_write: CompositeWrite::wrap(segment.open_write(Positions)?),
            schema: segment.schema(),
        };
        Ok(inv_index_serializer)
    }

    /// Must be called before starting pushing terms of
    /// a given field.
    ///
    /// Loads the indexing options for the given field.
    pub fn new_field(
        &mut self,
        field: Field,
        total_num_tokens: u64,
        fieldnorm_reader: Option<FieldNormReader>,
    ) -> io::Result<FieldSerializer<'_>> {
        let field_entry: &FieldEntry = self.schema.get_field_entry(field);
        let term_dictionary_write = self.terms_write.for_field(field);
        let postings_write = self.postings_write.for_field(field);
        let positions_write = self.positions_write.for_field(field);
        let index_record_option = field_entry
            .field_type()
            .index_record_option()
            .unwrap_or(IndexRecordOption::Basic);
        FieldSerializer::create(
            index_record_option,
            total_num_tokens,
            term_dictionary_write,
            postings_write,
            positions_write,
            fieldnorm_reader,
        )
    }

    /// Closes the serializer.
    pub fn close(self) -> io::Result<()> {
        self.terms_write.close()?;
        self.postings_write.close()?;
        self.positions_write.close()?;
        Ok(())
    }
}

/// The field serializer is in charge of
/// the serialization of a specific field.
pub struct FieldSerializer<'a, W: Write = WritePtr> {
    term_dictionary_builder: TermDictionaryBuilder<&'a mut CountingWriter<W>>,
    postings_serializer: PostingsSerializer,
    positions_serializer_opt: Option<PositionSerializer<&'a mut CountingWriter<W>>>,
    current_term_info: TermInfo,
    term_open: bool,
    postings_write: &'a mut CountingWriter<W>,
    postings_start_offset: u64,
}

impl<'a, W: Write> FieldSerializer<'a, W> {
    /// Creates a new `FieldSerializer` for the given field type.
    pub fn create(
        index_record_option: IndexRecordOption,
        total_num_tokens: u64,
        term_dictionary_write: &'a mut CountingWriter<W>,
        postings_write: &'a mut CountingWriter<W>,
        positions_write: &'a mut CountingWriter<W>,
        fieldnorm_reader: Option<FieldNormReader>,
    ) -> io::Result<FieldSerializer<'a, W>> {
        total_num_tokens.serialize(postings_write)?;
        let term_dictionary_builder = TermDictionaryBuilder::create(term_dictionary_write)?;
        let average_fieldnorm = fieldnorm_reader
            .as_ref()
            .map(|ff_reader| total_num_tokens as Score / ff_reader.num_docs() as Score)
            .unwrap_or(0.0);
        let postings_serializer =
            PostingsSerializer::new(average_fieldnorm, index_record_option, fieldnorm_reader);
        let positions_serializer_opt = if index_record_option.has_positions() {
            Some(PositionSerializer::new(positions_write))
        } else {
            None
        };

        let postings_start_offset = postings_write.written_bytes();
        Ok(FieldSerializer {
            term_dictionary_builder,
            postings_serializer,
            positions_serializer_opt,
            current_term_info: TermInfo::default(),
            term_open: false,
            postings_write,
            postings_start_offset,
        })
    }

    fn postings_offset(&self) -> usize {
        (self.postings_write.written_bytes() - self.postings_start_offset) as usize
    }

    fn current_term_info(&self) -> TermInfo {
        let positions_start =
            if let Some(positions_serializer) = self.positions_serializer_opt.as_ref() {
                positions_serializer.written_bytes()
            } else {
                0u64
            } as usize;
        let addr = self.postings_offset();
        TermInfo {
            doc_freq: 0,
            postings_range: addr..addr,
            positions_range: positions_start..positions_start,
        }
    }

    /// Starts the postings for a new term.
    /// * term - the term. It needs to come after the previous term according to the lexicographical
    ///   order.
    /// * term_doc_freq - return the number of document containing the term.
    pub fn new_term(
        &mut self,
        term: &[u8],
        term_doc_freq: u32,
        record_term_freq: bool,
    ) -> io::Result<()> {
        assert!(
            !self.term_open,
            "Called new_term, while the previous term was not closed."
        );
        self.term_open = true;
        self.postings_serializer.clear();
        self.current_term_info = self.current_term_info();
        self.term_dictionary_builder.insert_key(term)?;
        self.postings_serializer
            .new_term(term_doc_freq, record_term_freq);
        Ok(())
    }

    /// Starts the postings for a new term without recording term frequencies.
    pub fn new_term_without_freq(&mut self, term: &[u8]) -> io::Result<()> {
        self.new_term(term, 0, false)
    }

    /// Serialize the information that a document contains for the current term:
    /// its term frequency, and the position deltas.
    ///
    /// At this point, the positions are already `delta-encoded`.
    /// For instance, if the positions are `2, 3, 17`,
    /// `position_deltas` is `2, 1, 14`
    ///
    /// Term frequencies and positions may be ignored by the serializer depending
    /// on the configuration of the field in the `Schema`.
    pub fn write_doc(&mut self, doc_id: DocId, term_freq: u32, position_deltas: &[u32]) {
        self.current_term_info.doc_freq += 1;
        self.postings_serializer.write_doc(doc_id, term_freq);
        if let Some(ref mut positions_serializer) = self.positions_serializer_opt.as_mut() {
            assert_eq!(term_freq as usize, position_deltas.len());
            positions_serializer.write_positions_delta(position_deltas);
        }
    }

    /// Returns true if this field records positions.
    ///
    /// [`Self::write_docs_with_offset`] is only available when it does not.
    pub fn has_positions(&self) -> bool {
        self.positions_serializer_opt.is_some()
    }

    /// Bulk form of [`Self::write_doc`] for fields without positions: writes
    /// `docs[i] + offset` with `term_freqs[i]` (or `0` when `term_freqs` is `None`), in
    /// order. The bytes produced are identical to one `write_doc(doc + offset, tf, &[])`
    /// call per doc.
    ///
    /// `docs[i] + offset` must not overflow `u32`.
    ///
    /// # Panics
    ///
    /// Panics if the field records positions, or if `term_freqs` is given with a length
    /// different from `docs`.
    pub fn write_docs_with_offset(
        &mut self,
        docs: &[DocId],
        offset: DocId,
        term_freqs: Option<&[u32]>,
    ) {
        assert!(
            self.positions_serializer_opt.is_none(),
            "write_docs_with_offset called on a field with positions"
        );
        self.current_term_info.doc_freq += docs.len() as u32;
        self.postings_serializer
            .write_docs_with_offset(docs, offset, term_freqs);
    }

    /// Bulk form of [`Self::write_doc`] for any field: writes `docs[i] + offset` with
    /// `term_freqs[i]` (or `0` when `term_freqs` is `None`), and, if the field records
    /// positions, `position_deltas`: the concatenation of each doc's position deltas, in
    /// doc order.
    ///
    /// The bytes produced are identical to one
    /// `write_doc(docs[i] + offset, term_freqs[i], deltas_of_doc_i)` call per doc, because
    /// the postings and the positions are two independent streams and the positions
    /// serializer's output does not depend on how its input is split into calls.
    ///
    /// `docs[i] + offset` must not overflow `u32`.
    ///
    /// # Panics
    ///
    /// Panics if `term_freqs` is given with a length different from `docs`, or, when the
    /// field records positions, if `position_deltas.len()` is not the sum of `term_freqs`
    /// (`0` when `term_freqs` is `None`), as `write_doc` panics when a doc's deltas do not
    /// match its term frequency. Panics if the field does not record positions and
    /// `position_deltas` is not empty.
    pub fn write_docs_with_offset_and_positions(
        &mut self,
        docs: &[DocId],
        offset: DocId,
        term_freqs: Option<&[u32]>,
        position_deltas: &[u32],
    ) {
        match self.positions_serializer_opt.as_mut() {
            Some(positions_serializer) => {
                let num_positions: u64 = term_freqs
                    .map(|term_freqs| term_freqs.iter().map(|&tf| tf as u64).sum())
                    .unwrap_or(0);
                assert_eq!(num_positions, position_deltas.len() as u64);
                positions_serializer.write_positions_delta(position_deltas);
            }
            None => assert!(position_deltas.is_empty()),
        }
        self.current_term_info.doc_freq += docs.len() as u32;
        self.postings_serializer
            .write_docs_with_offset(docs, offset, term_freqs);
    }

    /// Finish the serialization for this term postings.
    ///
    /// If the current block is incomplete, it needs to be encoded
    /// using `VInt` encoding.
    pub fn close_term(&mut self) -> io::Result<()> {
        crate::fail_point!("FieldSerializer::close_term", |msg: Option<String>| {
            Err(io::Error::other(format!("{msg:?}")))
        });

        if !self.term_open {
            return Ok(());
        };

        self.postings_serializer
            .close_term(self.current_term_info.doc_freq, self.postings_write)?;
        self.current_term_info.postings_range.end = self.postings_offset();
        if let Some(positions_serializer) = self.positions_serializer_opt.as_mut() {
            positions_serializer.close_term()?;
            self.current_term_info.positions_range.end =
                positions_serializer.written_bytes() as usize;
        }
        self.term_dictionary_builder
            .insert_value(&self.current_term_info)?;
        self.term_open = false;
        Ok(())
    }

    /// Closes the current field.
    pub fn close(mut self) -> io::Result<()> {
        self.close_term()?;
        if let Some(positions_serializer) = self.positions_serializer_opt {
            positions_serializer.close()?;
        }
        self.term_dictionary_builder.finish()?;
        Ok(())
    }
}

struct Block {
    doc_ids: [DocId; COMPRESSION_BLOCK_SIZE],
    term_freqs: [u32; COMPRESSION_BLOCK_SIZE],
    len: usize,
}

impl Block {
    fn new() -> Self {
        Block {
            doc_ids: [0u32; COMPRESSION_BLOCK_SIZE],
            term_freqs: [0u32; COMPRESSION_BLOCK_SIZE],
            len: 0,
        }
    }

    fn doc_ids(&self) -> &[DocId] {
        &self.doc_ids[..self.len]
    }

    fn term_freqs(&self) -> &[u32] {
        &self.term_freqs[..self.len]
    }

    fn clear(&mut self) {
        self.len = 0;
    }

    fn append_doc(&mut self, doc: DocId, term_freq: u32) {
        let len = self.len;
        self.doc_ids[len] = doc;
        self.term_freqs[len] = term_freq;
        self.len = len + 1;
    }

    /// Appends as many of `docs` as fit, each shifted by `offset`, with the matching
    /// `term_freqs` (or `0` when `term_freqs` is `None`, as `write_doc(doc, 0)` would).
    ///
    /// Equivalent to calling `append_doc(docs[i] + offset, term_freqs[i])` for each
    /// appended `i`. Returns the number of docs appended.
    fn extend_with_offset(
        &mut self,
        docs: &[DocId],
        offset: DocId,
        term_freqs: Option<&[u32]>,
    ) -> usize {
        let start = self.len;
        let n = docs.len().min(COMPRESSION_BLOCK_SIZE - start);
        let end = start + n;
        add_offset(&mut self.doc_ids[start..end], &docs[..n], offset);
        match term_freqs {
            Some(term_freqs) => self.term_freqs[start..end].copy_from_slice(&term_freqs[..n]),
            None => self.term_freqs[start..end].fill(0u32),
        }
        self.len = end;
        n
    }

    fn is_full(&self) -> bool {
        self.len == COMPRESSION_BLOCK_SIZE
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn last_doc(&self) -> DocId {
        assert_eq!(self.len, COMPRESSION_BLOCK_SIZE);
        self.doc_ids[COMPRESSION_BLOCK_SIZE - 1]
    }
}

/// Serializer for postings lists.
pub struct PostingsSerializer {
    last_doc_id_encoded: u32,

    block_encoder: BlockEncoder,
    block: Box<Block>,

    postings_write: Vec<u8>,
    skip_write: SkipSerializer,

    mode: IndexRecordOption,
    fieldnorm_reader: Option<FieldNormReader>,

    bm25_weight: Option<Bm25Weight>,
    avg_fieldnorm: Score, /* Average number of term in the field for that segment.
                           * this value is used to compute the block wand information. */
    term_has_freq: bool,
}

impl PostingsSerializer {
    /// Creates a new `PostingsSerializer`.
    /// * avg_fieldnorm - average field norm for the field being serialized.
    /// * mode - indexing options for the field being serialized.
    pub fn new(
        avg_fieldnorm: Score,
        mode: IndexRecordOption,
        fieldnorm_reader: Option<FieldNormReader>,
    ) -> PostingsSerializer {
        PostingsSerializer {
            block_encoder: BlockEncoder::new(),
            block: Box::new(Block::new()),

            postings_write: Vec::new(),
            skip_write: SkipSerializer::new(),

            last_doc_id_encoded: 0u32,
            mode,

            fieldnorm_reader,
            bm25_weight: None,
            avg_fieldnorm,
            term_has_freq: false,
        }
    }

    /// Starts the serialization for a new term.
    /// * term_doc_freq - the number of documents containing the term.
    pub fn new_term(&mut self, term_doc_freq: u32, record_term_freq: bool) {
        self.bm25_weight = None;

        self.term_has_freq = self.mode.has_freq() && record_term_freq;
        if !self.term_has_freq {
            return;
        }

        let num_docs_in_segment: u64 =
            if let Some(fieldnorm_reader) = self.fieldnorm_reader.as_ref() {
                fieldnorm_reader.num_docs() as u64
            } else {
                return;
            };

        if num_docs_in_segment == 0 {
            return;
        }

        self.bm25_weight = Some(Bm25Weight::for_one_term_without_explain(
            term_doc_freq as u64,
            num_docs_in_segment,
            self.avg_fieldnorm,
        ));
    }

    fn write_block(&mut self) {
        {
            // encode the doc ids
            let (num_bits, block_encoded): (u8, &[u8]) = self
                .block_encoder
                .compress_block_sorted(self.block.doc_ids(), self.last_doc_id_encoded);
            self.last_doc_id_encoded = self.block.last_doc();
            self.skip_write
                .write_doc(self.last_doc_id_encoded, num_bits);
            // last el block 0, offset block 1,
            self.postings_write.extend(block_encoded);
        }
        if self.term_has_freq {
            // encode the term frequencies
            let (num_bits, block_encoded): (u8, &[u8]) = self
                .block_encoder
                .compress_block_unsorted(self.block.term_freqs(), true);
            self.postings_write.extend(block_encoded);
            self.skip_write.write_term_freq(num_bits);
            if self.mode.has_positions() {
                // We serialize the sum of term freqs within the skip information
                // in order to navigate through positions.
                let sum_freq = self.block.term_freqs().iter().cloned().sum();
                self.skip_write.write_total_term_freq(sum_freq);
            }
            let mut blockwand_params = (0u8, 0u32);
            if let Some(bm25_weight) = self.bm25_weight.as_ref() {
                if let Some(fieldnorm_reader) = self.fieldnorm_reader.as_ref() {
                    let docs = self.block.doc_ids().iter().cloned();
                    let term_freqs = self.block.term_freqs().iter().cloned();
                    let fieldnorms = docs.map(|doc| fieldnorm_reader.fieldnorm_id(doc));
                    blockwand_params = fieldnorms
                        .zip(term_freqs)
                        .max_by(
                            |(left_fieldnorm_id, left_term_freq),
                             (right_fieldnorm_id, right_term_freq)| {
                                let left_score =
                                    bm25_weight.tf_factor(*left_fieldnorm_id, *left_term_freq);
                                let right_score =
                                    bm25_weight.tf_factor(*right_fieldnorm_id, *right_term_freq);
                                left_score
                                    .partial_cmp(&right_score)
                                    .unwrap_or(Ordering::Equal)
                            },
                        )
                        .unwrap();
                }
            }
            let (fieldnorm_id, term_freq) = blockwand_params;
            self.skip_write.write_blockwand_max(fieldnorm_id, term_freq);
        }
        self.block.clear();
    }

    /// Register that the given document contains the current term.
    /// * doc_id - the document id.
    /// * term_freq - the term frequency within the document.
    pub fn write_doc(&mut self, doc_id: DocId, term_freq: u32) {
        self.block.append_doc(doc_id, term_freq);
        if self.block.is_full() {
            self.write_block();
        }
    }

    /// Bulk form of [`Self::write_doc`]: writes `docs[i] + offset` with `term_freqs[i]`
    /// (or `0` when `term_freqs` is `None`) for every `i`, in order.
    ///
    /// The bytes produced are identical to calling `write_doc` once per doc.
    /// `docs[i] + offset` must not overflow `u32` (the caller guarantees it).
    ///
    /// # Panics
    ///
    /// Panics if `term_freqs` is given with a length different from `docs`.
    pub fn write_docs_with_offset(
        &mut self,
        mut docs: &[DocId],
        offset: DocId,
        mut term_freqs: Option<&[u32]>,
    ) {
        if let Some(term_freqs) = term_freqs {
            assert_eq!(term_freqs.len(), docs.len());
        }
        while !docs.is_empty() {
            let n = self.block.extend_with_offset(docs, offset, term_freqs);
            docs = &docs[n..];
            term_freqs = term_freqs.map(|term_freqs| &term_freqs[n..]);
            if self.block.is_full() {
                self.write_block();
            }
        }
    }

    /// Finish the serialization for this term.
    pub fn close_term(
        &mut self,
        doc_freq: u32,
        output_write: &mut impl std::io::Write,
    ) -> io::Result<()> {
        if !self.block.is_empty() {
            // we have doc ids waiting to be written
            // this happens when the number of doc ids is
            // not a perfect multiple of our block size.
            //
            // In that case, the remaining part is encoded
            // using variable int encoding.
            {
                let block_encoded = self
                    .block_encoder
                    .compress_vint_sorted(self.block.doc_ids(), self.last_doc_id_encoded);
                self.postings_write.write_all(block_encoded)?;
            }
            // ... Idem for term frequencies
            if self.term_has_freq {
                let block_encoded = self
                    .block_encoder
                    .compress_vint_unsorted(self.block.term_freqs());
                self.postings_write.write_all(block_encoded)?;
            }
            self.block.clear();
        }
        if doc_freq >= COMPRESSION_BLOCK_SIZE as u32 {
            let skip_data = self.skip_write.data();
            VInt(skip_data.len() as u64).serialize(output_write)?;
            output_write.write_all(skip_data)?;
        }
        output_write.write_all(&self.postings_write[..])?;
        self.skip_write.clear();
        self.postings_write.clear();
        self.bm25_weight = None;
        Ok(())
    }

    fn clear(&mut self) {
        self.block.clear();
        self.last_doc_id_encoded = 0;
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::PostingsSerializer;
    use crate::fieldnorm::FieldNormReader;
    use crate::schema::IndexRecordOption;
    use crate::DocId;

    #[derive(Debug)]
    struct Case {
        /// Sorted, distinct source doc ids.
        docs: Vec<DocId>,
        term_freqs: Vec<u32>,
        offset: DocId,
        /// Sizes of the bulk calls; their sum is `docs.len()`.
        chunks: Vec<usize>,
        mode: IndexRecordOption,
        record_term_freq: bool,
        with_fieldnorms: bool,
    }

    fn serialize(case: &Case, bulk: bool) -> Vec<u8> {
        let max_new_doc = case.docs.last().map(|&doc| doc + case.offset).unwrap_or(0);
        // Block-max scores read the fieldnorm of every doc; keep the table small.
        let with_fieldnorms = case.with_fieldnorms && max_new_doc < 1 << 18;
        let fieldnorm_reader = with_fieldnorms.then(|| {
            let fieldnorms: Vec<u32> = (0..=max_new_doc).map(|doc| 1 + doc % 37).collect();
            FieldNormReader::for_test(&fieldnorms)
        });
        let mut serializer = PostingsSerializer::new(3.5, case.mode, fieldnorm_reader);
        let doc_freq = case.docs.len() as u32;
        serializer.new_term(doc_freq, case.record_term_freq);
        if bulk {
            let mut start = 0;
            for &chunk in &case.chunks {
                let end = start + chunk;
                let term_freqs = case.record_term_freq.then(|| &case.term_freqs[start..end]);
                serializer.write_docs_with_offset(&case.docs[start..end], case.offset, term_freqs);
                start = end;
            }
            assert_eq!(start, case.docs.len());
        } else {
            for (&doc, &term_freq) in case.docs.iter().zip(&case.term_freqs) {
                let term_freq = if case.record_term_freq { term_freq } else { 0 };
                serializer.write_doc(doc + case.offset, term_freq);
            }
        }
        let mut out = Vec::new();
        serializer.close_term(doc_freq, &mut out).unwrap();
        out
    }

    fn split_into_chunks(len: usize, cuts: &[usize]) -> Vec<usize> {
        let mut cuts: Vec<usize> = cuts.iter().map(|&cut| cut % (len + 1)).collect();
        cuts.push(0);
        cuts.push(len);
        cuts.sort_unstable();
        cuts.windows(2).map(|w| w[1] - w[0]).collect()
    }

    fn case_strategy() -> impl Strategy<Value = Case> {
        let num_docs = prop_oneof![
            Just(0usize),
            Just(1),
            Just(127),
            Just(128),
            Just(129),
            Just(256),
            Just(257),
            0usize..600,
        ];
        (
            num_docs,
            0u32..4,
            proptest::collection::vec(any::<usize>(), 0..6),
            prop_oneof![
                Just(IndexRecordOption::Basic),
                Just(IndexRecordOption::WithFreqs),
                Just(IndexRecordOption::WithFreqsAndPositions),
            ],
            any::<bool>(),
            any::<bool>(),
            prop_oneof![Just(0u32), Just(1), 0u32..100_000],
        )
            .prop_flat_map(
                |(num_docs, gap_kind, cuts, mode, record_term_freq, fieldnorms, offset)| {
                    let max_gap: u32 = [1, 2, 1_000, 1 << 20][gap_kind as usize];
                    (
                        proptest::collection::vec(1..=max_gap, num_docs),
                        proptest::collection::vec(
                            prop_oneof![Just(1u32), 1u32..10, Just(u32::MAX >> 8)],
                            num_docs,
                        ),
                        Just((cuts, mode, record_term_freq, fieldnorms, offset)),
                    )
                },
            )
            .prop_map(
                |(gaps, term_freqs, (cuts, mode, record_term_freq, fieldnorms, offset))| {
                    let mut docs = Vec::with_capacity(gaps.len());
                    let mut doc = 0u32;
                    for (i, gap) in gaps.into_iter().enumerate() {
                        if i > 0 {
                            doc += gap;
                        }
                        docs.push(doc);
                    }
                    let chunks = split_into_chunks(docs.len(), &cuts);
                    Case {
                        docs,
                        term_freqs,
                        offset,
                        chunks,
                        mode,
                        record_term_freq,
                        with_fieldnorms: fieldnorms,
                    }
                },
            )
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]
        #[test]
        fn bulk_offset_write_is_byte_identical(case in case_strategy()) {
            prop_assert_eq!(serialize(&case, true), serialize(&case, false));
        }
    }

    /// A term's docs with their position deltas, for the `FieldSerializer` test.
    #[derive(Debug)]
    struct PositionsCase {
        /// Per term: sorted distinct docs, each with its position deltas (len = tf).
        terms: Vec<Vec<(DocId, Vec<u32>)>>,
        offset: DocId,
        /// Docs per bulk call, cycled.
        chunk: usize,
        mode: IndexRecordOption,
        record_term_freq: bool,
    }

    /// Serializes every term of `case` through a `FieldSerializer`, per doc or in bulk
    /// calls of `case.chunk` docs; returns the term dictionary, postings and positions.
    fn serialize_field(case: &PositionsCase, bulk: bool) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
        use common::CountingWriter;

        use crate::postings::FieldSerializer;

        let mut terms_write = CountingWriter::wrap(Vec::new());
        let mut postings_write = CountingWriter::wrap(Vec::new());
        let mut positions_write = CountingWriter::wrap(Vec::new());
        {
            let mut field_serializer = FieldSerializer::create(
                case.mode,
                1_000,
                &mut terms_write,
                &mut postings_write,
                &mut positions_write,
                None,
            )
            .unwrap();
            let with_positions = field_serializer.has_positions() && case.record_term_freq;
            for (term_ord, docs) in case.terms.iter().enumerate() {
                let term = format!("term{term_ord:05}");
                field_serializer
                    .new_term(term.as_bytes(), docs.len() as u32, case.record_term_freq)
                    .unwrap();
                if bulk {
                    for chunk in docs.chunks(case.chunk.max(1)) {
                        let doc_ids: Vec<DocId> = chunk.iter().map(|(doc, _)| *doc).collect();
                        let term_freqs: Vec<u32> = chunk
                            .iter()
                            .map(|(_, deltas)| deltas.len() as u32)
                            .collect();
                        let deltas: Vec<u32> = if with_positions {
                            chunk
                                .iter()
                                .flat_map(|(_, deltas)| deltas.clone())
                                .collect()
                        } else {
                            Vec::new()
                        };
                        field_serializer.write_docs_with_offset_and_positions(
                            &doc_ids,
                            case.offset,
                            case.record_term_freq.then_some(&term_freqs[..]),
                            &deltas,
                        );
                    }
                } else {
                    for (doc, deltas) in docs {
                        let (term_freq, deltas): (u32, &[u32]) = if case.record_term_freq {
                            (
                                deltas.len() as u32,
                                if with_positions { deltas } else { &[] },
                            )
                        } else {
                            (0, &[])
                        };
                        field_serializer.write_doc(doc + case.offset, term_freq, deltas);
                    }
                }
                field_serializer.close_term().unwrap();
            }
            field_serializer.close().unwrap();
        }
        (
            terms_write.finish(),
            postings_write.finish(),
            positions_write.finish(),
        )
    }

    fn positions_case_strategy() -> impl Strategy<Value = PositionsCase> {
        let tf = prop_oneof![4 => 1usize..4, 1 => 1usize..300];
        let deltas = tf.prop_flat_map(|tf| proptest::collection::vec(0u32..1_000, tf));
        let doc = (1u32..5, deltas);
        let term = proptest::collection::vec(doc, 0..300).prop_map(|docs| {
            let mut doc_id = 0u32;
            docs.into_iter()
                .map(|(gap, deltas)| {
                    doc_id += gap;
                    (doc_id, deltas)
                })
                .collect::<Vec<_>>()
        });
        (
            proptest::collection::vec(term, 1..4),
            prop_oneof![Just(0u32), 0u32..100_000],
            prop_oneof![Just(1usize), Just(128), 1usize..300],
            prop_oneof![
                Just(IndexRecordOption::Basic),
                Just(IndexRecordOption::WithFreqs),
                Just(IndexRecordOption::WithFreqsAndPositions),
            ],
            any::<bool>(),
        )
            .prop_map(
                |(terms, offset, chunk, mode, record_term_freq)| PositionsCase {
                    terms,
                    offset,
                    chunk,
                    mode,
                    record_term_freq,
                },
            )
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]
        #[test]
        fn bulk_write_with_positions_is_byte_identical(case in positions_case_strategy()) {
            prop_assert_eq!(serialize_field(&case, true), serialize_field(&case, false));
        }
    }

    #[test]
    fn bulk_offset_write_near_u32_max() {
        // The last doc lands on the largest valid doc id.
        let docs: Vec<DocId> = (0..300).collect();
        let offset = crate::TERMINATED - 1 - 299;
        let case = Case {
            term_freqs: vec![2; docs.len()],
            chunks: vec![1, 127, 0, 172],
            docs,
            offset,
            mode: IndexRecordOption::WithFreqs,
            record_term_freq: true,
            with_fieldnorms: false,
        };
        assert_eq!(serialize(&case, true), serialize(&case, false));
    }
}
