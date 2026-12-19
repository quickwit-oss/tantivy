use std::io;
#[cfg(feature = "quickwit")]
use std::ops::Range;

#[cfg(all(test, feature = "quickwit"))]
mod automaton_bitset_tests;

use common::json_path_writer::JSON_END_OF_PATH;
use common::{BinarySerializable, ByteCount};
#[cfg(feature = "quickwit")]
use common::{BitSet, OwnedBytes, VInt};
#[cfg(feature = "quickwit")]
use futures_util::{FutureExt, StreamExt, TryStreamExt};
#[cfg(feature = "quickwit")]
use itertools::Itertools;
#[cfg(feature = "quickwit")]
use tantivy_fst::automaton::{AlwaysMatch, Automaton};

#[cfg(feature = "quickwit")]
use crate::directory::FileHandle;
use crate::directory::FileSlice;
use crate::positions::PositionReader;
use crate::postings::{BlockSegmentPostings, SegmentPostings, TermInfo};
use crate::schema::{IndexRecordOption, Term, Type};
use crate::termdict::TermDictionary;

#[cfg(feature = "quickwit")]
// This is how many bytes we can hope to receive during a TTFB from S3 (~80MiB/s, 50ms).
const MERGE_HOLES_UNDER_BYTES: usize = (80 * 1024 * 1024 * 50) / 1000;

#[cfg(feature = "quickwit")]
struct CallbackExecutor<E>(E);

#[cfg(feature = "quickwit")]
impl<E, F> CallbackExecutor<E>
where
    E: Fn(Box<dyn FnOnce() -> io::Result<()> + Send>) -> F,
    F: std::future::Future<Output = io::Result<()>>,
{
    async fn spawn_blocking<T: Send + 'static>(
        &self,
        task: impl FnOnce() -> T + Send + 'static,
    ) -> io::Result<T> {
        let (sender, receiver) = oneshot::channel();
        (self.0)(Box::new(move || {
            let _ = sender.send(task());
            Ok(())
        }))
        .await?;
        receiver.await.map_err(|_| io::Error::other("task dropped"))
    }
}

#[cfg(feature = "quickwit")]
fn send_coalesced_posting_ranges(
    posting_ranges: impl Iterator<Item = std::ops::Range<usize>>,
    sender: futures_channel::mpsc::UnboundedSender<std::ops::Range<usize>>,
) -> io::Result<()> {
    let merged_posting_ranges = posting_ranges.coalesce(|range1, range2| {
        if range1.end + MERGE_HOLES_UNDER_BYTES >= range2.start {
            Ok(range1.start..range2.end)
        } else {
            Err((range1, range2))
        }
    });
    for posting_range in merged_posting_ranges {
        sender
            .unbounded_send(posting_range)
            .map_err(|_| io::Error::other("failed to send posting range back"))?;
    }
    Ok(())
}

/// An automaton can match millions of terms. To save memory until their postings are read,
/// we keep three VInts per match instead of a `TermInfo`.
#[cfg(feature = "quickwit")]
#[derive(Default)]
struct PostingListMetadata {
    metadata_bytes: Vec<u8>,
    byte_offset_after_previous_list: usize,
}

#[cfg(feature = "quickwit")]
impl PostingListMetadata {
    fn push(&mut self, info: &TermInfo) {
        let range = &info.postings_range;
        let gap = range.start - self.byte_offset_after_previous_list;
        for value in [gap as u64, range.len() as u64, u64::from(info.doc_freq)] {
            VInt(value).serialize_into_vec(&mut self.metadata_bytes);
        }
        self.byte_offset_after_previous_list = range.end;
    }

    fn into_ranges_and_doc_freqs(self) -> impl Iterator<Item = (Range<usize>, u32)> + Clone {
        let mut metadata_bytes = OwnedBytes::new(self.metadata_bytes);
        let mut previous_end = 0;
        std::iter::from_fn(move || {
            if metadata_bytes.is_empty() {
                return None;
            }
            let mut next = || {
                VInt::deserialize_u64(&mut metadata_bytes).expect("complete posting list metadata")
            };
            let start = previous_end + next() as usize;
            let end = start + next() as usize;
            previous_end = end;
            Some((start..end, next() as u32))
        })
    }
}

/// The inverted index reader is in charge of accessing
/// the inverted index associated with a specific field.
///
/// # Note
///
/// It is safe to delete the segment associated with
/// an `InvertedIndexReader`. As long as it is open,
/// the [`FileSlice`] it is relying on should
/// stay available.
///
/// `InvertedIndexReader` are created by calling
/// [`SegmentReader::inverted_index()`](crate::SegmentReader::inverted_index).
pub struct InvertedIndexReader {
    termdict: TermDictionary,
    postings_file_slice: FileSlice,
    positions_file_slice: FileSlice,
    record_option: IndexRecordOption,
    total_num_tokens: u64,
}

/// Object that records the amount of space used by a field in an inverted index.
pub(crate) struct InvertedIndexFieldSpace {
    pub field_name: String,
    pub field_type: Type,
    pub postings_size: ByteCount,
    pub positions_size: ByteCount,
    pub num_terms: u64,
}

/// Returns None if the term is not a valid JSON path.
fn extract_field_name_and_field_type_from_json_path(term: &[u8]) -> Option<(String, Type)> {
    let index = term.iter().position(|&byte| byte == JSON_END_OF_PATH)?;
    let field_type_code = term.get(index + 1).copied()?;
    let field_type = Type::from_code(field_type_code)?;
    // Let's flush the current field.
    let field_name = String::from_utf8_lossy(&term[..index]).to_string();
    Some((field_name, field_type))
}

impl InvertedIndexFieldSpace {
    fn record(&mut self, term_info: &TermInfo) {
        self.postings_size += ByteCount::from(term_info.posting_num_bytes() as u64);
        self.positions_size += ByteCount::from(term_info.positions_num_bytes() as u64);
        self.num_terms += 1;
    }
}

impl InvertedIndexReader {
    pub(crate) fn new(
        termdict: TermDictionary,
        postings_file_slice: FileSlice,
        positions_file_slice: FileSlice,
        record_option: IndexRecordOption,
    ) -> io::Result<InvertedIndexReader> {
        let (total_num_tokens_slice, postings_body) = postings_file_slice.split(8);
        let total_num_tokens = u64::deserialize(&mut total_num_tokens_slice.read_bytes()?)?;
        Ok(InvertedIndexReader {
            termdict,
            postings_file_slice: postings_body,
            positions_file_slice,
            record_option,
            total_num_tokens,
        })
    }

    /// Creates an empty `InvertedIndexReader` object, which
    /// contains no terms at all.
    pub fn empty(record_option: IndexRecordOption) -> InvertedIndexReader {
        InvertedIndexReader {
            termdict: TermDictionary::empty(),
            postings_file_slice: FileSlice::empty(),
            positions_file_slice: FileSlice::empty(),
            record_option,
            total_num_tokens: 0u64,
        }
    }

    /// Returns the term info associated with the term.
    pub fn get_term_info(&self, term: &Term) -> io::Result<Option<TermInfo>> {
        self.termdict.get(term.serialized_value_bytes())
    }

    /// Return the term dictionary datastructure.
    pub fn terms(&self) -> &TermDictionary {
        &self.termdict
    }

    /// Return the fields and types encoded in the dictionary in lexicographic order.
    /// Only valid on JSON fields.
    ///
    /// Notice: This requires a full scan and therefore **very expensive**.
    /// TODO: Move to sstable to use the index.
    pub(crate) fn list_encoded_json_fields(&self) -> io::Result<Vec<InvertedIndexFieldSpace>> {
        let mut stream = self.termdict.stream()?;
        let mut fields: Vec<InvertedIndexFieldSpace> = Vec::new();

        let mut current_field_opt: Option<InvertedIndexFieldSpace> = None;
        // Current field bytes, including the JSON_END_OF_PATH.
        let mut current_field_bytes: Vec<u8> = Vec::new();

        while let Some((term, term_info)) = stream.next() {
            if let Some(current_field) = &mut current_field_opt {
                if term.starts_with(&current_field_bytes) {
                    // We are still in the same field.
                    current_field.record(term_info);
                    continue;
                }
            }

            // This is a new field!
            // Let's flush the current field.
            fields.extend(current_field_opt.take());
            current_field_bytes.clear();

            // And create a new one.
            let Some((field_name, field_type)) =
                extract_field_name_and_field_type_from_json_path(term)
            else {
                error!(
                    "invalid term bytes encountered {term:?}. this only happens if the term \
                     dictionary is corrupted. please report"
                );
                continue;
            };
            let mut field_space = InvertedIndexFieldSpace {
                field_name,
                field_type,
                postings_size: ByteCount::default(),
                positions_size: ByteCount::default(),
                num_terms: 0u64,
            };
            field_space.record(term_info);

            // We include the json type and the json end of path to make sure the prefix check
            // is meaningful.
            current_field_bytes.extend_from_slice(&term[..field_space.field_name.len() + 2]);
            current_field_opt = Some(field_space);
        }

        // We need to flush the last field as well.
        fields.extend(current_field_opt.take());

        Ok(fields)
    }

    /// Resets the block segment to another position of the postings
    /// file.
    ///
    /// This is useful for enumerating through a list of terms,
    /// and consuming the associated posting lists while avoiding
    /// reallocating a [`BlockSegmentPostings`].
    ///
    /// # Warning
    ///
    /// This does not reset the positions list.
    pub fn reset_block_postings_from_terminfo(
        &self,
        term_info: &TermInfo,
        block_postings: &mut BlockSegmentPostings,
    ) -> io::Result<()> {
        let postings_slice = self
            .postings_file_slice
            .slice(term_info.postings_range.clone());
        let postings_bytes = postings_slice.read_bytes()?;
        block_postings.reset(term_info.doc_freq, postings_bytes)?;
        Ok(())
    }

    /// Returns a block postings given a `Term`.
    /// This method is for an advanced usage only.
    ///
    /// Most users should prefer using [`Self::read_postings()`] instead.
    pub fn read_block_postings(
        &self,
        term: &Term,
        option: IndexRecordOption,
    ) -> io::Result<Option<BlockSegmentPostings>> {
        self.get_term_info(term)?
            .map(move |term_info| self.read_block_postings_from_terminfo(&term_info, option))
            .transpose()
    }

    /// Returns a block postings given a `term_info`.
    /// This method is for an advanced usage only.
    ///
    /// Most users should prefer using [`Self::read_postings()`] instead.
    pub fn read_block_postings_from_terminfo(
        &self,
        term_info: &TermInfo,
        requested_option: IndexRecordOption,
    ) -> io::Result<BlockSegmentPostings> {
        let postings_data = self
            .postings_file_slice
            .slice(term_info.postings_range.clone());
        BlockSegmentPostings::open(
            term_info.doc_freq,
            postings_data.read_bytes()?,
            self.record_option,
            requested_option,
        )
    }

    /// Returns a posting object given a `term_info`.
    /// This method is for an advanced usage only.
    ///
    /// Most users should prefer using [`Self::read_postings()`] instead.
    pub fn read_postings_from_terminfo(
        &self,
        term_info: &TermInfo,
        option: IndexRecordOption,
    ) -> io::Result<SegmentPostings> {
        let option = option.downgrade(self.record_option);

        let block_postings = self.read_block_postings_from_terminfo(term_info, option)?;
        let position_reader = {
            if option.has_positions() {
                let positions_data = self
                    .positions_file_slice
                    .read_bytes_slice(term_info.positions_range.clone())?;
                let position_reader = PositionReader::open(positions_data)?;
                Some(position_reader)
            } else {
                None
            }
        };
        Ok(SegmentPostings::from_block_postings(
            block_postings,
            position_reader,
        ))
    }

    /// Returns the total number of tokens recorded for all documents
    /// (including deleted documents).
    pub fn total_num_tokens(&self) -> u64 {
        self.total_num_tokens
    }

    /// Returns the segment postings associated with the term, and with the given option,
    /// or `None` if the term has never been encountered and indexed.
    ///
    /// If the field was not indexed with the indexing options that cover
    /// the requested options, the returned [`SegmentPostings`] the method does not fail
    /// and returns a `SegmentPostings` with as much information as possible.
    ///
    /// For instance, requesting [`IndexRecordOption::WithFreqs`] for a
    /// [`TextOptions`](crate::schema::TextOptions) that does not index position
    /// will return a [`SegmentPostings`] with `DocId`s and frequencies.
    pub fn read_postings(
        &self,
        term: &Term,
        option: IndexRecordOption,
    ) -> io::Result<Option<SegmentPostings>> {
        self.get_term_info(term)?
            .map(move |term_info| self.read_postings_from_terminfo(&term_info, option))
            .transpose()
    }

    /// Returns the number of documents containing the term.
    pub fn doc_freq(&self, term: &Term) -> io::Result<u32> {
        Ok(self
            .get_term_info(term)?
            .map(|term_info| term_info.doc_freq)
            .unwrap_or(0u32))
    }
}

#[cfg(feature = "quickwit")]
impl InvertedIndexReader {
    pub(crate) async fn get_term_info_async(&self, term: &Term) -> io::Result<Option<TermInfo>> {
        self.termdict.get_async(term.serialized_value_bytes()).await
    }

    async fn get_term_range_async<'a, A: Automaton + 'a>(
        &'a self,
        terms: impl std::ops::RangeBounds<Term>,
        automaton: A,
        required_substrings: &[Vec<u8>],
        limit: Option<u64>,
        merge_holes_under_bytes: usize,
    ) -> io::Result<impl Iterator<Item = TermInfo> + 'a>
    where
        A::State: Clone,
    {
        use std::ops::Bound;
        // Matching terms are only used for their `TermInfo`.
        let mut range_builder = self.termdict.search(automaton).without_keys();
        for substring in required_substrings {
            range_builder = range_builder.filter_blocks_by_substring(substring);
        }
        let range_builder = match terms.start_bound() {
            Bound::Included(bound) => range_builder.ge(bound.serialized_value_bytes()),
            Bound::Excluded(bound) => range_builder.gt(bound.serialized_value_bytes()),
            Bound::Unbounded => range_builder,
        };
        let range_builder = match terms.end_bound() {
            Bound::Included(bound) => range_builder.le(bound.serialized_value_bytes()),
            Bound::Excluded(bound) => range_builder.lt(bound.serialized_value_bytes()),
            Bound::Unbounded => range_builder,
        };
        let range_builder = if let Some(limit) = limit {
            range_builder.limit(limit)
        } else {
            range_builder
        };

        let mut stream = range_builder
            .into_stream_async_merging_holes(merge_holes_under_bytes)
            .await?;

        let iter = std::iter::from_fn(move || stream.next_without_key().cloned());

        // limit on stream is only an optimization to load less data, the stream may still return
        // more than limit elements.
        let limit = limit.map(|limit| limit as usize).unwrap_or(usize::MAX);
        let iter = iter.take(limit);

        Ok(iter)
    }

    /// Warmup a block postings given a `Term`.
    /// This method is for an advanced usage only.
    ///
    /// returns a boolean, whether the term was found in the dictionary
    pub async fn warm_postings(&self, term: &Term, with_positions: bool) -> io::Result<bool> {
        let term_info_opt: Option<TermInfo> = self.get_term_info_async(term).await?;
        if let Some(term_info) = term_info_opt {
            let postings = self
                .postings_file_slice
                .read_bytes_slice_async(term_info.postings_range.clone());
            if with_positions {
                let positions = self
                    .positions_file_slice
                    .read_bytes_slice_async(term_info.positions_range.clone());
                futures_util::future::try_join(postings, positions).await?;
            } else {
                postings.await?;
            }
            Ok(true)
        } else {
            Ok(false)
        }
    }

    /// Warmup a block postings given a range of `Term`s.
    /// This method is for an advanced usage only.
    ///
    /// returns a boolean, whether a term matching the range was found in the dictionary
    pub async fn warm_postings_range(
        &self,
        terms: impl std::ops::RangeBounds<Term>,
        limit: Option<u64>,
        with_positions: bool,
    ) -> io::Result<bool> {
        let mut term_info = self
            .get_term_range_async(terms, AlwaysMatch, &[], limit, 0)
            .await?;

        let Some(first_terminfo) = term_info.next() else {
            // no key matches, nothing more to load
            return Ok(false);
        };

        let last_terminfo = term_info.last().unwrap_or_else(|| first_terminfo.clone());

        let postings_range = first_terminfo.postings_range.start..last_terminfo.postings_range.end;
        let positions_range =
            first_terminfo.positions_range.start..last_terminfo.positions_range.end;

        let postings = self
            .postings_file_slice
            .read_bytes_slice_async(postings_range);
        if with_positions {
            let positions = self
                .positions_file_slice
                .read_bytes_slice_async(positions_range);
            futures_util::future::try_join(postings, positions).await?;
        } else {
            postings.await?;
        }
        Ok(true)
    }

    async fn download_posting_ranges(
        &self,
        posting_ranges: futures_channel::mpsc::UnboundedReceiver<std::ops::Range<usize>>,
    ) -> io::Result<bool> {
        let slices_downloaded = posting_ranges
            .map(|posting_range| {
                self.postings_file_slice
                    .read_bytes_slice_async(posting_range)
                    .map(|result| result.map(|_slice| ()))
            })
            .buffer_unordered(5)
            .try_collect::<Vec<()>>()
            .await?;
        Ok(!slices_downloaded.is_empty())
    }

    /// Warmup a block postings given a range of `Term`s.
    /// This method is for an advanced usage only.
    ///
    /// returns a boolean, whether a term matching the range was found in the dictionary
    pub async fn warm_postings_automaton<
        A: Automaton + Clone + Send + 'static,
        E: FnOnce(Box<dyn FnOnce() -> io::Result<()> + Send>) -> F,
        F: std::future::Future<Output = io::Result<()>>,
    >(
        &self,
        automaton: A,
        // with_positions: bool, at the moment we have no use for it, and supporting it would add
        // complexity to the coalesce
        executor: E,
    ) -> io::Result<bool>
    where
        A::State: Clone,
    {
        self.warm_postings_automaton_with_substrings(automaton, &[], executor)
            .await
    }

    /// Warmup postings for an `Automaton` whose matching terms all contain every substring in
    /// `required_substrings`, using the SSTable trigram block index when available.
    ///
    /// Both the async prefetch pass and the subsequent synchronous enumeration pass receive
    /// the same `required_substrings` so the sync pass reads only prefetched blocks.
    pub async fn warm_postings_automaton_with_substrings<
        A: Automaton + Clone + Send + 'static,
        E: FnOnce(Box<dyn FnOnce() -> io::Result<()> + Send>) -> F,
        F: std::future::Future<Output = io::Result<()>>,
    >(
        &self,
        automaton: A,
        required_substrings: &[Vec<u8>],
        executor: E,
    ) -> io::Result<bool>
    where
        A::State: Clone,
    {
        // We build a first iterator to download everything. Simply calling the function already
        // download everything we need from the sstable, but doesn't start iterating over it.
        let _term_info_iter = self
            .get_term_range_async(
                ..,
                automaton.clone(),
                required_substrings,
                None,
                MERGE_HOLES_UNDER_BYTES,
            )
            .await?;

        let (sender, posting_ranges_to_load_stream) = futures_channel::mpsc::unbounded();
        let termdict = self.termdict.clone();
        let required_substrings = required_substrings.to_vec();
        let cpu_bound_task = move || {
            // then we build a 2nd iterator, this one with no holes, so we don't go through blocks
            // we can't match.
            // This makes the assumption there is a caching layer below us, which gives sync read
            // for free after the initial async access. This might not always be true, but is in
            // Quickwit.
            // We build things from this closure otherwise we get into lifetime issues that can only
            // be solved with self referential strucs. Returning an io::Result from here is a bit
            // more leaky abstraction-wise, but a lot better than the alternative
            let mut builder = termdict.search(automaton).without_keys();
            for substring in &required_substrings {
                builder = builder.filter_blocks_by_substring(substring);
            }
            let mut stream = builder.into_stream()?;

            let posting_ranges = std::iter::from_fn(move || {
                stream
                    .next_without_key()
                    .map(|value| value.postings_range.clone())
            });
            send_coalesced_posting_ranges(posting_ranges, sender)
        };
        let task_handle = executor(Box::new(cpu_bound_task));

        let (_, postings_found) = futures_util::future::try_join(
            task_handle,
            self.download_posting_ranges(posting_ranges_to_load_stream),
        )
        .await?;
        Ok(postings_found)
    }

    /// Reads postings matched by an automaton and unions their document IDs into a bitset.
    ///
    /// Streams selected dictionary blocks, then requests the matching posting ranges
    /// as one ordered stream.
    /// No synchronous body reads or directory cache are required. Dictionary blocks are released
    /// after enumerating each batch. Posting buffers are released after decoding each batch.
    ///
    /// `max_doc` must be the segment's maximum document ID plus one, including deleted documents.
    /// Deleted documents are included in the result.
    ///
    /// Term enumeration and postings decoding run via `executor`. Use a thread-pool executor
    /// to keep this CPU work off the calling thread.
    pub async fn create_bitset_for_automaton<A, E, F>(
        &self,
        automaton: A,
        max_doc: u32,
        executor: E,
    ) -> io::Result<BitSet>
    where
        A: Automaton + Send + 'static,
        A::State: Clone + Send + 'static,
        E: Fn(Box<dyn FnOnce() -> io::Result<()> + Send>) -> F,
        F: std::future::Future<Output = io::Result<()>>,
    {
        self.create_bitset_for_automaton_with_substrings(automaton, &[], max_doc, executor)
            .await
    }

    /// Same as [`Self::create_bitset_for_automaton`], restricting scanned SSTable blocks
    /// using the trigram block index when every matching term contains every substring in
    /// `required_substrings`.
    pub async fn create_bitset_for_automaton_with_substrings<A, E, F>(
        &self,
        automaton: A,
        required_substrings: &[Vec<u8>],
        max_doc: u32,
        executor: E,
    ) -> io::Result<BitSet>
    where
        A: Automaton + Send + 'static,
        A::State: Clone + Send + 'static,
        E: Fn(Box<dyn FnOnce() -> io::Result<()> + Send>) -> F,
        F: std::future::Future<Output = io::Result<()>>,
    {
        const TARGET_BYTES_PER_CPU_TASK: usize = 1024 * 1024;
        let candidate_block_ids = self
            .termdict
            .trigram_candidate_block_ids_async(&automaton, required_substrings)
            .await?;
        if candidate_block_ids.as_deref() == Some(&[]) {
            return Ok(BitSet::with_max_value(max_doc));
        }
        let executor = &CallbackExecutor(executor);
        let termdict = self.termdict.clone();
        let (mut automaton, (byte_ranges, first_ordinals), mut bitset) = executor
            .spawn_blocking(move || {
                let candidate_blocks =
                    termdict.candidate_block_ranges(&automaton, candidate_block_ids.as_deref());
                let bitset = BitSet::with_max_value(max_doc);
                (automaton, candidate_blocks, bitset)
            })
            .await?;
        if byte_ranges.is_empty() {
            return Ok(bitset);
        }
        let mut dictionary_blocks = self.termdict.stream_blocks(byte_ranges, first_ordinals);
        let flush_batch = |batch, automaton: A, mut postinglist_metadata: PostingListMetadata| async move {
            let mut terms = self
                .termdict
                .search(automaton)
                .without_keys()
                .into_stream_from_delta_reader(sstable::DeltaReader::from_multiple_blocks(batch))?;
            executor
                .spawn_blocking(move || {
                    while let Some(info) = terms.next_without_key() {
                        postinglist_metadata.push(info);
                    }
                    (terms.into_automaton(), postinglist_metadata)
                })
                .await
        };
        let mut postinglist_metadata = PostingListMetadata::default();
        let mut batch = Vec::new();
        let mut batch_bytes = 0;
        // We don't want to block the async runtime, and we don't want to call spawn_blocking for
        // every block, so we batch blocks together until we reach a target number of bytes.
        while let Some(block) = dictionary_blocks.try_next().await? {
            batch_bytes += block.0.len();
            batch.push(block);
            if batch_bytes >= TARGET_BYTES_PER_CPU_TASK {
                (automaton, postinglist_metadata) =
                    flush_batch(batch, automaton, postinglist_metadata).await?;
                batch = Vec::new();
                batch_bytes = 0;
            }
        }
        drop(dictionary_blocks);
        if !batch.is_empty() {
            (_, postinglist_metadata) = flush_batch(batch, automaton, postinglist_metadata).await?;
        }
        let ranges_and_doc_freqs = postinglist_metadata.into_ranges_and_doc_freqs();
        let posting_ranges = ranges_and_doc_freqs.clone().map(|(range, _)| range);
        let mut doc_freqs = ranges_and_doc_freqs.map(|(_, doc_freq)| doc_freq);
        let mut posting_lists = self
            .postings_file_slice
            .stream_ranges(Box::new(posting_ranges))
            .fuse();
        let record_option = self.record_option;
        while !posting_lists.is_done() {
            let mut batch = Vec::new();
            let mut batch_bytes = 0;
            while let Some(posting_list_bytes) = posting_lists.try_next().await? {
                let doc_freq = doc_freqs.next().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "unexpected posting list")
                })?;
                batch_bytes += posting_list_bytes.len() + std::mem::size_of::<(u32, OwnedBytes)>();
                batch.push((doc_freq, posting_list_bytes));
                if batch_bytes >= TARGET_BYTES_PER_CPU_TASK {
                    break;
                }
            }
            if batch.is_empty() {
                break;
            }
            bitset = executor
                .spawn_blocking(move || -> io::Result<BitSet> {
                    for (doc_freq, posting_list_bytes) in batch {
                        let mut postings = BlockSegmentPostings::open(
                            doc_freq,
                            posting_list_bytes,
                            record_option,
                            IndexRecordOption::Basic,
                        )?;
                        while !postings.docs().is_empty() {
                            for &doc in postings.docs() {
                                bitset.insert(doc);
                            }
                            postings.advance();
                        }
                    }
                    Ok(bitset)
                })
                .await??;
        }
        Ok(bitset)
    }

    /// Warmup the block postings for all terms.
    /// This method is for an advanced usage only.
    ///
    /// If you know which terms to pre-load, prefer using [`Self::warm_postings`] or
    /// [`Self::warm_postings`] instead.
    pub async fn warm_postings_full(&self, with_positions: bool) -> io::Result<()> {
        self.postings_file_slice.read_bytes_async().await?;
        if with_positions {
            self.positions_file_slice.read_bytes_async().await?;
        }
        Ok(())
    }

    /// Returns the number of documents containing the term asynchronously.
    pub async fn doc_freq_async(&self, term: &Term) -> io::Result<u32> {
        Ok(self
            .get_term_info_async(term)
            .await?
            .map(|term_info| term_info.doc_freq)
            .unwrap_or(0u32))
    }
}
