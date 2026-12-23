//! Resolves the term ords of a text input into terms.

use std::collections::VecDeque;
use std::io;
use std::sync::Arc;

use columnar::{Dictionary, StrTermCache, TermCache};
use rustc_hash::FxHashMap;

use crate::{TantivyError, COLLECT_BLOCK_BUFFER_LEN};

const MISSING_BLOCK_SENTINEL: u64 = u64::MAX;
/// Dictionaries with at most this many terms are decoded entirely when the column is opened.
const FULL_DECODE_MAX_NUM_TERMS: usize = 1024;
/// The cache of decoded SSTable blocks evicts oldest blocks when its terms exceed this many
/// bytes...
const CACHE_MAX_NUM_BYTES: usize = 16_000_000; // 16 MB
/// ... or when it holds more than this many terms.
const CACHE_MAX_NUM_TERMS: usize = 64_000_000;

/// Resolves the term ords of a block into terms.
pub(super) enum TermResolver {
    /// All of the terms of the dictionary, decoded upfront. The arena index is the term ord.
    Full(StrTermCache),
    /// Terms decoded on demand, cached by SSTable block across blocks.
    Cached(CachedTerms),
}

impl TermResolver {
    /// Decodes the whole dictionary if it is small, and decodes terms on demand otherwise.
    pub(super) fn for_dictionary(term_dictionary: Arc<Dictionary>) -> crate::Result<TermResolver> {
        if term_dictionary.num_terms() <= FULL_DECODE_MAX_NUM_TERMS {
            let all_terms = StrTermCache::from_dictionary(&term_dictionary)
                .map_err(|_| corrupted_dictionary())?;
            return Ok(TermResolver::Full(all_terms));
        }
        Ok(TermResolver::Cached(CachedTerms::new(
            term_dictionary,
            CACHE_MAX_NUM_BYTES,
            CACHE_MAX_NUM_TERMS,
        )))
    }

    /// Returns the number of terms of the dictionary.
    pub(super) fn num_terms(&self) -> usize {
        match self {
            TermResolver::Full(all_terms) => all_terms.num_terms(),
            TermResolver::Cached(cached_terms) => cached_terms.term_dictionary.num_terms(),
        }
    }

    /// Decodes `ords` into the block cache (no-op for `Full`; invalidates `load()`). Read
    /// afterwards with `get_decoded_term()`.
    pub(super) fn decode_ords(&mut self, ords: impl Iterator<Item = u64>) {
        if let TermResolver::Cached(cached_terms) = self {
            cached_terms.decode_ords(ords);
        }
    }

    /// Decodes every ordinal in `sorted_ords` (strictly increasing) in one sequential SSTable pass
    /// without touching the block cache, invoking `cb(ord, term_str)` for each ordinal.
    pub(super) fn for_each_sorted_ord(
        &self,
        sorted_ords: &[u64],
        mut cb: impl FnMut(u64, &str),
    ) -> io::Result<()> {
        if sorted_ords.is_empty() {
            return Ok(());
        }
        match self {
            TermResolver::Full(all_terms) => {
                for &ord in sorted_ords {
                    cb(ord, all_terms.get(ord as usize));
                }
                Ok(())
            }
            TermResolver::Cached(cached_terms) => {
                let mut idx = 0usize;
                let all_found =
                    cached_terms
                        .term_dictionary
                        .sorted_ords_to_term_cb(sorted_ords, |term| {
                            let ord = sorted_ords[idx];
                            idx += 1;
                            let term_str = std::str::from_utf8(term)
                                .expect("fast-field string dictionary is corrupted");
                            cb(ord, term_str);
                        })?;
                assert!(all_found, "fast-field string dictionary is corrupted");
                Ok(())
            }
        }
    }

    /// Decodes every term in the SSTable block containing `ord` (or just `ord` for `Full`),
    /// invoking `cb(term_ord, term_str)` without inserting into the string cache.
    pub(super) fn for_each_term_in_block(&self, ord: u64, mut cb: impl FnMut(u64, &str)) {
        match self {
            TermResolver::Full(all_terms) => cb(ord, all_terms.get(ord as usize)),
            TermResolver::Cached(cached_terms) => {
                let all_found = cached_terms
                    .term_dictionary
                    .for_each_term_in_block(ord, |term_ord, term| {
                        let term_str = std::str::from_utf8(term)
                            .expect("fast-field string dictionary is corrupted");
                        cb(term_ord, term_str);
                    })
                    .expect("fast-field string dictionary is corrupted");
                assert!(all_found, "fast-field string dictionary is corrupted");
            }
        }
    }

    /// Collects sorted, deduplicated `ords` into the scratch buffer, returning `true` if any
    /// ordinals were collected.
    pub(super) fn collect_missing_ords(&mut self, ords: impl Iterator<Item = u64>) -> bool {
        match self {
            TermResolver::Full(_) => false,
            TermResolver::Cached(cached_terms) => {
                cached_terms.missing_ords.clear();
                cached_terms.missing_ords.extend(ords);
                if cached_terms.missing_ords.is_empty() {
                    return false;
                }
                cached_terms.missing_ords.sort_unstable();
                cached_terms.missing_ords.dedup();
                true
            }
        }
    }

    /// Decodes every term in each distinct SSTable block containing an ordinal collected by the
    /// last [`Self::collect_missing_ords`] call, invoking `cb(term_ord, term_str)` without
    /// inserting into the string cache.
    pub(super) fn for_each_term_in_collected_blocks(&self, mut cb: impl FnMut(u64, &str)) {
        if let TermResolver::Cached(cached_terms) = self {
            let all_found = cached_terms
                .term_dictionary
                .for_each_term_in_blocks(&cached_terms.missing_ords, |term_ord, term| {
                    let term_str = std::str::from_utf8(term)
                        .expect("fast-field string dictionary is corrupted");
                    cb(term_ord, term_str);
                })
                .expect("fast-field string dictionary is corrupted");
            assert!(all_found, "fast-field string dictionary is corrupted");
        }
    }

    /// Term decoded by `decode_ords()` (or from `Full`).
    #[inline]
    pub(super) fn get_decoded_term(&self, term_ord: u64) -> &str {
        match self {
            TermResolver::Full(all_terms) => all_terms.get(term_ord as usize),
            TermResolver::Cached(cached_terms) => cached_terms.get_decoded_term(term_ord),
        }
    }

    /// Decodes a single `term_ord` without inserting into the cache. Panics on corrupt dictionary.
    #[inline]
    pub(super) fn decode_single_term(&mut self, term_ord: u64) -> &str {
        match self {
            TermResolver::Full(all_terms) => all_terms.get(term_ord as usize),
            TermResolver::Cached(cached_terms) => cached_terms.decode_single_term(term_ord),
        }
    }

    /// Prepares the terms of `term_ords`, the term ords of a block.
    ///
    /// Panics if the dictionary is corrupted: `load_block` cannot return an error.
    pub(super) fn load(&mut self, term_ords: &[Option<u64>]) {
        if let TermResolver::Cached(cached_terms) = self {
            cached_terms.load(term_ords);
        }
    }

    /// Returns the term of `term_ord`, the term ord of the doc at `doc_pos` in the last block.
    ///
    /// Precondition: `term_ords[doc_pos] == Some(term_ord)` for the last `load` call.
    #[inline]
    pub(super) fn term(&self, doc_pos: usize, term_ord: u64) -> &str {
        match self {
            TermResolver::Full(all_terms) => all_terms.get(term_ord as usize),
            TermResolver::Cached(cached_terms) => cached_terms.term(doc_pos),
        }
    }

    /// Returns the term of `term_ord`, outside of the block path.
    ///
    /// Invalidates the last `load` call: `term` must not be called before the next `load`.
    ///
    /// Panics if the dictionary is corrupted.
    #[inline]
    pub(super) fn term_for_ord(&mut self, term_ord: u64) -> &str {
        match self {
            TermResolver::Full(all_terms) => all_terms.get(term_ord as usize),
            TermResolver::Cached(cached_terms) => cached_terms.term_for_ord(term_ord),
        }
    }

    #[cfg(test)]
    pub(super) fn is_cached(&self) -> bool {
        matches!(self, TermResolver::Cached(_))
    }
}

fn corrupted_dictionary() -> TantivyError {
    TantivyError::InternalError("fast-field string dictionary is corrupted".to_string())
}

/// Raw terms of one decoded SSTable block. UTF-8 validation is deferred to individual term reads so
/// unrequested sibling terms in the block incur zero `from_utf8` overhead.
struct CachedBlock {
    first_ord: u64,
    terms: TermCache,
}

impl CachedBlock {
    #[inline]
    fn get_str(&self, term_ord: u64) -> &str {
        let bytes = self.terms.get((term_ord - self.first_ord) as usize);
        std::str::from_utf8(bytes).expect("fast-field string dictionary is corrupted")
    }
}

/// Decoded SSTable blocks cached on demand across blocks, with FIFO per-block eviction.
pub(super) struct CachedTerms {
    term_dictionary: Arc<Dictionary>,
    /// Oldest blocks are evicted before inserting new ones when `total_bytes > max_num_bytes`...
    max_num_bytes: usize,
    /// ... or when `total_terms > max_num_terms`.
    max_num_terms: usize,
    /// SSTable block ID -> decoded terms of that block.
    blocks: FxHashMap<u64, CachedBlock>,
    /// FIFO eviction queue of block IDs currently in `blocks`.
    block_order: VecDeque<u64>,
    total_bytes: usize,
    total_terms: usize,
    /// Scratch buffer: ordinals needing block decode.
    missing_ords: Vec<u64>,
    /// Scratch buffer: the bytes of a term decoded by `decode_single_term`.
    term_bytes: Vec<u8>,
    /// `(block_id, term_ord)` for each doc in the last `load` block.
    doc_term_loc: Vec<(u64, u64)>,
}

impl CachedTerms {
    fn new(
        term_dictionary: Arc<Dictionary>,
        max_num_bytes: usize,
        max_num_terms: usize,
    ) -> CachedTerms {
        CachedTerms {
            term_dictionary,
            max_num_bytes,
            max_num_terms,
            blocks: FxHashMap::default(),
            block_order: VecDeque::new(),
            total_bytes: 0,
            total_terms: 0,
            missing_ords: Vec::with_capacity(COLLECT_BLOCK_BUFFER_LEN),
            term_bytes: Vec::new(),
            doc_term_loc: Vec::with_capacity(COLLECT_BLOCK_BUFFER_LEN),
        }
    }

    /// Evicts oldest SSTable blocks until cache size is within budget (or empty).
    fn evict_if_too_large(&mut self) {
        while self.total_bytes > self.max_num_bytes || self.total_terms > self.max_num_terms {
            let Some(oldest_block_id) = self.block_order.pop_front() else {
                break;
            };
            if let Some(removed) = self.blocks.remove(&oldest_block_id) {
                self.total_bytes -= removed.terms.num_bytes();
                self.total_terms -= removed.terms.num_terms();
            }
        }
    }

    /// Ensures the SSTable block containing `term_ord` is decoded into `self.blocks` and returns
    /// its `block_id`.
    ///
    /// # Panics
    ///
    /// Panics if the dictionary is corrupted.
    fn ensure_block_loaded(&mut self, term_ord: u64) -> u64 {
        let (block_id, first_ord) = self
            .term_dictionary
            .locate_block(term_ord)
            .expect("fast-field string dictionary is corrupted");
        if self.blocks.contains_key(&block_id) {
            return block_id;
        }
        let mut terms = TermCache::default();
        let found = self
            .term_dictionary
            .for_each_term_in_block(term_ord, |_ord, term_bytes| {
                terms.push(term_bytes);
            })
            .expect("fast-field string dictionary is corrupted");
        assert!(found, "fast-field string dictionary is corrupted");
        self.total_bytes += terms.num_bytes();
        self.total_terms += terms.num_terms();
        self.blocks
            .insert(block_id, CachedBlock { first_ord, terms });
        self.block_order.push_back(block_id);
        block_id
    }

    /// Panics if the dictionary is corrupted.
    fn load(&mut self, term_ords: &[Option<u64>]) {
        // Evict before loading the block so all blocks needed by this block stay resident.
        self.evict_if_too_large();
        self.doc_term_loc.clear();
        for term_ord_opt in term_ords {
            match *term_ord_opt {
                Some(term_ord) => {
                    let block_id = self.ensure_block_loaded(term_ord);
                    self.doc_term_loc.push((block_id, term_ord));
                }
                None => self.doc_term_loc.push((MISSING_BLOCK_SENTINEL, 0)),
            }
        }
    }

    /// Precondition: the doc at `doc_pos` in the last block has a value.
    #[inline]
    fn term(&self, doc_pos: usize) -> &str {
        let (block_id, term_ord) = self.doc_term_loc[doc_pos];
        self.blocks[&block_id].get_str(term_ord)
    }

    /// Ensures every SSTable block needed by `ords` is present in the cache.
    fn decode_ords(&mut self, ords: impl Iterator<Item = u64>) {
        self.evict_if_too_large();
        for term_ord in ords {
            self.ensure_block_loaded(term_ord);
        }
    }

    #[inline]
    fn get_decoded_term(&self, term_ord: u64) -> &str {
        let (block_id, _) = self
            .term_dictionary
            .locate_block(term_ord)
            .expect("fast-field string dictionary is corrupted");
        self.blocks[&block_id].get_str(term_ord)
    }

    /// Decodes a single term into `self.term_bytes` without inserting it into the cache.
    fn decode_single_term(&mut self, term_ord: u64) -> &str {
        decode_term_into(&self.term_dictionary, term_ord, &mut self.term_bytes)
    }

    /// Returns the term of `term_ord`, decoding its SSTable block into the cache on miss.
    ///
    /// May evict older blocks from the cache: invalidates the last `load` call.
    ///
    /// Panics if the dictionary is corrupted.
    fn term_for_ord(&mut self, term_ord: u64) -> &str {
        self.evict_if_too_large();
        let block_id = self.ensure_block_loaded(term_ord);
        self.blocks[&block_id].get_str(term_ord)
    }
}

/// Decodes `term_ord` from `term_dictionary` into `term_bytes`.
///
/// # Panics
///
/// Panics if the dictionary is corrupted (I/O error, missing ord, or invalid UTF-8).
fn decode_term_into<'a>(
    term_dictionary: &Dictionary,
    term_ord: u64,
    term_bytes: &'a mut Vec<u8>,
) -> &'a str {
    term_bytes.clear();
    let found = term_dictionary
        .ord_to_term(term_ord, term_bytes)
        .expect("fast-field string dictionary is corrupted");
    assert!(found, "fast-field string dictionary is corrupted");
    std::str::from_utf8(term_bytes).expect("fast-field string dictionary is corrupted")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::directory::FileSlice;

    fn build_dictionary(terms: &[String]) -> Arc<Dictionary> {
        let mut builder = <Dictionary>::builder(Vec::new()).unwrap();
        for term in terms {
            builder.insert(term.as_bytes(), &()).unwrap();
        }
        let dictionary_bytes: Vec<u8> = builder.finish().unwrap();
        Arc::new(Dictionary::open(FileSlice::from(dictionary_bytes)).unwrap())
    }

    /// Sorted terms, so that the term ord of `terms[i]` is `i`.
    fn sorted_terms(num_terms: usize) -> Vec<String> {
        (0..num_terms).map(|i| format!("term{i:05}")).collect()
    }

    /// Loads `term_ords` and checks the term of each doc with a value.
    fn check_block(term_resolver: &mut TermResolver, terms: &[String], term_ords: &[Option<u64>]) {
        term_resolver.load(term_ords);
        for (doc_pos, term_ord_opt) in term_ords.iter().enumerate() {
            if let Some(term_ord) = *term_ord_opt {
                assert_eq!(
                    term_resolver.term(doc_pos, term_ord),
                    terms[term_ord as usize]
                );
            }
        }
    }

    #[test]
    fn test_small_dictionary_is_decoded_upfront() {
        let terms = sorted_terms(10);
        let mut term_resolver = TermResolver::for_dictionary(build_dictionary(&terms)).unwrap();
        assert!(matches!(term_resolver, TermResolver::Full(_)));
        check_block(
            &mut term_resolver,
            &terms,
            &[Some(3), None, Some(0), Some(3)],
        );
        check_block(&mut term_resolver, &terms, &[Some(9), Some(1), None]);
    }

    #[test]
    fn test_empty_dictionary() {
        let mut term_resolver = TermResolver::for_dictionary(build_dictionary(&[])).unwrap();
        assert!(matches!(term_resolver, TermResolver::Full(_)));
        check_block(&mut term_resolver, &[], &[None, None]);
    }

    #[test]
    fn test_large_dictionary_is_cached() {
        let terms = sorted_terms(3000);
        let mut term_resolver = TermResolver::for_dictionary(build_dictionary(&terms)).unwrap();
        assert!(matches!(term_resolver, TermResolver::Cached(_)));
        check_block(
            &mut term_resolver,
            &terms,
            &[Some(2999), None, Some(0), Some(1500), Some(0)],
        );
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        let blocks_after_first = cached_terms.blocks.len();
        assert!(blocks_after_first >= 2);
        // Ordinal 7 lives in the same SSTable block as ordinal 0, so no new block is loaded.
        check_block(
            &mut term_resolver,
            &terms,
            &[Some(1500), Some(7), None, Some(2999)],
        );
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        assert_eq!(cached_terms.blocks.len(), blocks_after_first);
    }

    #[test]
    fn test_cache_eviction() {
        let terms = sorted_terms(3000);
        let cached_terms = CachedTerms::new(build_dictionary(&terms), usize::MAX, 2);
        let mut term_resolver = TermResolver::Cached(cached_terms);
        // Decoding block 0 populates the entire block, exceeding the 2-term limit.
        check_block(
            &mut term_resolver,
            &terms,
            &[Some(1), Some(2), Some(3), Some(4)],
        );
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        assert_eq!(cached_terms.blocks.len(), 1);
        // Evicted before the next load, then only block 0 is loaded again.
        check_block(&mut term_resolver, &terms, &[Some(4), Some(5)]);
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        assert_eq!(cached_terms.blocks.len(), 1);
        // Byte limit: FIFO eviction removes old blocks before decoding the next load.
        let cached_terms = CachedTerms::new(build_dictionary(&terms), 10, usize::MAX);
        let mut term_resolver = TermResolver::Cached(cached_terms);
        check_block(&mut term_resolver, &terms, &[Some(10), Some(2999)]);
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        assert!(cached_terms.blocks.len() >= 2);
        check_block(&mut term_resolver, &terms, &[Some(12), Some(10)]);
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        assert_eq!(cached_terms.blocks.len(), 1);
    }

    #[test]
    fn test_term_for_ord_full() {
        let terms = sorted_terms(10);
        let mut term_resolver = TermResolver::for_dictionary(build_dictionary(&terms)).unwrap();
        assert!(matches!(term_resolver, TermResolver::Full(_)));
        for term_ord in [3u64, 0, 9, 3] {
            assert_eq!(
                term_resolver.term_for_ord(term_ord),
                terms[term_ord as usize]
            );
        }
    }

    #[test]
    fn test_term_for_ord_cached() {
        let terms = sorted_terms(3000);
        let cached_terms = CachedTerms::new(build_dictionary(&terms), usize::MAX, 2);
        let mut term_resolver = TermResolver::Cached(cached_terms);
        // First lookup decodes the SSTable block containing 1500.
        assert_eq!(term_resolver.term_for_ord(1500), terms[1500]);
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        assert_eq!(cached_terms.blocks.len(), 1);
        // Over limit: evicts block 0 before loading the block of 2999.
        assert_eq!(term_resolver.term_for_ord(2999), terms[2999]);
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        assert_eq!(cached_terms.blocks.len(), 1);
        assert_eq!(term_resolver.term_for_ord(0), terms[0]);
        // The block path still works after the single ord path.
        check_block(
            &mut term_resolver,
            &terms,
            &[Some(1), None, Some(2500), Some(1)],
        );
    }
}
