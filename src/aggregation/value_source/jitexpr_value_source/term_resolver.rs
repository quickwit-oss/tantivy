//! Resolves the term ords of a text input into terms.

use std::sync::Arc;

use columnar::{Dictionary, StrTermCache};
use rustc_hash::FxHashMap;

use crate::{TantivyError, COLLECT_BLOCK_BUFFER_LEN};

const MISSING_TERM_ORD_SENTINEL: usize = usize::MAX;
/// Dictionaries with at most this many terms are decoded entirely when the column is opened.
const FULL_DECODE_MAX_NUM_TERMS: usize = 1024;
/// The cache of decoded terms is cleared when its terms exceed this many bytes...
const CACHE_MAX_NUM_BYTES: usize = 16_000_000; // 16 MB
/// ... or when it holds more than this many terms.
const CACHE_MAX_NUM_TERMS: usize = 64_000_000;

/// Resolves the term ords of a block into terms.
pub(super) enum TermResolver {
    /// All of the terms of the dictionary, decoded upfront. The arena index is the term ord.
    Full(StrTermCache),
    /// Terms decoded on demand, cached across blocks.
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

    /// Decodes `ords` into the cache (no-op for `Full`; invalidates `load()`). Read afterwards
    /// with `get_decoded_term()`.
    pub(super) fn decode_ords(&mut self, ords: impl Iterator<Item = u64>) {
        if let TermResolver::Cached(cached_terms) = self {
            cached_terms.decode_ords(ords);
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

/// Terms decoded on demand, cached across blocks.
///
/// The cache is cleared when it gets too large, before loading a block. A block has at most
/// `COLLECT_BLOCK_BUFFER_LEN` distinct term ords, so the cache size is bounded by the limits plus
/// one block.
pub(super) struct CachedTerms {
    term_dictionary: Arc<Dictionary>,
    /// The cache is cleared when `arena.num_bytes() > max_num_bytes`...
    max_num_bytes: usize,
    /// ... or when `ord_to_idx.len() > max_num_terms`.
    max_num_terms: usize,
    /// Term ord -> index of its term in `arena`.
    ord_to_idx: FxHashMap<u64, usize>,
    arena: StrTermCache,
    /// Scratch buffer: the term ords of the block missing from the cache.
    missing_ords: Vec<u64>,
    /// Scratch buffer: the bytes of a term decoded by `term_for_ord` or `decode_single_term`.
    term_bytes: Vec<u8>,
    /// `doc_term_idx[doc_pos]` is the index in `arena` of the term of the doc at `doc_pos` in the
    /// last block. Meaningless for the docs without a value.
    doc_term_idx: Vec<usize>,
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
            ord_to_idx: FxHashMap::default(),
            arena: StrTermCache::default(),
            missing_ords: Vec::with_capacity(COLLECT_BLOCK_BUFFER_LEN),
            term_bytes: Vec::new(),
            doc_term_idx: Vec::with_capacity(COLLECT_BLOCK_BUFFER_LEN),
        }
    }

    /// Clears the cache if it exceeds one of its limits.
    fn evict_if_too_large(&mut self) {
        if self.arena.num_bytes() > self.max_num_bytes || self.ord_to_idx.len() > self.max_num_terms
        {
            self.ord_to_idx.clear();
            self.arena.clear();
        }
    }

    /// Sorts, deduplicates, and decodes the SSTable blocks containing `self.missing_ords` into
    /// `self.arena` and `self.ord_to_idx`.
    ///
    /// Decoding the full SSTable block on a miss amortizes Zstd block decompression across every
    /// term in that block.
    ///
    /// # Panics
    ///
    /// Panics if the dictionary is corrupted (I/O error, missing ord, or invalid UTF-8).
    fn decode_missing_ords(&mut self) {
        if self.missing_ords.is_empty() {
            return;
        }
        self.missing_ords.sort_unstable();
        self.missing_ords.dedup();
        let all_found = self
            .term_dictionary
            .for_each_term_in_blocks(&self.missing_ords, |term_ord, term| {
                if !self.ord_to_idx.contains_key(&term_ord) {
                    let term_str = std::str::from_utf8(term)
                        .expect("fast-field string dictionary is corrupted");
                    let idx = self.arena.push(term_str);
                    self.ord_to_idx.insert(term_ord, idx);
                }
            })
            .expect("fast-field string dictionary is corrupted");
        assert!(all_found, "fast-field string dictionary is corrupted");
    }

    /// Panics if the dictionary is corrupted.
    fn load(&mut self, term_ords: &[Option<u64>]) {
        // Evicting before resolving the block ensures that all of its terms are in the cache.
        self.evict_if_too_large();
        self.missing_ords.clear();
        for &term_ord in term_ords.iter().flatten() {
            if !self.ord_to_idx.contains_key(&term_ord) {
                self.missing_ords.push(term_ord);
            }
        }
        self.decode_missing_ords();
        self.doc_term_idx.clear();
        for term_ord_opt in term_ords {
            let idx: usize = match term_ord_opt {
                Some(term_ord) => self.ord_to_idx[term_ord],
                None => MISSING_TERM_ORD_SENTINEL,
            };
            self.doc_term_idx.push(idx);
        }
    }

    /// Precondition: the doc at `doc_pos` in the last block has a value.
    #[inline]
    fn term(&self, doc_pos: usize) -> &str {
        self.arena.get(self.doc_term_idx[doc_pos])
    }

    /// Ensures every ordinal in `ords` is present in the cache, retaining cached SSTable blocks
    /// across blocks until the cache budget is exceeded.
    fn decode_ords(&mut self, ords: impl Iterator<Item = u64>) {
        self.evict_if_too_large();
        self.missing_ords.clear();
        for term_ord in ords {
            if !self.ord_to_idx.contains_key(&term_ord) {
                self.missing_ords.push(term_ord);
            }
        }
        self.decode_missing_ords();
    }

    #[inline]
    fn get_decoded_term(&self, term_ord: u64) -> &str {
        self.arena.get(self.ord_to_idx[&term_ord])
    }

    /// Decodes a single term into `self.term_bytes` without inserting it into the cache.
    fn decode_single_term(&mut self, term_ord: u64) -> &str {
        decode_term_into(&self.term_dictionary, term_ord, &mut self.term_bytes)
    }

    /// Returns the term of `term_ord`, decoding its entire SSTable block into the cache on miss.
    ///
    /// May evict the cache: invalidates the last `load` call.
    ///
    /// Panics if the dictionary is corrupted.
    fn term_for_ord(&mut self, term_ord: u64) -> &str {
        self.evict_if_too_large();
        let idx: usize = match self.ord_to_idx.get(&term_ord) {
            Some(&idx) => idx,
            None => {
                let all_found = self
                    .term_dictionary
                    .for_each_term_in_block(term_ord, |ord, term| {
                        if !self.ord_to_idx.contains_key(&ord) {
                            let term_str = std::str::from_utf8(term)
                                .expect("fast-field string dictionary is corrupted");
                            let idx = self.arena.push(term_str);
                            self.ord_to_idx.insert(ord, idx);
                        }
                    })
                    .expect("fast-field string dictionary is corrupted");
                assert!(all_found, "fast-field string dictionary is corrupted");
                self.ord_to_idx[&term_ord]
            }
        };
        self.arena.get(idx)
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
        let cached_after_first = cached_terms.ord_to_idx.len();
        assert!(cached_after_first >= 3);
        assert_eq!(cached_terms.arena.num_terms(), cached_after_first);
        // Ordinal 7 lives in the same SSTable block as ordinal 0, so it is already cached.
        check_block(
            &mut term_resolver,
            &terms,
            &[Some(1500), Some(7), None, Some(2999)],
        );
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        assert_eq!(cached_terms.ord_to_idx.len(), cached_after_first);
        assert_eq!(cached_terms.arena.num_terms(), cached_after_first);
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
        let block0_size = cached_terms.ord_to_idx.len();
        assert!(block0_size > 2);
        // The cache is cleared before this block, then repopulated with only block 0.
        check_block(&mut term_resolver, &terms, &[Some(4), Some(5)]);
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        assert_eq!(cached_terms.ord_to_idx.len(), block0_size);
        // Byte limit: triggers eviction before decoding the next block.
        let cached_terms = CachedTerms::new(build_dictionary(&terms), 10, usize::MAX);
        let mut term_resolver = TermResolver::Cached(cached_terms);
        check_block(&mut term_resolver, &terms, &[Some(10), Some(2999)]);
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        let two_blocks_size = cached_terms.ord_to_idx.len();
        check_block(&mut term_resolver, &terms, &[Some(12), Some(10)]);
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        assert!(cached_terms.ord_to_idx.len() < two_blocks_size);
        assert_eq!(cached_terms.ord_to_idx.len(), block0_size);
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
        // First lookup decodes the entire SSTable block containing 1500.
        assert_eq!(term_resolver.term_for_ord(1500), terms[1500]);
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        let block0_size = cached_terms.ord_to_idx.len();
        assert!(block0_size > 2);
        // Because block0_size > 2, the next lookup evicts first and decodes the block of 2999.
        assert_eq!(term_resolver.term_for_ord(2999), terms[2999]);
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        assert!(!cached_terms.ord_to_idx.contains_key(&0));
        assert!(cached_terms.ord_to_idx.contains_key(&2999));
        // Over the limit again: evicts and decodes block 0.
        assert_eq!(term_resolver.term_for_ord(0), terms[0]);
        let TermResolver::Cached(cached_terms) = &term_resolver else {
            panic!("expected cached terms");
        };
        assert_eq!(cached_terms.ord_to_idx.len(), block0_size);
        // The block path still works after the single ord path.
        check_block(
            &mut term_resolver,
            &terms,
            &[Some(1), None, Some(2500), Some(1)],
        );
    }
}
