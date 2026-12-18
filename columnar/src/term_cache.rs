//! Terms of a dictionary, decoded in memory.

use std::io;

use sstable::{Dictionary, SSTable};

/// Terms concatenated in a single buffer, addressed by their index.
///
/// Use [`TermCache::from_dictionary`] to decode all of the terms of a dictionary: the index of a
/// term is then its term ordinal. The cache can also be filled term by term with
/// [`TermCache::push`], for instance to cache the terms decoded on demand.
///
/// Reading a term is a slice of the buffer. Decoding a term ordinal with
/// `Dictionary::ord_to_term` instead decodes a dictionary block up to that term.
#[derive(Clone, Debug)]
pub struct TermCache {
    term_bytes: Vec<u8>,
    /// `term_bytes[offsets[idx]..offsets[idx + 1]]` is the term of index `idx`.
    ///
    /// Invariant: `offsets[0] == 0`, `offsets` is non-decreasing, and
    /// `offsets.len() == num_terms() + 1`.
    offsets: Vec<usize>,
}

impl Default for TermCache {
    fn default() -> TermCache {
        TermCache::with_capacity(0)
    }
}

impl TermCache {
    /// Returns an empty cache, with room for `num_terms` terms.
    pub fn with_capacity(num_terms: usize) -> TermCache {
        let mut offsets: Vec<usize> = Vec::with_capacity(num_terms + 1);
        offsets.push(0);
        TermCache {
            term_bytes: Vec::new(),
            offsets,
        }
    }

    /// Decodes all of the terms of `dictionary`, in one pass over the dictionary.
    ///
    /// The index of a term is its term ordinal. The memory used is the size of the decoded terms
    /// plus 8 bytes per term.
    pub fn from_dictionary<TSSTable: SSTable>(
        dictionary: &Dictionary<TSSTable>,
    ) -> io::Result<TermCache> {
        let num_terms = dictionary.num_terms();
        let mut term_cache = TermCache::with_capacity(num_terms);
        // The stream returns the terms in term ordinal order, starting at 0.
        let mut term_stream = dictionary.stream()?;
        while term_stream.advance() {
            term_cache.push(term_stream.key());
        }
        if term_cache.num_terms() != num_terms {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "the dictionary seem corrupted. streamed through {} terms, yet its metadata \
                     suggested {num_terms}",
                    term_cache.num_terms()
                ),
            ));
        }
        Ok(term_cache)
    }

    /// Returns the number of terms.
    pub fn num_terms(&self) -> usize {
        self.offsets.len() - 1
    }

    /// Returns the number of bytes of the terms.
    pub fn num_bytes(&self) -> usize {
        self.term_bytes.len()
    }

    /// Returns the allocated size of the term buffer and offset index, in bytes.
    pub fn heap_size(&self) -> usize {
        self.term_bytes.capacity() + self.offsets.capacity() * std::mem::size_of::<usize>()
    }

    /// Appends `term` and returns its index.
    pub fn push(&mut self, term: &[u8]) -> usize {
        let idx = self.num_terms();
        self.term_bytes.extend_from_slice(term);
        self.offsets.push(self.term_bytes.len());
        idx
    }

    /// Returns the term of index `idx`.
    ///
    /// Panics if `idx >= self.num_terms()`.
    #[inline]
    pub fn get(&self, idx: usize) -> &[u8] {
        &self.term_bytes[self.offsets[idx]..self.offsets[idx + 1]]
    }

    /// Removes all of the terms. Keeps the allocated memory.
    pub fn clear(&mut self) {
        self.term_bytes.clear();
        self.offsets.truncate(1);
    }
}

/// A [`TermCache`] of UTF-8 terms, read as `str`.
///
/// Invariant: every term of `term_cache` is valid UTF-8. `push` only takes a `str`, and
/// `from_dictionary` checks each term once, so `get` does not check them again.
#[derive(Clone, Debug, Default)]
pub struct StrTermCache {
    term_cache: TermCache,
}

impl StrTermCache {
    /// Decodes all of the terms of `dictionary`, in one pass over the dictionary. The index of a
    /// term is its term ordinal.
    ///
    /// Returns an `InvalidData` error if a term is not valid UTF-8.
    pub fn from_dictionary<TSSTable: SSTable>(
        dictionary: &Dictionary<TSSTable>,
    ) -> io::Result<StrTermCache> {
        let term_cache = TermCache::from_dictionary(dictionary)?;
        for idx in 0..term_cache.num_terms() {
            if std::str::from_utf8(term_cache.get(idx)).is_err() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("term {idx} of the dictionary is not valid UTF-8"),
                ));
            }
        }
        Ok(StrTermCache { term_cache })
    }

    /// Returns the number of terms.
    pub fn num_terms(&self) -> usize {
        self.term_cache.num_terms()
    }

    /// Returns the number of bytes of the terms.
    pub fn num_bytes(&self) -> usize {
        self.term_cache.num_bytes()
    }

    /// Appends `term` and returns its index.
    pub fn push(&mut self, term: &str) -> usize {
        self.term_cache.push(term.as_bytes())
    }

    /// Returns the term of index `idx`.
    ///
    /// Panics if `idx >= self.num_terms()`.
    #[inline]
    pub fn get(&self, idx: usize) -> &str {
        let term_bytes: &[u8] = self.term_cache.get(idx);
        // SAFETY: every term of `term_cache` is valid UTF-8 (see the invariant of `StrTermCache`).
        unsafe { std::str::from_utf8_unchecked(term_bytes) }
    }

    /// Removes all of the terms. Keeps the allocated memory.
    pub fn clear(&mut self) {
        self.term_cache.clear();
    }
}

#[cfg(test)]
mod tests {
    use common::file_slice::FileSlice;
    use sstable::VoidSSTable;

    use super::*;

    fn build_dictionary(sorted_terms: &[&str]) -> Dictionary<VoidSSTable> {
        let mut builder = Dictionary::<VoidSSTable>::builder(Vec::new()).unwrap();
        for term in sorted_terms {
            builder.insert(term.as_bytes(), &()).unwrap();
        }
        let dictionary_bytes: Vec<u8> = builder.finish().unwrap();
        Dictionary::open(FileSlice::from(dictionary_bytes)).unwrap()
    }

    #[test]
    fn test_term_cache_from_dictionary() {
        let terms: Vec<String> = (0..10_000).map(|i| format!("term{i:05}")).collect();
        let term_refs: Vec<&str> = terms.iter().map(String::as_str).collect();
        let dictionary = build_dictionary(&term_refs);
        let term_cache = TermCache::from_dictionary(&dictionary).unwrap();
        assert_eq!(term_cache.num_terms(), terms.len());
        for (term_ord, term) in terms.iter().enumerate() {
            assert_eq!(term_cache.get(term_ord), term.as_bytes());
        }
    }

    #[test]
    fn test_term_cache_from_empty_dictionary() {
        let dictionary = build_dictionary(&[]);
        let term_cache = TermCache::from_dictionary(&dictionary).unwrap();
        assert_eq!(term_cache.num_terms(), 0);
        assert_eq!(term_cache.num_bytes(), 0);
    }

    #[test]
    fn test_term_cache_push_get_clear() {
        let mut term_cache = TermCache::default();
        assert_eq!(term_cache.push(b"abc"), 0);
        assert_eq!(term_cache.push(b""), 1);
        assert_eq!(term_cache.push(b"de"), 2);
        assert_eq!(term_cache.num_terms(), 3);
        assert_eq!(term_cache.num_bytes(), 5);
        assert_eq!(term_cache.get(0), b"abc");
        assert_eq!(term_cache.get(1), b"");
        assert_eq!(term_cache.get(2), b"de");
        term_cache.clear();
        assert_eq!(term_cache.num_terms(), 0);
        assert_eq!(term_cache.num_bytes(), 0);
        assert_eq!(term_cache.push(b"x"), 0);
        assert_eq!(term_cache.get(0), b"x");
    }

    #[test]
    fn test_str_term_cache_from_dictionary() {
        let dictionary = build_dictionary(&["", "abc", "\u{e9}t\u{e9}"]);
        let str_term_cache = StrTermCache::from_dictionary(&dictionary).unwrap();
        assert_eq!(str_term_cache.num_terms(), 3);
        assert_eq!(str_term_cache.get(0), "");
        assert_eq!(str_term_cache.get(1), "abc");
        assert_eq!(str_term_cache.get(2), "\u{e9}t\u{e9}");
    }

    #[test]
    fn test_str_term_cache_from_dictionary_invalid_utf8() {
        let mut builder = Dictionary::<VoidSSTable>::builder(Vec::new()).unwrap();
        builder.insert(b"ok", &()).unwrap();
        builder.insert([0xff, 0xfe], &()).unwrap();
        let dictionary_bytes: Vec<u8> = builder.finish().unwrap();
        let dictionary =
            Dictionary::<VoidSSTable>::open(FileSlice::from(dictionary_bytes)).unwrap();
        let error = StrTermCache::from_dictionary(&dictionary).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn test_str_term_cache_push_get_clear() {
        let mut str_term_cache = StrTermCache::default();
        assert_eq!(str_term_cache.push("abc"), 0);
        assert_eq!(str_term_cache.push("d\u{e9}"), 1);
        assert_eq!(str_term_cache.num_bytes(), 6);
        assert_eq!(str_term_cache.get(1), "d\u{e9}");
        str_term_cache.clear();
        assert_eq!(str_term_cache.num_terms(), 0);
    }
}
