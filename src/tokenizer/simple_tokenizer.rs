use std::str::CharIndices;

use super::{Token, TokenStream, Tokenizer};

/// Tokenize the text by splitting on whitespaces and punctuation.
#[derive(Clone, Default)]
pub struct SimpleTokenizer {
    token: Token,
}

/// TokenStream produced by the `SimpleTokenizer`.
pub struct SimpleTokenStream<'a> {
    text: &'a str,
    chars: CharIndices<'a>,
    token: &'a mut Token,
}

impl Tokenizer for SimpleTokenizer {
    type TokenStream<'a> = SimpleTokenStream<'a>;
    fn token_stream<'a>(&'a mut self, text: &'a str) -> SimpleTokenStream<'a> {
        self.token.reset();
        SimpleTokenStream {
            text,
            chars: text.char_indices(),
            token: &mut self.token,
        }
    }
}

impl SimpleTokenStream<'_> {
    // search for the end of the current token.
    fn search_token_end(&mut self) -> usize {
        (&mut self.chars)
            .filter(|(_, c)| !alnum_cache::is_alphanumeric(*c))
            .map(|(offset, _)| offset)
            .next()
            .unwrap_or(self.text.len())
    }
}

impl TokenStream for SimpleTokenStream<'_> {
    fn advance(&mut self) -> bool {
        self.token.text.clear();
        self.token.position = self.token.position.wrapping_add(1);
        while let Some((offset_from, c)) = self.chars.next() {
            if alnum_cache::is_alphanumeric(c) {
                let offset_to = self.search_token_end();
                self.token.offset_from = offset_from;
                self.token.offset_to = offset_to;
                self.token.text.push_str(&self.text[offset_from..offset_to]);
                return true;
            }
        }
        false
    }

    fn token(&self) -> &Token {
        self.token
    }

    fn token_mut(&mut self) -> &mut Token {
        self.token
    }
}

/// `char::is_alphanumeric`, memoized for the Basic Multilingual Plane.
///
/// `char::is_alphanumeric` searches two Unicode tables; for common punctuation such as
/// `’` or `—` that costs tens of nanoseconds per char, more than the rest of the
/// tokenizer per token. This cache stores the answer as one bit per code point
/// U+0000..=U+FFFF (8 KiB), filled lazily 64 code points at a time *by calling
/// `char::is_alphanumeric`*, so it returns exactly what the standard library linked into
/// this binary returns. Chars above U+FFFF call `char::is_alphanumeric` directly.
///
/// Concurrency: filling is idempotent (a pure function of the chunk), so two threads
/// filling the same chunk store the same value. A chunk's bits are stored before its
/// `FILLED` flag is set with `Release`; a reader that sees the flag with `Acquire` sees
/// the bits.
mod alnum_cache {
    use std::sync::atomic::{AtomicU64, Ordering};

    const CHUNKS: usize = 0x1_0000 / 64;
    static BITS: [AtomicU64; CHUNKS] = [const { AtomicU64::new(0) }; CHUNKS];
    static FILLED: [AtomicU64; CHUNKS / 64] = [const { AtomicU64::new(0) }; CHUNKS / 64];

    #[inline]
    pub(super) fn is_alphanumeric(c: char) -> bool {
        let code = c as u32;
        if code >= 0x1_0000 {
            return c.is_alphanumeric();
        }
        let chunk = (code / 64) as usize;
        let filled = (FILLED[chunk / 64].load(Ordering::Acquire) >> (chunk % 64)) & 1 != 0;
        let bits = if filled {
            BITS[chunk].load(Ordering::Relaxed)
        } else {
            fill(chunk)
        };
        (bits >> (code % 64)) & 1 != 0
    }

    #[cold]
    #[inline(never)]
    fn fill(chunk: usize) -> u64 {
        let mut bits = 0u64;
        for i in 0..64u32 {
            // Surrogates (U+D800..=U+DFFF) are not chars; they are never looked up.
            if char::from_u32(chunk as u32 * 64 + i).is_some_and(char::is_alphanumeric) {
                bits |= 1 << i;
            }
        }
        BITS[chunk].store(bits, Ordering::Relaxed);
        FILLED[chunk / 64].fetch_or(1 << (chunk % 64), Ordering::Release);
        bits
    }
}

#[cfg(test)]
mod tests {
    use std::str::CharIndices;

    use proptest::prelude::*;

    use super::alnum_cache;
    use crate::tokenizer::tests::assert_token;
    use crate::tokenizer::{SimpleTokenizer, TextAnalyzer, Token, TokenStream, Tokenizer};

    #[test]
    fn test_simple_tokenizer() {
        let tokens = token_stream_helper("Hello, happy tax payer!");
        assert_eq!(tokens.len(), 4);
        assert_token(&tokens[0], 0, "Hello", 0, 5);
        assert_token(&tokens[1], 1, "happy", 7, 12);
        assert_token(&tokens[2], 2, "tax", 13, 16);
        assert_token(&tokens[3], 3, "payer", 17, 22);
    }

    fn token_stream_helper(text: &str) -> Vec<Token> {
        let mut a = TextAnalyzer::from(SimpleTokenizer::default());
        let mut token_stream = a.token_stream(text);
        let mut tokens: Vec<Token> = vec![];
        let mut add_token = |token: &Token| {
            tokens.push(token.clone());
        };
        token_stream.process(&mut add_token);
        tokens
    }

    /// The char-based implementation calling `char::is_alphanumeric` directly, as this
    /// file had it before the `alnum_cache` memo, kept verbatim as the reference.
    struct ReferenceTokenStream<'a> {
        text: &'a str,
        chars: CharIndices<'a>,
        token: Token,
    }

    impl<'a> ReferenceTokenStream<'a> {
        fn new(text: &'a str) -> Self {
            let mut token = Token::default();
            token.reset();
            ReferenceTokenStream {
                text,
                chars: text.char_indices(),
                token,
            }
        }

        fn search_token_end(&mut self) -> usize {
            (&mut self.chars)
                .filter(|(_, c)| !c.is_alphanumeric())
                .map(|(offset, _)| offset)
                .next()
                .unwrap_or(self.text.len())
        }

        fn advance(&mut self) -> bool {
            self.token.text.clear();
            self.token.position = self.token.position.wrapping_add(1);
            while let Some((offset_from, c)) = self.chars.next() {
                if c.is_alphanumeric() {
                    let offset_to = self.search_token_end();
                    self.token.offset_from = offset_from;
                    self.token.offset_to = offset_to;
                    self.token.text.push_str(&self.text[offset_from..offset_to]);
                    return true;
                }
            }
            false
        }
    }

    /// Every `advance` result and the full token state after it, including two calls
    /// past the end (the position keeps counting there).
    fn trace_new(text: &str) -> Vec<(bool, Token)> {
        let mut tokenizer = SimpleTokenizer::default();
        let mut stream = tokenizer.token_stream(text);
        let mut trace = vec![(true, stream.token().clone())];
        let mut past_end = 0;
        while past_end < 2 {
            // A text of n bytes has at most n tokens; fail instead of looping forever.
            assert!(trace.len() <= text.len() + 3, "no progress on {text:?}");
            let advanced = stream.advance();
            trace.push((advanced, stream.token().clone()));
            past_end += usize::from(!advanced);
        }
        trace
    }

    fn trace_reference(text: &str) -> Vec<(bool, Token)> {
        let mut stream = ReferenceTokenStream::new(text);
        let mut trace = vec![(true, stream.token.clone())];
        let mut past_end = 0;
        while past_end < 2 {
            // A text of n bytes has at most n tokens; fail instead of looping forever.
            assert!(trace.len() <= text.len() + 3, "no progress on {text:?}");
            let advanced = stream.advance();
            trace.push((advanced, stream.token.clone()));
            past_end += usize::from(!advanced);
        }
        trace
    }

    fn assert_same_as_reference(text: &str) {
        assert_eq!(trace_new(text), trace_reference(text), "text: {text:?}");
    }

    /// Reusing one tokenizer across texts must not leak state between streams.
    #[test]
    fn test_reused_tokenizer_matches_reference() {
        let mut tokenizer = SimpleTokenizer::default();
        for text in ["héllo wörld 42", "", "a", "...", "x y z"] {
            let mut stream = tokenizer.token_stream(text);
            let mut reference = ReferenceTokenStream::new(text);
            loop {
                let advanced = stream.advance();
                assert_eq!(advanced, reference.advance());
                assert_eq!(stream.token(), &reference.token);
                if !advanced {
                    break;
                }
            }
        }
    }

    #[test]
    fn test_edge_cases_match_reference() {
        let long_word = "a".repeat(1000);
        let long_gap = format!("{}x{}", " ".repeat(77), "-".repeat(33));
        for text in [
            "",
            "a",
            " ",
            "é",
            "\u{a0}",
            "aé",
            "éa",
            "a\u{a0}b",
            "a—b",
            "ab, cd",
            "0123456789abcdefABCDEF",
            "x².y³ ½ Ⅻ",
            "١٢٣ hello ٤٥٦",
            "東京都は日本の首都",
            "Москва — столица",
            "e\u{301}cole",
            "\u{0}a\u{7f}b\u{80}c",
            "a\u{1F600}b",
            "@[`{/:",
            "AZaz09",
            long_word.as_str(),
            long_gap.as_str(),
        ] {
            assert_same_as_reference(text);
        }
    }

    #[test]
    fn test_alnum_cache_matches_std_for_every_char() {
        // Run twice: the first pass fills the cache, the second reads it.
        for _ in 0..2 {
            for c in (0..=0x10FFFFu32).filter_map(char::from_u32) {
                assert_eq!(
                    alnum_cache::is_alphanumeric(c),
                    c.is_alphanumeric(),
                    "{c:?}"
                );
            }
        }
    }

    #[test]
    fn test_alnum_cache_concurrent_fill() {
        let threads: Vec<_> = (0..4)
            .map(|t| {
                std::thread::spawn(move || {
                    // Different threads walk the planes in different orders.
                    for code in (0..0x1_0000u32).map(|i| (i * 7919 + t * 4099) % 0x1_0000) {
                        if let Some(c) = char::from_u32(code) {
                            assert_eq!(alnum_cache::is_alphanumeric(c), c.is_alphanumeric());
                        }
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
    }

    /// Every char up to U+FFFF and a sample above, alone and between ASCII letters.
    #[test]
    fn test_every_char_matches_reference() {
        let chars = (0..=0xFFFFu32)
            .chain((0x10000..=0x10FFFF).step_by(97))
            .filter_map(char::from_u32);
        for c in chars {
            assert_same_as_reference(&format!("{c}"));
            assert_same_as_reference(&format!("ab{c}cd {c}"));
        }
    }

    /// Chars that exercise each class: ASCII alnum, ASCII separators, non-ASCII alnum
    /// (letters, digits, other numerics), non-ASCII separators, and multi-byte widths.
    fn mixed_char() -> impl Strategy<Value = char> {
        prop_oneof![
            8 => prop::char::range('a', 'z'),
            2 => prop::char::range('A', 'Z'),
            2 => prop::char::range('0', '9'),
            4 => prop::sample::select(vec![' ', ' ', ',', '.', '-', '\n', '\t', '\'', '_', '\0', '\u{7f}', '@', '[', '`', '{']),
            2 => prop::sample::select(vec!['é', 'ß', 'Ж', 'ω', '東', '١', '²', 'Ⅻ', '\u{10400}']),
            1 => prop::sample::select(vec!['\u{a0}', '—', '€', '\u{301}', '\u{1F600}', '\u{3000}']),
            1 => any::<char>(),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(2000))]

        #[test]
        fn proptest_mixed_text_matches_reference(
            chars in prop::collection::vec(mixed_char(), 0..300)
        ) {
            let text: String = chars.into_iter().collect();
            prop_assert_eq!(trace_new(&text), trace_reference(&text));
        }

        #[test]
        fn proptest_ascii_text_matches_reference(text in "[\\x00-\\x7f]{0,100}") {
            prop_assert_eq!(trace_new(&text), trace_reference(&text));
        }

        #[test]
        fn proptest_any_string_matches_reference(text in any::<String>()) {
            prop_assert_eq!(trace_new(&text), trace_reference(&text));
        }

        /// Longer texts, with long tokens and gaps.
        #[test]
        fn proptest_long_text_matches_reference(
            runs in prop::collection::vec((mixed_char(), 1usize..80), 0..20)
        ) {
            let text: String = runs.into_iter().flat_map(|(c, n)| std::iter::repeat_n(c, n)).collect();
            prop_assert_eq!(trace_new(&text), trace_reference(&text));
        }
    }
}
