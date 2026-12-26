use rustc_hash::FxHashSet;

use super::{Token, TokenFilter, TokenStream, Tokenizer};

/// Keeps only the first occurrence of each token text at a given position.
///
/// For example, the bigrams of `banana` are `ba`, `an`, `na`, `an`, `na`.
/// [`NgramTokenizer`](super::NgramTokenizer) emits them all at position zero,
/// so this filter keeps `ba`, `an`, `na` with their original offsets.
#[derive(Clone)]
pub struct RemoveDuplicatesFilter;

impl TokenFilter for RemoveDuplicatesFilter {
    type Tokenizer<T: Tokenizer> = RemoveDuplicatesFilterWrapper<T>;

    fn transform<T: Tokenizer>(self, tokenizer: T) -> Self::Tokenizer<T> {
        RemoveDuplicatesFilterWrapper(tokenizer)
    }
}

#[derive(Clone)]
pub struct RemoveDuplicatesFilterWrapper<T>(T);

impl<T: Tokenizer> Tokenizer for RemoveDuplicatesFilterWrapper<T> {
    type TokenStream<'a> = RemoveDuplicatesFilterStream<T::TokenStream<'a>>;

    fn token_stream<'a>(&'a mut self, text: &'a str) -> Self::TokenStream<'a> {
        RemoveDuplicatesFilterStream {
            tail: self.0.token_stream(text),
            position: 0,
            seen: FxHashSet::default(),
        }
    }
}

pub struct RemoveDuplicatesFilterStream<T> {
    tail: T,
    position: usize,
    seen: FxHashSet<String>,
}

impl<T: TokenStream> TokenStream for RemoveDuplicatesFilterStream<T> {
    fn advance(&mut self) -> bool {
        while self.tail.advance() {
            let token = self.tail.token();
            if token.position != self.position {
                self.position = token.position;
                self.seen.clear();
            }
            if self.seen.insert(token.text.clone()) {
                return true;
            }
        }
        false
    }

    fn token(&self) -> &Token {
        self.tail.token()
    }

    fn token_mut(&mut self) -> &mut Token {
        self.tail.token_mut()
    }
}

#[cfg(test)]
mod tests {
    use crate::tokenizer::tests::assert_token;
    use crate::tokenizer::{NgramTokenizer, RemoveDuplicatesFilter, SimpleTokenizer, TextAnalyzer};

    #[test]
    fn test_remove_duplicates_at_same_position() {
        let tokenizer = NgramTokenizer::all_ngrams(2, 2).unwrap();
        let mut analyzer = TextAnalyzer::builder(tokenizer)
            .filter(RemoveDuplicatesFilter)
            .build();
        let mut stream = analyzer.token_stream("banana");
        assert_token(stream.next().unwrap(), 0, "ba", 0, 2);
        assert_token(stream.next().unwrap(), 0, "an", 1, 3);
        assert_token(stream.next().unwrap(), 0, "na", 2, 4);
        assert!(stream.next().is_none());
    }

    #[test]
    fn test_keep_repeated_text_at_different_positions() {
        let mut analyzer = TextAnalyzer::builder(SimpleTokenizer::default())
            .filter(RemoveDuplicatesFilter)
            .build();
        let mut stream = analyzer.token_stream("go go");
        assert_token(stream.next().unwrap(), 0, "go", 0, 2);
        assert_token(stream.next().unwrap(), 1, "go", 3, 5);
        assert!(stream.next().is_none());
    }
}
