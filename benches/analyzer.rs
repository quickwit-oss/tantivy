use criterion::{criterion_group, criterion_main, Criterion};
use tantivy::tokenizer::{
    LowerCaser, RemoveLongFilter, SimpleTokenizer, TextAnalyzer, TokenStream, Tokenizer,
    TokenizerManager,
};

const ALICE_TXT: &str = include_str!("alice.txt");

/// Mostly non-ASCII text (French with accents, Russian, Japanese), to watch the
/// char-based path of `SimpleTokenizer`.
fn non_ascii_text() -> String {
    const SENTENCES: &[&str] = &[
        "Le cœur a ses raisons que la raison ne connaît point; été, déjà, où ça? ",
        "Москва — столица России, крупнейший по численности населения город страны. ",
        "東京都は日本の首都であり、人口は約1400万人です。",
        "Grüße aus München: Straße, Äpfel, Öl und Übermut. ",
    ];
    let mut text = String::new();
    while text.len() < ALICE_TXT.len() {
        for sentence in SENTENCES {
            text.push_str(sentence);
        }
    }
    text
}

fn count_tokens<T: Tokenizer>(tokenizer: &mut T, text: &str) -> usize {
    let mut token_count = 0;
    let mut token_stream = tokenizer.token_stream(text);
    while token_stream.advance() {
        token_count += 1;
    }
    token_count
}

pub fn criterion_benchmark(c: &mut Criterion) {
    let tokenizer_manager = TokenizerManager::default();
    let mut tokenizer = tokenizer_manager.get("default").unwrap();
    c.bench_function("default-tokenize-alice", |b| {
        b.iter(|| {
            let mut word_count = 0;
            let mut token_stream = tokenizer.token_stream(ALICE_TXT);
            while token_stream.advance() {
                word_count += 1;
            }
            assert_eq!(word_count, 30_731);
        })
    });
    let mut dynamic_analyzer = TextAnalyzer::builder(SimpleTokenizer::default())
        .dynamic()
        .filter_dynamic(RemoveLongFilter::limit(40))
        .filter_dynamic(LowerCaser)
        .build();
    c.bench_function("dynamic-tokenize-alice", |b| {
        b.iter(|| {
            let mut word_count = 0;
            let mut token_stream = dynamic_analyzer.token_stream(ALICE_TXT);
            while token_stream.advance() {
                word_count += 1;
            }
            assert_eq!(word_count, 30_731);
        })
    });
    let mut simple_tokenizer = SimpleTokenizer::default();
    c.bench_function("simple-tokenize-alice", |b| {
        b.iter(|| {
            assert_eq!(count_tokens(&mut simple_tokenizer, ALICE_TXT), 30_731);
        })
    });
    let non_ascii = non_ascii_text();
    let expected = count_tokens(&mut simple_tokenizer, &non_ascii);
    c.bench_function("simple-tokenize-non-ascii", |b| {
        b.iter(|| {
            assert_eq!(count_tokens(&mut simple_tokenizer, &non_ascii), expected);
        })
    });
}

criterion_group! {
    name = benches;
    config = Criterion::default().sample_size(200);
    targets = criterion_benchmark
}
criterion_main!(benches);
