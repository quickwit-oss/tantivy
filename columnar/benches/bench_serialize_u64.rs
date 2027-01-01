//! Serialization of u64 column values, on the write path (values already in memory) and on
//! the merge path (values read back from the columns being merged).
//!
//! Uses only the public API, so the same file measures any revision of the crate.

use binggan::{BenchRunner, InputGroup, black_box};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tantivy_columnar::column_values::{CodecType, serialize_u64_based_column_values};
use tantivy_columnar::{
    ColumnarReader, ColumnarWriter, MergeRowOrder, RowAddr, ShuffleMergeOrder, StackMergeOrder,
    merge_columnar,
};

const NUM_VALUES: usize = 1_000_000;

fn datasets() -> Vec<(String, Vec<u64>)> {
    let mut rng = StdRng::seed_from_u64(7);
    let random: Vec<u64> = (0..NUM_VALUES).map(|_| rng.random::<u64>()).collect();
    let small_range: Vec<u64> = (0..NUM_VALUES)
        .map(|_| 1_000 + rng.random_range(0..1_000u64))
        .collect();
    // Timestamps in seconds, stored in nanoseconds: gcd 10^9 > 1 for the whole column.
    let timestamps_gcd: Vec<u64> = (0..NUM_VALUES as u64)
        .map(|i| (1_700_000_000 + i * 3 + rng.random_range(0..3u64)) * 1_000_000_000)
        .collect();
    let monotonic: Vec<u64> = (0..NUM_VALUES as u64)
        .map(|i| i * 10 + rng.random_range(0..10u64))
        .collect();
    vec![
        ("random_u64".to_string(), random),
        ("small_range".to_string(), small_range),
        ("timestamps_gcd".to_string(), timestamps_gcd),
        ("monotonic".to_string(), monotonic),
    ]
}

fn columnar_with_values(vals: &[u64], signed: bool) -> ColumnarReader {
    let mut writer = ColumnarWriter::default();
    for (row, &val) in vals.iter().enumerate() {
        if signed {
            writer.record_numerical(row as u32, "f", (val as i64) >> 1);
        } else {
            writer.record_numerical(row as u32, "f", val);
        }
    }
    let mut out = Vec::new();
    writer.serialize(vals.len() as u32, None, &mut out).unwrap();
    ColumnarReader::open(out).unwrap()
}

fn bench_write_path() {
    // The codec sets used by tantivy: `serialize_column_mappable_to_u64` (columns) and the
    // generated tie-breaker / multivalued index (all three codecs).
    let codec_sets: [(&str, &[CodecType]); 2] = [
        (
            "bitpacked+blockwise",
            &[CodecType::Bitpacked, CodecType::BlockwiseLinear],
        ),
        (
            "all_codecs",
            &[
                CodecType::Bitpacked,
                CodecType::Linear,
                CodecType::BlockwiseLinear,
            ],
        ),
    ];
    let mut inputs = Vec::new();
    for (data_name, data) in datasets() {
        for (codecs_name, codecs) in codec_sets {
            inputs.push((format!("{data_name}/{codecs_name}"), (codecs, data.clone())));
        }
    }
    let mut group: InputGroup<(&[CodecType], Vec<u64>)> = InputGroup::new_with_inputs(inputs);
    group.set_name("serialize_u64_based_column_values (1M values)");
    group.register("serialize", |(codecs, data)| {
        let mut buffer = Vec::new();
        serialize_u64_based_column_values(&data.as_slice(), codecs, &mut buffer).unwrap();
        black_box(buffer.len());
    });
    group.run();
}

fn bench_merge_path() {
    let mut rng = StdRng::seed_from_u64(11);
    let half = NUM_VALUES / 2;
    let a: Vec<u64> = (0..half).map(|_| rng.random_range(0..1u64 << 40)).collect();
    let b: Vec<u64> = (0..half).map(|_| rng.random_range(0..1u64 << 40)).collect();
    // Shuffled order: interleave the two segments in runs of random length (1..64).
    let mut new_to_old = Vec::with_capacity(NUM_VALUES);
    let (mut ia, mut ib) = (0u32, 0u32);
    while (ia as usize) < half || (ib as usize) < half {
        let run = rng.random_range(1..64u32);
        let from_a = rng.random::<bool>();
        for _ in 0..run {
            if from_a && (ia as usize) < half {
                new_to_old.push(RowAddr {
                    segment_ord: 0,
                    row_id: ia,
                });
                ia += 1;
            } else if (ib as usize) < half {
                new_to_old.push(RowAddr {
                    segment_ord: 1,
                    row_id: ib,
                });
                ib += 1;
            }
        }
    }
    let shuffle = ShuffleMergeOrder::for_test(&[half as u32, half as u32], new_to_old);

    let mut runner = BenchRunner::new();
    let mut group = runner.new_group();
    group.set_name("merge_columnar, one dense numerical column (2 x 500k rows)");
    for signed in [false, true] {
        let readers = vec![
            columnar_with_values(&a, signed),
            columnar_with_values(&b, signed),
        ];
        let ty = if signed { "i64" } else { "u64" };
        let readers_stack = readers.clone();
        group.register(format!("stack/{ty}"), move |_| {
            let refs = readers_stack.iter().collect::<Vec<_>>();
            let order: MergeRowOrder = StackMergeOrder::stack(&refs[..]).into();
            let mut out = Vec::new();
            merge_columnar(&refs, &[], order, &mut out).unwrap();
            Some(out.len() as u64)
        });
        let shuffle = ShuffleMergeOrder {
            new_row_id_to_old_row_id: shuffle.new_row_id_to_old_row_id.clone(),
            alive_bitsets: shuffle.alive_bitsets.clone(),
        };
        group.register(format!("shuffled/{ty}"), move |_| {
            let refs = readers.iter().collect::<Vec<_>>();
            let order = MergeRowOrder::Shuffled(ShuffleMergeOrder {
                new_row_id_to_old_row_id: shuffle.new_row_id_to_old_row_id.clone(),
                alive_bitsets: shuffle.alive_bitsets.clone(),
            });
            let mut out = Vec::new();
            merge_columnar(&refs, &[], order, &mut out).unwrap();
            Some(out.len() as u64)
        });
    }
    group.run();
}

fn main() {
    bench_write_path();
    bench_merge_path();
}
