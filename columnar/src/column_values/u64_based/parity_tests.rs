//! Byte-parity tests: the block-wise serializer must write exactly the bytes of the scalar
//! per-value serializer it replaced (kept verbatim in `scalar_reference`).
//!
//! Covered: empty, single value, all-equal, gcd > 1, ranges at `u64::MAX`, linear and random
//! data, lengths around the 512-value blockwise-linear block and the 1024-value iterable block;
//! every codec set; the `u64`, `i64`, `f64`, `bool`, `DateTime` and `u32` mappings; sources
//! with the default per-value `try_for_each_block`, with arbitrary block splits, and slices;
//! the per-codec entry points; and whole columnars (optional and multivalued columns, row
//! remapping) through `ColumnarWriter::serialize` and `merge_columnar` (stacked and shuffled).

use std::io;
use std::sync::Arc;

use common::DateTime;
use proptest::prelude::*;

use super::scalar_reference::{ScalarReferenceGuard, serialize_u64_based_column_values_scalar};
use super::*;
use crate::column_values::VecColumn;
use crate::iterable::Iterable;
use crate::{
    ColumnarReader, ColumnarWriter, MergeRowOrder, RowAddr, RowId, ShuffleMergeOrder,
    StackMergeOrder, merge_columnar,
};

/// Hands out its values only through `boxed_iter`: exercises the default block method.
struct IterOnly<'a, T>(&'a [T]);

impl<T: Copy> Iterable<T> for IterOnly<'_, T> {
    fn boxed_iter(&self) -> Box<dyn Iterator<Item = T> + '_> {
        Box::new(self.0.iter().copied())
    }
}

/// Hands out its values in blocks split at arbitrary points (empty and oversized blocks too).
struct Split<'a, T> {
    vals: &'a [T],
    splits: &'a [usize],
}

impl<T: Copy> Iterable<T> for Split<'_, T> {
    fn boxed_iter(&self) -> Box<dyn Iterator<Item = T> + '_> {
        Box::new(self.vals.iter().copied())
    }

    fn try_for_each_block(&self, sink: &mut dyn FnMut(&[T]) -> io::Result<()>) -> io::Result<()>
    where T: Copy {
        let mut start = 0;
        for &split in self.splits {
            let end = split.clamp(start, self.vals.len());
            sink(&self.vals[start..end])?;
            start = end;
        }
        sink(&self.vals[start..])
    }
}

const CODEC_SETS: &[&[CodecType]] = &[
    &[CodecType::Bitpacked],
    &[CodecType::Linear],
    &[CodecType::BlockwiseLinear],
    &[CodecType::Bitpacked, CodecType::BlockwiseLinear],
    &[CodecType::BlockwiseLinear, CodecType::Bitpacked],
    &[CodecType::Bitpacked, CodecType::Linear],
    &[
        CodecType::Bitpacked,
        CodecType::Linear,
        CodecType::BlockwiseLinear,
    ],
    &[
        CodecType::BlockwiseLinear,
        CodecType::Linear,
        CodecType::Bitpacked,
    ],
];

fn len_strategy() -> impl Strategy<Value = usize> {
    prop_oneof![
        3 => 0usize..40,
        2 => 500usize..530,
        2 => 1015usize..1040,
        2 => 1530usize..1545,
        1 => 0usize..3100,
    ]
}

/// Column values, as u64, covering the shapes that change what the encoders do.
fn u64_vals_strategy() -> impl Strategy<Value = Vec<u64>> {
    let random = len_strategy().prop_flat_map(|len| prop::collection::vec(any::<u64>(), len));
    let all_equal = (any::<u64>(), len_strategy()).prop_map(|(val, len)| vec![val; len]);
    let gcd = (any::<u64>(), 2u64..1_000_000_000_000, len_strategy()).prop_flat_map(
        |(base, gcd, len)| {
            let max_multiple = (u64::MAX - base) / gcd;
            prop::collection::vec(0..=max_multiple.min(1 << 20), len)
                .prop_map(move |multiples| multiples.iter().map(|m| base + m * gcd).collect())
        },
    );
    let near_max = (0u64..1000, len_strategy())
        .prop_flat_map(|(width, len)| prop::collection::vec(u64::MAX - width..=u64::MAX, len));
    let extremes = len_strategy().prop_flat_map(|len| {
        prop::collection::vec(
            prop_oneof![Just(0u64), Just(u64::MAX), Just(1u64 << 63), Just(1u64)],
            len,
        )
    });
    let linear = (any::<u64>(), 0u64..1 << 34, 0u64..64, len_strategy()).prop_flat_map(
        |(start, slope, noise, len)| {
            prop::collection::vec(0..=noise, len).prop_map(move |noise| {
                noise
                    .iter()
                    .enumerate()
                    .map(|(i, n)| start.wrapping_add(slope.wrapping_mul(i as u64)) ^ n)
                    .collect()
            })
        },
    );
    let small_range =
        (any::<u64>(), 0u64..300, len_strategy()).prop_flat_map(|(base, width, len)| {
            let base = base.min(u64::MAX - width);
            prop::collection::vec(base..=base + width, len)
        });
    prop_oneof![
        Just(Vec::new()),
        any::<u64>().prop_map(|val| vec![val]),
        random,
        all_equal,
        gcd,
        near_max,
        extremes,
        linear,
        small_range,
    ]
}

fn splits_strategy() -> impl Strategy<Value = Vec<usize>> {
    prop::collection::vec(0usize..3200, 0..6).prop_map(|mut splits| {
        splits.sort_unstable();
        splits
    })
}

fn serialize_new<T: MonotonicallyMappableToU64>(
    vals: &dyn Iterable<T>,
    codecs: &[CodecType],
) -> io::Result<Vec<u8>> {
    let mut buffer = Vec::new();
    serialize_u64_based_column_values(vals, codecs, &mut buffer)?;
    Ok(buffer)
}

fn serialize_reference<T: MonotonicallyMappableToU64>(
    vals: &dyn Iterable<T>,
    codecs: &[CodecType],
) -> io::Result<Vec<u8>> {
    let mut buffer = Vec::new();
    serialize_u64_based_column_values_scalar(vals, codecs, &mut buffer)?;
    Ok(buffer)
}

fn same_outcome(new: io::Result<Vec<u8>>, reference: io::Result<Vec<u8>>) -> Result<(), String> {
    match (new, reference) {
        (Ok(new), Ok(reference)) if new == reference => Ok(()),
        (Ok(new), Ok(reference)) => Err(format!(
            "bytes differ: new {} bytes, reference {} bytes, first difference at {:?}",
            new.len(),
            reference.len(),
            new.iter().zip(&reference).position(|(a, b)| a != b)
        )),
        (Err(new), Err(reference)) if new.kind() == reference.kind() => Ok(()),
        (new, reference) => Err(format!(
            "outcomes differ: new {:?}, reference {:?}",
            new.map(|b| b.len()),
            reference.map(|b| b.len())
        )),
    }
}

/// Checks every source shape of `vals` against the reference, for one codec set.
fn check_all_sources<T: MonotonicallyMappableToU64>(
    vals: &[T],
    codecs: &[CodecType],
    splits: &[usize],
) -> Result<(), String> {
    let reference = || serialize_reference(&vals, codecs);
    same_outcome(serialize_new(&vals, codecs), reference()).map_err(|e| format!("slice: {e}"))?;
    same_outcome(serialize_new(&IterOnly(vals), codecs), reference())
        .map_err(|e| format!("iter only: {e}"))?;
    same_outcome(serialize_new(&Split { vals, splits }, codecs), reference())
        .map_err(|e| format!("split {splits:?}: {e}"))?;
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(400))]

    #[test]
    fn test_parity_u64(
        vals in u64_vals_strategy(),
        codecs in prop::sample::select(CODEC_SETS),
        splits in splits_strategy(),
    ) {
        check_all_sources(&vals, codecs, &splits).map_err(TestCaseError::fail)?;
    }

    #[test]
    fn test_parity_mapped_types(
        vals in u64_vals_strategy(),
        codecs in prop::sample::select(CODEC_SETS),
        splits in splits_strategy(),
    ) {
        let i64s: Vec<i64> = vals.iter().map(|&v| i64::from_u64(v)).collect();
        check_all_sources(&i64s, codecs, &splits).map_err(|e| TestCaseError::fail(format!("i64: {e}")))?;
        let f64s: Vec<f64> = vals.iter().map(|&v| f64::from_u64(v)).collect();
        check_all_sources(&f64s, codecs, &splits).map_err(|e| TestCaseError::fail(format!("f64: {e}")))?;
        let dates: Vec<DateTime> = vals.iter().map(|&v| DateTime::from_u64(v)).collect();
        check_all_sources(&dates, codecs, &splits).map_err(|e| TestCaseError::fail(format!("date: {e}")))?;
        let bools: Vec<bool> = vals.iter().map(|&v| v % 3 == 0).collect();
        check_all_sources(&bools, codecs, &splits).map_err(|e| TestCaseError::fail(format!("bool: {e}")))?;
        let u32s: Vec<RowId> = vals.iter().map(|&v| v as RowId).collect();
        check_all_sources(&u32s, codecs, &splits).map_err(|e| TestCaseError::fail(format!("u32: {e}")))?;
        // The multivalued index's start offsets come from an `Arc<dyn ColumnValues<RowId>>`.
        let column: Arc<dyn ColumnValues<RowId>> = Arc::new(VecColumn::from(u32s.clone()));
        same_outcome(serialize_new(&column, codecs), serialize_reference(&column, codecs))
            .map_err(|e| TestCaseError::fail(format!("Arc<dyn ColumnValues<u32>>: {e}")))?;
    }

    /// The per-codec entry points: estimators fed by `collect_block` (any split) must reach the
    /// same state as when fed by `collect`, and `serialize`, `serialize_blocks` and
    /// `BlockwiseLinearCodec::serialize` must all write the reference bytes.
    #[test]
    fn test_parity_codec_entry_points(
        vals in u64_vals_strategy(),
        splits in splits_strategy(),
    ) {
        let mut stats_per_value = StatsCollector::default();
        let mut stats_per_block = StatsCollector::default();
        for &val in &vals {
            stats_per_value.collect(val);
        }
        Split { vals: &vals, splits: &splits }
            .try_for_each_block(&mut |block| {
                stats_per_block.collect_block(block);
                Ok(())
            })
            .unwrap();
        let stats = stats_per_value.stats();
        prop_assert_eq!(stats_per_block.stats(), stats.clone());

        for codec in ALL_U64_CODEC_TYPES {
            let mut per_value = codec.estimator();
            let mut per_block = codec.estimator();
            for &val in &vals {
                per_value.collect(val);
            }
            Split { vals: &vals, splits: &splits }
                .try_for_each_block(&mut |block| {
                    per_block.collect_block(block);
                    Ok(())
                })
                .unwrap();
            per_value.finalize();
            per_block.finalize();
            let estimate = per_value.estimate(&stats);
            prop_assert_eq!(per_block.estimate(&stats), estimate);
            if estimate.is_none() {
                continue;
            }
            let mut via_iter = Vec::new();
            per_block.serialize(&stats, &mut vals.iter().copied(), &mut via_iter).unwrap();
            let mut via_blocks = Vec::new();
            per_block
                .serialize_blocks(&stats, &Split { vals: &vals, splits: &splits }, &mut via_blocks)
                .unwrap();
            let reference = serialize_reference(&&vals[..], &[codec]).unwrap();
            prop_assert_eq!(reference[0], codec.to_code());
            prop_assert!(via_iter == reference[1..], "{:?}: serialize differs", codec);
            prop_assert!(via_blocks == reference[1..], "{:?}: serialize_blocks differs", codec);
            if codec == CodecType::BlockwiseLinear {
                let mut direct = Vec::new();
                BlockwiseLinearCodec::serialize(&stats, vals.iter().copied(), &mut direct).unwrap();
                prop_assert!(direct == reference[1..], "BlockwiseLinearCodec::serialize differs");
            }
        }
    }
}

#[test]
fn test_parity_edge_cases() {
    let max = u64::MAX;
    let cases: Vec<Vec<u64>> = vec![
        vec![],
        vec![0],
        vec![max],
        vec![0, max],
        vec![max, 0, max],
        vec![max; 1025],
        vec![7; 512],
        vec![7; 513],
        (0..1024u64).map(|i| max - i * 3).collect(),
        (0..2049u64).map(|i| i * 1_000_000_000).collect(),
        (0..3000u64).map(|i| (i % 2) * max).collect(),
        (0..1500u64)
            .map(|i| i.wrapping_mul(0x9e37_79b9_7f4a_7c15))
            .collect(),
        (0..1500u64).rev().collect(),
    ];
    let splits: [&[usize]; 4] = [&[], &[0, 0, 1], &[511, 512, 513, 1023, 1024, 1025], &[2000]];
    for vals in &cases {
        for codecs in CODEC_SETS {
            for splits in splits {
                check_all_sources(vals, codecs, splits)
                    .unwrap_or_else(|e| panic!("len {}, {codecs:?}: {e}", vals.len()));
            }
        }
    }
}

// ---- Whole columnars: writer and merge paths. ----

#[derive(Debug, Clone, Copy)]
enum NumType {
    U64,
    I64,
    F64,
    Bool,
    Date,
}

#[derive(Debug, Clone)]
struct ColumnSpec {
    name: &'static str,
    ty: NumType,
    /// (row, value) pairs; rows may repeat (multivalued) or be missing (optional).
    vals: Vec<(RowId, u64)>,
}

#[derive(Debug, Clone)]
struct ColumnarSpec {
    num_rows: RowId,
    columns: Vec<ColumnSpec>,
}

fn columnar_spec_strategy() -> impl Strategy<Value = ColumnarSpec> {
    (1u32..700).prop_flat_map(|num_rows| {
        let column = (
            prop::sample::select(&["a", "b", "c"][..]),
            prop::sample::select(
                &[
                    NumType::U64,
                    NumType::I64,
                    NumType::F64,
                    NumType::Bool,
                    NumType::Date,
                ][..],
            ),
            // 0: full, 1: optional, 2: multivalued.
            0u8..3,
            u64_vals_strategy(),
        )
            .prop_map(move |(name, ty, cardinality, pool)| {
                let pool = if pool.is_empty() { vec![0] } else { pool };
                let mut vals = Vec::new();
                for row in 0..num_rows {
                    let val = |k: u32| pool[((row as usize) * 7 + k as usize) % pool.len()];
                    match cardinality {
                        0 => vals.push((row, val(0))),
                        1 if row % 3 != 1 => vals.push((row, val(0))),
                        2 => {
                            for k in 0..(row % 4) {
                                vals.push((row, val(k)));
                            }
                        }
                        _ => {}
                    }
                }
                ColumnSpec { name, ty, vals }
            });
        prop::collection::vec(column, 1..4)
            .prop_map(move |columns| ColumnarSpec { num_rows, columns })
    })
}

fn write_columnar(spec: &ColumnarSpec, old_to_new_row_ids: Option<&[RowId]>) -> Vec<u8> {
    let mut writer = ColumnarWriter::default();
    for column in &spec.columns {
        for &(row, val) in &column.vals {
            match column.ty {
                NumType::U64 => writer.record_numerical(row, column.name, val),
                NumType::I64 => writer.record_numerical(row, column.name, i64::from_u64(val)),
                NumType::F64 => {
                    // NaN is not a valid fast field value for the writer's coercion logic.
                    let f = f64::from_u64(val);
                    writer.record_numerical(row, column.name, if f.is_nan() { 0.5 } else { f })
                }
                NumType::Bool => writer.record_bool(row, column.name, val % 2 == 0),
                NumType::Date => writer.record_datetime(row, column.name, DateTime::from_u64(val)),
            }
        }
    }
    let mut buffer = Vec::new();
    writer
        .serialize(spec.num_rows, old_to_new_row_ids, &mut buffer)
        .unwrap();
    buffer
}

fn merge(readers: &[ColumnarReader], order: impl Fn() -> MergeRowOrder) -> Vec<u8> {
    let refs: Vec<&ColumnarReader> = readers.iter().collect();
    let mut out = Vec::new();
    merge_columnar(&refs, &[], order(), &mut out).unwrap();
    out
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn test_parity_columnar_writer(spec in columnar_spec_strategy(), reverse in any::<bool>()) {
        let new = write_columnar(&spec, None);
        let reference = {
            let _guard = ScalarReferenceGuard::new();
            write_columnar(&spec, None)
        };
        prop_assert!(new == reference, "ColumnarWriter::serialize differs");
        if reverse {
            // Row remapping (index sorting).
            let mapping: Vec<RowId> = (0..spec.num_rows).rev().collect();
            let new = write_columnar(&spec, Some(&mapping));
            let reference = {
                let _guard = ScalarReferenceGuard::new();
                write_columnar(&spec, Some(&mapping))
            };
            prop_assert!(new == reference, "ColumnarWriter::serialize with remapping differs");
        }
    }

    #[test]
    fn test_parity_merge(
        specs in prop::collection::vec(columnar_spec_strategy(), 1..4),
        shuffle_seed in any::<u64>(),
    ) {
        let readers: Vec<ColumnarReader> = specs
            .iter()
            .map(|spec| ColumnarReader::open(write_columnar(spec, None)).unwrap())
            .collect();

        let stack = || {
            let refs: Vec<&ColumnarReader> = readers.iter().collect();
            MergeRowOrder::Stack(StackMergeOrder::stack(&refs))
        };
        let new = merge(&readers, stack);
        let reference = {
            let _guard = ScalarReferenceGuard::new();
            merge(&readers, stack)
        };
        prop_assert!(new == reference, "stacked merge differs");

        // Shuffled: drop some rows and interleave the segments in runs of pseudo-random length.
        let num_rows: Vec<RowId> = specs.iter().map(|spec| spec.num_rows).collect();
        let mut next: Vec<RowId> = vec![0; specs.len()];
        let mut state = shuffle_seed | 1;
        let mut rand = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut new_to_old = Vec::new();
        while next.iter().zip(&num_rows).any(|(n, total)| n < total) {
            let segment_ord = (rand() % specs.len() as u64) as usize;
            for _ in 0..1 + rand() % 40 {
                if next[segment_ord] == num_rows[segment_ord] {
                    break;
                }
                let row_id = next[segment_ord];
                next[segment_ord] += 1;
                if rand() % 5 != 0 {
                    new_to_old.push(RowAddr { segment_ord: segment_ord as u32, row_id });
                }
            }
        }
        let shuffled = || {
            MergeRowOrder::Shuffled(ShuffleMergeOrder::for_test(&num_rows, new_to_old.clone()))
        };
        let new = merge(&readers, shuffled);
        let reference = {
            let _guard = ScalarReferenceGuard::new();
            merge(&readers, shuffled)
        };
        prop_assert!(new == reference, "shuffled merge differs");
    }
}
