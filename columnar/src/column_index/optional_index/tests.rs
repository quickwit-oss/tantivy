use proptest::prelude::*;
use proptest::{prop_oneof, proptest};

use super::*;
use crate::{ColumnIndex, ColumnarReader, ColumnarWriter, DynamicColumnHandle};

#[test]
fn test_optional_index_bug_2293() {
    // tests for panic in docid_range_to_rowids for docid == num_docs
    test_optional_index_with_num_docs(ELEMENTS_PER_BLOCK - 1);
    test_optional_index_with_num_docs(ELEMENTS_PER_BLOCK);
    test_optional_index_with_num_docs(ELEMENTS_PER_BLOCK + 1);
}
fn test_optional_index_with_num_docs(num_docs: u32) {
    let mut dataframe_writer = ColumnarWriter::default();
    dataframe_writer.record_numerical(100, "score", 80i64);
    let mut buffer: Vec<u8> = Vec::new();
    dataframe_writer
        .serialize(num_docs, None, &mut buffer)
        .unwrap();
    let columnar = ColumnarReader::open(buffer).unwrap();
    assert_eq!(columnar.num_columns(), 1);
    let cols: Vec<DynamicColumnHandle> = columnar.read_columns("score").unwrap();
    assert_eq!(cols.len(), 1);

    let col = cols[0].open().unwrap();
    col.column_index().docid_range_to_rowids(0..num_docs);
}

#[test]
fn test_dense_block_threshold() {
    assert_eq!(super::DENSE_BLOCK_THRESHOLD, 5_120);
}

#[test]
fn test_next_non_null_doc_across_sparse_and_dense_blocks() {
    let mut populated_docs = vec![1, 4, ELEMENTS_PER_BLOCK - 1];
    populated_docs.extend((0..6_000).map(|doc| ELEMENTS_PER_BLOCK + doc));
    let index = OptionalIndex::for_test(ELEMENTS_PER_BLOCK * 2, &populated_docs);

    assert_eq!(index.next_non_null_doc(0), Some(1));
    assert_eq!(index.next_non_null_doc(3), Some(4));
    assert_eq!(
        index.next_non_null_doc(ELEMENTS_PER_BLOCK),
        Some(ELEMENTS_PER_BLOCK)
    );
    assert_eq!(
        index.next_non_null_doc(ELEMENTS_PER_BLOCK + 100),
        Some(ELEMENTS_PER_BLOCK + 100)
    );
    assert_eq!(index.next_non_null_doc(ELEMENTS_PER_BLOCK + 6_000), None);
}

fn random_bitvec() -> BoxedStrategy<Vec<bool>> {
    prop_oneof![
        1 => prop::collection::vec(proptest::bool::weighted(1.0), 0..100),
        1 => prop::collection::vec(proptest::bool::weighted(0.00), 0..(ELEMENTS_PER_BLOCK as usize * 3)), // empty blocks
        1 => prop::collection::vec(proptest::bool::weighted(1.00), 0..(ELEMENTS_PER_BLOCK as usize + 10)), // full block
        1 => prop::collection::vec(proptest::bool::weighted(0.01), 0..100),
        1 => prop::collection::vec(proptest::bool::weighted(0.01), 0..u16::MAX as usize),
        8 => vec![any::<bool>()],
    ]
    .boxed()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(50))]
    #[test]
    fn test_with_random_bitvecs(bitvec1 in random_bitvec(), bitvec2 in random_bitvec(), bitvec3 in random_bitvec()) {
        let mut bitvec = Vec::new();
        bitvec.extend_from_slice(&bitvec1);
        bitvec.extend_from_slice(&bitvec2);
        bitvec.extend_from_slice(&bitvec3);
        test_null_index(&bitvec[..]);
    }
}

#[test]
fn test_with_random_sets_simple() {
    let vals = 10..ELEMENTS_PER_BLOCK * 2;
    let mut out: Vec<u8> = Vec::new();
    serialize_optional_index(&vals, 100, &mut out).unwrap();
    let null_index = open_optional_index(OwnedBytes::new(out)).unwrap();
    let ranks: Vec<u32> = (65_472u32..65_473u32).collect();
    let els: Vec<u32> = ranks.iter().copied().map(|rank| rank + 10).collect();
    let mut select_cursor = null_index.select_cursor();
    for (rank, el) in ranks.iter().copied().zip(els.iter().copied()) {
        assert_eq!(select_cursor.select(rank), el);
    }
}

#[test]
fn test_optional_index_trailing_empty_blocks() {
    test_null_index(&[false]);
}

#[test]
fn test_optional_index_one_block_false() {
    let mut iter = vec![false; ELEMENTS_PER_BLOCK as usize];
    iter.push(true);
    test_null_index(&iter[..]);
}

#[test]
fn test_optional_index_one_block_true() {
    let mut iter = vec![true; ELEMENTS_PER_BLOCK as usize];
    iter.push(true);
    test_null_index(&iter[..]);
}

impl<'a> Iterable<RowId> for &'a [bool] {
    fn boxed_iter(&self) -> Box<dyn Iterator<Item = RowId> + 'a> {
        Box::new(
            self.iter()
                .cloned()
                .enumerate()
                .filter(|(_pos, val)| *val)
                .map(|(pos, _val)| pos as u32),
        )
    }
}

fn test_null_index(data: &[bool]) {
    let mut out: Vec<u8> = Vec::new();
    serialize_optional_index(&data, data.len() as RowId, &mut out).unwrap();
    let null_index = open_optional_index(OwnedBytes::new(out)).unwrap();
    let orig_idx_with_value: Vec<u32> = data
        .iter()
        .enumerate()
        .filter(|(_pos, val)| **val)
        .map(|(pos, _val)| pos as u32)
        .collect();
    let mut select_iter = null_index.select_cursor();
    for (i, expected) in orig_idx_with_value.iter().enumerate() {
        assert_eq!(select_iter.select(i as u32), *expected);
    }

    let step_size = (orig_idx_with_value.len() / 100).max(1);
    for (dense_idx, orig_idx) in orig_idx_with_value.iter().enumerate().step_by(step_size) {
        assert_eq!(null_index.rank_if_exists(*orig_idx), Some(dense_idx as u32));
    }

    // 100 samples
    let step_size = (data.len() / 100).max(1);
    let sampled_doc_ids: Vec<DocId> = (0..data.len())
        .step_by(step_size)
        .map(|doc_id| doc_id as DocId)
        .collect();
    assert_rank_if_exists_batch_matches_scalar(&null_index, &sampled_doc_ids);
    for (pos, value) in data.iter().enumerate().step_by(step_size) {
        assert_eq!(null_index.contains(pos as u32), *value);
    }
}

#[test]
fn test_optional_index_test_translation() {
    let optional_index = OptionalIndex::for_test(4, &[0, 2]);
    let mut select_cursor = optional_index.select_cursor();
    assert_eq!(select_cursor.select(0), 0);
    assert_eq!(select_cursor.select(1), 2);
}

#[test]
fn test_optional_index_translate() {
    let optional_index = OptionalIndex::for_test(4, &[0, 2]);
    assert_eq!(optional_index.rank_if_exists(0), Some(0));
    assert_eq!(optional_index.rank_if_exists(2), Some(1));
}

fn assert_rank_if_exists_batch_matches_scalar(optional_index: &OptionalIndex, doc_ids: &[DocId]) {
    let mut expected_doc_ids = vec![u32::MAX];
    let mut expected_row_ids = vec![u32::MAX];
    for &doc_id in doc_ids {
        if let Some(row_id) = optional_index.rank_if_exists(doc_id) {
            expected_doc_ids.push(doc_id);
            expected_row_ids.push(row_id);
        }
    }

    let mut actual_doc_ids = vec![u32::MAX];
    let mut actual_row_ids = vec![u32::MAX];
    optional_index.rank_if_exists_batch(doc_ids, &mut actual_doc_ids, &mut actual_row_ids);
    assert_eq!(actual_doc_ids, expected_doc_ids);
    assert_eq!(actual_row_ids, expected_row_ids);

    let mut column_doc_ids = vec![u32::MAX];
    let mut column_row_ids = vec![u32::MAX];
    ColumnIndex::Optional(optional_index.clone()).docids_to_rowids(
        doc_ids,
        &mut column_doc_ids,
        &mut column_row_ids,
    );
    assert_eq!(column_doc_ids, expected_doc_ids);
    assert_eq!(column_row_ids, expected_row_ids);
}

#[test]
fn test_optional_index_rank_if_exists_batch_sparse_blocks() {
    let row_ids = [
        1,
        3,
        10,
        20,
        30,
        40,
        50,
        ELEMENTS_PER_BLOCK - 1,
        2 * ELEMENTS_PER_BLOCK + 2,
        2 * ELEMENTS_PER_BLOCK + 200,
    ];
    let optional_index = OptionalIndex::for_test(3 * ELEMENTS_PER_BLOCK, &row_ids);

    let sorted_doc_ids = [
        0,
        1,
        2,
        3,
        3,
        49,
        50,
        ELEMENTS_PER_BLOCK - 1,
        ELEMENTS_PER_BLOCK,
        ELEMENTS_PER_BLOCK + 1,
        2 * ELEMENTS_PER_BLOCK + 1,
        2 * ELEMENTS_PER_BLOCK + 2,
        2 * ELEMENTS_PER_BLOCK + 199,
        2 * ELEMENTS_PER_BLOCK + 200,
        3 * ELEMENTS_PER_BLOCK,
    ];
    assert_rank_if_exists_batch_matches_scalar(&optional_index, &sorted_doc_ids);

    // Arbitrary input order and duplicate doc ids retain the scalar lookup semantics.
    let unsorted_doc_ids = [
        2 * ELEMENTS_PER_BLOCK + 200,
        3,
        ELEMENTS_PER_BLOCK,
        1,
        3,
        u32::MAX,
        50,
    ];
    assert_rank_if_exists_batch_matches_scalar(&optional_index, &unsorted_doc_ids);
}

#[test]
fn test_optional_index_rank_if_exists_batch_dense_and_sparse_blocks() {
    let mut row_ids: Vec<RowId> = (0..6_000).collect();
    row_ids.extend([ELEMENTS_PER_BLOCK + 5, 2 * ELEMENTS_PER_BLOCK + 7]);
    let optional_index = OptionalIndex::for_test(2 * ELEMENTS_PER_BLOCK + 8, row_ids.as_slice());
    let doc_ids = [
        0,
        1,
        5_999,
        6_000,
        ELEMENTS_PER_BLOCK - 1,
        ELEMENTS_PER_BLOCK + 5,
        2 * ELEMENTS_PER_BLOCK + 7,
    ];
    assert_rank_if_exists_batch_matches_scalar(&optional_index, &doc_ids);
}

#[test]
fn test_optional_index_small() {
    let optional_index = OptionalIndex::for_test(4, &[0, 2]);
    assert!(optional_index.contains(0));
    assert!(!optional_index.contains(1));
    assert!(optional_index.contains(2));
    assert!(!optional_index.contains(3));
}

#[test]
fn test_optional_index_large() {
    let row_ids = &[ELEMENTS_PER_BLOCK, ELEMENTS_PER_BLOCK + 1];
    let optional_index = OptionalIndex::for_test(ELEMENTS_PER_BLOCK + 2, row_ids);
    assert!(!optional_index.contains(0));
    assert!(!optional_index.contains(100));
    assert!(!optional_index.contains(ELEMENTS_PER_BLOCK - 1));
    assert!(optional_index.contains(ELEMENTS_PER_BLOCK));
    assert!(optional_index.contains(ELEMENTS_PER_BLOCK + 1));
}

fn test_optional_index_iter_aux(row_ids: &[RowId], num_rows: RowId) {
    let optional_index = OptionalIndex::for_test(num_rows, row_ids);
    assert_eq!(optional_index.num_docs(), num_rows);
    assert!(
        optional_index
            .iter_non_null_docs()
            .eq(row_ids.iter().copied())
    );
}

#[test]
fn test_optional_index_iter_empty() {
    test_optional_index_iter_aux(&[], 0u32);
}

fn test_optional_index_rank_aux(row_ids: &[RowId]) {
    let num_rows = row_ids.last().copied().unwrap_or(0u32) + 1;
    let null_index = OptionalIndex::for_test(num_rows, row_ids);
    assert_eq!(null_index.num_docs(), num_rows);
    for (row_id, row_val) in row_ids.iter().copied().enumerate() {
        assert_eq!(null_index.rank(row_val), row_id as u32);
        assert_eq!(null_index.rank_if_exists(row_val), Some(row_id as u32));
        if row_val > 0 && !null_index.contains(&row_val - 1) {
            assert_eq!(null_index.rank(row_val - 1), row_id as u32);
        }
        assert_eq!(null_index.rank(row_val + 1), row_id as u32 + 1);
    }
}

#[test]
fn test_optional_index_rank() {
    test_optional_index_rank_aux(&[1u32]);
    test_optional_index_rank_aux(&[0u32, 1u32]);
    let mut block = Vec::new();
    block.push(3u32);
    block.extend((0..ELEMENTS_PER_BLOCK).map(|i| i + ELEMENTS_PER_BLOCK + 1));
    test_optional_index_rank_aux(&block);
}

#[test]
fn test_optional_index_iter_empty_one() {
    test_optional_index_iter_aux(&[1], 2u32);
    test_optional_index_iter_aux(&[100_000], 200_000u32);
}

#[test]
fn test_optional_index_iter_dense_block() {
    let mut block = Vec::new();
    block.push(3u32);
    block.extend((0..ELEMENTS_PER_BLOCK).map(|i| i + ELEMENTS_PER_BLOCK + 1));
    test_optional_index_iter_aux(&block, 3 * ELEMENTS_PER_BLOCK);
}

#[test]
fn test_optional_index_for_tests() {
    let optional_index = OptionalIndex::for_test(4, &[1, 2]);
    assert!(!optional_index.contains(0));
    assert!(optional_index.contains(1));
    assert!(optional_index.contains(2));
    assert!(!optional_index.contains(3));
    assert_eq!(optional_index.num_docs(), 4);
}

#[test]
fn test_for_each_rank_if_exists_sparse_dense_duplicates_unsorted() {
    let mut non_nulls = vec![5u32, 100, 1000];
    non_nulls.extend((0..10_000).map(|i| ELEMENTS_PER_BLOCK + i * 2));
    let num_docs = 3 * ELEMENTS_PER_BLOCK;
    let index = OptionalIndex::for_test(num_docs, &non_nulls);
    for doc_ids in [
        &[
            0,
            5,
            5,
            100,
            1000,
            1000,
            ELEMENTS_PER_BLOCK,
            ELEMENTS_PER_BLOCK + 1,
            ELEMENTS_PER_BLOCK + 20,
            ELEMENTS_PER_BLOCK + 20,
            2 * ELEMENTS_PER_BLOCK + 7,
            num_docs + 5,
        ][..],
        &[ELEMENTS_PER_BLOCK + 20, 5, 100, 0, ELEMENTS_PER_BLOCK, 5],
        &[],
        &[1, 2, 3, ELEMENTS_PER_BLOCK + 1],
    ] {
        let mut got = vec![None; doc_ids.len()];
        index.for_each_rank_if_exists(doc_ids, |pos, row_id| got[pos] = Some(row_id));
        let expected: Vec<Option<u32>> = doc_ids.iter().map(|&d| index.rank_if_exists(d)).collect();
        assert_eq!(got, expected, "doc_ids={doc_ids:?}");

        let mut retained = doc_ids.to_vec();
        index.retain_present(&mut retained);
        let expected_retained: Vec<u32> = doc_ids
            .iter()
            .copied()
            .filter(|&d| index.rank_if_exists(d).is_some())
            .collect();
        assert_eq!(
            retained, expected_retained,
            "retain_present doc_ids={doc_ids:?}"
        );
    }
    // Also exercise multi-chunk (>64 docs) within a single sparse block.
    let mut wide_sparse: Vec<u32> = (0..150).map(|i| i * 10).collect();
    let expected_wide: Vec<u32> = wide_sparse
        .iter()
        .copied()
        .filter(|&d| index.contains(d))
        .collect();
    index.retain_present(&mut wide_sparse);
    assert_eq!(wide_sparse, expected_wide);
}
