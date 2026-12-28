use itertools::Itertools;
use proptest::collection::vec;
use proptest::prelude::*;

use super::*;
use crate::columnar::{ColumnarReader, MergeRowOrder, StackMergeOrder, merge_columnar};
use crate::{
    Cardinality, ColumnarWriter, DynamicColumn, HasAssociatedColumnType, RowId, StrColumn,
};

fn make_columnar<T: Into<NumericalValue> + HasAssociatedColumnType + Copy>(
    column_name: &str,
    vals: &[T],
) -> ColumnarReader {
    let mut dataframe_writer = ColumnarWriter::default();
    dataframe_writer.record_column_type(column_name, T::column_type(), false);
    for (row_id, val) in vals.iter().copied().enumerate() {
        dataframe_writer.record_numerical(row_id as RowId, column_name, val.into());
    }
    let mut buffer: Vec<u8> = Vec::new();
    dataframe_writer
        .serialize(vals.len() as RowId, None, &mut buffer)
        .unwrap();
    ColumnarReader::open(buffer).unwrap()
}

#[test]
fn test_column_coercion_to_u64() {
    // i64 type
    let columnar1 = make_columnar("numbers", &[1i64]);
    // u64 type
    let columnar2 = make_columnar("numbers", &[u64::MAX]);
    let columnars = &[&columnar1, &columnar2];
    let column_map: HashMap<(String, ColumnTypeCategory), GroupedColumnsHandle> =
        group_columns_for_merge(columnars, &[]).unwrap();
    assert_eq!(column_map.len(), 1);
    assert!(column_map.contains_key(&("numbers".to_string(), ColumnTypeCategory::Numerical)));
}

#[test]
fn test_column_coercion_to_i64() {
    let columnar1 = make_columnar("numbers", &[-1i64]);
    let columnar2 = make_columnar("numbers", &[2u64]);
    let columnars = &[&columnar1, &columnar2];
    let column_map: HashMap<(String, ColumnTypeCategory), GroupedColumnsHandle> =
        group_columns_for_merge(columnars, &[]).unwrap();
    assert_eq!(column_map.len(), 1);
    assert!(column_map.contains_key(&("numbers".to_string(), ColumnTypeCategory::Numerical)));
}

//#[test]
// fn test_impossible_coercion_returns_an_error() {
// let columnar1 = make_columnar("numbers", &[u64::MAX]);
// let merge_order = StackMergeOrder::stack(&[&columnar1]).into();
// let group_error = group_columns_for_merge_iter(
//&[&columnar1],
//&[("numbers".to_string(), ColumnType::I64)],
//&merge_order,
//)
//.unwrap_err();
// assert_eq!(group_error.kind(), io::ErrorKind::InvalidInput);
//}

#[test]
fn test_group_columns_with_required_column() {
    let columnar1 = make_columnar("numbers", &[1i64]);
    let columnar2 = make_columnar("numbers", &[2u64]);
    let columnars = &[&columnar1, &columnar2];
    let column_map: HashMap<(String, ColumnTypeCategory), GroupedColumnsHandle> =
        group_columns_for_merge(
            columnars,
            &[("numbers".to_string(), ColumnTypeAndCodec::U64)],
        )
        .unwrap();
    assert_eq!(column_map.len(), 1);
    assert!(column_map.contains_key(&("numbers".to_string(), ColumnTypeCategory::Numerical)));
}

#[test]
fn test_merge_generated_tie_breaker_columns_stays_small() {
    fn make_tie_breaker_columnar(num_docs: u32) -> ColumnarReader {
        let mut writer = ColumnarWriter::default();
        writer.record_i32_sequential_id_column("tie");
        let mut buffer = Vec::new();
        writer.serialize(num_docs, None, &mut buffer).unwrap();
        assert!(
            buffer.len() <= 128,
            "input columnar is {} bytes",
            buffer.len()
        );
        ColumnarReader::open(buffer).unwrap()
    }

    let columnars: Vec<ColumnarReader> =
        (0..4).map(|_| make_tie_breaker_columnar(250_000)).collect();
    let columnar_refs: Vec<&ColumnarReader> = columnars.iter().collect();
    let mut buffer = Vec::new();
    merge_columnar(
        &columnar_refs,
        &[("tie".to_string(), ColumnType::I64)],
        StackMergeOrder::stack(&columnar_refs).into(),
        &mut buffer,
    )
    .unwrap();

    assert!(
        buffer.len() <= 45_000,
        "merged columnar is {} bytes",
        buffer.len()
    );
    let merged = ColumnarReader::open(buffer).unwrap();
    let DynamicColumn::I64(column) = merged.read_columns("tie").unwrap()[0].open().unwrap() else {
        panic!("expected an i64 tie-breaker column");
    };
    assert_eq!(merged.num_docs(), 1_000_000);
    assert_eq!(column.get_cardinality(), Cardinality::Full);
    for split_start in (0..1_000_000).step_by(250_000) {
        for doc in split_start + 1..split_start + 250_000 {
            assert_eq!(column.first(doc), Some(column.first(doc - 1).unwrap() + 1));
        }
    }
}

#[test]
fn test_group_columns_required_column_with_no_existing_columns() {
    let columnar1 = make_columnar("numbers", &[2u64]);
    let columnar2 = make_columnar("numbers", &[2u64]);
    let columnars = &[&columnar1, &columnar2];
    let column_map: HashMap<_, _> = group_columns_for_merge(
        columnars,
        &[(
            "required_col".to_string(),
            ColumnTypeAndCodec::Str(StrColumnCodec::Dictionary),
        )],
    )
    .unwrap();
    assert_eq!(column_map.len(), 2);
    let columns = &column_map
        .get(&("required_col".to_string(), ColumnTypeCategory::Str))
        .unwrap()
        .columns;
    assert_eq!(columns.len(), 2);
    assert!(columns[0].is_none());
    assert!(columns[1].is_none());
}

#[test]
fn test_group_columns_required_column_is_above_all_columns_have_the_same_type_rule() {
    let columnar1 = make_columnar("numbers", &[2i64]);
    let columnar2 = make_columnar("numbers", &[2i64]);
    let columnars = &[&columnar1, &columnar2];
    let column_map: HashMap<(String, ColumnTypeCategory), GroupedColumnsHandle> =
        group_columns_for_merge(
            columnars,
            &[("numbers".to_string(), ColumnTypeAndCodec::U64)],
        )
        .unwrap();
    assert_eq!(column_map.len(), 1);
    assert!(column_map.contains_key(&("numbers".to_string(), ColumnTypeCategory::Numerical)));
}

#[test]
fn test_missing_column() {
    let columnar1 = make_columnar("numbers", &[-1i64]);
    let columnar2 = make_columnar("numbers2", &[2u64]);
    let columnars = &[&columnar1, &columnar2];
    let column_map: HashMap<(String, ColumnTypeCategory), GroupedColumnsHandle> =
        group_columns_for_merge(columnars, &[]).unwrap();
    assert_eq!(column_map.len(), 2);
    assert!(column_map.contains_key(&("numbers".to_string(), ColumnTypeCategory::Numerical)));
    {
        let columns = &column_map
            .get(&("numbers".to_string(), ColumnTypeCategory::Numerical))
            .unwrap()
            .columns;
        assert!(columns[0].is_some());
        assert!(columns[1].is_none());
    }
    {
        let columns = &column_map
            .get(&("numbers2".to_string(), ColumnTypeCategory::Numerical))
            .unwrap()
            .columns;
        assert!(columns[0].is_none());
        assert!(columns[1].is_some());
    }
}

fn make_numerical_columnar_multiple_columns(
    columns: &[(&str, &[&[NumericalValue]])],
) -> ColumnarReader {
    let mut dataframe_writer = ColumnarWriter::default();
    for (column_name, column_values) in columns {
        for (row_id, vals) in column_values.iter().enumerate() {
            for val in vals.iter() {
                dataframe_writer.record_numerical(row_id as u32, column_name, *val);
            }
        }
    }
    let num_rows = columns
        .iter()
        .map(|(_, val_rows)| val_rows.len() as RowId)
        .max()
        .unwrap_or(0u32);
    let mut buffer: Vec<u8> = Vec::new();
    dataframe_writer
        .serialize(num_rows, None, &mut buffer)
        .unwrap();
    ColumnarReader::open(buffer).unwrap()
}

/// All byte columns are using dictionary encoding.
#[track_caller]
fn make_byte_columnar_multiple_columns(
    columns: &[(&str, &[&[&[u8]]])],
    num_rows: u32,
) -> ColumnarReader {
    let mut dataframe_writer = ColumnarWriter::default();
    for (column_name, column_values) in columns {
        assert_eq!(
            column_values.len(),
            num_rows as usize,
            "All columns must have `{num_rows}` rows"
        );
        for (row_id, vals) in column_values.iter().enumerate() {
            for val in vals.iter() {
                dataframe_writer.record_bytes(row_id as u32, column_name, val);
            }
        }
    }
    let mut buffer: Vec<u8> = Vec::new();
    dataframe_writer
        .serialize(num_rows, None, &mut buffer)
        .unwrap();
    ColumnarReader::open(buffer).unwrap()
}

/// Builds a columnar with a single `Str` column, with `rows` the values of each row.
fn make_text_columnar_single_column(
    column_name: &str,
    codec: StrColumnCodec,
    rows: &[&[&str]],
) -> ColumnarReader {
    let mut columnar_writer = ColumnarWriter::default();
    // The codec must be set before the values are recorded.
    columnar_writer.set_str_column_codec(column_name, ColumnType::Str, codec);
    for (row_id, row_values) in rows.iter().enumerate() {
        for value in row_values.iter() {
            columnar_writer.record_str(row_id as RowId, column_name, value);
        }
    }
    let mut buffer: Vec<u8> = Vec::new();
    columnar_writer
        .serialize(rows.len() as RowId, None, &mut buffer)
        .unwrap();
    ColumnarReader::open(buffer).unwrap()
}

#[test]
fn test_merge_columnar_numbers() {
    let columnar1 =
        make_numerical_columnar_multiple_columns(&[("numbers", &[&[NumericalValue::from(-1f64)]])]);
    let columnar2 = make_numerical_columnar_multiple_columns(&[(
        "numbers",
        &[&[], &[NumericalValue::from(-3f64)]],
    )]);
    let mut buffer = Vec::new();
    let columnars = &[&columnar1, &columnar2];
    let stack_merge_order = StackMergeOrder::stack(columnars);
    crate::columnar::merge_columnar(
        columnars,
        &[],
        MergeRowOrder::Stack(stack_merge_order),
        &mut buffer,
    )
    .unwrap();
    let columnar_reader = ColumnarReader::open(buffer).unwrap();
    assert_eq!(columnar_reader.num_docs(), 3);
    assert_eq!(columnar_reader.num_columns(), 1);
    let cols = columnar_reader.read_columns("numbers").unwrap();
    let dynamic_column = cols[0].open().unwrap();
    let DynamicColumn::F64(vals) = dynamic_column else {
        panic!()
    };
    assert_eq!(vals.get_cardinality(), Cardinality::Optional);
    assert_eq!(vals.first(0u32), Some(-1f64));
    assert_eq!(vals.first(1u32), None);
    assert_eq!(vals.first(2u32), Some(-3f64));
}

#[test]
fn test_merge_columnar_texts() {
    let columnar1 =
        make_text_columnar_single_column("texts", StrColumnCodec::Dictionary, &[&["a"]]);
    let columnar2 =
        make_text_columnar_single_column("texts", StrColumnCodec::Dictionary, &[&[], &["b"]]);
    let mut buffer = Vec::new();
    let columnars = &[&columnar1, &columnar2];
    let stack_merge_order = StackMergeOrder::stack(columnars);
    crate::columnar::merge_columnar(
        columnars,
        &[],
        MergeRowOrder::Stack(stack_merge_order),
        &mut buffer,
    )
    .unwrap();
    let columnar_reader = ColumnarReader::open(buffer).unwrap();
    assert_eq!(columnar_reader.num_docs(), 3);
    assert_eq!(columnar_reader.num_columns(), 1);
    let cols = columnar_reader.read_columns("texts").unwrap();
    let dynamic_column = cols[0].open().unwrap();
    let DynamicColumn::Str(StrColumn::DictionaryEncoded(vals)) = dynamic_column else {
        panic!()
    };
    assert_eq!(vals.ords().get_cardinality(), Cardinality::Optional);

    let get_str_for_ord = |ord| {
        let mut out = String::new();
        vals.ord_to_str(ord, &mut out).unwrap();
        out
    };

    assert_eq!(vals.dictionary.num_terms(), 2);
    assert_eq!(get_str_for_ord(0), "a");
    assert_eq!(get_str_for_ord(1), "b");

    let get_str_for_row = |row_id| {
        let term_ords: Vec<u64> = vals.term_ords(row_id).collect();
        assert!(term_ords.len() <= 1);
        let mut out = String::new();
        if term_ords.len() == 1 {
            vals.ord_to_str(term_ords[0], &mut out).unwrap();
        }
        out
    };

    assert_eq!(get_str_for_row(0), "a");
    assert_eq!(get_str_for_row(1), "");
    assert_eq!(get_str_for_row(2), "b");
}

#[test]
fn test_merge_columnar_byte() {
    let columnar1 = make_byte_columnar_multiple_columns(&[("bytes", &[&[b"bbbb"], &[b"baaa"]])], 2);
    let columnar2 = make_byte_columnar_multiple_columns(&[("bytes", &[&[], &[b"a"]])], 2);
    let mut buffer = Vec::new();
    let columnars = &[&columnar1, &columnar2];
    let stack_merge_order = StackMergeOrder::stack(columnars);
    crate::columnar::merge_columnar(
        columnars,
        &[],
        MergeRowOrder::Stack(stack_merge_order),
        &mut buffer,
    )
    .unwrap();
    let columnar_reader = ColumnarReader::open(buffer).unwrap();
    assert_eq!(columnar_reader.num_docs(), 4);
    assert_eq!(columnar_reader.num_columns(), 1);
    let cols = columnar_reader.read_columns("bytes").unwrap();
    let dynamic_column = cols[0].open().unwrap();
    let DynamicColumn::Bytes(BytesColumn::DictionaryEncoded(vals)) = dynamic_column else {
        panic!()
    };
    let get_bytes_for_ord = |ord| {
        let mut out = Vec::new();
        vals.ord_to_bytes(ord, &mut out).unwrap();
        out
    };

    assert_eq!(vals.dictionary.num_terms(), 3);
    assert_eq!(get_bytes_for_ord(0), b"a");
    assert_eq!(get_bytes_for_ord(1), b"baaa");
    assert_eq!(get_bytes_for_ord(2), b"bbbb");

    let get_bytes_for_row = |row_id| {
        let term_ords: Vec<u64> = vals.term_ords(row_id).collect();
        assert!(term_ords.len() <= 1);
        let mut out = Vec::new();
        if term_ords.len() == 1 {
            vals.ord_to_bytes(term_ords[0], &mut out).unwrap();
        }
        out
    };

    assert_eq!(get_bytes_for_row(0), b"bbbb");
    assert_eq!(get_bytes_for_row(1), b"baaa");
    assert_eq!(get_bytes_for_row(2), b"");
    assert_eq!(get_bytes_for_row(3), b"a");
}

#[test]
fn test_merge_columnar_byte_with_missing() {
    let columnar1 = make_byte_columnar_multiple_columns(&[], 3);
    let columnar2 = make_byte_columnar_multiple_columns(&[("col", &[&[b"b"], &[]])], 2);
    let columnar3 = make_byte_columnar_multiple_columns(
        &[
            ("col", &[&[], &[b"b"], &[b"a", b"b"]]),
            ("col2", &[&[b"hello"], &[], &[b"a", b"b"]]),
        ],
        3,
    );
    let mut buffer = Vec::new();
    let columnars = &[&columnar1, &columnar2, &columnar3];
    let stack_merge_order = StackMergeOrder::stack(columnars);
    crate::columnar::merge_columnar(
        columnars,
        &[],
        MergeRowOrder::Stack(stack_merge_order),
        &mut buffer,
    )
    .unwrap();
    let columnar_reader = ColumnarReader::open(buffer).unwrap();
    assert_eq!(columnar_reader.num_docs(), 3 + 2 + 3);
    assert_eq!(columnar_reader.num_columns(), 2);
    let cols = columnar_reader.read_columns("col").unwrap();
    let dynamic_column = cols[0].open().unwrap();
    let DynamicColumn::Bytes(BytesColumn::DictionaryEncoded(vals)) = dynamic_column else {
        panic!()
    };
    let get_bytes_for_ord = |ord| {
        let mut out = Vec::new();
        vals.ord_to_bytes(ord, &mut out).unwrap();
        out
    };
    assert_eq!(vals.dictionary.num_terms(), 2);
    assert_eq!(get_bytes_for_ord(0), b"a");
    assert_eq!(get_bytes_for_ord(1), b"b");
    let get_bytes_for_row = |row_id| {
        let terms: Vec<Vec<u8>> = vals
            .term_ords(row_id)
            .map(|term_ord| {
                let mut out = Vec::new();
                vals.ord_to_bytes(term_ord, &mut out).unwrap();
                out
            })
            .collect();
        terms
    };
    assert!(get_bytes_for_row(0).is_empty());
    assert!(get_bytes_for_row(1).is_empty());
    assert!(get_bytes_for_row(2).is_empty());
    assert_eq!(get_bytes_for_row(3), vec![b"b".to_vec()]);
    assert!(get_bytes_for_row(4).is_empty());
    assert!(get_bytes_for_row(5).is_empty());
    assert_eq!(get_bytes_for_row(6), vec![b"b".to_vec()]);
    assert_eq!(get_bytes_for_row(7), vec![b"a".to_vec(), b"b".to_vec()]);
}

#[test]
fn test_merge_columnar_different_types() {
    let columnar1 =
        make_text_columnar_single_column("mixed", StrColumnCodec::Dictionary, &[&["a"]]);
    let columnar2 =
        make_text_columnar_single_column("mixed", StrColumnCodec::Dictionary, &[&[], &["b"]]);
    let columnar3 = make_columnar("mixed", &[1i64]);
    let mut buffer = Vec::new();
    let columnars = &[&columnar1, &columnar2, &columnar3];
    let stack_merge_order = StackMergeOrder::stack(columnars);
    crate::columnar::merge_columnar(
        columnars,
        &[],
        MergeRowOrder::Stack(stack_merge_order),
        &mut buffer,
    )
    .unwrap();
    let columnar_reader = ColumnarReader::open(buffer).unwrap();
    assert_eq!(columnar_reader.num_docs(), 4);
    assert_eq!(columnar_reader.num_columns(), 2);
    let cols = columnar_reader.read_columns("mixed").unwrap();

    // numeric column
    let dynamic_column = cols[0].open().unwrap();
    let DynamicColumn::I64(vals) = dynamic_column else {
        panic!()
    };
    assert_eq!(vals.get_cardinality(), Cardinality::Optional);
    assert_eq!(vals.values_for_doc(0).collect_vec(), Vec::<i64>::new());
    assert_eq!(vals.values_for_doc(1).collect_vec(), Vec::<i64>::new());
    assert_eq!(vals.values_for_doc(2).collect_vec(), Vec::<i64>::new());
    assert_eq!(vals.values_for_doc(3).collect_vec(), vec![1]);
    assert_eq!(vals.values_for_doc(4).collect_vec(), Vec::<i64>::new());

    // text column
    let dynamic_column = cols[1].open().unwrap();
    let DynamicColumn::Str(StrColumn::DictionaryEncoded(vals)) = dynamic_column else {
        panic!()
    };
    assert_eq!(vals.ords().get_cardinality(), Cardinality::Optional);
    let get_str_for_ord = |ord| {
        let mut out = String::new();
        vals.ord_to_str(ord, &mut out).unwrap();
        out
    };

    assert_eq!(vals.dictionary.num_terms(), 2);
    assert_eq!(get_str_for_ord(0), "a");
    assert_eq!(get_str_for_ord(1), "b");

    let get_str_for_row = |row_id| {
        let term_ords: Vec<String> = vals
            .term_ords(row_id)
            .map(|el| {
                let mut out = String::new();
                vals.ord_to_str(el, &mut out).unwrap();
                out
            })
            .collect();
        term_ords
    };

    assert_eq!(get_str_for_row(0), vec!["a".to_string()]);
    assert_eq!(get_str_for_row(1), Vec::<String>::new());
    assert_eq!(get_str_for_row(2), vec!["b".to_string()]);
    assert_eq!(get_str_for_row(3), Vec::<String>::new());
}

#[test]
fn test_merge_columnar_different_empty_cardinality() {
    let columnar1 =
        make_text_columnar_single_column("mixed", StrColumnCodec::Dictionary, &[&["a"]]);
    let columnar2 = make_columnar("mixed", &[1i64]);
    let mut buffer = Vec::new();
    let columnars = &[&columnar1, &columnar2];
    let stack_merge_order = StackMergeOrder::stack(columnars);
    crate::columnar::merge_columnar(
        columnars,
        &[],
        MergeRowOrder::Stack(stack_merge_order),
        &mut buffer,
    )
    .unwrap();
    let columnar_reader = ColumnarReader::open(buffer).unwrap();
    assert_eq!(columnar_reader.num_docs(), 2);
    assert_eq!(columnar_reader.num_columns(), 2);
    let cols = columnar_reader.read_columns("mixed").unwrap();

    // numeric column
    let dynamic_column = cols[0].open().unwrap();
    assert_eq!(dynamic_column.get_cardinality(), Cardinality::Optional);

    // text column
    let dynamic_column = cols[1].open().unwrap();
    assert_eq!(dynamic_column.get_cardinality(), Cardinality::Optional);
}

#[derive(Debug, Clone)]
struct ColumnSpec {
    column_name: String,
    /// (row_id, term)
    terms: Vec<(RowId, Vec<u8>)>,
}

#[derive(Clone, Debug)]
struct ColumnarSpec {
    columns: Vec<ColumnSpec>,
}

/// Generate a random (row_id, term) pair:
///  - row_id in [0..10]
///  - term is either from POSSIBLE_TERMS or random bytes
fn rowid_and_term_strategy() -> impl Strategy<Value = (RowId, Vec<u8>)> {
    const POSSIBLE_TERMS: &[&[u8]] = &[b"a", b"b", b"allo"];

    let term_strat = prop_oneof![
        // pick from the fixed list
        (0..POSSIBLE_TERMS.len()).prop_map(|i| POSSIBLE_TERMS[i].to_vec()),
        // or random bytes (length 0..10)
        prop::collection::vec(any::<u8>(), 0..10),
    ];

    (0u32..11, term_strat)
}

/// Generate one ColumnSpec, with a random name and a random list of (row_id, term).
/// We sort it by row_id so that data is in ascending order.
fn column_spec_strategy() -> impl Strategy<Value = ColumnSpec> {
    let column_name = prop_oneof![
        Just("col".to_string()),
        Just("col2".to_string()),
        "col.*".prop_map(|s| s),
    ];

    // We'll produce 0..8 (rowid,term) entries for this column
    let data_strat = vec(rowid_and_term_strategy(), 0..8).prop_map(|mut pairs| {
        // Sort by row_id
        pairs.sort_by_key(|(row_id, _)| *row_id);
        pairs
    });

    (column_name, data_strat).prop_map(|(name, data)| ColumnSpec {
        column_name: name,
        terms: data,
    })
}

/// Strategy to generate an ColumnarSpec
fn columnar_strategy() -> impl Strategy<Value = ColumnarSpec> {
    vec(column_spec_strategy(), 0..3).prop_map(|columns| ColumnarSpec { columns })
}

/// Strategy to generate multiple ColumnarSpecs, each of which we will treat
/// as one "columnar" to be merged together.
fn columnars_strategy() -> impl Strategy<Value = Vec<ColumnarSpec>> {
    vec(columnar_strategy(), 1..4)
}

/// Build a `ColumnarReader` from a `ColumnarSpec`
fn build_columnar(spec: &ColumnarSpec) -> ColumnarReader {
    let mut writer = ColumnarWriter::default();
    let mut max_row_id = 0;
    for col in &spec.columns {
        for &(row_id, ref term) in &col.terms {
            writer.record_bytes(row_id, &col.column_name, term);
            max_row_id = max_row_id.max(row_id);
        }
    }

    let mut buffer = Vec::new();
    writer.serialize(max_row_id + 1, None, &mut buffer).unwrap();
    ColumnarReader::open(buffer).unwrap()
}

proptest! {
    // We just test that the merge_columnar function doesn't crash.
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn test_merge_columnar_bytes_no_crash(columnars in columnars_strategy(), second_merge_columnars in columnars_strategy()) {
        let columnars: Vec<ColumnarReader> = columnars.iter()
            .map(build_columnar)
            .collect();

        let mut out = Vec::new();
        let columnar_refs: Vec<&ColumnarReader> = columnars.iter().collect();
        let stack_merge_order = StackMergeOrder::stack(&columnar_refs);
        merge_columnar(
            &columnar_refs,
            &[],
            MergeRowOrder::Stack(stack_merge_order),
            &mut out,
        ).unwrap();

        let merged_reader = ColumnarReader::open(out).unwrap();

        // Merge the second set of columnars with the result of the first merge
        let mut columnars: Vec<ColumnarReader> = second_merge_columnars.iter()
            .map(build_columnar)
            .collect();
        columnars.push(merged_reader);
        let mut out = Vec::new();
        let columnar_refs: Vec<&ColumnarReader> = columnars.iter().collect();
        let stack_merge_order = StackMergeOrder::stack(&columnar_refs);
        merge_columnar(
            &columnar_refs,
            &[],
            MergeRowOrder::Stack(stack_merge_order),
            &mut out,
        ).unwrap();

    }
}

#[cfg(feature = "plain_codec")]
mod plain {
    use super::*;
    use crate::{PlainBytesColumn, RowAddr, StrColumnCodec};

    fn merge(
        columnars: &[&ColumnarReader],
        required_columns: &[(String, ColumnTypeAndCodec)],
        merge_row_order: MergeRowOrder,
    ) -> ColumnarReader {
        let mut buffer: Vec<u8> = Vec::new();
        crate::columnar::merge_columnar_with_codecs(
            columnars,
            required_columns,
            merge_row_order,
            &mut buffer,
        )
        .unwrap();
        ColumnarReader::open(buffer).unwrap()
    }

    fn stack(columnars: &[&ColumnarReader]) -> MergeRowOrder {
        MergeRowOrder::Stack(StackMergeOrder::stack(columnars))
    }

    /// Returns the values of each row of the plain `Str` column `column_name`.
    fn plain_str_values(columnar: &ColumnarReader, column_name: &str) -> Vec<Vec<String>> {
        let handles = columnar.read_columns(column_name).unwrap();
        assert_eq!(handles.len(), 1);
        let DynamicColumn::Str(StrColumn::Plain(plain_str_column)) = handles[0].open().unwrap()
        else {
            panic!("expected a plain str column");
        };
        let plain_bytes_column = PlainBytesColumn::from(plain_str_column);
        let mut reader = plain_bytes_column.reader();
        let mut values_per_row: Vec<Vec<String>> = Vec::with_capacity(columnar.num_docs() as usize);
        for row_id in 0..columnar.num_docs() {
            let mut row_values: Vec<String> = Vec::new();
            reader
                .for_each_value(row_id, |value| {
                    row_values.push(String::from_utf8(value.to_vec()).unwrap())
                })
                .unwrap();
            values_per_row.push(row_values);
        }
        values_per_row
    }

    fn to_strings(values_per_row: &[&[&str]]) -> Vec<Vec<String>> {
        values_per_row
            .iter()
            .map(|row_values| row_values.iter().map(|value| value.to_string()).collect())
            .collect()
    }

    #[test]
    fn test_merge_columnar_plain_with_dictionary_column() {
        let plain_columnar =
            make_text_columnar_single_column("texts", StrColumnCodec::Plain, &[&["a"]]);
        let dictionary_columnar =
            make_text_columnar_single_column("texts", StrColumnCodec::Dictionary, &[&["b"]]);
        let columnars = &[&plain_columnar, &dictionary_columnar];
        let merged = merge(columnars, &[], stack(columnars));
        assert_eq!(merged.num_docs(), 2);
        assert_eq!(
            plain_str_values(&merged, "texts"),
            to_strings(&[&["a"], &["b"]])
        );
    }

    #[test]
    fn test_merge_columnar_plain_stacked_multivalued_and_missing() {
        let columnar1 = make_text_columnar_single_column(
            "texts",
            StrColumnCodec::Plain,
            &[&["a", "b"], &[], &["c"]],
        );
        // No `texts` column at all.
        let columnar2 = make_text_columnar_single_column(
            "other",
            StrColumnCodec::Dictionary,
            &[&["x"], &["y"]],
        );
        let columnar3 = make_text_columnar_single_column(
            "texts",
            StrColumnCodec::Plain,
            &[&["d"], &["e", "e", "f"]],
        );
        let columnars = &[&columnar1, &columnar2, &columnar3];
        let merged = merge(columnars, &[], stack(columnars));
        assert_eq!(merged.num_docs(), 7);
        assert_eq!(
            plain_str_values(&merged, "texts"),
            to_strings(&[&["a", "b"], &[], &["c"], &[], &[], &["d"], &["e", "e", "f"]])
        );
    }

    #[test]
    fn test_merge_columnar_plain_shuffled_with_deletes() {
        let columnar1 = make_text_columnar_single_column(
            "texts",
            StrColumnCodec::Plain,
            &[&["a0"], &["a1", "a1bis"], &["a2"], &["a3", "a3bis"]],
        );
        let columnar2 = make_text_columnar_single_column(
            "texts",
            StrColumnCodec::Dictionary,
            &[&["b0"], &[], &["b2"], &["b3", "b3bis"]],
        );
        let columnars = &[&columnar1, &columnar2];
        // Rows 1 and 3 of columnar 1 and row 0 of columnar 2 are deleted. Rows are interleaved.
        let new_to_old_row_addrs: Vec<RowAddr> = [(1, 2), (1, 3), (0, 2), (1, 1), (0, 0)]
            .into_iter()
            .map(|(segment_ord, row_id)| RowAddr {
                segment_ord,
                row_id,
            })
            .collect();
        let shuffle_merge_order = ShuffleMergeOrder::for_test(&[4, 4], new_to_old_row_addrs);
        let merged = merge(columnars, &[], MergeRowOrder::Shuffled(shuffle_merge_order));
        assert_eq!(merged.num_docs(), 5);
        assert_eq!(
            plain_str_values(&merged, "texts"),
            to_strings(&[&["b2"], &["b3", "b3bis"], &["a2"], &[], &["a0"]])
        );
    }

    #[test]
    fn test_merge_columnar_plain_many_blocks() {
        // Each input has more values than a block can hold.
        let num_rows: usize = 120_000;
        let make_columnar = |prefix: &str| {
            let values: Vec<String> = (0..num_rows).map(|i| format!("{prefix}{i}")).collect();
            let mut columnar_writer = ColumnarWriter::default();
            columnar_writer.set_str_column_codec("texts", ColumnType::Str, StrColumnCodec::Plain);
            for (row_id, value) in values.iter().enumerate() {
                columnar_writer.record_str(row_id as RowId, "texts", value);
            }
            let mut buffer: Vec<u8> = Vec::new();
            columnar_writer
                .serialize(num_rows as RowId, None, &mut buffer)
                .unwrap();
            ColumnarReader::open(buffer).unwrap()
        };
        let columnar1 = make_columnar("left");
        let columnar2 = make_columnar("right");
        let columnars = &[&columnar1, &columnar2];
        let merged = merge(columnars, &[], stack(columnars));
        let values_per_row = plain_str_values(&merged, "texts");
        assert_eq!(values_per_row.len(), 2 * num_rows);
        for (row_id, row_values) in values_per_row.iter().enumerate() {
            let expected = if row_id < num_rows {
                format!("left{row_id}")
            } else {
                format!("right{}", row_id - num_rows)
            };
            assert_eq!(row_values, &vec![expected]);
        }
    }

    #[test]
    fn test_merge_columnar_required_plain_without_input() {
        let columnar1 =
            make_text_columnar_single_column("other", StrColumnCodec::Dictionary, &[&["x"]]);
        let columnar2 =
            make_text_columnar_single_column("other", StrColumnCodec::Dictionary, &[&["y"]]);
        let columnars = &[&columnar1, &columnar2];
        let required_columns = [(
            "texts".to_string(),
            ColumnTypeAndCodec::Str(StrColumnCodec::Plain),
        )];
        let merged = merge(columnars, &required_columns, stack(columnars));
        assert_eq!(plain_str_values(&merged, "texts"), to_strings(&[&[], &[]]));
    }

    #[test]
    fn test_merge_columnar_required_plain_converts_dictionary_inputs() {
        let columnar1 = make_text_columnar_single_column(
            "texts",
            StrColumnCodec::Dictionary,
            &[&["b", "a", "b"], &["c"]],
        );
        let columnar2 =
            make_text_columnar_single_column("texts", StrColumnCodec::Dictionary, &[&[], &["a"]]);
        let columnars = &[&columnar1, &columnar2];
        let required_columns = [(
            "texts".to_string(),
            ColumnTypeAndCodec::Str(StrColumnCodec::Plain),
        )];
        let merged = merge(columnars, &required_columns, stack(columnars));
        // The values of a row keep their record order, duplicates included.
        assert_eq!(
            plain_str_values(&merged, "texts"),
            to_strings(&[&["b", "a", "b"], &["c"], &[], &["a"]])
        );
    }

    #[test]
    fn test_merge_columnar_plain_key_order() {
        // The key code of a plain bytes column (0x13) is greater than the key codes of a
        // dictionary str column (0x04) and of a bool column (0x05).
        let mut columnar_writer = ColumnarWriter::default();
        columnar_writer.set_str_column_codec("field", ColumnType::Bytes, StrColumnCodec::Plain);
        columnar_writer.record_bytes(0, "field", b"bytes");
        columnar_writer.record_str(0, "field", "str");
        columnar_writer.record_bool(0, "field", true);
        let mut buffer: Vec<u8> = Vec::new();
        columnar_writer.serialize(1, None, &mut buffer).unwrap();
        let columnar = ColumnarReader::open(buffer).unwrap();
        let columnars = &[&columnar, &columnar];
        let merged = merge(columnars, &[], stack(columnars));
        let mut codecs: Vec<(ColumnType, Option<StrColumnCodec>)> = merged
            .read_columns("field")
            .unwrap()
            .iter()
            .map(|handle| (handle.column_type(), handle.str_codec()))
            .collect();
        codecs.sort_by_key(|(column_type, _)| *column_type);
        assert_eq!(
            codecs,
            vec![
                (ColumnType::Bytes, Some(StrColumnCodec::Plain)),
                (ColumnType::Str, Some(StrColumnCodec::Dictionary)),
                (ColumnType::Bool, None),
            ]
        );
    }
}

#[cfg(not(feature = "plain_codec"))]
#[test]
fn test_merge_columnar_required_plain_without_feature_returns_error() {
    let columnar = make_text_columnar_single_column("texts", StrColumnCodec::Dictionary, &[&["a"]]);
    let columnars = &[&columnar];
    let required_columns = [(
        "texts".to_string(),
        ColumnTypeAndCodec::Str(StrColumnCodec::Plain),
    )];
    let mut buffer: Vec<u8> = Vec::new();
    let merge_error = crate::columnar::merge_columnar_with_codecs(
        columnars,
        &required_columns,
        MergeRowOrder::Stack(StackMergeOrder::stack(columnars)),
        &mut buffer,
    )
    .unwrap_err();
    assert_eq!(merge_error.kind(), io::ErrorKind::InvalidInput);
}

/// Warmup code reads all the columns of a JSON path with a single read of their covering
/// slice. This relies on these columns being contiguous, in a merged columnar too.
#[test]
fn test_merge_columnar_keeps_subpath_columns_contiguous() {
    use common::HasLen;
    use common::file_slice::FileSlice;
    use common::json_path_writer::JSON_PATH_SEGMENT_SEP;

    fn make_json_columnar(key_ids: &[usize]) -> ColumnarReader {
        let mut columnar_writer = ColumnarWriter::default();
        // Columns sorting right before and after the `attributes` columns.
        columnar_writer.record_str(0, "attribute", "before");
        columnar_writer.record_str(0, "attributez", "after");
        columnar_writer.record_numerical(0, "attributes", NumericalValue::U64(1));
        for &key_id in key_ids {
            let column_name = format!("attributes{}key{key_id}", JSON_PATH_SEGMENT_SEP as char);
            // Two types for some keys, so a key can have several columns.
            columnar_writer.record_str(0, &column_name, "value");
            if key_id % 3 == 0 {
                columnar_writer.record_numerical(0, &column_name, NumericalValue::I64(-1));
            }
        }
        let mut buffer: Vec<u8> = Vec::new();
        columnar_writer.serialize(1, None, &mut buffer).unwrap();
        ColumnarReader::open(buffer).unwrap()
    }

    let even_key_ids: Vec<usize> = (0..40).step_by(2).collect();
    let low_key_ids: Vec<usize> = (0..20).collect();
    let columnar1 = make_json_columnar(&even_key_ids);
    let columnar2 = make_json_columnar(&low_key_ids);
    let columnars = &[&columnar1, &columnar2];
    let mut buffer = Vec::new();
    merge_columnar(
        columnars,
        &[],
        MergeRowOrder::Stack(StackMergeOrder::stack(columnars)),
        &mut buffer,
    )
    .unwrap();
    let merged_columnar = ColumnarReader::open(buffer).unwrap();

    let mut column_slices: Vec<FileSlice> = merged_columnar
        .read_columns("attributes")
        .unwrap()
        .iter()
        .map(|column_handle| column_handle.file_slice().clone())
        .collect();
    assert_eq!(column_slices.len(), 1);
    let subpath_column_handles = merged_columnar.read_subpath_columns("attributes").unwrap();
    // 30 distinct keys, 10 of which also have a numerical column.
    assert_eq!(subpath_column_handles.len(), 40);
    for column_handle in &subpath_column_handles {
        column_slices.push(column_handle.file_slice().clone());
    }
    let total_num_bytes: usize = column_slices
        .iter()
        .map(|file_slice| file_slice.len())
        .sum();
    let covering_slice = FileSlice::covering_slice(&column_slices).unwrap();
    // No gap between the columns.
    assert_eq!(covering_slice.len(), total_num_bytes);
}
