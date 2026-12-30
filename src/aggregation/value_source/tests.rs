use std::sync::Arc;

use columnar::ColumnType;
use common::StrictlySortedU32Slice;

use super::*;
use crate::SegmentReader;

#[derive(Debug)]
pub(crate) struct Constant(u64);

impl ValueSource for Constant {
    fn column_type(&self) -> ColumnType {
        ColumnType::U64
    }

    fn load_block<'a>(
        &mut self,
        docs: StrictlySortedU32Slice<'a>,
        buffers: &'a mut ValueSourceBuffers,
    ) -> DocValueBlock<'a> {
        let values: &'a mut Vec<u64> = buffers.values.borrow_cleared();
        values.resize(docs.len(), self.0);
        DocValueBlock::Full { docs, values }
    }
}

pub(crate) struct ConstantProvider(pub u64);

impl ValueSourceProvider for ConstantProvider {
    fn for_segment(
        &self,
        _reader: &SegmentReader,
        _allowed_column_types: Option<&[ColumnType]>,
    ) -> crate::Result<Option<Box<dyn ValueSource>>> {
        Ok(Some(Box::new(Constant(self.0))))
    }
}
fn index_with_scores(scores: &[u64]) -> crate::Index {
    use crate::schema::{Schema, FAST};
    let mut builder = Schema::builder();
    let score = builder.add_u64_field("score", FAST);
    let index = crate::Index::create_in_ram(builder.build());
    let mut writer = index.writer_for_tests().unwrap();
    for &value in scores {
        writer.add_document(crate::doc!(score => value)).unwrap();
    }
    writer.commit().unwrap();
    index
}

fn run_agg(index: &crate::Index, aggs: serde_json::Value) -> serde_json::Value {
    let mut registry = ValueSourceRegistry::default();
    registry.register("computed", Arc::new(ConstantProvider(1u64)));
    run_agg_with_registry(index, aggs, registry)
}

fn run_agg_with_registry(
    index: &crate::Index,
    aggs: serde_json::Value,
    registry: ValueSourceRegistry,
) -> serde_json::Value {
    use crate::aggregation::agg_req::Aggregations;
    use crate::aggregation::{AggContextParams, AggregationCollector};
    use crate::query::AllQuery;

    let context = AggContextParams::default().with_value_sources(Arc::new(registry));
    let aggs: Aggregations = serde_json::from_value(aggs).unwrap();
    let collector = AggregationCollector::from_aggs(aggs, context);
    let searcher = index.reader().unwrap().searcher();
    let result = searcher.search(&AllQuery, &collector).unwrap();
    serde_json::to_value(result).unwrap()
}

#[test]
fn test_metric_over_registered_source() {
    let index = index_with_scores(&[10, 20, 30, 40]);
    let result = run_agg(
        &index,
        serde_json::json!({ "s": { "stats": { "field": "computed" } } }),
    );
    // Every document contributes exactly 1.
    assert_eq!(result["s"]["count"], 4);
    assert_eq!(result["s"]["sum"], 4.0);
    assert_eq!(result["s"]["avg"], 1.0);
    assert_eq!(result["s"]["min"], 1.0);
    assert_eq!(result["s"]["max"], 1.0);
}

#[test]
fn test_registered_source_as_sub_aggregation_of_terms() {
    let index = index_with_scores(&[7, 7, 7, 9]);
    let result = run_agg(
        &index,
        serde_json::json!({
            "by_score": {
                "terms": { "field": "score" },
                "aggs": { "s": { "sum": { "field": "computed" } } }
            }
        }),
    );
    let buckets = result["by_score"]["buckets"].as_array().unwrap();
    assert_eq!(buckets.len(), 2);
    assert_eq!(buckets[0]["key"], 7.0);
    assert_eq!(buckets[0]["doc_count"], 3);
    assert_eq!(buckets[0]["s"]["value"], 3.0);
    assert_eq!(buckets[1]["key"], 9.0);
    assert_eq!(buckets[1]["doc_count"], 1);
    assert_eq!(buckets[1]["s"]["value"], 1.0);
}

/// A constant source of an arbitrary type.
#[derive(Debug)]
struct TypedConstant {
    column_type: ColumnType,
    value: u64,
}

impl ValueSource for TypedConstant {
    fn column_type(&self) -> ColumnType {
        self.column_type
    }

    fn load_block<'a>(
        &mut self,
        docs: StrictlySortedU32Slice<'a>,
        buffers: &'a mut ValueSourceBuffers,
    ) -> DocValueBlock<'a> {
        let values: &'a mut Vec<u64> = buffers.values.borrow_cleared();
        values.resize(docs.len(), self.value);
        DocValueBlock::Full { docs, values }
    }
}

struct TypedConstantProvider {
    column_type: ColumnType,
    value: u64,
}

impl ValueSourceProvider for TypedConstantProvider {
    fn for_segment(
        &self,
        _reader: &SegmentReader,
        _allowed_column_types: Option<&[ColumnType]>,
    ) -> crate::Result<Option<Box<dyn ValueSource>>> {
        Ok(Some(Box::new(TypedConstant {
            column_type: self.column_type,
            value: self.value,
        })))
    }
}

fn try_run_agg(
    index: &crate::Index,
    aggs: serde_json::Value,
    context: crate::aggregation::AggContextParams,
) -> crate::Result<serde_json::Value> {
    use crate::aggregation::agg_req::Aggregations;
    use crate::aggregation::AggregationCollector;
    use crate::query::AllQuery;

    let aggs: Aggregations = serde_json::from_value(aggs).unwrap();
    let collector = AggregationCollector::from_aggs(aggs, context);
    let searcher = index.reader().unwrap().searcher();
    let result = searcher.search(&AllQuery, &collector)?;
    Ok(serde_json::to_value(result).unwrap())
}

#[test]
fn test_composite_and_multi_terms_reject_registered_source() {
    let index = index_with_scores(&[10, 20]);
    let provider = TypedConstantProvider {
        column_type: ColumnType::U64,
        value: 1,
    };
    let mut registry = ValueSourceRegistry::default();
    registry.register("score", Arc::new(provider));
    let context =
        crate::aggregation::AggContextParams::default().with_value_sources(Arc::new(registry));
    let composite = serde_json::json!({
        "c": {
            "composite": { "size": 10, "sources": [{ "s": { "terms": { "field": "score" } } }] }
        }
    });
    let err = try_run_agg(&index, composite, context.clone()).unwrap_err();
    assert!(
        err.to_string().contains("composite does not support"),
        "{err}"
    );
    let multi_terms = serde_json::json!({
        "m": { "multi_terms": { "terms": [{ "field": "score" }] } }
    });
    let err = try_run_agg(&index, multi_terms, context).unwrap_err();
    assert!(
        err.to_string().contains("multi_terms does not support"),
        "{err}"
    );
}

#[test]
fn test_is_contiguous() {
    assert!(!is_contiguous(
        StrictlySortedU32Slice::try_new(&[]).unwrap()
    ));
    assert!(is_contiguous(
        StrictlySortedU32Slice::try_new(&[5]).unwrap()
    ));
    assert!(is_contiguous(
        StrictlySortedU32Slice::try_new(&[5, 6, 7, 8]).unwrap()
    ));
    assert!(is_contiguous(
        StrictlySortedU32Slice::try_new(&[0, 1, 2]).unwrap()
    ));
    assert!(!is_contiguous(
        StrictlySortedU32Slice::try_new(&[5, 7, 8]).unwrap()
    ));
    assert!(!is_contiguous(
        StrictlySortedU32Slice::try_new(&[0, 1, 3]).unwrap()
    ));
}

/// A computed `Str` source without any value. It returns an empty dictionary, as required by
/// `ValueSource::term_dictionary`.
struct EmptyStrValueSource(columnar::Dictionary);

impl std::fmt::Debug for EmptyStrValueSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EmptyStrValueSource").finish()
    }
}

impl ValueSource for EmptyStrValueSource {
    fn column_type(&self) -> ColumnType {
        ColumnType::Str
    }

    fn load_block<'a>(
        &mut self,
        docs: StrictlySortedU32Slice<'a>,
        buffers: &'a mut ValueSourceBuffers,
    ) -> DocValueBlock<'a> {
        DocValueBlock::Optional {
            requested_docs: docs,
            docs: buffers.doc_ids.borrow_cleared(),
            values: buffers.values.borrow_cleared(),
        }
    }

    fn term_dictionary(&self) -> Option<&dyn ValueSourceDictionary> {
        Some(&self.0)
    }
}

struct EmptyStrValueSourceProvider;

impl ValueSourceProvider for EmptyStrValueSourceProvider {
    fn for_segment(
        &self,
        _reader: &SegmentReader,
        _allowed_column_types: Option<&[ColumnType]>,
    ) -> crate::Result<Option<Box<dyn ValueSource>>> {
        Ok(Some(Box::new(EmptyStrValueSource(
            columnar::Dictionary::empty(),
        ))))
    }
}

#[test]
fn test_empty_computed_str_source() {
    let index = index_with_scores(&[1, 2, 3]);
    let mut registry = ValueSourceRegistry::default();
    registry.register("empty_str", Arc::new(EmptyStrValueSourceProvider));
    let result = run_agg_with_registry(
        &index,
        serde_json::json!({
            "card": { "cardinality": { "field": "empty_str" } },
            "by_term": { "terms": { "field": "empty_str" } }
        }),
        registry,
    );
    assert_eq!(result["card"]["value"], 0.0);
    assert_eq!(result["by_term"]["buckets"].as_array().unwrap().len(), 0);
}

#[test]
fn test_cardinality_on_absent_field_with_str_missing() {
    let index = index_with_scores(&[1, 2, 3]);
    let result = run_agg_with_registry(
        &index,
        serde_json::json!({
            "card": { "cardinality": { "field": "absent", "missing": "foo" } }
        }),
        ValueSourceRegistry::default(),
    );
    assert_eq!(result["card"]["value"], 1.0);
}

/// A full column with the given values, in their monotonic `u64` mapping.
fn full_column(values: &[u64]) -> Column<u64> {
    use columnar::column_index::ColumnIndex;
    use columnar::column_values::{
        serialize_and_load_u64_based_column_values, ALL_U64_CODEC_TYPES,
    };
    Column {
        index: ColumnIndex::Full,
        values: serialize_and_load_u64_based_column_values::<u64>(&values, &ALL_U64_CODEC_TYPES),
    }
}

#[test]
fn test_as_physical_column_distinguishes_the_two_kinds() {
    let column: Box<dyn ValueSource> = Box::new((full_column(&[5, 6, 7]), ColumnType::U64));
    assert!(column.as_physical_column().is_some());
    assert_eq!(column.bounds(), Some((5, 7)));

    let computed: Box<dyn ValueSource> = Box::new(Constant(1));
    assert!(computed.as_physical_column().is_none());
    // No global view of a computed source, so no bounds and no bounds-driven fast paths.
    assert_eq!(computed.bounds(), None);
}

/// A computed multivalued source, which relies on the default `load_values`.
#[derive(Debug)]
struct MultivaluedSource(Vec<(DocId, u64)>);

impl ValueSource for MultivaluedSource {
    fn column_type(&self) -> ColumnType {
        ColumnType::U64
    }

    fn load_block<'a>(
        &mut self,
        docs: StrictlySortedU32Slice<'a>,
        buffers: &'a mut ValueSourceBuffers,
    ) -> DocValueBlock<'a> {
        let doc_ids: &'a mut Vec<DocId> = buffers.doc_ids.borrow_cleared();
        let values: &'a mut Vec<u64> = buffers.values.borrow_cleared();
        for &(doc, value) in &self.0 {
            if docs.contains(&doc) {
                doc_ids.push(doc);
                values.push(value);
            }
        }
        DocValueBlock::Multivalued {
            requested_docs: docs,
            docs: doc_ids,
            values,
        }
    }
}

/// Checks `load_block` and `load_values` on each kind of source, with buffers holding stale data.
#[test]
fn test_load_block_and_load_values() {
    use columnar::column_index::{ColumnIndex, MultiValueIndex, OptionalIndex};

    let docs = StrictlySortedU32Slice::try_new(&[0, 1, 2, 3]).unwrap();
    let column = |index: ColumnIndex| Column {
        index,
        values: full_column(&[10, 20, 20, 30]).values,
    };
    let full = column(ColumnIndex::Full);
    let optional = column(OptionalIndex::for_test(4, &[1, 3]).into());
    // Doc 0 has the value 10, doc 2 has 20, 20, and 30.
    let multivalued = column(MultiValueIndex::for_test(&[0, 1, 1, 4, 4]).into());
    let multivalued_pairs: &[(DocId, u64)] = &[(0, 10), (2, 20), (2, 20), (2, 30)];
    let computed = MultivaluedSource(multivalued_pairs.to_vec());

    // (source, expected (doc, value) pairs, expected number of docs without a value)
    type TestCase<'a> = (Box<dyn ValueSource>, &'a [(DocId, u64)], usize);
    let cases: [TestCase; 4] = [
        (
            Box::new((full, ColumnType::U64)),
            &[(0, 10), (1, 20), (2, 20), (3, 30)],
            0,
        ),
        (
            Box::new((optional, ColumnType::U64)),
            &[(1, 10), (3, 20)],
            2,
        ),
        (
            Box::new((multivalued, ColumnType::U64)),
            multivalued_pairs,
            2,
        ),
        (Box::new(computed), multivalued_pairs, 2),
    ];
    // The sources must not rely on empty buffers.
    let mut buffers = ValueSourceBuffers::default();
    for (mut source, expected_pairs, expected_num_missing) in cases {
        let expected_values: Vec<u64> = expected_pairs.iter().map(|(_, value)| *value).collect();
        let mut expected_distinct_pairs: Vec<(DocId, u64)> = expected_pairs.to_vec();
        expected_distinct_pairs.dedup();

        for _ in 0..2 {
            let doc_values: DocValues = source
                .load_block(docs, &mut buffers)
                .into_distinct_doc_values(None);
            assert_eq!(
                doc_values.iter().collect::<Vec<_>>(),
                expected_distinct_pairs
            );
            let loaded: LoadedValues = source.load_values(docs, &mut buffers);
            assert_eq!(loaded.values, expected_values);
            assert_eq!(loaded.num_docs_without_value, expected_num_missing);
        }
    }
}

#[test]
fn test_load_block_contiguous_and_gather_match() {
    let vals: Vec<u64> = (0..200u64).map(|i| i * 7 + 3).collect();
    let column = full_column(&vals);
    let mut buffers = ValueSourceBuffers::default();
    let mut check = |docs: &[DocId]| {
        let doc_values: DocValues = (&column, ColumnType::U64)
            .load_block(StrictlySortedU32Slice::try_new(docs).unwrap(), &mut buffers)
            .into_distinct_doc_values(None);
        let expected: Vec<(DocId, u64)> =
            docs.iter().map(|&doc| (doc, vals[doc as usize])).collect();
        assert_eq!(doc_values.iter().collect::<Vec<_>>(), expected);
    };
    // Contiguous block -> get_range fast path.
    check(&(10..74).collect::<Vec<u32>>());
    // Non-contiguous block -> get_vals gather path.
    check(&[0, 5, 9, 100, 199]);
    // Single doc and full span.
    check(&[42]);
    check(&(0..200).collect::<Vec<u32>>());
}
