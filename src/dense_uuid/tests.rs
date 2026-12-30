use std::ops::Bound;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use columnar::{Column, ColumnValues};
use common::{BinarySerializable, HasLen};
use uuid::Uuid;

use super::plugin::FORMAT_VERSION;
use super::reader::DenseUuidEncoder;
use super::*;
use crate::collector::sort_key::SortByErasedType;
use crate::collector::{Count, TopDocs};
use crate::index::SegmentComponent;
use crate::indexer::NoMergePolicy;
use crate::query::{AllQuery, ExistsQuery, QueryParser, RangeQuery, TermQuery, TermSetQuery};
use crate::schema::{
    IndexRecordOption, OwnedValue, Schema, TantivyDocument, Term, Value, FAST, STORED, TEXT,
};
use crate::{Document, Index, IndexSettings, IndexSortByField, IndexWriter, Order};

/// Deterministic provider returning pre-configured starting IDs for each finalized segment.
struct FixedStartsProvider {
    starts: Vec<u128>,
    next: AtomicUsize,
}

impl FixedStartsProvider {
    fn new(starts: Vec<u128>) -> Arc<Self> {
        Arc::new(Self {
            starts,
            next: AtomicUsize::new(0),
        })
    }
}

impl IdStartProvider for FixedStartsProvider {
    fn next_id_start(&self, _num_docs: u32) -> crate::Result<u128> {
        let idx = self.next.fetch_add(1, Ordering::SeqCst);
        Ok(self.starts[idx])
    }
}

#[test]
fn test_random_provider_produces_valid_v4_and_re_seeds_on_carry() {
    let provider = RandomIdStartProvider::new();
    let a = provider.next_id_start(10).unwrap();
    let b = provider.next_id_start(5).unwrap();
    assert_eq!(b, a + 10);
    for offset in 0..15u128 {
        let u = Uuid::from_u128(a + offset);
        assert_eq!(u.get_version_num(), 4);
        assert_eq!(u.get_variant(), uuid::Variant::RFC4122);
    }

    // Force carry past bit 47 -> provider re-seeds with a fresh valid v4 UUID.
    {
        let mut next = provider.next.lock().unwrap();
        *next = (*next & !NODE_MASK) | (NODE_MASK - 2);
    }
    let c = provider.next_id_start(10).unwrap();
    for offset in 0..10u128 {
        let u = Uuid::from_u128(c + offset);
        assert_eq!(u.get_version_num(), 4);
        assert_eq!(u.get_variant(), uuid::Variant::RFC4122);
    }
}

#[test]
fn test_dense_uuid_fast_field_docstore_and_search() -> crate::Result<()> {
    let mut schema_builder = Schema::builder();
    let id_field = schema_builder.add_dense_uuid_field("id");
    let title_field = schema_builder.add_text_field("title", TEXT | STORED);
    let schema = schema_builder.build();

    let base: u128 = 0x0011_2233_4455_4677_8899_aabb_ccdd_0000;
    let index = Index::builder()
        .schema(schema.clone())
        .id_start_provider(FixedStartsProvider::new(vec![base]))
        .create_in_ram()?;

    let mut writer: IndexWriter = index.writer_with_num_threads(1, 15_000_000)?;
    writer.add_document(doc!(title_field => "alpha"))?;
    writer.add_document(doc!(title_field => "beta"))?;
    writer.add_document(doc!(title_field => "gamma"))?;
    writer.commit()?;

    let reader = index.reader()?;
    let searcher = reader.searcher();
    let seg = &searcher.segment_readers()[0];

    // Stored only in `.uuid`, not in `.fast` columnar file.
    assert!(seg.fast_fields().columnar().read_columns("id")?.is_empty());
    assert_eq!(seg.open_read(SegmentComponent::DenseUuid)?.len(), 38);

    // Column<u128> fast field access + batch get_vals.
    let col: Column<u128> = seg.fast_fields().dense_uuid("id")?;
    assert_eq!(col.values.num_vals(), 3);
    assert_eq!(col.first(0), Some(base));
    assert_eq!(col.first(1), Some(base + 1));
    assert_eq!(col.first(2), Some(base + 2));
    let mut batch = [0u128; 2];
    col.values.get_vals(&[0, 2], &mut batch);
    assert_eq!(batch, [base, base + 2]);

    // Doc store injects the ID field on `doc()` and `StoreReader::iter()`.
    let doc1: TantivyDocument = searcher.doc(crate::DocAddress::new(0, 1))?;
    assert_eq!(
        doc1.get_first(id_field).and_then(|v| v.as_dense_uuid()),
        Some(base + 1)
    );
    assert_eq!(
        doc1.get_first(title_field).and_then(|v| v.as_str()),
        Some("beta")
    );
    let json_str = doc1.to_json(&schema);
    assert!(json_str.contains(&format_dense_uuid(base + 1)));

    let store_reader = seg.get_store_reader(1)?;
    let iter_ids: Vec<u128> = store_reader
        .iter::<TantivyDocument>(None)
        .map(|d| {
            d.unwrap()
                .get_first(id_field)
                .unwrap()
                .as_dense_uuid()
                .unwrap()
        })
        .collect();
    assert_eq!(iter_ids, vec![base, base + 1, base + 2]);

    // TermQuery (scored and count).
    let q = TermQuery::new(
        Term::from_field_dense_uuid(id_field, base + 2),
        IndexRecordOption::Basic,
    );
    let hits = searcher.search(&q, &TopDocs::with_limit(10).order_by_score())?;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].1.doc_id, 2);
    assert_eq!(searcher.search(&q, &Count)?, 1);

    let missing = TermQuery::new(
        Term::from_field_dense_uuid(id_field, base + 99),
        IndexRecordOption::Basic,
    );
    assert_eq!(searcher.search(&missing, &Count)?, 0);

    // TermSetQuery.
    let set_q = TermSetQuery::new([
        Term::from_field_dense_uuid(id_field, base),
        Term::from_field_dense_uuid(id_field, base + 2),
        Term::from_field_dense_uuid(id_field, base + 50),
    ]);
    let set_hits = searcher.search(&set_q, &TopDocs::with_limit(10).order_by_score())?;
    let mut set_docs: Vec<u32> = set_hits.into_iter().map(|(_, a)| a.doc_id).collect();
    set_docs.sort_unstable();
    assert_eq!(set_docs, vec![0, 2]);

    // RangeQuery (inclusive & exclusive).
    let range_q = RangeQuery::new(
        Bound::Included(Term::from_field_dense_uuid(id_field, base + 1)),
        Bound::Excluded(Term::from_field_dense_uuid(id_field, base + 3)),
    );
    assert_eq!(searcher.search(&range_q, &Count)?, 2);

    // ExistsQuery.
    let exists_q = ExistsQuery::new("id".to_string(), false);
    assert_eq!(searcher.search(&exists_q, &Count)?, 3);

    // QueryParser (hyphenated UUID + 32-char hex + range).
    let parser = QueryParser::for_index(&index, vec![title_field]);
    let parsed = parser.parse_query(&format!("id:{}", format_dense_uuid(base + 1)))?;
    assert_eq!(searcher.search(&parsed, &Count)?, 1);
    let hex_query = parser.parse_query(&format!("id:{:032x}", base + 2))?;
    assert_eq!(searcher.search(&hex_query, &Count)?, 1);
    let parsed_range = parser.parse_query(&format!(
        "id:[{} TO {}]",
        format_dense_uuid(base),
        format_dense_uuid(base + 1)
    ))?;
    assert_eq!(searcher.search(&parsed_range, &Count)?, 2);

    // Parse JSON ignores user-supplied DenseUuid values.
    let parsed_doc =
        TantivyDocument::parse_json(&schema, r#"{"id": "ignored", "title": "delta"}"#)?;
    assert!(parsed_doc.get_first(id_field).is_none());

    Ok(())
}

#[test]
fn test_merge_reorders_and_coalesces_contiguous_ranges() -> crate::Result<()> {
    let mut schema_builder = Schema::builder();
    let id_field = schema_builder.add_dense_uuid_field("id");
    let title_field = schema_builder.add_text_field("title", TEXT | STORED);
    let schema = schema_builder.build();

    let starts = vec![105u128, 100u128, 103u128];
    let index = Index::builder()
        .schema(schema)
        .id_start_provider(FixedStartsProvider::new(starts))
        .create_in_ram()?;

    let mut writer: IndexWriter = index.writer_with_num_threads(1, 15_000_000)?;
    writer.set_merge_policy(Box::new(NoMergePolicy));

    writer.add_document(doc!(title_field => "d105"))?;
    writer.add_document(doc!(title_field => "d106"))?;
    writer.commit()?;

    writer.add_document(doc!(title_field => "d100"))?;
    writer.add_document(doc!(title_field => "d101"))?;
    writer.add_document(doc!(title_field => "d102"))?;
    writer.commit()?;

    writer.add_document(doc!(title_field => "d103"))?;
    writer.add_document(doc!(title_field => "d104"))?;
    writer.commit()?;

    let seg_ids = index.searchable_segment_ids()?;
    assert_eq!(seg_ids.len(), 3);
    writer.merge(&seg_ids).wait()?;

    let reader = index.reader()?;
    let searcher = reader.searcher();
    assert_eq!(searcher.segment_readers().len(), 1);
    let seg = &searcher.segment_readers()[0];

    let du = seg.dense_uuid_reader(id_field).unwrap();
    assert_eq!(du.id_starts(), &[100]);
    assert_eq!(
        du.runs(),
        &[DenseUuidRun {
            start_idx: 0,
            is_alive: true,
            len: 7,
        }]
    );

    for id in 100u128..107 {
        let q = TermQuery::new(
            Term::from_field_dense_uuid(id_field, id),
            IndexRecordOption::Basic,
        );
        let hits = searcher.search(&q, &TopDocs::with_limit(5).order_by_score())?;
        assert_eq!(hits.len(), 1);
        let doc: TantivyDocument = searcher.doc(hits[0].1)?;
        assert_eq!(
            doc.get_first(title_field).and_then(|v| v.as_str()),
            Some(format!("d{id}").as_str())
        );
        assert_eq!(
            doc.get_first(id_field).and_then(|v| v.as_dense_uuid()),
            Some(id)
        );
    }

    Ok(())
}

#[test]
fn test_delete_by_dense_uuid_and_merge_with_deletes() -> crate::Result<()> {
    let mut schema_builder = Schema::builder();
    let id_field = schema_builder.add_dense_uuid_field("id");
    let title_field = schema_builder.add_text_field("title", TEXT | STORED);
    let schema = schema_builder.build();

    let a = 1_000_000_000_000u128;
    let b = 5_000_000_000_000u128;
    let index = Index::builder()
        .schema(schema)
        .id_start_provider(FixedStartsProvider::new(vec![a, b]))
        .create_in_ram()?;

    let mut writer: IndexWriter = index.writer_with_num_threads(1, 15_000_000)?;
    writer.set_merge_policy(Box::new(NoMergePolicy));

    for i in 0..5 {
        writer.add_document(doc!(title_field => format!("a{i}")))?;
    }
    writer.commit()?;

    for i in 0..3 {
        writer.add_document(doc!(title_field => format!("b{i}")))?;
    }
    writer.commit()?;

    writer.delete_term(Term::from_field_dense_uuid(id_field, a + 2));
    writer.delete_term(Term::from_field_dense_uuid(id_field, b));
    writer.commit()?;

    let seg_ids = index.searchable_segment_ids()?;
    writer.merge(&seg_ids).wait()?;

    let reader = index.reader()?;
    let searcher = reader.searcher();
    let seg = &searcher.segment_readers()[0];
    let du = seg.dense_uuid_reader(id_field).unwrap();
    assert_eq!(du.id_starts(), &[a, b + 1]);
    assert_eq!(
        du.runs(),
        &[
            DenseUuidRun {
                start_idx: 0,
                is_alive: true,
                len: 2,
            },
            DenseUuidRun {
                start_idx: 0,
                is_alive: false,
                len: 1,
            },
            DenseUuidRun {
                start_idx: 0,
                is_alive: true,
                len: 2,
            },
            DenseUuidRun {
                start_idx: 1,
                is_alive: true,
                len: 2,
            },
        ]
    );

    for deleted in [a + 2, b] {
        let q = TermQuery::new(
            Term::from_field_dense_uuid(id_field, deleted),
            IndexRecordOption::Basic,
        );
        assert_eq!(searcher.search(&q, &Count)?, 0);
    }
    for (id, expected) in [
        (a, "a0"),
        (a + 1, "a1"),
        (a + 3, "a3"),
        (a + 4, "a4"),
        (b + 1, "b1"),
        (b + 2, "b2"),
    ] {
        let q = TermQuery::new(
            Term::from_field_dense_uuid(id_field, id),
            IndexRecordOption::Basic,
        );
        let hits = searcher.search(&q, &TopDocs::with_limit(5).order_by_score())?;
        assert_eq!(hits.len(), 1);
        let doc: TantivyDocument = searcher.doc(hits[0].1)?;
        assert_eq!(doc.get_first(title_field).unwrap().as_str(), Some(expected));
    }

    let desc = searcher.search(
        &AllQuery,
        &TopDocs::with_limit(10).order_by((SortByErasedType::Field("id".into()), Order::Desc)),
    )?;
    let desc_ids: Vec<OwnedValue> = desc.into_iter().map(|(k, _)| k).collect();
    assert_eq!(
        desc_ids,
        vec![
            OwnedValue::DenseUuid(b + 2),
            OwnedValue::DenseUuid(b + 1),
            OwnedValue::DenseUuid(a + 4),
            OwnedValue::DenseUuid(a + 3),
            OwnedValue::DenseUuid(a + 1),
            OwnedValue::DenseUuid(a),
        ]
    );

    Ok(())
}

#[test]
fn test_dense_uuid_with_sort_by_field_interleaved_merge_and_deletes() -> crate::Result<()> {
    let mut schema_builder = Schema::builder();
    let id_field = schema_builder.add_dense_uuid_field("id");
    let ts_field = schema_builder.add_u64_field("ts", FAST | STORED);
    let title_field = schema_builder.add_text_field("title", TEXT | STORED);
    let schema = schema_builder.build();

    // Sorting by the DenseUuid field itself is still rejected.
    let bad = Index::builder()
        .schema(schema.clone())
        .settings(IndexSettings {
            sort_by_field: Some(IndexSortByField {
                field: "id".to_string(),
                order: Order::Asc,
            }),
            ..Default::default()
        })
        .create_in_ram();
    assert!(bad.is_err());

    let a = 10_000_000_000_000u128;
    let b = 20_000_000_000_000u128;
    let index = Index::builder()
        .schema(schema)
        .settings(IndexSettings {
            sort_by_field: Some(IndexSortByField {
                field: "ts".to_string(),
                order: Order::Asc,
            }),
            ..Default::default()
        })
        .id_start_provider(FixedStartsProvider::new(vec![a, b]))
        .create_in_ram()?;

    let mut writer: IndexWriter = index.writer_with_num_threads(1, 15_000_000)?;
    writer.set_merge_policy(Box::new(NoMergePolicy));

    for (ts, label) in [
        (40u64, "a3"),
        (10, "a0"),
        (60, "a5"),
        (20, "a1"),
        (50, "a4"),
        (30, "a2"),
    ] {
        writer.add_document(doc!(ts_field => ts, title_field => label))?;
    }
    writer.commit()?;

    for (ts, label) in [(55u64, "b3"), (25, "b0"), (27, "b2"), (26, "b1")] {
        writer.add_document(doc!(ts_field => ts, title_field => label))?;
    }
    writer.commit()?;

    writer.delete_term(Term::from_field_dense_uuid(id_field, a + 2));
    writer.delete_term(Term::from_field_dense_uuid(id_field, a + 3));
    writer.commit()?;

    let seg_ids = index.searchable_segment_ids()?;
    writer.merge(&seg_ids).wait()?;

    let reader = index.reader()?;
    let searcher = reader.searcher();
    assert_eq!(searcher.segment_readers().len(), 1);
    let seg = &searcher.segment_readers()[0];
    let du = seg.dense_uuid_reader(id_field).unwrap();

    assert_eq!(du.id_starts(), &[a, b]);
    assert_eq!(
        du.runs(),
        &[
            DenseUuidRun {
                start_idx: 0,
                is_alive: true,
                len: 2,
            },
            DenseUuidRun {
                start_idx: 1,
                is_alive: true,
                len: 3,
            },
            DenseUuidRun {
                start_idx: 0,
                is_alive: false,
                len: 2,
            },
            DenseUuidRun {
                start_idx: 0,
                is_alive: true,
                len: 1,
            },
            DenseUuidRun {
                start_idx: 1,
                is_alive: true,
                len: 1,
            },
            DenseUuidRun {
                start_idx: 0,
                is_alive: true,
                len: 1,
            },
        ]
    );

    let expected = [
        (0u32, a, "a0"),
        (1, a + 1, "a1"),
        (2, b, "b0"),
        (3, b + 1, "b1"),
        (4, b + 2, "b2"),
        (5, a + 4, "a4"),
        (6, b + 3, "b3"),
        (7, a + 5, "a5"),
    ];

    let mut cursor = du.cursor();
    let col = seg.fast_fields().dense_uuid("id")?;
    let doc_ids: Vec<u32> = expected.iter().map(|&(d, _, _)| d).collect();
    let mut batch = vec![0u128; expected.len()];
    col.values.get_vals(&doc_ids, &mut batch);

    for (i, &(doc_id, id, label)) in expected.iter().enumerate() {
        assert_eq!(cursor.get(doc_id), id);
        assert_eq!(batch[i], id);
        assert_eq!(du.find_doc_id(id), Some(doc_id));

        let q = TermQuery::new(
            Term::from_field_dense_uuid(id_field, id),
            IndexRecordOption::Basic,
        );
        let hits = searcher.search(&q, &TopDocs::with_limit(5).order_by_score())?;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].1.doc_id, doc_id);
        let doc: TantivyDocument = searcher.doc(hits[0].1)?;
        assert_eq!(doc.get_first(title_field).unwrap().as_str(), Some(label));
        assert_eq!(doc.get_first(id_field).unwrap().as_dense_uuid(), Some(id));
    }

    for deleted in [a + 2, a + 3] {
        assert_eq!(du.find_doc_id(deleted), None);
    }

    let asc = searcher.search(
        &AllQuery,
        &TopDocs::with_limit(10).order_by((SortByErasedType::Field("id".into()), Order::Asc)),
    )?;
    let asc_ids: Vec<OwnedValue> = asc.into_iter().map(|(k, _)| k).collect();
    assert_eq!(
        asc_ids,
        vec![
            OwnedValue::DenseUuid(a),
            OwnedValue::DenseUuid(a + 1),
            OwnedValue::DenseUuid(a + 4),
            OwnedValue::DenseUuid(a + 5),
            OwnedValue::DenseUuid(b),
            OwnedValue::DenseUuid(b + 1),
            OwnedValue::DenseUuid(b + 2),
            OwnedValue::DenseUuid(b + 3),
        ]
    );

    Ok(())
}

#[test]
fn test_dead_run_does_not_hide_alive_id_in_later_group() {
    let mut enc = DenseUuidEncoder::new();
    for id in [100u128, 105, 103] {
        enc.push_range(id, 1).unwrap();
    }
    let du = Arc::new(enc.finish().unwrap());
    assert_eq!(du.find_doc_id(100), Some(0));
    assert_eq!(du.find_doc_id(105), Some(1));
    assert_eq!(du.find_doc_id(103), Some(2));
    assert_eq!(du.find_doc_id(102), None);
}

#[test]
fn test_unsorted_ranges_lookup_and_range_query() {
    let a = 500_000_000_000u128;
    let b = 100_000_000_000u128;
    let c = 300_000_000_000u128;
    let du = DenseUuidReader::from_ranges(vec![(a, 3), (b, 4), (c, 2)]);
    assert_eq!(du.max_doc(), 9);
    assert_eq!(du.min_value(), b);
    assert_eq!(du.max_value(), a + 2);

    for doc_id in 0..9u32 {
        let id = du.get(doc_id);
        assert_eq!(du.find_doc_id(id), Some(doc_id));
    }
    assert_eq!(du.find_doc_id(b - 1), None);
    assert_eq!(du.find_doc_id(b + 4), None);
    assert_eq!(du.find_doc_id(a + 3), None);

    let mut hits = Vec::new();
    du.find_doc_ids_in_range((b + 2)..=a, 0..9, &mut hits);
    assert_eq!(hits, vec![0, 5, 6, 7, 8]);
}

#[test]
fn test_deserialize_rejects_corrupt_bytes() {
    assert!(deserialize_dense_uuids(&mut &[99u8][..]).is_err());

    let mut buf = Vec::new();
    FORMAT_VERSION.serialize(&mut buf).unwrap();
    1u32.serialize(&mut buf).unwrap();
    0u32.serialize(&mut buf).unwrap();
    1u16.serialize(&mut buf).unwrap();
    100u128.serialize(&mut buf).unwrap();
    1u32.serialize(&mut buf).unwrap();
    0u16.serialize(&mut buf).unwrap();
    2u8.serialize(&mut buf).unwrap();
    1u32.serialize(&mut buf).unwrap();
    assert!(deserialize_dense_uuids(&mut buf.as_slice()).is_err());

    assert!(DenseUuidReader::from_runs(
        vec![100],
        vec![DenseUuidRun {
            start_idx: 1,
            is_alive: true,
            len: 1,
        }]
    )
    .is_err());

    assert!(DenseUuidReader::from_runs(
        vec![u128::MAX],
        vec![DenseUuidRun {
            start_idx: 0,
            is_alive: true,
            len: 2,
        }]
    )
    .is_err());
}
