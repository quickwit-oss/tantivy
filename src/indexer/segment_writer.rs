use super::doc_id_mapping::{get_doc_id_mapping_from_field, DocIdMapping};
use super::operation::AddOperation;
use crate::fastfield::FastFieldsPluginWriter;
use crate::index::{InvertedIndexPluginWriter, Segment};
use crate::plugin::{PluginWriter, PluginWriterContext};
use crate::schema::document::{Document, ErasedDocument};
use crate::schema::Schema;
use crate::store::StorePluginWriter;
use crate::{DocId, Opstamp, TantivyError};

fn remap_doc_opstamps(
    opstamps: Vec<Opstamp>,
    doc_id_mapping_opt: Option<&DocIdMapping>,
) -> Vec<Opstamp> {
    if let Some(doc_id_mapping_opt) = doc_id_mapping_opt {
        doc_id_mapping_opt
            .iter_old_doc_ids()
            .map(|doc| opstamps[doc as usize])
            .collect()
    } else {
        opstamps
    }
}

/// A `SegmentWriter` is in charge of creating segment index from a
/// set of documents.
///
/// They creates the postings list in anonymous memory.
/// The segment is laid on disk when the segment gets `finalized`.
pub struct SegmentWriter {
    pub(crate) max_doc: DocId,
    pub(crate) segment: Segment,
    pub(crate) inverted_index: InvertedIndexPluginWriter,
    pub(crate) fast_fields: FastFieldsPluginWriter,
    pub(crate) store_writer: StorePluginWriter,
    custom_plugins: Vec<Box<dyn PluginWriter>>,
    pub(crate) doc_opstamps: Vec<Opstamp>,
    schema: Schema,
}

impl SegmentWriter {
    /// Creates a new `SegmentWriter`
    ///
    /// The arguments are defined as follows
    ///
    /// - memory_budget: most of the segment writer data (terms, and postings lists recorders) is
    ///   stored in a memory arena. This makes it possible for the user to define the flushing
    ///   behavior as a memory limit.
    /// - segment: The segment being written
    /// - schema
    pub fn for_segment(memory_budget_in_bytes: usize, segment: Segment) -> crate::Result<Self> {
        let schema = segment.schema();
        let ctx = PluginWriterContext {
            segment: &segment,
            memory_budget_in_bytes,
        };
        let inverted_index = InvertedIndexPluginWriter::new(&ctx)?;
        let fast_fields = FastFieldsPluginWriter::new(&ctx)?;
        let store_writer = StorePluginWriter::new(&ctx)?;
        let custom_plugins = segment
            .index()
            .custom_plugins()
            .iter()
            .map(|plugin| plugin.create_writer(&ctx))
            .collect::<crate::Result<Vec<_>>>()?;
        Ok(Self {
            max_doc: 0,
            segment,
            inverted_index,
            fast_fields,
            store_writer,
            custom_plugins,
            doc_opstamps: Vec::with_capacity(1_000),
            schema,
        })
    }

    /// Resolves a custom plugin writer by one of its registered extensions.
    /// Callers downcast the returned writer to their concrete type via `as_any_mut`.
    pub fn custom_plugin_writer_mut(&mut self, extension: &str) -> Option<&mut dyn PluginWriter> {
        let idx = self
            .segment
            .index()
            .custom_plugins()
            .iter()
            .position(|plugin| plugin.extensions().contains(&extension))?;
        self.custom_plugins
            .get_mut(idx)
            .map(|writer| writer.as_mut())
    }

    /// Lay on disk the current content of the `SegmentWriter`
    ///
    /// Finalize consumes the `SegmentWriter`, so that it cannot be used afterwards.
    pub fn finalize(self) -> crate::Result<Vec<u64>> {
        // Ensure the segment writer was created in remap mode so the docstore can be reordered.
        if self.segment.index().settings().manual_doc_id_mapping {
            return Err(TantivyError::InvalidArgument(
                "IndexSettings::manual_doc_id_mapping must be set to false. With \
                 manual_doc_id_mapping, you need to call finalize_with_doc_id_mapping"
                    .to_string(),
            ));
        }

        let mapping: Option<DocIdMapping> = self
            .segment
            .index()
            .settings()
            .sort_by_field
            .clone()
            .map(|sort_by_field| get_doc_id_mapping_from_field(sort_by_field, &self))
            .transpose()?;
        self.finalize_inner(mapping.as_ref())
    }

    /// Lay on disk the current content of the `SegmentWriter` using the provided doc id mapping.
    ///
    /// Finalize consumes the `SegmentWriter`, so that it cannot be used afterwards.
    pub fn finalize_with_doc_id_mapping(self, mapping: &DocIdMapping) -> crate::Result<Vec<u64>> {
        let settings = self.segment.index().settings();
        // Ensure the segment writer was created in remap mode so the docstore can be reordered.
        if !settings.manual_doc_id_mapping {
            return Err(TantivyError::InvalidArgument(
                "IndexSettings::manual_doc_id_mapping must be set to true".to_string(),
            ));
        }
        if settings.sort_by_field.is_some() {
            return Err(TantivyError::InvalidArgument(
                "IndexSettings::manual_doc_id_mapping cannot be combined with sort_by_field"
                    .to_string(),
            ));
        }

        // Check that the mapping eventually covers all documents in the segment.
        if mapping.len() != self.max_doc as usize {
            return Err(TantivyError::InvalidArgument(format!(
                "Mapping must cover all documents in this segment. Expected {} documents, got {}",
                self.max_doc,
                mapping.len()
            )));
        }

        self.finalize_inner(Some(mapping))
    }

    fn finalize_inner(self, mapping: Option<&DocIdMapping>) -> crate::Result<Vec<u64>> {
        // Serialize in write order: inverted index, fast fields, store, then custom plugins.
        let segment = &self.segment;
        Box::new(self.inverted_index).serialize(segment, mapping)?;
        Box::new(self.fast_fields).serialize(segment, mapping)?;
        Box::new(self.store_writer).serialize(segment, mapping)?;
        for writer in self.custom_plugins {
            writer.serialize(segment, mapping)?;
        }

        let doc_opstamps = remap_doc_opstamps(self.doc_opstamps, mapping);
        Ok(doc_opstamps)
    }

    /// Returns an estimation of the current memory usage of the segment writer.
    /// If the mem usage exceeds the `memory_budget`, the segment be serialized.
    pub fn mem_usage(&self) -> usize {
        self.inverted_index.mem_usage()
            + self.fast_fields.mem_usage()
            + self.store_writer.mem_usage()
            + self
                .custom_plugins
                .iter()
                .map(|writer| writer.mem_usage())
                .sum::<usize>()
    }

    /// Indexes a new document
    ///
    /// As a user, you should rather use `IndexWriter`'s add_document.
    pub fn add_document<D: Document>(
        &mut self,
        add_operation: AddOperation<D>,
    ) -> crate::Result<()> {
        let AddOperation { document, opstamp } = add_operation;
        let doc_id = self.max_doc;
        self.doc_opstamps.push(opstamp);

        // Built-in writers index the document generically — zero-copy for any `Document` type.
        self.inverted_index.index_document(doc_id, &document)?;
        self.fast_fields.index_document(&document)?;
        self.store_writer.store(&document, &self.schema)?;

        // Custom plugins are trait objects, so they take the document type-erased. Leaves stay
        // borrowed; a plugin that knows the concrete type recovers it for free via `as_any`.
        if !self.custom_plugins.is_empty() {
            let erased: &dyn ErasedDocument = &document;
            for writer in &mut self.custom_plugins {
                writer.add_document(doc_id, erased, &self.schema)?;
            }
        }

        self.max_doc += 1;
        Ok(())
    }

    /// Max doc is
    /// - the number of documents in the segment assuming there is no deletes
    /// - the maximum document id (including deleted documents) + 1
    ///
    /// Currently, **tantivy** does not handle deletes anyway,
    /// so `max_doc == num_docs`
    pub fn max_doc(&self) -> u32 {
        self.max_doc
    }

    /// Number of documents in the index.
    /// Deleted documents are not counted.
    ///
    /// Currently, **tantivy** does not handle deletes anyway,
    /// so `max_doc == num_docs`
    #[allow(dead_code)]
    pub fn num_docs(&self) -> u32 {
        self.max_doc
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use columnar::ColumnType;

    use crate::collector::{Count, TopDocs};
    use crate::directory::RamDirectory;
    use crate::fastfield::FastValue;
    use crate::indexer::doc_id_mapping::DocIdMapping;
    use crate::postings::{Postings, TermInfo};
    use crate::query::{PhraseQuery, QueryParser};
    use crate::schema::{
        Document, IndexRecordOption, OwnedValue, Schema, TextFieldIndexing, TextOptions, Value,
        DATE_TIME_PRECISION_INDEXED, FAST, STORED, STRING, TEXT,
    };
    use crate::store::{Compressor, StoreReader, StoreWriter};
    use crate::time::format_description::well_known::Rfc3339;
    use crate::time::OffsetDateTime;
    use crate::tokenizer::{PreTokenizedString, Token};
    use crate::{
        DateTime, Directory, DocAddress, DocSet, Index, IndexWriter, SegmentReader,
        TantivyDocument, TantivyError, Term, TERMINATED,
    };

    #[test]
    fn test_prepare_for_store() {
        let mut schema_builder = Schema::builder();
        let text_field = schema_builder.add_text_field("title", TEXT | STORED);
        let schema = schema_builder.build();
        let mut doc = TantivyDocument::default();
        let pre_tokenized_text = PreTokenizedString {
            text: String::from("A"),
            tokens: vec![Token {
                offset_from: 0,
                offset_to: 1,
                position: 0,
                text: String::from("A"),
                position_length: 1,
            }],
        };

        doc.add_pre_tokenized_text(text_field, pre_tokenized_text);
        doc.add_text(text_field, "title");

        let path = Path::new("store");
        let directory = RamDirectory::create();
        let store_wrt = directory.open_write(path).unwrap();

        let mut store_writer = StoreWriter::new(store_wrt, Compressor::None, 0, false).unwrap();
        store_writer.store(&doc, &schema).unwrap();
        store_writer.close().unwrap();

        let reader = StoreReader::open(directory.open_read(path).unwrap(), 0).unwrap();
        let doc = reader.get::<TantivyDocument>(0).unwrap();

        assert_eq!(doc.field_values().count(), 2);
        assert_eq!(
            doc.get_all(text_field).next().unwrap().as_value().as_str(),
            Some("A")
        );
        assert_eq!(
            doc.get_all(text_field).nth(1).unwrap().as_value().as_str(),
            Some("title")
        );
    }
    #[test]
    fn test_simple_json_indexing() {
        let mut schema_builder = Schema::builder();
        let json_field = schema_builder.add_json_field("json", STORED | STRING);
        let schema = schema_builder.build();
        let index = Index::create_in_ram(schema.clone());
        let mut writer = index.writer_for_tests().unwrap();
        writer
            .add_document(doc!(json_field=>json!({"my_field": "b"})))
            .unwrap();
        writer
            .add_document(doc!(json_field=>json!({"my_field": "a"})))
            .unwrap();
        writer
            .add_document(doc!(json_field=>json!({"my_field": "b"})))
            .unwrap();
        writer.commit().unwrap();

        let query_parser = QueryParser::for_index(&index, vec![json_field]);
        let text_query = query_parser.parse_query("my_field:a").unwrap();
        let score_docs: Vec<(_, DocAddress)> = index
            .reader()
            .unwrap()
            .searcher()
            .search(&text_query, &TopDocs::with_limit(4).order_by_score())
            .unwrap();
        assert_eq!(score_docs.len(), 1);

        let text_query = query_parser.parse_query("my_field:b").unwrap();
        let score_docs: Vec<(_, DocAddress)> = index
            .reader()
            .unwrap()
            .searcher()
            .search(&text_query, &TopDocs::with_limit(4).order_by_score())
            .unwrap();
        assert_eq!(score_docs.len(), 2);
    }

    #[test]
    fn test_flat_json_indexing() {
        // A JSON Object that contains mixed values on the first level
        let mut schema_builder = Schema::builder();
        let json_field = schema_builder.add_json_field("json", STORED | STRING);
        let schema = schema_builder.build();
        let index = Index::create_in_ram(schema.clone());
        let mut writer = index.writer_for_tests().unwrap();
        // Text, i64, u64
        writer.add_document(doc!(json_field=>"b")).unwrap();
        writer
            .add_document(doc!(json_field=>OwnedValue::I64(10i64)))
            .unwrap();
        writer
            .add_document(doc!(json_field=>OwnedValue::U64(55u64)))
            .unwrap();
        writer
            .add_document(doc!(json_field=>json!({"my_field": "a"})))
            .unwrap();
        writer.commit().unwrap();

        let search_and_expect = |query| {
            let query_parser = QueryParser::for_index(&index, vec![json_field]);
            let text_query = query_parser.parse_query(query).unwrap();
            let score_docs: Vec<(_, DocAddress)> = index
                .reader()
                .unwrap()
                .searcher()
                .search(&text_query, &TopDocs::with_limit(4).order_by_score())
                .unwrap();
            assert_eq!(score_docs.len(), 1);
        };

        search_and_expect("my_field:a");
        search_and_expect("b");
        search_and_expect("10");
        search_and_expect("55");
    }

    #[test]
    fn test_json_indexing() {
        let mut schema_builder = Schema::builder();
        let json_field = schema_builder.add_json_field("json", STORED | TEXT);
        let schema = schema_builder.build();
        let json_val: serde_json::Value = serde_json::from_str(
            r#"{
            "toto": "titi",
            "float": -0.2,
            "bool": true,
            "unsigned": 1,
            "signed": -2,
            "complexobject": {
                "field.with.dot": 1
            },
            "date": "1985-04-12T23:20:50.52Z",
            "my_arr": [2, 3, {"my_key": "two tokens"}, 4]
        }"#,
        )
        .unwrap();
        let doc = doc!(json_field=>json_val.clone());
        let index = Index::create_in_ram(schema.clone());
        let mut writer = index.writer_for_tests().unwrap();
        writer.add_document(doc).unwrap();
        writer.commit().unwrap();
        let reader = index.reader().unwrap();
        let searcher = reader.searcher();
        let doc = searcher
            .doc::<TantivyDocument>(DocAddress {
                segment_ord: 0u32,
                doc_id: 0u32,
            })
            .unwrap();
        let serdeser_json_val = serde_json::from_str::<serde_json::Value>(&doc.to_json(&schema))
            .unwrap()
            .get("json")
            .unwrap()[0]
            .clone();
        assert_eq!(json_val, serdeser_json_val);
        let segment_reader = searcher.segment_reader(0u32);
        let inv_idx = segment_reader.inverted_index(json_field).unwrap();
        let term_dict = inv_idx.terms();

        let mut term_stream = term_dict.stream().unwrap();

        let term_from_path =
            |path: &str| -> Term { Term::from_field_json_path(json_field, path, false) };

        fn set_fast_val<T: FastValue>(val: T, mut term: Term) -> Term {
            term.append_type_and_fast_value(val);
            term
        }
        fn set_str(val: &str, mut term: Term) -> Term {
            term.append_type_and_str(val);
            term
        }

        let term = term_from_path("bool");
        assert!(term_stream.advance());
        assert_eq!(
            term_stream.key(),
            set_fast_val(true, term).serialized_value_bytes()
        );

        let term = term_from_path("complexobject.field\\.with\\.dot");
        assert!(term_stream.advance());
        assert_eq!(
            term_stream.key(),
            set_fast_val(1i64, term).serialized_value_bytes()
        );

        // Date
        let term = term_from_path("date");

        assert!(term_stream.advance());
        assert_eq!(
            term_stream.key(),
            set_fast_val(
                DateTime::from_utc(
                    OffsetDateTime::parse("1985-04-12T23:20:50.52Z", &Rfc3339).unwrap(),
                )
                .truncate(DATE_TIME_PRECISION_INDEXED),
                term
            )
            .serialized_value_bytes()
        );

        // Float
        let term = term_from_path("float");
        assert!(term_stream.advance());
        assert_eq!(
            term_stream.key(),
            set_fast_val(-0.2f64, term).serialized_value_bytes()
        );

        // Number In Array
        let term = term_from_path("my_arr");
        assert!(term_stream.advance());
        assert_eq!(
            term_stream.key(),
            set_fast_val(2i64, term).serialized_value_bytes()
        );

        let term = term_from_path("my_arr");
        assert!(term_stream.advance());
        assert_eq!(
            term_stream.key(),
            set_fast_val(3i64, term).serialized_value_bytes()
        );

        let term = term_from_path("my_arr");
        assert!(term_stream.advance());
        assert_eq!(
            term_stream.key(),
            set_fast_val(4i64, term).serialized_value_bytes()
        );

        // El in Array
        let term = term_from_path("my_arr.my_key");
        assert!(term_stream.advance());
        assert_eq!(
            term_stream.key(),
            set_str("tokens", term).serialized_value_bytes()
        );
        let term = term_from_path("my_arr.my_key");
        assert!(term_stream.advance());
        assert_eq!(
            term_stream.key(),
            set_str("two", term).serialized_value_bytes()
        );

        // Signed
        let term = term_from_path("signed");
        assert!(term_stream.advance());
        assert_eq!(
            term_stream.key(),
            set_fast_val(-2i64, term).serialized_value_bytes()
        );

        let term = term_from_path("toto");
        assert!(term_stream.advance());
        assert_eq!(
            term_stream.key(),
            set_str("titi", term).serialized_value_bytes()
        );
        // Unsigned
        let term = term_from_path("unsigned");
        assert!(term_stream.advance());
        assert_eq!(
            term_stream.key(),
            set_fast_val(1i64, term).serialized_value_bytes()
        );

        assert!(!term_stream.advance());
    }

    #[test]
    fn test_json_tokenized_with_position() {
        let mut schema_builder = Schema::builder();
        let json_field = schema_builder.add_json_field("json", STORED | TEXT);
        let schema = schema_builder.build();
        let mut doc = TantivyDocument::default();
        let json_val: BTreeMap<String, crate::schema::OwnedValue> =
            serde_json::from_str(r#"{"mykey": "repeated token token"}"#).unwrap();
        doc.add_object(json_field, json_val);
        let index = Index::create_in_ram(schema);
        let mut writer = index.writer_for_tests().unwrap();
        writer.add_document(doc).unwrap();
        writer.commit().unwrap();
        let reader = index.reader().unwrap();
        let searcher = reader.searcher();
        let segment_reader = searcher.segment_reader(0u32);
        let inv_index = segment_reader.inverted_index(json_field).unwrap();
        let mut term = Term::from_field_json_path(json_field, "mykey", false);
        term.append_type_and_str("token");
        let term_info = inv_index.get_term_info(&term).unwrap().unwrap();
        assert_eq!(
            term_info,
            TermInfo {
                doc_freq: 1,
                postings_range: 2..4,
                positions_range: 2..5
            }
        );
        let mut postings = inv_index
            .read_postings(&term, IndexRecordOption::WithFreqsAndPositions)
            .unwrap()
            .unwrap();
        assert_eq!(postings.doc(), 0);
        assert_eq!(postings.term_freq(), 2);
        let mut positions = Vec::new();
        postings.positions(&mut positions);
        assert_eq!(&positions[..], &[1, 2]);
        assert_eq!(postings.advance(), TERMINATED);
    }

    #[test]
    fn test_json_raw_no_position() {
        let mut schema_builder = Schema::builder();
        let json_field = schema_builder.add_json_field("json", STRING);
        let schema = schema_builder.build();
        let json_val: serde_json::Value =
            serde_json::from_str(r#"{"mykey": "two tokens"}"#).unwrap();
        let doc = doc!(json_field=>json_val);
        let index = Index::create_in_ram(schema);
        let mut writer = index.writer_for_tests().unwrap();
        writer.add_document(doc).unwrap();
        writer.commit().unwrap();
        let reader = index.reader().unwrap();
        let searcher = reader.searcher();
        let segment_reader = searcher.segment_reader(0u32);
        let inv_index = segment_reader.inverted_index(json_field).unwrap();
        let mut term = Term::from_field_json_path(json_field, "mykey", false);
        term.append_type_and_str("two tokens");
        let term_info = inv_index.get_term_info(&term).unwrap().unwrap();
        assert_eq!(
            term_info,
            TermInfo {
                doc_freq: 1,
                postings_range: 0..1,
                positions_range: 0..0
            }
        );
        let mut postings = inv_index
            .read_postings(&term, IndexRecordOption::WithFreqs)
            .unwrap()
            .unwrap();
        assert_eq!(postings.doc(), 0);
        assert_eq!(postings.term_freq(), 1);
        let mut positions = Vec::new();
        postings.positions(&mut positions);
        assert_eq!(postings.advance(), TERMINATED);
    }

    #[test]
    fn test_position_overlapping_path() {
        // This test checks that we do not end up detecting phrase query due
        // to several string literal in the same json object being overlapping.
        let mut schema_builder = Schema::builder();
        let json_field = schema_builder.add_json_field("json", TEXT);
        let schema = schema_builder.build();
        let json_val: serde_json::Value = serde_json::from_str(
            r#"{"mykey": [{"field": "hello happy tax payer"}, {"field": "nothello"}]}"#,
        )
        .unwrap();
        let doc = doc!(json_field=>json_val);
        let index = Index::create_in_ram(schema);
        let mut writer = index.writer_for_tests().unwrap();
        writer.add_document(doc).unwrap();
        writer.commit().unwrap();
        let reader = index.reader().unwrap();
        let searcher = reader.searcher();

        let term = Term::from_field_json_path(json_field, "mykey.field", false);

        let mut hello_term = term.clone();
        hello_term.append_type_and_str("hello");

        let mut nothello_term = term.clone();
        nothello_term.append_type_and_str("nothello");

        let mut happy_term = term.clone();
        happy_term.append_type_and_str("happy");

        let phrase_query = PhraseQuery::new(vec![hello_term, happy_term.clone()]);
        assert_eq!(searcher.search(&phrase_query, &Count).unwrap(), 1);
        let phrase_query = PhraseQuery::new(vec![nothello_term, happy_term]);
        assert_eq!(searcher.search(&phrase_query, &Count).unwrap(), 0);
    }

    #[test]
    fn test_json_fast() {
        let mut schema_builder = Schema::builder();
        let json_field = schema_builder.add_json_field("json", FAST);
        let schema = schema_builder.build();
        let json_val: serde_json::Value = serde_json::from_str(
            r#"{
            "toto": "titi",
            "float": -0.2,
            "bool": true,
            "unsigned": 1,
            "signed": -2,
            "complexobject": {
                "field.with.dot": 1
            },
            "date": "1985-04-12T23:20:50.52Z",
            "my_arr": [2, 3, {"my_key": "two tokens"}, 4]
        }"#,
        )
        .unwrap();
        let doc = doc!(json_field=>json_val.clone());
        let index = Index::create_in_ram(schema.clone());
        let mut writer = index.writer_for_tests().unwrap();
        writer.add_document(doc).unwrap();
        writer.commit().unwrap();
        let reader = index.reader().unwrap();
        let searcher = reader.searcher();
        let segment_reader = searcher.segment_reader(0u32);

        fn assert_type(reader: &SegmentReader, field: &str, typ: ColumnType) {
            let cols = reader.fast_fields().dynamic_column_handles(field).unwrap();
            assert_eq!(cols.len(), 1, "{field}");
            assert_eq!(cols[0].column_type(), typ, "{field}");
        }
        assert_type(segment_reader, "json.toto", ColumnType::Str);
        assert_type(segment_reader, "json.float", ColumnType::F64);
        assert_type(segment_reader, "json.bool", ColumnType::Bool);
        assert_type(segment_reader, "json.unsigned", ColumnType::I64);
        assert_type(segment_reader, "json.signed", ColumnType::I64);
        assert_type(
            segment_reader,
            "json.complexobject.field\\.with\\.dot",
            ColumnType::I64,
        );
        assert_type(segment_reader, "json.date", ColumnType::DateTime);
        assert_type(segment_reader, "json.my_arr", ColumnType::I64);
        assert_type(segment_reader, "json.my_arr.my_key", ColumnType::Str);

        fn assert_empty(reader: &SegmentReader, field: &str) {
            let cols = reader.fast_fields().dynamic_column_handles(field).unwrap();
            assert_eq!(cols.len(), 0);
        }
        assert_empty(segment_reader, "unknown");
        assert_empty(segment_reader, "json");
        assert_empty(segment_reader, "json.toto.titi");

        let sub_columns = segment_reader
            .fast_fields()
            .dynamic_subpath_column_handles("json")
            .unwrap();
        assert_eq!(sub_columns.len(), 9);

        let subsub_columns = segment_reader
            .fast_fields()
            .dynamic_subpath_column_handles("json.complexobject")
            .unwrap();
        assert_eq!(subsub_columns.len(), 1);
    }

    #[test]
    fn test_json_term_with_numeric_merge_panic_regression_bug_2283() {
        // https://github.com/quickwit-oss/tantivy/issues/2283
        let mut schema_builder = Schema::builder();
        let json = schema_builder.add_json_field("json", TEXT);
        let schema = schema_builder.build();
        let index = Index::create_in_ram(schema);
        let mut writer = index.writer_for_tests().unwrap();
        let doc = json!({"field": "a"});
        writer.add_document(doc!(json=>doc)).unwrap();
        writer.commit().unwrap();
        let doc = json!({"field": "a", "id": 1});
        writer.add_document(doc!(json=>doc.clone())).unwrap();
        writer.commit().unwrap();

        // Force Merge
        writer.wait_merging_threads().unwrap();
        let mut index_writer: IndexWriter = index.writer_for_tests().unwrap();
        let segment_ids = index
            .searchable_segment_ids()
            .expect("Searchable segments failed.");
        index_writer.merge(&segment_ids).wait().unwrap();
        assert!(index_writer.wait_merging_threads().is_ok());
    }

    #[test]
    fn test_bug_regression_1629_position_when_array_with_a_field_value_that_does_not_contain_any_token(
    ) {
        // We experienced a bug where we would have a position underflow when computing position
        // delta in an horrible corner case.
        //
        // See the commit with this unit test if you want the details.
        let mut schema_builder = Schema::builder();
        let text = schema_builder.add_text_field("text", TEXT);
        let schema = schema_builder.build();
        let doc = TantivyDocument::parse_json(&schema, r#"{"text": [ "bbb", "aaa", "", "aaa"]}"#)
            .unwrap();
        let index = Index::create_in_ram(schema);
        let mut index_writer: IndexWriter = index.writer_for_tests().unwrap();
        index_writer.add_document(doc).unwrap();
        // On debug this did panic on the underflow
        index_writer.commit().unwrap();
        let reader = index.reader().unwrap();
        let searcher = reader.searcher();
        let seg_reader = searcher.segment_reader(0);
        let inv_index = seg_reader.inverted_index(text).unwrap();
        let term = Term::from_field_text(text, "aaa");
        let mut postings = inv_index
            .read_postings(&term, IndexRecordOption::WithFreqsAndPositions)
            .unwrap()
            .unwrap();
        assert_eq!(postings.doc(), 0u32);
        let mut positions = Vec::new();
        postings.positions(&mut positions);
        // On release this was [2, 1]. (< note the decreasing values)
        assert_eq!(positions, &[2, 5]);
    }

    #[test]
    fn test_multiple_field_value_and_long_tokens() {
        let mut schema_builder = Schema::builder();
        let text = schema_builder.add_text_field("text", TEXT);
        let schema = schema_builder.build();
        let mut doc = TantivyDocument::default();
        // This is a bit of a contrived example.
        let tokens = PreTokenizedString {
            text: "roller-coaster".to_string(),
            tokens: vec![Token {
                offset_from: 0,
                offset_to: 14,
                position: 0,
                text: "rollercoaster".to_string(),
                position_length: 2,
            }],
        };
        doc.add_pre_tokenized_text(text, tokens.clone());
        doc.add_pre_tokenized_text(text, tokens);
        let index = Index::create_in_ram(schema);
        let mut index_writer: IndexWriter = index.writer_for_tests().unwrap();
        index_writer.add_document(doc).unwrap();
        index_writer.commit().unwrap();
        let reader = index.reader().unwrap();
        let searcher = reader.searcher();
        let seg_reader = searcher.segment_reader(0);
        let inv_index = seg_reader.inverted_index(text).unwrap();
        let term = Term::from_field_text(text, "rollercoaster");
        let mut postings = inv_index
            .read_postings(&term, IndexRecordOption::WithFreqsAndPositions)
            .unwrap()
            .unwrap();
        assert_eq!(postings.doc(), 0u32);
        let mut positions = Vec::new();
        postings.positions(&mut positions);
        assert_eq!(positions, &[0, 3]); //< as opposed to 0, 2 if we had a position length of 1.
    }

    #[test]
    fn test_last_token_not_ending_last() {
        let mut schema_builder = Schema::builder();
        let text = schema_builder.add_text_field("text", TEXT);
        let schema = schema_builder.build();
        let mut doc = TantivyDocument::default();
        // This is a bit of a contrived example.
        let tokens = PreTokenizedString {
            text: "contrived-example".to_string(), //< I can't think of a use case where this corner case happens in real life.
            tokens: vec![
                Token {
                    // Not the last token, yet ends after the last token.
                    offset_from: 0,
                    offset_to: 14,
                    position: 0,
                    text: "long_token".to_string(),
                    position_length: 3,
                },
                Token {
                    offset_from: 0,
                    offset_to: 14,
                    position: 1,
                    text: "short".to_string(),
                    position_length: 1,
                },
            ],
        };
        doc.add_pre_tokenized_text(text, tokens);
        doc.add_text(text, "hello");
        let index = Index::create_in_ram(schema);
        let mut index_writer: IndexWriter = index.writer_for_tests().unwrap();
        index_writer.add_document(doc).unwrap();
        index_writer.commit().unwrap();
        let reader = index.reader().unwrap();
        let searcher = reader.searcher();
        let seg_reader = searcher.segment_reader(0);
        let inv_index = seg_reader.inverted_index(text).unwrap();
        let term = Term::from_field_text(text, "hello");
        let mut postings = inv_index
            .read_postings(&term, IndexRecordOption::WithFreqsAndPositions)
            .unwrap()
            .unwrap();
        assert_eq!(postings.doc(), 0u32);
        let mut positions = Vec::new();
        postings.positions(&mut positions);
        assert_eq!(positions, &[4]); //< as opposed to 3 if we had a position length of 1.
    }

    #[test]
    fn test_discount_overlaps() -> crate::Result<()> {
        let indexing =
            TextFieldIndexing::default().set_index_option(IndexRecordOption::WithFreqsAndPositions);
        let mut schema_builder = Schema::builder();
        let all_tokens = schema_builder.add_text_field(
            "all_tokens",
            TextOptions::default().set_indexing_options(indexing.clone()),
        );
        let discounted = schema_builder.add_text_field(
            "discounted",
            TextOptions::default().set_indexing_options(indexing.set_discount_overlaps(true)),
        );
        let index = Index::create_in_ram(schema_builder.build());

        // "st" is indexed with its synonym "sankt", at the same position.
        let token = |position, text: &str| Token {
            position,
            text: text.to_string(),
            ..Default::default()
        };
        let street = PreTokenizedString {
            text: "st anna".to_string(),
            tokens: vec![token(0, "st"), token(0, "sankt"), token(1, "anna")],
        };
        let mut doc = TantivyDocument::default();
        for field in [all_tokens, discounted] {
            // The positions restart in the second value: its first token is not an overlap.
            doc.add_pre_tokenized_text(field, street.clone());
            doc.add_pre_tokenized_text(field, street.clone());
        }
        let mut index_writer: IndexWriter = index.writer_for_tests()?;
        index_writer.add_document(doc)?;
        index_writer.commit()?;

        let searcher = index.reader()?.searcher();
        let segment_reader = searcher.segment_reader(0);
        for (field, expected_fieldnorm) in [(all_tokens, 6), (discounted, 4)] {
            let fieldnorm_reader = segment_reader.get_fieldnorms_reader(field)?;
            assert_eq!(fieldnorm_reader.fieldnorm(0), expected_fieldnorm);
            // The overlapping tokens are still indexed, and still count in the average length.
            let inverted_index = segment_reader.inverted_index(field)?;
            assert_eq!(inverted_index.total_num_tokens(), 6);
            assert_eq!(
                inverted_index.doc_freq(&Term::from_field_text(field, "sankt"))?,
                1
            );
        }
        Ok(())
    }

    #[test]
    fn test_discount_overlaps_merge_with_deletes() -> crate::Result<()> {
        let mut schema_builder = Schema::builder();
        let id = schema_builder.add_text_field("id", STRING);
        let street = schema_builder.add_text_field(
            "street",
            TextOptions::default().set_indexing_options(
                TextFieldIndexing::default()
                    .set_index_option(IndexRecordOption::WithFreqsAndPositions)
                    .set_discount_overlaps(true),
            ),
        );
        let index = Index::create_in_ram(schema_builder.build());
        let token = |position, text: &str| Token {
            position,
            text: text.to_string(),
            ..Default::default()
        };
        let st_anna = PreTokenizedString {
            text: "st anna".to_string(),
            tokens: vec![token(0, "st"), token(0, "sankt"), token(1, "anna")],
        };
        let mut index_writer: IndexWriter = index.writer_for_tests()?;
        for (doc_id, num_values) in [("kept", 1), ("deleted", 2)] {
            let mut doc = TantivyDocument::default();
            doc.add_text(id, doc_id);
            for _ in 0..num_values {
                doc.add_pre_tokenized_text(street, st_anna.clone());
            }
            index_writer.add_document(doc)?;
        }
        index_writer.commit()?;
        index_writer.delete_term(Term::from_field_text(id, "deleted"));
        index_writer.commit()?;
        index_writer
            .merge(&index.searchable_segment_ids()?)
            .wait()?;

        let searcher = index.reader()?.searcher();
        let segment_reader = searcher.segment_reader(0);
        assert_eq!(segment_reader.max_doc(), 1);
        assert_eq!(
            segment_reader.get_fieldnorms_reader(street)?.fieldnorm(0),
            2
        );
        // The overlapping token still counts in the total number of tokens.
        assert_eq!(segment_reader.inverted_index(street)?.total_num_tokens(), 3);
        Ok(())
    }

    #[test]
    fn test_show_error_when_tokenizer_not_registered() {
        let text_field_indexing = TextFieldIndexing::default()
            .set_tokenizer("custom_en")
            .set_index_option(IndexRecordOption::WithFreqsAndPositions);
        let text_options = TextOptions::default()
            .set_indexing_options(text_field_indexing)
            .set_stored();
        let mut schema_builder = Schema::builder();
        schema_builder.add_text_field("title", text_options);
        let schema = schema_builder.build();
        let index = Index::create_in_ram(schema);
        let schema = index.schema();
        let mut index_writer = index.writer(50_000_000).unwrap();
        let title = schema.get_field("title").unwrap();
        let mut document = TantivyDocument::default();
        document.add_text(title, "The Old Man and the Sea");
        index_writer.add_document(document).unwrap();
        let error = index_writer.commit().unwrap_err();
        assert_eq!(
            error.to_string(),
            "Schema error: 'Error getting tokenizer for field: title'"
        );
    }

    /// Builds a `SegmentWriter` with a fast `u64` field and a text field that only some
    /// documents populate, so the text field is missing fieldnorms on some docs.
    ///
    /// The `texts` slice provides, for each document, an optional text value. The order
    /// number is always recorded in the `order` fast field so callers can recover the
    /// original document via that value.
    fn build_segment_writer_with_doc_id_mapping(
        texts: &[Option<&str>],
    ) -> (Index, crate::Segment, super::SegmentWriter) {
        let mut schema_builder = Schema::builder();
        schema_builder.add_u64_field("order", FAST | STORED);
        schema_builder.add_text_field("text", TEXT);
        let schema = schema_builder.build();
        let mut index = Index::create_in_ram(schema);
        index.settings_mut().manual_doc_id_mapping = true;
        let segment = index.new_segment();
        let order = index.schema().get_field("order").unwrap();
        let text = index.schema().get_field("text").unwrap();
        let mut segment_writer =
            super::SegmentWriter::for_segment(15_000_000, segment.clone()).unwrap();
        for (opstamp, text_opt) in texts.iter().enumerate() {
            let mut doc = TantivyDocument::default();
            doc.add_u64(order, opstamp as u64);
            if let Some(text_value) = text_opt {
                doc.add_text(text, *text_value);
            }
            segment_writer
                .add_document(crate::indexer::AddOperation {
                    opstamp: opstamp as u64,
                    document: doc,
                })
                .unwrap();
        }
        (index, segment, segment_writer)
    }

    #[test]
    fn test_finalize_with_doc_id_mapping_rejects_wrong_length() {
        let (_index, _segment, segment_writer) =
            build_segment_writer_with_doc_id_mapping(&[Some("a"), Some("b"), Some("c")]);
        // Mapping only covers 2 of the 3 documents.
        let mapping = DocIdMapping::new_permutation(vec![1, 0]).unwrap();
        let err = segment_writer
            .finalize_with_doc_id_mapping(&mapping)
            .unwrap_err();
        assert!(
            matches!(err, TantivyError::InvalidArgument(_)),
            "unexpected error: {err:?}"
        );
    }

    #[test]
    fn test_finalize_with_doc_id_mapping_rejects_sort_by_field() {
        let mut schema_builder = Schema::builder();
        schema_builder.add_u64_field("order", FAST | STORED);
        let schema = schema_builder.build();
        let mut index = Index::create_in_ram(schema);
        index.settings_mut().manual_doc_id_mapping = true;
        index.settings_mut().sort_by_field = Some(crate::IndexSortByField {
            field: "order".to_string(),
            order: crate::Order::Asc,
        });
        let segment = index.new_segment();
        let order = index.schema().get_field("order").unwrap();
        let mut segment_writer =
            super::SegmentWriter::for_segment(15_000_000, segment.clone()).unwrap();
        for opstamp in 0..2 {
            let mut doc = TantivyDocument::default();
            doc.add_u64(order, opstamp as u64);
            segment_writer
                .add_document(crate::indexer::AddOperation {
                    opstamp: opstamp as u64,
                    document: doc,
                })
                .unwrap();
        }
        let mapping = DocIdMapping::new_permutation(vec![1, 0]).unwrap();
        let err = segment_writer
            .finalize_with_doc_id_mapping(&mapping)
            .unwrap_err();
        assert!(
            matches!(err, TantivyError::InvalidArgument(_)),
            "unexpected error: {err:?}"
        );
    }

    #[test]
    fn test_finalize_with_doc_id_mapping_remaps_missing_fieldnorms() -> crate::Result<()> {
        // doc 0: "alpha beta"  (2 tokens)
        // doc 1: <no text>     (missing fieldnorm -> 0)
        // doc 2: "gamma"       (1 token)
        // doc 3: <no text>     (missing fieldnorm -> 0)
        let (index, segment, segment_writer) = build_segment_writer_with_doc_id_mapping(&[
            Some("alpha beta"),
            None,
            Some("gamma"),
            None,
        ]);
        let max_doc = segment_writer.max_doc();

        // Reverse the documents. New doc id i maps to old doc id (3 - i).
        let mapping = DocIdMapping::new_permutation(vec![3, 2, 1, 0])?;
        segment_writer.finalize_with_doc_id_mapping(&mapping)?;

        let segment = segment.with_max_doc(max_doc);
        let segment_reader = SegmentReader::open(&segment)?;
        let text = index.schema().get_field("text").unwrap();
        let fieldnorm_reader = segment_reader.get_fieldnorms_reader(text)?;

        // After remapping, fieldnorms follow the reversed order:
        // new 0 <- old 3 (0), new 1 <- old 2 (1), new 2 <- old 1 (0), new 3 <- old 0 (2)
        assert_eq!(fieldnorm_reader.fieldnorm(0), 0);
        assert_eq!(fieldnorm_reader.fieldnorm(1), 1);
        assert_eq!(fieldnorm_reader.fieldnorm(2), 0);
        assert_eq!(fieldnorm_reader.fieldnorm(3), 2);
        Ok(())
    }
}
