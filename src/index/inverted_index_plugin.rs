//! The inverted index as a [`SegmentPlugin`] implementation.
//!
//! Field norms, the term dictionary, postings, and positions form a single subsystem:
//! field norms are produced by the same tokenization pass that feeds the postings, and
//! postings serialization reads the field norms back. This plugin therefore owns all four
//! files (`fieldnorm`, `term`, `idx`, `pos`) and drives them together, both while indexing
//! (`add_document`) and while merging.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

use columnar::MonotonicallyMappableToU64;
use common::JsonPathWriter;
use itertools::Itertools;
use measure_time::debug_time;
use tokenizer_api::BoxTokenStream;

use crate::directory::{CompositeFile, Directory};
use crate::docset::DocSet;
use crate::error::DataCorruption;
use crate::fieldnorm::{FieldNormReader, FieldNormReaders, FieldNormsSerializer, FieldNormsWriter};
use crate::index::{Segment, SegmentComponent, SegmentReader};
use crate::indexer::doc_id_mapping::{DocIdMapping, SegmentDocIdMapping};
use crate::indexer::indexing_term::IndexingTerm;
use crate::json_utils::{index_json_value, IndexingPositionsPerPath};
use crate::plugin::{PluginMergeContext, PluginWriter, PluginWriterContext, SegmentPlugin};
use crate::postings::{
    compute_table_memory_size, serialize_postings, IndexingContext, IndexingPosition,
    InvertedIndexSerializer, PerFieldPostingsWriter, Postings, PostingsMerger, PostingsWriter,
    SegmentPostings,
};
use crate::schema::document::{Document, ReferenceValue, Value};
use crate::schema::{Field, FieldType, Schema, DATE_TIME_PRECISION_INDEXED};
use crate::space_usage::{ComponentSpaceUsage, FIELDNORMS, POSITIONS, POSTINGS, TERMDICT};
use crate::termdict::{TermMerger, TermOrdinal};
use crate::tokenizer::{FacetTokenizer, PreTokenizedStream, TextAnalyzer, Tokenizer};
use crate::{DocId, InvertedIndexReader, TantivyError};

/// Built-in segment plugin that stores and merges the inverted index.
pub struct InvertedIndexPlugin;

/// Computes the initial size of the term hash table.
///
/// Returns the recommended initial table size as a power of 2.
///
/// Note this is a very dumb way to compute log2, but it is easier to proofread that way.
fn compute_initial_table_size(per_thread_memory_budget: usize) -> crate::Result<usize> {
    let table_memory_upper_bound = per_thread_memory_budget / 3;
    (10..20) // We cap it at 2^19 = 512K capacity.
        // TODO: There are cases where this limit causes a
        // reallocation in the hashmap. Check if this affects performance.
        .map(|power| 1 << power)
        .take_while(|capacity| compute_table_memory_size(*capacity) < table_memory_upper_bound)
        .last()
        .ok_or_else(|| {
            crate::TantivyError::InvalidArgument(format!(
                "per thread memory budget (={per_thread_memory_budget}) is too small. Raise the \
                 memory budget or lower the number of threads."
            ))
        })
}

impl SegmentPlugin for InvertedIndexPlugin {
    fn extensions(&self) -> &[&str] {
        &["fieldnorm", "term", "idx", "pos"]
    }

    fn create_writer(&self, _ctx: &PluginWriterContext) -> crate::Result<Box<dyn PluginWriter>> {
        unimplemented!("InvertedIndexPlugin is a built-in; use InvertedIndexPluginWriter::new")
    }

    fn merge(&self, ctx: PluginMergeContext) -> crate::Result<()> {
        // Field norms first: postings merge reads them back from the target segment.
        merge_fieldnorms(&ctx)?;

        debug_time!("write-postings");
        debug!("write-postings");
        let target_segment = ctx.target_segment;
        let mut serializer = InvertedIndexSerializer::open(target_segment)?;
        let fieldnorm_data = target_segment.open_read(SegmentComponent::FieldNorms)?;
        let fieldnorm_readers = FieldNormReaders::open(fieldnorm_data)?;
        write_postings_merge(
            ctx.readers,
            ctx.schema,
            &mut serializer,
            fieldnorm_readers,
            ctx.doc_id_mapping,
        )?;
        serializer.close()?;
        Ok(())
    }

    fn space_usage(
        &self,
        segment_reader: &SegmentReader,
    ) -> crate::Result<BTreeMap<String, ComponentSpaceUsage>> {
        let schema = segment_reader.schema();

        let fieldnorms =
            FieldNormReaders::open(segment_reader.open_read(SegmentComponent::FieldNorms)?)?
                .space_usage(schema);
        let termdict = CompositeFile::open(&segment_reader.open_read(SegmentComponent::Terms)?)?
            .space_usage(schema);
        let postings = CompositeFile::open(&segment_reader.open_read(SegmentComponent::Postings)?)?
            .space_usage(schema);
        let positions = match segment_reader.open_read(SegmentComponent::Positions) {
            Ok(file) => CompositeFile::open(&file)?.space_usage(schema),
            Err(_) => CompositeFile::empty().space_usage(schema),
        };
        Ok(BTreeMap::from([
            (
                FIELDNORMS.to_string(),
                ComponentSpaceUsage::PerField(fieldnorms),
            ),
            (
                TERMDICT.to_string(),
                ComponentSpaceUsage::PerField(termdict),
            ),
            (
                POSTINGS.to_string(),
                ComponentSpaceUsage::PerField(postings),
            ),
            (
                POSITIONS.to_string(),
                ComponentSpaceUsage::PerField(positions),
            ),
        ]))
    }
}

// --- Plugin writer ---

/// Accumulates and serializes inverted-index data for a segment.
pub struct InvertedIndexPluginWriter {
    schema: Schema,
    per_field_postings_writers: PerFieldPostingsWriter,
    per_field_text_analyzers: Vec<TextAnalyzer>,
    fieldnorms_writer: FieldNormsWriter,
    term_buffer: IndexingTerm,
    json_path_writer: JsonPathWriter,
    json_positions_per_path: IndexingPositionsPerPath,
    ctx: IndexingContext,
    postings_serializer: InvertedIndexSerializer,
    fieldnorm_serializer: FieldNormsSerializer,
    max_doc: DocId,
}

impl InvertedIndexPluginWriter {
    pub(crate) fn new(ctx: &PluginWriterContext) -> crate::Result<Self> {
        let segment = ctx.segment;
        let schema = segment.schema();
        let tokenizer_manager = segment.index().tokenizers().clone();

        let per_field_text_analyzers = schema
            .fields()
            .map(|(_, field_entry)| {
                let text_options = match field_entry.field_type() {
                    FieldType::Str(ref text_options) => text_options.get_indexing_options(),
                    FieldType::JsonObject(ref json_object_options) => {
                        json_object_options.get_text_indexing_options()
                    }
                    _ => None,
                };
                let tokenizer_name = text_options
                    .map(|text_index_option| text_index_option.tokenizer())
                    .unwrap_or("default");
                tokenizer_manager.get(tokenizer_name).ok_or_else(|| {
                    TantivyError::SchemaError(format!(
                        "Error getting tokenizer for field: {}",
                        field_entry.name()
                    ))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;

        let fieldnorm_path = segment.relative_path(SegmentComponent::FieldNorms);
        let fieldnorm_write = segment.index().directory().open_write(&fieldnorm_path)?;

        let table_size = compute_initial_table_size(ctx.memory_budget_in_bytes)?;
        Ok(InvertedIndexPluginWriter {
            per_field_postings_writers: PerFieldPostingsWriter::for_schema(&schema),
            per_field_text_analyzers,
            fieldnorms_writer: FieldNormsWriter::for_schema(&schema),
            term_buffer: IndexingTerm::with_capacity(16),
            json_path_writer: JsonPathWriter::default(),
            json_positions_per_path: IndexingPositionsPerPath::default(),
            ctx: IndexingContext::new(table_size),
            postings_serializer: InvertedIndexSerializer::open(segment)?,
            fieldnorm_serializer: FieldNormsSerializer::from_write(fieldnorm_write)?,
            schema,
            max_doc: 0,
        })
    }

    /// Generic, zero-copy document ingestion. The `SegmentWriter` calls this directly on the
    /// built-in inverted-index writer, so a custom `Document` is tokenized and indexed in
    /// place — no `TantivyDocument` is materialized.
    pub(crate) fn index_document<D: Document>(
        &mut self,
        doc_id: DocId,
        doc: &D,
    ) -> crate::Result<()> {
        let vals_grouped_by_field = doc
            .iter_fields_and_values()
            .sorted_by_key(|(field, _)| *field)
            .chunk_by(|(field, _)| *field);

        for (field, field_values) in &vals_grouped_by_field {
            let values = field_values.map(|el| el.1);

            let field_entry = self.schema.get_field_entry(field);
            let make_schema_error = || {
                TantivyError::SchemaError(format!(
                    "Expected a {:?} for field {:?}",
                    field_entry.field_type().value_type(),
                    field_entry.name()
                ))
            };
            if !field_entry.is_indexed() {
                continue;
            }

            let (term_buffer, ctx) = (&mut self.term_buffer, &mut self.ctx);
            let postings_writer: &mut dyn PostingsWriter =
                self.per_field_postings_writers.get_for_field_mut(field);
            term_buffer.clear_with_field(field);

            match field_entry.field_type() {
                FieldType::Facet(_) => {
                    let mut facet_tokenizer = FacetTokenizer::default(); // this can be global
                    visit_values(values, &mut |value| {
                        let facet_str = value.as_facet().ok_or_else(make_schema_error)?;
                        let mut facet_tokenizer = facet_tokenizer.token_stream(facet_str);
                        let mut indexing_position = IndexingPosition::default();
                        postings_writer.index_text(
                            doc_id,
                            &mut facet_tokenizer,
                            term_buffer,
                            ctx,
                            &mut indexing_position,
                        );
                        Ok(())
                    })?;
                }
                FieldType::Str(_) => {
                    let mut indexing_position = IndexingPosition::default();
                    let text_analyzer =
                        &mut self.per_field_text_analyzers[field.field_id() as usize];
                    visit_values(values, &mut |value| {
                        let mut token_stream = if let Some(text) = value.as_str() {
                            text_analyzer.token_stream(text)
                        } else if let Some(tok_str) = value.into_pre_tokenized_text() {
                            BoxTokenStream::new(PreTokenizedStream::from(*tok_str.clone()))
                        } else {
                            return Ok(());
                        };

                        assert!(term_buffer.is_empty());
                        postings_writer.index_text(
                            doc_id,
                            &mut *token_stream,
                            term_buffer,
                            ctx,
                            &mut indexing_position,
                        );
                        Ok(())
                    })?;
                    if field_entry.has_fieldnorms() {
                        self.fieldnorms_writer
                            .record(doc_id, field, indexing_position.num_tokens);
                    }
                }
                FieldType::U64(_) => {
                    let mut num_vals = 0;
                    visit_values(values, &mut |value| {
                        num_vals += 1;
                        let u64_val = value.as_u64().ok_or_else(make_schema_error)?;
                        term_buffer.set_u64(u64_val);
                        postings_writer.subscribe(doc_id, 0u32, term_buffer, ctx);
                        Ok(())
                    })?;
                    if field_entry.has_fieldnorms() {
                        self.fieldnorms_writer.record(doc_id, field, num_vals);
                    }
                }
                FieldType::Date(_) => {
                    let mut num_vals = 0;
                    visit_values(values, &mut |value| {
                        num_vals += 1;
                        let date_val = value.as_datetime().ok_or_else(make_schema_error)?;
                        term_buffer
                            .set_u64(date_val.truncate(DATE_TIME_PRECISION_INDEXED).to_u64());
                        postings_writer.subscribe(doc_id, 0u32, term_buffer, ctx);
                        Ok(())
                    })?;
                    if field_entry.has_fieldnorms() {
                        self.fieldnorms_writer.record(doc_id, field, num_vals);
                    }
                }
                FieldType::I64(_) => {
                    let mut num_vals = 0;
                    visit_values(values, &mut |value| {
                        num_vals += 1;
                        let i64_val = value.as_i64().ok_or_else(make_schema_error)?;
                        term_buffer.set_i64(i64_val);
                        postings_writer.subscribe(doc_id, 0u32, term_buffer, ctx);
                        Ok(())
                    })?;
                    if field_entry.has_fieldnorms() {
                        self.fieldnorms_writer.record(doc_id, field, num_vals);
                    }
                }
                FieldType::F64(_) => {
                    let mut num_vals = 0;
                    visit_values(values, &mut |value| {
                        num_vals += 1;
                        let f64_val = value.as_f64().ok_or_else(make_schema_error)?;
                        term_buffer.set_f64(f64_val);
                        postings_writer.subscribe(doc_id, 0u32, term_buffer, ctx);
                        Ok(())
                    })?;
                    if field_entry.has_fieldnorms() {
                        self.fieldnorms_writer.record(doc_id, field, num_vals);
                    }
                }
                FieldType::Bool(_) => {
                    let mut num_vals = 0;
                    visit_values(values, &mut |value| {
                        num_vals += 1;
                        let bool_val = value.as_bool().ok_or_else(make_schema_error)?;
                        term_buffer.set_bool(bool_val);
                        postings_writer.subscribe(doc_id, 0u32, term_buffer, ctx);
                        Ok(())
                    })?;
                    if field_entry.has_fieldnorms() {
                        self.fieldnorms_writer.record(doc_id, field, num_vals);
                    }
                }
                FieldType::Bytes(_) => {
                    let mut num_vals = 0;
                    visit_values(values, &mut |value| {
                        num_vals += 1;
                        let bytes = value.as_bytes().ok_or_else(make_schema_error)?;
                        term_buffer.set_bytes(bytes);
                        postings_writer.subscribe(doc_id, 0u32, term_buffer, ctx);
                        Ok(())
                    })?;
                    if field_entry.has_fieldnorms() {
                        self.fieldnorms_writer.record(doc_id, field, num_vals);
                    }
                }
                FieldType::JsonObject(json_options) => {
                    let text_analyzer =
                        &mut self.per_field_text_analyzers[field.field_id() as usize];

                    self.json_positions_per_path.clear();
                    self.json_path_writer
                        .set_expand_dots(json_options.is_expand_dots_enabled());
                    for json_value in values {
                        self.json_path_writer.clear();

                        index_json_value(
                            doc_id,
                            json_value,
                            text_analyzer,
                            term_buffer,
                            &mut self.json_path_writer,
                            postings_writer,
                            ctx,
                            &mut self.json_positions_per_path,
                        );
                    }
                }
                FieldType::IpAddr(_) => {
                    let mut num_vals = 0;
                    visit_values(values, &mut |value| {
                        num_vals += 1;
                        let ip_addr = value.as_ip_addr().ok_or_else(make_schema_error)?;
                        term_buffer.set_ip_addr(ip_addr);
                        postings_writer.subscribe(doc_id, 0u32, term_buffer, ctx);
                        Ok(())
                    })?;
                    if field_entry.has_fieldnorms() {
                        self.fieldnorms_writer.record(doc_id, field, num_vals);
                    }
                }
                // These fields are not indexed; the `is_indexed()` guard above skips them.
                FieldType::TieBreaker | FieldType::Custom(_) => {
                    unreachable!("the inverted index does not support this field type")
                }
            }
        }
        self.max_doc = doc_id + 1;
        Ok(())
    }
}

/// Visits each non-array value in `values`, recursively flattening any `ReferenceValue::Array`.
fn visit_values<'a, V: Value<'a>>(
    values: impl Iterator<Item = V>,
    f: &mut impl FnMut(ReferenceValue<'a, V>) -> crate::Result<()>,
) -> crate::Result<()> {
    for value in values {
        visit_value(value, f)?;
    }
    Ok(())
}

fn visit_value<'a, V: Value<'a>>(
    value: V,
    f: &mut impl FnMut(ReferenceValue<'a, V>) -> crate::Result<()>,
) -> crate::Result<()> {
    match value.as_value() {
        ReferenceValue::Array(elements) => {
            for elem in elements {
                visit_value(elem, f)?;
            }
            Ok(())
        }
        other => f(other),
    }
}

impl PluginWriter for InvertedIndexPluginWriter {
    fn serialize(
        mut self: Box<Self>,
        segment: &Segment,
        doc_id_map: Option<&DocIdMapping>,
    ) -> crate::Result<()> {
        // Field norms first: postings serialization reads them back below.
        self.fieldnorms_writer.fill_up_to_max_doc(self.max_doc);
        self.fieldnorms_writer
            .serialize(self.fieldnorm_serializer, doc_id_map)
            .map_err(|e| crate::TantivyError::InternalError(e.to_string()))?;

        let fieldnorm_data = segment.open_read(SegmentComponent::FieldNorms)?;
        let fieldnorm_readers = FieldNormReaders::open(fieldnorm_data)?;
        serialize_postings(
            self.ctx,
            self.schema,
            &self.per_field_postings_writers,
            fieldnorm_readers,
            doc_id_map,
            &mut self.postings_serializer,
        )?;
        self.postings_serializer.close()?;
        Ok(())
    }

    fn mem_usage(&self) -> usize {
        self.ctx.mem_usage() + self.fieldnorms_writer.mem_usage()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

// --- Field norm merge ---

fn merge_fieldnorms(ctx: &PluginMergeContext) -> crate::Result<()> {
    let path = ctx
        .target_segment
        .relative_path(SegmentComponent::FieldNorms);
    let write = ctx.target_segment.index().directory().open_write(&path)?;
    let mut serializer = FieldNormsSerializer::from_write(write)?;

    let schema = ctx.schema;
    let fields = FieldNormsWriter::fields_with_fieldnorm(schema);
    let max_doc: usize = ctx
        .readers
        .iter()
        .map(|reader| reader.num_docs() as usize)
        .sum();
    let mut fieldnorms_data = Vec::with_capacity(max_doc);

    for field in fields {
        fieldnorms_data.clear();
        let fieldnorms_readers: Vec<FieldNormReader> = ctx
            .readers
            .iter()
            .map(|reader| reader.get_fieldnorms_reader(field))
            .collect::<Result<_, _>>()?;
        for old_doc_addr in ctx.doc_id_mapping.iter_old_doc_addrs() {
            let reader = &fieldnorms_readers[old_doc_addr.segment_ord as usize];
            let fieldnorm_id = reader.fieldnorm_id(old_doc_addr.doc_id);
            fieldnorms_data.push(fieldnorm_id);
        }
        serializer.serialize_field(field, &fieldnorms_data)?;
    }
    serializer.close()?;
    Ok(())
}

// --- Postings merge helpers (moved from IndexMerger) ---

struct DeltaComputer {
    buffer: Vec<u32>,
}

impl DeltaComputer {
    fn new() -> DeltaComputer {
        DeltaComputer {
            buffer: vec![0u32; 512],
        }
    }

    fn compute_delta(&mut self, positions: &[u32]) -> &[u32] {
        if positions.len() > self.buffer.len() {
            self.buffer.resize(positions.len(), 0u32);
        }
        let mut last_pos = 0u32;
        for (cur_pos, dest) in positions.iter().cloned().zip(self.buffer.iter_mut()) {
            *dest = cur_pos - last_pos;
            last_pos = cur_pos;
        }
        &self.buffer[..positions.len()]
    }
}

fn estimate_total_num_tokens_in_single_segment(
    reader: &SegmentReader,
    field: Field,
) -> crate::Result<u64> {
    if !reader.has_deletes() {
        return Ok(reader.inverted_index(field)?.total_num_tokens());
    }
    if let Some(fieldnorm_reader) = reader.fieldnorms_readers().get_field(field)? {
        let mut count: [usize; 256] = [0; 256];
        for doc in reader.doc_ids_alive() {
            let fieldnorm_id = fieldnorm_reader.fieldnorm_id(doc);
            count[fieldnorm_id as usize] += 1;
        }
        let total_num_tokens = count
            .iter()
            .cloned()
            .enumerate()
            .map(|(fieldnorm_ord, count)| {
                count as u64 * u64::from(FieldNormReader::id_to_fieldnorm(fieldnorm_ord as u8))
            })
            .sum::<u64>();
        return Ok(total_num_tokens);
    }
    let segment_num_tokens = reader.inverted_index(field)?.total_num_tokens();
    if reader.max_doc() == 0 {
        return Ok(0u64);
    }
    let ratio = reader.num_docs() as f64 / reader.max_doc() as f64;
    Ok((segment_num_tokens as f64 * ratio) as u64)
}

fn estimate_total_num_tokens(readers: &[SegmentReader], field: Field) -> crate::Result<u64> {
    let mut total_num_tokens: u64 = 0;
    for reader in readers {
        total_num_tokens += estimate_total_num_tokens_in_single_segment(reader, field)?;
    }
    Ok(total_num_tokens)
}

fn write_postings_for_field(
    readers: &[SegmentReader],
    schema: &Schema,
    indexed_field: Field,
    serializer: &mut InvertedIndexSerializer,
    fieldnorm_reader: Option<FieldNormReader>,
    doc_id_mapping: &SegmentDocIdMapping,
) -> crate::Result<()> {
    debug_time!("write-postings-for-field");
    let mut positions_buffer: Vec<u32> = Vec::with_capacity(1_000);
    let mut delta_computer = DeltaComputer::new();

    let mut max_term_ords: Vec<TermOrdinal> = Vec::new();

    let field_readers: Vec<Arc<InvertedIndexReader>> = readers
        .iter()
        .map(|reader| reader.inverted_index(indexed_field))
        .collect::<crate::Result<Vec<_>>>()?;

    let mut field_term_streams = Vec::new();
    for field_reader in &field_readers {
        let terms = field_reader.terms();
        field_term_streams.push(terms.stream()?);
        max_term_ords.push(terms.num_terms() as u64);
    }

    let mut merged_terms = TermMerger::new(field_term_streams);

    let mut merged_doc_id_map: Vec<Vec<Option<DocId>>> = readers
        .iter()
        .map(|reader| {
            let mut segment_local_map = vec![];
            segment_local_map.resize(reader.max_doc() as usize, None);
            segment_local_map
        })
        .collect();
    for (new_doc_id, old_doc_addr) in doc_id_mapping.iter_old_doc_addrs().enumerate() {
        let segment_map = &mut merged_doc_id_map[old_doc_addr.segment_ord as usize];
        segment_map[old_doc_addr.doc_id as usize] = Some(new_doc_id as DocId);
    }

    let total_num_tokens: u64 = estimate_total_num_tokens(readers, indexed_field)?;

    let mut field_serializer =
        serializer.new_field(indexed_field, total_num_tokens, fieldnorm_reader)?;

    let field_entry = schema.get_field_entry(indexed_field);

    let segment_postings_option = field_entry.field_type().get_index_record_option().expect(
        "Encountered a field that is not supposed to be
                     indexed. Have you modified the schema?",
    );

    let mut segment_postings_containing_the_term: Vec<(usize, SegmentPostings)> = vec![];
    let mut merger = PostingsMerger::new(&merged_doc_id_map);

    while merged_terms.advance() {
        segment_postings_containing_the_term.clear();
        let term_bytes: &[u8] = merged_terms.key();

        let mut total_doc_freq = 0;

        for (segment_ord, term_info) in merged_terms.current_segment_ords_and_term_infos() {
            let segment_reader = &readers[segment_ord];
            let inverted_index: &InvertedIndexReader = &field_readers[segment_ord];
            let segment_postings =
                inverted_index.read_postings_from_terminfo(&term_info, segment_postings_option)?;
            let alive_bitset_opt = segment_reader.alive_bitset();
            let doc_freq = if let Some(alive_bitset) = alive_bitset_opt {
                segment_postings.doc_freq_given_deletes(alive_bitset)
            } else {
                segment_postings.doc_freq()
            };
            if doc_freq > 0u32 {
                total_doc_freq += doc_freq;
                segment_postings_containing_the_term.push((segment_ord, segment_postings));
            }
        }

        if total_doc_freq == 0u32 {
            continue;
        }

        assert!(!segment_postings_containing_the_term.is_empty());

        let has_term_freq = {
            let has_term_freq = !segment_postings_containing_the_term[0]
                .1
                .block_cursor
                .freqs()
                .is_empty();
            for (_, postings) in &segment_postings_containing_the_term[1..] {
                if has_term_freq == postings.block_cursor.freqs().is_empty() {
                    return Err(DataCorruption::comment_only(
                        "Term freqs are inconsistent across segments",
                    )
                    .into());
                }
            }
            has_term_freq
        };

        field_serializer.new_term(term_bytes, total_doc_freq, has_term_freq)?;

        if doc_id_mapping.is_trivial() {
            for (segment_ord, mut postings) in segment_postings_containing_the_term.drain(..) {
                let mapping = &merged_doc_id_map[segment_ord];
                while let Some(doc) = crate::postings::next_mapped_doc(&mut postings, mapping) {
                    let term_freq = if has_term_freq {
                        postings.positions(&mut positions_buffer);
                        postings.term_freq()
                    } else {
                        positions_buffer.clear();
                        0
                    };
                    let delta_positions = delta_computer.compute_delta(&positions_buffer);
                    field_serializer.write_doc(doc, term_freq, delta_positions);
                    postings.advance();
                }
            }
        } else {
            merger.reset(segment_postings_containing_the_term.drain(..));
            while merger.advance() {
                let term_freq = if has_term_freq {
                    merger.positions(&mut positions_buffer);
                    merger.term_freq()
                } else {
                    positions_buffer.clear();
                    0
                };
                let delta_positions = delta_computer.compute_delta(&positions_buffer);
                field_serializer.write_doc(merger.doc(), term_freq, delta_positions);
            }
        }
        field_serializer.close_term()?;
    }
    field_serializer.close()?;
    Ok(())
}

fn write_postings_merge(
    readers: &[SegmentReader],
    schema: &Schema,
    serializer: &mut InvertedIndexSerializer,
    fieldnorm_readers: FieldNormReaders,
    doc_id_mapping: &SegmentDocIdMapping,
) -> crate::Result<()> {
    for (field, field_entry) in schema.fields() {
        let fieldnorm_reader = fieldnorm_readers.get_field(field)?;
        if field_entry.is_indexed() {
            write_postings_for_field(
                readers,
                schema,
                field,
                serializer,
                fieldnorm_reader,
                doc_id_mapping,
            )?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::net::Ipv6Addr;

    use crate::collector::Count;
    use crate::query::{PhraseQuery, TermQuery};
    use crate::schema::{
        Facet, IndexRecordOption, NumericOptions, OwnedValue, Schema, FAST, INDEXED, STORED, TEXT,
    };
    use crate::tokenizer::{PreTokenizedString, Token};
    use crate::{
        DateTime, Index, IndexWriter, SingleSegmentIndexWriter, TantivyDocument, TantivyError, Term,
    };

    #[cfg(not(feature = "compare_hash_only"))]
    #[test]
    fn test_hashmap_size() {
        use super::compute_initial_table_size;

        assert_eq!(compute_initial_table_size(100_000).unwrap(), 1 << 12);
        assert_eq!(compute_initial_table_size(1_000_000).unwrap(), 1 << 15);
        assert_eq!(compute_initial_table_size(15_000_000).unwrap(), 1 << 19);
        assert_eq!(compute_initial_table_size(1_000_000_000).unwrap(), 1 << 19);
        assert_eq!(compute_initial_table_size(4_000_000_000).unwrap(), 1 << 19);
    }

    #[test]
    fn test_index_array_values_for_all_regular_field_types() -> crate::Result<()> {
        let mut schema_builder = Schema::builder();
        let text_field = schema_builder.add_text_field("text", TEXT | FAST | STORED);
        let facet_field = schema_builder.add_facet_field("facet", INDEXED);
        let u64_field = schema_builder.add_u64_field(
            "u64",
            NumericOptions::default()
                .set_indexed()
                .set_fast()
                .set_fieldnorm(),
        );
        let i64_field = schema_builder.add_i64_field("i64", INDEXED | FAST);
        let f64_field = schema_builder.add_f64_field("f64", INDEXED | FAST);
        let bool_field = schema_builder.add_bool_field("bool", INDEXED | FAST);
        let date_field = schema_builder.add_date_field("date", INDEXED | FAST);
        let bytes_field = schema_builder.add_bytes_field("bytes", INDEXED | FAST);
        let ip_field = schema_builder.add_ip_addr_field("ip", INDEXED | FAST);
        let schema = schema_builder.build();

        let dt1 = DateTime::from_timestamp_secs(1_700_000_000);
        let dt2 = DateTime::from_timestamp_secs(1_700_000_100);
        let ip1: Ipv6Addr = "2001:db8::1".parse().unwrap();
        let ip2: Ipv6Addr = "2001:db8::2".parse().unwrap();

        let index = Index::create_in_ram(schema);
        let mut writer: IndexWriter<BTreeMap<_, _>> = index.writer_for_tests()?;

        let mut doc = BTreeMap::new();
        doc.insert(
            text_field,
            OwnedValue::Array(vec![
                OwnedValue::Str("quick brown fox".to_string()),
                OwnedValue::Str("lazy dog".to_string()),
            ]),
        );
        doc.insert(
            facet_field,
            OwnedValue::Array(vec![
                OwnedValue::Facet(Facet::from("/lang/rust")),
                OwnedValue::Facet(Facet::from("/topic/search")),
            ]),
        );
        doc.insert(
            u64_field,
            OwnedValue::Array(vec![OwnedValue::U64(10), OwnedValue::U64(20)]),
        );
        doc.insert(
            i64_field,
            OwnedValue::Array(vec![OwnedValue::I64(-5), OwnedValue::I64(42)]),
        );
        doc.insert(
            f64_field,
            OwnedValue::Array(vec![OwnedValue::F64(1.5), OwnedValue::F64(-2.25)]),
        );
        doc.insert(
            bool_field,
            OwnedValue::Array(vec![OwnedValue::Bool(true), OwnedValue::Bool(false)]),
        );
        doc.insert(
            date_field,
            OwnedValue::Array(vec![OwnedValue::Date(dt1), OwnedValue::Date(dt2)]),
        );
        doc.insert(
            bytes_field,
            OwnedValue::Array(vec![
                OwnedValue::Bytes(b"abc".to_vec()),
                OwnedValue::Bytes(b"xyz".to_vec()),
            ]),
        );
        doc.insert(
            ip_field,
            OwnedValue::Array(vec![OwnedValue::IpAddr(ip1), OwnedValue::IpAddr(ip2)]),
        );

        writer.add_document(doc)?;
        writer.commit()?;

        let reader = index.reader()?;
        let searcher = reader.searcher();

        let assert_term_matches = |term: Term, expected: usize| -> crate::Result<()> {
            let query = TermQuery::new(term, IndexRecordOption::Basic);
            assert_eq!(searcher.search(&query, &Count)?, expected);
            Ok(())
        };

        assert_term_matches(Term::from_field_text(text_field, "quick"), 1)?;
        assert_term_matches(Term::from_field_text(text_field, "dog"), 1)?;

        // Phrase inside one element matches, but across array elements does not due to
        // POSITION_GAP.
        let within_elem_phrase = PhraseQuery::new(vec![
            Term::from_field_text(text_field, "quick"),
            Term::from_field_text(text_field, "brown"),
        ]);
        assert_eq!(searcher.search(&within_elem_phrase, &Count)?, 1);

        let across_elem_phrase = PhraseQuery::new(vec![
            Term::from_field_text(text_field, "fox"),
            Term::from_field_text(text_field, "lazy"),
        ]);
        assert_eq!(searcher.search(&across_elem_phrase, &Count)?, 0);

        // Fieldnorms reflect all indexed tokens/values across array elements.
        let seg_reader = searcher.segment_reader(0);
        assert_eq!(
            seg_reader.get_fieldnorms_reader(text_field)?.fieldnorm(0),
            5
        );
        assert_eq!(seg_reader.get_fieldnorms_reader(u64_field)?.fieldnorm(0), 2);

        assert_term_matches(Term::from_facet(facet_field, &Facet::from("/lang/rust")), 1)?;
        assert_term_matches(Term::from_facet(facet_field, &Facet::from("/topic")), 1)?;
        assert_term_matches(Term::from_field_u64(u64_field, 10), 1)?;
        assert_term_matches(Term::from_field_u64(u64_field, 20), 1)?;
        assert_term_matches(Term::from_field_i64(i64_field, -5), 1)?;
        assert_term_matches(Term::from_field_i64(i64_field, 42), 1)?;
        assert_term_matches(Term::from_field_f64(f64_field, 1.5), 1)?;
        assert_term_matches(Term::from_field_f64(f64_field, -2.25), 1)?;
        assert_term_matches(Term::from_field_bool(bool_field, true), 1)?;
        assert_term_matches(Term::from_field_bool(bool_field, false), 1)?;
        assert_term_matches(Term::from_field_date(date_field, dt1), 1)?;
        assert_term_matches(Term::from_field_date(date_field, dt2), 1)?;
        assert_term_matches(Term::from_field_bytes(bytes_field, b"abc"), 1)?;
        assert_term_matches(Term::from_field_bytes(bytes_field, b"xyz"), 1)?;
        assert_term_matches(Term::from_field_ip_addr(ip_field, ip1), 1)?;
        assert_term_matches(Term::from_field_ip_addr(ip_field, ip2), 1)?;

        // Fast fields stay consistent with inverted index.
        let u64_col = seg_reader.fast_fields().u64("u64")?;
        assert_eq!(u64_col.values_for_doc(0).collect::<Vec<_>>(), vec![10, 20]);

        Ok(())
    }

    #[test]
    fn test_index_array_with_pre_tokenized_text_and_tantivy_document() -> crate::Result<()> {
        let mut schema_builder = Schema::builder();
        let text_field = schema_builder.add_text_field("text", TEXT);
        let schema = schema_builder.build();

        let pre_tok = PreTokenizedString {
            text: "CustomToken".to_string(),
            tokens: vec![Token {
                offset_from: 0,
                offset_to: 11,
                position: 0,
                text: "custom_tok".to_string(),
                position_length: 1,
            }],
        };

        let index = Index::create_in_ram(schema);
        let mut writer = index.writer_for_tests()?;
        let mut doc = TantivyDocument::new();
        doc.add_field_value(
            text_field,
            &OwnedValue::Array(vec![
                OwnedValue::Str("hello".to_string()),
                OwnedValue::Null,
                OwnedValue::PreTokStr(pre_tok),
            ]),
        );
        writer.add_document(doc)?;
        writer.commit()?;

        let reader = index.reader()?;
        let searcher = reader.searcher();
        assert_eq!(
            searcher.search(
                &TermQuery::new(
                    Term::from_field_text(text_field, "hello"),
                    IndexRecordOption::Basic
                ),
                &Count
            )?,
            1
        );
        assert_eq!(
            searcher.search(
                &TermQuery::new(
                    Term::from_field_text(text_field, "custom_tok"),
                    IndexRecordOption::Basic
                ),
                &Count
            )?,
            1
        );
        assert_eq!(
            searcher
                .segment_reader(0)
                .get_fieldnorms_reader(text_field)?
                .fieldnorm(0),
            2
        );
        Ok(())
    }

    #[test]
    fn test_index_nested_and_empty_arrays() -> crate::Result<()> {
        let mut schema_builder = Schema::builder();
        let text_field = schema_builder.add_text_field("text", TEXT);
        let u64_field = schema_builder.add_u64_field("u64", INDEXED);
        let schema = schema_builder.build();

        let index = Index::create_in_ram(schema);
        let mut writer: IndexWriter<BTreeMap<_, _>> = index.writer_for_tests()?;

        let mut nested_doc = BTreeMap::new();
        nested_doc.insert(
            text_field,
            OwnedValue::Array(vec![
                OwnedValue::Array(vec![OwnedValue::Str("alpha".to_string())]),
                OwnedValue::Str("beta".to_string()),
            ]),
        );
        nested_doc.insert(
            u64_field,
            OwnedValue::Array(vec![
                OwnedValue::Array(vec![OwnedValue::U64(1), OwnedValue::U64(2)]),
                OwnedValue::U64(3),
            ]),
        );
        writer.add_document(nested_doc)?;

        let mut empty_doc = BTreeMap::new();
        empty_doc.insert(text_field, OwnedValue::Array(vec![]));
        empty_doc.insert(u64_field, OwnedValue::Array(vec![]));
        writer.add_document(empty_doc)?;

        writer.commit()?;

        let reader = index.reader()?;
        let searcher = reader.searcher();
        assert_eq!(
            searcher.search(
                &TermQuery::new(
                    Term::from_field_text(text_field, "alpha"),
                    IndexRecordOption::Basic
                ),
                &Count
            )?,
            1
        );
        assert_eq!(
            searcher.search(
                &TermQuery::new(
                    Term::from_field_text(text_field, "beta"),
                    IndexRecordOption::Basic
                ),
                &Count
            )?,
            1
        );
        for v in [1u64, 2, 3] {
            assert_eq!(
                searcher.search(
                    &TermQuery::new(Term::from_field_u64(u64_field, v), IndexRecordOption::Basic),
                    &Count
                )?,
                1
            );
        }

        let seg_reader = searcher.segment_reader(0);
        let text_norms = seg_reader.get_fieldnorms_reader(text_field)?;
        assert_eq!(text_norms.fieldnorm(0), 2);
        assert_eq!(text_norms.fieldnorm(1), 0);
        Ok(())
    }

    #[test]
    fn test_index_array_type_mismatch_returns_schema_error() -> crate::Result<()> {
        let mut schema_builder = Schema::builder();
        let u64_field = schema_builder.add_u64_field("u64", INDEXED);
        let schema = schema_builder.build();

        let index = Index::create_in_ram(schema);
        let mut writer: SingleSegmentIndexWriter<BTreeMap<_, _>> =
            SingleSegmentIndexWriter::new(index, 15_000_000)?;

        let mut doc = BTreeMap::new();
        doc.insert(
            u64_field,
            OwnedValue::Array(vec![OwnedValue::U64(1), OwnedValue::Str("bad".to_string())]),
        );
        let err = writer.add_document(doc).unwrap_err();
        assert!(
            matches!(err, TantivyError::SchemaError(_)),
            "expected SchemaError, got {err:?}"
        );
        Ok(())
    }
}
