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
use crate::postings::compression::COMPRESSION_BLOCK_SIZE;
use crate::postings::{
    compute_table_memory_size, serialize_postings, IndexingContext, IndexingPosition,
    InvertedIndexSerializer, PerFieldPostingsWriter, Postings, PostingsMerger, PostingsWriter,
    SegmentPostings,
};
use crate::schema::document::{Document, Value};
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
                    for value in values {
                        let value = value.as_value();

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
                    }
                }
                FieldType::Str(_) => {
                    let mut indexing_position = IndexingPosition::default();
                    for value in values {
                        let value = value.as_value();

                        let mut token_stream = if let Some(text) = value.as_str() {
                            let text_analyzer =
                                &mut self.per_field_text_analyzers[field.field_id() as usize];
                            text_analyzer.token_stream(text)
                        } else if let Some(tok_str) = value.into_pre_tokenized_text() {
                            BoxTokenStream::new(PreTokenizedStream::from(*tok_str.clone()))
                        } else {
                            continue;
                        };

                        assert!(term_buffer.is_empty());
                        postings_writer.index_text(
                            doc_id,
                            &mut *token_stream,
                            term_buffer,
                            ctx,
                            &mut indexing_position,
                        );
                    }
                    if field_entry.has_fieldnorms() {
                        self.fieldnorms_writer
                            .record(doc_id, field, indexing_position.num_tokens);
                    }
                }
                FieldType::U64(_) => {
                    let mut num_vals = 0;
                    for value in values {
                        let value = value.as_value();

                        num_vals += 1;
                        let u64_val = value.as_u64().ok_or_else(make_schema_error)?;
                        term_buffer.set_u64(u64_val);
                        postings_writer.subscribe(doc_id, 0u32, term_buffer, ctx);
                    }
                    if field_entry.has_fieldnorms() {
                        self.fieldnorms_writer.record(doc_id, field, num_vals);
                    }
                }
                FieldType::Date(_) => {
                    let mut num_vals = 0;
                    for value in values {
                        let value = value.as_value();

                        num_vals += 1;
                        let date_val = value.as_datetime().ok_or_else(make_schema_error)?;
                        term_buffer
                            .set_u64(date_val.truncate(DATE_TIME_PRECISION_INDEXED).to_u64());
                        postings_writer.subscribe(doc_id, 0u32, term_buffer, ctx);
                    }
                    if field_entry.has_fieldnorms() {
                        self.fieldnorms_writer.record(doc_id, field, num_vals);
                    }
                }
                FieldType::I64(_) => {
                    let mut num_vals = 0;
                    for value in values {
                        let value = value.as_value();

                        num_vals += 1;
                        let i64_val = value.as_i64().ok_or_else(make_schema_error)?;
                        term_buffer.set_i64(i64_val);
                        postings_writer.subscribe(doc_id, 0u32, term_buffer, ctx);
                    }
                    if field_entry.has_fieldnorms() {
                        self.fieldnorms_writer.record(doc_id, field, num_vals);
                    }
                }
                FieldType::F64(_) => {
                    let mut num_vals = 0;
                    for value in values {
                        let value = value.as_value();
                        num_vals += 1;
                        let f64_val = value.as_f64().ok_or_else(make_schema_error)?;
                        term_buffer.set_f64(f64_val);
                        postings_writer.subscribe(doc_id, 0u32, term_buffer, ctx);
                    }
                    if field_entry.has_fieldnorms() {
                        self.fieldnorms_writer.record(doc_id, field, num_vals);
                    }
                }
                FieldType::Bool(_) => {
                    let mut num_vals = 0;
                    for value in values {
                        let value = value.as_value();
                        num_vals += 1;
                        let bool_val = value.as_bool().ok_or_else(make_schema_error)?;
                        term_buffer.set_bool(bool_val);
                        postings_writer.subscribe(doc_id, 0u32, term_buffer, ctx);
                    }
                    if field_entry.has_fieldnorms() {
                        self.fieldnorms_writer.record(doc_id, field, num_vals);
                    }
                }
                FieldType::Bytes(_) => {
                    let mut num_vals = 0;
                    for value in values {
                        let value = value.as_value();
                        num_vals += 1;
                        let bytes = value.as_bytes().ok_or_else(make_schema_error)?;
                        term_buffer.set_bytes(bytes);
                        postings_writer.subscribe(doc_id, 0u32, term_buffer, ctx);
                    }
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
                    for value in values {
                        let value = value.as_value();

                        num_vals += 1;
                        let ip_addr = value.as_ip_addr().ok_or_else(make_schema_error)?;
                        term_buffer.set_ip_addr(ip_addr);
                        postings_writer.subscribe(doc_id, 0u32, term_buffer, ctx);
                    }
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
    // Segments whose docs all map to `base + old_doc_id` (stacked without deletes) can be
    // remapped a block at a time instead of one `Option<DocId>` lookup per doc.
    let segment_offsets: Vec<Option<DocId>> = if use_block_remap(doc_id_mapping) {
        merged_doc_id_map
            .iter()
            .map(|segment_map| offset_of_segment_map(segment_map))
            .collect()
    } else {
        vec![None; merged_doc_id_map.len()]
    };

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
                if let Some(offset) = segment_offsets[segment_ord] {
                    if can_write_offset_postings(&field_serializer, &mut postings, has_term_freq) {
                        write_offset_postings(
                            &mut field_serializer,
                            &mut postings,
                            offset,
                            mapping.len(),
                            has_term_freq,
                            &mut positions_buffer,
                        );
                        continue;
                    }
                }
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

/// Returns `Some(base)` if `segment_map[i] == Some(base + i)` for every `i`, i.e. the
/// segment is stacked into the merged segment without deletes; `None` otherwise
/// (including for an empty segment, which has no postings to remap).
fn offset_of_segment_map(segment_map: &[Option<DocId>]) -> Option<DocId> {
    let base = (*segment_map.first()?)?;
    let is_offset = segment_map
        .iter()
        .enumerate()
        .all(|(old_doc, new_doc)| *new_doc == base.checked_add(old_doc as DocId));
    is_offset.then_some(base)
}

#[cfg(test)]
thread_local! {
    /// Test-only switch forcing the per-doc remap, to compare its output with the block path.
    static FORCE_PER_DOC_REMAP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
thread_local! {
    /// Test-only count of `write_offset_postings` calls, to check the fast path is taken.
    static BLOCK_REMAP_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn take_block_remap_calls() -> usize {
    BLOCK_REMAP_CALLS.with(|calls| calls.replace(0))
}

#[cfg(test)]
pub(crate) fn with_per_doc_remap<R>(f: impl FnOnce() -> R) -> R {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            FORCE_PER_DOC_REMAP.with(|flag| flag.set(false));
        }
    }
    FORCE_PER_DOC_REMAP.with(|flag| flag.set(true));
    let _reset = Reset;
    f()
}

fn use_block_remap(doc_id_mapping: &SegmentDocIdMapping) -> bool {
    #[cfg(test)]
    if FORCE_PER_DOC_REMAP.with(|flag| flag.get()) {
        return false;
    }
    doc_id_mapping.is_trivial()
}

/// Upper bound on the positions read at once by the block path. A block whose positions
/// exceed it is read in several chunks of whole docs (a single doc with more positions is
/// read alone, as the per-doc path does), so the buffer stays bounded for very long docs.
const MAX_POSITIONS_PER_READ: u64 = 16_384;

/// Whether [`write_offset_postings`] can write this posting list.
///
/// Fields without positions always can. Fields with positions can when the term has no
/// freqs (the per-doc path then writes no positions either) or when the postings carry a
/// position reader. A field with positions and freqs but no position reader keeps the
/// per-doc path, which fails there on its own terms.
fn can_write_offset_postings<W: std::io::Write>(
    field_serializer: &crate::postings::FieldSerializer<'_, W>,
    postings: &mut SegmentPostings,
    has_term_freq: bool,
) -> bool {
    !field_serializer.has_positions()
        || !has_term_freq
        || postings.block_cursor_and_position_reader().1.is_some()
}

/// Block fast path of the stacked merge for a segment whose doc ids map by a plain
/// `offset`.
///
/// Writes exactly what the per-doc loop (`next_mapped_doc` + `positions` +
/// `DeltaComputer` + `write_doc`) writes: every doc of the posting list, in order, as
/// `doc + offset`, with the block's term frequency when `has_term_freq` and `0` otherwise,
/// and, for a field with positions, the docs' position deltas.
///
/// Positions: the per-doc loop reads doc `i`'s `freq(i)` stored deltas at
/// `position_offset() + sum(freqs[..i])`, turns them into absolute positions and turns
/// those back into the same deltas. So the deltas it writes for a block are the block's
/// `sum(freqs)` stored deltas read from `position_offset()`, which is what this function
/// reads, in one call per block (or per chunk of whole docs, see
/// [`MAX_POSITIONS_PER_READ`]).
///
/// Takes whole decoded blocks from the block cursor; only a malformed block (frequencies
/// shorter than docs) is written per doc through the per-doc accessors, which then read
/// the same values the per-doc loop would.
fn write_offset_postings<W: std::io::Write>(
    field_serializer: &mut crate::postings::FieldSerializer<'_, W>,
    postings: &mut SegmentPostings,
    offset: DocId,
    segment_max_doc: usize,
    has_term_freq: bool,
    positions_buffer: &mut Vec<u32>,
) {
    #[cfg(test)]
    BLOCK_REMAP_CALLS.with(|calls| calls.set(calls.get() + 1));
    // A fresh `SegmentPostings` points at the first doc of its first block.
    debug_assert_eq!(postings.block_cursor.docs().first().copied(), {
        let doc = postings.doc();
        (doc != crate::TERMINATED).then_some(doc)
    });
    let with_positions = field_serializer.has_positions() && has_term_freq;
    let (block_cursor, mut position_reader) = postings.block_cursor_and_position_reader();
    debug_assert!(!with_positions || position_reader.is_some());
    loop {
        let docs = block_cursor.docs();
        // The per-doc loop stops at the first `TERMINATED`; doc ids of a valid segment
        // are below `max_doc`, so a block holds none before its end.
        let num_docs = docs
            .iter()
            .position(|&doc| doc == crate::TERMINATED)
            .unwrap_or(docs.len());
        if num_docs == 0 {
            break;
        }
        let docs = &docs[..num_docs];
        // Mirrors the per-doc path, which indexes the segment map with each doc and
        // panics on a doc id out of range. Docs are sorted, so the last one is the max.
        assert!(
            (docs[num_docs - 1] as usize) < segment_max_doc,
            "doc id out of range for its segment"
        );
        if !has_term_freq {
            field_serializer.write_docs_with_offset_and_positions(docs, offset, None, &[]);
        } else if block_cursor.freqs().len() < num_docs
            || (with_positions && !doc_starts_fit_in_u32(&block_cursor.freqs()[..num_docs]))
        {
            // Malformed block, or a block whose doc start offsets do not all fit in a
            // `u32`: per doc, through the same accessors and the same offset arithmetic
            // as the per-doc loop.
            let position_offset = block_cursor.position_offset();
            for (idx, &doc) in docs.iter().enumerate() {
                let term_freq = block_cursor.freq(idx);
                positions_buffer.clear();
                if let Some(position_reader) = position_reader.as_deref_mut() {
                    if with_positions {
                        let read_offset =
                            per_doc_read_offset(position_offset, block_cursor.freqs(), idx);
                        positions_buffer.resize(term_freq as usize, 0u32);
                        position_reader.read(read_offset, positions_buffer);
                    }
                }
                field_serializer.write_doc(doc + offset, term_freq, positions_buffer);
            }
        } else {
            let freqs = &block_cursor.freqs()[..num_docs];
            match position_reader.as_deref_mut() {
                Some(position_reader) if with_positions => write_block_with_positions(
                    field_serializer,
                    position_reader,
                    block_cursor.position_offset(),
                    docs,
                    freqs,
                    offset,
                    positions_buffer,
                ),
                _ => field_serializer.write_docs_with_offset_and_positions(
                    docs,
                    offset,
                    Some(freqs),
                    &[],
                ),
            }
        }
        if num_docs < COMPRESSION_BLOCK_SIZE {
            // A partial block is the last one (or ends at `TERMINATED`).
            break;
        }
        block_cursor.advance();
    }
}

/// Whether the start offset of every doc of a block, `sum(freqs[..i])` relative to the
/// block's `position_offset`, fits in a `u32`.
///
/// The per-doc loop ([`SegmentPostings::append_positions_with_offset`]) sums those
/// frequencies in a `u32` and widens the sum afterwards, while the block path counts in
/// `u64`. The two read the same positions only when no doc start overflows a `u32`, so the
/// block path is taken only then. The prefixes grow with `i`, so only the last doc's start
/// needs checking.
fn doc_starts_fit_in_u32(freqs: &[u32]) -> bool {
    let Some((_, preceding)) = freqs.split_last() else {
        return true;
    };
    preceding
        .iter()
        .try_fold(0u32, |sum, &tf| sum.checked_add(tf))
        .is_some()
}

/// Read offset of doc `idx`'s positions, computed exactly as
/// [`SegmentPostings::append_positions_with_offset`] computes it: the preceding
/// frequencies summed in a `u32`, then widened.
fn per_doc_read_offset(position_offset: u64, freqs: &[u32], idx: usize) -> u64 {
    position_offset + (freqs[..idx].iter().cloned().sum::<u32>() as u64)
}

/// Writes one decoded block of a field with positions: its docs and freqs, and the
/// `sum(freqs)` stored position deltas starting at `position_offset`, read in chunks of
/// whole docs of at most [`MAX_POSITIONS_PER_READ`] positions (or one doc above it).
fn write_block_with_positions<W: std::io::Write>(
    field_serializer: &mut crate::postings::FieldSerializer<'_, W>,
    position_reader: &mut crate::positions::PositionReader,
    mut position_offset: u64,
    docs: &[DocId],
    freqs: &[u32],
    offset: DocId,
    positions_buffer: &mut Vec<u32>,
) {
    debug_assert_eq!(docs.len(), freqs.len());
    let total_positions: u64 = freqs.iter().map(|&tf| tf as u64).sum();
    if total_positions <= MAX_POSITIONS_PER_READ {
        positions_buffer.clear();
        positions_buffer.resize(total_positions as usize, 0u32);
        position_reader.read(position_offset, positions_buffer);
        field_serializer.write_docs_with_offset_and_positions(
            docs,
            offset,
            Some(freqs),
            positions_buffer,
        );
        return;
    }
    let mut start = 0;
    while start < docs.len() {
        let mut end = start;
        let mut num_positions: u64 = 0;
        while end < docs.len()
            && (end == start || num_positions + freqs[end] as u64 <= MAX_POSITIONS_PER_READ)
        {
            num_positions += freqs[end] as u64;
            end += 1;
        }
        positions_buffer.clear();
        positions_buffer.resize(num_positions as usize, 0u32);
        position_reader.read(position_offset, positions_buffer);
        field_serializer.write_docs_with_offset_and_positions(
            &docs[start..end],
            offset,
            Some(&freqs[start..end]),
            positions_buffer,
        );
        position_offset += num_positions;
        start = end;
    }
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
}

/// The merge's block remap path against the per-doc path: same segments, two merges,
/// every file of the merged segment compared byte for byte.
#[cfg(test)]
mod block_remap_tests {
    use proptest::prelude::*;

    use super::{take_block_remap_calls, with_per_doc_remap};
    use crate::index::{Index, SegmentComponent};
    use crate::indexer::merger::IndexMerger;
    use crate::indexer::NoMergePolicy;
    use crate::schema::{
        IndexRecordOption, Schema, TextFieldIndexing, TextOptions, INDEXED, STORED, TEXT,
    };
    use crate::{IndexSettings, IndexWriter, Term};

    /// Few words, so that common terms span several 128-doc blocks; includes non-ASCII.
    const WORDS: [&str; 7] = ["a", "b", "c", "été", "日本", "straße", "z"];

    #[derive(Debug, Clone)]
    struct SegmentSpec {
        /// Each doc is a list of indices into `WORDS`.
        docs: Vec<Vec<usize>>,
        /// Delete every doc whose id modulo `delete_modulo` is 0 (`None`: no deletes).
        delete_modulo: Option<u64>,
    }

    type ComponentBytes = Vec<(SegmentComponent, Vec<u8>)>;

    /// Merges the segments twice; returns the block-path call count and both outputs.
    fn merged_component_bytes(
        segments_spec: &[SegmentSpec],
        index_settings: IndexSettings,
    ) -> (usize, ComponentBytes, ComponentBytes) {
        take_block_remap_calls();
        let mut schema_builder = Schema::builder();
        let basic = schema_builder.add_text_field(
            "basic",
            TextOptions::default().set_indexing_options(
                TextFieldIndexing::default().set_index_option(IndexRecordOption::Basic),
            ),
        );
        let freqs = schema_builder.add_text_field(
            "freqs",
            TextOptions::default().set_indexing_options(
                TextFieldIndexing::default().set_index_option(IndexRecordOption::WithFreqs),
            ),
        );
        let positions = schema_builder.add_text_field("positions", TEXT);
        let id = schema_builder.add_u64_field("id", INDEXED | STORED);
        let index = Index::builder()
            .schema(schema_builder.build())
            .settings(index_settings)
            .create_in_ram()
            .unwrap();
        let mut writer: IndexWriter = index.writer_for_tests().unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));
        let mut next_id = 0u64;
        for segment_spec in segments_spec {
            let first_id = next_id;
            for words in &segment_spec.docs {
                let text = words
                    .iter()
                    .map(|&w| WORDS[w])
                    .collect::<Vec<_>>()
                    .join(" ");
                writer
                    .add_document(doc!(
                        basic => text.clone(),
                        freqs => text.clone(),
                        positions => text,
                        id => next_id,
                    ))
                    .unwrap();
                next_id += 1;
            }
            writer.commit().unwrap();
            if let Some(modulo) = segment_spec.delete_modulo {
                for doc_id in (first_id..next_id).filter(|doc_id| doc_id % modulo == 0) {
                    writer.delete_term(Term::from_field_u64(id, doc_id));
                }
                writer.commit().unwrap();
            }
        }
        let segments = index.searchable_segments().unwrap();
        let merge = |segment| {
            let merger =
                IndexMerger::open(index.schema(), index.settings().clone(), &segments).unwrap();
            merger.write(&segment).unwrap();
            [
                SegmentComponent::Postings,
                SegmentComponent::Positions,
                SegmentComponent::Terms,
                SegmentComponent::FieldNorms,
                SegmentComponent::FastFields,
                SegmentComponent::Store,
            ]
            .into_iter()
            .map(|component| {
                let bytes = segment
                    .open_read(component.clone())
                    .unwrap()
                    .read_bytes()
                    .unwrap()
                    .as_slice()
                    .to_vec();
                (component, bytes)
            })
            .collect::<Vec<_>>()
        };
        let block_path = merge(index.new_segment());
        let block_remap_calls = take_block_remap_calls();
        let per_doc_path = with_per_doc_remap(|| merge(index.new_segment()));
        assert_eq!(take_block_remap_calls(), 0);
        (block_remap_calls, block_path, per_doc_path)
    }

    /// Returns the number of posting lists the block path wrote.
    fn check(segments_spec: &[SegmentSpec], index_settings: IndexSettings) -> usize {
        let (block_remap_calls, block_path, per_doc_path) =
            merged_component_bytes(segments_spec, index_settings);
        for ((component, block), (_, per_doc)) in block_path.iter().zip(&per_doc_path) {
            assert!(
                block == per_doc,
                "{component:?} differs between the block and the per-doc remap"
            );
        }
        block_remap_calls
    }

    fn spec(num_docs: usize, words_per_doc: usize, delete_modulo: Option<u64>) -> SegmentSpec {
        SegmentSpec {
            docs: (0..num_docs)
                .map(|doc| {
                    (0..words_per_doc)
                        .map(|i| (doc * 7 + i * 3 + doc / 5) % WORDS.len())
                        .collect()
                })
                .collect(),
            delete_modulo,
        }
    }

    #[test]
    fn block_remap_matches_per_doc_on_fixed_cases() {
        let settings = IndexSettings::default;
        // Single segment, block boundaries.
        for num_docs in [1, 127, 128, 129, 256, 257, 700] {
            assert!(check(&[spec(num_docs, 3, None)], settings()) > 0);
        }
        // Stacked, no deletes; empty docs in between.
        check(
            &[
                spec(300, 4, None),
                spec(0, 0, None),
                spec(129, 1, None),
                spec(1, 9, None),
            ],
            settings(),
        );
        // Mixed: some segments with deletes (per-doc), others without (block).
        let calls = check(
            &[
                spec(300, 4, Some(3)),
                spec(260, 2, None),
                spec(131, 5, Some(2)),
                spec(140, 3, None),
            ],
            settings(),
        );
        assert!(calls > 0);
        // Every doc of a segment deleted.
        check(&[spec(200, 3, Some(1)), spec(200, 3, None)], settings());
        // All segments with deletes: only the per-doc path.
        assert_eq!(
            check(&[spec(200, 3, Some(2)), spec(200, 3, Some(3))], settings()),
            0
        );
    }

    #[test]
    fn offset_of_segment_map_detects_offsets() {
        let map: Vec<Option<crate::DocId>> = (0..10).map(|i| Some(100 + i)).collect();
        assert_eq!(super::offset_of_segment_map(&map), Some(100));
        let mut with_gap = map.clone();
        with_gap[4] = None;
        assert_eq!(super::offset_of_segment_map(&with_gap), None);
        let mut shuffled = map.clone();
        shuffled.swap(2, 3);
        assert_eq!(super::offset_of_segment_map(&shuffled), None);
        assert_eq!(super::offset_of_segment_map(&[]), None);
        assert_eq!(
            super::offset_of_segment_map(&[Some(u32::MAX)]),
            Some(u32::MAX)
        );
        assert_eq!(
            super::offset_of_segment_map(&[Some(u32::MAX), Some(0)]),
            None
        );
    }

    fn segment_spec_strategy() -> impl Strategy<Value = SegmentSpec> {
        let num_docs = prop_oneof![
            Just(0usize),
            Just(1),
            Just(127),
            Just(128),
            Just(129),
            0usize..400,
        ];
        (num_docs, prop_oneof![Just(None), (1u64..5).prop_map(Some)])
            .prop_flat_map(|(num_docs, delete_modulo)| {
                (
                    proptest::collection::vec(
                        proptest::collection::vec(0..WORDS.len(), 0..6),
                        num_docs,
                    ),
                    Just(delete_modulo),
                )
            })
            .prop_map(|(docs, delete_modulo)| SegmentSpec {
                docs,
                delete_modulo,
            })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]
        #[test]
        fn block_remap_matches_per_doc(
            segments in proptest::collection::vec(segment_spec_strategy(), 1..5),
        ) {
            prop_assume!(segments.iter().any(|segment| !segment.docs.is_empty()));
            check(&segments, IndexSettings::default());
        }
    }
}

/// The merge's block path on fields with positions, against the per-doc path: same
/// segments, two merges, every file of the merged segment compared byte for byte. Covers
/// deletes, a sorted index (stacked when the segments are disjunct, shuffled otherwise),
/// a JSON field, mixed record options, empty segments, and docs with many positions.
#[cfg(test)]
mod positions_block_tests {
    use proptest::prelude::*;
    use serde_json::json;

    use super::{take_block_remap_calls, with_per_doc_remap, MAX_POSITIONS_PER_READ};
    use crate::index::{Index, SegmentComponent};
    use crate::indexer::merger::IndexMerger;
    use crate::indexer::NoMergePolicy;
    use crate::schema::{
        IndexRecordOption, Schema, TextFieldIndexing, TextOptions, FAST, INDEXED, STORED, TEXT,
    };
    use crate::{IndexSettings, IndexSortByField, IndexWriter, Order, Term};

    const WORDS: [&str; 6] = ["a", "b", "été", "日本", "straße", "z"];

    #[derive(Debug, Clone)]
    struct Doc {
        /// Indices into `WORDS`.
        words: Vec<usize>,
        /// Sort key, for the sorted-index cases.
        sort_key: u64,
    }

    #[derive(Debug, Clone)]
    struct SegmentSpec {
        docs: Vec<Doc>,
        /// Delete docs whose id modulo `delete_modulo` is 0 (`None`: no deletes).
        delete_modulo: Option<u64>,
    }

    type ComponentBytes = Vec<(SegmentComponent, Vec<u8>)>;

    /// Builds the index, merges it twice (block path, then per-doc path) and returns the
    /// block-path call count and both outputs.
    fn merge_both_ways(
        segments_spec: &[SegmentSpec],
        sort: Option<Order>,
    ) -> (usize, ComponentBytes, ComponentBytes) {
        take_block_remap_calls();
        let mut schema_builder = Schema::builder();
        let basic = schema_builder.add_text_field(
            "basic",
            TextOptions::default().set_indexing_options(
                TextFieldIndexing::default().set_index_option(IndexRecordOption::Basic),
            ),
        );
        let freqs = schema_builder.add_text_field(
            "freqs",
            TextOptions::default().set_indexing_options(
                TextFieldIndexing::default().set_index_option(IndexRecordOption::WithFreqs),
            ),
        );
        let positions = schema_builder.add_text_field("positions", TEXT);
        let raw_positions = schema_builder.add_text_field(
            "raw_positions",
            TextOptions::default().set_indexing_options(
                TextFieldIndexing::default()
                    .set_tokenizer("raw")
                    .set_index_option(IndexRecordOption::WithFreqsAndPositions),
            ),
        );
        let json_field = schema_builder.add_json_field("json", TEXT);
        let id = schema_builder.add_u64_field("id", INDEXED | STORED | FAST);
        let sort_key = schema_builder.add_u64_field("sort_key", FAST);
        let settings = IndexSettings {
            sort_by_field: sort.map(|order| IndexSortByField {
                field: "sort_key".to_string(),
                order,
            }),
            ..Default::default()
        };
        let index = Index::builder()
            .schema(schema_builder.build())
            .settings(settings)
            .create_in_ram()
            .unwrap();
        let mut writer: IndexWriter = index.writer_for_tests().unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));
        let mut next_id = 0u64;
        for segment_spec in segments_spec {
            let first_id = next_id;
            for doc in &segment_spec.docs {
                let text = doc
                    .words
                    .iter()
                    .map(|&w| WORDS[w])
                    .collect::<Vec<_>>()
                    .join(" ");
                let first_word = doc.words.first().map(|&w| WORDS[w]).unwrap_or("");
                writer
                    .add_document(doc!(
                        basic => text.clone(),
                        freqs => text.clone(),
                        positions => text.clone(),
                        raw_positions => first_word,
                        json_field => json!({"k": text, "n": {"m": first_word}}),
                        id => next_id,
                        sort_key => doc.sort_key,
                    ))
                    .unwrap();
                next_id += 1;
            }
            writer.commit().unwrap();
            if let Some(modulo) = segment_spec.delete_modulo {
                for doc_id in (first_id..next_id).filter(|doc_id| doc_id % modulo == 0) {
                    writer.delete_term(Term::from_field_u64(id, doc_id));
                }
                writer.commit().unwrap();
            }
        }
        let segments = index.searchable_segments().unwrap();
        let merge = |segment| {
            let merger =
                IndexMerger::open(index.schema(), index.settings().clone(), &segments).unwrap();
            merger.write(&segment).unwrap();
            [
                SegmentComponent::Postings,
                SegmentComponent::Positions,
                SegmentComponent::Terms,
                SegmentComponent::FieldNorms,
                SegmentComponent::FastFields,
                SegmentComponent::Store,
            ]
            .into_iter()
            .map(|component| {
                let bytes = segment
                    .open_read(component.clone())
                    .unwrap()
                    .read_bytes()
                    .unwrap()
                    .as_slice()
                    .to_vec();
                (component, bytes)
            })
            .collect::<Vec<_>>()
        };
        let block_path = merge(index.new_segment());
        let block_calls = take_block_remap_calls();
        let per_doc_path = with_per_doc_remap(|| merge(index.new_segment()));
        assert_eq!(take_block_remap_calls(), 0);
        (block_calls, block_path, per_doc_path)
    }

    /// Returns the number of posting lists the block path wrote.
    fn check(segments_spec: &[SegmentSpec], sort: Option<Order>) -> usize {
        let (block_calls, block_path, per_doc_path) = merge_both_ways(segments_spec, sort);
        for ((component, block), (_, per_doc)) in block_path.iter().zip(&per_doc_path) {
            assert!(
                block == per_doc,
                "{component:?} differs between the block and the per-doc path"
            );
        }
        block_calls
    }

    fn segment(docs: Vec<Vec<usize>>, delete_modulo: Option<u64>, first_key: u64) -> SegmentSpec {
        SegmentSpec {
            docs: docs
                .into_iter()
                .enumerate()
                .map(|(i, words)| Doc {
                    words,
                    sort_key: first_key + i as u64,
                })
                .collect(),
            delete_modulo,
        }
    }

    /// `num_docs` docs of `tf` repetitions of a word cycling through `WORDS`, plus `extra`.
    fn repeated(num_docs: usize, tf: usize, extra: usize) -> Vec<Vec<usize>> {
        (0..num_docs)
            .map(|doc| {
                let mut words = vec![doc % 2; tf];
                words.extend((0..extra).map(|i| (doc + i) % WORDS.len()));
                words
            })
            .collect()
    }

    #[test]
    fn positions_block_boundaries() {
        // Per-block position counts below, at and above 128; a term whose positions end
        // exactly on a 128-position boundary (128 docs x tf 1, 64 docs x tf 2).
        for (num_docs, tf) in [
            (1, 1),
            (1, 128),
            (128, 1),
            (64, 2),
            (129, 1),
            (130, 3),
            (300, 7),
        ] {
            let segments = [segment(repeated(num_docs, tf, 0), None, 0)];
            assert!(check(&segments, None) > 0);
        }
    }

    #[test]
    fn positions_read_in_chunks_for_long_docs() {
        // One doc above the read cap (read alone), and a block whose total is above it.
        let cap = MAX_POSITIONS_PER_READ as usize;
        let segments = [
            segment(repeated(3, cap + 5, 2), None, 0),
            segment(repeated(130, cap / 100, 1), None, 3),
        ];
        assert!(check(&segments, None) > 0);
    }

    #[test]
    fn positions_with_deletes_and_empty_segments() {
        let segments = [
            segment(repeated(200, 3, 2), Some(3), 0),
            segment(vec![], None, 200),
            segment(repeated(150, 2, 3), None, 200),
            segment(repeated(140, 1, 1), Some(1), 350),
            segment(repeated(131, 4, 0), None, 490),
        ];
        assert!(check(&segments, None) > 0);
        // Only segments with deletes: per-doc path only.
        let segments = [
            segment(repeated(200, 3, 2), Some(2), 0),
            segment(repeated(200, 3, 2), Some(5), 200),
        ];
        assert_eq!(check(&segments, None), 0);
    }

    #[test]
    fn positions_with_sorted_index() {
        // Disjunct, sorted segments: stacked, so the block path runs.
        let segments = [
            segment(repeated(200, 3, 2), None, 0),
            segment(repeated(150, 2, 1), None, 1_000),
        ];
        assert!(check(&segments, Some(Order::Asc)) > 0);
        // Interleaved keys: shuffled, per-doc path only.
        let segments = [
            segment(repeated(200, 3, 2), None, 0),
            segment(repeated(150, 2, 1), None, 100),
        ];
        assert_eq!(check(&segments, Some(Order::Asc)), 0);
        assert_eq!(check(&segments, Some(Order::Desc)), 0);
    }

    fn words_strategy() -> impl Strategy<Value = Vec<usize>> {
        prop_oneof![
            4 => proptest::collection::vec(0..WORDS.len(), 0..6),
            // Some docs with many repetitions, so blocks hold hundreds of positions.
            1 => (0..WORDS.len(), 0usize..300).prop_map(|(w, n)| vec![w; n]),
        ]
    }

    fn segment_strategy() -> impl Strategy<Value = SegmentSpec> {
        let num_docs = prop_oneof![
            Just(0usize),
            Just(1),
            Just(64),
            Just(128),
            Just(129),
            0usize..300,
        ];
        (num_docs, prop_oneof![Just(None), (1u64..5).prop_map(Some)])
            .prop_flat_map(|(num_docs, delete_modulo)| {
                (
                    proptest::collection::vec((words_strategy(), 0u64..1_000), num_docs),
                    Just(delete_modulo),
                )
            })
            .prop_map(|(docs, delete_modulo)| SegmentSpec {
                docs: docs
                    .into_iter()
                    .map(|(words, sort_key)| Doc { words, sort_key })
                    .collect(),
                delete_modulo,
            })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(24))]
        #[test]
        fn positions_block_path_matches_per_doc(
            segments in proptest::collection::vec(segment_strategy(), 1..5),
            sort in prop_oneof![Just(None), Just(Some(Order::Asc)), Just(Some(Order::Desc))],
        ) {
            prop_assume!(segments.iter().any(|segment| !segment.docs.is_empty()));
            check(&segments, sort);
        }
    }
}

#[cfg(test)]
mod doc_start_overflow_tests {
    use proptest::prelude::*;

    use super::{doc_starts_fit_in_u32, per_doc_read_offset};

    /// 64 docs at frequency 2^26 and one more: the last doc starts 2^32 positions into the
    /// block. The per-doc loop sums in a `u32` (it would read at offset 0 within the block
    /// where overflow wraps), the block path in `u64` (it would read at 2^32), so the
    /// block must take the per-doc path.
    #[test]
    fn test_65_docs_with_last_start_at_2_pow_32_take_the_per_doc_path() {
        let mut freqs = vec![1u32 << 26; 64];
        freqs.push(1);
        assert_eq!(freqs.len(), 65);
        let start_u64: u64 = freqs[..64].iter().map(|&tf| tf as u64).sum();
        assert_eq!(start_u64, 1u64 << 32);
        let start_u32 = freqs[..64]
            .iter()
            .fold(0u32, |sum, &tf| sum.wrapping_add(tf));
        assert_eq!(start_u32, 0);
        assert!(!doc_starts_fit_in_u32(&freqs));
        // The same 64 docs alone end at 2^32, but the last one starts at 63 * 2^26.
        assert!(doc_starts_fit_in_u32(&freqs[..64]));
    }

    #[test]
    fn test_doc_starts_fit_in_u32_edges() {
        assert!(doc_starts_fit_in_u32(&[]));
        assert!(doc_starts_fit_in_u32(&[u32::MAX]));
        assert!(doc_starts_fit_in_u32(&[u32::MAX, u32::MAX]));
        assert!(doc_starts_fit_in_u32(&[u32::MAX - 1, 1, 7]));
        assert!(!doc_starts_fit_in_u32(&[u32::MAX, 1, 1]));
        assert!(!doc_starts_fit_in_u32(&[u32::MAX - 1, 2, 0]));
    }

    proptest! {
        /// Whenever the block path is taken, it reads every doc where the per-doc loop
        /// does.
        #[test]
        fn proptest_block_offsets_match_per_doc_offsets(
            freqs in prop::collection::vec(
                prop_oneof![1u32..5, Just(1u32 << 26), Just(1u32 << 31), Just(u32::MAX)],
                0..=128,
            ),
            position_offset in 0u64..(1 << 40),
        ) {
            let fits = doc_starts_fit_in_u32(&freqs);
            let mut start = 0u64;
            let mut all_starts_fit = true;
            for (idx, &tf) in freqs.iter().enumerate() {
                all_starts_fit &= start <= u32::MAX as u64;
                if all_starts_fit {
                    prop_assert_eq!(
                        per_doc_read_offset(position_offset, &freqs, idx),
                        position_offset + start
                    );
                }
                start += tf as u64;
            }
            prop_assert_eq!(fits, all_starts_fit);
        }
    }
}
