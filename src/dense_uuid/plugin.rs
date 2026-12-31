use std::collections::BTreeMap;
use std::io::{self, Read, Write};
use std::sync::Arc;

use common::{BinarySerializable, HasLen, TerminatingWrite};

use super::reader::{DenseUuidCursor, DenseUuidEncoder, DenseUuidReader, DenseUuidRun};
use crate::directory::error::OpenReadError;
use crate::index::{SegmentComponent, SegmentReader};
use crate::indexer::doc_id_mapping::MappingType;
use crate::plugin::{PluginMergeContext, PluginWriter, PluginWriterContext, SegmentPlugin};
use crate::schema::{Field, FieldType, Schema};
use crate::space_usage::ComponentSpaceUsage;
use crate::{DocId, Segment, TantivyError};

pub(super) const FORMAT_VERSION: u8 = 1;

/// Cap initial `Vec::with_capacity` allocations when deserializing untrusted `.uuid` bytes.
const MAX_PREALLOC: usize = 4096;

/// Returns the `DenseUuid` fields declared in `schema`.
pub(crate) fn dense_uuid_fields(schema: &Schema) -> Vec<Field> {
    schema
        .fields()
        .filter_map(|(field, entry)| {
            matches!(entry.field_type(), FieldType::DenseUuid).then_some(field)
        })
        .collect()
}

/// Serializes per-field `DenseUuidReader`s into the `.uuid` segment component.
pub(crate) fn serialize_dense_uuids<W: Write + ?Sized>(
    entries: &[(Field, DenseUuidReader)],
    wrt: &mut W,
) -> io::Result<()> {
    FORMAT_VERSION.serialize(wrt)?;
    (entries.len() as u32).serialize(wrt)?;
    for (field, reader) in entries {
        field.field_id().serialize(wrt)?;
        let num_starts = u16::try_from(reader.id_starts().len()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "DenseUuidReader id_starts count exceeds u16::MAX",
            )
        })?;
        num_starts.serialize(wrt)?;
        for &id_start in reader.id_starts() {
            id_start.serialize(wrt)?;
        }
        (reader.runs().len() as u32).serialize(wrt)?;
        for run in reader.runs() {
            run.start_idx.serialize(wrt)?;
            u8::from(run.is_alive).serialize(wrt)?;
            run.len.serialize(wrt)?;
        }
    }
    Ok(())
}

/// Deserializes per-field `DenseUuidReader`s from the `.uuid` segment component.
pub(crate) fn deserialize_dense_uuids<R: Read>(
    reader: &mut R,
) -> io::Result<Vec<(Field, Arc<DenseUuidReader>)>> {
    let version = u8::deserialize(reader)?;
    if version != FORMAT_VERSION {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Unsupported dense_uuid format version: {version}"),
        ));
    }
    let num_fields = u32::deserialize(reader)? as usize;
    let mut result = Vec::with_capacity(num_fields.min(MAX_PREALLOC));
    for _ in 0..num_fields {
        let field = Field::from_field_id(u32::deserialize(reader)?);
        let num_starts = usize::from(u16::deserialize(reader)?);
        let mut id_starts = Vec::with_capacity(num_starts.min(MAX_PREALLOC));
        for _ in 0..num_starts {
            id_starts.push(u128::deserialize(reader)?);
        }
        let num_runs = u32::deserialize(reader)? as usize;
        let mut runs = Vec::with_capacity(num_runs.min(MAX_PREALLOC));
        for _ in 0..num_runs {
            let start_idx = u16::deserialize(reader)?;
            let is_alive = match u8::deserialize(reader)? {
                0 => false,
                1 => true,
                other => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Invalid DenseUuidRun is_alive byte: {other}"),
                    ));
                }
            };
            let len = u32::deserialize(reader)?;
            runs.push(DenseUuidRun {
                start_idx,
                is_alive,
                len,
            });
        }
        result.push((
            field,
            Arc::new(DenseUuidReader::from_runs(id_starts, runs)?),
        ));
    }
    Ok(result)
}

/// Writes the `.uuid` component for a newly finalized segment with `max_doc` documents.
pub(crate) fn write_segment_dense_uuids(segment: &Segment, max_doc: DocId) -> crate::Result<()> {
    let fields = dense_uuid_fields(&segment.schema());
    if fields.is_empty() {
        return Ok(());
    }
    let provider = segment.index().id_start_provider();
    let entries: Vec<(Field, DenseUuidReader)> = fields
        .into_iter()
        .map(|field| {
            let id_start = provider.next_id_start(max_doc)?;
            Ok((field, DenseUuidReader::single(id_start, max_doc)?))
        })
        .collect::<crate::Result<Vec<_>>>()?;
    let mut wrt = segment.open_write(SegmentComponent::DenseUuid)?;
    serialize_dense_uuids(&entries, &mut wrt)?;
    wrt.terminate()?;
    Ok(())
}

/// Sorts source segment readers by their first `DenseUuid` start before stacking so
/// contiguous ranges sit adjacent and coalesce.
pub(crate) fn order_readers_for_merge(
    mut readers: Vec<SegmentReader>,
    field: Field,
) -> Vec<SegmentReader> {
    readers.sort_by_key(|r| {
        r.dense_uuid_reader(field)
            .and_then(|du| du.first_id_start())
            .unwrap_or(u128::MAX)
    });
    readers
}

/// Built-in segment plugin managing the `.uuid` file for `DenseUuid` fields.
pub struct DenseUuidPlugin;

impl SegmentPlugin for DenseUuidPlugin {
    fn extensions(&self) -> &[&str] {
        &["uuid"]
    }

    fn create_writer(&self, _ctx: &PluginWriterContext) -> crate::Result<Box<dyn PluginWriter>> {
        unimplemented!("DenseUuidPlugin is a built-in; written during SegmentWriter::finalize")
    }

    fn merge(&self, ctx: PluginMergeContext) -> crate::Result<()> {
        let fields = dense_uuid_fields(ctx.schema);
        if fields.is_empty() {
            return Ok(());
        }

        let mut merged_entries: Vec<(Field, DenseUuidReader)> = Vec::with_capacity(fields.len());
        for field in fields {
            let sources: Vec<Arc<DenseUuidReader>> = ctx
                .readers
                .iter()
                .map(|reader| {
                    reader.dense_uuid_reader(field).cloned().ok_or_else(|| {
                        TantivyError::from(crate::error::DataCorruption::comment_only(format!(
                            "Missing DenseUuid data for field {:?}",
                            ctx.schema.get_field_name(field)
                        )))
                    })
                })
                .collect::<crate::Result<Vec<_>>>()?;

            let mut encoder = DenseUuidEncoder::new();
            match ctx.doc_id_mapping.mapping_type() {
                MappingType::Stacked => {
                    for src in &sources {
                        for (start, len) in src.iter_alive_ranges() {
                            encoder.push_range(start, len)?;
                        }
                    }
                }
                MappingType::StackedWithDeletes | MappingType::Shuffled => {
                    let mut cursors: Vec<DenseUuidCursor> =
                        sources.iter().map(DenseUuidReader::cursor).collect();
                    for doc_addr in ctx.doc_id_mapping.iter_old_doc_addrs() {
                        let id = cursors[doc_addr.segment_ord as usize].get(doc_addr.doc_id);
                        encoder.push_range(id, 1)?;
                    }
                }
            }
            merged_entries.push((field, encoder.finish()?));
        }

        let mut wrt = ctx.target_segment.open_write(SegmentComponent::DenseUuid)?;
        serialize_dense_uuids(&merged_entries, &mut wrt)?;
        wrt.terminate()?;
        Ok(())
    }

    fn space_usage(
        &self,
        segment_reader: &SegmentReader,
    ) -> crate::Result<BTreeMap<String, ComponentSpaceUsage>> {
        let mut usage = BTreeMap::new();
        match segment_reader.open_read(SegmentComponent::DenseUuid) {
            Ok(file) => {
                usage.insert(
                    "dense_uuid".to_string(),
                    ComponentSpaceUsage::Basic(file.len().into()),
                );
            }
            Err(OpenReadError::FileDoesNotExist(_)) => {}
            Err(err) => return Err(err.into()),
        }
        Ok(usage)
    }
}
