//! This will enhance the request tree with access to the fastfield and metadata.

use std::io;

use columnar::{
    Column, ColumnType, DictionaryEncodedBytesColumn, DictionaryEncodedStrColumn, DynamicColumn,
    DynamicColumnHandle, StrColumnCodec,
};

use crate::aggregation::value_source::ValueSource;
use crate::aggregation::{f64_to_fastfield_u64, Key, ValueSourceRegistry};
use crate::fastfield::plain_codec_not_supported;
use crate::index::SegmentReader;

/// Get the missing value as internal u64 representation
///
/// For terms we use u64::MAX as sentinel value
/// For numerical data we convert the value into the representation
/// we would get from the fast field, when we open it as u64_lenient_for_type.
///
/// That way we can use it the same way as if it would come from the fastfield.
pub(crate) fn get_missing_val_as_u64_lenient(
    column_type: ColumnType,
    column_max_value: u64,
    missing: &Key,
    field_name: &str,
) -> crate::Result<Option<u64>> {
    let missing_val = match missing {
        Key::Str(_) if column_type == ColumnType::Str => Some(column_max_value + 1),
        // Allow fallback to number on text fields
        Key::F64(_) if column_type == ColumnType::Str => Some(column_max_value + 1),
        Key::U64(_) if column_type == ColumnType::Str => Some(column_max_value + 1),
        Key::I64(_) if column_type == ColumnType::Str => Some(column_max_value + 1),
        Key::F64(val) if column_type.numerical_type().is_some() => {
            f64_to_fastfield_u64(*val, &column_type)
        }
        // NOTE: We may loose precision of the passed missing value by casting i64 and u64 to f64.
        Key::I64(val) if column_type.numerical_type().is_some() => {
            f64_to_fastfield_u64(*val as f64, &column_type)
        }
        Key::U64(val) if column_type.numerical_type().is_some() => {
            f64_to_fastfield_u64(*val as f64, &column_type)
        }
        _ => {
            return Err(crate::TantivyError::InvalidArgument(format!(
                "Missing value {missing:?} for field {field_name} is not supported for column \
                 type {column_type:?}"
            )));
        }
    };
    Ok(missing_val)
}

pub(crate) fn get_numeric_or_date_column_types() -> &'static [ColumnType] {
    &[
        ColumnType::F64,
        ColumnType::U64,
        ColumnType::I64,
        ColumnType::DateTime,
    ]
}

/// Returns the registered source for `field_name` in this segment, if any.
///
/// Returns `None` if the field name is not registered, or if the registered source has a type
/// the aggregation cannot consume in this segment.
fn resolve_registered_source(
    reader: &SegmentReader,
    value_sources: &ValueSourceRegistry,
    field_name: &str,
    allowed_column_types_opt: Option<&[ColumnType]>,
) -> crate::Result<Option<Box<dyn ValueSource>>> {
    let Some(provider) = value_sources.get(field_name) else {
        return Ok(None);
    };
    let source_opt = provider.for_segment(reader, allowed_column_types_opt)?;
    let Some(source) = source_opt else {
        return Ok(None);
    };
    let column_type = source.column_type();
    if let Some(allowed_column_types) = allowed_column_types_opt {
        if !allowed_column_types.contains(&column_type) {
            return Ok(None);
        }
    }
    Ok(Some(source))
}

pub(crate) fn get_value_source(
    reader: &SegmentReader,
    value_sources: &ValueSourceRegistry,
    field_name: &str,
    allowed_column_types: Option<&[ColumnType]>,
) -> crate::Result<Box<dyn ValueSource>> {
    if let Some(registered) =
        resolve_registered_source(reader, value_sources, field_name, allowed_column_types)?
    {
        return Ok(registered);
    }
    if let Some(source) =
        open_physical_column_value_sources(reader, field_name, allowed_column_types, true)?.pop()
    {
        return Ok(source);
    }
    // The empty-column shim stays physical on purpose: several fast paths check
    // `as_physical_column()` and would otherwise degrade for a merely absent field.
    Ok(Box::new((
        Column::build_empty_column(reader.num_docs()),
        ColumnType::U64,
    )))
}

pub(crate) fn get_dynamic_columns(
    reader: &SegmentReader,
    field_name: &str,
) -> crate::Result<Vec<columnar::DynamicColumn>> {
    let dyn_col_handles: Vec<DynamicColumnHandle> =
        reader.fast_fields().dynamic_column_handles(field_name)?;
    let dyn_cols: Vec<DynamicColumn> = dyn_col_handles
        .iter()
        .map(DynamicColumnHandle::open)
        .collect::<io::Result<_>>()?;
    assert!(!dyn_cols.is_empty(), "field {field_name} not found");
    Ok(dyn_cols)
}

/// Get all block_value_sources or empty as default.
///
/// Is guaranteed to return at least one column.
pub(crate) fn get_all_value_sources(
    reader: &SegmentReader,
    value_sources: &ValueSourceRegistry,
    field_name: &str,
    allowed_column_types: Option<&[ColumnType]>,
    fallback_type: ColumnType,
) -> crate::Result<Vec<Box<dyn ValueSource>>> {
    // A registered source shadows the physical type fan-out entirely.
    if let Some(registered) =
        resolve_registered_source(reader, value_sources, field_name, allowed_column_types)?
    {
        return Ok(vec![registered]);
    }
    let mut sources: Vec<Box<dyn ValueSource>> =
        open_physical_column_value_sources(reader, field_name, allowed_column_types, false)?;
    if sources.is_empty() {
        sources.push(build_empty_value_source(reader.num_docs(), fallback_type));
    }
    Ok(sources)
}

/// Builds a value source without any value, with the given type.
///
/// `num_rows` is the number of rows of the column (the `max_doc` of the segment).
///
/// A `Str` shim is an empty `DictionaryEncodedStrColumn`, so that it has an (empty) term
/// dictionary, as required by `ValueSource::term_dictionary`.
pub(crate) fn build_empty_value_source(
    num_rows: u32,
    column_type: ColumnType,
) -> Box<dyn ValueSource> {
    if column_type == ColumnType::Str {
        Box::new(DictionaryEncodedStrColumn::wrap(
            DictionaryEncodedBytesColumn::empty(num_rows),
        ))
    } else {
        Box::new((Column::build_empty_column(num_rows), column_type))
    }
}

/// Opens the fast-field columns of `field_name` whose type is allowed, in columnar order.
///
/// Text columns are opened as `DictionaryEncodedStrColumn`, so that the source carries its
/// dictionary. Other columns use their monotonic `u64` mapping.
///
/// If `first_only` is true, at most the first allowed column is returned.
fn open_physical_column_value_sources(
    reader: &SegmentReader,
    field_name: &str,
    allowed_column_types: Option<&[ColumnType]>,
    first_only: bool,
) -> crate::Result<Vec<Box<dyn ValueSource>>> {
    let column_handles: Vec<DynamicColumnHandle> =
        reader.fast_fields().dynamic_column_handles(field_name)?;
    let mut sources: Vec<Box<dyn ValueSource>> = Vec::with_capacity(column_handles.len());
    for handle in column_handles {
        // We skip columns with a type that is not allowed.
        if let Some(allowed_column_types) = allowed_column_types {
            if !allowed_column_types.contains(&handle.column_type()) {
                continue;
            }
        }
        if let Some(column) = open_physical_column_value_source(field_name, handle)? {
            sources.push(column);
            if first_only {
                break;
            }
        }
    }
    Ok(sources)
}

/// Opens a column as a value source.
///
/// Returns `None` if the column cannot be read as `u64`.
///
/// Returns an `InvalidArgument` error for a plain-encoded `Str` or `Bytes` column: aggregations
/// read text as term ords, which plain columns do not have.
fn open_physical_column_value_source(
    field_name: &str,
    column_handle: DynamicColumnHandle,
) -> crate::Result<Option<Box<dyn ValueSource>>> {
    match column_handle.str_codec() {
        // Not a `Str` or `Bytes` column, or a dictionary-encoded one: it has term ords.
        None | Some(StrColumnCodec::Dictionary) => {}
        Some(StrColumnCodec::Plain) => return Err(plain_codec_not_supported(field_name)),
    }
    let column_type = column_handle.column_type();
    if column_type == ColumnType::Str {
        let DynamicColumn::Str(str_column) = column_handle.open()? else {
            return Err(crate::TantivyError::InternalError(
                "the text column could not be opened as a text column".to_string(),
            ));
        };
        // Checked above: the column is dictionary-encoded.
        let Some(dictionary_encoded_str_column) = str_column.into_dictionary_encoded() else {
            return Err(plain_codec_not_supported(field_name));
        };
        return Ok(Some(Box::new(dictionary_encoded_str_column)));
    }
    let Some(column) = column_handle.open_u64_lenient()? else {
        return Ok(None);
    };
    Ok(Some(Box::new((column, column_type))))
}

#[cfg(all(test, feature = "plain_codec"))]
mod tests {
    use columnar::StrColumnCodec;
    use serde_json::json;

    use crate::aggregation::agg_req::Aggregations;
    use crate::aggregation::AggregationCollector;
    use crate::query::AllQuery;
    use crate::schema::{BytesOptions, Schema, TextOptions};
    use crate::{Index, IndexWriter, TantivyError};

    fn create_index() -> Index {
        let mut schema_builder = Schema::builder();
        let plain_text = schema_builder.add_text_field(
            "plain_text",
            TextOptions::default().set_fast_codec(StrColumnCodec::Plain),
        );
        let dictionary_text = schema_builder.add_text_field(
            "dictionary_text",
            TextOptions::default().set_fast_codec(StrColumnCodec::Dictionary),
        );
        let plain_bytes = schema_builder.add_bytes_field(
            "plain_bytes",
            BytesOptions::default().set_fast_codec(StrColumnCodec::Plain),
        );
        let index = Index::create_in_ram(schema_builder.build());
        let mut index_writer: IndexWriter = index.writer_for_tests().unwrap();
        for value in ["a", "b", "a"] {
            index_writer
                .add_document(doc!(
                    plain_text => value,
                    dictionary_text => value,
                    plain_bytes => value.as_bytes().to_vec(),
                ))
                .unwrap();
        }
        index_writer.commit().unwrap();
        index
    }

    fn run_agg(index: &Index, aggs: serde_json::Value) -> crate::Result<serde_json::Value> {
        let aggs: Aggregations = serde_json::from_value(aggs).unwrap();
        let collector = AggregationCollector::from_aggs(aggs, Default::default());
        let searcher = index.reader().unwrap().searcher();
        let agg_res = searcher.search(&AllQuery, &collector)?;
        Ok(serde_json::to_value(agg_res).unwrap())
    }

    #[test]
    fn test_aggregations_reject_plain_codec_with_invalid_argument() {
        let index = create_index();
        let requests = [
            (
                "plain_text",
                json!({"agg": {"terms": {"field": "plain_text"}}}),
            ),
            (
                "plain_text",
                json!({"agg": {"cardinality": {"field": "plain_text"}}}),
            ),
            (
                "plain_text",
                json!({"agg": {"value_count": {"field": "plain_text"}}}),
            ),
            (
                "plain_bytes",
                json!({"agg": {"terms": {"field": "plain_bytes"}}}),
            ),
        ];
        for (field_name, aggs) in requests {
            let error = run_agg(&index, aggs.clone()).unwrap_err();
            let TantivyError::InvalidArgument(message) = &error else {
                panic!("expected an invalid argument error for {aggs}, got {error:?}");
            };
            assert_eq!(
                message,
                &format!(
                    "the fast field `{field_name}` uses the plain codec, which is not supported \
                     by this operation"
                )
            );
        }
    }

    #[test]
    fn test_aggregations_on_dictionary_encoded_text_next_to_plain_fields() {
        let index = create_index();
        let res = run_agg(
            &index,
            json!({
                "terms": {"terms": {"field": "dictionary_text"}},
                "cardinality": {"cardinality": {"field": "dictionary_text"}},
            }),
        )
        .unwrap();
        assert_eq!(
            res["terms"]["buckets"],
            json!([{"key": "a", "doc_count": 2}, {"key": "b", "doc_count": 1}])
        );
        assert_eq!(res["cardinality"]["value"], 2.0);
    }
}
