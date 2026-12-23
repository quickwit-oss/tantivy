//! A [`ValueSource`] computing its values with a jitexpr expression.

mod dynamic_term_dictionary;
mod input_column;
mod jitexpr_value_source;
mod term_resolver;

use std::collections::HashMap;
use std::sync::Arc;

use columnar::{ColumnType, DynamicColumnHandle};
use jitexpr::ast::{infer_types, infer_types_with_target, InferredTypeSet, TypeError, UntypedExpr};
use jitexpr::compile::CompiledFn;
use jitexpr::types::VarType;

use self::input_column::InputColumn;
use self::jitexpr_value_source::ConstantValueSource;
pub(crate) use self::jitexpr_value_source::JitExprValueSource;
use super::{ValueSource, ValueSourceProvider};
use crate::aggregation::accessor_helpers::build_empty_value_source;
use crate::{SegmentReader, TantivyError};

/// A [`ValueSourceProvider`] computing values with a jitexpr expression over the fast fields of a
/// segment.
///
/// # Types
///
/// The expr types are resolved for each segment, from the column types of
/// the segment and the column types accepted by the aggregation. The result type can therefore
/// differ from one segment to another: e.g. `(ADD a 1i64)` is `i64` on a segment where `a` is an
/// `i64` column, and `f64` on a segment where `a` is an `f64` column.
///
/// - If the expression can never produce a type accepted by the aggregation (regardless of what
///   columns are present), the aggregation fails. e.g. jitexpr has no date type: date aggregations
///   always fail.
/// - If the expression does not produce an accepted type on a given segment, the source has no
///   value on that segment.
/// - If the expression can only return a string (e.g. `REGEXP_EXTRACT`), and the aggregation
///   accepts `f64` but not strings (e.g. `stats`, `histogram`), the string is parsed as `f64`
///   (without trimming, folding parsed `-0.0` to `0.0`). The doc has no value if the string cannot
///   be parsed, or is not finite.
///
/// # Values
///
/// Each input takes the first value of the doc. A null result means that the doc has no value. See
/// `JitExprValueSource`.
///
/// Values use the monotonic `u64` mapping of fast fields. Text results are term ords of a
/// dictionary built during the evaluation. These ords are not sorted with the terms, so the terms
/// aggregation rejects the options relying on that (e.g. ordering by `_key`).
///
/// # Compilation
///
/// The expression is compiled for each segment, through the expression compilation cache of the
/// index: segments with the same column types share the same compiled function.
#[derive(Clone, Debug)]
pub struct JitExprValueSourceProvider {
    expression: UntypedExpr,
    /// Fast fields read by `expression`, extracted during type inference.
    input_fields: Vec<String>,
}

impl JitExprValueSourceProvider {
    /// Creates a provider. Returns an error if the expression is not well typed.
    pub fn new(expression: UntypedExpr) -> Result<JitExprValueSourceProvider, TypeError> {
        let inferred_types = infer_types(&expression)?;
        let mut input_fields: Vec<String> = inferred_types
            .into_keys()
            .map(|variable_name| variable_name.to_string())
            .collect();
        input_fields.sort();
        Ok(JitExprValueSourceProvider {
            expression,
            input_fields,
        })
    }

    /// Returns the expression evaluated by this provider.
    pub fn expression(&self) -> &UntypedExpr {
        &self.expression
    }

    /// Binds the expression to the columns of the segment and compiles it.
    ///
    /// Same contract as `ValueSourceProvider::for_segment`, but returns the concrete source.
    pub(crate) fn open_segment(
        &self,
        reader: &SegmentReader,
        allowed_column_types: Option<&[ColumnType]>,
    ) -> crate::Result<JitExprSegmentSource> {
        // The checks below only depend on the expression and on the aggregation, so they fail on
        // all of the segments alike.
        let target_types: InferredTypeSet = target_type_set(allowed_column_types);
        if target_types == InferredTypeSet::NONE {
            return Err(TantivyError::InvalidArgument(format!(
                "the jitexpr field `{}` cannot produce any of the column types accepted by the \
                 aggregation: {allowed_column_types:?}",
                self.expression
            )));
        }
        let inferred_types: HashMap<&str, InferredTypeSet> =
            infer_types_with_target(&self.expression, target_types).map_err(|type_error| {
                TantivyError::InvalidArgument(format!(
                    "the jitexpr field `{}` cannot produce any of the types accepted by the \
                     aggregation {target_types}: {type_error}",
                    self.expression
                ))
            })?;

        let mut variable_types: HashMap<&str, VarType> =
            HashMap::with_capacity(inferred_types.len());
        let mut column_handles: HashMap<&str, DynamicColumnHandle> =
            HashMap::with_capacity(inferred_types.len());
        for (variable_name, accepted_types) in inferred_types {
            let Some(handle) = find_input_column_handle(reader, variable_name, accepted_types)
            else {
                // The compiler treats unbound variables as null.
                continue;
            };
            let Some(var_type) = var_type_for_column_type(handle.column_type()) else {
                continue;
            };
            variable_types.insert(variable_name, var_type);
            column_handles.insert(variable_name, handle);
        }

        let mut compiled_fn: Arc<CompiledFn> = reader
            .index()
            .expr_compilation_cache()
            .compile(&self.expression, &variable_types)
            .map_err(|compile_error| {
                TantivyError::InvalidArgument(format!(
                    "the compilation of the expression `{}` failed: {compile_error}",
                    self.expression
                ))
            })?;
        // `compile` uses `ALL` as target type, so a root string expression (e.g. `REGEXP_EXTRACT`)
        // still returns `Str`. Coerce it to `f64` when the aggregation expects a number.
        if compiled_fn.result_type() == VarType::Str && target_types.f64 && !target_types.string {
            // Memoized on the cached compiled function.
            compiled_fn = compiled_fn
                .coerce_result_to_f64()
                .map_err(|compile_error| {
                    TantivyError::InternalError(format!(
                        "the coercion of the expression `{}` to f64 failed: {compile_error}",
                        self.expression
                    ))
                })?;
        }

        let Some(column_type) = column_type_for_result_type(compiled_fn.result_type()) else {
            // The expression is null for all of the docs of the segment.
            return Ok(JitExprSegmentSource::AlwaysNull(ColumnType::U64));
        };
        if let Some(allowed_column_types) = allowed_column_types {
            if !allowed_column_types.contains(&column_type) {
                return Ok(JitExprSegmentSource::AlwaysNull(column_type));
            }
        }

        if compiled_fn.inputs().is_empty() {
            // The expression does not depend on the doc: we evaluate it once.
            let jitexpr_segment_source = if let Some(constant_source) =
                ConstantValueSource::evaluate(compiled_fn.context(), column_type)
            {
                JitExprSegmentSource::Constant(constant_source)
            } else {
                JitExprSegmentSource::AlwaysNull(column_type)
            };
            return Ok(jitexpr_segment_source);
        }

        // The compiler defines the order of the inputs. Do not rely on the inference or on the
        // HashMap iteration order.
        let mut inputs: Vec<InputColumn> = Vec::with_capacity(compiled_fn.inputs().len());
        for compiled_input in compiled_fn.inputs() {
            let Some(handle) = column_handles.remove(compiled_input.variable_name.as_ref()) else {
                return Err(TantivyError::InternalError(format!(
                    "the compiled input `{}` is not bound to a column",
                    compiled_input.variable_name
                )));
            };
            let input = InputColumn::open(&handle)?;
            if input.var_type() != compiled_input.r#type {
                return Err(TantivyError::InternalError(format!(
                    "the compiled input `{}` expects {:?}, but its column has type {}",
                    compiled_input.variable_name,
                    compiled_input.r#type,
                    handle.column_type()
                )));
            }
            inputs.push(input);
        }
        Ok(JitExprSegmentSource::Variable(JitExprValueSource::new(
            compiled_fn.context(),
            column_type,
            inputs,
        )))
    }
}

/// The source of a jitexpr expression on a segment, returned by
/// `JitExprValueSourceProvider::open_segment`.
pub(crate) enum JitExprSegmentSource {
    /// The expression is null for all of the docs, or its result type is not allowed. Holds the
    /// result type (`U64` if the result type is `None`).
    AlwaysNull(ColumnType),
    /// The expression does not depend on the doc, and is not null.
    Constant(ConstantValueSource),
    Variable(JitExprValueSource),
}

impl ValueSourceProvider for JitExprValueSourceProvider {
    fn for_segment(
        &self,
        reader: &SegmentReader,
        allowed_column_types: Option<&[ColumnType]>,
    ) -> crate::Result<Option<Box<dyn ValueSource>>> {
        let source: Box<dyn ValueSource> = match self.open_segment(reader, allowed_column_types)? {
            // An empty source, rather than `None`, so that the jitexpr field shadows a fast
            // field with the same name.
            JitExprSegmentSource::AlwaysNull(column_type) => {
                empty_source(reader, column_type, allowed_column_types)
            }
            JitExprSegmentSource::Constant(constant_source) => Box::new(constant_source),
            JitExprSegmentSource::Variable(value_source) => Box::new(value_source),
        };
        Ok(Some(source))
    }

    fn fast_field_names(&self) -> &[String] {
        &self.input_fields
    }
}

/// Returns the handle of the first column of `name` with a type in `accepted_types`.
///
/// Returns `None` if `name` is not a fast field, or has no column of an accepted type.
fn find_input_column_handle(
    reader: &SegmentReader,
    name: &str,
    accepted_types: InferredTypeSet,
) -> Option<DynamicColumnHandle> {
    let Ok(column_handles) = reader.fast_fields().dynamic_column_handles(name) else {
        // If the call to dynamic_column_handles fails (for instance because the column is not a
        // fast field) we choose to act as if the column was absent.
        return None;
    };
    for handle in column_handles {
        // We return the first column that could be accepted
        let Some(var_type) = var_type_for_column_type(handle.column_type()) else {
            continue;
        };
        if accepted_types.contains(var_type) {
            return Some(handle);
        }
    }
    None
}

fn var_type_for_column_type(column_type: ColumnType) -> Option<VarType> {
    match column_type {
        ColumnType::Bool => Some(VarType::Bool),
        ColumnType::I64 => Some(VarType::I64),
        ColumnType::U64 => Some(VarType::U64),
        ColumnType::F64 => Some(VarType::F64),
        ColumnType::Str => Some(VarType::Str),
        ColumnType::Bytes | ColumnType::IpAddr | ColumnType::DateTime => None,
    }
}

/// Returns the result types matching the column types accepted by the aggregation.
fn target_type_set(allowed_column_types: Option<&[ColumnType]>) -> InferredTypeSet {
    let Some(allowed_column_types) = allowed_column_types else {
        return InferredTypeSet::ALL;
    };
    let mut target_types = InferredTypeSet::NONE;
    for column_type in allowed_column_types {
        match column_type {
            ColumnType::Bool => target_types.boolean = true,
            ColumnType::I64 => target_types.i64 = true,
            ColumnType::U64 => target_types.u64 = true,
            ColumnType::F64 => target_types.f64 = true,
            ColumnType::Str => target_types.string = true,
            // jitexpr has no such types.
            ColumnType::DateTime | ColumnType::IpAddr | ColumnType::Bytes => {}
        }
    }
    target_types
}

/// Returns `None` for an expression that is always null.
fn column_type_for_result_type(result_type: VarType) -> Option<ColumnType> {
    match result_type {
        VarType::Bool => Some(ColumnType::Bool),
        VarType::I64 => Some(ColumnType::I64),
        VarType::U64 => Some(ColumnType::U64),
        VarType::F64 => Some(ColumnType::F64),
        VarType::Str => Some(ColumnType::Str),
        VarType::None => None,
    }
}

/// Returns a source without any value.
///
/// The source gets `column_type` if the aggregation accepts it, and an accepted type otherwise:
/// with a type the aggregation does not accept, the aggregation would use the fast field with the
/// same name instead.
///
/// A `Str` source is an empty `DictionaryEncodedStrColumn`, so that it has an (empty) term
/// dictionary.
fn empty_source(
    reader: &SegmentReader,
    mut column_type: ColumnType,
    allowed_column_types_opt: Option<&[ColumnType]>,
) -> Box<dyn ValueSource> {
    // If the column_type received is not allowed, we just pick the first allowed column type.
    // It is to return an empty col anyway.
    if let Some(allowed_column_types) = allowed_column_types_opt {
        if !allowed_column_types.contains(&column_type) {
            column_type = allowed_column_types.first().copied().unwrap_or(column_type);
        }
    }
    build_empty_value_source(reader.max_doc(), column_type)
}

#[cfg(test)]
mod tests {
    use serde_json::{json, Value};

    use super::*;
    use crate::aggregation::agg_req::Aggregations;
    use crate::aggregation::{AggContextParams, AggregationCollector, ValueSourceRegistry};
    use crate::query::AllQuery;
    use crate::schema::{Schema, FAST, STRING};
    use crate::{Index, TantivyDocument};

    fn registry(jitexpr_fields: &[(&str, &str)]) -> ValueSourceRegistry {
        let mut registry = ValueSourceRegistry::default();
        for (name, expression) in jitexpr_fields {
            let expression = jitexpr::ast::deserialize(expression).unwrap();
            let provider = JitExprValueSourceProvider::new(expression).unwrap();
            registry.register(name, Arc::new(provider));
        }
        registry
    }

    fn try_run_agg(
        index: &Index,
        jitexpr_fields: &[(&str, &str)],
        aggs: Value,
    ) -> crate::Result<Value> {
        let context =
            AggContextParams::default().with_value_sources(Arc::new(registry(jitexpr_fields)));
        let aggs: Aggregations = serde_json::from_value(aggs).unwrap();
        let collector = AggregationCollector::from_aggs(aggs, context);
        let searcher = index.reader().unwrap().searcher();
        let result = searcher.search(&AllQuery, &collector)?;
        Ok(serde_json::to_value(result).unwrap())
    }

    fn run_agg(index: &Index, jitexpr_fields: &[(&str, &str)], aggs: Value) -> Value {
        try_run_agg(index, jitexpr_fields, aggs).unwrap()
    }

    /// Returns the `(key, doc_count)` of the buckets, sorted by key.
    fn sorted_bucket_counts(result: &Value, agg_name: &str) -> Vec<(String, u64)> {
        let mut bucket_counts: Vec<(String, u64)> = result[agg_name]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|bucket| {
                (
                    bucket["key"].to_string(),
                    bucket["doc_count"].as_u64().unwrap(),
                )
            })
            .collect();
        bucket_counts.sort();
        bucket_counts
    }

    /// Two segments. The last doc of each segment has no value.
    fn create_index() -> Index {
        let mut schema_builder = Schema::builder();
        let number = schema_builder.add_u64_field("number", FAST);
        let price = schema_builder.add_f64_field("price", FAST);
        let delta = schema_builder.add_i64_field("delta", FAST);
        let flag = schema_builder.add_bool_field("flag", FAST);
        let label = schema_builder.add_text_field("label", STRING | FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        writer
            .add_document(
                doc!(number => 1u64, price => 1.5f64, delta => -3i64, flag => true, label => "a"),
            )
            .unwrap();
        writer
            .add_document(
                doc!(number => 2u64, price => -2.5f64, delta => 4i64, flag => false, label => "b"),
            )
            .unwrap();
        writer.add_document(doc!()).unwrap();
        writer.commit().unwrap();
        writer
            .add_document(
                doc!(number => 3u64, price => 10.0f64, delta => -1i64, flag => true, label => "a"),
            )
            .unwrap();
        writer.add_document(doc!()).unwrap();
        writer.commit().unwrap();
        index
    }

    #[test]
    fn test_metrics_over_jitexpr_field() {
        let index = create_index();
        let result = run_agg(
            &index,
            &[("#doubled", "(MULTIPLY number 2u64)")],
            json!({
                "s": { "stats": { "field": "#doubled" } },
                "with_missing": { "stats": { "field": "#doubled", "missing": 100.0 } }
            }),
        );
        // The docs without `number` evaluate to null, and have no value.
        assert_eq!(result["s"]["count"], 3);
        assert_eq!(result["s"]["sum"], 12.0);
        assert_eq!(result["s"]["min"], 2.0);
        assert_eq!(result["s"]["max"], 6.0);
        assert_eq!(result["with_missing"]["count"], 5);
        assert_eq!(result["with_missing"]["sum"], 212.0);
    }

    #[test]
    fn test_histogram_and_range_over_jitexpr_field() {
        let index = create_index();
        let result = run_agg(
            &index,
            &[("#shifted", "(ADD price 1.0f64)")],
            json!({
                "h": { "histogram": { "field": "#shifted", "interval": 5.0 } },
                "r": { "range": { "field": "#shifted", "ranges": [{ "to": 0.0 }, { "from": 0.0 }] } }
            }),
        );
        let histogram_counts: Vec<(f64, u64)> = result["h"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|bucket| {
                (
                    bucket["key"].as_f64().unwrap(),
                    bucket["doc_count"].as_u64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            histogram_counts,
            vec![(-5.0, 1), (0.0, 1), (5.0, 0), (10.0, 1)]
        );
        let range_buckets = result["r"]["buckets"].as_array().unwrap();
        assert_eq!(range_buckets[0]["doc_count"], 1);
        assert_eq!(range_buckets[1]["doc_count"], 2);
    }

    /// An aggregation over the identity jitexpr field must match the aggregation over the
    /// field itself. This checks the monotonic mapping of each type.
    #[test]
    fn test_identity_matches_fast_field_for_each_type() {
        let index = create_index();
        for (field, agg_kinds) in [
            ("number", &["terms", "stats"][..]),
            ("price", &["terms", "stats"][..]),
            ("delta", &["terms", "stats"][..]),
            ("flag", &["terms"][..]),
            ("label", &["terms", "cardinality"][..]),
        ] {
            for agg_kind in agg_kinds {
                let agg_on =
                    |field_name: &str| json!({ "agg": { *agg_kind: { "field": field_name } } });
                let expected = run_agg(&index, &[], agg_on(field));
                let actual = run_agg(&index, &[("#jitexpr", field)], agg_on("#jitexpr"));
                assert_eq!(actual, expected, "{agg_kind} over {field}");
            }
        }
    }

    #[test]
    fn test_registered_name_shadows_fast_field() {
        let index = create_index();
        // The variable `number` is the fast field, the aggregated `number` is the jitexpr
        // field.
        let result = run_agg(
            &index,
            &[("number", "(MULTIPLY number 10u64)")],
            json!({ "s": { "sum": { "field": "number" } } }),
        );
        assert_eq!(result["s"]["value"], 60.0);
    }

    #[test]
    fn test_constant_jitexpr_field() {
        let index = create_index();
        let result = run_agg(
            &index,
            &[("#three", "(ADD 1u64 2u64)"), ("#constant_text", r#""x""#)],
            json!({
                "s": { "stats": { "field": "#three" } },
                "t": { "terms": { "field": "#constant_text" } }
            }),
        );
        assert_eq!(result["s"]["count"], 5);
        assert_eq!(result["s"]["sum"], 15.0);
        assert_eq!(
            sorted_bucket_counts(&result, "t"),
            vec![(r#""x""#.to_string(), 5)]
        );
    }

    #[test]
    fn test_unknown_variable_has_no_value() {
        let index = create_index();
        let result = run_agg(
            &index,
            &[("#unknown", "(ADD absent_field 1u64)")],
            json!({ "s": { "stats": { "field": "#unknown" } } }),
        );
        assert_eq!(result["s"]["count"], 0);
    }

    #[test]
    fn test_always_null_text_jitexpr_field() {
        let index = create_index();
        // The regexp never matches: a constant null `Str` expression.
        let expression = r#"(REGEXP_EXTRACT "abc" "(z)" 1u64)"#;
        let provider =
            JitExprValueSourceProvider::new(jitexpr::ast::deserialize(expression).unwrap())
                .unwrap();
        let searcher = index.reader().unwrap().searcher();
        let segment_reader = searcher.segment_reader(0);
        let source = provider
            .for_segment(segment_reader, None)
            .unwrap()
            .expect("a jitexpr field always returns a source");
        assert_eq!(source.column_type(), ColumnType::Str);
        let term_dictionary = source
            .term_dictionary()
            .expect("a `Str` source has a term dictionary");
        assert_eq!(term_dictionary.num_terms(), 0);
    }

    #[test]
    fn test_incompatible_jitexpr_field_is_an_error() {
        let index = create_index();
        let err = try_run_agg(
            &index,
            &[("#is_null", "(IS_NULL label)")],
            json!({ "s": { "stats": { "field": "#is_null" } } }),
        )
        .unwrap_err();
        assert!(err.to_string().contains("cannot produce"), "{err}");
        // jitexpr has no date type.
        let err = try_run_agg(
            &index,
            &[("#doubled", "(MULTIPLY number 2u64)")],
            json!({ "h": { "date_histogram": { "field": "#doubled", "fixed_interval": "1d" } } }),
        )
        .unwrap_err();
        assert!(err.to_string().contains("cannot produce"), "{err}");
    }

    /// Two segments, with a `msg` text field. Only "latency=12" and "latency=30" hold a number.
    fn create_latency_index() -> Index {
        let mut schema_builder = Schema::builder();
        let msg = schema_builder.add_text_field("msg", STRING | FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        writer.add_document(doc!(msg => "latency=12")).unwrap();
        writer.add_document(doc!(msg => "latency=abc")).unwrap();
        writer.add_document(doc!()).unwrap();
        writer.commit().unwrap();
        writer.add_document(doc!(msg => "latency=30")).unwrap();
        writer.add_document(doc!(msg => "no latency")).unwrap();
        writer.commit().unwrap();
        index
    }

    const LATENCY_FIELD: (&str, &str) =
        ("#latency", r#"(REGEXP_EXTRACT msg "latency=(\\w+)" 1u64)"#);

    #[test]
    fn test_str_jitexpr_field_is_parsed_as_f64_in_metrics() {
        let index = create_latency_index();
        let result = run_agg(
            &index,
            &[LATENCY_FIELD],
            json!({
                "s": { "stats": { "field": "#latency" } },
                "with_missing": { "stats": { "field": "#latency", "missing": 1.0 } },
                "p": { "percentiles": { "field": "#latency", "percents": [50.0] } }
            }),
        );
        assert_eq!(result["s"]["count"], 2);
        assert_eq!(result["s"]["sum"], 42.0);
        assert_eq!(result["s"]["min"], 12.0);
        assert_eq!(result["s"]["max"], 30.0);
        // The docs where the string cannot be parsed have no value, and get `missing`.
        assert_eq!(result["with_missing"]["count"], 5);
        assert_eq!(result["with_missing"]["sum"], 45.0);
        assert!(result["p"]["values"]["50.0"].as_f64().is_some());
    }

    #[test]
    fn test_str_jitexpr_field_is_parsed_as_f64_in_histogram_and_range() {
        let index = create_latency_index();
        let result = run_agg(
            &index,
            &[LATENCY_FIELD],
            json!({
                "h": { "histogram": { "field": "#latency", "interval": 20.0 } },
                "r": { "range": { "field": "#latency", "ranges": [{ "to": 20.0 }, { "from": 20.0 }] } }
            }),
        );
        assert_eq!(
            sorted_bucket_counts(&result, "h"),
            vec![("0.0".to_string(), 1), ("20.0".to_string(), 1)]
        );
        let range_counts: Vec<u64> = result["r"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|bucket| bucket["doc_count"].as_u64().unwrap())
            .collect();
        assert_eq!(range_counts, vec![1, 1]);
    }

    #[test]
    fn test_str_jitexpr_field_stays_a_str_in_terms_and_count() {
        let index = create_latency_index();
        let result = run_agg(
            &index,
            &[LATENCY_FIELD],
            json!({
                "t": { "terms": { "field": "#latency" } },
                "c": { "value_count": { "field": "#latency" } },
                "card": { "cardinality": { "field": "#latency" } }
            }),
        );
        assert_eq!(
            sorted_bucket_counts(&result, "t"),
            vec![
                ("\"12\"".to_string(), 1),
                ("\"30\"".to_string(), 1),
                ("\"abc\"".to_string(), 1)
            ]
        );
        // `value_count` and `cardinality` accept strings, so `"abc"` is kept.
        assert_eq!(result["c"]["value"], 3.0);
        assert_eq!(result["card"]["value"], 3.0);
    }

    #[test]
    fn test_str_jitexpr_field_in_date_histogram_is_an_error() {
        let index = create_latency_index();
        let err = try_run_agg(
            &index,
            &[LATENCY_FIELD],
            json!({ "h": { "date_histogram": { "field": "#latency", "fixed_interval": "1d" } } }),
        )
        .unwrap_err();
        assert!(err.to_string().contains("cannot produce"), "{err}");
    }

    #[test]
    fn test_str_to_f64_parsing_edge_cases_and_negative_zero() {
        let mut schema_builder = Schema::builder();
        let raw = schema_builder.add_text_field("raw", STRING | FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        for value in [
            "12.5", "-3", "1e3", "-0", "-0.0", "", " 1", "1 ", "abc", "NaN", "nan", "inf", "-inf",
            "+inf", "Infinity", "1e309", "-1e309",
        ] {
            writer.add_document(doc!(raw => value)).unwrap();
        }
        writer.commit().unwrap();

        let result = run_agg(
            &index,
            &[("#val", r#"(TRIM raw "x" "both")"#)],
            json!({
                "s": { "stats": { "field": "#val" } },
                "r": { "range": { "field": "#val", "ranges": [{ "to": 0.0 }, { "from": 0.0 }] } }
            }),
        );
        // Valid finite values: 12.5, -3.0, 1000.0, 0.0, 0.0.
        assert_eq!(result["s"]["count"], 5);
        assert_eq!(result["s"]["sum"], 1009.5);
        assert_eq!(result["s"]["min"], -3.0);
        assert_eq!(result["s"]["max"], 1000.0);
        // `-0` and `-0.0` are folded to `0.0`, so they land in `[0.0, +inf)` rather than `(-inf,
        // 0.0)`.
        let range_counts: Vec<u64> = result["r"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|bucket| bucket["doc_count"].as_u64().unwrap())
            .collect();
        assert_eq!(range_counts, vec![1, 4]);
    }

    #[test]
    fn test_constant_str_fn_and_str_literal_in_stats() {
        let index = create_index();
        let result = run_agg(
            &index,
            &[
                ("#const_num", r#"(TRIM "42.5" "x" "both")"#),
                ("#const_bad", r#"(TRIM "not_a_number" "x" "both")"#),
            ],
            json!({
                "num": { "stats": { "field": "#const_num" } },
                "bad": { "stats": { "field": "#const_bad" } },
                "bad_with_missing": { "stats": { "field": "#const_bad", "missing": 1.0 } }
            }),
        );
        assert_eq!(result["num"]["count"], 5);
        assert_eq!(result["num"]["sum"], 212.5);
        assert_eq!(result["bad"]["count"], 0);
        assert_eq!(result["bad_with_missing"]["count"], 5);
        assert_eq!(result["bad_with_missing"]["sum"], 5.0);

        // Bare string literals are not coerced to numbers.
        let err = try_run_agg(
            &index,
            &[("#lit", r#""42.5""#)],
            json!({ "s": { "stats": { "field": "#lit" } } }),
        )
        .unwrap_err();
        assert!(err.to_string().contains("cannot produce"), "{err}");
    }

    #[test]
    fn test_mixed_str_and_numeric_jitexpr_in_aggs() {
        let index = create_latency_index();
        let result = run_agg(
            &index,
            &[(
                "#latency_sec",
                r#"(DIVIDE (REGEXP_EXTRACT msg "latency=(\\w+)" 1u64) 1000f64)"#,
            )],
            json!({
                "s": { "stats": { "field": "#latency_sec" } },
                "with_missing": { "stats": { "field": "#latency_sec", "missing": 0.0 } }
            }),
        );
        assert_eq!(result["s"]["count"], 2);
        assert!((result["s"]["sum"].as_f64().unwrap() - 0.042).abs() < 1e-12);
        assert!((result["s"]["min"].as_f64().unwrap() - 0.012).abs() < 1e-12);
        assert!((result["s"]["max"].as_f64().unwrap() - 0.030).abs() < 1e-12);
        assert_eq!(result["with_missing"]["count"], 5);
        assert!((result["with_missing"]["sum"].as_f64().unwrap() - 0.042).abs() < 1e-12);
    }

    #[test]
    fn test_bare_str_variable_is_not_coerced_in_stats() {
        let mut schema_builder = Schema::builder();
        let raw = schema_builder.add_text_field("raw", STRING | FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        writer.add_document(doc!(raw => "12")).unwrap();
        writer.add_document(doc!(raw => "30")).unwrap();
        writer.commit().unwrap();

        let result = run_agg(
            &index,
            &[("#raw", "raw")],
            json!({ "s": { "stats": { "field": "#raw" } } }),
        );
        assert_eq!(result["s"]["count"], 0);
    }

    #[test]
    fn test_str_to_f64_with_repeated_terms_and_missing_segment() {
        let mut schema_builder = Schema::builder();
        let msg = schema_builder.add_text_field("msg", STRING | FAST);
        let other = schema_builder.add_u64_field("other", FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        // Segment 0: repeated valid and repeated unparseable terms (exercises term-ord memo).
        for _ in 0..3 {
            writer.add_document(doc!(msg => "latency=10")).unwrap();
        }
        for _ in 0..2 {
            writer.add_document(doc!(msg => "latency=abc")).unwrap();
        }
        writer.commit().unwrap();
        // Segment 1: `msg` column is completely absent on this segment.
        writer.add_document(doc!(other => 1u64)).unwrap();
        writer.add_document(doc!(other => 2u64)).unwrap();
        writer.commit().unwrap();

        let result = run_agg(
            &index,
            &[
                LATENCY_FIELD,
                (
                    "#latency_sec",
                    r#"(DIVIDE (REGEXP_EXTRACT msg "latency=(\\w+)" 1u64) 10f64)"#,
                ),
            ],
            json!({
                "root": { "stats": { "field": "#latency" } },
                "root_missing": { "stats": { "field": "#latency", "missing": 1.0 } },
                "mixed": { "stats": { "field": "#latency_sec" } },
                "mixed_missing": { "stats": { "field": "#latency_sec", "missing": 0.5 } }
            }),
        );
        assert_eq!(result["root"]["count"], 3);
        assert_eq!(result["root"]["sum"], 30.0);
        // 3 valid (30.0) + 2 unparseable + 2 missing-segment docs -> 4 * 1.0.
        assert_eq!(result["root_missing"]["count"], 7);
        assert_eq!(result["root_missing"]["sum"], 34.0);
        assert_eq!(result["mixed"]["count"], 3);
        assert_eq!(result["mixed"]["sum"], 3.0);
        assert_eq!(result["mixed_missing"]["count"], 7);
        assert_eq!(result["mixed_missing"]["sum"], 5.0);
    }

    #[test]
    fn test_if_str_fn_with_numeric_default_in_stats() {
        let mut schema_builder = Schema::builder();
        let msg = schema_builder.add_text_field("msg", STRING | FAST);
        let flag = schema_builder.add_bool_field("flag", FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        writer
            .add_document(doc!(msg => "latency=12", flag => true))
            .unwrap();
        writer
            .add_document(doc!(msg => "latency=30", flag => true))
            .unwrap();
        writer
            .add_document(doc!(msg => "latency=7", flag => false))
            .unwrap();
        writer.commit().unwrap();

        let result = run_agg(
            &index,
            &[(
                "#f",
                r#"(IF flag (REGEXP_EXTRACT msg "latency=(\\w+)" 1u64) 0i64)"#,
            )],
            json!({ "s": { "stats": { "field": "#f" } } }),
        );
        assert_eq!(result["s"]["count"], 3);
        assert_eq!(result["s"]["sum"], 42.0);
    }

    #[test]
    fn test_multivalued_inputs_use_first_value() {
        let mut schema_builder = Schema::builder();
        let number = schema_builder.add_u64_field("number", FAST);
        let other = schema_builder.add_u64_field("other", FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        writer
            .add_document(doc!(number => 1u64, number => 2u64, other => 10u64, other => 20u64))
            .unwrap();
        writer
            .add_document(doc!(number => 3u64, other => 30u64))
            .unwrap();
        writer.add_document(doc!(other => 40u64)).unwrap();
        writer.commit().unwrap();

        // Each input takes the first value of the doc. The doc without `number` is null.
        let result = run_agg(
            &index,
            &[("#sum", "(ADD number other)")],
            json!({
                "s": { "stats": { "field": "#sum" } },
                "t": { "terms": { "field": "#sum" } }
            }),
        );
        assert_eq!(result["s"]["count"], 2);
        assert_eq!(result["s"]["sum"], 11.0 + 33.0);
        assert_eq!(
            sorted_bucket_counts(&result, "t"),
            vec![("11".to_string(), 1), ("33".to_string(), 1)]
        );

        // A doc without a value for an input is evaluated with null.
        let result = run_agg(
            &index,
            &[("#is_null", "(IS_NULL number)")],
            json!({ "t": { "terms": { "field": "#is_null" } } }),
        );
        // Bool keys are serialized as 0 / 1, like for a bool fast field.
        assert_eq!(
            sorted_bucket_counts(&result, "t"),
            vec![("0".to_string(), 2), ("1".to_string(), 1)]
        );
    }

    /// Two segments, in which the labels are first seen in a different order.
    fn create_label_index() -> Index {
        let mut schema_builder = Schema::builder();
        let label = schema_builder.add_text_field("label", STRING | FAST);
        let score = schema_builder.add_u64_field("score", FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        for (label_value, score_value) in [("b", 1u64), ("a", 2), ("b", 3), ("c", 4)] {
            writer
                .add_document(doc!(label => label_value, score => score_value))
                .unwrap();
        }
        writer.add_document(doc!(score => 100u64)).unwrap();
        writer.commit().unwrap();
        for (label_value, score_value) in [("c", 5u64), ("a", 6), ("b", 7)] {
            writer
                .add_document(doc!(label => label_value, score => score_value))
                .unwrap();
        }
        // A multivalued doc: only its first value, `a`, is used.
        writer
            .add_document(doc!(label => "a", label => "d", score => 8u64))
            .unwrap();
        writer.commit().unwrap();
        index
    }

    #[test]
    fn test_terms_over_jitexpr_text_field() {
        let index = create_label_index();
        let result = run_agg(
            &index,
            &[("#upper", "(UPPER label)")],
            json!({
                "t": {
                    "terms": { "field": "#upper" },
                    "aggs": { "score_sum": { "sum": { "field": "score" } } }
                }
            }),
        );
        let keys_counts_sums: Vec<(&str, u64, f64)> = result["t"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|bucket| {
                (
                    bucket["key"].as_str().unwrap(),
                    bucket["doc_count"].as_u64().unwrap(),
                    bucket["score_sum"]["value"].as_f64().unwrap(),
                )
            })
            .collect();
        assert_eq!(
            keys_counts_sums,
            vec![("A", 3, 16.0), ("B", 3, 11.0), ("C", 2, 9.0)]
        );
    }

    #[test]
    fn test_terms_ordered_by_sub_aggregation_over_jitexpr_text_field() {
        let index = create_label_index();
        let result = run_agg(
            &index,
            &[("#upper", "(UPPER label)")],
            json!({
                "t": {
                    "terms": { "field": "#upper", "order": { "score_min": "asc" } },
                    "aggs": { "score_min": { "min": { "field": "score" } } }
                }
            }),
        );
        let keys: Vec<&str> = result["t"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|bucket| bucket["key"].as_str().unwrap())
            .collect();
        assert_eq!(keys, vec!["B", "A", "C"]);
    }

    #[test]
    fn test_cardinality_over_jitexpr_text_field() {
        let index = create_label_index();
        let result = run_agg(
            &index,
            &[("#first_letter", "(LEFT (UPPER label) 1u64)")],
            json!({ "c": { "cardinality": { "field": "#first_letter" } } }),
        );
        assert_eq!(result["c"]["value"], 3.0);
    }

    #[test]
    fn test_unsupported_terms_options_on_jitexpr_text_field() {
        let index = create_label_index();
        let jitexpr_fields = [("#upper", "(UPPER label)")];
        for (terms_req, expected_message) in [
            (
                json!({ "field": "#upper", "order": { "_key": "asc" } }),
                "ordered by `_key`",
            ),
            (
                json!({ "field": "#upper", "min_doc_count": 0 }),
                "`min_doc_count: 0`",
            ),
            (
                json!({ "field": "#upper", "include": "A.*" }),
                "`include` / `exclude`",
            ),
            (
                json!({ "field": "#upper", "exclude": ["A"] }),
                "`include` / `exclude`",
            ),
            (json!({ "field": "#upper", "missing": "NONE" }), "`missing`"),
        ] {
            let err = try_run_agg(
                &index,
                &jitexpr_fields,
                json!({ "t": { "terms": terms_req } }),
            )
            .unwrap_err();
            assert!(
                err.to_string().contains(expected_message),
                "{terms_req}: {err}"
            );
        }
    }

    #[test]
    fn test_terms_ordered_by_key_over_jitexpr_numeric_field() {
        let index = create_index();
        // `delta + 10` is 7, 14 and 9, over two segments.
        let jitexpr_fields = [("#shifted", "(ADD delta 10i64)")];
        for (terms_req, expected_keys) in [
            (
                json!({ "field": "#shifted", "order": { "_key": "asc" } }),
                vec![7.0, 9.0, 14.0],
            ),
            (
                json!({ "field": "#shifted", "order": { "_key": "desc" } }),
                vec![14.0, 9.0, 7.0],
            ),
            (
                json!({ "field": "#shifted", "order": { "_key": "asc" }, "size": 2 }),
                vec![7.0, 9.0],
            ),
        ] {
            let result = run_agg(
                &index,
                &jitexpr_fields,
                json!({ "t": { "terms": terms_req } }),
            );
            let keys: Vec<f64> = result["t"]["buckets"]
                .as_array()
                .unwrap()
                .iter()
                .map(|bucket| bucket["key"].as_f64().unwrap())
                .collect();
            assert_eq!(keys, expected_keys, "{terms_req}");
        }
    }

    #[test]
    fn test_min_doc_count_zero_rejected_on_jitexpr_numeric_field() {
        let index = create_index();
        let err = try_run_agg(
            &index,
            &[("#shifted", "(ADD delta 10i64)")],
            json!({ "t": { "terms": { "field": "#shifted", "min_doc_count": 0 } } }),
        )
        .unwrap_err();
        assert!(err.to_string().contains("`min_doc_count: 0`"), "{err}");
    }

    #[test]
    fn test_missing_on_segment_where_jitexpr_field_is_untyped_null() {
        let mut schema_builder = Schema::builder();
        let json_field = schema_builder.add_json_field("j", FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        writer
            .add_document(doc!(json_field => json!({ "delta": -3 })))
            .unwrap();
        writer.commit().unwrap();
        // `j.delta` is absent from this segment: the expression has no type on it.
        writer.add_document(doc!()).unwrap();
        writer.commit().unwrap();

        let jitexpr_fields = [("#f", "(ADD j.delta 1i64)")];
        let result = run_agg(
            &index,
            &jitexpr_fields,
            json!({
                "with_missing": { "sum": { "field": "#f", "missing": -10.0 } },
                "without_missing": { "sum": { "field": "#f" } }
            }),
        );
        assert_eq!(result["with_missing"]["value"], -12.0);
        assert_eq!(result["without_missing"]["value"], -2.0);
    }

    #[test]
    fn test_result_type_is_resolved_per_segment() {
        let mut schema_builder = Schema::builder();
        let json_field = schema_builder.add_json_field("j", FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        writer
            .add_document(doc!(json_field => json!({ "x": 2 })))
            .unwrap();
        writer.commit().unwrap();
        writer
            .add_document(doc!(json_field => json!({ "x": 1.5 })))
            .unwrap();
        writer.commit().unwrap();

        let expression = jitexpr::ast::deserialize("(ADD j.x 1i64)").unwrap();
        let provider = JitExprValueSourceProvider::new(expression).unwrap();
        let searcher = index.reader().unwrap().searcher();
        let mut column_types: Vec<ColumnType> = Vec::new();
        for segment_reader in searcher.segment_readers() {
            let source = provider
                .for_segment(segment_reader, None)
                .unwrap()
                .expect("a jitexpr field always returns a source");
            column_types.push(source.column_type());
        }
        column_types.sort_by_key(|column_type| column_type.to_code());
        assert_eq!(column_types, vec![ColumnType::I64, ColumnType::F64]);

        let result = run_agg(
            &index,
            &[("#x_plus_one", "(ADD j.x 1i64)")],
            json!({ "s": { "stats": { "field": "#x_plus_one" } } }),
        );
        assert_eq!(result["s"]["count"], 2);
        assert_eq!(result["s"]["sum"], 5.5);
    }

    #[test]
    fn test_compilation_uses_the_index_cache() {
        let index = create_index();
        let cache = index.expr_compilation_cache();
        assert!(cache.is_empty());
        run_agg(
            &index,
            &[("#doubled", "(MULTIPLY number 2u64)")],
            json!({ "s": { "stats": { "field": "#doubled" } } }),
        );
        // Both segments have the same column types, and share the same compiled function.
        assert_eq!(cache.len(), 1);
        run_agg(
            &index,
            &[("#doubled", "(MULTIPLY number 2u64)")],
            json!({ "s": { "sum": { "field": "#doubled" } } }),
        );
        assert_eq!(cache.len(), 1);
    }

    /// Jitexpr fields over many docs (several blocks), with sparse inputs and deletes, must
    /// match the same values materialized in fast fields.
    #[test]
    fn test_matches_materialized_fields() {
        let mut schema_builder = Schema::builder();
        let id = schema_builder.add_u64_field("id", FAST | crate::schema::INDEXED);
        let number = schema_builder.add_u64_field("number", FAST);
        let label = schema_builder.add_text_field("label", STRING | FAST);
        let tripled = schema_builder.add_u64_field("tripled", FAST);
        let upper = schema_builder.add_text_field("upper", STRING | FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        for segment_ord in 0..2u64 {
            for i in 0..300u64 {
                let mut doc = TantivyDocument::default();
                doc.add_u64(id, segment_ord * 1000 + i);
                if i % 3 != 0 {
                    doc.add_u64(number, i % 17);
                    doc.add_u64(tripled, (i % 17) * 3);
                }
                if i % 2 == 0 {
                    let label_value = ["a", "bb", "ccc", "dd"][((i + segment_ord) % 4) as usize];
                    doc.add_text(label, label_value);
                    doc.add_text(upper, label_value.to_uppercase());
                }
                writer.add_document(doc).unwrap();
            }
            writer.commit().unwrap();
        }
        writer.delete_term(crate::Term::from_field_u64(id, 4));
        writer.delete_term(crate::Term::from_field_u64(id, 1002));
        writer.commit().unwrap();

        let jitexpr_fields = [
            ("#tripled_jitexpr", "(MULTIPLY number 3u64)"),
            ("#upper_jitexpr", "(UPPER label)"),
        ];
        let aggs_on = |tripled_field: &str, upper_field: &str| {
            json!({
                "tripled_stats": { "stats": { "field": tripled_field } },
                "tripled_terms": { "terms": { "field": tripled_field, "size": 100 } },
                "upper_terms": { "terms": { "field": upper_field, "size": 100 } },
                "upper_cardinality": { "cardinality": { "field": upper_field } }
            })
        };
        let expected = run_agg(&index, &[], aggs_on("tripled", "upper"));
        let actual = run_agg(
            &index,
            &jitexpr_fields,
            aggs_on("#tripled_jitexpr", "#upper_jitexpr"),
        );
        assert_eq!(actual["tripled_stats"], expected["tripled_stats"]);
        assert_eq!(actual["upper_cardinality"], expected["upper_cardinality"]);
        for agg_name in ["tripled_terms", "upper_terms"] {
            assert_eq!(
                sorted_bucket_counts(&actual, agg_name),
                sorted_bucket_counts(&expected, agg_name),
                "{agg_name}"
            );
        }
        assert_eq!(expected["tripled_stats"]["count"], 398);
    }

    /// Creates an index with a `url` text field using `codec`, over two segments.
    ///
    /// The second segment has more docs than a collect block, and some docs have no `url` or
    /// several values.
    #[cfg(feature = "plain_codec")]
    fn create_url_index(codec: columnar::StrColumnCodec) -> Index {
        use crate::schema::TextOptions;

        let mut schema_builder = Schema::builder();
        let url =
            schema_builder.add_text_field("url", TextOptions::default().set_fast_codec(codec));
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        writer.add_document(doc!(url => "https://a.com/x")).unwrap();
        writer
            .add_document(doc!(url => "https://b.org/y", url => "https://c.net/z"))
            .unwrap();
        writer.add_document(doc!()).unwrap();
        writer.add_document(doc!(url => "not a url")).unwrap();
        writer.commit().unwrap();
        for i in 0..(3 * crate::COLLECT_BLOCK_BUFFER_LEN) {
            if i % 7 == 0 {
                writer.add_document(doc!()).unwrap();
                continue;
            }
            let host = format!("host{}.com", i % 5);
            writer
                .add_document(doc!(url => format!("https://{host}/{i}")))
                .unwrap();
        }
        writer.commit().unwrap();
        index
    }

    #[cfg(feature = "plain_codec")]
    const HOST_EXPRESSION: &str = r#"(REGEXP_EXTRACT url "https://([^/]+)" 1u64)"#;

    #[cfg(feature = "plain_codec")]
    #[test]
    fn test_terms_over_regexp_extract_of_plain_field() {
        use columnar::StrColumnCodec;

        let aggs = json!({"hosts": {"terms": {"field": "#host", "size": 100}}});
        let plain_index = create_url_index(StrColumnCodec::Plain);
        let plain_result = run_agg(&plain_index, &[("#host", HOST_EXPRESSION)], aggs.clone());
        let dictionary_index = create_url_index(StrColumnCodec::Dictionary);
        let dictionary_result = run_agg(&dictionary_index, &[("#host", HOST_EXPRESSION)], aggs);
        let plain_buckets = sorted_bucket_counts(&plain_result, "hosts");
        assert_eq!(
            plain_buckets,
            sorted_bucket_counts(&dictionary_result, "hosts")
        );
        // Multivalued docs use their first value: `c.net` is never a bucket.
        assert!(plain_buckets.contains(&("\"a.com\"".to_string(), 1)));
        assert!(plain_buckets.contains(&("\"b.org\"".to_string(), 1)));
        assert!(!plain_buckets.iter().any(|(key, _)| key == "\"c.net\""));
        let num_host_docs: u64 = plain_buckets
            .iter()
            .filter(|(key, _)| key.starts_with("\"host"))
            .map(|(_, doc_count)| *doc_count)
            .sum();
        let expected_num_host_docs = (0..(3 * crate::COLLECT_BLOCK_BUFFER_LEN))
            .filter(|i| i % 7 != 0)
            .count() as u64;
        assert_eq!(num_host_docs, expected_num_host_docs);
    }

    #[cfg(feature = "plain_codec")]
    #[test]
    fn test_cardinality_over_regexp_extract_of_plain_field() {
        use columnar::StrColumnCodec;

        let aggs = json!({"num_hosts": {"cardinality": {"field": "#host"}}});
        let plain_index = create_url_index(StrColumnCodec::Plain);
        let plain_result = run_agg(&plain_index, &[("#host", HOST_EXPRESSION)], aggs);
        // a.com, b.org and host0.com to host4.com.
        assert_eq!(plain_result["num_hosts"]["value"], 7.0);
    }

    #[cfg(feature = "plain_codec")]
    #[test]
    fn test_plain_text_multi_input_and_empty_string() {
        use columnar::StrColumnCodec;

        use crate::schema::TextOptions;

        let mut schema_builder = Schema::builder();
        let left = schema_builder.add_text_field(
            "left",
            TextOptions::default().set_fast_codec(StrColumnCodec::Plain),
        );
        let right = schema_builder.add_text_field(
            "right",
            TextOptions::default().set_fast_codec(StrColumnCodec::Plain),
        );
        let dict_field = schema_builder.add_text_field(
            "dict_field",
            TextOptions::default().set_fast_codec(StrColumnCodec::Dictionary),
        );
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        writer
            .add_document(doc!(left => "hello", right => "hello", dict_field => "hello"))
            .unwrap();
        writer
            .add_document(doc!(left => "hello", right => "world", dict_field => "hello"))
            .unwrap();
        writer
            .add_document(doc!(left => "", right => "", dict_field => ""))
            .unwrap();
        writer.add_document(doc!(left => "")).unwrap();
        writer.add_document(doc!(right => "only_right")).unwrap();
        writer.add_document(doc!()).unwrap();
        writer.commit().unwrap();

        let result = run_agg(
            &index,
            &[
                ("#eq_plain", "(EQ left right)"),
                ("#eq_mixed", "(EQ left dict_field)"),
                ("#upper_left", "(UPPER left)"),
                ("#left_is_null", "(IS_NULL left)"),
            ],
            json!({
                "eq_plain": {"terms": {"field": "#eq_plain"}},
                "eq_mixed": {"terms": {"field": "#eq_mixed"}},
                "upper_left": {"terms": {"field": "#upper_left"}},
                "left_is_null": {"terms": {"field": "#left_is_null"}},
            }),
        );
        assert_eq!(
            sorted_bucket_counts(&result, "eq_plain"),
            vec![("0".to_string(), 1), ("1".to_string(), 2)]
        );
        assert_eq!(
            sorted_bucket_counts(&result, "eq_mixed"),
            vec![("1".to_string(), 3)]
        );
        // Empty string `""` is a present value, distinct from missing docs.
        assert_eq!(
            sorted_bucket_counts(&result, "upper_left"),
            vec![("\"\"".to_string(), 2), ("\"HELLO\"".to_string(), 2)]
        );
        assert_eq!(
            sorted_bucket_counts(&result, "left_is_null"),
            vec![("0".to_string(), 4), ("1".to_string(), 2)]
        );
    }

    #[test]
    fn test_deferred_single_dict_str_cardinality_and_terms_large_dictionary() {
        let mut schema_builder = Schema::builder();
        let group = schema_builder.add_text_field("group", STRING | FAST);
        let url = schema_builder.add_text_field("url", STRING | FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();

        // > 1024 distinct terms forces `TermResolver::Cached` (SSTable dictionary).
        // Group "g0" gets 1 endpoint ("svc0/op0"), "g1" gets 3, "g2" gets 5.
        for i in 0..1_500usize {
            let (grp, ep_idx) = match i % 3 {
                0 => ("g0", 0),
                1 => ("g1", (i / 3) % 3),
                _ => ("g2", (i / 3) % 5),
            };
            let u = format!("https://example.com/svc{ep_idx}/op{ep_idx}?req={i}");
            writer.add_document(doc!(group => grp, url => u)).unwrap();
        }
        // Non-matching URLs (regex returns None) and docs missing `url`.
        for i in 0..30usize {
            let grp = if i < 10 { "g0" } else { "g1" };
            writer
                .add_document(doc!(group => grp, url => format!("unmatched-{i}")))
                .unwrap();
        }
        for _ in 0..20usize {
            writer.add_document(doc!(group => "g2")).unwrap();
        }
        writer.commit().unwrap();

        let endpoint_expr = r#"(CONCAT "/" "false"
            (REGEXP_EXTRACT url "https://[^/]+/([^/]+)/([^/?]+)" 1u64)
            (REGEXP_EXTRACT url "https://[^/]+/([^/]+)/([^/?]+)" 2u64))"#;
        let endpoint_with_null_fallback = r#"(IF (IS_NULL url) "__null__"
            (CONCAT "/" "false"
                (REGEXP_EXTRACT url "https://[^/]+/([^/]+)/([^/?]+)" 1u64)
                (REGEXP_EXTRACT url "https://[^/]+/([^/]+)/([^/?]+)" 2u64)))"#;

        // Top-level cardinality & terms (with cutoff, ordering, null fallback) + nested
        // cardinality ordered by sub-agg + nested terms.
        let result = run_agg(
            &index,
            &[
                ("#endpoint", endpoint_expr),
                ("#endpoint_or_null", endpoint_with_null_fallback),
            ],
            json!({
                "card": { "cardinality": { "field": "#endpoint" } },
                "card_with_null": { "cardinality": { "field": "#endpoint_or_null" } },
                "terms_top": { "terms": { "field": "#endpoint", "size": 3 } },
                "terms_with_null": { "terms": { "field": "#endpoint_or_null" } },
                "terms_count_asc": {
                    "terms": { "field": "#endpoint", "size": 2, "order": { "_count": "asc" } }
                },
                "by_group": {
                    "terms": { "field": "group", "order": { "card": "desc" } },
                    "aggs": {
                        "card": { "cardinality": { "field": "#endpoint" } },
                        "endpoints": { "terms": { "field": "#endpoint_or_null" } }
                    }
                }
            }),
        );

        assert_eq!(result["card"]["value"], 5.0);
        assert_eq!(result["card_with_null"]["value"], 6.0);

        // Cutoff to top 3 out of 5 endpoints (1500 matched docs total).
        let top_buckets = result["terms_top"]["buckets"].as_array().unwrap();
        assert_eq!(top_buckets.len(), 3);
        let kept_sum: u64 = top_buckets
            .iter()
            .map(|b| b["doc_count"].as_u64().unwrap())
            .sum();
        let sum_other = result["terms_top"]["sum_other_doc_count"].as_u64().unwrap();
        assert_eq!(kept_sum + sum_other, 1_500);

        // Null fallback catches the 20 docs missing `url` (while the 30 unmatched URLs stay None).
        let null_counts = sorted_bucket_counts(&result, "terms_with_null");
        assert!(
            null_counts.contains(&("\"__null__\"".to_string(), 20)),
            "{null_counts:?}"
        );
        let total_with_null: u64 = null_counts.iter().map(|(_, c)| *c).sum();
        assert_eq!(total_with_null, 1_520);

        // Count-ascending ordering returns the two smallest buckets (svc3/op3 and svc4/op4: 100
        // each).
        let count_asc_counts: Vec<u64> = result["terms_count_asc"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b["doc_count"].as_u64().unwrap())
            .collect();
        assert_eq!(count_asc_counts, vec![100, 100]);

        // `by_group` ordered by `card` desc: g2 (5) > g1 (3) > g0 (1).
        let groups: Vec<(&str, f64)> = result["by_group"]["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| {
                (
                    b["key"].as_str().unwrap(),
                    b["card"]["value"].as_f64().unwrap(),
                )
            })
            .collect();
        assert_eq!(groups, vec![("g2", 5.0), ("g1", 3.0), ("g0", 1.0)]);

        // Nested deferred `terms` under `by_group`: g2 has 20 null-url docs, g0 has 500 svc0/op0.
        let g2_endpoints = result["by_group"]["buckets"][0]["endpoints"]["buckets"]
            .as_array()
            .unwrap();
        let g2_null = g2_endpoints
            .iter()
            .find(|b| b["key"].as_str() == Some("__null__"))
            .unwrap()["doc_count"]
            .as_u64()
            .unwrap();
        assert_eq!(g2_null, 20);
        let g0_endpoints = result["by_group"]["buckets"][2]["endpoints"]["buckets"]
            .as_array()
            .unwrap();
        assert_eq!(g0_endpoints.len(), 1);
        assert_eq!(g0_endpoints[0]["key"].as_str(), Some("svc0/op0"));
        assert_eq!(g0_endpoints[0]["doc_count"].as_u64(), Some(500));
    }

    #[test]
    fn test_deferred_single_dict_str_empty_input_column() {
        let mut schema_builder = Schema::builder();
        let _url = schema_builder.add_text_field("url", STRING | FAST);
        let marker = schema_builder.add_u64_field("marker", FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        writer.add_document(doc!(marker => 1u64)).unwrap();
        writer.add_document(doc!(marker => 2u64)).unwrap();
        writer.add_document(doc!(marker => 3u64)).unwrap();
        writer.commit().unwrap();

        let result = run_agg(
            &index,
            &[
                ("#coalesced", r#"(IF (IS_NULL url) "fallback" url)"#),
                ("#upper", "(UPPER url)"),
            ],
            json!({
                "card_coalesced": { "cardinality": { "field": "#coalesced" } },
                "terms_coalesced": { "terms": { "field": "#coalesced" } },
                "card_upper": { "cardinality": { "field": "#upper" } },
                "terms_upper": { "terms": { "field": "#upper" } }
            }),
        );
        assert_eq!(result["card_coalesced"]["value"], 1.0);
        assert_eq!(
            sorted_bucket_counts(&result, "terms_coalesced"),
            vec![("\"fallback\"".to_string(), 3)]
        );
        assert_eq!(result["card_upper"]["value"], 0.0);
        assert_eq!(sorted_bucket_counts(&result, "terms_upper"), vec![]);
    }
}
