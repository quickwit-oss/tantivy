use std::fmt::Debug;

use serde::{Deserialize, Serialize};

use super::*;
use crate::aggregation::*;

/// A single-value metric aggregation that counts the number of values that are
/// extracted from the aggregated documents.
/// See [super::SingleMetricResult] for return value.
///
/// # JSON Format
/// ```json
/// {
///     "value_count": {
///         "field": "score"
///     }
/// }
/// ```
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CountAggregation {
    /// The field name to compute the count on.
    pub field: String,
    /// The missing parameter defines how documents that are missing a value should be treated.
    /// By default they will be ignored but it is also possible to treat them as if they had a
    /// value. Examples in JSON format:
    /// { "field": "my_numbers", "missing": "10.0" }
    #[serde(default, deserialize_with = "deserialize_option_f64")]
    pub missing: Option<f64>,
}

impl CountAggregation {
    /// Creates a new [`CountAggregation`] instance from a field name.
    pub fn from_field_name(field_name: String) -> Self {
        Self {
            field: field_name,
            missing: None,
        }
    }
    /// Returns the field name the aggregation is computed on.
    pub fn field_name(&self) -> &str {
        &self.field
    }
}

/// Intermediate result of the count aggregation that can be combined with other intermediate
/// results.
#[derive(Default, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct IntermediateCount {
    stats: IntermediateStats,
}

impl IntermediateCount {
    /// Creates a new [`IntermediateCount`] instance from a [`SegmentStatsCollector`].
    pub(crate) fn from_stats(stats: IntermediateStats) -> Self {
        Self { stats }
    }
    /// Merges the other intermediate result into self.
    pub fn merge_fruits(&mut self, other: IntermediateCount) {
        self.stats.merge_fruits(other.stats);
    }
    /// Computes the final count value.
    pub fn finalize(&self) -> Option<f64> {
        Some(self.stats.finalize().count as f64)
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv6Addr;

    use serde_json::json;

    use crate::aggregation::agg_req::Aggregations;
    use crate::aggregation::tests::exec_request;
    use crate::indexer::NoMergePolicy;
    use crate::schema::{Schema, FAST, STRING};
    use crate::{Index, IndexWriter};

    /// The docs without a value are counted for all of the field types, even if `missing` cannot be
    /// converted to the type of the field.
    #[test]
    fn test_value_count_missing() {
        let mut schema_builder = Schema::builder();
        let text_field = schema_builder.add_text_field("text", STRING | FAST);
        let ip_field = schema_builder.add_ip_addr_field("ip", FAST);
        let bool_field = schema_builder.add_bool_field("bool", FAST);
        let number_field = schema_builder.add_u64_field("number", FAST);
        let json_field = schema_builder.add_json_field("json", STRING | FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer: IndexWriter = index.writer_for_tests().unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));
        writer
            .add_document(doc!(
                text_field => "a",
                ip_field => Ipv6Addr::LOCALHOST,
                bool_field => true,
                number_field => 1u64,
                json_field => json!({"text": "a"}),
            ))
            .unwrap();
        writer.add_document(doc!()).unwrap();
        writer.commit().unwrap();
        // `json.text` does not have any column in this segment.
        writer.add_document(doc!()).unwrap();
        writer.add_document(doc!()).unwrap();
        writer.commit().unwrap();

        for field in ["text", "ip", "bool", "number", "json.text"] {
            let agg_req: Aggregations = serde_json::from_value(json!({
                "without_missing": { "value_count": { "field": field } },
                "with_missing": { "value_count": { "field": field, "missing": 5.0 } },
            }))
            .unwrap();
            let result = exec_request(agg_req, &index).unwrap();
            assert_eq!(result["without_missing"]["value"], 1.0, "{field}");
            assert_eq!(result["with_missing"]["value"], 4.0, "{field}");
        }
    }
}
