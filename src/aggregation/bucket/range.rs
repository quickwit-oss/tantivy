use std::fmt::Debug;
use std::ops::Range;

use columnar::ColumnType;
use common::StrictlySortedU32Slice;
use rustc_hash::FxHashMap;
use serde::{Deserialize, Serialize};

use crate::aggregation::agg_data::{build_sub_agg_collectors, AggNode, AggregationsSegmentCtx};
use crate::aggregation::agg_limits::AggregationLimitsGuard;
use crate::aggregation::buffered_sub_aggs::{
    BufferedSubAggs, HighCardSubAggBuffer, LowCardBufferedSubAggs, LowCardSubAggBuffer,
    SubAggBuffer,
};
use crate::aggregation::intermediate_agg_result::{
    IntermediateAggregationResult, IntermediateAggregationResults, IntermediateBucketResult,
    IntermediateRangeBucketEntry, IntermediateRangeBucketResult,
};
use crate::aggregation::segment_agg_result::{BucketIdProvider, SegmentAggregationCollector};
use crate::aggregation::value_source::ValueSource;
use crate::aggregation::*;
use crate::TantivyError;

/// Contains all information required by the SegmentRangeCollector to perform the
/// range aggregation on a segment.
#[derive(Debug)]
pub(crate) struct RangeAggReqData {
    /// The column accessor to access the fast field values.
    pub(crate) accessor: Box<dyn ValueSource>,
    /// The range aggregation request.
    pub(crate) req: RangeAggregation,
    /// The name of the aggregation.
    pub(crate) name: String,
    /// Whether this is a top-level aggregation.
    pub(crate) is_top_level: bool,
}

impl RangeAggReqData {
    fn is_missing(&self) -> bool {
        self.accessor.column_type() == ColumnType::U64
            && self
                .accessor
                .as_physical_column()
                .is_some_and(|col| matches!(col.index, columnar::ColumnIndex::Empty { .. }))
    }

    fn range_type(&self) -> ColumnType {
        // An absent path has no column type. Keep the request's f64 bounds
        // until a typed segment supplies the buckets at merge time. Converting
        // to the empty U64 placeholder can collapse distinct ranges.
        if self.is_missing() {
            ColumnType::F64
        } else {
            self.accessor.column_type()
        }
    }

    /// Estimate the memory consumption of this struct in bytes.
    pub fn get_memory_consumption(&self) -> usize {
        std::mem::size_of::<Self>()
    }
}

/// Provide user-defined buckets to aggregate on.
///
/// Buckets are added automatically to cover gaps and values outside the requested ranges.
/// Ranges may overlap. Each document contributes once to every matching bucket, even
/// when several of its values fall in that bucket.
/// During the aggregation, the values extracted from the fast_field `field` will be checked
/// against each bucket range. Note that this aggregation includes the from value and excludes the
/// to value for each range.
///
/// Result type is [`BucketResult`](crate::aggregation::agg_result::BucketResult) with
/// [`RangeBucketEntry`](crate::aggregation::agg_result::RangeBucketEntry) on the
/// `AggregationCollector`.
///
/// Result type is
/// [`IntermediateBucketResult`](crate::aggregation::intermediate_agg_result::IntermediateBucketResult) with
/// [`IntermediateRangeBucketEntry`](crate::aggregation::intermediate_agg_result::IntermediateRangeBucketEntry) on the
/// `DistributedAggregationCollector`.
///
/// # Limitations/Compatibility
/// Ranges must have distinct bounds after conversion to the field type.
///
/// # Request JSON Format
/// ```json
/// {
///     "my_ranges": {
///         "field": "score",
///         "ranges": [
///             { "to": 3.0 },
///             { "from": 3.0, "to": 7.0 },
///             { "from": 7.0, "to": 20.0 },
///             { "from": 20.0 }
///         ]
///     }
/// }
/// ```
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RangeAggregation {
    /// The field to aggregate on.
    pub field: String,
    /// Note that this aggregation includes the from value and excludes the to value for each
    /// range. Extra buckets will be created until the first to, and last from, if necessary.
    pub ranges: Vec<RangeAggregationRange>,
    /// Whether to return the buckets as a hash map
    #[serde(default)]
    pub keyed: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// The range for one range bucket.
pub struct RangeAggregationRange {
    /// Custom key for the range bucket
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub key: Option<String>,
    /// The from range value, which is inclusive in the range.
    /// `None` equals to an open ended interval.
    #[serde(
        skip_serializing_if = "Option::is_none",
        default,
        deserialize_with = "deserialize_option_f64"
    )]
    pub from: Option<f64>,
    /// The to range value, which is not inclusive in the range.
    /// `None` equals to an open ended interval.
    #[serde(
        skip_serializing_if = "Option::is_none",
        default,
        deserialize_with = "deserialize_option_f64"
    )]
    pub to: Option<f64>,
}

impl From<Range<f64>> for RangeAggregationRange {
    fn from(range: Range<f64>) -> Self {
        let from = if range.start == f64::MIN {
            None
        } else {
            Some(range.start)
        };
        let to = if range.end == f64::MAX {
            None
        } else {
            Some(range.end)
        };
        RangeAggregationRange {
            key: None,
            from,
            to,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
/// Internally used u64 range for one range bucket.
pub(crate) struct InternalRangeAggregationRange {
    /// Custom key for the range bucket
    key: Option<String>,
    // A generated gap can end at MAX without including MAX.
    open_end: bool,
    /// `u64` range value
    range: Range<u64>,
}

#[derive(Clone, Debug)]
pub(crate) struct SegmentRangeAndBucketEntry {
    range: Range<u64>,
    bucket: SegmentRangeBucketEntry,
}

impl SegmentRangeAndBucketEntry {
    #[inline]
    fn contains(&self, val: u64) -> bool {
        self.range.start <= val && (val < self.range.end || self.bucket.to.is_none())
    }
}

/// The collector puts values from the fast field into the correct buckets and does a conversion to
/// the correct datatype.
pub struct SegmentRangeCollector<B: SubAggBuffer, const SOURCE_CONTAINS_MULTIVALUES: bool> {
    /// The buckets containing the aggregation data.
    /// One for each ParentBucketId
    parent_buckets: Vec<Vec<SegmentRangeAndBucketEntry>>,
    // Only for overlapping ranges. All parents share the same range boundaries.
    prefix_max_ends: Vec<u64>,
    pub(crate) req_data: RangeAggReqData,
    sub_agg: Option<BufferedSubAggs<B>>,
    /// Here things get a bit weird. We need to assign unique bucket ids across all
    /// parent buckets. So we keep track of the next available bucket id here.
    /// This allows a kind of flattening of the bucket ids across all parent buckets.
    /// E.g. in nested aggregations:
    /// Term Agg -> Range aggregation -> Stats aggregation
    /// E.g. the Term Agg creates 3 buckets ["INFO", "ERROR", "WARN"], each of these has a Range
    /// aggregation with 4 buckets. The Range aggregation will create buckets with ids:
    /// - INFO: 0,1,2,3
    /// - ERROR: 4,5,6,7
    /// - WARN: 8,9,10,11
    ///
    /// This allows the Stats aggregation to have unique bucket ids to refer to.
    bucket_id_provider: BucketIdProvider,
    limits: AggregationLimitsGuard,
}

impl<B: SubAggBuffer, const SOURCE_CONTAINS_MULTIVALUES: bool> Debug
    for SegmentRangeCollector<B, SOURCE_CONTAINS_MULTIVALUES>
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SegmentRangeCollector")
            .field("parent_buckets_len", &self.parent_buckets.len())
            .field("column_type", &self.req_data.accessor.column_type())
            .field("name", &self.req_data.name)
            .field("has_sub_agg", &self.sub_agg.is_some())
            .finish()
    }
}

/// TODO: Bad naming, there's also SegmentRangeAndBucketEntry
#[derive(Clone)]
pub(crate) struct SegmentRangeBucketEntry {
    pub key: Key,
    pub doc_count: u64,
    // pub sub_aggregation: Option<Box<dyn SegmentAggregationCollector>>,
    pub bucket_id: BucketId,
    /// The from range of the bucket. Equals `f64::MIN` when `None`.
    pub from: Option<f64>,
    /// The to range of the bucket. Equals `f64::MAX` when `None`. Open interval, `to` is not
    /// inclusive.
    pub to: Option<f64>,
}

impl Debug for SegmentRangeBucketEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SegmentRangeBucketEntry")
            .field("key", &self.key)
            .field("doc_count", &self.doc_count)
            .field("from", &self.from)
            .field("to", &self.to)
            .finish()
    }
}
impl SegmentRangeBucketEntry {
    pub(crate) fn into_intermediate_bucket_entry(
        self,
    ) -> crate::Result<IntermediateRangeBucketEntry> {
        let sub_aggregation = IntermediateAggregationResults::default();

        Ok(IntermediateRangeBucketEntry {
            key: self.key.into(),
            doc_count: self.doc_count,
            sub_aggregation_res: sub_aggregation,
            from: self.from,
            to: self.to,
        })
    }
}

impl<B: SubAggBuffer, const SOURCE_CONTAINS_MULTIVALUES: bool> SegmentAggregationCollector
    for SegmentRangeCollector<B, SOURCE_CONTAINS_MULTIVALUES>
{
    fn add_intermediate_aggregation_result(
        &mut self,
        agg_data: &AggregationsSegmentCtx,
        results: &mut IntermediateAggregationResults,
        parent_bucket_id: BucketId,
    ) -> crate::Result<()> {
        self.prepare_max_bucket(parent_bucket_id, agg_data)?;
        let field_type = self.req_data.range_type();
        let name = self.req_data.name.to_string();

        let buckets = std::mem::take(&mut self.parent_buckets[parent_bucket_id as usize]);

        let buckets: FxHashMap<SerializedKey, IntermediateRangeBucketEntry> = buckets
            .into_iter()
            .map(|range_bucket| {
                let bucket_id = range_bucket.bucket.bucket_id;
                let mut agg = range_bucket.bucket.into_intermediate_bucket_entry()?;
                if let Some(sub_aggregation) = &mut self.sub_agg {
                    sub_aggregation
                        .get_sub_agg_collector()
                        .add_intermediate_aggregation_result(
                            agg_data,
                            &mut agg.sub_aggregation_res,
                            bucket_id,
                        )?;
                }
                Ok((range_to_string(&range_bucket.range, &field_type)?, agg))
            })
            .collect::<crate::Result<_>>()?;

        let bucket = IntermediateBucketResult::Range(IntermediateRangeBucketResult {
            buckets,
            column_type: (!self.req_data.is_missing()).then_some(field_type),
        });

        results.push(name, IntermediateAggregationResult::Bucket(bucket))?;

        Ok(())
    }

    #[inline]
    fn collect(
        &mut self,
        parent_bucket_id: BucketId,
        docs: StrictlySortedU32Slice<'_>,
        agg_data: &mut AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        let accessor = &mut agg_data.column_block_accessor;
        accessor.fetch_block_with_missing_unique_per_doc(
            docs,
            &mut *self.req_data.accessor,
            None,
            false,
        );

        let buckets = &mut self.parent_buckets[parent_bucket_id as usize];

        // Known single-valued sources compile out deduplication; otherwise check the loaded batch.
        let multivalued = SOURCE_CONTAINS_MULTIVALUES && accessor.is_batch_multivalued();
        let mut record = |entry: &mut SegmentRangeAndBucketEntry, doc| {
            entry.bucket.doc_count += 1;
            if let Some(sub_agg) = self.sub_agg.as_mut() {
                sub_agg.push(entry.bucket.bucket_id, doc);
            }
        };
        if self.prefix_max_ends.is_empty() {
            // Disjoint ranges need only one lookup per value.
            let mut previous = None;
            for (doc, val) in accessor.iter_docid_vals(&docs) {
                let pos = get_bucket_pos(val, buckets);
                if multivalued {
                    if previous == Some((doc, pos)) {
                        continue;
                    }
                    previous = Some((doc, pos));
                }
                record(&mut buckets[pos], doc);
            }
        } else {
            let mut previous = None;
            for (doc, val) in accessor.iter_docid_vals(&docs) {
                // Skip the prefix that has already ended, and stop at the first
                // range that has not started yet. Nested ranges can end in any order.
                // MAX may be open. Check exact membership below.
                let first = self
                    .prefix_max_ends
                    .partition_point(|&end| end != u64::MAX && val >= end);
                for entry in &mut buckets[first..] {
                    if entry.range.start > val {
                        break;
                    }
                    if !entry.contains(val) {
                        continue;
                    }
                    // Values are sorted within a document except for pairs. In
                    // either case a repeat hit also contains the preceding value.
                    if multivalued
                        && previous.is_some_and(|(prev_doc, prev_val)| {
                            prev_doc == doc && entry.contains(prev_val)
                        })
                    {
                        continue;
                    }
                    record(entry, doc);
                }
                previous = Some((doc, val));
            }
        }

        if let Some(sub_agg) = self.sub_agg.as_mut() {
            sub_agg.check_flush_local(agg_data)?;
        }

        Ok(())
    }

    fn flush(&mut self, agg_data: &mut AggregationsSegmentCtx) -> crate::Result<()> {
        if let Some(sub_agg) = self.sub_agg.as_mut() {
            sub_agg.flush(agg_data)?;
        }
        Ok(())
    }

    fn prepare_max_bucket(
        &mut self,
        max_bucket: BucketId,
        _agg_data: &AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        while self.parent_buckets.len() <= max_bucket as usize {
            let new_buckets = self.create_new_buckets()?;
            self.parent_buckets.push(new_buckets);
        }

        Ok(())
    }

    fn compute_metric_value(
        &self,
        _bucket_id: BucketId,
        _sub_agg_name: &str,
        _sub_agg_property: &str,
        _agg_data: &AggregationsSegmentCtx,
    ) -> Option<f64> {
        // Range is a multi-bucket agg with no single value to extract.
        None
    }
}
/// Build a range collector specialized for the source cardinality and aggregation level.
pub(crate) fn build_segment_range_collector(
    agg_data: &mut AggregationsSegmentCtx,
    req_data: RangeAggReqData,
    children: Vec<AggNode>,
) -> crate::Result<Box<dyn SegmentAggregationCollector>> {
    // Computed sources may change cardinality between blocks.
    let source_contains_multivalues = if let Some(column) = req_data.accessor.as_physical_column() {
        column.index.get_cardinality().is_multivalue()
    } else {
        true
    };
    if source_contains_multivalues {
        build_range_collector_with_cardinality::<true>(agg_data, req_data, children)
    } else {
        build_range_collector_with_cardinality::<false>(agg_data, req_data, children)
    }
}

fn build_range_collector_with_cardinality<const SOURCE_CONTAINS_MULTIVALUES: bool>(
    agg_data: &mut AggregationsSegmentCtx,
    req_data: RangeAggReqData,
    children: Vec<AggNode>,
) -> crate::Result<Box<dyn SegmentAggregationCollector>> {
    // TODO: A better metric instead of is_top_level would be the number of buckets expected.
    // E.g. If range agg is not top level, but the parent is a bucket agg with less than 10 buckets,
    // we can are still in low cardinality territory.
    let is_low_card = req_data.is_top_level && req_data.req.ranges.len() <= 64;

    let sub_agg = build_sub_agg_collectors(agg_data, children)?;

    if is_low_card {
        Ok(Box::new(SegmentRangeCollector::<
            LowCardSubAggBuffer,
            SOURCE_CONTAINS_MULTIVALUES,
        > {
            sub_agg: sub_agg.map(LowCardBufferedSubAggs::new),
            req_data,
            parent_buckets: Vec::new(),
            prefix_max_ends: Vec::new(),
            bucket_id_provider: BucketIdProvider::default(),
            limits: agg_data.context.limits.clone(),
        }))
    } else {
        Ok(Box::new(SegmentRangeCollector::<
            HighCardSubAggBuffer,
            SOURCE_CONTAINS_MULTIVALUES,
        > {
            sub_agg: sub_agg.map(BufferedSubAggs::new),
            req_data,
            parent_buckets: Vec::new(),
            prefix_max_ends: Vec::new(),
            bucket_id_provider: BucketIdProvider::default(),
            limits: agg_data.context.limits.clone(),
        }))
    }
}

impl<B: SubAggBuffer, const SOURCE_CONTAINS_MULTIVALUES: bool>
    SegmentRangeCollector<B, SOURCE_CONTAINS_MULTIVALUES>
{
    pub(crate) fn create_new_buckets(&mut self) -> crate::Result<Vec<SegmentRangeAndBucketEntry>> {
        let req_data = &self.req_data;
        let field_type = req_data.range_type();
        // The range input on the request is f64.
        // We need to convert to u64 ranges, because we read the values as u64.
        // The mapping from the conversion is monotonic so ordering is preserved.
        let buckets: Vec<_> = extend_validate_ranges(&req_data.req.ranges, &field_type)?
            .iter()
            .map(|range| {
                let bucket_id = self.bucket_id_provider.next_bucket_id();
                let key = range
                    .key
                    .clone()
                    .map(|key| Ok(Key::Str(key)))
                    .unwrap_or_else(|| range_to_key(&range.range, &field_type))?;
                let to = if range.open_end {
                    None
                } else {
                    Some(f64_from_fastfield_u64(range.range.end, field_type))
                };
                let from = if range.range.start == u64::MIN {
                    None
                } else {
                    Some(f64_from_fastfield_u64(range.range.start, field_type))
                };
                // let sub_aggregation = sub_agg_prototype.clone();

                Ok(SegmentRangeAndBucketEntry {
                    range: range.range.clone(),
                    bucket: SegmentRangeBucketEntry {
                        doc_count: 0,
                        bucket_id,
                        key,
                        from,
                        to,
                    },
                })
            })
            .collect::<crate::Result<_>>()?;

        if self.parent_buckets.is_empty()
            && buckets.windows(2).any(|pair| {
                pair[0].range.end > pair[1].range.start
                    || pair[0].range.start == pair[1].range.start
            })
        {
            self.limits
                .add_memory_consumed((buckets.len() * std::mem::size_of::<u64>()) as u64)?;
            let mut end = u64::MIN;
            self.prefix_max_ends = buckets
                .iter()
                .map(|entry| {
                    end = end.max(entry.range.end);
                    end
                })
                .collect();
        }
        self.limits.add_memory_consumed(
            buckets.len() as u64 * std::mem::size_of::<SegmentRangeAndBucketEntry>() as u64,
        )?;
        Ok(buckets)
    }
}

#[inline]
fn get_bucket_pos(val: u64, buckets: &[SegmentRangeAndBucketEntry]) -> usize {
    let pos = buckets
        .binary_search_by_key(&val, |probe| probe.range.start)
        .unwrap_or_else(|pos| pos - 1);
    debug_assert!(buckets[pos].contains(val));
    pos
}

/// Converts the user provided f64 range value to fast field value space.
///
/// Internally fast field values are always stored as u64.
/// If the fast field has u64 `[1, 2, 5]`, these values are stored as is in the fast field.
/// A fast field with f64 `[1.0, 2.0, 5.0]` is converted to u64 space, using a
/// monotonic mapping function, so the order is preserved.
///
/// Consequently, a f64 user range 1.0..3.0 needs to be converted to fast field value space using
/// the same monotonic mapping function, so that the provided ranges contain the u64 values in the
/// fast field.
/// The alternative would be that every value read would be converted to the f64 range, but that is
/// more computational expensive when many documents are hit.
fn to_u64_range(
    range: &RangeAggregationRange,
    field_type: &ColumnType,
) -> crate::Result<InternalRangeAggregationRange> {
    let start = if let Some(from) = range.from {
        f64_to_fastfield_u64(from, field_type)
            .ok_or_else(|| TantivyError::InvalidArgument("invalid field type".to_string()))?
    } else {
        u64::MIN
    };

    let end = if let Some(to) = range.to {
        f64_to_fastfield_u64(to, field_type)
            .ok_or_else(|| TantivyError::InvalidArgument("invalid field type".to_string()))?
    } else {
        u64::MAX
    };

    Ok(InternalRangeAggregationRange {
        key: range.key.clone(),
        open_end: end == u64::MAX,
        range: start..end,
    })
}

/// Extends the provided buckets to contain the whole value range, by inserting buckets at the
/// beginning and end and filling gaps.
fn extend_validate_ranges(
    buckets: &[RangeAggregationRange],
    field_type: &ColumnType,
) -> crate::Result<Vec<InternalRangeAggregationRange>> {
    let mut converted_buckets = buckets
        .iter()
        .map(|range| to_u64_range(range, field_type))
        .collect::<crate::Result<Vec<_>>>()?;

    converted_buckets.sort_by_key(|bucket| (bucket.range.start, bucket.range.end));
    // Intermediate results are merged by bounds, even if a custom key is supplied.
    if converted_buckets
        .windows(2)
        .any(|pair| pair[0].range == pair[1].range)
    {
        return Err(TantivyError::InvalidArgument(
            "Duplicate range bounds".to_string(),
        ));
    }

    let mut extended = Vec::with_capacity(converted_buckets.len() + 2);
    let mut covered_end = u64::MIN;
    for bucket in converted_buckets {
        if bucket.range.start > bucket.range.end {
            return Err(TantivyError::InvalidArgument(
                "Range start exceeds its end".to_string(),
            ));
        }
        if covered_end < bucket.range.start {
            extended.push(InternalRangeAggregationRange {
                key: None,
                open_end: false,
                range: covered_end..bucket.range.start,
            });
        }
        // An inner range must not create a gap inside an enclosing range.
        covered_end = covered_end.max(bucket.range.end);
        extended.push(bucket);
    }
    if covered_end < u64::MAX {
        extended.push(InternalRangeAggregationRange {
            key: None,
            open_end: true,
            range: covered_end..u64::MAX,
        });
    }
    Ok(extended)
}

pub(crate) fn range_to_string(
    range: &Range<u64>,
    field_type: &ColumnType,
) -> crate::Result<String> {
    // is_start is there for malformed requests, e.g. ig the user passes the range u64::MIN..0.0,
    // it should be rendered as "*-0" and not "*-*"
    let to_str = |val: u64, is_start: bool| {
        if (is_start && val == u64::MIN) || (!is_start && val == u64::MAX) {
            Ok("*".to_string())
        } else if *field_type == ColumnType::DateTime {
            let val = i64::from_u64(val);
            format_date(val)
        } else {
            Ok(f64_from_fastfield_u64(val, *field_type).to_string())
        }
    };

    Ok(format!(
        "{}-{}",
        to_str(range.start, true)?,
        to_str(range.end, false)?
    ))
}

pub(crate) fn range_to_key(range: &Range<u64>, field_type: &ColumnType) -> crate::Result<Key> {
    Ok(Key::Str(range_to_string(range, field_type)?))
}

#[cfg(test)]
mod tests {

    use serde_json::Value;

    use super::*;
    use crate::aggregation::agg_req::Aggregations;
    use crate::aggregation::tests::{
        exec_request, exec_request_with_query, get_test_index_2_segments,
        get_test_index_with_num_docs,
    };

    pub fn build_test_buckets(
        ranges: &[RangeAggregationRange],
        field_type: ColumnType,
    ) -> Vec<SegmentRangeAndBucketEntry> {
        let req = RangeAggregation {
            field: "dummy".to_string(),
            ranges: ranges.to_vec(),
            ..Default::default()
        };
        extend_validate_ranges(&req.ranges, &field_type)
            .expect("unexpected error in extend_validate_ranges")
            .iter()
            .map(|range| {
                let key = range
                    .key
                    .clone()
                    .map(|key| Ok(Key::Str(key)))
                    .unwrap_or_else(|| range_to_key(&range.range, &field_type))
                    .expect("unexpected error in range_to_key");
                let to = if range.open_end {
                    None
                } else {
                    Some(f64_from_fastfield_u64(range.range.end, field_type))
                };
                let from = if range.range.start == u64::MIN {
                    None
                } else {
                    Some(f64_from_fastfield_u64(range.range.start, field_type))
                };
                SegmentRangeAndBucketEntry {
                    range: range.range.clone(),
                    bucket: SegmentRangeBucketEntry {
                        doc_count: 0,
                        key,
                        from,
                        to,
                        bucket_id: 0,
                    },
                }
            })
            .collect()
    }

    #[test]
    fn maximum_value_belongs_to_tail_not_gap() -> crate::Result<()> {
        use crate::schema::{Schema, FAST};
        use crate::Index;

        let mut schema = Schema::builder();
        let value = schema.add_u64_field("value", FAST);
        let score = schema.add_u64_field("score", FAST);
        let index = Index::create_in_ram(schema.build());
        let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
        writer.add_document(doc!(value => u64::MAX, score => 7u64))?;
        writer.add_document(doc!(value => u64::MAX, value => 20u64, score => 3u64))?;
        writer.commit()?;

        for start in [10, 5] {
            let request = serde_json::from_value(json!({
                "windows": {
                    "range": {"field": "value", "ranges": [
                        {"to": 10}, {"from": start, "to": 20}, {"from": u64::MAX as f64}
                    ]},
                    "aggs": {"total": {"sum": {"field": "score"}}}
                }
            }))?;
            let result = exec_request(request, &index)?;
            let buckets = result["windows"]["buckets"].as_array().unwrap();
            assert_eq!(buckets.len(), 4);
            assert_eq!(buckets[2]["to"], u64::MAX as f64);
            assert_eq!(buckets[2]["doc_count"], 1, "{buckets:?}");
            assert_eq!(buckets[2]["total"]["value"], 3.0);
            assert_eq!(buckets[3]["doc_count"], 2);
            assert_eq!(buckets[3]["total"]["value"], 10.0);
        }
        Ok(())
    }

    #[test]
    fn overlapping_ranges_with_open_ends() -> crate::Result<()> {
        use crate::schema::{Schema, FAST};
        use crate::Index;

        let mut schema = Schema::builder();
        let value = schema.add_u64_field("value", FAST);
        let index = Index::create_in_ram(schema.build());
        let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
        writer.add_document(doc!(value => 10u64))?;
        writer.add_document(doc!(value => 20u64))?;
        writer.add_document(doc!(value => u64::MAX, value => 30u64))?;
        writer.commit()?;
        let request = serde_json::from_value(json!({
            "windows": {"range": {"field": "value", "ranges": [
                {"from": 30}, {"from": 10}, {"from": 20}
            ]}}
        }))?;
        let result = exec_request(request, &index)?;
        let buckets = result["windows"]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 4);
        for (bucket, expected) in buckets.iter().zip([0, 3, 2, 1]) {
            assert_eq!(bucket["doc_count"], expected);
        }

        // Buckets with the same start are ordered by end after merging.
        let request = serde_json::from_value(json!({
            "windows": {"range": {"field": "value", "ranges": [
                {"to": 30}, {"to": 10}, {"to": 20}
            ]}}
        }))?;
        let result = exec_request(request, &index)?;
        let buckets = result["windows"]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 4);
        for (bucket, expected) in buckets.iter().zip([0, 1, 2, 1]) {
            assert_eq!(bucket["doc_count"], expected);
        }
        Ok(())
    }

    #[test]
    fn fractional_ranges_with_a_missing_path() -> crate::Result<()> {
        use crate::schema::{Schema, FAST};
        use crate::Index;

        let mut schema = Schema::builder();
        let data = schema.add_json_field("data", FAST);
        let index = Index::create_in_ram(schema.build());
        let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
        writer.add_document(doc!(data => json!({"other": 1})))?;
        writer.commit()?;
        let request = json!({"values": {"range": {"field": "data.value", "ranges": [
            {"from": 0.0, "to": 0.1},
            {"from": 0.1, "to": 0.2},
            {"from": 0.0, "to": 0.2}
        ]}}});
        let empty = exec_request(serde_json::from_value(request.clone())?, &index)?;
        let buckets = empty["values"]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 5);
        assert!(buckets.iter().all(|bucket| bucket["doc_count"] == 0));

        writer.add_document(doc!(data => json!({"value": 0.15})))?;
        writer.commit()?;
        assert_eq!(index.searchable_segment_ids()?.len(), 2);
        let result = exec_request(serde_json::from_value(request)?, &index)?;
        let buckets = result["values"]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 5);
        assert_eq!(buckets[1]["key"], "0-0.1");
        assert_eq!(buckets[1]["doc_count"], 0);
        assert_eq!(buckets[2]["key"], "0-0.2");
        assert_eq!(buckets[2]["doc_count"], 1);
        assert_eq!(buckets[3]["key"], "0.1-0.2");
        assert_eq!(buckets[3]["doc_count"], 1);
        Ok(())
    }

    #[test]
    fn missing_path_preserves_float_range_bounds() -> crate::Result<()> {
        use crate::schema::{Schema, FAST};
        use crate::Index;

        let mut schema = Schema::builder();
        let data = schema.add_json_field("data", FAST);
        let index = Index::create_in_ram(schema.build());
        let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
        writer.add_document(doc!(data => json!({"other": 1})))?;
        writer.commit()?;

        let large = json!([{"from": 1e20, "to": 2e20}, {"from": 2e20, "to": 3e20}]);
        let boundary = json!([{"to": u64::MAX as f64}, {"from": u64::MAX as f64}]);
        let zero = json!([{"to": 1.0}, {"from": 0.0, "to": 1.0}]);
        let aggregate = |ranges: &Value| -> crate::Result<_> {
            let request = json!({"values": {"range": {"field": "data.value", "ranges": ranges}}});
            let result = exec_request(serde_json::from_value(request)?, &index)?;
            Ok(result["values"]["buckets"].as_array().unwrap().clone())
        };
        let empty = aggregate(&large)?;
        assert_eq!(empty.len(), 4);
        assert!(empty.iter().all(|bucket| bucket["doc_count"] == 0));
        assert_eq!(aggregate(&boundary)?[0]["to"], u64::MAX as f64);
        assert_eq!(aggregate(&zero)?[1]["from"], 0.0);

        for value in [0.5, 1.5e20, 2.5e20] {
            writer.add_document(doc!(data => json!({"value": value})))?;
        }
        writer.commit()?;
        assert_eq!(index.searchable_segment_ids()?.len(), 2);
        let buckets = aggregate(&large)?;
        assert_eq!(buckets[1]["doc_count"], 1);
        assert_eq!(buckets[2]["doc_count"], 1);
        assert_eq!(aggregate(&boundary)?[1]["doc_count"], 2);
        let buckets = aggregate(&zero)?;
        assert_eq!(buckets[0]["doc_count"], 1);
        assert_eq!(buckets[1]["doc_count"], 1);
        Ok(())
    }

    #[test]
    fn missing_path_preserves_integer_range_buckets() -> crate::Result<()> {
        use crate::aggregation::DistributedAggregationCollector;
        use crate::query::AllQuery;
        use crate::schema::{Schema, FAST, STRING};
        use crate::Index;

        let request: Aggregations = serde_json::from_value(json!({"values": {
            "range": {"field": "data.value", "keyed": true, "ranges": [
                {"from": 1, "to": 3, "key": "exact"},
                {"from": 1.5, "to": 4.5, "key": "hit"}
            ]},
            "aggs": {
                "total": {"sum": {"field": "score"}},
                "tags": {"terms": {"field": "tag", "min_doc_count": 0}}
            }
        }}))?;
        let collector =
            DistributedAggregationCollector::from_aggs(request.clone(), Default::default());
        let collect = |docs: &[(Value, &str)]| -> crate::Result<_> {
            let mut schema = Schema::builder();
            let data = schema.add_json_field("data", FAST);
            let tag = schema.add_text_field("tag", STRING | FAST);
            let score = schema.add_u64_field("score", FAST);
            let index = Index::create_in_ram(schema.build());
            let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
            for (object, name) in docs {
                writer.add_document(doc!(data => object.clone(), tag => *name, score => 7u64))?;
            }
            writer.commit()?;
            index.reader()?.searcher().search(&AllQuery, &collector)
        };
        let values = [(json!({"value": 2}), "b"), (json!({"other": 2}), "a")];
        let present = collect(&values[..1])?;
        let missing = collect(&values[1..])?;
        // Splitting the documents across segments must preserve the term
        // dictionary even when converting the bounds changes the bucket keys.
        let expected = serde_json::to_value(
            collect(&values)?.into_final_result(request.clone(), Default::default())?,
        )?;
        let hit = &expected["values"]["buckets"]["hit"];
        assert_eq!(hit["doc_count"], 1);
        assert_eq!(hit["total"]["value"], 7.0);
        assert_eq!(
            hit["tags"]["buckets"],
            json!([
                {"key": "b", "doc_count": 1},
                {"key": "a", "doc_count": 0}
            ])
        );
        for (mut left, right) in [(missing.clone(), present.clone()), (present, missing)] {
            left.merge_fruits(right)?;
            let actual = left.into_final_result(request.clone(), Default::default())?;
            assert_eq!(serde_json::to_value(actual)?, expected);
        }
        Ok(())
    }

    #[test]
    fn duplicate_and_reversed_range_bounds_are_rejected() {
        let ranges = [(10.0..20.0).into(), (10.0..20.0).into()];
        assert!(extend_validate_ranges(&ranges, &ColumnType::U64).is_err());
        let reversed = RangeAggregationRange {
            key: None,
            from: Some(20.0),
            to: Some(10.0),
        };
        assert!(extend_validate_ranges(&[reversed], &ColumnType::U64).is_err());
    }

    #[test]
    fn overlapping_ranges_count_each_document_once_per_bucket() -> crate::Result<()> {
        use crate::schema::{Schema, FAST};
        use crate::Index;

        let mut schema = Schema::builder();
        let value = schema.add_u64_field("value", FAST);
        let score = schema.add_u64_field("score", FAST);
        let index = Index::create_in_ram(schema.build());
        let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
        let rows: &[&[u64]] = &[
            &[0],
            &[10],
            &[15],
            &[20],
            &[30],
            &[40],
            &[50],
            &[60],
            &[19, 11],
            &[31, 11],
            &[15, 10, 15, 25],
            &[],
        ];
        for (i, values) in rows.iter().enumerate() {
            let mut document = doc!(score => i as u64 + 1);
            for &val in *values {
                document.add_u64(value, val);
            }
            writer.add_document(document)?;
            if i == 7 {
                writer.commit()?;
            }
        }
        writer.commit()?;

        for nested in [false, true] {
            let mut request = json!({"ranges": {
                "range": {"field": "value", "keyed": true, "ranges": [
                    {"from": 15, "to": 30, "key": "crossing"},
                    {"from": 10, "to": 40, "key": "outer"},
                    {"from": 10, "to": 20, "key": "inner"},
                    {"from": 30, "to": 40, "key": "last"},
                    {"from": 50, "key": "tail"}
                ]},
                "aggs": {"score": {"sum": {"field": "score"}}}
            }});
            if nested {
                request = json!({"parent": {"filter": "*", "aggs": request}});
            }
            let result = exec_request(serde_json::from_value(request)?, &index)?;
            let result = if nested { &result["parent"] } else { &result };
            let buckets = result["ranges"]["buckets"].as_object().unwrap();
            assert_eq!(buckets.len(), 7);
            for (key, range) in [
                ("*-10", 0..10),
                ("outer", 10..40),
                ("inner", 10..20),
                ("crossing", 15..30),
                ("last", 30..40),
                ("40-50", 40..50),
                ("tail", 50..u64::MAX),
            ] {
                let docs: Vec<_> = rows
                    .iter()
                    .enumerate()
                    .filter(|(_, values)| values.iter().any(|v| range.contains(v)))
                    .map(|(i, _)| i as u64 + 1)
                    .collect();
                assert_eq!(buckets[key]["doc_count"], docs.len() as u64, "{key}");
                assert_eq!(
                    buckets[key]["score"]["value"],
                    docs.iter().sum::<u64>() as f64,
                    "{key}"
                );
            }
        }
        Ok(())
    }

    #[test]
    fn range_counts_each_document_once_per_bucket() -> crate::Result<()> {
        use crate::schema::{Schema, FAST};
        use crate::Index;

        for rows in [
            vec![vec![12], vec![15], vec![25]],
            vec![vec![12], vec![], vec![25]],
            vec![
                vec![12, 15],         // Distinct values in one range.
                vec![18, 11],         // Two descending values in one range.
                vec![25, 12],         // Two descending values in different ranges.
                vec![12, 25, 15],     // Return to an earlier range.
                vec![12, 12, 25, 25], // Repeated raw values in different ranges.
                vec![],
                vec![12],
            ],
        ] {
            let mut schema = Schema::builder();
            let value = schema.add_u64_field("value", FAST);
            let score = schema.add_u64_field("score", FAST);
            let index = Index::create_in_ram(schema.build());
            let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
            for (doc, values) in rows.iter().enumerate() {
                let mut document = doc!(score => doc as u64 + 1);
                for &val in values {
                    document.add_u64(value, val);
                }
                writer.add_document(document)?;
            }
            writer.commit()?;

            for (with_children, nested) in [(false, false), (true, false), (true, true)] {
                let mut request = json!({
                    "ranges": {
                        "range": {
                            "field": "value",
                            "ranges": [{"from": 10, "to": 20}, {"from": 20, "to": 30}]
                        }
                    }
                });
                if with_children {
                    request["ranges"]["aggs"] = json!({
                        "score": {"sum": {"field": "score"}},
                        "values": {"sum": {"field": "value"}}
                    });
                }
                if nested {
                    request = json!({"parent": {"filter": "*", "aggs": request}});
                }
                let result = exec_request(serde_json::from_value(request)?, &index)?;
                let result = if nested { &result["parent"] } else { &result };
                let buckets = result["ranges"]["buckets"].as_array().unwrap();
                for range in [10..20, 20..30] {
                    let key = format!("{}-{}", range.start, range.end);
                    let bucket = buckets.iter().find(|bucket| bucket["key"] == key).unwrap();
                    let matching_docs: Vec<_> = rows
                        .iter()
                        .enumerate()
                        .filter(|(_, values)| values.iter().any(|val| range.contains(val)))
                        .collect();
                    assert_eq!(bucket["doc_count"], matching_docs.len() as u64);
                    if with_children {
                        let score_sum: u64 =
                            matching_docs.iter().map(|(doc, _)| *doc as u64 + 1).sum();
                        let value_sum: u64 = matching_docs
                            .iter()
                            .map(|(_, values)| values.iter().sum::<u64>())
                            .sum();
                        assert_eq!(bucket["score"]["value"], score_sum as f64);
                        // Children still see all values, including repeated values.
                        assert_eq!(bucket["values"]["value"], value_sum as f64);
                    }
                }
            }
        }
        Ok(())
    }

    #[test]
    fn range_counts_documents_in_separate_calls() -> crate::Result<()> {
        use crate::aggregation::agg_data::{
            build_aggregations_data_from_req, build_segment_agg_collectors, AggregationsSegmentCtx,
        };
        use crate::aggregation::AggContextParams;
        use crate::schema::{Schema, FAST};
        use crate::Index;

        let mut schema = Schema::builder();
        let value = schema.add_u64_field("value", FAST);
        let index = Index::create_in_ram(schema.build());
        let mut writer = index.writer_with_num_threads(1, 20_000_000)?;
        writer.add_document(doc!(value => 12u64, value => 15u64))?;
        writer.add_document(doc!(value => 12u64, value => 15u64))?;
        writer.commit()?;
        let reader = index.reader()?;
        let searcher = reader.searcher();
        let request = serde_json::from_value(json!({
            "ranges": {"range": {"field": "value", "ranges": [{"from": 10, "to": 20}]}}
        }))?;
        let context = AggContextParams::default();
        let agg_tree =
            build_aggregations_data_from_req(&request, searcher.segment_reader(0), 0, &context)?;
        let mut ctx = AggregationsSegmentCtx::new(context);
        let mut collector = build_segment_agg_collectors(&mut ctx, agg_tree)?;
        collector.prepare_max_bucket(0, &ctx)?;
        collector.collect(0, StrictlySortedU32Slice::assume_sorted(&[0]), &mut ctx)?;
        collector.collect(0, StrictlySortedU32Slice::assume_sorted(&[1]), &mut ctx)?;
        collector.flush(&mut ctx)?;
        let mut result = IntermediateAggregationResults::default();
        collector.add_intermediate_aggregation_result(&ctx, &mut result, 0)?;
        let result = serde_json::to_value(result.into_final_result(request, Default::default())?)?;
        assert_eq!(result["ranges"]["buckets"][1]["doc_count"], 2);
        Ok(())
    }

    #[test]
    fn range_fraction_test() -> crate::Result<()> {
        let index = get_test_index_with_num_docs(false, 100)?;

        let agg_req: Aggregations = serde_json::from_value(json!({
            "range": {
                "range": {
                    "field": "fraction_f64",
                    "ranges": [
                        {"from": 0.0, "to": 0.1},
                        {"from": 0.1, "to": 0.2},
                    ]
                },
            }
        }))
        .unwrap();

        let res = exec_request_with_query(agg_req, &index, None)?;

        assert_eq!(res["range"]["buckets"][0]["key"], "*-0");
        assert_eq!(res["range"]["buckets"][0]["doc_count"], 0);
        assert_eq!(res["range"]["buckets"][1]["key"], "0-0.1");
        assert_eq!(res["range"]["buckets"][1]["doc_count"], 10);
        assert_eq!(res["range"]["buckets"][2]["key"], "0.1-0.2");
        assert_eq!(res["range"]["buckets"][2]["doc_count"], 10);
        assert_eq!(res["range"]["buckets"][3]["key"], "0.2-*");
        assert_eq!(res["range"]["buckets"][3]["doc_count"], 80);

        Ok(())
    }

    #[test]
    fn range_fraction_test_with_sub_agg() -> crate::Result<()> {
        let index = get_test_index_with_num_docs(false, 100)?;

        let sub_agg_req: Aggregations = serde_json::from_value(json!({
            "avg": { "avg": { "field": "score_f64", } }

        }))
        .unwrap();

        let agg_req: Aggregations = serde_json::from_value(json!({
            "range": {
                "range": {
                    "field": "fraction_f64",
                    "ranges": [
                        {"from": 0.0, "to": 0.1},
                        {"from": 0.1, "to": 0.2},
                    ]
                },
                "aggs": sub_agg_req
            }
        }))
        .unwrap();

        let res = exec_request_with_query(agg_req, &index, None)?;

        assert_eq!(res["range"]["buckets"][0]["key"], "*-0");
        assert_eq!(res["range"]["buckets"][0]["doc_count"], 0);
        assert_eq!(res["range"]["buckets"][1]["key"], "0-0.1");
        assert_eq!(res["range"]["buckets"][1]["doc_count"], 10);
        assert_eq!(res["range"]["buckets"][2]["key"], "0.1-0.2");
        assert_eq!(res["range"]["buckets"][2]["doc_count"], 10);
        assert_eq!(res["range"]["buckets"][3]["key"], "0.2-*");
        assert_eq!(res["range"]["buckets"][3]["doc_count"], 80);

        Ok(())
    }

    #[test]
    fn range_keyed_buckets_test() -> crate::Result<()> {
        let index = get_test_index_with_num_docs(false, 100)?;

        let agg_req: Aggregations = serde_json::from_value(json!({
            "range": {
                "range": {
                    "field": "fraction_f64",
                    "ranges": [
                        {"from": 0.0, "to": 0.1},
                        {"from": 0.1, "to": 0.2},
                    ],
                    "keyed": true
                },
            }
        }))
        .unwrap();

        let res = exec_request_with_query(agg_req, &index, None)?;

        assert_eq!(
            res,
            json!({
                "range": {
                    "buckets": {
                        "*-0": { "key": "*-0", "doc_count": 0, "to": 0.0},
                        "0-0.1": {"key": "0-0.1", "doc_count": 10, "from": 0.0, "to": 0.1},
                        "0.1-0.2": {"key": "0.1-0.2", "doc_count": 10, "from": 0.1, "to": 0.2},
                        "0.2-*": {"key": "0.2-*", "doc_count": 80, "from": 0.2},
                    }
                }
            })
        );

        Ok(())
    }

    #[test]
    fn range_custom_key_test() -> crate::Result<()> {
        let index = get_test_index_with_num_docs(false, 100)?;

        let agg_req: Aggregations = serde_json::from_value(json!({
            "range": {
                "range": {
                    "field": "fraction_f64",
                    "ranges": [
                        {"key": "custom-key-0-to-0.1", "from": 0.0, "to": 0.1},
                        {"from": 0.1, "to": 0.2},
                    ],
                    "keyed": false
                },
            }
        }))
        .unwrap();

        let res = exec_request_with_query(agg_req, &index, None)?;

        assert_eq!(
            res,
            json!({
                "range": {
                    "buckets": [
                        {"key": "*-0", "doc_count": 0, "to": 0.0},
                        {"key": "custom-key-0-to-0.1", "doc_count": 10, "from": 0.0, "to": 0.1},
                        {"key": "0.1-0.2", "doc_count": 10, "from": 0.1, "to": 0.2},
                        {"key": "0.2-*", "doc_count": 80, "from": 0.2}
                    ]
                }
            })
        );

        Ok(())
    }

    #[test]
    fn range_date_test_single_segment() -> crate::Result<()> {
        range_date_test_with_opt(true)
    }

    #[test]
    fn range_date_test_multi_segment() -> crate::Result<()> {
        range_date_test_with_opt(false)
    }

    fn range_date_test_with_opt(merge_segments: bool) -> crate::Result<()> {
        let index = get_test_index_2_segments(merge_segments)?;

        let agg_req: Aggregations = serde_json::from_value(json!({
            "date_ranges": {
                "range": {
                    "field": "date",
                    "ranges": [
                        {"to": 1546300800000000000i64},
                        {"from": 1546300800000000000i64, "to": 1546387200000000000i64},
                    ],
                    "keyed": false
                },
            }
        }))
        .unwrap();

        let agg_res = exec_request(agg_req, &index)?;

        let res: Value = serde_json::from_str(&serde_json::to_string(&agg_res)?)?;

        assert_eq!(
            res["date_ranges"]["buckets"][0]["from_as_string"],
            Value::Null
        );
        assert_eq!(
            res["date_ranges"]["buckets"][0]["key"],
            "*-2019-01-01T00:00:00Z"
        );
        assert_eq!(
            res["date_ranges"]["buckets"][1]["from_as_string"],
            "2019-01-01T00:00:00Z"
        );
        assert_eq!(
            res["date_ranges"]["buckets"][1]["to_as_string"],
            "2019-01-02T00:00:00Z"
        );

        assert_eq!(
            res["date_ranges"]["buckets"][2]["from_as_string"],
            "2019-01-02T00:00:00Z"
        );
        assert_eq!(
            res["date_ranges"]["buckets"][2]["to_as_string"],
            Value::Null
        );

        Ok(())
    }

    #[test]
    fn range_custom_key_keyed_buckets_test() -> crate::Result<()> {
        let index = get_test_index_with_num_docs(false, 100)?;

        let agg_req: Aggregations = serde_json::from_value(json!({
            "range": {
                "range": {
                    "field": "fraction_f64",
                    "ranges": [
                        {"key": "custom-key-0-to-0.1", "from": 0.0, "to": 0.1},
                    ],
                    "keyed": true
                },
            }
        }))
        .unwrap();

        let res = exec_request_with_query(agg_req, &index, None)?;

        assert_eq!(
            res,
            json!({
                "range": {
                    "buckets": {
                        "*-0": { "key": "*-0", "doc_count": 0, "to": 0.0},
                        "custom-key-0-to-0.1": {"key": "custom-key-0-to-0.1", "doc_count": 10, "from": 0.0, "to": 0.1},
                        "0.1-*": {"key": "0.1-*", "doc_count": 90, "from": 0.1},
                    }
                }
            })
        );

        Ok(())
    }

    #[test]
    fn bucket_test_extend_range_hole() {
        let buckets = [(10f64..20f64).into(), (30f64..40f64).into()];
        let parent_buckets = [build_test_buckets(&buckets, ColumnType::F64)];

        let buckets = parent_buckets[0].clone();
        assert_eq!(buckets[0].range.start, u64::MIN);
        assert_eq!(buckets[0].range.end, 10f64.to_u64());
        assert_eq!(buckets[1].range.start, 10f64.to_u64());
        assert_eq!(buckets[1].range.end, 20f64.to_u64());
        // Added bucket to fill hole
        assert_eq!(buckets[2].range.start, 20f64.to_u64());
        assert_eq!(buckets[2].range.end, 30f64.to_u64());
        assert_eq!(buckets[3].range.start, 30f64.to_u64());
        assert_eq!(buckets[3].range.end, 40f64.to_u64());
    }

    #[test]
    fn bucket_test_range_conversion_special_case() {
        // the monotonic conversion between f64 and u64, does not map f64::MIN.to_u64() ==
        // u64::MIN, but the into trait converts f64::MIN/MAX to None
        let buckets = [
            (f64::MIN..10f64).into(),
            (10f64..20f64).into(),
            (20f64..f64::MAX).into(),
        ];
        let parent_buckets = [build_test_buckets(&buckets, ColumnType::F64)];

        let buckets = parent_buckets[0].clone();
        assert_eq!(buckets[0].range.start, u64::MIN);
        assert_eq!(buckets[0].range.end, 10f64.to_u64());
        assert_eq!(buckets[1].range.start, 10f64.to_u64());
        assert_eq!(buckets[1].range.end, 20f64.to_u64());
        assert_eq!(buckets[2].range.start, 20f64.to_u64());
        assert_eq!(buckets[2].range.end, u64::MAX);
        assert_eq!(buckets.len(), 3);
    }

    #[test]
    fn bucket_range_test_negative_vals() {
        let buckets = [(-10f64..-1f64).into()];
        let parent_buckets = [build_test_buckets(&buckets, ColumnType::F64)];

        let buckets = parent_buckets[0].clone();
        assert_eq!(&buckets[0].bucket.key.to_string(), "*--10");
        assert_eq!(&buckets[buckets.len() - 1].bucket.key.to_string(), "-1-*");
    }
    #[test]
    fn bucket_range_test_positive_vals() {
        let buckets = [(0f64..10f64).into()];
        let parent_buckets = [build_test_buckets(&buckets, ColumnType::F64)];

        let buckets = parent_buckets[0].clone();
        assert_eq!(&buckets[0].bucket.key.to_string(), "*-0");
        assert_eq!(&buckets[buckets.len() - 1].bucket.key.to_string(), "10-*");
    }

    #[test]
    fn range_binary_search_test_u64() {
        let check_ranges = |ranges: &[RangeAggregationRange]| {
            let parent_buckets = [build_test_buckets(ranges, ColumnType::U64)];
            let search = |val: u64| get_bucket_pos(val, &parent_buckets[0]);

            assert_eq!(search(u64::MIN), 0);
            assert_eq!(search(9), 0);
            assert_eq!(search(10), 1);
            assert_eq!(search(11), 1);
            assert_eq!(search(99), 1);
            assert_eq!(search(100), 2);
            assert_eq!(search(u64::MAX - 1), 2); // Since the end range is never included, the max
                                                 // value
        };

        let ranges = vec![(10.0..100.0).into()];
        check_ranges(&ranges);

        let ranges = vec![
            RangeAggregationRange {
                key: None,
                to: Some(10.0),
                from: None,
            },
            (10.0..100.0).into(),
        ];
        check_ranges(&ranges);

        let ranges = vec![
            RangeAggregationRange {
                key: None,
                to: Some(10.0),
                from: None,
            },
            (10.0..100.0).into(),
            RangeAggregationRange {
                key: None,
                to: None,
                from: Some(100.0),
            },
        ];
        check_ranges(&ranges);
    }

    #[test]
    fn range_binary_search_test_f64() {
        let ranges = [(10.0..100.0).into()];

        let parent_buckets = [build_test_buckets(&ranges, ColumnType::F64)];
        let search = |val: u64| get_bucket_pos(val, &parent_buckets[0]);

        assert_eq!(search(u64::MIN), 0);
        assert_eq!(search(9f64.to_u64()), 0);
        assert_eq!(search(10f64.to_u64()), 1);
        assert_eq!(search(11f64.to_u64()), 1);
        assert_eq!(search(99f64.to_u64()), 1);
        assert_eq!(search(100f64.to_u64()), 2);
        assert_eq!(search(u64::MAX - 1), 2); // Since the end range is never included,
                                             // the max value
    }
}
