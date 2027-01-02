use std::fmt::Debug;

use columnar::{Column, ColumnType};
use common::StrictlySortedU32Slice;
use serde::{Deserialize, Serialize};

use super::*;
use crate::aggregation::agg_data::AggregationsSegmentCtx;
use crate::aggregation::intermediate_agg_result::{
    IntermediateAggregationResult, IntermediateAggregationResults, IntermediateMetricResult,
};
use crate::aggregation::segment_agg_result::SegmentAggregationCollector;
use crate::aggregation::*;
use crate::TantivyError;

/// A multi-value metric aggregation that computes a collection of statistics on numeric values that
/// are extracted from the aggregated documents.
/// See [`Stats`] for returned statistics.
///
/// # JSON Format
/// ```json
/// {
///     "stats": {
///         "field": "score"
///     }
///  }
/// ```

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StatsAggregation {
    /// The field name to compute the stats on.
    pub field: String,
    /// The missing parameter defines how documents that are missing a value should be treated.
    /// By default they will be ignored but it is also possible to treat them as if they had a
    /// value. Examples in JSON format:
    /// { "field": "my_numbers", "missing": "10.0" }
    #[serde(default, deserialize_with = "deserialize_option_f64")]
    pub missing: Option<f64>,
}

impl StatsAggregation {
    /// Creates a new [`StatsAggregation`] instance from a field name.
    pub fn from_field_name(field_name: String) -> Self {
        StatsAggregation {
            field: field_name,
            missing: None,
        }
    }
    /// Returns the field name the aggregation is computed on.
    pub fn field_name(&self) -> &str {
        &self.field
    }
}

/// Stats contains a collection of statistics.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Stats {
    /// The number of documents.
    pub count: u64,
    /// The sum of the fast field values.
    pub sum: f64,
    /// The min value of the fast field values.
    pub min: Option<f64>,
    /// The max value of the fast field values.
    pub max: Option<f64>,
    /// The average of the fast field values. `None` if count equals zero.
    pub avg: Option<f64>,
}

impl Stats {
    pub(crate) fn get_value(&self, agg_property: &str) -> crate::Result<Option<f64>> {
        match agg_property {
            "count" => Ok(Some(self.count as f64)),
            "sum" => Ok(Some(self.sum)),
            "min" => Ok(self.min),
            "max" => Ok(self.max),
            "avg" => Ok(self.avg),
            _ => Err(TantivyError::InvalidArgument(format!(
                "Unknown property {agg_property} on stats metric aggregation"
            ))),
        }
    }
}

/// Intermediate result of the stats aggregation that can be combined with other intermediate
/// results.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct IntermediateStats {
    /// The number of extracted values.
    pub(crate) count: u64,
    /// The sum of the extracted values.
    pub(crate) sum: f64,
    /// delta for sum needed for [Kahan algorithm for summation](https://en.wikipedia.org/wiki/Kahan_summation_algorithm)
    pub(crate) delta: f64,
    /// The min value.
    pub(crate) min: f64,
    /// The max value.
    pub(crate) max: f64,
}

impl Default for IntermediateStats {
    fn default() -> Self {
        Self {
            count: 0,
            sum: 0.0,
            delta: 0.0,
            min: f64::MAX,
            max: f64::MIN,
        }
    }
}

impl IntermediateStats {
    /// Returns the number of values collected.
    pub fn count(&self) -> u64 {
        self.count
    }

    /// Returns the sum of all values collected.
    pub fn sum(&self) -> f64 {
        self.sum
    }

    /// Merges the other stats intermediate result into self.
    pub fn merge_fruits(&mut self, other: IntermediateStats) {
        self.count += other.count;

        // Add the sums, then fold the pending compensations into the result, both with an
        // error-free TwoSum, and keep the exact remainder as the residual for the next addition.
        // Folding the compensations into `other.sum` first would round them away whenever they
        // are smaller than half its ULP.
        let (sum, err) = two_sum(self.sum, other.sum);
        let (sum, residual) = two_sum(sum, err - (self.delta + other.delta));
        if sum.is_finite() {
            self.sum = sum;
            self.delta = -residual;
        } else {
            // The sum overflowed, and its error terms are NaN: drop the compensation, which would
            // otherwise turn the infinite sum into NaN.
            self.sum += other.sum;
            self.delta = 0.0;
        }

        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
    }

    /// Computes the final stats value.
    pub fn finalize(&self) -> Stats {
        let min = if self.count == 0 {
            None
        } else {
            Some(self.min)
        };
        let max = if self.count == 0 {
            None
        } else {
            Some(self.max)
        };
        let avg = if self.count == 0 {
            None
        } else {
            Some(self.sum / (self.count as f64))
        };
        Stats {
            count: self.count,
            sum: self.sum,
            min,
            max,
            avg,
        }
    }

    #[inline]
    pub(in crate::aggregation::metric) fn collect(&mut self, value: f64) {
        self.count += 1;

        // kahan algorithm for sum
        let y = value - self.delta;
        let t = self.sum + y;
        if t.is_finite() {
            self.delta = (t - self.sum) - y;
            self.sum = t;
        } else if !self.delta.is_finite() {
            // `self.delta` is invalid (from top-binade `t - self.sum` overflow or a legacy node):
            // drop the correction and fall back to uncompensated addition.
            self.sum += value;
            self.delta = 0.0;
        } else if !y.is_finite() && value.is_finite() {
            // `value - self.delta` overflowed on its own even though `self.sum + value` may
            // cancel back into finite range (e.g. `[-f64::MAX + 2^971, 2^970, f64::MAX]`).
            let (sum, err) = two_sum(value, self.sum);
            if sum.is_finite() {
                let (sum, residual) = two_sum(sum, err - self.delta);
                self.sum = sum;
                self.delta = if sum.is_finite() { -residual } else { 0.0 };
            } else {
                self.sum = sum;
                self.delta = 0.0;
            }
        } else {
            // The compensated sum overflowed (or encountered NaN), leaving a non-finite
            // correction term that would turn an infinite sum into NaN on the next finite value.
            // Preserve `t` so genuine compensated overflow is not discarded, and clear `delta`.
            self.sum = t;
            self.delta = 0.0;
        }

        self.min = self.min.min(value);
        self.max = self.max.max(value);
    }

    /// Same as calling [`Self::collect`] `num_values` times with `value`, up to rounding, in
    /// constant time.
    #[inline]
    pub(in crate::aggregation::metric) fn collect_repeated(&mut self, value: f64, num_values: u64) {
        if num_values == 0 {
            return;
        }
        self.merge_fruits(IntermediateStats {
            count: num_values,
            sum: value * num_values as f64,
            delta: 0.0,
            min: value,
            max: value,
        });
    }
}

/// The type of stats aggregation to perform.
/// Note that not all stats types are supported in the stats aggregation.
#[derive(Clone, Copy, Debug)]
pub enum StatsType {
    /// The average of the values.
    Average,
    /// The count of the values.
    Count,
    /// The maximum value.
    Max,
    /// The minimum value.
    Min,
    /// The stats (count, sum, min, max, avg) of the values.
    Stats,
    /// The extended stats (count, sum, min, max, avg, sum_of_squares, variance, std_deviation,
    ExtendedStats(Option<f64>), // sigma
    /// The sum of the values.
    Sum,
    /// The percentiles of the values.
    Percentiles,
}

fn create_collector<const TYPE_ID: u8>(
    req: MetricAggReqData,
) -> Box<dyn SegmentAggregationCollector> {
    let column_opt = req
        .accessor
        .as_physical_column()
        .map(|column| (column.clone(), req.accessor.column_type()));
    Box::new(SegmentStatsCollector::<TYPE_ID> {
        name: req.name,
        collecting_for: req.collecting_for,
        missing_opt: req.missing_opt,
        column_opt,
        accessor: req.accessor,
        buckets: vec![IntermediateStats::default()],
    })
}

/// Build a concrete `SegmentStatsCollector` depending on the column type.
pub(crate) fn build_segment_stats_collector(
    req: MetricAggReqData,
) -> crate::Result<Box<dyn SegmentAggregationCollector>> {
    match req.accessor.column_type() {
        ColumnType::I64 => Ok(create_collector::<{ ColumnType::I64 as u8 }>(req)),
        ColumnType::U64 => Ok(create_collector::<{ ColumnType::U64 as u8 }>(req)),
        ColumnType::F64 => Ok(create_collector::<{ ColumnType::F64 as u8 }>(req)),
        ColumnType::Bool => Ok(create_collector::<{ ColumnType::Bool as u8 }>(req)),
        ColumnType::DateTime => Ok(create_collector::<{ ColumnType::DateTime as u8 }>(req)),
        ColumnType::Bytes => Ok(create_collector::<{ ColumnType::Bytes as u8 }>(req)),
        ColumnType::Str => Ok(create_collector::<{ ColumnType::Str as u8 }>(req)),
        ColumnType::IpAddr => Ok(create_collector::<{ ColumnType::IpAddr as u8 }>(req)),
    }
}

#[repr(C)]
#[derive(Debug)]
pub(crate) struct SegmentStatsCollector<const COLUMN_TYPE_ID: u8> {
    /// The value of the docs without a value, if they have to be counted.
    pub(crate) missing_opt: Option<f64>,
    pub(crate) accessor: Box<dyn ValueSource>,
    /// The physical column backing `accessor`, if any, resolved once at construction.
    ///
    /// `collect` is called once per bucket, often with a single doc (e.g. under a
    /// high-cardinality terms agg), so a per-call virtual dispatch through `accessor` is
    /// measurable.
    pub(crate) column_opt: Option<(Column<u64>, ColumnType)>,
    pub(crate) buckets: Vec<IntermediateStats>,
    pub(crate) name: String,
    pub(crate) collecting_for: StatsType,
}

impl<const COLUMN_TYPE_ID: u8> SegmentAggregationCollector
    for SegmentStatsCollector<COLUMN_TYPE_ID>
{
    #[inline]
    fn add_intermediate_aggregation_result(
        &mut self,
        agg_data: &AggregationsSegmentCtx,
        results: &mut IntermediateAggregationResults,
        parent_bucket_id: BucketId,
    ) -> crate::Result<()> {
        let name = self.name.clone();

        self.prepare_max_bucket(parent_bucket_id, agg_data)?;
        let stats = self.buckets[parent_bucket_id as usize];
        let intermediate_metric_result = match self.collecting_for {
            StatsType::Average => {
                IntermediateMetricResult::Average(IntermediateAverage::from_stats(stats))
            }
            StatsType::Count => {
                IntermediateMetricResult::Count(IntermediateCount::from_stats(stats))
            }
            StatsType::Max => IntermediateMetricResult::Max(IntermediateMax::from_stats(stats)),
            StatsType::Min => IntermediateMetricResult::Min(IntermediateMin::from_stats(stats)),
            StatsType::Stats => IntermediateMetricResult::Stats(stats),
            StatsType::Sum => IntermediateMetricResult::Sum(IntermediateSum::from_stats(stats)),
            _ => {
                return Err(TantivyError::InvalidArgument(format!(
                    "Unsupported stats type for stats aggregation: {:?}",
                    self.collecting_for
                )));
            }
        };

        results.push(
            name,
            IntermediateAggregationResult::Metric(intermediate_metric_result),
        )?;

        Ok(())
    }

    #[inline]
    fn collect(
        &mut self,
        parent_bucket_id: BucketId,
        docs: StrictlySortedU32Slice<'_>,
        agg_data: &mut AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        // Fast path: the caller hands us a single doc, which is the dominant case when a metric
        // sub-agg sits under a high-cardinality bucket agg. Streaming straight from the column
        // skips the shared buffers entirely.
        // Only valid without a missing value: `values_for_doc` yields nothing for a doc without a
        // value, so the substitute would be silently dropped.
        // Also only valid over a materialized column: `values_for_doc` is per-document random
        // access, which a computed source cannot offer. Those fall through to the block path
        // below, which is semantically identical.
        // TODO: remove once we fetch all values for all bucket ids in one go
        let loaded: LoadedValues = if let Some(column_source) = &mut self.column_opt {
            if docs.len() == 1 && self.missing_opt.is_none() {
                let stats: &mut IntermediateStats = &mut self.buckets[parent_bucket_id as usize];
                for val in column_source.0.values_for_doc(docs[0]) {
                    collect_stats_slice::<COLUMN_TYPE_ID>(stats, &[val]);
                }
                return Ok(());
            }
            column_source.load_values(docs, &mut agg_data.value_source_buffers)
        } else {
            self.accessor
                .load_values(docs, &mut agg_data.value_source_buffers)
        };
        let stats: &mut IntermediateStats = &mut self.buckets[parent_bucket_id as usize];
        collect_stats_slice::<COLUMN_TYPE_ID>(stats, loaded.values);
        if let Some(missing) = self.missing_opt {
            stats.collect_repeated(missing, loaded.num_docs_without_value as u64);
        }

        Ok(())
    }

    fn prepare_max_bucket(
        &mut self,
        max_bucket: BucketId,
        _agg_data: &AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        let required_buckets = (max_bucket as usize) + 1;
        if self.buckets.len() < required_buckets {
            self.buckets
                .resize_with(required_buckets, IntermediateStats::default);
        }
        Ok(())
    }

    fn compute_metric_value(
        &self,
        bucket_id: BucketId,
        sub_agg_name: &str,
        sub_agg_property: &str,
        _agg_data: &AggregationsSegmentCtx,
    ) -> Option<f64> {
        if self.name != sub_agg_name {
            return None;
        }
        let stats = self.buckets.get(bucket_id as usize)?;
        // The property depends on what we're collecting:
        //   - StatsType::Stats exposes count/sum/min/max/avg via dotted property.
        //   - Single-value kinds (Sum/Count/Min/Max/Average) expect an empty property and return
        //     the value they were configured to collect.
        let prop = match self.collecting_for {
            StatsType::Stats if !sub_agg_property.is_empty() => sub_agg_property,
            StatsType::Sum if sub_agg_property.is_empty() => "sum",
            StatsType::Count if sub_agg_property.is_empty() => "count",
            StatsType::Max if sub_agg_property.is_empty() => "max",
            StatsType::Min if sub_agg_property.is_empty() => "min",
            StatsType::Average if sub_agg_property.is_empty() => "avg",
            _ => return None,
        };
        match prop {
            "count" => Some(stats.count as f64),
            "sum" => Some(stats.sum),
            "min" if stats.count > 0 => Some(stats.min),
            "max" if stats.count > 0 => Some(stats.max),
            "avg" if stats.count > 0 => Some(stats.sum / stats.count as f64),
            _ => None,
        }
    }
}

/// Error-free transformation of `a + b`: returns `(s, e)` with `s = fl(a + b)` and
/// `a + b = s + e` exactly, whatever the magnitudes of `a` and `b`.
#[inline]
fn two_sum(a: f64, b: f64) -> (f64, f64) {
    let s = a + b;
    let b_rounded = s - a;
    let e = (a - (s - b_rounded)) + (b - b_rounded);
    (s, e)
}

/// Strings, IPs, etc. can only be counted: their value does not matter, and is collected as `0.0`.
const fn is_count_only(column_type_id: u8) -> bool {
    column_type_id == ColumnType::Str as u8
        || column_type_id == ColumnType::Bytes as u8
        || column_type_id == ColumnType::IpAddr as u8
}

/// Collects a block of values into `LANES` independent Kahan accumulators merged back into
/// `stats`, breaking the serial dependency chain of [`IntermediateStats::collect`].
#[inline]
fn collect_stats_slice<const COLUMN_TYPE_ID: u8>(stats: &mut IntermediateStats, vals: &[u64]) {
    if is_count_only(COLUMN_TYPE_ID) {
        stats.collect_repeated(0.0, vals.len() as u64);
        return;
    }
    const LANES: usize = 4;

    // Below two values per lane, the setup and merge overhead outweighs the gain.
    if vals.len() < LANES * 2 {
        for &val in vals {
            stats.collect(convert_to_f64::<COLUMN_TYPE_ID>(val));
        }
        return;
    }
    let mut lanes: [IntermediateStats; LANES] = Default::default();

    let (chunks, remainder) = vals.as_chunks::<LANES>();

    for chunk in chunks {
        for lane in 0..LANES {
            lanes[lane].collect(convert_to_f64::<COLUMN_TYPE_ID>(chunk[lane]));
        }
    }
    for &val in remainder {
        lanes[0].collect(convert_to_f64::<COLUMN_TYPE_ID>(val));
    }
    // Combine the lanes in a tree, off the bucket's dependency chain, then merge the result into
    // `stats` once: four serial `merge_fruits` per block would dominate the block's latency.
    let [l0, l1, l2, l3] = lanes;
    let (sum01, err01) = two_sum(l0.sum, l1.sum);
    let (sum23, err23) = two_sum(l2.sum, l3.sum);
    let (sum, err) = two_sum(sum01, sum23);
    stats.merge_fruits(IntermediateStats {
        count: l0.count + l1.count + l2.count + l3.count,
        sum,
        delta: (l0.delta + l1.delta + l2.delta + l3.delta) - (err01 + err23 + err),
        min: l0.min.min(l1.min).min(l2.min.min(l3.min)),
        max: l0.max.max(l1.max).max(l2.max.max(l3.max)),
    });
}

#[cfg(test)]
mod tests {
    use serde_json::Value;

    use crate::aggregation::agg_req::{Aggregation, Aggregations};
    use crate::aggregation::agg_result::AggregationResults;
    use crate::aggregation::tests::{
        exec_request_with_query, get_test_index_2_segments, get_test_index_from_values,
    };
    use crate::aggregation::AggregationCollector;
    use crate::query::{AllQuery, TermQuery};
    use crate::schema::{IndexRecordOption, Schema, FAST};
    use crate::{Index, IndexWriter, Term};

    #[test]
    fn test_collect_repeated() {
        for num_values in [0, 1, 7, 64] {
            for value in [-1.5, 0.0, 3.0, 0.1] {
                let mut expected = super::IntermediateStats::default();
                expected.collect(2.0);
                let mut stats = expected;
                for _ in 0..num_values {
                    expected.collect(value);
                }
                stats.collect_repeated(value, num_values);
                assert_eq!(stats.count, expected.count);
                assert_eq!(stats.min, expected.min);
                assert_eq!(stats.max, expected.max);
                assert!((stats.sum - expected.sum).abs() < 1e-9);
            }
        }
    }

    #[test]
    fn test_collect_stats_slice_keeps_lane_compensation() {
        // Lane 0 holds [1e16, 1.0]: its sum stays 1e16 with a -1 compensation, below half the ULP
        // of 1e16. Merging the lane must not round that compensation away.
        const F64: u8 = columnar::ColumnType::F64 as u8;
        let vals: Vec<u64> = [1e16, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0]
            .into_iter()
            .map(|val| {
                crate::aggregation::f64_to_fastfield_u64(val, &columnar::ColumnType::F64).unwrap()
            })
            .collect();

        let mut stats = super::IntermediateStats::default();
        super::collect_stats_slice::<F64>(&mut stats, &vals);
        let stats = stats.finalize();

        // Same correctly rounded sum as the value-by-value Kahan fold.
        assert_eq!(stats.sum, 10_000_000_000_000_008.0);
        assert_eq!(stats.avg, Some(10_000_000_000_000_008.0 / 8.0));
    }

    #[test]
    fn test_collect_stats_slice_does_not_reapply_kahan_residual() {
        // The Kahan residual left by the last addition is not part of the sum: subtracting it
        // again would report -17.700000000000003.
        const F64: u8 = columnar::ColumnType::F64 as u8;
        let vals: Vec<u64> = [-7.8, -9.9]
            .into_iter()
            .map(|val| {
                crate::aggregation::f64_to_fastfield_u64(val, &columnar::ColumnType::F64).unwrap()
            })
            .collect();

        let mut stats = super::IntermediateStats::default();
        super::collect_stats_slice::<F64>(&mut stats, &vals);

        assert_eq!(stats.finalize().sum, -17.7);
    }

    #[test]
    fn test_collect_stats_slice_keeps_infinite_sum() {
        // Lanes 0 and 1 hold 1e308 each: their merge overflows to +∞, with NaN error terms that
        // must not turn the sum into NaN.
        const F64: u8 = columnar::ColumnType::F64 as u8;
        let vals: Vec<u64> = [1e308, 1e308, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0]
            .into_iter()
            .map(|val| {
                crate::aggregation::f64_to_fastfield_u64(val, &columnar::ColumnType::F64).unwrap()
            })
            .collect();

        let mut stats = super::IntermediateStats::default();
        super::collect_stats_slice::<F64>(&mut stats, &vals);

        assert_eq!(stats.finalize().sum, f64::INFINITY);
    }

    #[test]
    fn test_stats_collect_keeps_infinite_sum() {
        let mut pos_overflow = super::IntermediateStats::default();
        pos_overflow.collect(1e308);
        pos_overflow.collect(1e308);
        pos_overflow.collect(1.0);
        assert_eq!(pos_overflow.finalize().sum, f64::INFINITY);

        let mut neg_overflow = super::IntermediateStats::default();
        neg_overflow.collect(-1e308);
        neg_overflow.collect(-1e308);
        neg_overflow.collect(1.0);
        assert_eq!(neg_overflow.finalize().sum, f64::NEG_INFINITY);

        let mut inf_cancel = super::IntermediateStats::default();
        inf_cancel.collect(1e308);
        inf_cancel.collect(1e308);
        inf_cancel.collect(f64::NEG_INFINITY);
        assert!(inf_cancel.finalize().sum.is_nan());

        let mut with_nan = super::IntermediateStats::default();
        with_nan.collect(1e308);
        with_nan.collect(1e308);
        with_nan.collect(f64::NAN);
        with_nan.collect(1.0);
        assert!(with_nan.finalize().sum.is_nan());

        // Pending Kahan correction pushes the sum into genuine overflow
        // (`f64::MAX + 2^969 + 2^969`).
        let mut compensated_overflow = super::IntermediateStats::default();
        compensated_overflow.collect(f64::MAX);
        compensated_overflow.collect(2.0_f64.powi(969));
        compensated_overflow.collect(2.0_f64.powi(969));
        compensated_overflow.collect(1.0);
        assert_eq!(compensated_overflow.finalize().sum, f64::INFINITY);

        // `value - delta` overflows on its own (`f64::MAX - (-2^970) = +inf`), while `sum + value`
        // cancels cleanly back to a finite sum:
        // `(-f64::MAX + 2^971) + 2^970 + f64::MAX = 3 * 2^970`.
        let mut finite_cancel = super::IntermediateStats::default();
        finite_cancel.collect(-f64::MAX + 2.0_f64.powi(971));
        finite_cancel.collect(2.0_f64.powi(970));
        finite_cancel.collect(f64::MAX);
        assert_eq!(finite_cancel.finalize().sum, 3.0 * 2.0_f64.powi(970));

        // `value - delta` overflows (`f64::MAX - (-2^970) = +inf`) with the same sign as `sum`,
        // preserving +inf without NaN.
        let mut same_sign_y_overflow = super::IntermediateStats::default();
        same_sign_y_overflow.collect(2.0_f64.powi(1023));
        same_sign_y_overflow.collect(2.0_f64.powi(970));
        same_sign_y_overflow.collect(f64::MAX);
        same_sign_y_overflow.collect(1.0);
        assert_eq!(same_sign_y_overflow.finalize().sum, f64::INFINITY);

        // Top-binade `t - self.sum` overflow leaves `delta = +inf` while `t` is finite; subsequent
        // values must recover cleanly without corrupting the sum to `-inf` or `NaN`.
        let mut top_binade_delta_overflow = super::IntermediateStats::default();
        top_binade_delta_overflow.collect(-3.0 * 2.0_f64.powi(970));
        top_binade_delta_overflow.collect(f64::MAX);
        top_binade_delta_overflow.collect(1.0);
        assert_eq!(
            top_binade_delta_overflow.finalize().sum,
            f64::MAX - 2.0_f64.powi(971)
        );

        let mut top_binade_then_inf = super::IntermediateStats::default();
        top_binade_then_inf.collect(-3.0 * 2.0_f64.powi(970));
        top_binade_then_inf.collect(f64::MAX);
        top_binade_then_inf.collect(f64::INFINITY);
        assert_eq!(top_binade_then_inf.finalize().sum, f64::INFINITY);

        // Same-lane cumulative overflow inside `collect_stats_slice`.
        const F64: u8 = columnar::ColumnType::F64 as u8;
        let same_lane: Vec<u64> = [1e308, 0.0, 0.0, 0.0, 1e308, 0.0, 0.0, 0.0, 1.0]
            .into_iter()
            .map(|val| {
                crate::aggregation::f64_to_fastfield_u64(val, &columnar::ColumnType::F64).unwrap()
            })
            .collect();
        let mut slice_stats = super::IntermediateStats::default();
        super::collect_stats_slice::<F64>(&mut slice_stats, &same_lane);
        assert_eq!(slice_stats.finalize().sum, f64::INFINITY);
    }

    #[test]
    fn test_aggregation_stats_empty_index() -> crate::Result<()> {
        // test index without segments
        let values = vec![];

        let index = get_test_index_from_values(false, &values)?;

        let agg_req_1: Aggregations = serde_json::from_value(json!({
            "stats": {
                "stats": {
                    "field": "score",
                },
            }
        }))
        .unwrap();

        let collector = AggregationCollector::from_aggs(agg_req_1, Default::default());

        let reader = index.reader()?;
        let searcher = reader.searcher();
        let agg_res: AggregationResults = searcher.search(&AllQuery, &collector).unwrap();

        let res: Value = serde_json::from_str(&serde_json::to_string(&agg_res)?)?;
        assert_eq!(
            res["stats"],
            json!({
                "avg": Value::Null,
                "count": 0,
                "max": Value::Null,
                "min": Value::Null,
                "sum": 0.0
            })
        );

        Ok(())
    }

    #[test]
    fn test_aggregation_stats_simple() -> crate::Result<()> {
        let values = vec![10.0];

        let index = get_test_index_from_values(false, &values)?;

        let agg_req_1: Aggregations = serde_json::from_value(json!({
            "stats": {
                "stats": {
                    "field": "score",
                },
            }
        }))
        .unwrap();

        let collector = AggregationCollector::from_aggs(agg_req_1, Default::default());

        let reader = index.reader()?;
        let searcher = reader.searcher();
        let agg_res: AggregationResults = searcher.search(&AllQuery, &collector).unwrap();

        let res: Value = serde_json::from_str(&serde_json::to_string(&agg_res)?)?;
        assert_eq!(
            res["stats"],
            json!({
                "avg": 10.0,
                "count": 1,
                "max": 10.0,
                "min": 10.0,
                "sum": 10.0
            })
        );

        Ok(())
    }

    #[test]
    fn test_aggregation_stats_block() -> crate::Result<()> {
        // Enough values in a single segment to go through `collect_stats_slice`'s lanes, with a
        // non-empty remainder holding the max.
        let values = vec![3.0, -7.0, 5.0, 1.0, 9.0, 2.0, 8.0, 4.0, 6.0, 42.0];

        let index = get_test_index_from_values(true, &values)?;

        let agg_req: Aggregations = serde_json::from_value(json!({
            "stats": {
                "stats": {
                    "field": "score_f64",
                },
            },
            "count_str": {
                "value_count": {
                    "field": "string_id",
                },
            }
        }))
        .unwrap();

        let collector = AggregationCollector::from_aggs(agg_req, Default::default());

        let reader = index.reader()?;
        let searcher = reader.searcher();
        let agg_res: AggregationResults = searcher.search(&AllQuery, &collector).unwrap();

        let res: Value = serde_json::from_str(&serde_json::to_string(&agg_res)?)?;
        assert_eq!(
            res["stats"],
            json!({
                "avg": 7.3,
                "count": 10,
                "max": 42.0,
                "min": -7.0,
                "sum": 73.0
            })
        );
        // Non-numeric column: only the presence of values is collected.
        assert_eq!(res["count_str"], json!({ "value": 10.0 }));

        Ok(())
    }

    #[test]
    fn test_aggregation_stats() -> crate::Result<()> {
        let index = get_test_index_2_segments(false)?;

        let reader = index.reader()?;
        let text_field = reader.searcher().schema().get_field("text").unwrap();

        let term_query = TermQuery::new(
            Term::from_field_text(text_field, "cool"),
            IndexRecordOption::Basic,
        );

        let range_agg: Aggregation = {
            serde_json::from_value(json!({
                "range": {
                    "field": "score",
                    "ranges": [ { "from": 3.0f64, "to": 7.0f64 }, { "from": 7.0f64, "to": 19.0f64 }, { "from": 19.0f64, "to": 20.0f64 }  ]
                },
                "aggs": {
                    "stats": {
                        "stats": {
                            "field": "score"
                        }
                    }
                }
            }))
            .unwrap()
        };

        let agg_req_1: Aggregations = serde_json::from_value(json!({
            "stats_i64": {
                "stats": {
                    "field": "score_i64",
                },
            },
            "stats_f64": {
                "stats": {
                    "field": "score_f64",
                },
            },
            "stats": {
                "stats": {
                    "field": "score",
                },
            },
            "count_str": {
                "value_count": {
                    "field": "text",
                },
            },
            "range": range_agg
        }))
        .unwrap();

        let collector = AggregationCollector::from_aggs(agg_req_1, Default::default());

        let searcher = reader.searcher();
        let agg_res: AggregationResults = searcher.search(&term_query, &collector).unwrap();

        let res: Value = serde_json::from_str(&serde_json::to_string(&agg_res)?)?;
        assert_eq!(
            res["stats"],
            json!({
                "avg": 12.142857142857142,
                "count": 7,
                "max": 44.0,
                "min": 1.0,
                "sum": 85.0
            })
        );

        assert_eq!(
            res["stats_i64"],
            json!({
                "avg": 12.142857142857142,
                "count": 7,
                "max": 44.0,
                "min": 1.0,
                "sum": 85.0
            })
        );

        assert_eq!(
            res["stats_f64"],
            json!({
                "avg":  12.214285714285714,
                "count": 7,
                "max": 44.5,
                "min": 1.0,
                "sum": 85.5
            })
        );

        assert_eq!(
            res["range"]["buckets"][2]["stats"],
            json!({
                "avg": 10.666666666666666,
                "count": 3,
                "max": 14.0,
                "min": 7.0,
                "sum": 32.0
            })
        );

        assert_eq!(
            res["range"]["buckets"][3]["stats"],
            json!({
                "avg": serde_json::Value::Null,
                "count": 0,
                "max": serde_json::Value::Null,
                "min": serde_json::Value::Null,
                "sum": 0.0,
            })
        );

        assert_eq!(
            res["count_str"],
            json!({
                "value": 7.0,
            })
        );

        Ok(())
    }

    #[test]
    fn test_stats_json() -> crate::Result<()> {
        let mut schema_builder = Schema::builder();
        let json = schema_builder.add_json_field("json", FAST);
        let schema = schema_builder.build();
        let index = Index::create_in_ram(schema);
        let mut index_writer: IndexWriter = index.writer_for_tests().unwrap();
        // => Segment with empty json
        index_writer.add_document(doc!()).unwrap();
        index_writer.commit().unwrap();
        // => Segment with json, but no field partially_empty
        index_writer
            .add_document(doc!(json => json!({"different_field": "blue"})))
            .unwrap();
        index_writer.commit().unwrap();
        //// => Segment with field partially_empty
        index_writer
            .add_document(doc!(json => json!({"partially_empty": 10.0})))
            .unwrap();
        index_writer.add_document(doc!())?;
        index_writer.commit().unwrap();

        let agg_req: Aggregations = serde_json::from_value(json!({
            "my_stats": {
                "stats": {
                    "field": "json.partially_empty"
                },
            }
        }))
        .unwrap();

        let res = exec_request_with_query(agg_req, &index, None)?;

        assert_eq!(
            res["my_stats"],
            json!({
                "avg":  10.0,
                "count": 1,
                "max": 10.0,
                "min": 10.0,
                "sum": 10.0
            })
        );

        Ok(())
    }

    #[test]
    fn test_stats_negative_missing_on_u64_column() {
        let mut schema_builder = Schema::builder();
        let number = schema_builder.add_u64_field("number", FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut index_writer: IndexWriter = index.writer_for_tests().unwrap();
        index_writer.add_document(doc!(number => 5u64)).unwrap();
        index_writer.add_document(doc!()).unwrap();
        index_writer.commit().unwrap();

        let agg_req: Aggregations = serde_json::from_value(json!({
            "my_stats": { "stats": { "field": "number", "missing": -1.0 } }
        }))
        .unwrap();
        let res = exec_request_with_query(agg_req, &index, None).unwrap();

        // The doc without a value counts as -1, which a `u64` column cannot represent.
        assert_eq!(
            res["my_stats"],
            json!({
                "avg": 2.0,
                "count": 2,
                "max": 5.0,
                "min": -1.0,
                "sum": 4.0
            })
        );
    }

    #[test]
    fn test_stats_fractional_missing_on_i64_column() {
        let mut schema_builder = Schema::builder();
        let delta = schema_builder.add_i64_field("delta", FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut index_writer: IndexWriter = index.writer_for_tests().unwrap();
        index_writer.add_document(doc!(delta => -3i64)).unwrap();
        index_writer.add_document(doc!()).unwrap();
        index_writer.commit().unwrap();

        let agg_req: Aggregations = serde_json::from_value(json!({
            "my_stats": { "stats": { "field": "delta", "missing": 2.5 } }
        }))
        .unwrap();
        let res = exec_request_with_query(agg_req, &index, None).unwrap();

        // The doc without a value counts as 2.5, which an `i64` column cannot represent.
        assert_eq!(
            res["my_stats"],
            json!({
                "avg": -0.25,
                "count": 2,
                "max": 2.5,
                "min": -3.0,
                "sum": -0.5
            })
        );
    }

    #[test]
    fn test_stats_json_missing() -> crate::Result<()> {
        let mut schema_builder = Schema::builder();
        let json = schema_builder.add_json_field("json", FAST);
        let schema = schema_builder.build();
        let index = Index::create_in_ram(schema);
        let mut index_writer: IndexWriter = index.writer_for_tests().unwrap();
        // => Segment with empty json
        index_writer.add_document(doc!()).unwrap();
        index_writer.commit().unwrap();
        // => Segment with json, but no field partially_empty
        index_writer
            .add_document(doc!(json => json!({"different_field": "blue"})))
            .unwrap();
        index_writer.commit().unwrap();
        //// => Segment with field partially_empty
        index_writer
            .add_document(doc!(json => json!({"partially_empty": 10.0})))
            .unwrap();
        index_writer.add_document(doc!())?;
        index_writer.commit().unwrap();

        let agg_req: Aggregations = serde_json::from_value(json!({
            "my_stats": {
                "stats": {
                    "field": "json.partially_empty",
                    "missing": 0.0
                },
            }
        }))
        .unwrap();

        let res = exec_request_with_query(agg_req, &index, None)?;

        assert_eq!(
            res["my_stats"],
            json!({
                "avg":  2.5,
                "count": 4,
                "max": 10.0,
                "min": 0.0,
                "sum": 10.0
            })
        );

        // From string
        let agg_req: Aggregations = serde_json::from_value(json!({
            "my_stats": {
                "stats": {
                    "field": "json.partially_empty",
                    "missing": "0.0"
                },
            }
        }))
        .unwrap();

        let res = exec_request_with_query(agg_req, &index, None)?;

        assert_eq!(
            res["my_stats"],
            json!({
                "avg":  2.5,
                "count": 4,
                "max": 10.0,
                "min": 0.0,
                "sum": 10.0
            })
        );

        Ok(())
    }

    #[test]
    fn test_stats_json_missing_sub_agg() -> crate::Result<()> {
        // This test verifies the `collect` method (in contrast to `collect_block`), which is
        // called when the sub-aggregations are flushed.
        let mut schema_builder = Schema::builder();
        let text_field = schema_builder.add_text_field("texts", FAST);
        let score_field_f64 = schema_builder.add_f64_field("score", FAST);
        let schema = schema_builder.build();
        let index = Index::create_in_ram(schema);

        {
            let mut index_writer = index.writer_for_tests()?;
            // writing the segment
            index_writer.add_document(doc!(
                score_field_f64 => 10.0f64,
                text_field => "a"
            ))?;

            index_writer.add_document(doc!(text_field => "a"))?;

            index_writer.commit()?;
        }

        let agg_req: Aggregations = {
            serde_json::from_value(json!({
                "range_with_stats": {
                    "terms": {
                        "field": "texts"
                    },
                    "aggs": {
                        "my_stats": {
                            "stats": {
                                "field": "score",
                                "missing": 0.0
                            }
                        }
                    }
                }
            }))
            .unwrap()
        };

        let res = exec_request_with_query(agg_req, &index, None)?;

        assert_eq!(
            res["range_with_stats"]["buckets"][0]["my_stats"]["count"],
            2
        );
        assert_eq!(
            res["range_with_stats"]["buckets"][0]["my_stats"]["min"],
            0.0
        );
        assert_eq!(
            res["range_with_stats"]["buckets"][0]["my_stats"]["avg"],
            5.0
        );

        Ok(())
    }
    /// Runs numeric metrics on a text field using `codec`, and on a numeric field.
    ///
    /// Numeric metrics skip text columns: on the text field, they see no value.
    fn numeric_metrics_on_text_field(codec: columnar::StrColumnCodec) -> Value {
        use crate::schema::TextOptions;

        let mut schema_builder = Schema::builder();
        let text_field =
            schema_builder.add_text_field("text", TextOptions::default().set_fast_codec(codec));
        let score_field = schema_builder.add_u64_field("score", FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut index_writer: IndexWriter = index.writer_for_tests().unwrap();
        for (text, score) in [("1", 1u64), ("2", 2u64), ("abc", 3u64)] {
            index_writer
                .add_document(doc!(text_field => text, score_field => score))
                .unwrap();
        }
        index_writer
            .add_document(doc!(score_field => 6u64))
            .unwrap();
        index_writer.commit().unwrap();

        let agg_req: Aggregations = serde_json::from_value(json!({
            "text_avg": { "avg": { "field": "text" } },
            "text_sum": { "sum": { "field": "text" } },
            "text_min": { "min": { "field": "text" } },
            "text_max": { "max": { "field": "text" } },
            "text_stats": { "stats": { "field": "text" } },
            "score_avg": { "avg": { "field": "score" } },
        }))
        .unwrap();
        let collector = AggregationCollector::from_aggs(agg_req, Default::default());
        let searcher = index.reader().unwrap().searcher();
        let agg_res: AggregationResults = searcher.search(&AllQuery, &collector).unwrap();
        serde_json::to_value(agg_res).unwrap()
    }

    fn expected_numeric_metrics_on_text_field() -> Value {
        json!({
            "text_avg": { "value": null },
            "text_sum": { "value": 0.0 },
            "text_min": { "value": null },
            "text_max": { "value": null },
            "text_stats": { "count": 0, "sum": 0.0, "min": null, "max": null, "avg": null },
            "score_avg": { "value": 3.0 },
        })
    }

    #[test]
    fn test_numeric_metrics_on_dictionary_encoded_text_field() {
        let res = numeric_metrics_on_text_field(columnar::StrColumnCodec::Dictionary);
        assert_eq!(res, expected_numeric_metrics_on_text_field());
    }

    #[cfg(feature = "plain_codec")]
    #[test]
    fn test_numeric_metrics_on_plain_text_field() {
        let res = numeric_metrics_on_text_field(columnar::StrColumnCodec::Plain);
        assert_eq!(res, expected_numeric_metrics_on_text_field());
    }
}
