//! Contains aggregation trees which is used during collection in a segment.
//! This tree contains datastructrues optimized for fast collection.
//! The tree can be converted to an intermediate tree, which contains datastructrues optimized for
//! merging.

use std::fmt::Debug;

use common::SortedSetU32Ref;

pub(crate) use super::agg_limits::AggregationLimitsGuard;
use super::intermediate_agg_result::IntermediateAggregationResults;
use crate::aggregation::agg_data::AggregationsSegmentCtx;
use crate::aggregation::BucketId;

/// Monotonically increasing provider of BucketIds.
#[derive(Debug, Clone, Default)]
pub struct BucketIdProvider(u32);
impl BucketIdProvider {
    /// Get the next BucketId.
    pub fn next_bucket_id(&mut self) -> BucketId {
        let bucket_id = self.0;
        self.0 += 1;
        bucket_id
    }
}

/// A SegmentAggregationCollector is used to collect aggregation results.
///
/// # Document ordering
///
/// For each bucket, submitted document IDs must be strictly increasing across all
/// calls to [`Self::collect`] and [`Self::collect_multiple`]. A document may be
/// submitted to different buckets, but only once to any given bucket. Submissions
/// to different buckets do not need to be ordered relative to each other.
///
/// Bucket collectors may buffer submissions across calls and combine them into
/// one child collector call without sorting or deduplicating. Downstream value
/// loading requires ascending, duplicate-free document IDs for contiguous-range
/// decoding and ordered missing-value handling. Ordering only within each call
/// is therefore insufficient.
pub trait SegmentAggregationCollector: Debug {
    fn add_intermediate_aggregation_result(
        &mut self,
        agg_data: &AggregationsSegmentCtx,
        results: &mut IntermediateAggregationResults,
        parent_bucket_id: BucketId,
    ) -> crate::Result<()>;

    /// Collect docs for one bucket.
    ///
    /// `docs` must be strictly increasing. Its first document ID, if any, must be
    /// greater than every document ID previously submitted to `parent_bucket_id`
    /// through either collection method. See the trait's document ordering contract.
    ///
    /// The caller must call `prepare_max_bucket` for at least `parent_bucket_id`
    /// before collecting.
    fn collect(
        &mut self,
        parent_bucket_id: BucketId,
        docs: SortedSetU32Ref<'_>,
        agg_data: &mut AggregationsSegmentCtx,
    ) -> crate::Result<()>;

    /// Collect docs for multiple buckets in one call.
    /// Minimizes dynamic dispatch overhead when collecting many buckets.
    ///
    /// `bucket_ids` and `docs` must have equal lengths; each aligned pair is one
    /// submission. For each bucket ID, document IDs must be strictly increasing
    /// in submission order, including across nonconsecutive runs and previous
    /// calls to either collection method. A document may appear for different
    /// buckets; no ordering is required between different buckets. See the trait's
    /// document ordering contract.
    ///
    /// The caller must call `prepare_max_bucket` for at least the largest submitted
    /// bucket ID before collecting.
    fn collect_multiple(
        &mut self,
        bucket_ids: &[BucketId],
        docs: &[crate::DocId],
        agg_data: &mut AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        debug_assert_eq!(bucket_ids.len(), docs.len());
        let mut start = 0;
        while start < bucket_ids.len() {
            let bucket_id = bucket_ids[start];
            let mut end = start + 1;
            while end < bucket_ids.len() && bucket_ids[end] == bucket_id {
                end += 1;
            }
            self.collect(
                bucket_id,
                SortedSetU32Ref::assume_sorted(&docs[start..end]),
                agg_data,
            )?;
            start = end;
        }
        Ok(())
    }

    /// Prepare the collector for collecting up to BucketId `max_bucket`.
    /// This is useful so we can split allocation ahead of time of collecting.
    fn prepare_max_bucket(
        &mut self,
        max_bucket: BucketId,
        agg_data: &AggregationsSegmentCtx,
    ) -> crate::Result<()>;

    /// Finalize method. Some Aggregator collect blocks of docs before calling `collect_block`.
    /// This method ensures those staged docs will be collected.
    fn flush(&mut self, _agg_data: &mut AggregationsSegmentCtx) -> crate::Result<()> {
        Ok(())
    }

    /// Compute the segment-level metric value of the named direct-child metric for `bucket_id`.
    ///
    /// Used by parent term aggs that order by a sub-aggregation: the parent sorts on
    /// this value and cuts off at segment time, matching the approximation tradeoff
    /// Elasticsearch makes for any sub-agg ordering.
    ///
    /// `sub_agg_property` is the dotted suffix (e.g. `"sum"` in `mystats.sum`); empty when
    /// the metric is a single-value kind such as cardinality.
    ///
    /// Returns `None` only on name mismatch, unknown property, or empty bucket. Implementations
    /// may finalize their per-bucket state (e.g. compute a percentile from a sketch); calls
    /// must be idempotent so the final intermediate result is unaffected.
    ///
    /// No default impl on purpose: every collector must decide explicitly whether it
    /// produces a metric value, forwards into children (single-bucket aggs), or rejects
    /// the lookup. A silent `None` default would let a parent term agg's cutoff sort all
    /// buckets to the same key and drop arbitrary winners.
    fn compute_metric_value(
        &self,
        bucket_id: BucketId,
        sub_agg_name: &str,
        sub_agg_property: &str,
        agg_data: &AggregationsSegmentCtx,
    ) -> Option<f64>;
}

#[derive(Default)]
/// The GenericSegmentAggregationResultsCollector is the generic version of the collector, which
/// can handle arbitrary complexity of  sub-aggregations. Ideally we never have to pick this one
/// and can provide specialized versions instead, that remove some of its overhead.
pub(crate) struct GenericSegmentAggregationResultsCollector {
    pub(crate) aggs: Vec<Box<dyn SegmentAggregationCollector>>,
}

impl Debug for GenericSegmentAggregationResultsCollector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SegmentAggregationResultsCollector")
            .field("aggs", &self.aggs)
            .finish()
    }
}

impl SegmentAggregationCollector for GenericSegmentAggregationResultsCollector {
    fn add_intermediate_aggregation_result(
        &mut self,
        agg_data: &AggregationsSegmentCtx,
        results: &mut IntermediateAggregationResults,
        parent_bucket_id: BucketId,
    ) -> crate::Result<()> {
        for agg in &mut self.aggs {
            agg.add_intermediate_aggregation_result(agg_data, results, parent_bucket_id)?;
        }

        Ok(())
    }

    fn collect(
        &mut self,
        parent_bucket_id: BucketId,
        docs: SortedSetU32Ref<'_>,
        agg_data: &mut AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        for collector in &mut self.aggs {
            collector.collect(parent_bucket_id, docs, agg_data)?;
        }
        Ok(())
    }

    fn flush(&mut self, agg_data: &mut AggregationsSegmentCtx) -> crate::Result<()> {
        for collector in &mut self.aggs {
            collector.flush(agg_data)?;
        }
        Ok(())
    }

    fn prepare_max_bucket(
        &mut self,
        max_bucket: BucketId,
        agg_data: &AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        for collector in &mut self.aggs {
            collector.prepare_max_bucket(max_bucket, agg_data)?;
        }
        Ok(())
    }

    fn compute_metric_value(
        &self,
        bucket_id: BucketId,
        sub_agg_name: &str,
        sub_agg_property: &str,
        agg_data: &AggregationsSegmentCtx,
    ) -> Option<f64> {
        for agg in &self.aggs {
            if let Some(value) =
                agg.compute_metric_value(bucket_id, sub_agg_name, sub_agg_property, agg_data)
            {
                return Some(value);
            }
        }
        None
    }
}
