//! Flattened collector for the very common shape `terms` (low cardinality) × a single
//! `histogram`/`date_histogram` sub-aggregation with nothing nested below it.
//!
//! See [`FlattenedTermHistogramCollector`] for the approach and
//! [`plan_flattened_collector`] for the conditions under which it is used.

use std::fmt::Debug;
use std::sync::Arc;

use columnar::{Cardinality, ColumnType, ColumnValues};
use common::StrictlySortedU32Slice;

use super::{
    SegmentTermCollector, TermBucketWithLanes, TermsAggReqData, VecTermBuckets,
    MAX_NUM_BUCKETS_FOR_COUNT_LANES, NUM_LOW_CARD_COUNT_LANES,
};
use crate::aggregation::agg_data::{AggNode, AggNodeData, AggregationsSegmentCtx};
use crate::aggregation::bucket::{
    get_bucket_pos_f64, histogram_dense_range, DenseRange, HistogramAggReqData,
    SegmentHistogramCollector,
};
use crate::aggregation::buffered_sub_aggs::LowCardSubAggBuffer;
use crate::aggregation::intermediate_agg_result::{
    IntermediateAggregationResult, IntermediateAggregationResults,
};
use crate::aggregation::segment_agg_result::{BucketIdProvider, SegmentAggregationCollector};
use crate::aggregation::value_source::{load_full_column_values, ClearOnBorrow};
use crate::aggregation::{convert_to_f64, f64_from_fastfield_u64, BucketId, ValueSource};

/// Maximum number of physical counters in the flattened flat grid. Above this the grid would be too
/// large/cache-unfriendly, so we fall back to the general buffered path. Count lanes are included
/// in this limit: `num_terms × num_time_buckets × LANES` may not exceed it.
///
/// Since we are only at the top-level, this won't be multiplied by any parent buckets.
const MAX_FLATTENED_GRID_COUNTERS: usize = 16_384;

/// Scalar storage for grids whose term cardinality is too high for count lanes to pay off.
const SINGLE_COUNT_LANE: usize = 1;

/// Fixed linear-scan sizes over encoded `u64` bucket starts. The collector picks the smallest
/// specialization that fits; larger histograms use floating-point bucket computation.
const NUM_SMALL_LINEAR_BUCKETS: usize = 4;
const NUM_LARGE_LINEAR_BUCKETS: usize = 8;

trait BucketResolver: 'static {
    /// Number of logical histogram buckets produced by this resolver.
    fn num_buckets(&self) -> usize;

    /// Resolves and counts one bucket per term when every histogram value is in bounds. Keeping the
    /// loop inside the resolver lets each implementation compile to its simplest block traversal.
    ///
    /// `term_ids[i]` is the term of `docs[i]`. The resolver fetches the histogram values it needs.
    fn collect_block<const LANES: usize>(
        &mut self,
        docs: StrictlySortedU32Slice<'_>,
        term_ids: &[u64],
        counts: &mut [[u32; LANES]],
    );

    /// Like `collect_block`, with hard bounds, while preserving each term's total document count.
    fn collect_block_with_bounds<const LANES: usize>(
        &mut self,
        docs: StrictlySortedU32Slice<'_>,
        term_ids: &[u64],
        counts: &mut [[u32; LANES]],
        term_counts: &mut [[u32; LANES]],
    );
}

#[inline]
fn increment_grid_count<const LANES: usize>(
    counts: &mut [[u32; LANES]],
    term_id: u64,
    bucket: usize,
    num_time_buckets: usize,
    count_lane: usize,
) {
    debug_assert!(
        bucket < num_time_buckets,
        "histogram bucket outside dense range"
    );
    counts[term_id as usize * num_time_buckets + bucket][count_lane] += 1;
}

/// Resolver for a histogram whose entire value range maps to one bucket. It deliberately owns no
/// value buffer: collecting this shape does not read or decode the histogram column at all.
#[derive(Default)]
struct SingleBucketResolver {
    next_count_lane: usize,
}

impl BucketResolver for SingleBucketResolver {
    #[inline]
    fn num_buckets(&self) -> usize {
        1
    }

    #[inline]
    fn collect_block<const LANES: usize>(
        &mut self,
        _docs: StrictlySortedU32Slice<'_>,
        term_ids: &[u64],
        counts: &mut [[u32; LANES]],
    ) {
        for &term_id in term_ids {
            self.next_count_lane = (self.next_count_lane + 1) % LANES;
            increment_grid_count(counts, term_id, 0, 1, self.next_count_lane);
        }
    }

    fn collect_block_with_bounds<const LANES: usize>(
        &mut self,
        _docs: StrictlySortedU32Slice<'_>,
        _term_ids: &[u64],
        _counts: &mut [[u32; LANES]],
        _term_counts: &mut [[u32; LANES]],
    ) {
        unreachable!("SingleBucketResolver is only constructed without hard bounds");
    }
}

/// The general resolver. It preserves the existing field conversion and floating-point bucket
/// calculation for histograms that do not use a specialized resolver.
struct ComputedBucketResolver {
    /// Buffer for the histogram values of a block.
    hist_values: ClearOnBorrow<u64>,
    next_count_lane: usize,
    column_values: Arc<dyn ColumnValues>,
    field_type: ColumnType,
    interval: f64,
    offset: f64,
    base_pos: i64,
    num_buckets: usize,
    bounds: crate::aggregation::bucket::HistogramBounds,
}

impl ComputedBucketResolver {
    fn new(
        hist_req_data: &HistogramAggReqData,
        hist_values: Arc<dyn ColumnValues>,
        base_pos: i64,
        num_buckets: usize,
    ) -> Self {
        Self {
            hist_values: ClearOnBorrow::default(),
            next_count_lane: 0,
            column_values: hist_values,
            field_type: hist_req_data.accessor.column_type(),
            interval: hist_req_data.req.interval,
            offset: hist_req_data.offset,
            base_pos,
            num_buckets,
            bounds: hist_req_data.bounds,
        }
    }
}

impl BucketResolver for ComputedBucketResolver {
    #[inline]
    fn num_buckets(&self) -> usize {
        self.num_buckets
    }

    #[inline]
    fn collect_block<const LANES: usize>(
        &mut self,
        docs: StrictlySortedU32Slice<'_>,
        term_ids: &[u64],
        counts: &mut [[u32; LANES]],
    ) {
        match self.field_type {
            ColumnType::U64 | ColumnType::Bool => {
                self.collect_block_typed::<LANES, { ColumnType::U64 as u8 }>(docs, term_ids, counts)
            }
            ColumnType::I64 | ColumnType::DateTime => {
                self.collect_block_typed::<LANES, { ColumnType::I64 as u8 }>(docs, term_ids, counts)
            }
            ColumnType::F64 => {
                self.collect_block_typed::<LANES, { ColumnType::F64 as u8 }>(docs, term_ids, counts)
            }
            _ => panic!("unexpected type {:?}", self.field_type),
        }
    }

    #[inline]
    fn collect_block_with_bounds<const LANES: usize>(
        &mut self,
        docs: StrictlySortedU32Slice<'_>,
        term_ids: &[u64],
        counts: &mut [[u32; LANES]],
        term_counts: &mut [[u32; LANES]],
    ) {
        match self.field_type {
            ColumnType::U64 | ColumnType::Bool => self
                .collect_block_with_bounds_typed::<LANES, { ColumnType::U64 as u8 }>(
                    docs,
                    term_ids,
                    counts,
                    term_counts,
                ),
            ColumnType::I64 | ColumnType::DateTime => self
                .collect_block_with_bounds_typed::<LANES, { ColumnType::I64 as u8 }>(
                    docs,
                    term_ids,
                    counts,
                    term_counts,
                ),
            ColumnType::F64 => self
                .collect_block_with_bounds_typed::<LANES, { ColumnType::F64 as u8 }>(
                    docs,
                    term_ids,
                    counts,
                    term_counts,
                ),
            _ => panic!("unexpected type {:?}", self.field_type),
        }
    }
}

/// The counting loops. They are generic over the column type, so that the type is checked once per
/// block and not once per value.
///
/// `COLUMN_TYPE_ID` must match `self.field_type`. `Bool` shares the conversion of `U64`, and
/// `DateTime` the one of `I64`.
impl ComputedBucketResolver {
    #[inline]
    fn collect_block_typed<const LANES: usize, const COLUMN_TYPE_ID: u8>(
        &mut self,
        docs: StrictlySortedU32Slice<'_>,
        term_ids: &[u64],
        counts: &mut [[u32; LANES]],
    ) {
        let interval = self.interval;
        let offset = self.offset;
        let base_pos = self.base_pos;
        let num_buckets = self.num_buckets;
        let mut next_count_lane = self.next_count_lane;
        let hist_values: &[u64] =
            load_full_column_values(docs, &*self.column_values, &mut self.hist_values);
        for (&term_id, &hist_raw) in term_ids.iter().zip(hist_values) {
            let val = convert_to_f64::<COLUMN_TYPE_ID>(hist_raw);
            let bucket = (get_bucket_pos_f64(val, interval, offset) as i64 - base_pos) as usize;
            increment_grid_count(counts, term_id, bucket, num_buckets, next_count_lane);
            next_count_lane = (next_count_lane + 1) % LANES;
        }
        self.next_count_lane = next_count_lane;
    }

    #[inline]
    fn collect_block_with_bounds_typed<const LANES: usize, const COLUMN_TYPE_ID: u8>(
        &mut self,
        docs: StrictlySortedU32Slice<'_>,
        term_ids: &[u64],
        counts: &mut [[u32; LANES]],
        term_counts: &mut [[u32; LANES]],
    ) {
        let interval = self.interval;
        let offset = self.offset;
        let base_pos = self.base_pos;
        let num_buckets = self.num_buckets;
        let bounds = self.bounds;
        let mut next_count_lane = self.next_count_lane;
        let hist_values: &[u64] =
            load_full_column_values(docs, &*self.column_values, &mut self.hist_values);
        for (&term_id, &hist_raw) in term_ids.iter().zip(hist_values) {
            let val = convert_to_f64::<COLUMN_TYPE_ID>(hist_raw);
            if bounds.contains(val) {
                let bucket = (get_bucket_pos_f64(val, interval, offset) as i64 - base_pos) as usize;
                increment_grid_count(counts, term_id, bucket, num_buckets, next_count_lane);
            } else {
                term_counts[term_id as usize][next_count_lane] += 1;
            }
            next_count_lane = (next_count_lane + 1) % LANES;
        }
        self.next_count_lane = next_count_lane;
    }
}

/// Resolver for a small histogram grid. Bucket starts are precomputed in monotonic fast-field
/// `u64` space, then scanned linearly. `NUM_BUCKETS` is fixed so the optimizer can unroll the scan.
struct LinearBucketResolver<const NUM_BUCKETS: usize> {
    /// Buffer for the histogram values of a block.
    hist_values: ClearOnBorrow<u64>,
    next_count_lane: usize,
    column_values: Arc<dyn ColumnValues>,
    boundaries: [u64; NUM_BUCKETS],
    num_buckets: usize,
}

impl<const NUM_BUCKETS: usize> LinearBucketResolver<NUM_BUCKETS> {
    /// Returns `None` only when no padding sentinel exists (see below), in which case the caller
    /// falls back to [`ComputedBucketResolver`].
    fn new(
        hist_req_data: &HistogramAggReqData,
        column_values: Arc<dyn ColumnValues>,
        base_pos: i64,
        num_time_buckets: usize,
    ) -> Option<Self> {
        assert!(num_time_buckets > 1 && num_time_buckets <= NUM_BUCKETS);
        let max_encoded_value = column_values.max_value();
        // Padding must compare false for every column value. There is no such `u64` sentinel when
        // the column contains `u64::MAX`, so that edge case uses the computed resolver instead.
        let padding = max_encoded_value.checked_add(1)?;
        let mut boundaries = [padding; NUM_BUCKETS];
        let mut bucket_start = column_values.min_value();
        for bucket in 1..num_time_buckets {
            bucket_start = first_encoded_value_for_bucket(
                bucket_start,
                max_encoded_value,
                bucket,
                hist_req_data,
                base_pos,
            );
            boundaries[bucket - 1] = bucket_start;
        }
        Some(Self {
            hist_values: ClearOnBorrow::default(),
            next_count_lane: 0,
            column_values,
            boundaries,
            num_buckets: num_time_buckets,
        })
    }

    #[inline]
    fn resolve(boundaries: &[u64; NUM_BUCKETS], hist_raw: u64) -> usize {
        let mut bucket = 0;
        for &boundary in boundaries {
            bucket += (hist_raw >= boundary) as usize;
        }
        bucket
    }
}

impl<const NUM_BUCKETS: usize> BucketResolver for LinearBucketResolver<NUM_BUCKETS> {
    #[inline]
    fn num_buckets(&self) -> usize {
        self.num_buckets
    }

    #[inline]
    fn collect_block<const LANES: usize>(
        &mut self,
        docs: StrictlySortedU32Slice<'_>,
        term_ids: &[u64],
        counts: &mut [[u32; LANES]],
    ) {
        let num_buckets = self.num_buckets;
        let boundaries = &self.boundaries;
        let hist_values: &[u64] =
            load_full_column_values(docs, &*self.column_values, &mut self.hist_values);
        for (&term_id, &hist_raw) in term_ids.iter().zip(hist_values) {
            let bucket = Self::resolve(boundaries, hist_raw);
            self.next_count_lane = (self.next_count_lane + 1) % LANES;
            increment_grid_count(counts, term_id, bucket, num_buckets, self.next_count_lane);
        }
    }

    fn collect_block_with_bounds<const LANES: usize>(
        &mut self,
        _docs: StrictlySortedU32Slice<'_>,
        _term_ids: &[u64],
        _counts: &mut [[u32; LANES]],
        _term_counts: &mut [[u32; LANES]],
    ) {
        panic!(
            "LinearBucketResolver does not support hard bounds and should not be constructed with \
             them"
        );
    }
}

/// Finds the first monotonic fast-field value assigned to `target_bucket` or a later bucket. Doing
/// this binary search once during construction preserves the existing floating-point edge behavior
/// without paying for conversion/division during collection.
fn first_encoded_value_for_bucket(
    mut encoded_lower_bound: u64,
    mut encoded_upper_bound: u64,
    target_bucket: usize,
    hist_req_data: &HistogramAggReqData,
    base_pos: i64,
) -> u64 {
    let field_type = hist_req_data.accessor.column_type();
    while encoded_lower_bound < encoded_upper_bound {
        let encoded_midpoint =
            encoded_lower_bound + (encoded_upper_bound - encoded_lower_bound) / 2;
        let val = f64_from_fastfield_u64(encoded_midpoint, field_type);
        let bucket = (get_bucket_pos_f64(val, hist_req_data.req.interval, hist_req_data.offset)
            as i64
            - base_pos) as usize;
        if bucket < target_bucket {
            encoded_lower_bound = encoded_midpoint + 1;
        } else {
            encoded_upper_bound = encoded_midpoint;
        }
    }
    encoded_lower_bound
}

/// Flattened collector for `terms` (low cardinality) × a single `histogram`/`date_histogram` leaf
/// with nothing nested below it, when the resulting counter grid is small (see
/// [`MAX_FLATTENED_GRID_COUNTERS`]).
///
/// It keeps a flat, fully dense 2D counter grid
/// (`counts[term * num_time_buckets + bucket][lane]`) and a per-term total. Cycling writes through
/// independent lanes avoids a serial read/modify/write dependency when consecutive documents hit
/// the same cell. A single pass reads both the term and histogram columns in document order and
/// bumps the counters directly — no doc-id buffering, no per-term scattered re-fetch, no dynamic
/// dispatch on flush, no per-bucket key/id storage during collection (keys are derived from the
/// index at the end).
///
/// At result time the flat grid is expanded back into the regular term map + histogram storage and
/// handed to the shared intermediate-result builders, so cross-segment merging is identical to the
/// general path.
struct FlattenedTermHistogramCollector<R: BucketResolver, const LANES: usize> {
    /// Per-term count of docs *outside* `hard_bounds` (still in `doc_count`, but in no bucket).
    /// Per-term total = this + the term's `counts` row-sum; left empty when there are no hard
    /// bounds (every doc is in-bounds, so there's no remainder to track).
    term_counts: Vec<[u32; LANES]>,
    /// Flattened `[num_terms * num_time_buckets]` histogram counters, each split into independent
    /// count lanes.
    ///
    /// Each term id gets its own contiguous slice of `num_time_buckets` histogram counters. When
    /// we count all docs (#nofilter), we can derive the per-term total as the sum over that term's
    /// slice.
    counts: Vec<[u32; LANES]>,
    /// `bucket_pos` mapped to time-bucket index 0.
    base_pos: i64,
    terms_req_data: TermsAggReqData,
    /// The terms full column's values
    terms_values: Arc<dyn ColumnValues>,
    /// Histogram collector without any bucket. It is only used to produce the histogram
    /// intermediate results, once filled from `counts`.
    intermediate_result_histogram_collector: SegmentHistogramCollector<(), false>,
    /// Buffer for the term ids of a block. The bucket resolver owns the buffer for the histogram
    /// values when it needs one; the single-bucket resolver deliberately does not.
    term_ids: ClearOnBorrow<u64>,
    bucket_resolver: R,
    /// No hard bounds, so every doc is in-bounds.
    all_docs_in_bounds: bool,
}

impl<R: BucketResolver, const LANES: usize> Debug for FlattenedTermHistogramCollector<R, LANES> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("FlattenedTermHistogramCollector")
            .field("base_pos", &self.base_pos)
            .field("all_docs_in_bounds", &self.all_docs_in_bounds)
            .finish_non_exhaustive()
    }
}

impl<R: BucketResolver, const LANES: usize> SegmentAggregationCollector
    for FlattenedTermHistogramCollector<R, LANES>
{
    fn add_intermediate_aggregation_result(
        &mut self,
        agg_data: &AggregationsSegmentCtx,
        results: &mut IntermediateAggregationResults,
        parent_bucket_id: BucketId,
    ) -> crate::Result<()> {
        debug_assert_eq!(
            parent_bucket_id, 0,
            "flattened term-histogram collector is top-level only"
        );
        // Expand the flat grid back into the regular structures and reuse the shared builders, so
        // ordering/cut-off/dict handling and cross-segment merging match the general path exactly.
        let mut bucket_id_provider = BucketIdProvider::default();
        // Per-term total = histogram row-sum (in-bounds) + `term_counts` (out-of-bounds remainder,
        // empty when there are no hard bounds).
        let num_time_buckets = self.bucket_resolver.num_buckets();
        // Single count lane: the per-term total is precomputed here, so no lane cycling is needed.
        let term_buckets = VecTermBuckets {
            buckets: self
                .counts
                .chunks_exact(num_time_buckets)
                .enumerate()
                .map(|(term_id, row)| {
                    let in_bounds: u32 = row.iter().flat_map(|lanes| lanes.iter()).sum();
                    let out_of_bounds = self
                        .term_counts
                        .get(term_id)
                        .map(|lanes| lanes.iter().sum())
                        .unwrap_or(0);
                    TermBucketWithLanes {
                        count_lanes: [in_bounds + out_of_bounds],
                        bucket_id: bucket_id_provider.next_bucket_id(),
                    }
                })
                .collect(),
            next_count_lane: 0,
        };
        self.intermediate_result_histogram_collector
            .fill_from_dense_rows(self.base_pos, num_time_buckets, &self.counts);
        let name = self.terms_req_data.name.clone();
        let bucket = SegmentTermCollector::<VecTermBuckets<BucketId>, LowCardSubAggBuffer>::into_intermediate_bucket_result(
            &self.terms_req_data,
            Some(&mut self.intermediate_result_histogram_collector as &mut dyn SegmentAggregationCollector),
            term_buckets,
            agg_data,
        )?;
        results.push(name, IntermediateAggregationResult::Bucket(bucket))?;
        Ok(())
    }

    #[inline]
    fn collect(
        &mut self,
        parent_bucket_id: BucketId,
        docs: StrictlySortedU32Slice<'_>,
        _agg_data: &mut AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        debug_assert_eq!(
            parent_bucket_id, 0,
            "flattened term-histogram collector is top-level only"
        );

        // The term column is always needed. The resolver fetches the histogram column only when
        // bucket selection depends on its values; `SingleBucketResolver` does not fetch it.
        let term_ids: &[u64] =
            load_full_column_values(docs, &*self.terms_values, &mut self.term_ids);

        // Keep separate bounded and unbounded entry points so the common path has no bounds branch,
        // while the computed resolver can retain a direct hard-bounds loop without materializing an
        // iterator of `Option<usize>`.
        if self.all_docs_in_bounds {
            self.bucket_resolver
                .collect_block::<LANES>(docs, term_ids, &mut self.counts);
        } else {
            self.bucket_resolver.collect_block_with_bounds::<LANES>(
                docs,
                term_ids,
                &mut self.counts,
                &mut self.term_counts,
            );
        }
        Ok(())
    }

    fn flush(&mut self, _agg_data: &mut AggregationsSegmentCtx) -> crate::Result<()> {
        // Nothing is buffered: `collect` writes the flat grid directly.
        Ok(())
    }

    fn prepare_max_bucket(
        &mut self,
        _max_bucket: BucketId,
        _agg_data: &AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        // Top-level: the flat grid is allocated up front.
        Ok(())
    }

    fn compute_metric_value(
        &self,
        _bucket_id: BucketId,
        _sub_agg_name: &str,
        _sub_agg_property: &str,
        _agg_data: &AggregationsSegmentCtx,
    ) -> Option<f64> {
        None
    }
}

/// The resolved inputs of the flattened terms×histogram collector, computed by
/// [`plan_flattened_collector`].
pub(super) struct TermHistogramFlattenedPlanInputs {
    terms_values: Arc<dyn ColumnValues>,
    hist_values: Arc<dyn ColumnValues>,
    num_terms: usize,
    range: DenseRange,
    use_count_lanes: bool,
}

/// Checks whether the flattened terms×histogram collector can be used for a single top-level
/// parent. Returns `None` to fall back to the general buffered terms path.
///
/// This only inspects the request data: the decision is taken before the terms and histogram
/// request data are moved into a collector.
///
/// Eligibility: top-level, low-cardinality terms over a full column with no missing/include-exclude
/// handling; a single `histogram`/`date_histogram` leaf (no nesting below it) over a full column;
/// and a physical counter grid no larger than [`MAX_FLATTENED_GRID_COUNTERS`].
pub(super) fn plan_flattened_collector(
    terms_req_data: &TermsAggReqData,
    children: &[AggNode],
    col_max_val: u64,
    is_top_level: bool,
) -> Option<TermHistogramFlattenedPlanInputs> {
    // Both columns must be full (one value per doc) so their values align positionally with `docs`
    // and we can zip them. Requiring full columns also makes the terms agg's `missing` config a
    // no-op (every doc has a value), so we needn't check for it.
    //
    // We don't cap the term cardinality here: the flat grid is bounded by the total physical
    // counter count (`num_terms * num_time_buckets * LANES <= MAX_FLATTENED_GRID_COUNTERS`) checked
    // below, which subsumes it.
    //
    // We only allow this at the top-level, since we don't know how many buckets are created. We
    // are less likely to get enough docs for the preallocation to be worth and there's a risk of
    // using too much memory. We could check the maximum theoretical buckets up-front and pass
    // them down.
    if !is_top_level
        // TODO: We can easily support this
        || terms_req_data.allowed_term_ids.is_some()
    {
        return None;
    }

    // This also includes DateHistogram.
    let [AggNode {
        data: AggNodeData::Histogram(hist_req_data),
        children: hist_children,
    }] = children
    else {
        return None;
    };
    if !hist_children.is_empty() {
        return None;
    }

    // Check fullness once, here, and hand the bare values array downstream.
    let terms_values = try_get_column_full_values(&*terms_req_data.accessor)?;
    // The flat counters are `u32`, bumped once per value, so no count can exceed the
    // column's value count. (Essentially always true here: the column is full, so its
    // value count equals the doc count, and `DocId` is `u32`.)
    if terms_values.num_vals() == u32::MAX {
        return None;
    }
    // Get the dense bucket range of the (already normalized) histogram request; only take the
    // flattened path when the physical counter grid is small enough. Very small logical grids use
    // multiple counters per cell; larger grids retain scalar cells to avoid paying for lanes when
    // writes are already spread across many locations.
    let range = histogram_dense_range(hist_req_data)?;
    let hist_values = try_get_column_full_values(&*hist_req_data.accessor)?;

    let num_terms = col_max_val.saturating_add(1) as usize;
    let num_grid_cells = num_terms.saturating_mul(range.len);
    let use_count_lanes = num_grid_cells <= MAX_NUM_BUCKETS_FOR_COUNT_LANES;
    let num_count_lanes = if use_count_lanes {
        NUM_LOW_CARD_COUNT_LANES
    } else {
        SINGLE_COUNT_LANE
    };
    if num_grid_cells.saturating_mul(num_count_lanes) > MAX_FLATTENED_GRID_COUNTERS {
        return None;
    }
    Some(TermHistogramFlattenedPlanInputs {
        terms_values,
        hist_values,
        num_terms,
        range,
        use_count_lanes,
    })
}

/// Builds the flattened terms×histogram collector, consuming the terms request data and its single
/// histogram child.
///
/// Hidden contract: `plan` must have been returned by [`plan_flattened_collector`] for these
/// `terms_req_data` and `children`.
pub(super) fn build_flattened_collector_from_plan(
    agg_data: &mut AggregationsSegmentCtx,
    plan: TermHistogramFlattenedPlanInputs,
    terms_req_data: TermsAggReqData,
    mut children: Vec<AggNode>,
) -> crate::Result<Box<dyn SegmentAggregationCollector>> {
    // The histogram child is consumed here rather than by `build_segment_agg_collectors`, so its
    // request data has to be charged here.
    let children_memory_consumption: usize =
        children.iter().map(AggNode::get_memory_consumption).sum();
    agg_data
        .context
        .limits
        .add_memory_consumed(children_memory_consumption as u64)?;
    let Some(AggNode {
        data: AggNodeData::Histogram(hist_req_data),
        ..
    }) = children.pop()
    else {
        return Err(crate::TantivyError::InternalError(
            "the flattened terms×histogram collector requires a single histogram child".to_string(),
        ));
    };
    let TermHistogramFlattenedPlanInputs {
        terms_values,
        hist_values,
        num_terms,
        range,
        use_count_lanes,
    } = plan;
    if use_count_lanes {
        build_flattened_collector::<NUM_LOW_CARD_COUNT_LANES>(
            agg_data,
            terms_req_data,
            hist_req_data,
            terms_values,
            hist_values,
            num_terms,
            range,
        )
    } else {
        build_flattened_collector::<SINGLE_COUNT_LANE>(
            agg_data,
            terms_req_data,
            hist_req_data,
            terms_values,
            hist_values,
            num_terms,
            range,
        )
    }
}

fn try_get_column_full_values(value_source: &dyn ValueSource) -> Option<Arc<dyn ColumnValues>> {
    let column = value_source.as_physical_column()?;
    if column.get_cardinality() == Cardinality::Full {
        Some(column.values.clone())
    } else {
        None
    }
}

fn build_flattened_collector<const LANES: usize>(
    agg_data: &mut AggregationsSegmentCtx,
    terms_req_data: TermsAggReqData,
    hist_req_data: HistogramAggReqData,
    terms_values: Arc<dyn ColumnValues>,
    hist_values: Arc<dyn ColumnValues>,
    num_terms: usize,
    range: DenseRange,
) -> crate::Result<Box<dyn SegmentAggregationCollector>> {
    let num_time_buckets = range.len;
    let base_pos = range.base_pos;
    const { assert!(LANES > 0, "a flattened grid needs at least one count lane") };

    let all_docs_in_bounds =
        hist_req_data.bounds.min == f64::MIN && hist_req_data.bounds.max == f64::MAX;
    if all_docs_in_bounds && num_time_buckets == 1 {
        let resolver = SingleBucketResolver::default();
        return build_flattened_collector_with_resolver::<SingleBucketResolver, LANES>(
            agg_data,
            terms_req_data,
            terms_values,
            hist_req_data,
            num_terms,
            base_pos,
            resolver,
        );
    }
    if all_docs_in_bounds && num_time_buckets <= NUM_SMALL_LINEAR_BUCKETS {
        if let Some(resolver) = LinearBucketResolver::<NUM_SMALL_LINEAR_BUCKETS>::new(
            &hist_req_data,
            hist_values.clone(),
            base_pos,
            num_time_buckets,
        ) {
            return build_flattened_collector_with_resolver::<_, LANES>(
                agg_data,
                terms_req_data,
                terms_values,
                hist_req_data,
                num_terms,
                base_pos,
                resolver,
            );
        }
    } else if all_docs_in_bounds && num_time_buckets <= NUM_LARGE_LINEAR_BUCKETS {
        if let Some(resolver) = LinearBucketResolver::<NUM_LARGE_LINEAR_BUCKETS>::new(
            &hist_req_data,
            hist_values.clone(),
            base_pos,
            num_time_buckets,
        ) {
            return build_flattened_collector_with_resolver::<_, LANES>(
                agg_data,
                terms_req_data,
                terms_values,
                hist_req_data,
                num_terms,
                base_pos,
                resolver,
            );
        }
    }

    let resolver = ComputedBucketResolver::new(
        &hist_req_data,
        hist_values.clone(),
        base_pos,
        num_time_buckets,
    );
    build_flattened_collector_with_resolver::<_, LANES>(
        agg_data,
        terms_req_data,
        terms_values,
        hist_req_data,
        num_terms,
        base_pos,
        resolver,
    )
}

fn build_flattened_collector_with_resolver<R: BucketResolver, const LANES: usize>(
    agg_data: &mut AggregationsSegmentCtx,
    terms_req_data: TermsAggReqData,
    terms_values: Arc<dyn ColumnValues<u64>>,
    hist_req_data: HistogramAggReqData,
    num_terms: usize,
    base_pos: i64,
    bucket_resolver: R,
) -> crate::Result<Box<dyn SegmentAggregationCollector>> {
    let num_time_buckets = bucket_resolver.num_buckets();
    // No hard bounds means every doc is in-bounds, letting `collect` use its branch-free loop and
    // leaving `term_counts` (the out-of-bounds remainder) unused.
    let all_docs_in_bounds =
        hist_req_data.bounds.min == f64::MIN && hist_req_data.bounds.max == f64::MAX;
    let counts = vec![[0u32; LANES]; num_terms * num_time_buckets];
    let term_counts = if all_docs_in_bounds {
        Vec::new()
    } else {
        vec![[0u32; LANES]; num_terms]
    };
    // Charge both grids, including replicated lanes, to the aggregation memory limit.
    let memory_consumption =
        std::mem::size_of_val(counts.as_slice()) + std::mem::size_of_val(term_counts.as_slice());
    agg_data
        .context
        .limits
        .add_memory_consumed(memory_consumption as u64)?;

    Ok(Box::new(FlattenedTermHistogramCollector::<R, LANES> {
        term_counts,
        counts,
        base_pos,
        terms_req_data,
        terms_values,
        intermediate_result_histogram_collector: SegmentHistogramCollector::from_dense_rows(
            hist_req_data,
        ),
        term_ids: ClearOnBorrow::default(),
        bucket_resolver,
        all_docs_in_bounds,
    }))
}

#[cfg(test)]
mod tests {
    use crate::aggregation::agg_req::Aggregations;
    use crate::aggregation::tests::{
        exec_request, exec_request_with_query_and_memory_limit,
        get_test_index_from_values_and_terms,
    };
    use crate::aggregation::AggregationLimitsGuard;

    /// Hand-computed correctness check for the flattened terms×histogram fast path
    /// ([`super::FlattenedTermHistogramCollector`]): low-cardinality terms × a histogram leaf over
    /// full columns, exercised single- and multi-segment.
    #[test]
    fn flattened_term_histogram_test() -> crate::Result<()> {
        flattened_term_histogram_with_opt(false)?;
        flattened_term_histogram_with_opt(true)?;
        Ok(())
    }

    fn flattened_term_histogram_with_opt(merge_segments: bool) -> crate::Result<()> {
        // 300 docs: term = {a, b, c} by i % 3, histogram value = i % 20 (interval 1 => buckets
        // 0..19). gcd(3, 20) = 1, so every (term, bucket) pair occurs exactly 300 / 60 = 5 times.
        let docs: Vec<(f64, String)> = (0..300u64)
            .map(|i| {
                (
                    (i % 20) as f64,
                    ["a", "b", "c"][(i % 3) as usize].to_string(),
                )
            })
            .collect();
        // Two segments, to also exercise cross-segment merging of the flattened per-term
        // histograms.
        let segments = vec![docs[..150].to_vec(), docs[150..].to_vec()];
        let index = get_test_index_from_values_and_terms(merge_segments, &segments)?;

        let agg_req: Aggregations = serde_json::from_value(serde_json::json!({
            "by_term": {
                "terms": { "field": "string_id", "order": { "_key": "asc" } },
                "aggs": {
                    "histo": { "histogram": { "field": "score_f64", "interval": 1.0 } }
                }
            }
        }))
        .unwrap();

        let res = exec_request(agg_req, &index)?;

        for (term_idx, term) in ["a", "b", "c"].iter().enumerate() {
            assert_eq!(res["by_term"]["buckets"][term_idx]["key"], *term);
            assert_eq!(res["by_term"]["buckets"][term_idx]["doc_count"], 100);
            let histo = &res["by_term"]["buckets"][term_idx]["histo"]["buckets"];
            for b in 0..20usize {
                assert_eq!(histo[b]["key"], b as f64, "term {term} bucket {b}");
                assert_eq!(histo[b]["doc_count"], 5, "term {term} bucket {b}");
            }
            assert_eq!(histo[20], serde_json::Value::Null);
        }
        assert_eq!(res["by_term"]["buckets"][3], serde_json::Value::Null);

        Ok(())
    }

    /// A histogram whose values all map to one bucket uses the resolver that counts terms without
    /// reading the histogram column.
    #[test]
    fn flattened_term_histogram_single_bucket_resolver() -> crate::Result<()> {
        // The ten distinct values all map to bucket 0 at interval 10. With three terms coprime to
        // the value count, each term occurs 30 times across the 90 documents.
        let docs: Vec<(f64, String)> = (0..90usize)
            .map(|i| ((i % 10) as f64, ["a", "b", "c"][i % 3].to_string()))
            .collect();
        let index = get_test_index_from_values_and_terms(true, &[docs])?;
        let agg_req: Aggregations = serde_json::from_value(serde_json::json!({
            "by_term": {
                "terms": { "field": "string_id", "order": { "_key": "asc" } },
                "aggs": {
                    "histo": { "histogram": { "field": "score_f64", "interval": 10.0 } }
                }
            }
        }))
        .unwrap();

        let res = exec_request(agg_req, &index)?;
        for (term_idx, term) in ["a", "b", "c"].iter().enumerate() {
            let term_bucket = &res["by_term"]["buckets"][term_idx];
            assert_eq!(term_bucket["key"], *term);
            assert_eq!(term_bucket["doc_count"], 30);
            let histo = &term_bucket["histo"]["buckets"];
            assert_eq!(histo[0]["key"], 0.0);
            assert_eq!(histo[0]["doc_count"], 30);
            assert_eq!(histo[1], serde_json::Value::Null);
        }

        Ok(())
    }

    /// Four and eight histogram buckets take their corresponding fixed-size linear resolvers.
    /// Negative values also exercise monotonic `f64` fast-field boundaries on both sides of zero.
    #[test]
    fn flattened_term_histogram_linear_bucket_resolver() -> crate::Result<()> {
        for num_buckets in [4usize, 8] {
            // Three terms are coprime with both bucket counts, so every pair occurs 10 times.
            let docs: Vec<(f64, String)> = (0..3 * num_buckets * 10)
                .map(|i| {
                    (
                        (i % num_buckets) as f64 - (num_buckets / 2) as f64,
                        ["a", "b", "c"][i % 3].to_string(),
                    )
                })
                .collect();
            let index = get_test_index_from_values_and_terms(true, &[docs])?;
            let agg_req: Aggregations = serde_json::from_value(serde_json::json!({
                "by_term": {
                    "terms": { "field": "string_id", "order": { "_key": "asc" } },
                    "aggs": {
                        "histo": { "histogram": { "field": "score_f64", "interval": 1.0 } }
                    }
                }
            }))
            .unwrap();

            let res = exec_request(agg_req, &index)?;
            for (term_idx, term) in ["a", "b", "c"].iter().enumerate() {
                assert_eq!(res["by_term"]["buckets"][term_idx]["key"], *term);
                assert_eq!(
                    res["by_term"]["buckets"][term_idx]["doc_count"],
                    num_buckets * 10
                );
                let histo = &res["by_term"]["buckets"][term_idx]["histo"]["buckets"];
                for bucket in 0..num_buckets {
                    assert_eq!(
                        histo[bucket]["key"],
                        bucket as f64 - (num_buckets / 2) as f64
                    );
                    assert_eq!(histo[bucket]["doc_count"], 10);
                }
            }
        }
        Ok(())
    }

    /// A `missing` config on a *full* term column still takes the flattened path (the string
    /// sentinel is just `col_max + 1`, so the column stays low-cardinality). Since no doc is
    /// missing, the real term buckets must be exactly as without `missing`.
    #[test]
    fn flattened_term_histogram_with_missing_on_full_column() -> crate::Result<()> {
        let docs: Vec<(f64, String)> = (0..300u64)
            .map(|i| {
                (
                    (i % 20) as f64,
                    ["a", "b", "c"][(i % 3) as usize].to_string(),
                )
            })
            .collect();
        let index = get_test_index_from_values_and_terms(true, &[docs])?;

        let agg_req: Aggregations = serde_json::from_value(serde_json::json!({
            "by_term": {
                "terms": { "field": "string_id", "missing": "MISSING", "order": { "_key": "asc" } },
                "aggs": {
                    "histo": { "histogram": { "field": "score_f64", "interval": 1.0 } }
                }
            }
        }))
        .unwrap();

        let res = exec_request(agg_req, &index)?;

        // Column is full, so "MISSING" never applies: a, b, c are unchanged (100 docs, 5 per
        // bucket).
        for (term_idx, term) in ["a", "b", "c"].iter().enumerate() {
            assert_eq!(res["by_term"]["buckets"][term_idx]["key"], *term);
            assert_eq!(res["by_term"]["buckets"][term_idx]["doc_count"], 100);
            let histo = &res["by_term"]["buckets"][term_idx]["histo"]["buckets"];
            for b in 0..20usize {
                assert_eq!(histo[b]["doc_count"], 5, "term {term} bucket {b}");
            }
        }

        Ok(())
    }

    /// Term cardinality is not what gates fusing: the flat grid is bounded by the total cell count
    /// (`num_terms * num_time_buckets`), not the term count, so many terms still fuse.
    #[test]
    fn flattened_term_histogram_many_terms() -> crate::Result<()> {
        let num_terms = 150usize;
        let docs_per_term = 2usize;
        // All docs share histogram value 0 (a single bucket), so the grid is 150 x 1 = 150 cells.
        let docs: Vec<(f64, String)> = (0..num_terms * docs_per_term)
            .map(|i| (0.0, format!("t{:03}", i % num_terms)))
            .collect();
        let index = get_test_index_from_values_and_terms(true, &[docs])?;

        let agg_req: Aggregations = serde_json::from_value(serde_json::json!({
            "by_term": {
                "terms": { "field": "string_id", "size": 1000, "order": { "_key": "asc" } },
                "aggs": {
                    "histo": { "histogram": { "field": "score_f64", "interval": 1.0 } }
                }
            }
        }))
        .unwrap();

        let res = exec_request(agg_req, &index)?;

        let buckets = res["by_term"]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), num_terms);
        for (i, bucket) in buckets.iter().enumerate() {
            assert_eq!(bucket["key"], format!("t{i:03}"));
            assert_eq!(bucket["doc_count"], docs_per_term as u64);
            assert_eq!(bucket["histo"]["buckets"][0]["key"], 0.0);
            assert_eq!(
                bucket["histo"]["buckets"][0]["doc_count"],
                docs_per_term as u64
            );
        }

        Ok(())
    }

    /// `hard_bounds` exercises the non-derived `term_counts` branch: a term's `doc_count` must
    /// count *every* doc with that term, including docs whose histogram value is outside the
    /// bounds (those are excluded from the histogram buckets but still counted for the term). This
    /// is the case where the per-doc `term_counts` increment cannot be replaced by the grid
    /// row-sum.
    #[test]
    fn flattened_term_histogram_with_hard_bounds() -> crate::Result<()> {
        // 300 docs: term = {a, b, c} by i % 3, value = i % 20. Per term: 100 docs, each value in
        // 0..=19 occurring 5 times.
        let docs: Vec<(f64, String)> = (0..300u64)
            .map(|i| {
                (
                    (i % 20) as f64,
                    ["a", "b", "c"][(i % 3) as usize].to_string(),
                )
            })
            .collect();
        let index = get_test_index_from_values_and_terms(true, &[docs])?;

        // hard_bounds [5, 14] (inclusive) keeps only values 5..=14 in the histogram (10 buckets);
        // values 0..=4 and 15..=19 are out of bounds.
        let agg_req: Aggregations = serde_json::from_value(serde_json::json!({
            "by_term": {
                "terms": { "field": "string_id", "order": { "_key": "asc" } },
                "aggs": {
                    "histo": {
                        "histogram": {
                            "field": "score_f64",
                            "interval": 1.0,
                            "hard_bounds": { "min": 5.0, "max": 14.0 }
                        }
                    }
                }
            }
        }))
        .unwrap();

        let res = exec_request(agg_req, &index)?;

        for (term_idx, term) in ["a", "b", "c"].iter().enumerate() {
            assert_eq!(res["by_term"]["buckets"][term_idx]["key"], *term);
            // doc_count includes the 50 per-term docs whose value is outside [5, 14].
            assert_eq!(res["by_term"]["buckets"][term_idx]["doc_count"], 100);
            let histo = &res["by_term"]["buckets"][term_idx]["histo"]["buckets"];
            for b in 0..10usize {
                let key = 5 + b;
                assert_eq!(histo[b]["key"], key as f64, "term {term} bucket key {key}");
                assert_eq!(histo[b]["doc_count"], 5, "term {term} bucket {key}");
            }
            // Only the 10 in-bounds buckets exist.
            assert_eq!(histo[10], serde_json::Value::Null);
        }

        Ok(())
    }

    /// Non-binding `hard_bounds` (wider than the data, with mid-interval edges) must still produce
    /// exact results via the derive-from-grid path: since no doc is out of bounds, normalization
    /// drops the bound, every doc lands in the dense range, and each term's total equals its
    /// histogram row-sum. This is the case that previously fell back to the per-doc counter only
    /// because `bounds != [MIN, MAX]`.
    #[test]
    fn flattened_term_histogram_with_non_binding_hard_bounds() -> crate::Result<()> {
        // 300 docs: term = {a, b, c} by i % 3, value = i % 20. Data values span [0, 19].
        let docs: Vec<(f64, String)> = (0..300u64)
            .map(|i| {
                (
                    (i % 20) as f64,
                    ["a", "b", "c"][(i % 3) as usize].to_string(),
                )
            })
            .collect();
        let index = get_test_index_from_values_and_terms(true, &[docs])?;

        // Bounds wider than [0, 19], with mid-interval edges -> they exclude nothing.
        let agg_req: Aggregations = serde_json::from_value(serde_json::json!({
            "by_term": {
                "terms": { "field": "string_id", "order": { "_key": "asc" } },
                "aggs": {
                    "histo": {
                        "histogram": {
                            "field": "score_f64",
                            "interval": 1.0,
                            "hard_bounds": { "min": -0.5, "max": 19.5 }
                        }
                    }
                }
            }
        }))
        .unwrap();

        let res = exec_request(agg_req, &index)?;

        for (term_idx, term) in ["a", "b", "c"].iter().enumerate() {
            assert_eq!(res["by_term"]["buckets"][term_idx]["key"], *term);
            // Every doc is in-bounds, so the per-term total is the full 100 (as without bounds).
            assert_eq!(res["by_term"]["buckets"][term_idx]["doc_count"], 100);
            let histo = &res["by_term"]["buckets"][term_idx]["histo"]["buckets"];
            for b in 0..20usize {
                assert_eq!(histo[b]["key"], b as f64, "term {term} bucket {b}");
                assert_eq!(histo[b]["doc_count"], 5, "term {term} bucket {b}");
            }
            assert_eq!(histo[20], serde_json::Value::Null);
        }

        Ok(())
    }

    /// Regression: with hard bounds the flattened path allocates `term_counts` (one `u32`/term) on
    /// top of the grid, and that allocation must be charged to the memory limit. With many terms
    /// and a single time bucket the two are equal in size, so a limit admitting the grid alone but
    /// not grid + `term_counts` must fail.
    #[test]
    fn flattened_term_histogram_hard_bounds_charges_term_counts() -> crate::Result<()> {
        // 16k distinct terms, one doc each; values alternate in/out of the single-bucket bounds
        // [5, 5] so the bounds bind and `term_counts` is allocated. num_terms=16000,
        // num_time_buckets=1 => `counts` and `term_counts` are ~64 KB each.
        let docs: Vec<(f64, String)> = (0..16_000u64)
            .map(|i| (if i % 2 == 0 { 5.0 } else { 10.0 }, format!("t{i:05}")))
            .collect();
        let index = get_test_index_from_values_and_terms(true, &[docs])?;

        let agg_req: Aggregations = serde_json::from_value(serde_json::json!({
            "by_term": {
                "terms": { "field": "string_id" },
                "aggs": {
                    "histo": {
                        "histogram": {
                            "field": "score_f64",
                            "interval": 1.0,
                            "hard_bounds": { "min": 5.0, "max": 5.0 }
                        }
                    }
                }
            }
        }))
        .unwrap();

        // ~96 KB admits the grid (~64 KB) but not grid + `term_counts` (~128 KB).
        let err = exec_request_with_query_and_memory_limit(
            agg_req,
            &index,
            None,
            AggregationLimitsGuard::new(Some(96_000), None),
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("memory limit was exceeded"),
            "expected a memory-limit error, got: {err}"
        );

        Ok(())
    }
}
