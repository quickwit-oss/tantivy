//! Segment collector for `cardinality` over a `ColumnType::Str` [`ValueSource`] that supports
//! [`DeferredSingleDictStr`] (a pure function of a single dictionary-encoded `Str` input column).
//!
//! Instead of decoding input terms and evaluating the expression on every 64-doc block during
//! `collect()`, this collector accumulates raw input term ordinals per bucket and resolves +
//! evaluates only the distinct matched input ordinals in a single sequential SSTable pass at
//! finalization. Each touched SSTable block is decompressed at most once, and unmatched neighbors
//! inside those blocks are never evaluated.

use std::cell::RefCell;
use std::fmt::Debug;
use std::io;

use columnar::ColumnType;
use datasketches::hll::Coupon;
use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};

use super::str_collector::missing_coupon_for_key;
use super::term_ord_accumulator::TermOrdAccumulator;
use super::{CardinalityAggReqData, CardinalityCollector};
use crate::aggregation::agg_data::AggregationsSegmentCtx;
use crate::aggregation::intermediate_agg_result::{
    IntermediateAggregationResult, IntermediateAggregationResults, IntermediateMetricResult,
};
use crate::aggregation::segment_agg_result::SegmentAggregationCollector;
use crate::aggregation::value_source::DeferredSingleDictStr;
use crate::aggregation::*;
use crate::COLLECT_BLOCK_BUFFER_LEN;

/// Maps each matched input `term_ord` (and the null-input sentinel) to the optional HLL coupon of
/// the evaluated output string (or the configured `missing` coupon when evaluation yields `None`).
enum DeferredCouponCache {
    Dense {
        coupon_map: Vec<Option<Coupon>>,
        null_input_ord: u64,
        null_input_coupon: Option<Coupon>,
    },
    Sparse {
        coupon_map: FxHashMap<u64, Option<Coupon>>,
        null_input_ord: u64,
        null_input_coupon: Option<Coupon>,
    },
}

impl DeferredCouponCache {
    fn new(
        input_ords: Vec<u64>,
        coupons: Vec<Option<Coupon>>,
        null_input_ord: u64,
        null_input_coupon: Option<Coupon>,
    ) -> Self {
        let num_terms = input_ords.len();
        assert_eq!(num_terms, coupons.len());
        if input_ords.is_empty() {
            return DeferredCouponCache::Dense {
                coupon_map: Vec::new(),
                null_input_ord,
                null_input_coupon,
            };
        }
        let highest_ord = input_ords.last().copied().unwrap_or(0);
        let should_use_dense = highest_ord < 1_000_000 || highest_ord < num_terms as u64 * 3;
        if should_use_dense {
            let mut coupon_map = vec![None; highest_ord as usize + 1];
            for (ord, coupon) in input_ords.into_iter().zip(coupons) {
                coupon_map[ord as usize] = coupon;
            }
            DeferredCouponCache::Dense {
                coupon_map,
                null_input_ord,
                null_input_coupon,
            }
        } else {
            let coupon_map: FxHashMap<u64, Option<Coupon>> =
                input_ords.into_iter().zip(coupons).collect();
            DeferredCouponCache::Sparse {
                coupon_map,
                null_input_ord,
                null_input_coupon,
            }
        }
    }

    #[inline]
    fn get(&self, input_ord: u64) -> Option<Coupon> {
        match self {
            DeferredCouponCache::Dense {
                coupon_map,
                null_input_ord,
                null_input_coupon,
            } => {
                if input_ord == *null_input_ord {
                    *null_input_coupon
                } else {
                    coupon_map.get(input_ord as usize).copied().flatten()
                }
            }
            DeferredCouponCache::Sparse {
                coupon_map,
                null_input_ord,
                null_input_coupon,
            } => {
                if input_ord == *null_input_ord {
                    *null_input_coupon
                } else {
                    coupon_map.get(&input_ord).copied().flatten()
                }
            }
        }
    }
}

fn build_deferred_coupon_cache<S: TermOrdAccumulator>(
    buckets: &[Option<S>],
    deferred: &mut dyn DeferredSingleDictStr,
    null_input_ord: u64,
    missing_value_opt: Option<&Key>,
) -> io::Result<DeferredCouponCache> {
    let mut max_bucket_len = 0usize;
    for bucket in buckets.iter().flatten() {
        max_bucket_len = max_bucket_len.max(bucket.len());
    }
    let mut input_ords_set = FxHashSet::with_capacity_and_hasher(max_bucket_len * 2, FxBuildHasher);
    for bucket in buckets.iter().flatten() {
        input_ords_set.extend(bucket.iter_ords());
    }
    let mut input_ords: Vec<u64> = input_ords_set.into_iter().collect();
    input_ords.sort_unstable();

    let saw_null_input = input_ords.pop_if(|ord| *ord == null_input_ord).is_some();
    let missing_coupon_opt = missing_coupon_for_key(missing_value_opt);

    let mut coupons: Vec<Option<Coupon>> = Vec::with_capacity(input_ords.len());
    deferred.eval_sorted_input_ords(&input_ords, &mut |_ord, out_str| {
        let coupon = out_str
            .map(|s| Coupon::from_value(s.as_bytes()))
            .or(missing_coupon_opt);
        coupons.push(coupon);
    })?;
    assert_eq!(coupons.len(), input_ords.len());

    let mut null_input_coupon = None;
    if saw_null_input {
        deferred.eval_null_input(&mut |out_str| {
            null_input_coupon = out_str
                .map(|s| Coupon::from_value(s.as_bytes()))
                .or(missing_coupon_opt);
        });
    }

    Ok(DeferredCouponCache::new(
        input_ords,
        coupons,
        null_input_ord,
        null_input_coupon,
    ))
}

fn append_to_sketch(
    input_ords: &impl TermOrdAccumulator,
    coupon_cache: &DeferredCouponCache,
    sketch: &mut CardinalityCollector,
) {
    for input_ord in input_ords.iter_ords() {
        if let Some(coupon) = coupon_cache.get(input_ord) {
            sketch.insert_coupon(coupon);
        }
    }
}

/// Deferred segment collector for `cardinality` over a single-input dictionary-encoded `Str`
/// computed column.
pub(crate) struct SegmentDeferredStrCardinalityCollector<S: TermOrdAccumulator> {
    /// Per-bucket sets of raw input term ordinals (plus `null_input_ord` for docs with a null
    /// input).
    buckets: Vec<Option<S>>,
    /// Request data wrapped in `RefCell` so `compute_metric_value(&self, ...)` can lazily build
    /// `coupon_cache` when a parent `terms` aggregation orders by this cardinality sub-agg.
    /// `collect(&mut self, ...)` uses `get_mut()` with zero runtime borrow-check overhead.
    req_data: RefCell<CardinalityAggReqData>,
    /// Shared `input_ord -> Option<Coupon>` map built lazily once across all buckets.
    coupon_cache: RefCell<Option<DeferredCouponCache>>,
    /// Sentinel ordinal inserted for docs where the input column has no value (`=
    /// input_num_terms`).
    null_input_ord: u64,
    /// Scratch buffer for `Column::first_vals` during `collect`.
    first_vals_buf: Vec<Option<u64>>,
}

impl<S: TermOrdAccumulator> Debug for SegmentDeferredStrCardinalityCollector<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("SegmentDeferredStrCardinalityCollector")
            .field("num_buckets", &self.buckets.len())
            .field("null_input_ord", &self.null_input_ord)
            .finish()
    }
}

impl<S: TermOrdAccumulator> SegmentDeferredStrCardinalityCollector<S> {
    pub(crate) fn from_req(req_data: CardinalityAggReqData, null_input_ord: u64) -> Self {
        Self {
            buckets: Vec::new(),
            req_data: RefCell::new(req_data),
            coupon_cache: RefCell::new(None),
            null_input_ord,
            first_vals_buf: Vec::with_capacity(COLLECT_BLOCK_BUFFER_LEN),
        }
    }

    fn ensure_coupon_cache(&self) -> io::Result<()> {
        if self.coupon_cache.borrow().is_some() {
            return Ok(());
        }
        let mut req_data = self.req_data.borrow_mut();
        let missing_opt = req_data.req.missing.clone();
        let deferred = req_data
            .accessor
            .as_deferred_single_dict_str()
            .expect("deferred cardinality collector requires deferred single-dict str accessor");
        let cache = build_deferred_coupon_cache(
            &self.buckets,
            deferred,
            self.null_input_ord,
            missing_opt.as_ref(),
        )?;
        *self.coupon_cache.borrow_mut() = Some(cache);
        Ok(())
    }
}

impl<S: TermOrdAccumulator + 'static> SegmentAggregationCollector
    for SegmentDeferredStrCardinalityCollector<S>
{
    fn add_intermediate_aggregation_result(
        &mut self,
        agg_data: &AggregationsSegmentCtx,
        results: &mut IntermediateAggregationResults,
        bucket_id: BucketId,
    ) -> crate::Result<()> {
        self.prepare_max_bucket(bucket_id, agg_data)?;

        let name = self.req_data.get_mut().name.clone();

        // Single-bucket fast path (top-level cardinality): stream directly into the HLL sketch
        // without allocating an intermediate `FxHashSet` or `DeferredCouponCache`.
        if self.buckets.len() == 1 && self.coupon_cache.get_mut().is_none() {
            let Some(term_ords) = self.buckets[bucket_id as usize].take() else {
                return Err(crate::TantivyError::InternalError(
                    "the same bucket should not be finalized twice.".to_string(),
                ));
            };
            let mut input_ords: Vec<u64> = term_ords.iter_ords().collect();
            input_ords.sort_unstable();
            let saw_null_input = input_ords
                .pop_if(|ord| *ord == self.null_input_ord)
                .is_some();

            let req_data = self.req_data.get_mut();
            let missing_coupon_opt = missing_coupon_for_key(req_data.req.missing.as_ref());
            let deferred = req_data.accessor.as_deferred_single_dict_str().expect(
                "deferred cardinality collector requires deferred single-dict str accessor",
            );

            let mut cardinality = CardinalityCollector::new(ColumnType::Str as u8);
            deferred.eval_sorted_input_ords(&input_ords, &mut |_ord, out_str| {
                let coupon = out_str
                    .map(|s| Coupon::from_value(s.as_bytes()))
                    .or(missing_coupon_opt);
                if let Some(coupon) = coupon {
                    cardinality.insert_coupon(coupon);
                }
            })?;
            if saw_null_input {
                deferred.eval_null_input(&mut |out_str| {
                    let coupon = out_str
                        .map(|s| Coupon::from_value(s.as_bytes()))
                        .or(missing_coupon_opt);
                    if let Some(coupon) = coupon {
                        cardinality.insert_coupon(coupon);
                    }
                });
            }

            results.push(
                name,
                IntermediateAggregationResult::Metric(IntermediateMetricResult::Cardinality(
                    cardinality,
                )),
            )?;
            return Ok(());
        }

        self.ensure_coupon_cache()?;
        let Some(term_ords) = self.buckets[bucket_id as usize].take() else {
            return Err(crate::TantivyError::InternalError(
                "the same bucket should not be finalized twice.".to_string(),
            ));
        };
        let mut cardinality = CardinalityCollector::new(ColumnType::Str as u8);
        if let Some(coupon_cache) = self.coupon_cache.get_mut().as_ref() {
            append_to_sketch(&term_ords, coupon_cache, &mut cardinality);
        }
        results.push(
            name,
            IntermediateAggregationResult::Metric(IntermediateMetricResult::Cardinality(
                cardinality,
            )),
        )?;
        Ok(())
    }

    fn collect(
        &mut self,
        parent_bucket_id: BucketId,
        docs: &[crate::DocId],
        _agg_data: &mut AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        let req_data = self.req_data.get_mut();
        let deferred = req_data
            .accessor
            .as_deferred_single_dict_str()
            .expect("deferred cardinality collector requires deferred single-dict str accessor");
        let input_col = deferred.input_column();

        self.first_vals_buf.clear();
        self.first_vals_buf.resize(docs.len(), None);
        input_col.first_vals(docs, &mut self.first_vals_buf);

        let Some(term_ords) = self.buckets[parent_bucket_id as usize].as_mut() else {
            return Err(crate::TantivyError::InternalError(
                "collection should not happen after finalization".to_string(),
            ));
        };
        let null_ord = self.null_input_ord;
        term_ords.maybe_compact();
        term_ords.extend_from_iter(
            self.first_vals_buf
                .iter()
                .map(|ord| ord.unwrap_or(null_ord)),
        );
        Ok(())
    }

    fn prepare_max_bucket(
        &mut self,
        max_bucket: BucketId,
        _agg_data: &AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        if max_bucket as usize >= self.buckets.len() {
            let max_term_ord_inclusive = self.null_input_ord;
            self.buckets.resize_with(max_bucket as usize + 1, || {
                Some(S::new(max_term_ord_inclusive))
            });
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
        {
            let req_data = self.req_data.borrow();
            if req_data.name != sub_agg_name || !sub_agg_property.is_empty() {
                return None;
            }
        }
        let term_ords = self.buckets.get(bucket_id as usize)?.as_ref()?;
        self.ensure_coupon_cache().ok()?;
        let coupon_cache = self.coupon_cache.borrow();
        let coupon_cache = coupon_cache.as_ref()?;
        let mut cardinality = CardinalityCollector::new(ColumnType::Str as u8);
        append_to_sketch(term_ords, coupon_cache, &mut cardinality);
        Some(cardinality.sketch.estimate().trunc())
    }
}
