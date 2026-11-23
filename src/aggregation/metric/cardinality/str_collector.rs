//! Segment collector for `cardinality` over a `ColumnType::Str` column.
//!
//! Strings are dictionary encoded, and resolving a term ordinal to its bytes
//! is the expensive part. So instead of hashing values during collection, the
//! collector accumulates *term ordinals* per bucket and, at finalization,
//! builds one shared term_ord -> coupon cache for every bucket at once. The
//! coupons are then appended into a [`CardinalityCollector`], which is the
//! same type the numeric collector produces — merging across segments and
//! across column kinds stays in the parent module.

use std::fmt::Debug;
use std::io;

use common::{BitSet, StrictlySortedU32Slice};
use datasketches::hll::Coupon;
use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};

use super::term_ord_accumulator::{TermOrdAccumulator, TermOrdSet, BITSET_MAX_TERM_ORD};
use super::{
    coupon_from_str_bytes, str_max_term_ord_inclusive, CardinalityAggReqData, CardinalityCollector,
};
use crate::aggregation::agg_data::AggregationsSegmentCtx;
use crate::aggregation::intermediate_agg_result::{
    IntermediateAggregationResult, IntermediateAggregationResults, IntermediateMetricResult,
};
use crate::aggregation::segment_agg_result::SegmentAggregationCollector;
use crate::aggregation::*;

/// A CouponCache is here to cache the mapping term ordinal -> coupon (see above).
/// The idea is that we do not want to fetch terms associated to several term ordinals,
/// several times due to the fact that we have several buckets.
enum CouponCache {
    Dense(Vec<Coupon>),
    Sparse(FxHashMap<u64, Coupon>),
}

impl CouponCache {
    /// Precondition: `term_ords` is sorted, and aligned with `coupons`.
    fn new(term_ords: Vec<u64>, coupons: Vec<Coupon>) -> CouponCache {
        let num_terms = term_ords.len();
        assert_eq!(num_terms, coupons.len());
        let Some(&highest_term_ord) = term_ords.last() else {
            return CouponCache::Dense(Vec::new());
        };
        // We prefer the dense implementation, if it is not too wasteful.
        // There are two cases for which we can use it.
        // 1- if the data is small.
        // 2- if the data is not necessarily small, but due to a high occupancy ratio, the RAM usage
        // is not that much bigger than if we had used a HashSet. (occupancy ratio + extra
        // metadata ~ x2.25)
        let should_use_dense =
            highest_term_ord < 1_000_000u64 || highest_term_ord < num_terms as u64 * 3u64;
        if !should_use_dense {
            return CouponCache::Sparse(term_ords.into_iter().zip(coupons).collect());
        }
        // We don't really care about the value here. We will populate all the values we will
        // read anyway.
        let uninitialized_coupon = Coupon::from_value(0);
        let mut coupon_map: Vec<Coupon> = vec![uninitialized_coupon; highest_term_ord as usize + 1];
        for (term_ord, coupon) in term_ords.into_iter().zip(coupons) {
            coupon_map[term_ord as usize] = coupon;
        }
        CouponCache::Dense(coupon_map)
    }
}

/// Segment collector for `cardinality` over a `ColumnType::Str` column.
///
/// Hidden contract: the column passed at construction must be a str column
/// whose values are term ordinals of the associated dictionary, and
/// `max_term_ord_inclusive` must be an upper bound of these term ordinals. The
/// missing value is not a term ordinal: it is tracked separately, in
/// `has_missing_value`.
pub(crate) struct SegmentStrCardinalityCollector<S: TermOrdAccumulator> {
    /// Buckets are Some(_) until they get consumed by
    /// `add_intermediate_aggregation_result`.
    buckets: Vec<Option<S>>,
    /// Whether at least one doc of each bucket has no value, and has to be counted as the missing
    /// value.
    ///
    /// Empty if the request has no `missing` parameter. It is not stored in `buckets` to keep them
    /// small: there can be one bucket per doc.
    has_missing_value: Vec<bool>,
    /// The request data. Its accessor gives access to the term ordinals.
    req_data: CardinalityAggReqData,
    /// Lazily built at finalization time, shared by every bucket.
    coupon_cache: Option<CouponCache>,
    /// Largest term_ord that may be inserted into a bucket, i.e.
    /// `accessor.max_value()`.
    max_term_ord_inclusive: u64,
}

impl<S: TermOrdAccumulator> Debug for SegmentStrCardinalityCollector<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.debug_struct("SegmentStrCardinalityCollector")
            .field("num_buckets", &self.buckets.len())
            .field("missing_term_ord", &self.req_data.missing_term_ord)
            .field("missing_coupon", &self.req_data.missing_coupon)
            .finish()
    }
}

/// Builds a coupon cache from the given buckets and dictionary.
/// Returns a mapping from term_ord to the hash (coupon) of the associated term.
fn build_coupon_cache<S: TermOrdAccumulator>(
    buckets: &[Option<S>],
    dictionary: &dyn ValueSourceDictionary,
) -> io::Result<CouponCache> {
    // Pass 1 computes the capacity hint, pass 2 inserts.
    let mut max_bucket_len = 0usize;
    for bucket in buckets.iter().flatten() {
        max_bucket_len = max_bucket_len.max(bucket.len());
    }
    let mut term_ords_set = FxHashSet::with_capacity_and_hasher(max_bucket_len * 2, FxBuildHasher);
    for bucket in buckets.iter().flatten() {
        term_ords_set.extend(bucket.iter_ords());
    }
    let mut term_ords: Vec<u64> = term_ords_set.into_iter().collect();
    term_ords.sort_unstable();

    let mut coupons: Vec<Coupon> = Vec::with_capacity(term_ords.len());
    let all_term_ords_found: bool =
        dictionary.sorted_ords_to_term_cb(&term_ords, &mut |term_bytes| {
            let coupon: Coupon = coupon_from_str_bytes(term_bytes);
            coupons.push(coupon);
        })?;
    assert!(all_term_ords_found);

    Ok(CouponCache::new(term_ords, coupons))
}

fn append_to_sketch(
    term_ords: &impl TermOrdAccumulator,
    coupon_cache: &CouponCache,
    sketch: &mut CardinalityCollector,
) {
    match coupon_cache {
        CouponCache::Dense(coupon_map) => {
            for term_ord in term_ords.iter_ords() {
                sketch.insert_coupon(coupon_map[term_ord as usize]);
            }
        }
        CouponCache::Sparse(coupon_map) => {
            for term_ord in term_ords.iter_ords() {
                sketch.insert_coupon(coupon_map[&term_ord]);
            }
        }
    }
}

impl<S: TermOrdAccumulator> SegmentStrCardinalityCollector<S> {
    pub(crate) fn from_req(req_data: CardinalityAggReqData, max_term_ord_inclusive: u64) -> Self {
        Self {
            buckets: Vec::new(),
            has_missing_value: Vec::new(),
            req_data,
            coupon_cache: None,
            max_term_ord_inclusive,
        }
    }
    /// Whether the missing value has to be counted in the bucket.
    fn has_missing_value(&self, bucket_id: BucketId) -> bool {
        self.has_missing_value
            .get(bucket_id as usize)
            .copied()
            .unwrap_or(false)
    }

    /// Insert a single existing term ordinal directly into `bucket_id` (used when a multi-column
    /// segment detects an all-column missing doc whose `Key::Str` missing value is already in
    /// this column's dictionary).
    pub(super) fn insert_term_ord(
        &mut self,
        bucket_id: BucketId,
        term_ord: u64,
    ) -> crate::Result<()> {
        let Some(term_ords) = self.buckets[bucket_id as usize].as_mut() else {
            return Err(crate::TantivyError::InternalError(
                "collection should not happen after finalization".to_string(),
            ));
        };
        term_ords.insert(term_ord);
        Ok(())
    }

    /// Exact distinct value count accumulated for `bucket_id` so far (dictionary terms plus an
    /// out-of-dictionary `missing` value if present).
    pub(super) fn bucket_len(&self, bucket_id: BucketId) -> Option<usize> {
        let term_ords = self.buckets.get(bucket_id as usize)?.as_ref()?;
        Some(term_ords.len() + usize::from(self.has_missing_value(bucket_id)))
    }

    /// Resolve `bucket_id`'s accumulated term ordinals into canonical HLL coupons and append
    /// them into `cardinality`, consuming the bucket's ordinal set.
    pub(super) fn append_bucket_to_sketch(
        &mut self,
        agg_data: &AggregationsSegmentCtx,
        bucket_id: BucketId,
        cardinality: &mut CardinalityCollector,
    ) -> crate::Result<()> {
        self.prepare_max_bucket_inner(bucket_id, agg_data)?;
        let req_data = &self.req_data;
        // `ValueSource::term_dictionary` guarantees a dictionary for every `Str` source.
        let Some(term_dictionary) = req_data.accessor.term_dictionary() else {
            return Err(crate::TantivyError::InternalError(
                "a `Str` value source must provide a term dictionary".to_string(),
            ));
        };
        // Strings are dictionary encoded. Fetching the terms associated to strings
        // is expensive. For this reason, we do that once for all buckets and cache the results
        // here.
        //
        // The cache maps a term_ord to the hash of the associated term.
        if self.coupon_cache.is_none() {
            self.coupon_cache = Some(build_coupon_cache(&self.buckets, term_dictionary)?);
        }
        // take the bucket in buckets and replace it with None
        let Some(term_ords) = self.buckets[bucket_id as usize].take() else {
            return Err(crate::TantivyError::InternalError(
                "the same bucket should not be finalized twice.".to_string(),
            ));
        };
        if let Some(coupon_cache) = self.coupon_cache.as_ref() {
            append_to_sketch(&term_ords, coupon_cache, cardinality);
        }
        if self.has_missing_value(bucket_id) {
            if let Some(missing_coupon) = req_data.missing_coupon {
                cardinality.insert_coupon(missing_coupon);
            }
        }
        Ok(())
    }

    fn prepare_max_bucket_inner(
        &mut self,
        max_bucket: BucketId,
        _agg_data: &AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        if max_bucket as usize >= self.buckets.len() {
            let max_term_ord_inclusive = self.max_term_ord_inclusive;
            self.buckets.resize_with(max_bucket as usize + 1, || {
                Some(S::new(max_term_ord_inclusive))
            });
            if self.req_data.missing_coupon.is_some() {
                self.has_missing_value.resize(self.buckets.len(), false);
            }
        }
        Ok(())
    }
}

/// Type-erased wrapper over the two [`SegmentStrCardinalityCollector`] accumulator variants,
/// used by [`super::SegmentMultiColumnCardinalityCollector`].
#[derive(Debug)]
pub(super) enum StrCardinalityCollector {
    BitSet(SegmentStrCardinalityCollector<BitSet>),
    TermOrdSet(SegmentStrCardinalityCollector<TermOrdSet>),
}

impl StrCardinalityCollector {
    pub(super) fn from_req(req_data: CardinalityAggReqData) -> Self {
        if let Some(str_col) = req_data.accessor.as_physical_str_column() {
            let max_term_ord_inclusive = str_max_term_ord_inclusive(str_col);
            if max_term_ord_inclusive < BITSET_MAX_TERM_ORD {
                Self::BitSet(SegmentStrCardinalityCollector::<BitSet>::from_req(
                    req_data,
                    max_term_ord_inclusive,
                ))
            } else {
                Self::TermOrdSet(SegmentStrCardinalityCollector::<TermOrdSet>::from_req(
                    req_data,
                    max_term_ord_inclusive,
                ))
            }
        } else {
            Self::TermOrdSet(SegmentStrCardinalityCollector::<TermOrdSet>::from_req(
                req_data,
                u64::MAX,
            ))
        }
    }

    pub(super) fn prepare_max_bucket(
        &mut self,
        max_bucket: BucketId,
        agg_data: &AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        match self {
            Self::BitSet(c) => c.prepare_max_bucket(max_bucket, agg_data),
            Self::TermOrdSet(c) => c.prepare_max_bucket(max_bucket, agg_data),
        }
    }

    pub(super) fn collect(
        &mut self,
        parent_bucket_id: BucketId,
        docs: StrictlySortedU32Slice<'_>,
        agg_data: &mut AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        match self {
            Self::BitSet(c) => c.collect(parent_bucket_id, docs, agg_data),
            Self::TermOrdSet(c) => c.collect(parent_bucket_id, docs, agg_data),
        }
    }

    pub(super) fn insert_term_ord(
        &mut self,
        bucket_id: BucketId,
        term_ord: u64,
    ) -> crate::Result<()> {
        match self {
            Self::BitSet(c) => c.insert_term_ord(bucket_id, term_ord),
            Self::TermOrdSet(c) => c.insert_term_ord(bucket_id, term_ord),
        }
    }

    pub(super) fn bucket_len(&self, bucket_id: BucketId) -> Option<usize> {
        match self {
            Self::BitSet(c) => c.bucket_len(bucket_id),
            Self::TermOrdSet(c) => c.bucket_len(bucket_id),
        }
    }

    pub(super) fn append_bucket_to_sketch(
        &mut self,
        agg_data: &AggregationsSegmentCtx,
        bucket_id: BucketId,
        cardinality: &mut CardinalityCollector,
    ) -> crate::Result<()> {
        match self {
            Self::BitSet(c) => c.append_bucket_to_sketch(agg_data, bucket_id, cardinality),
            Self::TermOrdSet(c) => c.append_bucket_to_sketch(agg_data, bucket_id, cardinality),
        }
    }
}

impl<S: TermOrdAccumulator + 'static> SegmentAggregationCollector
    for SegmentStrCardinalityCollector<S>
{
    fn add_intermediate_aggregation_result(
        &mut self,
        agg_data: &AggregationsSegmentCtx,
        results: &mut IntermediateAggregationResults,
        bucket_id: BucketId,
    ) -> crate::Result<()> {
        let mut cardinality = CardinalityCollector::default();
        self.append_bucket_to_sketch(agg_data, bucket_id, &mut cardinality)?;
        results.push(
            self.req_data.name.clone(),
            IntermediateAggregationResult::Metric(IntermediateMetricResult::Cardinality(
                cardinality,
            )),
        )?;

        Ok(())
    }

    fn collect(
        &mut self,
        parent_bucket_id: BucketId,
        docs: StrictlySortedU32Slice<'_>,
        agg_data: &mut AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        let loaded: LoadedValues = self
            .req_data
            .accessor
            .load_values(docs, &mut agg_data.value_source_buffers);
        let Some(term_ords) = self.buckets[parent_bucket_id as usize].as_mut() else {
            return Err(crate::TantivyError::InternalError(
                "collection should not happen after finalization".to_string(),
            ));
        };
        // Promotion check runs on the pre-block state: the first call
        // sees an empty set (no-op), and the last block of inserts
        // doesn't trigger a promotion of a set we won't grow further.
        // The trait dispatches once per block (via `extend_from_iter`)
        // for adaptive variants and inlines to a tight loop for the
        // BitSet path.
        term_ords.maybe_compact();
        term_ords.extend_from_iter(loaded.values.iter().copied());
        if loaded.num_docs_without_value > 0 {
            if let Some(missing_term_ord) = self.req_data.missing_term_ord {
                term_ords.insert(missing_term_ord);
            } else if self.req_data.missing_coupon.is_some() {
                self.has_missing_value[parent_bucket_id as usize] = true;
            }
        }
        Ok(())
    }

    fn prepare_max_bucket(
        &mut self,
        max_bucket: BucketId,
        agg_data: &AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        self.prepare_max_bucket_inner(max_bucket, agg_data)
    }

    fn compute_metric_value(
        &self,
        bucket_id: BucketId,
        sub_agg_name: &str,
        sub_agg_property: &str,
        _agg_data: &AggregationsSegmentCtx,
    ) -> Option<f64> {
        if self.req_data.name != sub_agg_name || !sub_agg_property.is_empty() {
            return None;
        }
        // The sketch isn't built until finalization; `bucket_len` is the exact
        // distinct count of dictionary terms (including an in-dictionary `missing`
        // key) plus any out-of-dictionary `missing` value.
        self.bucket_len(bucket_id).map(|len| len as f64)
    }
}

#[cfg(test)]
mod tests {
    use crate::aggregation::agg_req::Aggregations;
    use crate::aggregation::tests::{exec_request, get_test_index_from_terms};
    use crate::schema::{Schema, FAST, STRING};
    use crate::Index;

    /// Build a single-segment string-cardinality index with 32 unique terms.
    /// `column.max_value() = 31` is well below `BITSET_MAX_TERM_ORD`,
    /// so the bucket exercises the `BitSet` path end to end.
    #[test]
    fn cardinality_aggregation_test_str_bitset() -> crate::Result<()> {
        let terms: Vec<String> = (0..32).map(|i| format!("term_{i}")).collect();
        let term_refs: Vec<Vec<&str>> = terms.iter().map(|t| vec![t.as_str()]).collect::<Vec<_>>();
        // single segment so we have a single dictionary of 32 terms.
        let index = get_test_index_from_terms(true, &term_refs)?;

        let agg_req: Aggregations = serde_json::from_value(json!({
            "cardinality": {
                "cardinality": { "field": "string_id" }
            },
        }))
        .unwrap();

        let res = exec_request(agg_req, &index)?;
        assert_eq!(res["cardinality"]["value"], 32.0);
        Ok(())
    }

    /// `BitSet` path with a `missing` parameter: a doc without a value does
    /// not insert anything in the bitset, and the missing coupon is applied
    /// separately at finalization.
    #[test]
    fn cardinality_aggregation_test_str_bitset_with_missing() {
        let mut schema_builder = Schema::builder();
        let name_field = schema_builder.add_text_field("name", STRING | FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        for i in 0..16 {
            let term = format!("t{i:02}");
            writer.add_document(doc!(name_field => term)).unwrap();
        }
        // One empty doc, counted as the missing value.
        writer.add_document(doc!()).unwrap();
        writer.commit().unwrap();

        let agg_req: Aggregations = serde_json::from_value(json!({
            "cardinality": {
                "cardinality": {
                    "field": "name",
                    "missing": "MISSING_SENTINEL_KEY",
                }
            },
        }))
        .unwrap();

        let res = exec_request(agg_req, &index).unwrap();
        // 16 distinct real terms + 1 distinct "missing" value = 17.
        assert_eq!(res["cardinality"]["value"], 17.0);
    }

    /// The missing value is only counted in the buckets that have a doc without a value, both in
    /// the final result and in the value used to order the parent buckets.
    #[test]
    fn cardinality_with_missing_orders_parent_buckets() {
        let mut schema_builder = Schema::builder();
        let group_field = schema_builder.add_text_field("group", STRING | FAST);
        let name_field = schema_builder.add_text_field("name", STRING | FAST);
        let number_field = schema_builder.add_u64_field("number", FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut writer = index.writer_for_tests().unwrap();
        // "a" has two distinct values. "b" has two too, plus several docs without a value.
        for (group, value_opt) in [
            ("a", Some(1u64)),
            ("a", Some(2)),
            ("a", Some(2)),
            ("b", Some(1)),
            ("b", None),
            ("b", Some(3)),
            ("b", None),
            ("c", None),
        ] {
            let mut document = doc!(group_field => group);
            if let Some(value) = value_opt {
                document.add_text(name_field, format!("name_{value}"));
                document.add_u64(number_field, value);
            }
            writer.add_document(document).unwrap();
        }
        writer.commit().unwrap();

        for (field, missing) in [("name", json!("other")), ("number", json!(42))] {
            for (missing_opt, expected) in [
                (Some(missing), [("b", 3.0), ("a", 2.0), ("c", 1.0)]),
                (None, [("a", 2.0), ("b", 2.0), ("c", 0.0)]),
            ] {
                let mut cardinality_req = json!({ "field": field });
                if let Some(missing) = missing_opt {
                    cardinality_req["missing"] = missing;
                }
                let agg_req: Aggregations = serde_json::from_value(json!({
                    "groups": {
                        "terms": { "field": "group", "order": { "card": "desc" } },
                        "aggs": { "card": { "cardinality": cardinality_req } }
                    }
                }))
                .unwrap();
                let res = exec_request(agg_req, &index).unwrap();
                let mut buckets: Vec<(&str, f64)> = res["groups"]["buckets"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|bucket| {
                        (
                            bucket["key"].as_str().unwrap(),
                            bucket["card"]["value"].as_f64().unwrap(),
                        )
                    })
                    .collect();
                // The order of ties is unspecified.
                assert!(buckets.is_sorted_by(|left, right| left.1 >= right.1));
                buckets.sort_by(|left, right| right.1.total_cmp(&left.1).then(left.0.cmp(right.0)));
                assert_eq!(buckets, expected, "{field}");
            }
        }
    }
}
