//! Deferred segment collector for leaf `terms` aggregations over a `ColumnType::Str`
//! [`ValueSource`] that supports [`DeferredSingleDictStr`] (a pure function of a single
//! dictionary-encoded `Str` input column, without sub-aggregations or `include`/`exclude`).
//!
//! During `collect()`, this collector only counts raw input term ordinals from the underlying
//! fast-field column. At finalization, it decodes and evaluates only the distinct matched input
//! ordinals in a single sequential SSTable pass across all parent buckets, merges counts for
//! distinct input terms that evaluate to the same output string, and applies the requested order
//! and segment-size cutoff.

use std::cmp::Reverse;
use std::fmt::Debug;

use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};

use super::{Order, OrderTarget, TermsAggReqData, DOCS_PER_BUCKET_QUICKSELECT_THRESHOLD};
use crate::aggregation::agg_data::AggregationsSegmentCtx;
use crate::aggregation::intermediate_agg_result::{
    IntermediateAggregationResult, IntermediateAggregationResults, IntermediateBucketResult,
    IntermediateKey, IntermediateTermBucketEntry, IntermediateTermBucketResult,
};
use crate::aggregation::segment_agg_result::SegmentAggregationCollector;
use crate::aggregation::value_source::DeferredSingleDictStr;
use crate::aggregation::{BucketId, Key};
use crate::COLLECT_BLOCK_BUFFER_LEN;

/// Upper bound on input dictionary size for using a flat `Vec<u64>` counter in top-level mode.
const DENSE_INPUT_COUNTS_MAX_TERMS: u64 = 65_536;
/// Sentinel output-term index in [`DeferredTermEvalCache`] meaning the expression returned `None`.
const NONE_OUTPUT_IDX: u32 = u32::MAX;

enum InputOrdCounts {
    Dense {
        counts: Vec<u64>,
        null_count: u64,
    },
    Sparse {
        counts: FxHashMap<u64, u64>,
        null_count: u64,
    },
}

impl InputOrdCounts {
    fn new_dense(num_terms: usize) -> Self {
        Self::Dense {
            counts: vec![0; num_terms],
            null_count: 0,
        }
    }

    fn new_sparse() -> Self {
        Self::Sparse {
            counts: FxHashMap::default(),
            null_count: 0,
        }
    }

    #[inline]
    fn memory_consumption(&self) -> usize {
        match self {
            InputOrdCounts::Dense { counts, .. } => counts.capacity() * std::mem::size_of::<u64>(),
            InputOrdCounts::Sparse { counts, .. } => {
                counts.capacity() * (std::mem::size_of::<u64>() * 2 + 1)
            }
        }
    }

    #[inline]
    fn increment_ord(&mut self, ord: u64) {
        match self {
            InputOrdCounts::Dense { counts, .. } => counts[ord as usize] += 1,
            InputOrdCounts::Sparse { counts, .. } => *counts.entry(ord).or_insert(0) += 1,
        }
    }

    #[inline]
    fn increment_null(&mut self) {
        match self {
            InputOrdCounts::Dense { null_count, .. }
            | InputOrdCounts::Sparse { null_count, .. } => *null_count += 1,
        }
    }

    #[inline]
    fn null_count(&self) -> u64 {
        match self {
            InputOrdCounts::Dense { null_count, .. }
            | InputOrdCounts::Sparse { null_count, .. } => *null_count,
        }
    }

    fn for_each_non_zero(&self, mut cb: impl FnMut(u64, u64)) {
        match self {
            InputOrdCounts::Dense { counts, .. } => {
                for (ord, &count) in counts.iter().enumerate() {
                    if count > 0 {
                        cb(ord as u64, count);
                    }
                }
            }
            InputOrdCounts::Sparse { counts, .. } => {
                for (&ord, &count) in counts {
                    if count > 0 {
                        cb(ord, count);
                    }
                }
            }
        }
    }
}

/// Shared `input_ord -> Option<output_term_idx>` map built once across all parent buckets when
/// finalizing a nested deferred `terms` aggregation (e.g., `date_histogram -> terms(calc_field)`).
struct DeferredTermEvalCache {
    output_terms: Vec<String>,
    ord_to_output: OrdToOutputMap,
    null_output: Option<u32>,
    /// Index in `output_terms` matching `req.missing` when `req.missing` is `Key::Str`, so
    /// missing counts merge into the same bucket if an evaluated string collides with `missing`.
    missing_output_idx: Option<u32>,
}

enum OrdToOutputMap {
    Dense(Vec<u32>),
    Sparse(FxHashMap<u64, u32>),
}

impl OrdToOutputMap {
    fn new(input_ords: Vec<u64>, output_idxs: Vec<u32>) -> Self {
        let num_terms = input_ords.len();
        assert_eq!(num_terms, output_idxs.len());
        if input_ords.is_empty() {
            return OrdToOutputMap::Dense(Vec::new());
        }
        let highest_ord = input_ords.last().copied().unwrap_or(0);
        let should_use_dense = highest_ord < 1_000_000 || highest_ord < num_terms as u64 * 3;
        if should_use_dense {
            let mut map = vec![NONE_OUTPUT_IDX; highest_ord as usize + 1];
            for (ord, out_idx) in input_ords.into_iter().zip(output_idxs) {
                map[ord as usize] = out_idx;
            }
            OrdToOutputMap::Dense(map)
        } else {
            let map: FxHashMap<u64, u32> = input_ords.into_iter().zip(output_idxs).collect();
            OrdToOutputMap::Sparse(map)
        }
    }

    #[inline]
    fn get(&self, input_ord: u64) -> Option<u32> {
        let raw = match self {
            OrdToOutputMap::Dense(map) => map
                .get(input_ord as usize)
                .copied()
                .unwrap_or(NONE_OUTPUT_IDX),
            OrdToOutputMap::Sparse(map) => map.get(&input_ord).copied().unwrap_or(NONE_OUTPUT_IDX),
        };
        if raw == NONE_OUTPUT_IDX {
            None
        } else {
            Some(raw)
        }
    }
}

fn missing_intermediate_key(missing: &Key) -> IntermediateKey {
    match missing {
        Key::Str(s) => IntermediateKey::Str(s.clone()),
        Key::F64(val) => IntermediateKey::F64(*val),
        Key::U64(val) => IntermediateKey::U64(*val),
        Key::I64(val) => IntermediateKey::I64(*val),
    }
}

fn build_eval_cache(
    parent_buckets: &[InputOrdCounts],
    deferred: &mut dyn DeferredSingleDictStr,
    missing: Option<&Key>,
) -> std::io::Result<DeferredTermEvalCache> {
    let mut input_ords_set = FxHashSet::with_hasher(FxBuildHasher);
    let mut saw_null = false;
    for bucket in parent_buckets {
        if bucket.null_count() > 0 {
            saw_null = true;
        }
        bucket.for_each_non_zero(|ord, _| {
            input_ords_set.insert(ord);
        });
    }
    let mut input_ords: Vec<u64> = input_ords_set.into_iter().collect();
    input_ords.sort_unstable();

    let mut output_terms: Vec<String> = Vec::new();
    let mut intern_map: FxHashMap<String, u32> = FxHashMap::default();
    let mut output_idxs: Vec<u32> = Vec::with_capacity(input_ords.len());

    let mut intern = |s: &str| -> u32 {
        if let Some(&idx) = intern_map.get(s) {
            return idx;
        }
        let idx = output_terms.len() as u32;
        let owned = s.to_string();
        output_terms.push(owned.clone());
        intern_map.insert(owned, idx);
        idx
    };

    deferred.eval_sorted_input_ords(&input_ords, &mut |_ord, out_str| {
        let out_idx = match out_str {
            Some(s) => intern(s),
            None => NONE_OUTPUT_IDX,
        };
        output_idxs.push(out_idx);
    })?;
    assert_eq!(output_idxs.len(), input_ords.len());

    let mut null_output = None;
    if saw_null {
        deferred.eval_null_input(&mut |out_str| {
            null_output = out_str.map(&mut intern);
        });
    }

    let missing_output_idx = match missing {
        Some(Key::Str(s)) => intern_map.get(s).copied(),
        _ => None,
    };

    Ok(DeferredTermEvalCache {
        output_terms,
        ord_to_output: OrdToOutputMap::new(input_ords, output_idxs),
        null_output,
        missing_output_idx,
    })
}

fn finalize_entries(
    mut entries: Vec<(IntermediateKey, u64)>,
    term_req: &TermsAggReqData,
) -> IntermediateBucketResult {
    let segment_size = term_req.req.segment_size as usize;
    let total_doc_count: u64 = entries.iter().map(|(_, count)| *count).sum();

    if entries.len() > segment_size {
        match &term_req.req.order.target {
            OrderTarget::Count => {
                let num_buckets = entries.len() as u64;
                let many_buckets_with_same_count =
                    total_doc_count < num_buckets * DOCS_PER_BUCKET_QUICKSELECT_THRESHOLD;
                if term_req.req.order.order == Order::Desc {
                    if many_buckets_with_same_count {
                        entries.sort_unstable_by_key(|(_, count)| Reverse(*count));
                    } else {
                        entries
                            .select_nth_unstable_by_key(segment_size, |(_, count)| Reverse(*count));
                    }
                } else if many_buckets_with_same_count {
                    entries.sort_unstable_by_key(|(_, count)| *count);
                } else {
                    entries.select_nth_unstable_by_key(segment_size, |(_, count)| *count);
                }
            }
            OrderTarget::Key => {
                if term_req.req.order.order == Order::Desc {
                    entries.select_nth_unstable_by(segment_size, |a, b| b.0.cmp(&a.0));
                } else {
                    entries.select_nth_unstable_by(segment_size, |a, b| a.0.cmp(&b.0));
                }
            }
            OrderTarget::SubAggregation(_) => {
                unreachable!("deferred leaf terms collector never has sub-aggregations");
            }
        }
    }

    let term_doc_count_before_cutoff = entries
        .get(segment_size)
        .map(|(_, count)| *count)
        .unwrap_or(0);
    entries.truncate(segment_size);
    let kept_doc_count: u64 = entries.iter().map(|(_, count)| *count).sum();
    let sum_other_doc_count = total_doc_count - kept_doc_count;

    let out: Vec<(IntermediateKey, IntermediateTermBucketEntry)> = entries
        .into_iter()
        .map(|(key, doc_count)| {
            (
                key,
                IntermediateTermBucketEntry {
                    doc_count,
                    sub_aggregation: IntermediateAggregationResults::default(),
                },
            )
        })
        .collect();

    IntermediateBucketResult::Terms {
        buckets: IntermediateTermBucketResult {
            entries: out,
            sum_other_doc_count,
            doc_count_error_upper_bound: term_doc_count_before_cutoff,
            ..Default::default()
        },
    }
}

/// Deferred segment collector for leaf `terms` aggregations over a single-input
/// dictionary-encoded `Str` computed column.
pub(crate) struct SegmentDeferredStrTermCollector {
    parent_buckets: Vec<InputOrdCounts>,
    terms_req_data: TermsAggReqData,
    eval_cache: Option<DeferredTermEvalCache>,
    first_vals_buf: Vec<Option<u64>>,
}

impl Debug for SegmentDeferredStrTermCollector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SegmentDeferredStrTermCollector")
            .field("num_parent_buckets", &self.parent_buckets.len())
            .field("name", &self.terms_req_data.name)
            .finish()
    }
}

impl SegmentDeferredStrTermCollector {
    pub(crate) fn new(
        req_data: &mut AggregationsSegmentCtx,
        mut terms_req_data: TermsAggReqData,
    ) -> crate::Result<Self> {
        let input_num_terms = terms_req_data
            .accessor
            .as_deferred_single_dict_str()
            .expect("deferred terms collector requires deferred single-dict str accessor")
            .input_num_terms();
        let mut parent_buckets = Vec::new();
        if terms_req_data.is_top_level && input_num_terms <= DENSE_INPUT_COUNTS_MAX_TERMS {
            let bucket = InputOrdCounts::new_dense(input_num_terms as usize);
            req_data
                .context
                .limits
                .add_memory_consumed(bucket.memory_consumption() as u64)?;
            parent_buckets.push(bucket);
        }
        Ok(Self {
            parent_buckets,
            terms_req_data,
            eval_cache: None,
            first_vals_buf: Vec::with_capacity(COLLECT_BLOCK_BUFFER_LEN),
        })
    }
}

impl SegmentAggregationCollector for SegmentDeferredStrTermCollector {
    fn add_intermediate_aggregation_result(
        &mut self,
        agg_data: &AggregationsSegmentCtx,
        results: &mut IntermediateAggregationResults,
        parent_bucket_id: BucketId,
    ) -> crate::Result<()> {
        self.prepare_max_bucket(parent_bucket_id, agg_data)?;
        let name = self.terms_req_data.name.clone();

        // Single-bucket fast path (top-level `terms`): evaluate directly into `output_counts`
        // without allocating an intermediate `FxHashSet` or `DeferredTermEvalCache`.
        if self.parent_buckets.len() == 1 && self.eval_cache.is_none() {
            let bucket =
                std::mem::replace(&mut self.parent_buckets[0], InputOrdCounts::new_sparse());
            let null_count = bucket.null_count();
            let mut ord_counts: Vec<(u64, u64)> = Vec::new();
            bucket.for_each_non_zero(|ord, count| ord_counts.push((ord, count)));
            ord_counts.sort_unstable_by_key(|&(ord, _)| ord);

            let input_ords: Vec<u64> = ord_counts.iter().map(|&(ord, _)| ord).collect();
            let deferred = self
                .terms_req_data
                .accessor
                .as_deferred_single_dict_str()
                .expect("deferred terms collector requires deferred single-dict str accessor");

            let mut str_counts: FxHashMap<String, u64> = FxHashMap::default();
            let mut missing_count: u64 = 0;
            let mut idx = 0usize;
            deferred.eval_sorted_input_ords(&input_ords, &mut |_ord, out_str| {
                let doc_count = ord_counts[idx].1;
                idx += 1;
                if let Some(s) = out_str {
                    if let Some(existing) = str_counts.get_mut(s) {
                        *existing += doc_count;
                    } else {
                        str_counts.insert(s.to_string(), doc_count);
                    }
                } else {
                    missing_count += doc_count;
                }
            })?;
            if null_count > 0 {
                deferred.eval_null_input(&mut |out_str| {
                    if let Some(s) = out_str {
                        if let Some(existing) = str_counts.get_mut(s) {
                            *existing += null_count;
                        } else {
                            str_counts.insert(s.to_string(), null_count);
                        }
                    } else {
                        missing_count += null_count;
                    }
                });
            }

            let mut entries: Vec<(IntermediateKey, u64)> = Vec::with_capacity(str_counts.len() + 1);
            if missing_count > 0 {
                if let Some(missing_key) = self.terms_req_data.req.missing.as_ref() {
                    if let Key::Str(missing_str) = missing_key {
                        if let Some(existing) = str_counts.get_mut(missing_str) {
                            *existing += missing_count;
                        } else {
                            entries
                                .push((IntermediateKey::Str(missing_str.clone()), missing_count));
                        }
                    } else {
                        entries.push((missing_intermediate_key(missing_key), missing_count));
                    }
                }
            }
            for (term, count) in str_counts {
                entries.push((IntermediateKey::Str(term), count));
            }

            let bucket_result = finalize_entries(entries, &self.terms_req_data);
            results.push(name, IntermediateAggregationResult::Bucket(bucket_result))?;
            return Ok(());
        }

        if self.eval_cache.is_none() {
            let missing = self.terms_req_data.req.missing.clone();
            let deferred = self
                .terms_req_data
                .accessor
                .as_deferred_single_dict_str()
                .expect("deferred terms collector requires deferred single-dict str accessor");
            self.eval_cache = Some(build_eval_cache(
                &self.parent_buckets,
                deferred,
                missing.as_ref(),
            )?);
        }

        let bucket = std::mem::replace(
            &mut self.parent_buckets[parent_bucket_id as usize],
            InputOrdCounts::new_sparse(),
        );
        let cache = self
            .eval_cache
            .as_ref()
            .expect("eval cache initialized above");

        let mut output_counts: FxHashMap<u32, u64> = FxHashMap::default();
        let mut missing_count: u64 = 0;
        bucket.for_each_non_zero(|ord, doc_count| {
            if let Some(out_idx) = cache.ord_to_output.get(ord) {
                *output_counts.entry(out_idx).or_insert(0) += doc_count;
            } else {
                missing_count += doc_count;
            }
        });
        let null_count = bucket.null_count();
        if null_count > 0 {
            if let Some(out_idx) = cache.null_output {
                *output_counts.entry(out_idx).or_insert(0) += null_count;
            } else {
                missing_count += null_count;
            }
        }

        let mut entries: Vec<(IntermediateKey, u64)> = Vec::with_capacity(output_counts.len() + 1);
        if missing_count > 0 {
            if let Some(missing_key) = self.terms_req_data.req.missing.as_ref() {
                if let Some(out_idx) = cache.missing_output_idx {
                    *output_counts.entry(out_idx).or_insert(0) += missing_count;
                } else {
                    entries.push((missing_intermediate_key(missing_key), missing_count));
                }
            }
        }
        for (out_idx, count) in output_counts {
            entries.push((
                IntermediateKey::Str(cache.output_terms[out_idx as usize].clone()),
                count,
            ));
        }

        let bucket_result = finalize_entries(entries, &self.terms_req_data);
        results.push(name, IntermediateAggregationResult::Bucket(bucket_result))?;
        Ok(())
    }

    #[inline]
    fn collect(
        &mut self,
        parent_bucket_id: BucketId,
        docs: &[crate::DocId],
        agg_data: &mut AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        let bucket = &mut self.parent_buckets[parent_bucket_id as usize];
        let mem_pre = bucket.memory_consumption();

        let deferred = self
            .terms_req_data
            .accessor
            .as_deferred_single_dict_str()
            .expect("deferred terms collector requires deferred single-dict str accessor");
        let input_col = deferred.input_column();

        self.first_vals_buf.clear();
        self.first_vals_buf.resize(docs.len(), None);
        input_col.first_vals(docs, &mut self.first_vals_buf);

        for &ord_opt in &self.first_vals_buf {
            match ord_opt {
                Some(ord) => bucket.increment_ord(ord),
                None => bucket.increment_null(),
            }
        }

        let mem_post = bucket.memory_consumption();
        if mem_post > mem_pre {
            agg_data
                .context
                .limits
                .add_memory_consumed((mem_post - mem_pre) as u64)?;
        }
        Ok(())
    }

    fn prepare_max_bucket(
        &mut self,
        max_bucket: BucketId,
        _agg_data: &AggregationsSegmentCtx,
    ) -> crate::Result<()> {
        if max_bucket as usize >= self.parent_buckets.len() {
            self.parent_buckets
                .resize_with(max_bucket as usize + 1, InputOrdCounts::new_sparse);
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
        None
    }
}
