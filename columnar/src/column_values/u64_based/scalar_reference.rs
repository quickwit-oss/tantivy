//! The u64 column serializer as it was before block-wise encoding, kept as the oracle of the
//! byte-parity tests: per-value boxed iterator, per-value `StatsCollector::collect` and dyn
//! estimator `collect`, per-value `BitPacker::write`.
//!
//! `serialize_u64_based_column_values` routes to it while a test holds a
//! [`ScalarReferenceGuard`], so the whole writer and merge paths can be run both ways and their
//! output compared byte for byte.

use std::cell::Cell;
use std::io;
use std::io::Write;

use common::BinarySerializable;

use super::bitpacked::BitpackedCodecEstimator;
use super::blockwise_linear::BlockwiseLinearEstimator;
use super::linear::LinearCodecEstimator;
use super::{CodecType, ColumnCodecEstimator, StatsCollector, bitpacked, blockwise_linear};
use crate::MonotonicallyMappableToU64;
use crate::iterable::Iterable;

thread_local! {
    static USE_SCALAR_REFERENCE: Cell<bool> = const { Cell::new(false) };
}

/// While alive, `serialize_u64_based_column_values` on this thread uses the scalar reference.
pub(crate) struct ScalarReferenceGuard(());

impl ScalarReferenceGuard {
    pub(crate) fn new() -> Self {
        USE_SCALAR_REFERENCE.with(|flag| flag.set(true));
        ScalarReferenceGuard(())
    }
}

impl Drop for ScalarReferenceGuard {
    fn drop(&mut self) {
        USE_SCALAR_REFERENCE.with(|flag| flag.set(false));
    }
}

pub(crate) fn use_scalar_reference() -> bool {
    USE_SCALAR_REFERENCE.with(|flag| flag.get())
}

enum ReferenceEstimator {
    Bitpacked(BitpackedCodecEstimator),
    Linear(LinearCodecEstimator),
    BlockwiseLinear(BlockwiseLinearEstimator),
}

impl ReferenceEstimator {
    fn new(codec_type: CodecType) -> Self {
        match codec_type {
            CodecType::Bitpacked => Self::Bitpacked(Default::default()),
            CodecType::Linear => Self::Linear(Default::default()),
            CodecType::BlockwiseLinear => Self::BlockwiseLinear(Default::default()),
        }
    }

    fn as_dyn(&mut self) -> &mut dyn ColumnCodecEstimator {
        match self {
            Self::Bitpacked(estimator) => estimator,
            Self::Linear(estimator) => estimator,
            Self::BlockwiseLinear(estimator) => estimator,
        }
    }
}

/// `serialize_u64_based_column_values` before block-wise encoding.
pub(crate) fn serialize_u64_based_column_values_scalar<T: MonotonicallyMappableToU64>(
    vals: &dyn Iterable<T>,
    codec_types: &[CodecType],
    wrt: &mut dyn Write,
) -> io::Result<()> {
    let mut stats_collector = StatsCollector::default();
    let mut estimators: Vec<(CodecType, ReferenceEstimator)> =
        Vec::with_capacity(codec_types.len());
    for &codec_type in codec_types {
        estimators.push((codec_type, ReferenceEstimator::new(codec_type)));
    }
    for val in vals.boxed_iter() {
        let val_u64 = val.to_u64();
        stats_collector.collect(val_u64);
        for (_, estimator) in &mut estimators {
            estimator.as_dyn().collect(val_u64);
        }
    }
    for (_, estimator) in &mut estimators {
        estimator.as_dyn().finalize();
    }
    let stats = stats_collector.stats();
    let (_, best_codec, mut best_codec_estimator) = estimators
        .into_iter()
        .flat_map(|(codec_type, mut estimator)| {
            let num_bytes = estimator.as_dyn().estimate(&stats)?;
            Some((num_bytes, codec_type, estimator))
        })
        .min_by_key(|(num_bytes, _, _)| *num_bytes)
        .ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "No available applicable codec.")
        })?;
    best_codec.to_code().serialize(wrt)?;
    let mut vals_u64 = vals.boxed_iter().map(MonotonicallyMappableToU64::to_u64);
    match &mut best_codec_estimator {
        ReferenceEstimator::Bitpacked(_) => {
            bitpacked::serialize_scalar_reference(&stats, &mut vals_u64, wrt)?
        }
        ReferenceEstimator::Linear(estimator) => {
            estimator.serialize_scalar_reference(&stats, &mut vals_u64, wrt)?
        }
        ReferenceEstimator::BlockwiseLinear(_) => {
            blockwise_linear::serialize_scalar_reference(&stats, vals_u64, wrt)?
        }
    }
    Ok(())
}
