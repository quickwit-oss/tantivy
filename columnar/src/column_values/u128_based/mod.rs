use std::fmt::Debug;
use std::io;
use std::io::Write;
use std::ops::{Range, RangeInclusive};
use std::sync::Arc;

mod compact_space;
mod linear_runs;

use common::{BinarySerializable, OwnedBytes, VInt};
pub use compact_space::{CompactSpaceCompressor, CompactSpaceDecompressor};
use linear_runs::LinearRunsCompactU64;
pub(crate) use linear_runs::LinearRunsDecompressor;

use crate::column_values::monotonic_map_column;
use crate::column_values::monotonic_mapping::{
    StrictlyMonotonicMappingInverter, StrictlyMonotonicMappingToInternal,
};
use crate::iterable::Iterable;
use crate::{ColumnValues, MonotonicallyMappableToU128};

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) struct U128Header {
    pub num_vals: u32,
    pub codec_type: U128FastFieldCodecType,
}

impl BinarySerializable for U128Header {
    fn serialize<W: io::Write + ?Sized>(&self, writer: &mut W) -> io::Result<()> {
        VInt(self.num_vals as u64).serialize(writer)?;
        self.codec_type.serialize(writer)?;
        Ok(())
    }

    fn deserialize<R: io::Read>(reader: &mut R) -> io::Result<Self> {
        let num_vals = VInt::deserialize(reader)?.0 as u32;
        let codec_type = U128FastFieldCodecType::deserialize(reader)?;
        Ok(U128Header {
            num_vals,
            codec_type,
        })
    }
}

/// Serializes u128 values unconditionally with the legacy `CompactSpace` codec.
#[doc(hidden)]
pub fn serialize_column_values_u128_compact_space<T: MonotonicallyMappableToU128>(
    iterable: &dyn Iterable<T>,
    output: &mut impl io::Write,
) -> io::Result<()> {
    let compressor = CompactSpaceCompressor::train_from(
        iterable
            .boxed_iter()
            .map(MonotonicallyMappableToU128::to_u128),
    );
    let header = U128Header {
        num_vals: compressor.num_vals(),
        codec_type: U128FastFieldCodecType::CompactSpace,
    };
    header.serialize(output)?;
    compressor.compress_into(
        iterable
            .boxed_iter()
            .map(MonotonicallyMappableToU128::to_u128),
        output,
    )?;
    Ok(())
}

/// Serializes u128 values.
///
/// Uses `LinearRuns` when values consist of contiguous `+1` runs `(offset, count)`,
/// otherwise falls back to `CompactSpace`.
pub fn serialize_column_values_u128<T: MonotonicallyMappableToU128>(
    iterable: &dyn Iterable<T>,
    output: &mut impl io::Write,
) -> io::Result<()> {
    if let Some((runs, num_vals)) = linear_runs::detect_runs(
        iterable
            .boxed_iter()
            .map(MonotonicallyMappableToU128::to_u128),
    ) {
        let header = U128Header {
            num_vals,
            codec_type: U128FastFieldCodecType::LinearRuns,
        };
        header.serialize(output)?;
        linear_runs::serialize_runs(&runs, output)?;
        return Ok(());
    }

    serialize_column_values_u128_compact_space(iterable, output)
}

#[derive(PartialEq, Eq, PartialOrd, Ord, Debug, Clone, Copy)]
#[repr(u8)]
/// Available codecs to use to encode the u128 (via [`MonotonicallyMappableToU128`]) converted data.
pub(crate) enum U128FastFieldCodecType {
    /// This codec takes a large number space (u128) and reduces it to a compact number space, by
    /// removing the holes.
    CompactSpace = 1,
    /// Stores contiguous `+1` runs directly as `(offset: u128, count: u32)` pairs.
    LinearRuns = 2,
}

impl BinarySerializable for U128FastFieldCodecType {
    fn serialize<W: Write + ?Sized>(&self, wrt: &mut W) -> io::Result<()> {
        self.to_code().serialize(wrt)
    }

    fn deserialize<R: io::Read>(reader: &mut R) -> io::Result<Self> {
        let code = u8::deserialize(reader)?;
        let codec_type: Self = Self::from_code(code)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Unknown code `{code}.`"))?;
        Ok(codec_type)
    }
}

impl U128FastFieldCodecType {
    pub(crate) fn to_code(self) -> u8 {
        self as u8
    }

    pub(crate) fn from_code(code: u8) -> Option<Self> {
        match code {
            1 => Some(Self::CompactSpace),
            2 => Some(Self::LinearRuns),
            _ => None,
        }
    }
}

/// Returns the correct codec reader wrapped in the `Arc` for the data.
pub fn open_u128_mapped<T: MonotonicallyMappableToU128 + Debug>(
    mut bytes: OwnedBytes,
) -> io::Result<Arc<dyn ColumnValues<T>>> {
    let header = U128Header::deserialize(&mut bytes)?;
    let inverted: StrictlyMonotonicMappingInverter<StrictlyMonotonicMappingToInternal<T>> =
        StrictlyMonotonicMappingToInternal::<T>::new().into();
    match header.codec_type {
        U128FastFieldCodecType::CompactSpace => {
            let reader = CompactSpaceDecompressor::open(bytes)?;
            Ok(monotonic_map_column(reader, inverted))
        }
        U128FastFieldCodecType::LinearRuns => {
            let reader = LinearRunsDecompressor::open(bytes)?;
            if reader.num_vals() != header.num_vals {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "LinearRuns num_vals does not match U128Header",
                ));
            }
            Ok(monotonic_map_column(reader, inverted))
        }
    }
}

/// Represents the result of looking up a u128 value in the compact space.
///
/// If a value is outside the compact space, the next compact value is returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactHit {
    /// The value exists in the compact space
    Exact(u32),
    /// The value does not exist in the compact space, but the next higher value does
    Next(u32),
    /// The value is greater than the maximum compact value
    AfterLast,
}

enum CompactU64Inner {
    CompactSpace(CompactSpaceDecompressor),
    LinearRuns(LinearRunsCompactU64),
}

/// Exposes u128-encoded values in a monotonic compact u64 space.
///
/// This allows faster access to the values, as u64 is faster to work with than u128.
/// It also allows to handle u128 values like u64, via the `open_u64_lenient` as a uniform
/// access interface.
///
/// When converting from the internal u64 to u128 `compact_to_u128` can be used.
pub struct CompactU64Accessor(CompactU64Inner);

/// Deprecated alias for [`CompactU64Accessor`].
#[deprecated(note = "Renamed to `CompactU64Accessor`")]
pub type CompactSpaceU64Accessor = CompactU64Accessor;

impl CompactU64Accessor {
    pub(crate) fn open(data: OwnedBytes) -> io::Result<CompactU64Accessor> {
        Ok(CompactU64Accessor(CompactU64Inner::CompactSpace(
            CompactSpaceDecompressor::open(data)?,
        )))
    }

    pub(crate) fn open_linear_runs(data: OwnedBytes) -> io::Result<CompactU64Accessor> {
        Ok(CompactU64Accessor(CompactU64Inner::LinearRuns(
            LinearRunsCompactU64::open(data)?,
        )))
    }

    /// Convert a compact space value to u128
    pub fn compact_to_u128(&self, compact: u32) -> u128 {
        match &self.0 {
            CompactU64Inner::CompactSpace(d) => d.compact_to_u128(compact),
            CompactU64Inner::LinearRuns(d) => d.compact_to_u128(compact),
        }
    }

    /// Finds the next compact space value for a given u128 value.
    pub fn u128_to_next_compact(&self, value: u128) -> CompactHit {
        match &self.0 {
            CompactU64Inner::CompactSpace(d) => d.u128_to_next_compact(value),
            CompactU64Inner::LinearRuns(d) => d.u128_to_next_compact(value),
        }
    }
}

impl ColumnValues<u64> for CompactU64Accessor {
    #[inline]
    fn get_val(&self, doc: u32) -> u64 {
        match &self.0 {
            CompactU64Inner::CompactSpace(d) => d.get_compact(doc) as u64,
            CompactU64Inner::LinearRuns(d) => d.get_val(doc),
        }
    }

    fn min_value(&self) -> u64 {
        match &self.0 {
            CompactU64Inner::CompactSpace(d) => d.u128_to_compact(d.min_value()).unwrap() as u64,
            CompactU64Inner::LinearRuns(d) => d.min_value(),
        }
    }

    fn max_value(&self) -> u64 {
        match &self.0 {
            CompactU64Inner::CompactSpace(d) => d.u128_to_compact(d.max_value()).unwrap() as u64,
            CompactU64Inner::LinearRuns(d) => d.max_value(),
        }
    }

    fn num_vals(&self) -> u32 {
        match &self.0 {
            CompactU64Inner::CompactSpace(d) => ColumnValues::num_vals(d),
            CompactU64Inner::LinearRuns(d) => d.num_vals(),
        }
    }

    #[inline]
    fn iter(&self) -> Box<dyn Iterator<Item = u64> + '_> {
        match &self.0 {
            CompactU64Inner::CompactSpace(d) => Box::new(d.iter_compact().map(|el| el as u64)),
            CompactU64Inner::LinearRuns(d) => d.iter(),
        }
    }

    #[inline]
    fn get_row_ids_for_value_range(
        &self,
        value_range: RangeInclusive<u64>,
        position_range: Range<u32>,
        positions: &mut Vec<u32>,
    ) {
        match &self.0 {
            CompactU64Inner::CompactSpace(d) => {
                let value_range = d.compact_to_u128(*value_range.start() as u32)
                    ..=d.compact_to_u128(*value_range.end() as u32);
                d.get_row_ids_for_value_range(value_range, position_range, positions)
            }
            CompactU64Inner::LinearRuns(d) => {
                d.get_row_ids_for_value_range(value_range, position_range, positions)
            }
        }
    }
}

/// Returns the u64 representation of the u128 data.
/// The internal representation of the data as u64 is useful for faster processing.
///
/// In order to convert to u128 back cast to `CompactU64Accessor` and call
/// `compact_to_u128`.
///
/// # Notice
/// In case there are new codecs added, check for usages of `CompactSpaceDecompressorU64` and
/// also handle the new codecs.
pub fn open_u128_as_compact_u64(mut bytes: OwnedBytes) -> io::Result<Arc<dyn ColumnValues<u64>>> {
    let header = U128Header::deserialize(&mut bytes)?;
    let reader = match header.codec_type {
        U128FastFieldCodecType::CompactSpace => CompactU64Accessor::open(bytes)?,
        U128FastFieldCodecType::LinearRuns => {
            let accessor = CompactU64Accessor::open_linear_runs(bytes)?;
            if accessor.num_vals() != header.num_vals {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "LinearRuns num_vals does not match U128Header",
                ));
            }
            accessor
        }
    };
    Ok(Arc::new(reader))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::column_values::CodecType;
    use crate::column_values::u64_based::{
        ALL_U64_CODEC_TYPES, serialize_and_load_u64_based_column_values,
        serialize_u64_based_column_values,
    };

    #[test]
    fn test_serialize_deserialize_u128_header() {
        let original = U128Header {
            num_vals: 11,
            codec_type: U128FastFieldCodecType::CompactSpace,
        };
        let mut out = Vec::new();
        original.serialize(&mut out).unwrap();
        let restored = U128Header::deserialize(&mut &out[..]).unwrap();
        assert_eq!(restored, original);
    }

    #[test]
    fn test_serialize_deserialize() {
        let original = [1u64, 5u64, 10u64];
        let restored: Vec<u64> =
            serialize_and_load_u64_based_column_values(&&original[..], &ALL_U64_CODEC_TYPES)
                .iter()
                .collect();
        assert_eq!(&restored, &original[..]);
    }

    #[test]
    fn test_fastfield_bool_size_bitwidth_1() {
        let mut buffer = Vec::new();
        serialize_u64_based_column_values::<bool>(
            &&[false, true][..],
            &ALL_U64_CODEC_TYPES,
            &mut buffer,
        )
        .unwrap();
        // TODO put the header as a footer so that it serves as a padding.
        // 5 bytes of header, 1 byte of value, 7 bytes of padding.
        assert_eq!(buffer.len(), 5 + 1);
    }

    #[test]
    fn test_fastfield_bool_bit_size_bitwidth_0() {
        let mut buffer = Vec::new();
        serialize_u64_based_column_values::<bool>(
            &&[false, true][..],
            &ALL_U64_CODEC_TYPES,
            &mut buffer,
        )
        .unwrap();
        // 6 bytes of header, 0 bytes of value, 7 bytes of padding.
        assert_eq!(buffer.len(), 6);
    }

    #[test]
    fn test_fastfield_gcd() {
        let mut buffer = Vec::new();
        let vals: Vec<u64> = (0..80).map(|val| (val % 7) * 1_000u64).collect();
        serialize_u64_based_column_values(&&vals[..], &[CodecType::Bitpacked], &mut buffer)
            .unwrap();
        // Values are stored over 3 bits.
        assert_eq!(buffer.len(), 6 + (3 * 80 / 8));
    }

    #[test]
    fn test_u128_linear_runs_merged_segments() {
        // 60 merged segments × 100,000 sequential u128 IDs = 6,000,000 values.
        const NUM_SEGMENTS: usize = 60;
        const DOCS_PER_SEG: u32 = 100_000;
        let bases: Vec<u128> = (0..NUM_SEGMENTS)
            .map(|i| {
                let h = (i as u128 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835u128)
                    ^ 0xD1B5_4A32_D192_ED03_1234_5678_9ABC_DEF0u128;
                h & !(1u128 << 127)
            })
            .collect();

        struct MergedSegments {
            bases: Vec<u128>,
            docs_per_seg: u32,
        }
        impl Iterable<u128> for MergedSegments {
            fn boxed_iter(&self) -> Box<dyn Iterator<Item = u128> + '_> {
                let n = self.docs_per_seg as u128;
                Box::new(self.bases.iter().flat_map(move |&b| b..b + n))
            }
        }

        let mut out = Vec::new();
        serialize_column_values_u128(
            &MergedSegments {
                bases: bases.clone(),
                docs_per_seg: DOCS_PER_SEG,
            },
            &mut out,
        )
        .unwrap();

        // 60 × (16 B offset + 3 B VInt count) ≈ 1.15 KB for 6,000,000 u128 values!
        assert!(
            out.len() < 1_500,
            "expected < 1.5 KB for 60 runs, got {} bytes",
            out.len()
        );
        let hdr = U128Header::deserialize(&mut &out[..]).unwrap();
        assert_eq!(hdr.codec_type, U128FastFieldCodecType::LinearRuns);
        assert_eq!(hdr.num_vals, NUM_SEGMENTS as u32 * DOCS_PER_SEG);

        let raw = OwnedBytes::new(out);
        let col = open_u128_mapped::<u128>(raw.clone()).unwrap();
        assert_eq!(col.num_vals(), NUM_SEGMENTS as u32 * DOCS_PER_SEG);

        let mut hits = Vec::new();
        for (seg_idx, &base) in bases.iter().enumerate() {
            let offset = (seg_idx as u32 * 1337) % DOCS_PER_SEG;
            let expected_row = seg_idx as u32 * DOCS_PER_SEG + offset;
            let expected_val = base + offset as u128;

            assert_eq!(col.get_val(expected_row), expected_val);

            hits.clear();
            col.get_row_ids_for_value_range(
                expected_val..=expected_val,
                0..col.num_vals(),
                &mut hits,
            );
            assert_eq!(hits, vec![expected_row]);
        }

        hits.clear();
        col.get_row_ids_for_value_range(0..=0, 0..col.num_vals(), &mut hits);
        assert!(hits.is_empty());

        let u64_col = open_u128_as_compact_u64(raw).unwrap();
        let accessor = u64_col
            .downcast_arc::<CompactU64Accessor>()
            .ok()
            .expect("must downcast to CompactU64Accessor");
        let compact = accessor.get_val(DOCS_PER_SEG + 42) as u32;
        assert_eq!(accessor.compact_to_u128(compact), bases[1] + 42);
    }

    #[test]
    fn test_u128_linear_runs_overlapping_and_max_boundary() {
        let mut vals = Vec::new();
        vals.extend(1_000u128..1_200);
        vals.extend(1_100u128..1_300);
        vals.extend((u128::MAX - 150)..=u128::MAX);
        vals.extend(50u128..250);

        let mut out = Vec::new();
        serialize_column_values_u128(&&vals[..], &mut out).unwrap();
        let hdr = U128Header::deserialize(&mut &out[..]).unwrap();
        assert_eq!(hdr.codec_type, U128FastFieldCodecType::LinearRuns);

        let col = open_u128_mapped::<u128>(OwnedBytes::new(out)).unwrap();
        assert_eq!(col.iter().collect::<Vec<_>>(), vals);

        let mut hits = Vec::new();
        col.get_row_ids_for_value_range(1_120..=1_120, 0..col.num_vals(), &mut hits);
        assert_eq!(hits, vec![120, 220]);

        hits.clear();
        col.get_row_ids_for_value_range(200..=1_120, 0..col.num_vals(), &mut hits);
        let expected: Vec<u32> = vals
            .iter()
            .enumerate()
            .filter(|&(_, v)| (200..=1_120).contains(v))
            .map(|(i, _)| i as u32)
            .collect();
        assert_eq!(hits, expected);
    }

    #[test]
    fn test_u128_non_linear_falls_back_to_compact_space() {
        let vals: Vec<u128> = (0..100u128).map(|i| i * 1_000_000).collect();
        let mut out = Vec::new();
        serialize_column_values_u128(&&vals[..], &mut out).unwrap();
        let hdr = U128Header::deserialize(&mut &out[..]).unwrap();
        assert_eq!(hdr.codec_type, U128FastFieldCodecType::CompactSpace);
        let col = open_u128_mapped::<u128>(OwnedBytes::new(out)).unwrap();
        assert_eq!(col.iter().collect::<Vec<_>>(), vals);
    }

    #[test]
    fn test_u128_linear_runs_compact_u64_range_edge_cases() {
        // Includes a run ending at u128::MAX to catch overflow on out-of-bounds compact ranges.
        let mut vals = Vec::new();
        vals.extend(1_000u128..1_200);
        vals.extend((u128::MAX - 199)..=u128::MAX);
        let mut out = Vec::new();
        serialize_column_values_u128(&&vals[..], &mut out).unwrap();
        let u64_col = open_u128_as_compact_u64(OwnedBytes::new(out)).unwrap();
        let accessor = u64_col.downcast_arc::<CompactU64Accessor>().ok().unwrap();

        // 0..=u64::MAX must clamp cleanly without panicking or truncating.
        let mut hits = Vec::new();
        accessor.get_row_ids_for_value_range(0..=u64::MAX, 0..accessor.num_vals(), &mut hits);
        assert_eq!(hits, (0..vals.len() as u32).collect::<Vec<_>>());

        // 0..=0 and values above max_compact / u32::MAX return empty.
        hits.clear();
        accessor.get_row_ids_for_value_range(0..=0, 0..accessor.num_vals(), &mut hits);
        assert!(hits.is_empty());

        hits.clear();
        accessor.get_row_ids_for_value_range(
            (1u64 << 32)..=((1u64 << 32) + 50),
            0..accessor.num_vals(),
            &mut hits,
        );
        assert!(hits.is_empty());

        hits.clear();
        accessor.get_row_ids_for_value_range(
            (accessor.max_value() + 1)..=u64::MAX,
            0..accessor.num_vals(),
            &mut hits,
        );
        assert!(hits.is_empty());

        // u128_to_next_compact covers Exact, Next (before & between), and AfterLast.
        assert_eq!(accessor.u128_to_next_compact(500), CompactHit::Next(1));
        assert_eq!(accessor.u128_to_next_compact(1_000), CompactHit::Exact(1));
        assert_eq!(accessor.u128_to_next_compact(5_000), CompactHit::Next(201));
        assert_eq!(
            accessor.u128_to_next_compact(u128::MAX),
            CompactHit::Exact(400)
        );
    }

    #[test]
    fn test_u128_linear_runs_corrupt_bytes_rejected() {
        // 1. Huge VInt run count must fail InvalidData without OOM.
        let mut bad = Vec::new();
        U128Header {
            num_vals: 1,
            codec_type: U128FastFieldCodecType::LinearRuns,
        }
        .serialize(&mut bad)
        .unwrap();
        VInt(u64::MAX).serialize(&mut bad).unwrap();
        assert!(open_u128_mapped::<u128>(OwnedBytes::new(bad)).is_err());

        // 2. Trailing bytes rejected.
        let vals: Vec<u128> = (10u128..200).collect();
        let mut with_trailing = Vec::new();
        serialize_column_values_u128(&&vals[..], &mut with_trailing).unwrap();
        with_trailing.push(0xAA);
        assert!(open_u128_mapped::<u128>(OwnedBytes::new(with_trailing)).is_err());

        // 3. Header num_vals mismatch rejected on both open paths.
        let mut mismatch = Vec::new();
        U128Header {
            num_vals: 999,
            codec_type: U128FastFieldCodecType::LinearRuns,
        }
        .serialize(&mut mismatch)
        .unwrap();
        linear_runs::serialize_runs(&[(10u128, 200)], &mut mismatch).unwrap();
        assert!(open_u128_mapped::<u128>(OwnedBytes::new(mismatch.clone())).is_err());
        assert!(open_u128_as_compact_u64(OwnedBytes::new(mismatch)).is_err());
    }
}
