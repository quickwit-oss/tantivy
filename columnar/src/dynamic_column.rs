use std::collections::HashMap;
use std::net::Ipv6Addr;
use std::ops::{Range, RangeInclusive};
use std::sync::{Arc, RwLock, Weak};
use std::{fmt, io};

use common::file_slice::FileSlice;
use common::{ByteCount, DateTime, OwnedBytes};
use serde::{Deserialize, Serialize};

use crate::column::{
    BytesColumn, Column, DictionaryEncodedBytesColumn, DictionaryEncodedStrColumn, StrColumn,
};
#[cfg(feature = "plain_codec")]
use crate::column::{PlainBytesColumn, PlainStrColumn};
use crate::column_values::{
    CompactSpaceDecompressor, CompactSpaceU64Accessor, MonotonicallyMappableToU128,
    StrictlyMonotonicFn, monotonic_map_column,
};
use crate::columnar::{ColumnType, ColumnTypeAndCodec, StrColumnCodec};
use crate::{Cardinality, ColumnIndex, ColumnValues, NumericalType, Version};

#[derive(Clone)]
pub enum DynamicColumn {
    Bool(Column<bool>),
    I64(Column<i64>),
    U64(Column<u64>),
    F64(Column<f64>),
    IpAddr(Column<Ipv6Addr>),
    DateTime(Column<DateTime>),
    /// A `Bytes` column, in either codec.
    Bytes(BytesColumn),
    /// A `Str` column, in either codec.
    Str(StrColumn),
}

impl fmt::Debug for DynamicColumn {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "[{} {} |", self.get_cardinality(), self.column_type())?;
        match self {
            DynamicColumn::Bool(col) => write!(f, " {col:?}")?,
            DynamicColumn::I64(col) => write!(f, " {col:?}")?,
            DynamicColumn::U64(col) => write!(f, " {col:?}")?,
            DynamicColumn::F64(col) => write!(f, "{col:?}")?,
            DynamicColumn::IpAddr(col) => write!(f, "{col:?}")?,
            DynamicColumn::DateTime(col) => write!(f, "{col:?}")?,
            DynamicColumn::Bytes(col) => write!(f, "{col:?}")?,
            DynamicColumn::Str(col) => write!(f, "{col:?}")?,
        }
        write!(f, "]")
    }
}

impl DynamicColumn {
    pub fn column_index(&self) -> &ColumnIndex {
        match self {
            DynamicColumn::Bool(c) => &c.index,
            DynamicColumn::I64(c) => &c.index,
            DynamicColumn::U64(c) => &c.index,
            DynamicColumn::F64(c) => &c.index,
            DynamicColumn::IpAddr(c) => &c.index,
            DynamicColumn::DateTime(c) => &c.index,
            DynamicColumn::Bytes(c) => c.column_index(),
            DynamicColumn::Str(c) => c.column_index(),
        }
    }

    /// Consumes the dynamic column and returns its underlying column index.
    pub fn into_column_index(self) -> ColumnIndex {
        match self {
            DynamicColumn::Bool(c) => c.index,
            DynamicColumn::I64(c) => c.index,
            DynamicColumn::U64(c) => c.index,
            DynamicColumn::F64(c) => c.index,
            DynamicColumn::IpAddr(c) => c.index,
            DynamicColumn::DateTime(c) => c.index,
            DynamicColumn::Bytes(c) => c.into_column_index(),
            DynamicColumn::Str(c) => c.into_column_index(),
        }
    }

    pub fn get_cardinality(&self) -> Cardinality {
        self.column_index().get_cardinality()
    }

    pub fn num_values(&self) -> u32 {
        match self {
            DynamicColumn::Bool(c) => c.values.num_vals(),
            DynamicColumn::I64(c) => c.values.num_vals(),
            DynamicColumn::U64(c) => c.values.num_vals(),
            DynamicColumn::F64(c) => c.values.num_vals(),
            DynamicColumn::IpAddr(c) => c.values.num_vals(),
            DynamicColumn::DateTime(c) => c.values.num_vals(),
            DynamicColumn::Bytes(c) => c.num_values(),
            DynamicColumn::Str(c) => c.num_values(),
        }
    }

    pub fn column_type(&self) -> ColumnType {
        match self {
            DynamicColumn::Bool(_) => ColumnType::Bool,
            DynamicColumn::I64(_) => ColumnType::I64,
            DynamicColumn::U64(_) => ColumnType::U64,
            DynamicColumn::F64(_) => ColumnType::F64,
            DynamicColumn::IpAddr(_) => ColumnType::IpAddr,
            DynamicColumn::DateTime(_) => ColumnType::DateTime,
            DynamicColumn::Bytes(_) => ColumnType::Bytes,
            DynamicColumn::Str(_) => ColumnType::Str,
        }
    }

    /// Returns the codec of `Str` and `Bytes` columns, and `None` for other column types.
    pub fn str_codec(&self) -> Option<StrColumnCodec> {
        match self {
            DynamicColumn::Bytes(column) => Some(column.codec()),
            DynamicColumn::Str(column) => Some(column.codec()),
            DynamicColumn::Bool(_)
            | DynamicColumn::I64(_)
            | DynamicColumn::U64(_)
            | DynamicColumn::F64(_)
            | DynamicColumn::IpAddr(_)
            | DynamicColumn::DateTime(_) => None,
        }
    }

    pub fn coerce_numerical(self, target_numerical_type: NumericalType) -> Option<Self> {
        match target_numerical_type {
            NumericalType::I64 => self.coerce_to_i64(),
            NumericalType::U64 => self.coerce_to_u64(),
            NumericalType::F64 => self.coerce_to_f64(),
        }
    }

    pub fn is_numerical(&self) -> bool {
        self.column_type().numerical_type().is_some()
    }

    pub fn is_f64(&self) -> bool {
        self.column_type().numerical_type() == Some(NumericalType::F64)
    }
    pub fn is_i64(&self) -> bool {
        self.column_type().numerical_type() == Some(NumericalType::I64)
    }
    pub fn is_u64(&self) -> bool {
        self.column_type().numerical_type() == Some(NumericalType::U64)
    }

    fn coerce_to_f64(self) -> Option<DynamicColumn> {
        match self {
            DynamicColumn::I64(column) => Some(DynamicColumn::F64(Column {
                index: column.index,
                values: monotonic_map_column(column.values, MapI64ToF64),
            })),
            DynamicColumn::U64(column) => Some(DynamicColumn::F64(Column {
                index: column.index,
                values: monotonic_map_column(column.values, MapU64ToF64),
            })),
            DynamicColumn::F64(_) => Some(self),
            _ => None,
        }
    }
    fn coerce_to_i64(self) -> Option<DynamicColumn> {
        match self {
            DynamicColumn::U64(column) => {
                if column.max_value() > i64::MAX as u64 {
                    return None;
                }
                Some(DynamicColumn::I64(Column {
                    index: column.index,
                    values: monotonic_map_column(column.values, MapU64ToI64),
                }))
            }
            DynamicColumn::I64(_) => Some(self),
            _ => None,
        }
    }
    fn coerce_to_u64(self) -> Option<DynamicColumn> {
        match self {
            DynamicColumn::I64(column) => {
                if column.min_value() < 0 {
                    return None;
                }
                Some(DynamicColumn::U64(Column {
                    index: column.index,
                    values: monotonic_map_column(column.values, MapI64ToU64),
                }))
            }
            DynamicColumn::U64(_) => Some(self),
            _ => None,
        }
    }
}

struct MapI64ToF64;
impl StrictlyMonotonicFn<i64, f64> for MapI64ToF64 {
    #[inline(always)]
    fn mapping(&self, inp: i64) -> f64 {
        inp as f64
    }
    #[inline(always)]
    fn inverse(&self, out: f64) -> i64 {
        out as i64
    }
}

struct MapU64ToF64;
impl StrictlyMonotonicFn<u64, f64> for MapU64ToF64 {
    #[inline(always)]
    fn mapping(&self, inp: u64) -> f64 {
        inp as f64
    }
    #[inline(always)]
    fn inverse(&self, out: f64) -> u64 {
        out as u64
    }
}

struct MapU64ToI64;
impl StrictlyMonotonicFn<u64, i64> for MapU64ToI64 {
    #[inline(always)]
    fn mapping(&self, inp: u64) -> i64 {
        inp as i64
    }
    #[inline(always)]
    fn inverse(&self, out: i64) -> u64 {
        out as u64
    }
}

struct MapI64ToU64;
impl StrictlyMonotonicFn<i64, u64> for MapI64ToU64 {
    #[inline(always)]
    fn mapping(&self, inp: i64) -> u64 {
        inp as u64
    }
    #[inline(always)]
    fn inverse(&self, out: u64) -> i64 {
        out as i64
    }
}

macro_rules! static_dynamic_conversions {
    ($typ:ty, $enum_name:ident) => {
        impl From<DynamicColumn> for Option<$typ> {
            fn from(dynamic_column: DynamicColumn) -> Option<$typ> {
                if let DynamicColumn::$enum_name(col) = dynamic_column {
                    Some(col)
                } else {
                    None
                }
            }
        }

        impl From<$typ> for DynamicColumn {
            fn from(typed_column: $typ) -> Self {
                DynamicColumn::$enum_name(typed_column)
            }
        }
    };
}

static_dynamic_conversions!(Column<bool>, Bool);
static_dynamic_conversions!(Column<u64>, U64);
static_dynamic_conversions!(Column<i64>, I64);
static_dynamic_conversions!(Column<f64>, F64);
static_dynamic_conversions!(Column<DateTime>, DateTime);
static_dynamic_conversions!(StrColumn, Str);
static_dynamic_conversions!(BytesColumn, Bytes);
static_dynamic_conversions!(Column<Ipv6Addr>, IpAddr);

/// Conversions between `DynamicColumn` and the column type of one codec of `Str` or `Bytes`.
///
/// The conversion to `Option<$typ>` returns `None` for a column with the same column type and
/// the other codec.
macro_rules! codec_dynamic_conversions {
    ($typ:ty, $enum_name:ident, $codec_enum:ident, $codec_variant:ident) => {
        impl From<DynamicColumn> for Option<$typ> {
            fn from(dynamic_column: DynamicColumn) -> Option<$typ> {
                if let DynamicColumn::$enum_name($codec_enum::$codec_variant(col)) = dynamic_column
                {
                    Some(col)
                } else {
                    None
                }
            }
        }

        impl From<$typ> for DynamicColumn {
            fn from(typed_column: $typ) -> Self {
                DynamicColumn::$enum_name($codec_enum::$codec_variant(typed_column))
            }
        }
    };
}

codec_dynamic_conversions!(
    DictionaryEncodedStrColumn,
    Str,
    StrColumn,
    DictionaryEncoded
);
codec_dynamic_conversions!(
    DictionaryEncodedBytesColumn,
    Bytes,
    BytesColumn,
    DictionaryEncoded
);
#[cfg(feature = "plain_codec")]
codec_dynamic_conversions!(PlainStrColumn, Str, StrColumn, Plain);
#[cfg(feature = "plain_codec")]
codec_dynamic_conversions!(PlainBytesColumn, Bytes, BytesColumn, Plain);

/// Decoded IP column shared across concurrent readers (such as multiple IP range queries or
/// aggregations on the same segment) while at least one handle remains alive.
pub(crate) struct CachedIpColumn {
    pub(crate) index: ColumnIndex,
    pub(crate) decompressor: CompactSpaceDecompressor,
}

impl ColumnValues<Ipv6Addr> for CachedIpColumn {
    #[inline]
    fn get_val(&self, idx: u32) -> Ipv6Addr {
        Ipv6Addr::from_u128(self.decompressor.get(idx))
    }

    fn min_value(&self) -> Ipv6Addr {
        Ipv6Addr::from_u128(self.decompressor.min_value())
    }

    fn max_value(&self) -> Ipv6Addr {
        Ipv6Addr::from_u128(self.decompressor.max_value())
    }

    fn num_vals(&self) -> u32 {
        self.decompressor.num_vals()
    }

    #[inline]
    fn iter(&self) -> Box<dyn Iterator<Item = Ipv6Addr> + '_> {
        Box::new(ColumnValues::<u128>::iter(&self.decompressor).map(Ipv6Addr::from_u128))
    }

    #[inline]
    fn get_row_ids_for_value_range(
        &self,
        value_range: RangeInclusive<Ipv6Addr>,
        position_range: Range<u32>,
        positions: &mut Vec<u32>,
    ) {
        let u128_range = value_range.start().to_u128()..=value_range.end().to_u128();
        self.decompressor
            .get_row_ids_for_value_range(u128_range, position_range, positions);
    }
}

/// Per-`ColumnarReader` cache of currently live decoded IP columns, keyed by column byte range.
///
/// Entries are held weakly so decoded `CompactSpace` tables are freed as soon as the last caller
/// drops its column handle.
#[derive(Default)]
pub(crate) struct IpColumnCache(RwLock<HashMap<Range<u64>, Weak<CachedIpColumn>>>);

impl fmt::Debug for IpColumnCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IpColumnCache").finish_non_exhaustive()
    }
}

impl IpColumnCache {
    fn get_or_open(
        &self,
        key: Range<u64>,
        open: impl FnOnce() -> io::Result<CachedIpColumn>,
    ) -> io::Result<Arc<CachedIpColumn>> {
        {
            let guard = self.0.read().unwrap_or_else(|e| e.into_inner());
            if let Some(cached) = guard.get(&key).and_then(Weak::upgrade) {
                return Ok(cached);
            }
        }
        let mut guard = self.0.write().unwrap_or_else(|e| e.into_inner());
        if let Some(cached) = guard.get(&key).and_then(Weak::upgrade) {
            return Ok(cached);
        }
        guard.retain(|_, weak| weak.strong_count() > 0);
        let cached = Arc::new(open()?);
        guard.insert(key, Arc::downgrade(&cached));
        Ok(cached)
    }
}

#[derive(Clone, Debug)]
pub struct DynamicColumnHandle {
    pub(crate) file_slice: FileSlice,
    pub(crate) column_type_and_codec: ColumnTypeAndCodec,
    pub(crate) format_version: Version,
    pub(crate) ip_column_cache: Option<(Range<u64>, Arc<IpColumnCache>)>,
}

fn plain_column_has_no_u64_representation() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "a plain-encoded column has no term ordinals and cannot be read as u64",
    )
}

impl DynamicColumnHandle {
    fn open_cached_ip_column(&self) -> io::Result<Arc<CachedIpColumn>> {
        let open = || {
            let column_bytes = self.file_slice.read_bytes()?;
            let (index, decompressor) =
                crate::column::open_column_u128_parts(column_bytes, self.format_version)?;
            Ok(CachedIpColumn {
                index,
                decompressor,
            })
        };
        match &self.ip_column_cache {
            Some((range, cache)) => cache.get_or_open(range.clone(), open),
            None => Ok(Arc::new(open()?)),
        }
    }

    // TODO rename load
    pub fn open(&self) -> io::Result<DynamicColumn> {
        if self.column_type() == ColumnType::IpAddr {
            let cached = self.open_cached_ip_column()?;
            return Ok(DynamicColumn::IpAddr(Column {
                index: cached.index.clone(),
                values: cached,
            }));
        }
        // Only the metadata of a plain column is read: its blocks are read lazily.
        #[cfg(feature = "plain_codec")]
        match self.column_type_and_codec {
            ColumnTypeAndCodec::Str(StrColumnCodec::Plain) => {
                let plain_column =
                    PlainBytesColumn::open(self.file_slice.clone(), self.format_version)?;
                return Ok(DynamicColumn::Str(StrColumn::Plain(PlainStrColumn::wrap(
                    plain_column,
                ))));
            }
            ColumnTypeAndCodec::Bytes(StrColumnCodec::Plain) => {
                let plain_column =
                    PlainBytesColumn::open(self.file_slice.clone(), self.format_version)?;
                return Ok(DynamicColumn::Bytes(BytesColumn::Plain(plain_column)));
            }
            _ => {}
        }
        #[cfg(not(feature = "plain_codec"))]
        assert!(
            !self.column_type_and_codec.is_plain(),
            "opening a plain-encoded column requires the `plain_codec` feature"
        );
        let column_bytes: OwnedBytes = self.file_slice.read_bytes()?;
        self.open_internal(column_bytes)
    }

    /// Returns the codec of `Str` and `Bytes` columns, and `None` for other column types.
    pub fn str_codec(&self) -> Option<StrColumnCodec> {
        self.column_type_and_codec.str_codec()
    }

    #[doc(hidden)]
    pub fn file_slice(&self) -> &FileSlice {
        &self.file_slice
    }

    /// Returns the `u64` fast field reader reader associated with `fields` of types
    /// Str, u64, i64, f64, bool, ip, or datetime.
    ///
    /// Notice that for IpAddr, the fastfield reader will return the u64 representation of the
    /// IpAddr.
    /// In order to convert to u128 back cast to `CompactSpaceU64Accessor` and call
    /// `compact_to_u128`.
    ///
    /// If not, the fastfield reader will returns the u64-value associated with the original
    /// FastValue.
    ///
    /// Plain-encoded columns have no `u64` representation: this method returns an
    /// `InvalidInput` error for them.
    pub fn open_u64_lenient(&self) -> io::Result<Option<Column<u64>>> {
        if self.column_type_and_codec.is_plain() {
            return Err(plain_column_has_no_u64_representation());
        }
        match self.column_type() {
            ColumnType::IpAddr => {
                let cached = self.open_cached_ip_column()?;
                Ok(Some(Column {
                    index: cached.index.clone(),
                    values: Arc::new(CompactSpaceU64Accessor::from_cached(cached)),
                }))
            }
            ColumnType::Str | ColumnType::Bytes => {
                let column_bytes = self.file_slice.read_bytes()?;
                let column: DictionaryEncodedBytesColumn =
                    crate::column::open_dictionary_encoded_column_bytes(
                        column_bytes,
                        self.format_version,
                    )?;
                Ok(Some(column.term_ord_column))
            }
            ColumnType::Bool
            | ColumnType::I64
            | ColumnType::U64
            | ColumnType::F64
            | ColumnType::DateTime => {
                let column_bytes = self.file_slice.read_bytes()?;
                let column =
                    crate::column::open_column_u64::<u64>(column_bytes, self.format_version)?;
                Ok(Some(column))
            }
        }
    }

    fn open_internal(&self, column_bytes: OwnedBytes) -> io::Result<DynamicColumn> {
        let dynamic_column: DynamicColumn = match self.column_type() {
            ColumnType::Bytes => crate::column::open_dictionary_encoded_column_bytes(
                column_bytes,
                self.format_version,
            )?
            .into(),
            ColumnType::Str => {
                crate::column::open_column_str(column_bytes, self.format_version)?.into()
            }
            ColumnType::I64 => {
                crate::column::open_column_u64::<i64>(column_bytes, self.format_version)?.into()
            }
            ColumnType::U64 => {
                crate::column::open_column_u64::<u64>(column_bytes, self.format_version)?.into()
            }
            ColumnType::F64 => {
                crate::column::open_column_u64::<f64>(column_bytes, self.format_version)?.into()
            }
            ColumnType::Bool => {
                crate::column::open_column_u64::<bool>(column_bytes, self.format_version)?.into()
            }
            ColumnType::IpAddr => {
                crate::column::open_column_u128::<Ipv6Addr>(column_bytes, self.format_version)?
                    .into()
            }
            ColumnType::DateTime => {
                crate::column::open_column_u64::<DateTime>(column_bytes, self.format_version)?
                    .into()
            }
        };
        Ok(dynamic_column)
    }

    pub fn num_bytes(&self) -> ByteCount {
        self.file_slice.num_bytes()
    }

    /// Legacy helper returning the column space usage.
    pub fn column_and_dictionary_num_bytes(&self) -> io::Result<ColumnSpaceUsage> {
        self.space_usage()
    }

    /// Return the space usage of the column, optionally broken down by dictionary and column
    /// values.
    ///
    /// For dictionary encoded columns (strings and bytes), this splits the total footprint into
    /// the dictionary and the remaining column data (including index and values).
    /// For plain-encoded string and bytes columns, and for all other column types, the dictionary
    /// size is `None` and the column size equals the total bytes.
    pub fn space_usage(&self) -> io::Result<ColumnSpaceUsage> {
        let total_num_bytes = self.num_bytes();
        let dynamic_column = self.open()?;
        let dictionary_num_bytes = match &dynamic_column {
            DynamicColumn::Bytes(BytesColumn::DictionaryEncoded(bytes_column)) => {
                bytes_column.dictionary().num_bytes()
            }
            DynamicColumn::Str(StrColumn::DictionaryEncoded(str_column)) => {
                str_column.dictionary().num_bytes()
            }
            _ => {
                return Ok(ColumnSpaceUsage::new(self.num_bytes(), None));
            }
        };
        assert!(dictionary_num_bytes <= total_num_bytes);
        let column_num_bytes =
            ByteCount::from(total_num_bytes.get_bytes() - dictionary_num_bytes.get_bytes());
        Ok(ColumnSpaceUsage::new(
            column_num_bytes,
            Some(dictionary_num_bytes),
        ))
    }

    pub fn column_type(&self) -> ColumnType {
        self.column_type_and_codec.column_type()
    }
}

/// Represents space usage of a column.
///
/// `column_num_bytes` tracks the column payload (index, values and footer).
/// For dictionary encoded columns, `dictionary_num_bytes` captures the dictionary footprint.
/// [`ColumnSpaceUsage::total_num_bytes`] returns the sum of both parts.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ColumnSpaceUsage {
    column_num_bytes: ByteCount,
    dictionary_num_bytes: Option<ByteCount>,
}

impl ColumnSpaceUsage {
    pub(crate) fn new(
        column_num_bytes: ByteCount,
        dictionary_num_bytes: Option<ByteCount>,
    ) -> Self {
        ColumnSpaceUsage {
            column_num_bytes,
            dictionary_num_bytes,
        }
    }

    pub fn column_num_bytes(&self) -> ByteCount {
        self.column_num_bytes
    }

    pub fn dictionary_num_bytes(&self) -> Option<ByteCount> {
        self.dictionary_num_bytes
    }

    pub fn total_num_bytes(&self) -> ByteCount {
        self.column_num_bytes + self.dictionary_num_bytes.unwrap_or_default()
    }

    /// Merge two space usage values by summing their components.
    pub fn merge(&self, other: &ColumnSpaceUsage) -> ColumnSpaceUsage {
        let dictionary_num_bytes = match (self.dictionary_num_bytes, other.dictionary_num_bytes) {
            (Some(lhs), Some(rhs)) => Some(lhs + rhs),
            (Some(val), None) | (None, Some(val)) => Some(val),
            (None, None) => None,
        };
        ColumnSpaceUsage {
            column_num_bytes: self.column_num_bytes + other.column_num_bytes,
            dictionary_num_bytes,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnarReader, ColumnarWriter};

    /// Writes a `Str` and a `Bytes` column with `codec`, and returns their handles.
    fn str_and_bytes_handles(codec: StrColumnCodec) -> (DynamicColumnHandle, DynamicColumnHandle) {
        let mut columnar_writer = ColumnarWriter::default();
        if codec == StrColumnCodec::Plain {
            columnar_writer.set_str_column_codec("text", ColumnType::Str, codec);
            columnar_writer.set_str_column_codec("bytes", ColumnType::Bytes, codec);
        }
        for doc in 0..100u32 {
            let value = format!("value{}", doc % 10);
            columnar_writer.record_str(doc, "text", &value);
            columnar_writer.record_bytes(doc, "bytes", value.as_bytes());
        }
        let mut buffer: Vec<u8> = Vec::new();
        columnar_writer.serialize(100, None, &mut buffer).unwrap();
        let columnar = ColumnarReader::open(buffer).unwrap();
        let mut text_handles = columnar.read_columns("text").unwrap();
        let mut bytes_handles = columnar.read_columns("bytes").unwrap();
        assert_eq!(text_handles.len(), 1);
        assert_eq!(bytes_handles.len(), 1);
        (text_handles.pop().unwrap(), bytes_handles.pop().unwrap())
    }

    #[test]
    fn test_space_usage_dictionary_encoded() {
        let (text_handle, bytes_handle) = str_and_bytes_handles(StrColumnCodec::Dictionary);
        for handle in [text_handle, bytes_handle] {
            let space_usage = handle.space_usage().unwrap();
            let dictionary_num_bytes = space_usage.dictionary_num_bytes().unwrap();
            assert!(dictionary_num_bytes.get_bytes() > 0);
            assert!(space_usage.column_num_bytes().get_bytes() > 0);
            assert_eq!(space_usage.total_num_bytes(), handle.num_bytes());
        }
    }

    #[cfg(feature = "plain_codec")]
    #[test]
    fn test_space_usage_plain() {
        let (text_handle, bytes_handle) = str_and_bytes_handles(StrColumnCodec::Plain);
        for handle in [text_handle, bytes_handle] {
            assert_eq!(handle.str_codec(), Some(StrColumnCodec::Plain));
            let space_usage = handle.space_usage().unwrap();
            // A plain column has no dictionary: all of its bytes are column bytes, including the
            // blocks that are only read lazily.
            assert_eq!(space_usage.dictionary_num_bytes(), None);
            assert_eq!(space_usage.column_num_bytes(), handle.num_bytes());
            assert_eq!(space_usage.total_num_bytes(), handle.num_bytes());
            assert!(handle.num_bytes().get_bytes() > 0);
        }
    }
}
