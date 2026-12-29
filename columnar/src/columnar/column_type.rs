use std::fmt;
use std::fmt::Debug;
use std::net::Ipv6Addr;

use common::UniqueId;
use serde::{Deserialize, Serialize};

use crate::InvalidData;
use crate::value::NumericalType;

/// The column type represents the column type.
/// Any changes need to be propagated to `COLUMN_TYPES`.
#[derive(Hash, Eq, PartialEq, Debug, Clone, Copy, Ord, PartialOrd, Serialize, Deserialize)]
#[repr(u8)]
pub enum ColumnType {
    I64 = 0u8,
    U64 = 1u8,
    F64 = 2u8,
    Bytes = 3u8,
    Str = 4u8,
    Bool = 5u8,
    IpAddr = 6u8,
    DateTime = 7u8,
    UniqueId = 8u8,
}

impl fmt::Display for ColumnType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let short_str = match self {
            ColumnType::I64 => "i64",
            ColumnType::U64 => "u64",
            ColumnType::F64 => "f64",
            ColumnType::Bytes => "bytes",
            ColumnType::Str => "str",
            ColumnType::Bool => "bool",
            ColumnType::IpAddr => "ip",
            ColumnType::DateTime => "datetime",
            ColumnType::UniqueId => "unique_id",
        };
        write!(f, "{short_str}")
    }
}

// The order needs to match _exactly_ the order in the enum
const COLUMN_TYPES: [ColumnType; 9] = [
    ColumnType::I64,
    ColumnType::U64,
    ColumnType::F64,
    ColumnType::Bytes,
    ColumnType::Str,
    ColumnType::Bool,
    ColumnType::IpAddr,
    ColumnType::DateTime,
    ColumnType::UniqueId,
];

impl ColumnType {
    pub fn to_code(self) -> u8 {
        self as u8
    }
    pub fn is_date_time(&self) -> bool {
        self == &ColumnType::DateTime
    }

    pub(crate) fn try_from_code(code: u8) -> Result<ColumnType, InvalidData> {
        COLUMN_TYPES.get(code as usize).copied().ok_or(InvalidData)
    }
}

/// Codec of the values of a `Str` or `Bytes` column.
///
/// The codec is part of the configuration. It is never detected from the data.
///
/// `Dictionary` is also the default encoding of every other column type: with `Dictionary`, the
/// column key code is the column type code itself (see `ColumnTypeAndCodec::to_code`). For columns
/// that are not `Str` or `Bytes`, `Dictionary` is the only valid value. APIs that take a codec next
/// to a column type reject or panic on `Plain` for those columns.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StrColumnCodec {
    /// Sorted term dictionary (sstable) and bitpacked term ordinals.
    #[default]
    Dictionary,
    /// Values stored in blocks, compressed with OnPair16. There are no term ordinals.
    ///
    /// Better suited to columns with a high cardinality.
    Plain,
}

impl fmt::Display for StrColumnCodec {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let codec_str = match self {
            StrColumnCodec::Dictionary => "dictionary",
            StrColumnCodec::Plain => "plain",
        };
        write!(f, "{codec_str}")
    }
}

/// Bit set in the column key code of plain-encoded columns.
const PLAIN_CODEC_KEY_CODE_FLAG: u8 = 0x10;

/// A column type, with the codec of `Str` and `Bytes` columns.
///
/// Unlike a `(ColumnType, StrColumnCodec)` pair, it cannot hold a codec for a column type other
/// than `Str` and `Bytes`. Build one from a pair with [`ColumnTypeAndCodec::new`].
///
/// It is also what the last byte of a column key encodes in a columnar.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum ColumnTypeAndCodec {
    I64,
    U64,
    F64,
    Bytes(StrColumnCodec),
    Str(StrColumnCodec),
    Bool,
    IpAddr,
    DateTime,
    UniqueId,
}

impl ColumnTypeAndCodec {
    /// Returns `None` if `codec` is `Plain` and `column_type` is neither `Str` nor `Bytes`.
    pub fn new(column_type: ColumnType, codec: StrColumnCodec) -> Option<ColumnTypeAndCodec> {
        let column_type_and_codec = match column_type {
            ColumnType::Bytes => ColumnTypeAndCodec::Bytes(codec),
            ColumnType::Str => ColumnTypeAndCodec::Str(codec),
            _ if codec == StrColumnCodec::Plain => return None,
            ColumnType::I64 => ColumnTypeAndCodec::I64,
            ColumnType::U64 => ColumnTypeAndCodec::U64,
            ColumnType::F64 => ColumnTypeAndCodec::F64,
            ColumnType::Bool => ColumnTypeAndCodec::Bool,
            ColumnType::IpAddr => ColumnTypeAndCodec::IpAddr,
            ColumnType::DateTime => ColumnTypeAndCodec::DateTime,
            ColumnType::UniqueId => ColumnTypeAndCodec::UniqueId,
        };
        Some(column_type_and_codec)
    }

    pub fn column_type(self) -> ColumnType {
        match self {
            ColumnTypeAndCodec::I64 => ColumnType::I64,
            ColumnTypeAndCodec::U64 => ColumnType::U64,
            ColumnTypeAndCodec::F64 => ColumnType::F64,
            ColumnTypeAndCodec::Bytes(_) => ColumnType::Bytes,
            ColumnTypeAndCodec::Str(_) => ColumnType::Str,
            ColumnTypeAndCodec::Bool => ColumnType::Bool,
            ColumnTypeAndCodec::IpAddr => ColumnType::IpAddr,
            ColumnTypeAndCodec::DateTime => ColumnType::DateTime,
            ColumnTypeAndCodec::UniqueId => ColumnType::UniqueId,
        }
    }

    /// Returns the codec of `Str` and `Bytes` columns, and `None` for other column types.
    pub fn str_codec(self) -> Option<StrColumnCodec> {
        match self {
            ColumnTypeAndCodec::Bytes(codec) | ColumnTypeAndCodec::Str(codec) => Some(codec),
            _ => None,
        }
    }

    /// Returns true for plain-encoded `Str` and `Bytes` columns.
    pub fn is_plain(self) -> bool {
        self.str_codec() == Some(StrColumnCodec::Plain)
    }

    /// Returns the code stored as the last byte of the column key.
    ///
    /// The code is the column type code, except for plain-encoded columns, which also have the
    /// `0x10` bit set: plain `Bytes` is `0x13`, plain `Str` is `0x14`.
    pub(crate) fn to_code(self) -> u8 {
        let column_type_code = self.column_type().to_code();
        if self.is_plain() {
            PLAIN_CODEC_KEY_CODE_FLAG | column_type_code
        } else {
            column_type_code
        }
    }

    /// Parses the last byte of a column key. See [`ColumnTypeAndCodec::to_code`].
    pub(crate) fn try_from_code(code: u8) -> Result<ColumnTypeAndCodec, InvalidData> {
        let codec = if code & PLAIN_CODEC_KEY_CODE_FLAG == 0 {
            StrColumnCodec::Dictionary
        } else {
            StrColumnCodec::Plain
        };
        let column_type = ColumnType::try_from_code(code & !PLAIN_CODEC_KEY_CODE_FLAG)?;
        // `None` for a plain flag on a column type other than `Str` and `Bytes`.
        ColumnTypeAndCodec::new(column_type, codec).ok_or(InvalidData)
    }
}

impl From<NumericalType> for ColumnType {
    fn from(numerical_type: NumericalType) -> Self {
        match numerical_type {
            NumericalType::I64 => ColumnType::I64,
            NumericalType::U64 => ColumnType::U64,
            NumericalType::F64 => ColumnType::F64,
        }
    }
}

impl ColumnType {
    pub fn numerical_type(&self) -> Option<NumericalType> {
        match self {
            ColumnType::I64 => Some(NumericalType::I64),
            ColumnType::U64 => Some(NumericalType::U64),
            ColumnType::F64 => Some(NumericalType::F64),
            ColumnType::Bytes
            | ColumnType::Str
            | ColumnType::Bool
            | ColumnType::IpAddr
            | ColumnType::DateTime
            | ColumnType::UniqueId => None,
        }
    }
}

// TODO remove if possible
pub trait HasAssociatedColumnType: 'static + Debug + Send + Sync + Copy + PartialOrd {
    fn column_type() -> ColumnType;
    fn default_value() -> Self;
}

impl HasAssociatedColumnType for u64 {
    fn column_type() -> ColumnType {
        ColumnType::U64
    }

    fn default_value() -> Self {
        0u64
    }
}

impl HasAssociatedColumnType for i64 {
    fn column_type() -> ColumnType {
        ColumnType::I64
    }

    fn default_value() -> Self {
        0i64
    }
}

impl HasAssociatedColumnType for f64 {
    fn column_type() -> ColumnType {
        ColumnType::F64
    }

    fn default_value() -> Self {
        Default::default()
    }
}

impl HasAssociatedColumnType for bool {
    fn column_type() -> ColumnType {
        ColumnType::Bool
    }
    fn default_value() -> Self {
        Default::default()
    }
}

impl HasAssociatedColumnType for common::DateTime {
    fn column_type() -> ColumnType {
        ColumnType::DateTime
    }
    fn default_value() -> Self {
        Default::default()
    }
}

impl HasAssociatedColumnType for Ipv6Addr {
    fn column_type() -> ColumnType {
        ColumnType::IpAddr
    }

    fn default_value() -> Self {
        Ipv6Addr::from([0u8; 16])
    }
}

impl HasAssociatedColumnType for UniqueId {
    fn column_type() -> ColumnType {
        ColumnType::UniqueId
    }

    fn default_value() -> Self {
        UniqueId::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Cardinality;

    #[test]
    fn test_column_type_to_code() {
        for (code, expected_column_type) in super::COLUMN_TYPES.iter().copied().enumerate() {
            if let Ok(column_type) = ColumnType::try_from_code(code as u8) {
                assert_eq!(column_type, expected_column_type);
            }
        }
        for code in COLUMN_TYPES.len() as u8..=u8::MAX {
            assert!(ColumnType::try_from_code(code).is_err());
        }
    }

    /// All of the `ColumnTypeAndCodec` values.
    fn all_column_types_and_codecs() -> Vec<ColumnTypeAndCodec> {
        let mut all: Vec<ColumnTypeAndCodec> = COLUMN_TYPES
            .iter()
            .map(|&column_type| {
                ColumnTypeAndCodec::new(column_type, StrColumnCodec::Dictionary).unwrap()
            })
            .collect();
        all.push(ColumnTypeAndCodec::Bytes(StrColumnCodec::Plain));
        all.push(ColumnTypeAndCodec::Str(StrColumnCodec::Plain));
        all
    }

    #[test]
    fn test_column_key_code() {
        for column_type in COLUMN_TYPES {
            let column_type_and_codec =
                ColumnTypeAndCodec::new(column_type, StrColumnCodec::Dictionary).unwrap();
            assert_eq!(column_type_and_codec.to_code(), column_type.to_code());
            assert_eq!(column_type_and_codec.column_type(), column_type);
        }
        assert_eq!(
            ColumnTypeAndCodec::Str(StrColumnCodec::Plain).to_code(),
            0x14
        );
        assert_eq!(
            ColumnTypeAndCodec::Bytes(StrColumnCodec::Plain).to_code(),
            0x13
        );
        for column_type_and_codec in all_column_types_and_codecs() {
            assert_eq!(
                ColumnTypeAndCodec::try_from_code(column_type_and_codec.to_code()).unwrap(),
                column_type_and_codec
            );
        }
        let mut num_valid_codes = 0;
        for code in u8::MIN..=u8::MAX {
            if ColumnTypeAndCodec::try_from_code(code).is_ok() {
                num_valid_codes += 1;
            }
        }
        assert_eq!(num_valid_codes, COLUMN_TYPES.len() + 2);
    }

    #[test]
    fn test_column_type_and_codec_plain_numerical_is_none() {
        assert_eq!(
            ColumnTypeAndCodec::new(ColumnType::U64, StrColumnCodec::Plain),
            None
        );
        assert_eq!(
            ColumnTypeAndCodec::new(ColumnType::U64, StrColumnCodec::Dictionary),
            Some(ColumnTypeAndCodec::U64)
        );
        assert_eq!(
            ColumnTypeAndCodec::new(ColumnType::Str, StrColumnCodec::Plain),
            Some(ColumnTypeAndCodec::Str(StrColumnCodec::Plain))
        );
    }

    #[test]
    fn test_str_column_codec_serde() {
        assert_eq!(
            serde_json::to_value(StrColumnCodec::Plain).unwrap(),
            serde_json::json!("plain")
        );
        assert_eq!(
            serde_json::from_value::<StrColumnCodec>(serde_json::json!("dictionary")).unwrap(),
            StrColumnCodec::Dictionary
        );
    }

    #[test]
    fn test_cardinality_to_code() {
        let mut num_cardinality = 0;
        for code in u8::MIN..=u8::MAX {
            if let Ok(cardinality) = Cardinality::try_from_code(code) {
                assert_eq!(cardinality.to_code(), code);
                num_cardinality += 1;
            }
        }
        assert_eq!(num_cardinality, 3);
    }
}
