use std::net::IpAddr;
use std::str::FromStr;

use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use columnar::{ColumnType, NumericalType, StrColumnCodec};
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;
use thiserror::Error;

use super::ip_options::IpAddrOptions;
use super::IntoIpv6Addr;
use crate::schema::bytes_options::BytesOptions;
use crate::schema::custom_options::CustomOptions;
use crate::schema::facet_options::FacetOptions;
use crate::schema::{
    DateOptions, Facet, IndexRecordOption, JsonObjectOptions, NumericOptions, OwnedValue,
    TextFieldIndexing, TextOptions,
};
use crate::time::format_description::well_known::Rfc3339;
use crate::time::OffsetDateTime;
use crate::tokenizer::PreTokenizedString;
use crate::DateTime;

/// Possible error that may occur while parsing a field value
/// At this point the JSON is known to be valid.
#[derive(Debug, PartialEq, Error)]
pub enum ValueParsingError {
    #[error("Overflow error. Expected {expected}, got {json}")]
    OverflowError {
        expected: &'static str,
        json: serde_json::Value,
    },
    #[error("Type error. Expected {expected}, got {json}")]
    TypeError {
        expected: &'static str,
        json: serde_json::Value,
    },
    #[error("Parse  error on {json}: {error}")]
    ParseError {
        error: String,
        json: serde_json::Value,
    },
    #[error("Invalid base64: {base64}")]
    InvalidBase64 { base64: String },
}

/// Custom field types cannot be parsed from JSON: their byte payload is opaque to tantivy.
/// Populate them programmatically with [`add_custom`](crate::TantivyDocument::add_custom).
fn custom_not_json_error(json: JsonValue) -> ValueParsingError {
    ValueParsingError::TypeError {
        expected: "a custom-typed value (populate via add_custom, not JSON)",
        json,
    }
}

/// Type of the value that a field can take.
///
/// Contrary to FieldType, this does
/// not include the way the field must be indexed.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
#[repr(u8)]
pub enum Type {
    /// `&str`
    Str = b's',
    /// `u64`
    U64 = b'u',
    /// `i64`
    I64 = b'i',
    /// `f64`
    F64 = b'f',
    /// `bool`
    Bool = b'o',
    /// `date(i64) timestamp`
    Date = b'd',
    /// `tantivy::schema::Facet`. Passed as a string in JSON.
    Facet = b'h',
    /// `Vec<u8>`
    Bytes = b'b',
    /// Leaf in a Json object.
    Json = b'j',
    /// IpAddr
    IpAddr = b'p',
    /// `u128`
    U128 = b'U',
    /// A plugin-defined custom type. Opaque to the built-ins; see [`CustomOptions`].
    ///
    /// [`CustomOptions`]: crate::schema::CustomOptions
    Custom = b'c',
}

impl From<ColumnType> for Type {
    fn from(value: ColumnType) -> Self {
        match value {
            ColumnType::Str => Type::Str,
            ColumnType::U64 => Type::U64,
            ColumnType::I64 => Type::I64,
            ColumnType::F64 => Type::F64,
            ColumnType::Bool => Type::Bool,
            ColumnType::DateTime => Type::Date,
            ColumnType::Bytes => Type::Bytes,
            ColumnType::IpAddr => Type::IpAddr,
            ColumnType::U128 => Type::U128,
        }
    }
}

const ALL_TYPES: [Type; 12] = [
    Type::Str,
    Type::U64,
    Type::I64,
    Type::F64,
    Type::Bool,
    Type::Date,
    Type::Facet,
    Type::Bytes,
    Type::Json,
    Type::IpAddr,
    Type::U128,
    Type::Custom,
];

impl Type {
    /// Returns the numerical type if applicable
    /// It does not do any mapping, e.g. Date is None although it's also stored as I64 in the
    /// column store
    pub fn numerical_type(&self) -> Option<NumericalType> {
        match self {
            Type::I64 => Some(NumericalType::I64),
            Type::U64 => Some(NumericalType::U64),
            Type::F64 => Some(NumericalType::F64),
            _ => None,
        }
    }

    /// Returns an iterator over the different values
    /// the Type enum can tape.
    pub fn iter_values() -> impl Iterator<Item = Type> {
        ALL_TYPES.iter().cloned()
    }

    /// Returns a 1 byte code used to identify the type.
    #[inline]
    pub fn to_code(&self) -> u8 {
        *self as u8
    }

    /// Returns a human readable name for the Type.
    pub fn name(&self) -> &'static str {
        match self {
            Type::Str => "Str",
            Type::U64 => "U64",
            Type::I64 => "I64",
            Type::F64 => "F64",
            Type::Bool => "Bool",
            Type::Date => "Date",
            Type::Facet => "Facet",
            Type::Bytes => "Bytes",
            Type::Json => "Json",
            Type::IpAddr => "IpAddr",
            Type::U128 => "U128",
            Type::Custom => "Custom",
        }
    }

    /// Interprets a 1byte code as a type.
    /// Returns `None` if the code is invalid.
    #[inline]
    pub fn from_code(code: u8) -> Option<Self> {
        match code {
            b's' => Some(Type::Str),
            b'u' => Some(Type::U64),
            b'i' => Some(Type::I64),
            b'f' => Some(Type::F64),
            b'o' => Some(Type::Bool),
            b'd' => Some(Type::Date),
            b'h' => Some(Type::Facet),
            b'b' => Some(Type::Bytes),
            b'j' => Some(Type::Json),
            b'p' => Some(Type::IpAddr),
            b'U' => Some(Type::U128),
            b'c' => Some(Type::Custom),
            _ => None,
        }
    }
}

/// Bit width of a generated [`FieldType::SequentialId`] field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SequentialIdSize {
    /// 32-bit signed sequential ID exposed as an `i64` fast field (legacy tie-breaker).
    Bits32,
    /// 128-bit unsigned sequential ID exposed as a `u128` fast field.
    Bits128,
}

/// Options for a generated [`FieldType::SequentialId`] field.
///
/// Sequential ID fields are always `fast = true`, `indexed = false`, `stored = false`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SequentialIdOptions {
    /// Bit width of the generated sequential ID.
    pub size: SequentialIdSize,
}

impl SequentialIdOptions {
    /// 32-bit sequential ID (equivalent to legacy `tie_breaker`).
    pub const fn bits32() -> Self {
        Self {
            size: SequentialIdSize::Bits32,
        }
    }

    /// 128-bit sequential ID.
    pub const fn bits128() -> Self {
        Self {
            size: SequentialIdSize::Bits128,
        }
    }
}

/// A `FieldType` describes the type (text, u64) of a field as well as
/// how it should be handled by tantivy.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(into = "FieldTypeSerde", from = "FieldTypeSerde")]
pub enum FieldType {
    /// String field type configuration
    Str(TextOptions),
    /// Unsigned 64-bits integers field type configuration
    U64(NumericOptions),
    /// Generated sequential ID fast field (`fast = true`, `indexed = false`, `stored = false`).
    ///
    /// `Bits32` serializes as `"type": "tie_breaker"` for rolling-upgrade compatibility with
    /// existing readers, and deserializes from both `"type": "tie_breaker"` and
    /// `"type": "sequential_id"`.
    SequentialId(SequentialIdOptions),
    /// Signed 64-bits integers 64 field type configuration
    I64(NumericOptions),
    /// 64-bits float 64 field type configuration
    F64(NumericOptions),
    /// Bool field type configuration
    Bool(NumericOptions),
    /// Signed 64-bits Date 64 field type configuration,
    Date(DateOptions),
    /// Hierarchical Facet
    Facet(FacetOptions),
    /// Bytes (one per document)
    Bytes(BytesOptions),
    /// Json object
    JsonObject(JsonObjectOptions),
    /// IpAddr field
    IpAddr(IpAddrOptions),
    /// A plugin-defined field type. Opaque to the built-ins; populated via
    /// [`add_custom`](crate::TantivyDocument::add_custom) and consumed by a
    /// [`SegmentPlugin`](crate::SegmentPlugin).
    Custom(CustomOptions),
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", content = "options")]
#[serde(rename_all = "snake_case")]
enum FieldTypeSerde {
    #[serde(rename = "text")]
    Str(TextOptions),
    U64(NumericOptions),
    TieBreaker,
    SequentialId(SequentialIdOptions),
    I64(NumericOptions),
    F64(NumericOptions),
    Bool(NumericOptions),
    Date(DateOptions),
    Facet(FacetOptions),
    Bytes(BytesOptions),
    JsonObject(JsonObjectOptions),
    IpAddr(IpAddrOptions),
    Custom(CustomOptions),
}

impl From<FieldTypeSerde> for FieldType {
    fn from(de: FieldTypeSerde) -> Self {
        match de {
            FieldTypeSerde::Str(o) => FieldType::Str(o),
            FieldTypeSerde::U64(o) => FieldType::U64(o),
            FieldTypeSerde::TieBreaker => FieldType::SequentialId(SequentialIdOptions::bits32()),
            FieldTypeSerde::SequentialId(o) => FieldType::SequentialId(o),
            FieldTypeSerde::I64(o) => FieldType::I64(o),
            FieldTypeSerde::F64(o) => FieldType::F64(o),
            FieldTypeSerde::Bool(o) => FieldType::Bool(o),
            FieldTypeSerde::Date(o) => FieldType::Date(o),
            FieldTypeSerde::Facet(o) => FieldType::Facet(o),
            FieldTypeSerde::Bytes(o) => FieldType::Bytes(o),
            FieldTypeSerde::JsonObject(o) => FieldType::JsonObject(o),
            FieldTypeSerde::IpAddr(o) => FieldType::IpAddr(o),
            FieldTypeSerde::Custom(o) => FieldType::Custom(o),
        }
    }
}

impl From<FieldType> for FieldTypeSerde {
    fn from(ft: FieldType) -> Self {
        match ft {
            FieldType::Str(o) => FieldTypeSerde::Str(o),
            FieldType::U64(o) => FieldTypeSerde::U64(o),
            FieldType::SequentialId(SequentialIdOptions {
                size: SequentialIdSize::Bits32,
            }) => FieldTypeSerde::TieBreaker,
            FieldType::SequentialId(o) => FieldTypeSerde::SequentialId(o),
            FieldType::I64(o) => FieldTypeSerde::I64(o),
            FieldType::F64(o) => FieldTypeSerde::F64(o),
            FieldType::Bool(o) => FieldTypeSerde::Bool(o),
            FieldType::Date(o) => FieldTypeSerde::Date(o),
            FieldType::Facet(o) => FieldTypeSerde::Facet(o),
            FieldType::Bytes(o) => FieldTypeSerde::Bytes(o),
            FieldType::JsonObject(o) => FieldTypeSerde::JsonObject(o),
            FieldType::IpAddr(o) => FieldTypeSerde::IpAddr(o),
            FieldType::Custom(o) => FieldTypeSerde::Custom(o),
        }
    }
}

impl FieldType {
    /// Returns the value type associated for this field.
    pub fn value_type(&self) -> Type {
        match *self {
            FieldType::Str(_) => Type::Str,
            FieldType::U64(_) => Type::U64,
            FieldType::I64(_)
            | FieldType::SequentialId(SequentialIdOptions {
                size: SequentialIdSize::Bits32,
            }) => Type::I64,
            FieldType::F64(_) => Type::F64,
            FieldType::Bool(_) => Type::Bool,
            FieldType::Date(_) => Type::Date,
            FieldType::Facet(_) => Type::Facet,
            FieldType::Bytes(_) => Type::Bytes,
            FieldType::JsonObject(_) => Type::Json,
            FieldType::IpAddr(_) => Type::IpAddr,
            FieldType::SequentialId(SequentialIdOptions {
                size: SequentialIdSize::Bits128,
            }) => Type::U128,
            FieldType::Custom(_) => Type::Custom,
        }
    }

    /// returns true if this is a plugin-defined custom field
    pub fn is_custom(&self) -> bool {
        matches!(self, FieldType::Custom(_))
    }

    /// returns true if this is an json field
    pub fn is_json(&self) -> bool {
        matches!(self, FieldType::JsonObject(_))
    }

    /// returns true if this is an ip address field
    pub fn is_ip_addr(&self) -> bool {
        matches!(self, FieldType::IpAddr(_))
    }

    /// returns true if this is an str field
    pub fn is_str(&self) -> bool {
        matches!(self, FieldType::Str(_))
    }

    /// returns true if this is a bytes field
    pub fn is_bytes(&self) -> bool {
        matches!(self, FieldType::Bytes(_))
    }

    /// returns true if this is an date field
    pub fn is_date(&self) -> bool {
        matches!(self, FieldType::Date(_))
    }

    /// returns true if the field is indexed.
    pub fn is_indexed(&self) -> bool {
        match *self {
            FieldType::Str(ref text_options) => text_options.get_indexing_options().is_some(),
            FieldType::U64(ref int_options)
            | FieldType::I64(ref int_options)
            | FieldType::F64(ref int_options)
            | FieldType::Bool(ref int_options) => int_options.is_indexed(),
            FieldType::Date(ref date_options) => date_options.is_indexed(),
            FieldType::Facet(ref _facet_options) => true,
            FieldType::Bytes(ref bytes_options) => bytes_options.is_indexed(),
            FieldType::JsonObject(ref json_object_options) => json_object_options.is_indexed(),
            FieldType::IpAddr(ref ip_addr_options) => ip_addr_options.is_indexed(),
            FieldType::SequentialId(_) | FieldType::Custom(_) => false,
        }
    }

    /// Returns the index record option for the field.
    ///
    /// If the field is not indexed, returns `None`.
    pub fn index_record_option(&self) -> Option<IndexRecordOption> {
        match self {
            FieldType::Str(text_options) => text_options
                .get_indexing_options()
                .map(|text_indexing| text_indexing.index_option()),
            FieldType::JsonObject(json_object_options) => json_object_options
                .get_text_indexing_options()
                .map(|text_indexing| text_indexing.index_option()),
            field_type => {
                if field_type.is_indexed() {
                    Some(IndexRecordOption::Basic)
                } else {
                    None
                }
            }
        }
    }

    /// Returns the codec of a text or bytes fast field.
    ///
    /// Returns `None` if the field is not a fast field, or if its type has no codec option. Fast
    /// fields of the other types, including facets and JSON fields, are always dictionary encoded
    /// for their text values.
    pub fn get_fast_field_codec(&self) -> Option<StrColumnCodec> {
        match self {
            FieldType::Str(text_options) => text_options.get_fast_field_codec(),
            FieldType::Bytes(bytes_options) => bytes_options.get_fast_field_codec(),
            FieldType::U64(_)
            | FieldType::I64(_)
            | FieldType::F64(_)
            | FieldType::Bool(_)
            | FieldType::Date(_)
            | FieldType::Facet(_)
            | FieldType::IpAddr(_)
            | FieldType::JsonObject(_)
            | FieldType::SequentialId(_)
            | FieldType::Custom(_) => None,
        }
    }

    /// returns true if the field is fast.
    pub fn is_fast(&self) -> bool {
        match *self {
            FieldType::Bytes(ref bytes_options) => bytes_options.is_fast(),
            FieldType::Str(ref text_options) => text_options.is_fast(),
            FieldType::U64(ref int_options)
            | FieldType::I64(ref int_options)
            | FieldType::F64(ref int_options)
            | FieldType::Bool(ref int_options) => int_options.is_fast(),
            FieldType::Date(ref date_options) => date_options.is_fast(),
            FieldType::IpAddr(ref ip_addr_options) => ip_addr_options.is_fast(),
            FieldType::Facet(_) => true,
            FieldType::JsonObject(ref json_object_options) => json_object_options.is_fast(),
            FieldType::SequentialId(_) => true,
            FieldType::Custom(_) => false,
        }
    }

    /// returns true if the field is normed (see [fieldnorms](crate::fieldnorm)).
    pub fn has_fieldnorms(&self) -> bool {
        match *self {
            FieldType::Str(ref text_options) => text_options
                .get_indexing_options()
                .map(|options| options.fieldnorms())
                .unwrap_or(false),
            FieldType::U64(ref int_options)
            | FieldType::I64(ref int_options)
            | FieldType::F64(ref int_options)
            | FieldType::Bool(ref int_options) => int_options.fieldnorms(),
            FieldType::Date(ref date_options) => date_options.fieldnorms(),
            FieldType::Facet(_) => false,
            FieldType::Bytes(ref bytes_options) => bytes_options.fieldnorms(),
            FieldType::JsonObject(ref _json_object_options) => false,
            FieldType::IpAddr(ref ip_addr_options) => ip_addr_options.fieldnorms(),
            FieldType::SequentialId(_) | FieldType::Custom(_) => false,
        }
    }

    /// Given a field configuration, return the maximal possible
    /// `IndexRecordOption` available.
    ///
    /// For the Json object, this does not necessarily mean it is the index record
    /// option level is available for all terms.
    /// (Non string terms have the Basic indexing option at most.)
    ///
    /// If the field is not indexed, then returns `None`.
    pub fn get_index_record_option(&self) -> Option<IndexRecordOption> {
        match *self {
            FieldType::Str(ref text_options) => text_options
                .get_indexing_options()
                .map(TextFieldIndexing::index_option),
            FieldType::U64(ref int_options)
            | FieldType::I64(ref int_options)
            | FieldType::F64(ref int_options)
            | FieldType::Bool(ref int_options) => {
                if int_options.is_indexed() {
                    Some(IndexRecordOption::Basic)
                } else {
                    None
                }
            }
            FieldType::Date(ref date_options) => {
                if date_options.is_indexed() {
                    Some(IndexRecordOption::Basic)
                } else {
                    None
                }
            }
            FieldType::Facet(ref _facet_options) => Some(IndexRecordOption::Basic),
            FieldType::Bytes(ref bytes_options) => {
                if bytes_options.is_indexed() {
                    Some(IndexRecordOption::Basic)
                } else {
                    None
                }
            }
            FieldType::JsonObject(ref json_obj_options) => json_obj_options
                .get_text_indexing_options()
                .map(TextFieldIndexing::index_option),
            FieldType::IpAddr(ref ip_addr_options) => {
                if ip_addr_options.is_indexed() {
                    Some(IndexRecordOption::Basic)
                } else {
                    None
                }
            }
            FieldType::SequentialId(_) | FieldType::Custom(_) => None,
        }
    }

    /// Parses a field value from json, given the target FieldType.
    ///
    /// Tantivy will try to cast values only with the coerce option.
    /// For instance, If the json value is the integer `3` and the
    /// target field is a `Str`, this method will return an Error if `coerce`
    /// is not enabled.
    pub fn value_from_json(&self, json: JsonValue) -> Result<OwnedValue, ValueParsingError> {
        match json {
            JsonValue::String(field_text) => match self {
                FieldType::Date(_) => {
                    let dt_with_fixed_tz =
                        OffsetDateTime::parse(&field_text, &Rfc3339).map_err(|_err| {
                            ValueParsingError::TypeError {
                                expected: "rfc3339 format",
                                json: JsonValue::String(field_text.clone()),
                            }
                        })?;
                    let dt = DateTime::try_from_utc(dt_with_fixed_tz).ok_or(
                        ValueParsingError::OverflowError {
                            expected: "date between 1677-09-21 and 2262-04-11",
                            json: JsonValue::String(field_text),
                        },
                    )?;
                    Ok(dt.into())
                }
                FieldType::Str(_) => Ok(OwnedValue::Str(field_text)),
                FieldType::U64(opt) => {
                    if opt.should_coerce() {
                        Ok(OwnedValue::U64(field_text.parse().map_err(|_| {
                            ValueParsingError::TypeError {
                                expected: "a u64 or a u64 as string",
                                json: JsonValue::String(field_text),
                            }
                        })?))
                    } else {
                        Err(ValueParsingError::TypeError {
                            expected: "a u64",
                            json: JsonValue::String(field_text),
                        })
                    }
                }
                FieldType::I64(opt) => {
                    if opt.should_coerce() {
                        Ok(OwnedValue::I64(field_text.parse().map_err(|_| {
                            ValueParsingError::TypeError {
                                expected: "a i64 or a i64 as string",
                                json: JsonValue::String(field_text),
                            }
                        })?))
                    } else {
                        Err(ValueParsingError::TypeError {
                            expected: "a i64",
                            json: JsonValue::String(field_text),
                        })
                    }
                }
                FieldType::F64(opt) => {
                    if opt.should_coerce() {
                        Ok(OwnedValue::F64(field_text.parse().map_err(|_| {
                            ValueParsingError::TypeError {
                                expected: "a f64 or a f64 as string",
                                json: JsonValue::String(field_text),
                            }
                        })?))
                    } else {
                        Err(ValueParsingError::TypeError {
                            expected: "a f64",
                            json: JsonValue::String(field_text),
                        })
                    }
                }
                FieldType::Bool(opt) => {
                    if opt.should_coerce() {
                        Ok(OwnedValue::Bool(field_text.parse().map_err(|_| {
                            ValueParsingError::TypeError {
                                expected: "a i64 or a bool as string",
                                json: JsonValue::String(field_text),
                            }
                        })?))
                    } else {
                        Err(ValueParsingError::TypeError {
                            expected: "a boolean",
                            json: JsonValue::String(field_text),
                        })
                    }
                }
                FieldType::Facet(_) => Ok(OwnedValue::Facet(Facet::from(&field_text))),
                FieldType::Bytes(_) => BASE64
                    .decode(&field_text)
                    .map(OwnedValue::Bytes)
                    .map_err(|_| ValueParsingError::InvalidBase64 { base64: field_text }),
                FieldType::JsonObject(_) => Err(ValueParsingError::TypeError {
                    expected: "a json object",
                    json: JsonValue::String(field_text),
                }),
                FieldType::IpAddr(_) => {
                    let ip_addr: IpAddr = IpAddr::from_str(&field_text).map_err(|err| {
                        ValueParsingError::ParseError {
                            error: err.to_string(),
                            json: JsonValue::String(field_text),
                        }
                    })?;

                    Ok(OwnedValue::IpAddr(ip_addr.into_ipv6_addr()))
                }
                FieldType::SequentialId(_) => Err(ValueParsingError::TypeError {
                    expected: "a generated sequential ID field",
                    json: JsonValue::String(field_text),
                }),
                FieldType::Custom(_) => Err(custom_not_json_error(JsonValue::String(field_text))),
            },
            JsonValue::Number(field_val_num) => match self {
                FieldType::I64(_) | FieldType::Date(_) => {
                    if let Some(field_val_i64) = field_val_num.as_i64() {
                        Ok(OwnedValue::I64(field_val_i64))
                    } else {
                        Err(ValueParsingError::OverflowError {
                            expected: "an i64 int",
                            json: JsonValue::Number(field_val_num),
                        })
                    }
                }
                FieldType::U64(_) => {
                    if let Some(field_val_u64) = field_val_num.as_u64() {
                        Ok(OwnedValue::U64(field_val_u64))
                    } else {
                        Err(ValueParsingError::OverflowError {
                            expected: "u64",
                            json: JsonValue::Number(field_val_num),
                        })
                    }
                }
                FieldType::F64(_) => {
                    if let Some(field_val_f64) = field_val_num.as_f64() {
                        Ok(OwnedValue::F64(field_val_f64))
                    } else {
                        Err(ValueParsingError::OverflowError {
                            expected: "a f64",
                            json: JsonValue::Number(field_val_num),
                        })
                    }
                }
                FieldType::Bool(_) => Err(ValueParsingError::TypeError {
                    expected: "a boolean",
                    json: JsonValue::Number(field_val_num),
                }),
                FieldType::Str(opt) => {
                    if opt.should_coerce() {
                        Ok(OwnedValue::Str(field_val_num.to_string()))
                    } else {
                        Err(ValueParsingError::TypeError {
                            expected: "a string",
                            json: JsonValue::Number(field_val_num),
                        })
                    }
                }
                FieldType::Facet(_) | FieldType::Bytes(_) => Err(ValueParsingError::TypeError {
                    expected: "a string",
                    json: JsonValue::Number(field_val_num),
                }),
                FieldType::JsonObject(_) => Err(ValueParsingError::TypeError {
                    expected: "a json object",
                    json: JsonValue::Number(field_val_num),
                }),
                FieldType::IpAddr(_) => Err(ValueParsingError::TypeError {
                    expected: "a string with an ip addr",
                    json: JsonValue::Number(field_val_num),
                }),
                FieldType::SequentialId(_) => Err(ValueParsingError::TypeError {
                    expected: "a generated sequential ID field",
                    json: JsonValue::Number(field_val_num),
                }),
                FieldType::Custom(_) => {
                    Err(custom_not_json_error(JsonValue::Number(field_val_num)))
                }
            },
            JsonValue::Object(json_map) => match self {
                FieldType::Str(_) => {
                    if let Ok(tok_str_val) = serde_json::from_value::<PreTokenizedString>(
                        serde_json::Value::Object(json_map.clone()),
                    ) {
                        Ok(OwnedValue::PreTokStr(tok_str_val))
                    } else {
                        Err(ValueParsingError::TypeError {
                            expected: "a string or an pretokenized string",
                            json: JsonValue::Object(json_map),
                        })
                    }
                }
                FieldType::JsonObject(_) => Ok(OwnedValue::from(json_map)),
                _ => Err(ValueParsingError::TypeError {
                    expected: self.value_type().name(),
                    json: JsonValue::Object(json_map),
                }),
            },
            JsonValue::Bool(json_bool_val) => match self {
                FieldType::Bool(_) => Ok(OwnedValue::Bool(json_bool_val)),
                FieldType::Str(opt) => {
                    if opt.should_coerce() {
                        Ok(OwnedValue::Str(json_bool_val.to_string()))
                    } else {
                        Err(ValueParsingError::TypeError {
                            expected: "a string",
                            json: JsonValue::Bool(json_bool_val),
                        })
                    }
                }
                _ => Err(ValueParsingError::TypeError {
                    expected: self.value_type().name(),
                    json: JsonValue::Bool(json_bool_val),
                }),
            },
            // Could also just filter them
            JsonValue::Null => match self {
                FieldType::Str(opt) => {
                    if opt.should_coerce() {
                        Ok(OwnedValue::Str("null".to_string()))
                    } else {
                        Err(ValueParsingError::TypeError {
                            expected: "a string",
                            json: JsonValue::Null,
                        })
                    }
                }
                _ => Err(ValueParsingError::TypeError {
                    expected: self.value_type().name(),
                    json: JsonValue::Null,
                }),
            },
            _ => Err(ValueParsingError::TypeError {
                expected: self.value_type().name(),
                json: json.clone(),
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::FieldType;
    use crate::schema::field_type::ValueParsingError;
    use crate::schema::{
        Document, NumericOptions, OwnedValue, Schema, TextOptions, Type, COERCE, INDEXED,
    };
    use crate::time::{Date, Month, PrimitiveDateTime, Time};
    use crate::tokenizer::{PreTokenizedString, Token};
    use crate::{DateTime, TantivyDocument};

    #[test]
    fn test_to_string_coercion() {
        let mut schema_builder = Schema::builder();
        let text_field = schema_builder.add_text_field("id", COERCE);
        let schema = schema_builder.build();
        let doc = TantivyDocument::parse_json(&schema, r#"{"id": 100}"#).unwrap();
        assert_eq!(
            OwnedValue::Str("100".to_string()),
            doc.get_first(text_field).unwrap().into()
        );

        let doc = TantivyDocument::parse_json(&schema, r#"{"id": true}"#).unwrap();
        assert_eq!(
            OwnedValue::Str("true".to_string()),
            doc.get_first(text_field).unwrap().into()
        );

        // Not sure if this null coercion is the best approach
        let doc = TantivyDocument::parse_json(&schema, r#"{"id": null}"#).unwrap();
        assert_eq!(
            OwnedValue::Str("null".to_string()),
            doc.get_first(text_field).unwrap().into()
        );
    }

    #[test]
    fn test_to_number_coercion() {
        let mut schema_builder = Schema::builder();
        let i64_field = schema_builder.add_i64_field("i64", COERCE);
        let u64_field = schema_builder.add_u64_field("u64", COERCE);
        let f64_field = schema_builder.add_f64_field("f64", COERCE);
        let schema = schema_builder.build();
        let doc_json = r#"{"i64": "100", "u64": "100", "f64": "100"}"#;
        let doc = TantivyDocument::parse_json(&schema, doc_json).unwrap();
        assert_eq!(
            OwnedValue::I64(100),
            doc.get_first(i64_field).unwrap().into()
        );
        assert_eq!(
            OwnedValue::U64(100),
            doc.get_first(u64_field).unwrap().into()
        );
        assert_eq!(
            OwnedValue::F64(100.0),
            doc.get_first(f64_field).unwrap().into()
        );
    }

    #[test]
    fn test_to_bool_coercion() {
        let mut schema_builder = Schema::builder();
        let bool_field = schema_builder.add_bool_field("bool", COERCE);
        let schema = schema_builder.build();
        let doc_json = r#"{"bool": "true"}"#;
        let doc = TantivyDocument::parse_json(&schema, doc_json).unwrap();
        assert_eq!(
            OwnedValue::Bool(true),
            doc.get_first(bool_field).unwrap().into()
        );

        let doc_json = r#"{"bool": "false"}"#;
        let doc = TantivyDocument::parse_json(&schema, doc_json).unwrap();
        assert_eq!(
            OwnedValue::Bool(false),
            doc.get_first(bool_field).unwrap().into()
        );
    }

    #[test]
    fn test_to_number_no_coercion() {
        let mut schema_builder = Schema::builder();
        schema_builder.add_i64_field("i64", NumericOptions::default());
        schema_builder.add_u64_field("u64", NumericOptions::default());
        schema_builder.add_f64_field("f64", NumericOptions::default());
        let schema = schema_builder.build();
        assert!(TantivyDocument::parse_json(&schema, r#"{"u64": "100"}"#)
            .unwrap_err()
            .to_string()
            .contains("a u64"));

        assert!(TantivyDocument::parse_json(&schema, r#"{"i64": "100"}"#)
            .unwrap_err()
            .to_string()
            .contains("a i64"));

        assert!(TantivyDocument::parse_json(&schema, r#"{"f64": "100"}"#)
            .unwrap_err()
            .to_string()
            .contains("a f64"));
    }

    #[test]
    fn test_deserialize_json_date() {
        let mut schema_builder = Schema::builder();
        let date_field = schema_builder.add_date_field("date", INDEXED);
        let schema = schema_builder.build();
        let doc_json = r#"{"date": "2019-10-12T07:20:50.52+02:00"}"#;
        let doc = TantivyDocument::parse_json(&schema, doc_json).unwrap();
        let date = OwnedValue::from(doc.get_first(date_field).unwrap());
        // Time zone is converted to UTC
        assert_eq!("Date(2019-10-12T05:20:50.52Z)", format!("{date:?}"));
    }

    #[test]
    fn test_deserialize_json_date_out_of_range() {
        let date_type = FieldType::Date(Default::default());
        assert!(matches!(
            date_type.value_from_json(json!("1601-01-01T00:00:00Z")),
            Err(ValueParsingError::OverflowError { .. })
        ));
        assert!(matches!(
            date_type.value_from_json(json!("9999-12-31T23:59:59Z")),
            Err(ValueParsingError::OverflowError { .. })
        ));
    }

    #[test]
    fn test_serialize_json_date() {
        let mut doc = TantivyDocument::new();
        let mut schema_builder = Schema::builder();
        let date_field = schema_builder.add_date_field("date", INDEXED);
        let schema = schema_builder.build();
        let naive_date = Date::from_calendar_date(1982, Month::September, 17).unwrap();
        let naive_time = Time::from_hms(13, 20, 0).unwrap();
        let date_time = PrimitiveDateTime::new(naive_date, naive_time);
        doc.add_date(date_field, DateTime::from_primitive(date_time));
        let doc_json = doc.to_json(&schema);
        assert_eq!(doc_json, r#"{"date":["1982-09-17T13:20:00Z"]}"#);
    }

    #[test]
    fn test_bytes_value_from_json() {
        let result = FieldType::Bytes(Default::default())
            .value_from_json(json!("dGhpcyBpcyBhIHRlc3Q="))
            .unwrap();
        assert_eq!(
            result,
            OwnedValue::Bytes("this is a test".as_bytes().to_vec())
        );

        let result = FieldType::Bytes(Default::default()).value_from_json(json!(521));
        match result {
            Err(ValueParsingError::TypeError { .. }) => {}
            _ => panic!("Expected parse failure for wrong type"),
        }

        let result = FieldType::Bytes(Default::default()).value_from_json(json!("-"));
        match result {
            Err(ValueParsingError::InvalidBase64 { .. }) => {}
            _ => panic!("Expected parse failure for invalid base64"),
        }
    }

    #[test]
    fn test_pre_tok_str_value_from_json() {
        let pre_tokenized_string_json = r#"{
  "text": "The Old Man",
  "tokens": [
    {
      "offset_from": 0,
      "offset_to": 3,
      "position": 0,
      "text": "The",
      "position_length": 1
    },
    {
      "offset_from": 4,
      "offset_to": 7,
      "position": 1,
      "text": "Old",
      "position_length": 1
    },
    {
      "offset_from": 8,
      "offset_to": 11,
      "position": 2,
      "text": "Man",
      "position_length": 1
    }
  ]
}"#;

        let expected_value = OwnedValue::PreTokStr(PreTokenizedString {
            text: String::from("The Old Man"),
            tokens: vec![
                Token {
                    offset_from: 0,
                    offset_to: 3,
                    position: 0,
                    text: String::from("The"),
                    position_length: 1,
                },
                Token {
                    offset_from: 4,
                    offset_to: 7,
                    position: 1,
                    text: String::from("Old"),
                    position_length: 1,
                },
                Token {
                    offset_from: 8,
                    offset_to: 11,
                    position: 2,
                    text: String::from("Man"),
                    position_length: 1,
                },
            ],
        });

        let deserialized_value = FieldType::Str(TextOptions::default())
            .value_from_json(serde_json::from_str(pre_tokenized_string_json).unwrap())
            .unwrap();

        assert_eq!(deserialized_value, expected_value);

        let serialized_value_json = serde_json::to_string_pretty(&expected_value).unwrap();

        assert_eq!(serialized_value_json, pre_tokenized_string_json);
    }

    #[test]
    fn test_type_codes() {
        for type_val in Type::iter_values() {
            let code = type_val.to_code();
            assert_eq!(Type::from_code(code), Some(type_val));
        }
        assert_eq!(Type::from_code(b'z'), None);
    }
    #[test]
    fn test_get_fast_field_codec() {
        use columnar::StrColumnCodec;

        use crate::schema::{BytesOptions, NumericOptions, TextOptions, FAST, STRING, TEXT};

        let plain_text =
            FieldType::Str(TextOptions::default().set_fast_codec(StrColumnCodec::Plain));
        assert_eq!(
            plain_text.get_fast_field_codec(),
            Some(StrColumnCodec::Plain)
        );
        let dictionary_text = FieldType::Str(STRING | FAST);
        assert_eq!(
            dictionary_text.get_fast_field_codec(),
            Some(StrColumnCodec::Dictionary)
        );
        // Not a fast field.
        assert_eq!(FieldType::Str(TEXT).get_fast_field_codec(), None);
        let plain_bytes =
            FieldType::Bytes(BytesOptions::default().set_fast_codec(StrColumnCodec::Plain));
        assert_eq!(
            plain_bytes.get_fast_field_codec(),
            Some(StrColumnCodec::Plain)
        );
        assert_eq!(
            FieldType::Bytes(BytesOptions::default()).get_fast_field_codec(),
            None
        );
        // A type without a codec option.
        let numeric_options: NumericOptions = FAST.into();
        assert_eq!(FieldType::U64(numeric_options).get_fast_field_codec(), None);
    }
}
