//! `Str` and `Bytes` columns, in either codec.

use std::{fmt, io};

use crate::column::{DictionaryEncodedBytesColumn, DictionaryEncodedStrColumn};
#[cfg(feature = "plain_codec")]
use crate::column::{PlainBytesColumn, PlainStrColumn};
use crate::columnar::StrColumnCodec;
use crate::{Cardinality, ColumnIndex, DocId, RowId};

fn missing_term_ord_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "a term ordinal of the column is missing from its dictionary",
    )
}

/// A `Str` column, in either codec.
///
/// The codec is part of the configuration of the column, see [`StrColumnCodec`].
///
/// Term ordinals and the term dictionary only exist for `StrColumn::DictionaryEncoded`: code that
/// needs them has to match on the variant, and handle plain columns explicitly.
#[derive(Clone)]
pub enum StrColumn {
    /// Sorted term dictionary, and a column of term ordinals.
    DictionaryEncoded(DictionaryEncodedStrColumn),
    /// Values stored in blocks, without term ordinals.
    #[cfg(feature = "plain_codec")]
    Plain(PlainStrColumn),
}

impl fmt::Debug for StrColumn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StrColumn::DictionaryEncoded(column) => column.fmt(f),
            #[cfg(feature = "plain_codec")]
            StrColumn::Plain(column) => column.fmt(f),
        }
    }
}

impl StrColumn {
    /// Returns the codec of the column.
    pub fn codec(&self) -> StrColumnCodec {
        match self {
            StrColumn::DictionaryEncoded(_) => StrColumnCodec::Dictionary,
            #[cfg(feature = "plain_codec")]
            StrColumn::Plain(_) => StrColumnCodec::Plain,
        }
    }

    /// Returns the index mapping docs to value row ids.
    pub fn column_index(&self) -> &ColumnIndex {
        match self {
            StrColumn::DictionaryEncoded(column) => &column.ords().index,
            #[cfg(feature = "plain_codec")]
            StrColumn::Plain(column) => column.column_index(),
        }
    }

    /// Consumes the column and returns its column index.
    pub fn into_column_index(self) -> ColumnIndex {
        BytesColumn::from(self).into_column_index()
    }

    pub fn get_cardinality(&self) -> Cardinality {
        self.column_index().get_cardinality()
    }

    /// Returns the number of docs in the column.
    pub fn num_docs(&self) -> RowId {
        match self {
            StrColumn::DictionaryEncoded(column) => column.num_rows(),
            #[cfg(feature = "plain_codec")]
            StrColumn::Plain(column) => column.num_docs(),
        }
    }

    /// Returns the number of values in the column.
    pub fn num_values(&self) -> u32 {
        match self {
            StrColumn::DictionaryEncoded(column) => column.ords().values.num_vals(),
            #[cfg(feature = "plain_codec")]
            StrColumn::Plain(column) => column.num_values(),
        }
    }

    /// Calls `callback` with each value of `doc`, in order, in either codec.
    ///
    /// Returns an `InvalidData` error if a value is not valid UTF-8, or if a term ordinal is
    /// missing from the dictionary.
    ///
    /// Meant for occasional per-doc access. A plain column reads the blocks holding the values of
    /// `doc` on each call: use a `PlainValueReader` to read many docs.
    pub fn for_each_value(&self, doc: DocId, mut callback: impl FnMut(&str)) -> io::Result<()> {
        let mut value = String::new();
        match self {
            StrColumn::DictionaryEncoded(column) => {
                for term_ord in column.term_ords(doc) {
                    // No need to clear `value`: `ord_to_str` overwrites it.
                    if !column.ord_to_str(term_ord, &mut value)? {
                        return Err(missing_term_ord_error());
                    }
                    callback(&value);
                }
            }
            #[cfg(feature = "plain_codec")]
            StrColumn::Plain(column) => {
                let mut reader = column.reader();
                for value_idx in column.column_index().value_row_ids(doc) {
                    value.clear();
                    reader.append_str_value(value_idx, &mut value)?;
                    callback(&value);
                }
            }
        }
        Ok(())
    }

    /// Returns the dictionary-encoded column, or `None` if the column uses the plain codec.
    pub fn as_dictionary_encoded(&self) -> Option<&DictionaryEncodedStrColumn> {
        match self {
            StrColumn::DictionaryEncoded(column) => Some(column),
            #[cfg(feature = "plain_codec")]
            StrColumn::Plain(_) => None,
        }
    }

    /// Returns the dictionary-encoded column, or `None` if the column uses the plain codec.
    pub fn into_dictionary_encoded(self) -> Option<DictionaryEncodedStrColumn> {
        match self {
            StrColumn::DictionaryEncoded(column) => Some(column),
            #[cfg(feature = "plain_codec")]
            StrColumn::Plain(_) => None,
        }
    }

    /// Returns the plain column, or `None` if the column uses the dictionary codec.
    #[cfg(feature = "plain_codec")]
    pub fn as_plain(&self) -> Option<&PlainStrColumn> {
        match self {
            StrColumn::DictionaryEncoded(_) => None,
            StrColumn::Plain(column) => Some(column),
        }
    }

    /// Returns the plain column, or `None` if the column uses the dictionary codec.
    #[cfg(feature = "plain_codec")]
    pub fn into_plain(self) -> Option<PlainStrColumn> {
        match self {
            StrColumn::DictionaryEncoded(_) => None,
            StrColumn::Plain(column) => Some(column),
        }
    }
}

impl From<DictionaryEncodedStrColumn> for StrColumn {
    fn from(column: DictionaryEncodedStrColumn) -> StrColumn {
        StrColumn::DictionaryEncoded(column)
    }
}

#[cfg(feature = "plain_codec")]
impl From<PlainStrColumn> for StrColumn {
    fn from(column: PlainStrColumn) -> StrColumn {
        StrColumn::Plain(column)
    }
}

/// A `Bytes` column, in either codec.
///
/// The codec is part of the configuration of the column, see [`StrColumnCodec`].
///
/// Term ordinals and the term dictionary only exist for `BytesColumn::DictionaryEncoded`: code
/// that needs them has to match on the variant, and handle plain columns explicitly.
#[derive(Clone)]
pub enum BytesColumn {
    /// Sorted term dictionary, and a column of term ordinals.
    DictionaryEncoded(DictionaryEncodedBytesColumn),
    /// Values stored in blocks, without term ordinals.
    #[cfg(feature = "plain_codec")]
    Plain(PlainBytesColumn),
}

impl fmt::Debug for BytesColumn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BytesColumn::DictionaryEncoded(column) => column.fmt(f),
            #[cfg(feature = "plain_codec")]
            BytesColumn::Plain(column) => column.fmt(f),
        }
    }
}

impl BytesColumn {
    /// Returns the codec of the column.
    pub fn codec(&self) -> StrColumnCodec {
        match self {
            BytesColumn::DictionaryEncoded(_) => StrColumnCodec::Dictionary,
            #[cfg(feature = "plain_codec")]
            BytesColumn::Plain(_) => StrColumnCodec::Plain,
        }
    }

    /// Returns the index mapping docs to value row ids.
    pub fn column_index(&self) -> &ColumnIndex {
        match self {
            BytesColumn::DictionaryEncoded(column) => &column.ords().index,
            #[cfg(feature = "plain_codec")]
            BytesColumn::Plain(column) => column.column_index(),
        }
    }

    /// Consumes the column and returns its column index.
    pub fn into_column_index(self) -> ColumnIndex {
        match self {
            BytesColumn::DictionaryEncoded(column) => column.into_column_index(),
            #[cfg(feature = "plain_codec")]
            BytesColumn::Plain(column) => column.into_column_index(),
        }
    }

    pub fn get_cardinality(&self) -> Cardinality {
        self.column_index().get_cardinality()
    }

    /// Returns the number of docs in the column.
    pub fn num_docs(&self) -> RowId {
        match self {
            BytesColumn::DictionaryEncoded(column) => column.num_rows(),
            #[cfg(feature = "plain_codec")]
            BytesColumn::Plain(column) => column.num_docs(),
        }
    }

    /// Returns the number of values in the column.
    pub fn num_values(&self) -> u32 {
        match self {
            BytesColumn::DictionaryEncoded(column) => column.ords().values.num_vals(),
            #[cfg(feature = "plain_codec")]
            BytesColumn::Plain(column) => column.num_values(),
        }
    }

    /// Calls `callback` with each value of `doc`, in order, in either codec.
    ///
    /// Returns an `InvalidData` error if a term ordinal is missing from the dictionary.
    ///
    /// Meant for occasional per-doc access. A plain column reads the blocks holding the values of
    /// `doc` on each call: use a `PlainValueReader` to read many docs.
    pub fn for_each_value(&self, doc: DocId, mut callback: impl FnMut(&[u8])) -> io::Result<()> {
        match self {
            BytesColumn::DictionaryEncoded(column) => {
                let mut value: Vec<u8> = Vec::new();
                for term_ord in column.term_ords(doc) {
                    // No need to clear `value`: `ord_to_bytes` overwrites it.
                    if !column.ord_to_bytes(term_ord, &mut value)? {
                        return Err(missing_term_ord_error());
                    }
                    callback(&value);
                }
                Ok(())
            }
            #[cfg(feature = "plain_codec")]
            BytesColumn::Plain(column) => column.reader().for_each_value(doc, callback),
        }
    }

    /// Returns the dictionary-encoded column, or `None` if the column uses the plain codec.
    pub fn as_dictionary_encoded(&self) -> Option<&DictionaryEncodedBytesColumn> {
        match self {
            BytesColumn::DictionaryEncoded(column) => Some(column),
            #[cfg(feature = "plain_codec")]
            BytesColumn::Plain(_) => None,
        }
    }

    /// Returns the dictionary-encoded column, or `None` if the column uses the plain codec.
    pub fn into_dictionary_encoded(self) -> Option<DictionaryEncodedBytesColumn> {
        match self {
            BytesColumn::DictionaryEncoded(column) => Some(column),
            #[cfg(feature = "plain_codec")]
            BytesColumn::Plain(_) => None,
        }
    }

    /// Returns the plain column, or `None` if the column uses the dictionary codec.
    #[cfg(feature = "plain_codec")]
    pub fn as_plain(&self) -> Option<&PlainBytesColumn> {
        match self {
            BytesColumn::DictionaryEncoded(_) => None,
            BytesColumn::Plain(column) => Some(column),
        }
    }

    /// Returns the plain column, or `None` if the column uses the dictionary codec.
    #[cfg(feature = "plain_codec")]
    pub fn into_plain(self) -> Option<PlainBytesColumn> {
        match self {
            BytesColumn::DictionaryEncoded(_) => None,
            BytesColumn::Plain(column) => Some(column),
        }
    }
}

impl From<DictionaryEncodedBytesColumn> for BytesColumn {
    fn from(column: DictionaryEncodedBytesColumn) -> BytesColumn {
        BytesColumn::DictionaryEncoded(column)
    }
}

#[cfg(feature = "plain_codec")]
impl From<PlainBytesColumn> for BytesColumn {
    fn from(column: PlainBytesColumn) -> BytesColumn {
        BytesColumn::Plain(column)
    }
}

/// A `Str` column is a `Bytes` column whose values are valid UTF-8.
impl From<StrColumn> for BytesColumn {
    fn from(str_column: StrColumn) -> BytesColumn {
        match str_column {
            StrColumn::DictionaryEncoded(column) => {
                BytesColumn::DictionaryEncoded(DictionaryEncodedBytesColumn::from(column))
            }
            #[cfg(feature = "plain_codec")]
            StrColumn::Plain(column) => BytesColumn::Plain(PlainBytesColumn::from(column)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Cardinality, ColumnType, ColumnarReader, ColumnarWriter, DynamicColumn};

    /// Writes a `Str` and a `Bytes` column with the given codec, over 4 docs.
    ///
    /// Doc 0 has two values, doc 1 has no value, docs 2 and 3 have one value each.
    fn open_str_and_bytes_columns(codec: StrColumnCodec) -> (StrColumn, BytesColumn) {
        let mut columnar_writer = ColumnarWriter::default();
        if codec == StrColumnCodec::Plain {
            columnar_writer.set_str_column_codec("text", ColumnType::Str, codec);
            columnar_writer.set_str_column_codec("bytes", ColumnType::Bytes, codec);
        }
        for (doc, value) in [(0, "hello"), (0, "world"), (2, "hello"), (3, "")] {
            columnar_writer.record_str(doc, "text", value);
            columnar_writer.record_bytes(doc, "bytes", value.as_bytes());
        }
        let mut buffer: Vec<u8> = Vec::new();
        columnar_writer.serialize(4, None, &mut buffer).unwrap();
        let columnar = ColumnarReader::open(buffer).unwrap();
        let open_column = |column_name: &str| -> DynamicColumn {
            let handles = columnar.read_columns(column_name).unwrap();
            assert_eq!(handles.len(), 1);
            handles[0].open().unwrap()
        };
        let str_column: Option<StrColumn> = open_column("text").into();
        let bytes_column: Option<BytesColumn> = open_column("bytes").into();
        (str_column.unwrap(), bytes_column.unwrap())
    }

    fn check_columns(str_column: &StrColumn, bytes_column: &BytesColumn, codec: StrColumnCodec) {
        assert_eq!(str_column.codec(), codec);
        assert_eq!(bytes_column.codec(), codec);
        assert_eq!(str_column.get_cardinality(), Cardinality::Multivalued);
        assert_eq!(bytes_column.get_cardinality(), Cardinality::Multivalued);
        assert_eq!(str_column.num_docs(), 4);
        assert_eq!(bytes_column.num_docs(), 4);
        assert_eq!(str_column.num_values(), 4);
        assert_eq!(bytes_column.num_values(), 4);
        assert_eq!(str_column.column_index().value_row_ids(0), 0..2);
        assert!(str_column.column_index().value_row_ids(1).is_empty());
        assert_eq!(bytes_column.column_index().value_row_ids(3), 3..4);
        assert_eq!(
            str_column.as_dictionary_encoded().is_some(),
            codec == StrColumnCodec::Dictionary
        );
        assert_eq!(
            bytes_column.as_dictionary_encoded().is_some(),
            codec == StrColumnCodec::Dictionary
        );
        let column_index = str_column.clone().into_column_index();
        assert_eq!(column_index.get_cardinality(), Cardinality::Multivalued);
        let mut str_values: Vec<String> = Vec::new();
        str_column
            .for_each_value(0, |value| str_values.push(value.to_string()))
            .unwrap();
        assert_eq!(str_values, ["hello", "world"]);
        let mut bytes_values: Vec<Vec<u8>> = Vec::new();
        for doc in 0..4 {
            bytes_column
                .for_each_value(doc, |value| bytes_values.push(value.to_vec()))
                .unwrap();
        }
        assert_eq!(bytes_values, [&b"hello"[..], b"world", b"hello", b""]);
        let str_as_bytes_column = BytesColumn::from(str_column.clone());
        assert_eq!(str_as_bytes_column.codec(), codec);
        assert_eq!(str_as_bytes_column.num_values(), 4);
    }

    #[test]
    fn test_dictionary_encoded_str_and_bytes_columns() {
        let (str_column, bytes_column) = open_str_and_bytes_columns(StrColumnCodec::Dictionary);
        check_columns(&str_column, &bytes_column, StrColumnCodec::Dictionary);
        let dictionary_encoded_str_column = str_column.into_dictionary_encoded().unwrap();
        assert_eq!(dictionary_encoded_str_column.num_terms(), 3);
        let dictionary_encoded_bytes_column = bytes_column.into_dictionary_encoded().unwrap();
        assert_eq!(dictionary_encoded_bytes_column.num_terms(), 3);
    }

    #[cfg(feature = "plain_codec")]
    #[test]
    fn test_plain_str_and_bytes_columns() {
        let (str_column, bytes_column) = open_str_and_bytes_columns(StrColumnCodec::Plain);
        check_columns(&str_column, &bytes_column, StrColumnCodec::Plain);
        assert!(str_column.as_plain().is_some());
        assert!(bytes_column.as_plain().is_some());
        assert!(str_column.clone().into_dictionary_encoded().is_none());
        assert!(bytes_column.clone().into_dictionary_encoded().is_none());
        let plain_str_column = str_column.into_plain().unwrap();
        let mut value = String::new();
        plain_str_column
            .reader()
            .append_str_value(1, &mut value)
            .unwrap();
        assert_eq!(value, "world");
        assert_eq!(bytes_column.into_plain().unwrap().num_values(), 4);
    }

    #[cfg(feature = "plain_codec")]
    #[test]
    fn test_dictionary_encoded_columns_have_no_plain_variant() {
        let (str_column, bytes_column) = open_str_and_bytes_columns(StrColumnCodec::Dictionary);
        assert!(str_column.as_plain().is_none());
        assert!(bytes_column.into_plain().is_none());
    }
}
