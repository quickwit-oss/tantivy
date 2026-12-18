//! Merge of `Str` and `Bytes` columns into a plain-encoded column.

use std::io;
use std::sync::Arc;

use crate::column::PlainColumnSerializer;
use crate::column_index::SerializableColumnIndex;
use crate::{
    ColumnIndex, ColumnValues, DictionaryEncodedBytesColumn, MergeRowOrder, PlainBytesColumn,
    PlainValueReader, RowId, TermCache,
};

/// A `Str` or `Bytes` column merged into a plain column.
///
/// Invariant: `column_index` is the column index of the column read by `value_reader`.
pub(crate) struct MergePlainInputColumn {
    pub column_index: ColumnIndex,
    pub value_reader: InputValueReader,
}

impl MergePlainInputColumn {
    /// A dictionary encoded input. Its values are converted.
    ///
    /// All of the terms of its dictionary are decoded here, in one pass over the dictionary: they
    /// stay in memory for the whole merge.
    pub(crate) fn from_dictionary(
        bytes_column: DictionaryEncodedBytesColumn,
    ) -> io::Result<MergePlainInputColumn> {
        let term_cache = TermCache::from_dictionary(bytes_column.dictionary())?;
        Ok(MergePlainInputColumn {
            column_index: bytes_column.term_ord_column.index.clone(),
            value_reader: InputValueReader::Dictionary {
                term_ords: bytes_column.term_ord_column.values.clone(),
                term_cache,
            },
        })
    }

    pub(crate) fn from_plain(plain_bytes_column: PlainBytesColumn) -> MergePlainInputColumn {
        MergePlainInputColumn {
            column_index: plain_bytes_column.column_index().clone(),
            value_reader: InputValueReader::Plain(plain_bytes_column.reader()),
        }
    }
}

/// Reads the values of a `MergePlainInputColumn` from their value index.
pub(crate) enum InputValueReader {
    /// A value is the term of its term ordinal, read from the decoded terms.
    Dictionary {
        term_ords: Arc<dyn ColumnValues<u64>>,
        /// All of the terms of the dictionary, indexed by term ordinal.
        term_cache: TermCache,
    },
    /// Keeps its current block: reading values in increasing order loads each block once.
    Plain(PlainValueReader),
}

impl InputValueReader {
    fn num_values(&self) -> u32 {
        match self {
            InputValueReader::Dictionary { term_ords, .. } => term_ords.num_vals(),
            InputValueReader::Plain(plain_value_reader) => plain_value_reader.column().num_values(),
        }
    }

    /// Returns the value at `value_idx`. `value_buffer` is a scratch buffer.
    ///
    /// Precondition: `value_idx < self.num_values()`.
    fn read_value<'a>(
        &'a mut self,
        value_idx: RowId,
        value_buffer: &'a mut Vec<u8>,
    ) -> io::Result<&'a [u8]> {
        match self {
            InputValueReader::Dictionary {
                term_ords,
                term_cache,
            } => {
                let term_ord = term_ords.get_val(value_idx);
                if term_ord >= term_cache.num_terms() as u64 {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("term ordinal {term_ord} missing from the dictionary"),
                    ));
                }
                Ok(term_cache.get(term_ord as usize))
            }
            InputValueReader::Plain(plain_value_reader) => {
                value_buffer.clear();
                plain_value_reader.append_value(value_idx, value_buffer)?;
                Ok(value_buffer)
            }
        }
    }
}

/// Serializes the merge of `inputs` as a plain column.
///
/// Contract: `inputs` has one entry per merged columnar, in the order of `merge_row_order`, and
/// `column_index` is the merge of their column indexes (with an empty index for missing
/// inputs). The values are then written in the order expected by `column_index`.
pub(crate) fn merge_plain_column(
    column_index: SerializableColumnIndex<'_>,
    mut inputs: Vec<Option<MergePlainInputColumn>>,
    merge_row_order: &MergeRowOrder,
    output: impl io::Write,
) -> io::Result<()> {
    let mut plain_serializer = PlainColumnSerializer::new(output);
    let mut value_buffer: Vec<u8> = Vec::new();
    match merge_row_order {
        MergeRowOrder::Stack(_) => {
            // TODO optimization opportunity: we could stack blocks like this is done in the
            // docstore to avoid compression/recompression.
            //
            // No row is deleted or moved: the values are the values of each input, in order.
            for mut input in inputs.into_iter().flatten() {
                for value_idx in 0..input.value_reader.num_values() {
                    let value = input
                        .value_reader
                        .read_value(value_idx, &mut value_buffer)?;
                    plain_serializer.add_value(value)?;
                }
            }
        }
        MergeRowOrder::Shuffled(shuffle_merge_order) => {
            for row_addr in shuffle_merge_order.iter_new_to_old_row_addrs() {
                let Some(input) = inputs[row_addr.segment_ord as usize].as_mut() else {
                    continue;
                };
                for value_idx in input.column_index.value_row_ids(row_addr.row_id) {
                    let value = input
                        .value_reader
                        .read_value(value_idx, &mut value_buffer)?;
                    plain_serializer.add_value(value)?;
                }
            }
        }
    }
    plain_serializer.finish(column_index)
}
