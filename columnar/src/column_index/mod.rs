//! # `column_index`
//!
//! `column_index` provides rank and select operations to associate positions when not all
//! documents have exactly one element.

mod merge;
mod multivalued_index;
mod optional_index;
mod serialize;

use std::ops::Range;

use common::StrictlySortedU32Slice;
pub use merge::merge_column_index;
pub use multivalued_index::MultiValueIndex;
pub(crate) use multivalued_index::SerializableMultivalueIndex;
pub use optional_index::{OptionalIndex, Set};
pub use serialize::{
    SerializableColumnIndex, SerializableOptionalIndex, open_column_index, serialize_column_index,
};

use crate::{Cardinality, DocId, RowId};

#[derive(Clone, Debug)]
pub enum ColumnIndex {
    Empty {
        num_docs: u32,
    },
    Full,
    Optional(OptionalIndex),
    /// In addition, at index num_rows, an extra value is added
    /// containing the overall number of values.
    Multivalued(MultiValueIndex),
}

impl From<OptionalIndex> for ColumnIndex {
    fn from(optional_index: OptionalIndex) -> ColumnIndex {
        ColumnIndex::Optional(optional_index)
    }
}

impl From<MultiValueIndex> for ColumnIndex {
    fn from(multi_value_index: MultiValueIndex) -> ColumnIndex {
        ColumnIndex::Multivalued(multi_value_index)
    }
}

impl ColumnIndex {
    /// Returns the cardinality of the column index.
    ///
    /// By convention, if the column contains no docs, we consider that it is
    /// full.
    #[inline]
    pub fn get_cardinality(&self) -> Cardinality {
        match self {
            ColumnIndex::Empty { num_docs: 0 } | ColumnIndex::Full => Cardinality::Full,
            ColumnIndex::Empty { .. } => Cardinality::Optional,
            ColumnIndex::Optional(_) => Cardinality::Optional,
            ColumnIndex::Multivalued(_) => Cardinality::Multivalued,
        }
    }

    /// Returns the number of docs of the column index.
    ///
    /// Returns `None` for a `Full` index: it does not store its number of docs, which is the
    /// number of values of the column.
    pub fn num_docs(&self) -> Option<RowId> {
        match self {
            ColumnIndex::Empty { num_docs } => Some(*num_docs),
            ColumnIndex::Full => None,
            ColumnIndex::Optional(optional_index) => Some(optional_index.num_docs()),
            ColumnIndex::Multivalued(multivalued_index) => Some(multivalued_index.num_docs()),
        }
    }

    /// Returns true if and only if there are at least one value associated to the row.
    pub fn has_value(&self, doc_id: DocId) -> bool {
        match self {
            ColumnIndex::Empty { .. } => false,
            ColumnIndex::Full => true,
            ColumnIndex::Optional(optional_index) => optional_index.contains(doc_id),
            ColumnIndex::Multivalued(multivalued_index) => {
                !multivalued_index.range(doc_id).is_empty()
            }
        }
    }

    pub fn value_row_ids(&self, doc_id: DocId) -> Range<RowId> {
        match self {
            ColumnIndex::Empty { .. } => 0..0,
            ColumnIndex::Full => doc_id..doc_id + 1,
            ColumnIndex::Optional(optional_index) => {
                if let Some(val) = optional_index.rank_if_exists(doc_id) {
                    val..val + 1
                } else {
                    0..0
                }
            }
            ColumnIndex::Multivalued(multivalued_index) => multivalued_index.range(doc_id),
        }
    }

    /// Returns the row ids of the values of the document, or `None` if the document is null.
    ///
    /// Contrary to `value_row_ids`, this makes it possible to tell an empty array (an empty range)
    /// from a missing value (`None`).
    pub fn value_row_ids_opt(&self, doc_id: DocId) -> Option<Range<RowId>> {
        match self {
            ColumnIndex::Empty { .. } | ColumnIndex::Full | ColumnIndex::Optional(_) => {
                Some(self.value_row_ids(doc_id)).filter(|row_ids| !row_ids.is_empty())
            }
            ColumnIndex::Multivalued(multivalued_index) => multivalued_index.range_opt(doc_id),
        }
    }

    /// Translates a block of docis to row_ids.
    ///
    /// returns the row_ids and the matching docids on the same index
    /// e.g.
    /// DocId In:  [0, 5, 6]
    /// DocId Out: [0, 0, 6, 6]
    /// RowId Out: [0, 1, 2, 3]
    #[inline]
    pub fn docids_to_rowids(
        &self,
        doc_ids: StrictlySortedU32Slice<'_>,
        doc_ids_out: &mut Vec<DocId>,
        row_ids: &mut Vec<RowId>,
    ) {
        match self {
            ColumnIndex::Empty { .. } => {}
            ColumnIndex::Full => {
                doc_ids_out.extend_from_slice(&doc_ids);
                row_ids.extend_from_slice(&doc_ids);
            }
            ColumnIndex::Optional(optional_index) => {
                optional_index.rank_if_exists_batch(doc_ids, doc_ids_out, row_ids);
            }
            ColumnIndex::Multivalued(multivalued_index) => {
                for doc_id in doc_ids {
                    for row_id in multivalued_index.range(*doc_id) {
                        doc_ids_out.push(*doc_id);
                        row_ids.push(row_id);
                    }
                }
            }
        }
    }

    /// Appends the row ids of all of the values of `doc_ids` to `row_ids`.
    ///
    /// Returns the number of docs of `doc_ids` that have at least one value.
    ///
    /// Cheaper than [`Self::docids_to_rowids`], for callers that do not need the doc of each row.
    pub fn append_rowids(
        &self,
        doc_ids: StrictlySortedU32Slice<'_>,
        row_ids: &mut Vec<RowId>,
    ) -> usize {
        match self {
            ColumnIndex::Empty { .. } => 0,
            ColumnIndex::Full => {
                row_ids.extend_from_slice(&doc_ids);
                doc_ids.len()
            }
            ColumnIndex::Optional(optional_index) => {
                let previous_len: usize = row_ids.len();
                row_ids.reserve(doc_ids.len());
                optional_index
                    .for_each_rank_if_exists(doc_ids, |_doc_id, row_id| row_ids.push(row_id));
                row_ids.len() - previous_len
            }
            ColumnIndex::Multivalued(multivalued_index) => {
                let mut num_docs_with_value = 0;
                for &doc_id in doc_ids {
                    let row_id_range: Range<RowId> = multivalued_index.range(doc_id);
                    num_docs_with_value += usize::from(!row_id_range.is_empty());
                    row_ids.extend(row_id_range);
                }
                num_docs_with_value
            }
        }
    }

    pub fn docid_range_to_rowids(&self, doc_id_range: Range<DocId>) -> Range<RowId> {
        match self {
            ColumnIndex::Empty { .. } => 0..0,
            ColumnIndex::Full => doc_id_range,
            ColumnIndex::Optional(optional_index) => {
                let row_start = optional_index.rank(doc_id_range.start);
                let row_end = optional_index.rank(doc_id_range.end);
                row_start..row_end
            }
            ColumnIndex::Multivalued(multivalued_index) => match multivalued_index {
                MultiValueIndex::MultiValueIndexV1(index) => {
                    let row_start = index.start_index_column.get_val(doc_id_range.start);
                    let row_end = index.start_index_column.get_val(doc_id_range.end);
                    row_start..row_end
                }
                MultiValueIndex::MultiValueIndexV2(index) => {
                    // In this case we will use the optional_index select the next values
                    // that are valid. There are different cases to consider:
                    // Not exists below means does not exist in the optional
                    // index, because it is null.
                    // * doc_id_range may cover a range of docids which are non existent
                    // => rank
                    //   will give us the next document outside the range with a value. They both
                    //   get the same rank and therefore return a zero range
                    //
                    // * doc_id_range.start and doc_id_range.end may not exist, but docids in
                    // between may have values
                    // => rank will give us the next document outside the range with a value.
                    //
                    // * doc_id_range.start may be not existent but doc_id_range.end may exist
                    // * doc_id_range.start may exist but doc_id_range.end may not exist
                    // * doc_id_range.start and doc_id_range.end may exist
                    // => rank on doc_id_range.end will give use the next value, which matches
                    // how the `start_index_column` works, so we get the value start of the next
                    // docid which we use to create the exclusive range.
                    //
                    let rank_start = index.optional_index.rank(doc_id_range.start);
                    let row_start = index.start_index_column.get_val(rank_start);
                    let rank_end = index.optional_index.rank(doc_id_range.end);
                    let row_end = index.start_index_column.get_val(rank_end);

                    row_start..row_end
                }
            },
        }
    }

    pub fn select_batch_in_place(&self, doc_id_start: DocId, rank_ids: &mut Vec<RowId>) {
        match self {
            ColumnIndex::Empty { .. } => {
                rank_ids.clear();
            }
            ColumnIndex::Full => {
                // No need to do anything:
                // value_idx and row_idx are the same.
            }
            ColumnIndex::Optional(optional_index) => {
                optional_index.select_batch(&mut rank_ids[..]);
            }
            ColumnIndex::Multivalued(multivalued_index) => {
                multivalued_index.select_batch_in_place(doc_id_start, rank_ids)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use common::StrictlySortedU32Slice;

    use crate::column_index::{MultiValueIndex, OptionalIndex};
    use crate::{Cardinality, ColumnIndex, DocId, RowId};

    #[test]
    fn test_column_index_get_cardinality() {
        assert_eq!(
            ColumnIndex::Empty { num_docs: 0 }.get_cardinality(),
            Cardinality::Full
        );
        assert_eq!(ColumnIndex::Full.get_cardinality(), Cardinality::Full);
        assert_eq!(
            ColumnIndex::Empty { num_docs: 1 }.get_cardinality(),
            Cardinality::Optional
        );
    }

    #[test]
    fn test_append_rowids_matches_docids_to_rowids() {
        let column_indexes: [ColumnIndex; 4] = [
            ColumnIndex::Empty { num_docs: 6 },
            ColumnIndex::Full,
            OptionalIndex::for_test(6, &[1, 3, 4]).into(),
            // Docs 1 and 4 have no value.
            MultiValueIndex::for_test(&[0, 2, 2, 5, 6, 6, 7]).into(),
        ];
        let doc_id_blocks: [&[DocId]; 5] = [&[], &[1], &[0, 1, 2, 3, 4, 5], &[0, 2, 5], &[1, 4]];
        for column_index in &column_indexes {
            for doc_ids in doc_id_blocks {
                let doc_ids: StrictlySortedU32Slice =
                    StrictlySortedU32Slice::try_new(doc_ids).unwrap();
                let mut expected_doc_ids: Vec<DocId> = Vec::new();
                // The row ids are appended: the existing content is kept.
                let mut expected_row_ids: Vec<RowId> = vec![42];
                column_index.docids_to_rowids(
                    doc_ids,
                    &mut expected_doc_ids,
                    &mut expected_row_ids,
                );
                expected_doc_ids.dedup();

                let mut row_ids: Vec<RowId> = vec![42];
                let num_docs_with_value: usize = column_index.append_rowids(doc_ids, &mut row_ids);
                assert_eq!(row_ids, expected_row_ids);
                assert_eq!(num_docs_with_value, expected_doc_ids.len());
            }
        }
    }
}
