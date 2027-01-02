mod merge_dict_column;
mod merge_mapping;
#[cfg(feature = "plain_codec")]
mod merge_plain_column;
mod term_merger;

use std::collections::{HashMap, HashSet};
use std::io;
use std::net::Ipv6Addr;
use std::sync::Arc;

pub use merge_dict_column::compute_merged_term_ord_mapping;
pub use merge_mapping::{MergeRowOrder, ShuffleMergeOrder, StackMergeOrder};

use super::writer::ColumnarSerializer;
use crate::column::{serialize_column_mappable_to_u64, serialize_column_mappable_to_u128};
use crate::column_values::MergedColumnValues;
use crate::columnar::merge::merge_dict_column::merge_dict_column;
use crate::columnar::writer::CompatibleNumericalTypes;
use crate::columnar::{ColumnTypeAndCodec, ColumnarReader, StrColumnCodec};
use crate::dynamic_column::DynamicColumn;
use crate::{
    BytesColumn, Column, ColumnIndex, ColumnType, ColumnValues, DictionaryEncodedBytesColumn,
    DynamicColumnHandle, EmptyColumnValues, NumericalType, NumericalValue,
};

/// Column types are grouped into different categories.
/// After merge, all columns belonging to the same category are coerced to
/// the same column type.
///
/// In practise, today, only Numerical columns are coerced into one type today.
///
/// See also [README.md].
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub(crate) enum ColumnTypeCategory {
    Numerical,
    Bytes,
    Str,
    Bool,
    IpAddr,
    DateTime,
}

impl From<ColumnType> for ColumnTypeCategory {
    fn from(column_type: ColumnType) -> Self {
        match column_type {
            ColumnType::I64 => ColumnTypeCategory::Numerical,
            ColumnType::U64 => ColumnTypeCategory::Numerical,
            ColumnType::F64 => ColumnTypeCategory::Numerical,
            ColumnType::Bytes => ColumnTypeCategory::Bytes,
            ColumnType::Str => ColumnTypeCategory::Str,
            ColumnType::Bool => ColumnTypeCategory::Bool,
            ColumnType::IpAddr => ColumnTypeCategory::IpAddr,
            ColumnType::DateTime => ColumnTypeCategory::DateTime,
        }
    }
}

/// Merge several columnar table together.
///
/// If several columns with the same name are conflicting with the numerical types in the
/// input columnars, the first type compatible out of i64, u64, f64 in that order will be used.
///
/// `require_columns` makes it possible to ensure that some columns will be present in the
/// resulting columnar. When a required column is a numerical column type, one of two things can
/// happen:
/// - If the required column type is compatible with all of the input columnar, the resulting merged
///   columnar will simply coerce the input column and use the required column type.
/// - If the required column type is incompatible with one of the input columnar, the merged will
///   fail with an InvalidData error.
///
/// `merge_row_order` makes it possible to remove or reorder row in the resulting
/// `Columnar` table.
///
/// Reminder: a string and a numerical column may bare the same column name. This is not
/// considered a conflict.
///
/// Required columns use the dictionary codec. See [`merge_columnar_with_codecs`].
pub fn merge_columnar(
    columnar_readers: &[&ColumnarReader],
    required_columns: &[(String, ColumnType)],
    merge_row_order: MergeRowOrder,
    output: &mut impl io::Write,
) -> io::Result<()> {
    let required_columns_with_codecs: Vec<(String, ColumnTypeAndCodec)> = required_columns
        .iter()
        .map(|(column_name, column_type)| {
            let column_type_and_codec =
                ColumnTypeAndCodec::new(*column_type, StrColumnCodec::Dictionary)
                    .expect("the dictionary codec is valid for every column type");
            (column_name.clone(), column_type_and_codec)
        })
        .collect();
    merge_columnar_with_codecs(
        columnar_readers,
        &required_columns_with_codecs,
        merge_row_order,
        output,
    )
}

/// Same as [`merge_columnar`], with a codec for each required column.
///
/// A merged `Str` or `Bytes` column is plain-encoded if at least one of its inputs is plain, or
/// if it is required with the plain codec. Dictionary encoded inputs are then converted. A plain
/// input is never converted to the dictionary codec.
pub fn merge_columnar_with_codecs(
    columnar_readers: &[&ColumnarReader],
    required_columns: &[(String, ColumnTypeAndCodec)],
    merge_row_order: MergeRowOrder,
    output: &mut impl io::Write,
) -> io::Result<()> {
    let mut serializer = ColumnarSerializer::new(output);
    let num_docs_per_columnar = columnar_readers
        .iter()
        .map(|reader| reader.num_docs())
        .collect::<Vec<u32>>();

    let columns_to_merge: HashMap<(String, ColumnTypeCategory), GroupedColumnsHandle> =
        group_columns_for_merge(columnar_readers, required_columns)?;

    // The serializer requires the columns in the order of their keys in the sstable.
    // The keys takes the form: (column name, type_code).
    //
    // The type code is a 8bit code that contains both the column type and its codec.
    // At this point, we do not really know what the column type will be, if the column is
    // numerical. (Later, we will open the actual columns and identify the right destination
    // column type based on min/max.)
    //
    // However, we know there will be only one numerical column for a given name, and we know f64,
    // i64, u64 are at the same position in the ordering.
    //
    // That's exactly what merge_key_code does.
    //
    // Therefore, computing the type code as if any numerical type will be `i64` gives us the right
    // order.
    let mut columns_to_merge: Vec<(
        String,
        ColumnTypeCategory,
        StrColumnCodec,
        GroupedColumnsHandle,
    )> = columns_to_merge
        .into_iter()
        .map(|((column_name, column_type_category), grouped_columns)| {
            let codec = grouped_columns.str_codec_after_merge();
            (column_name, column_type_category, codec, grouped_columns)
        })
        .collect();
    columns_to_merge.sort_by(|left, right| {
        let left_key = (&left.0, merge_key_code(left.1, left.2));
        let right_key = (&right.0, merge_key_code(right.1, right.2));
        left_key.cmp(&right_key)
    });
    for (column_name, _column_type_category, codec, grouped_columns) in columns_to_merge {
        #[cfg(not(feature = "plain_codec"))]
        if codec == StrColumnCodec::Plain {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "merging plain-encoded columns requires the `plain_codec` feature",
            ));
        }
        let grouped_columns = grouped_columns.open(&merge_row_order)?;
        if grouped_columns.is_empty() {
            continue;
        }

        let column_type_after_merge = grouped_columns.column_type_after_merge();
        let mut columns = grouped_columns.columns;
        // Make sure the number of columns is the same as the number of columnar readers.
        // Or num_docs_per_columnar would be incorrect.
        assert_eq!(columns.len(), columnar_readers.len());
        coerce_columns(column_type_after_merge, &mut columns)?;

        // `str_codec_after_merge` is `Dictionary` for the columns other than `Str` and `Bytes`.
        let column_type_and_codec = ColumnTypeAndCodec::new(column_type_after_merge, codec)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "the plain codec is only supported for str and bytes columns",
                )
            })?;
        let mut column_serializer =
            serializer.start_serialize_column(column_name.as_bytes(), column_type_and_codec);
        merge_column(
            column_type_and_codec,
            &num_docs_per_columnar,
            columns,
            &merge_row_order,
            &mut column_serializer,
        )?;
        column_serializer.finalize()?;
    }

    serializer.finalize(merge_row_order.num_rows())?;
    Ok(())
}

/// Returns the `Str` or `Bytes` column of `dynamic_column_opt`, as a `BytesColumn`.
///
/// Returns `None` if there is no column, or if the column has another type.
fn into_bytes_column(dynamic_column_opt: Option<DynamicColumn>) -> Option<BytesColumn> {
    match dynamic_column_opt? {
        DynamicColumn::Str(str_column) => Some(BytesColumn::from(str_column)),
        DynamicColumn::Bytes(bytes_column) => Some(bytes_column),
        _ => None,
    }
}

fn dynamic_column_to_u64_monotonic(dynamic_column: DynamicColumn) -> Option<Column<u64>> {
    match dynamic_column {
        DynamicColumn::Bool(column) => Some(column.to_u64_monotonic()),
        DynamicColumn::I64(column) => Some(column.to_u64_monotonic()),
        DynamicColumn::U64(column) => Some(column.to_u64_monotonic()),
        DynamicColumn::F64(column) => Some(column.to_u64_monotonic()),
        DynamicColumn::DateTime(column) => Some(column.to_u64_monotonic()),
        DynamicColumn::IpAddr(_) | DynamicColumn::Bytes(_) | DynamicColumn::Str(_) => None,
    }
}

/// Returns the key code of the merged column of a category, used to sort the merged columns.
///
/// For the numerical category, the actual numerical type is only known after opening the
/// columns. Any numerical code works will give us the right order, because the numerical
/// types are grouped together.
///
/// `codec` is only used for the `Bytes` and `Str` categories.
fn merge_key_code(column_type_category: ColumnTypeCategory, codec: StrColumnCodec) -> u8 {
    let column_type_and_codec = match column_type_category {
        ColumnTypeCategory::Numerical => ColumnTypeAndCodec::I64,
        ColumnTypeCategory::Bytes => ColumnTypeAndCodec::Bytes(codec),
        ColumnTypeCategory::Str => ColumnTypeAndCodec::Str(codec),
        ColumnTypeCategory::Bool => ColumnTypeAndCodec::Bool,
        ColumnTypeCategory::IpAddr => ColumnTypeAndCodec::IpAddr,
        ColumnTypeCategory::DateTime => ColumnTypeAndCodec::DateTime,
    };
    column_type_and_codec.to_code()
}

fn merge_column(
    column_type_and_codec: ColumnTypeAndCodec,
    num_docs_per_column: &[u32],
    columns_to_merge: Vec<Option<DynamicColumn>>,
    merge_row_order: &MergeRowOrder,
    wrt: &mut impl io::Write,
) -> io::Result<()> {
    match column_type_and_codec {
        ColumnTypeAndCodec::I64
        | ColumnTypeAndCodec::U64
        | ColumnTypeAndCodec::F64
        | ColumnTypeAndCodec::DateTime
        | ColumnTypeAndCodec::Bool => {
            let mut column_indexes: Vec<ColumnIndex> = Vec::with_capacity(columns_to_merge.len());
            let mut column_values: Vec<Option<Arc<dyn ColumnValues>>> =
                Vec::with_capacity(columns_to_merge.len());
            for (i, dynamic_column_opt) in columns_to_merge.into_iter().enumerate() {
                match dynamic_column_opt.and_then(dynamic_column_to_u64_monotonic) {
                    Some(Column { index: idx, values }) => {
                        column_indexes.push(idx);
                        column_values.push(Some(values));
                    }
                    None => {
                        column_indexes.push(ColumnIndex::Empty {
                            num_docs: num_docs_per_column[i],
                        });
                        column_values.push(None);
                    }
                }
            }
            let merged_column_index =
                crate::column_index::merge_column_index(&column_indexes[..], merge_row_order);
            let merge_column_values = MergedColumnValues {
                column_indexes: &column_indexes[..],
                column_values: &column_values[..],
                merge_row_order,
            };
            serialize_column_mappable_to_u64(merged_column_index, &merge_column_values, wrt)?;
        }
        ColumnTypeAndCodec::IpAddr => {
            let mut column_indexes: Vec<ColumnIndex> = Vec::with_capacity(columns_to_merge.len());
            let mut column_values: Vec<Option<Arc<dyn ColumnValues<Ipv6Addr>>>> =
                Vec::with_capacity(columns_to_merge.len());
            for (i, dynamic_column_opt) in columns_to_merge.into_iter().enumerate() {
                if let Some(DynamicColumn::IpAddr(Column { index: idx, values })) =
                    dynamic_column_opt
                {
                    column_indexes.push(idx);
                    column_values.push(Some(values));
                } else {
                    column_indexes.push(ColumnIndex::Empty {
                        num_docs: num_docs_per_column[i],
                    });
                    column_values.push(None);
                }
            }

            let merged_column_index =
                crate::column_index::merge_column_index(&column_indexes[..], merge_row_order);
            let merge_column_values = MergedColumnValues {
                column_indexes: &column_indexes[..],
                column_values: &column_values,
                merge_row_order,
            };

            serialize_column_mappable_to_u128(merged_column_index, &merge_column_values, wrt)?;
        }
        #[cfg(feature = "plain_codec")]
        ColumnTypeAndCodec::Bytes(StrColumnCodec::Plain)
        | ColumnTypeAndCodec::Str(StrColumnCodec::Plain) => {
            use merge_plain_column::{MergePlainInputColumn, merge_plain_column};
            let mut column_indexes: Vec<ColumnIndex> = Vec::with_capacity(columns_to_merge.len());
            let mut inputs: Vec<Option<MergePlainInputColumn>> =
                Vec::with_capacity(columns_to_merge.len());
            for (i, dynamic_column_opt) in columns_to_merge.into_iter().enumerate() {
                // Inputs can use either codec: a single plain input makes the merged column plain.
                let input_opt = match into_bytes_column(dynamic_column_opt) {
                    Some(BytesColumn::DictionaryEncoded(bytes_column)) => {
                        Some(MergePlainInputColumn::from_dictionary(bytes_column)?)
                    }
                    Some(BytesColumn::Plain(plain_bytes_column)) => {
                        Some(MergePlainInputColumn::from_plain(plain_bytes_column))
                    }
                    None => None,
                };
                let column_index = match &input_opt {
                    Some(input) => input.column_index.clone(),
                    None => ColumnIndex::Empty {
                        num_docs: num_docs_per_column[i],
                    },
                };
                column_indexes.push(column_index);
                inputs.push(input_opt);
            }
            let merged_column_index =
                crate::column_index::merge_column_index(&column_indexes[..], merge_row_order);
            merge_plain_column(merged_column_index, inputs, merge_row_order, wrt)?;
        }
        #[cfg(not(feature = "plain_codec"))]
        ColumnTypeAndCodec::Bytes(StrColumnCodec::Plain)
        | ColumnTypeAndCodec::Str(StrColumnCodec::Plain) => {
            unreachable!("`merge_columnar_with_codecs` rejects plain columns without the feature")
        }
        ColumnTypeAndCodec::Bytes(StrColumnCodec::Dictionary)
        | ColumnTypeAndCodec::Str(StrColumnCodec::Dictionary) => {
            let mut column_indexes: Vec<ColumnIndex> = Vec::with_capacity(columns_to_merge.len());
            let mut bytes_columns: Vec<Option<DictionaryEncodedBytesColumn>> =
                Vec::with_capacity(columns_to_merge.len());
            for (i, dynamic_column_opt) in columns_to_merge.into_iter().enumerate() {
                match into_bytes_column(dynamic_column_opt) {
                    Some(BytesColumn::DictionaryEncoded(bytes_column)) => {
                        column_indexes.push(bytes_column.term_ord_column.index.clone());
                        bytes_columns.push(Some(bytes_column));
                    }
                    #[cfg(feature = "plain_codec")]
                    Some(BytesColumn::Plain(_)) => {
                        unreachable!("a plain input makes the merged column plain");
                    }
                    None => {
                        column_indexes.push(ColumnIndex::Empty {
                            num_docs: num_docs_per_column[i],
                        });
                        bytes_columns.push(None);
                    }
                }
            }
            let merged_column_index =
                crate::column_index::merge_column_index(&column_indexes[..], merge_row_order);
            merge_dict_column(merged_column_index, &bytes_columns, merge_row_order, wrt)?;
        }
    }
    Ok(())
}

struct GroupedColumns {
    required_column_type: Option<ColumnType>,
    columns: Vec<Option<DynamicColumn>>,
}

impl GroupedColumns {
    /// Check is column group can be skipped during serialization.
    fn is_empty(&self) -> bool {
        self.required_column_type.is_none() && self.columns.iter().all(Option::is_none)
    }

    /// Returns the column type after merge.
    ///
    /// This method does not check if the column types can actually be coerced to
    /// this type.
    fn column_type_after_merge(&self) -> ColumnType {
        if let Some(required_type) = self.required_column_type {
            return required_type;
        }
        let column_type: HashSet<ColumnType> = self
            .columns
            .iter()
            .flatten()
            .map(|column| column.column_type())
            .collect();
        if column_type.len() == 1 {
            return column_type.into_iter().next().unwrap();
        }
        // At the moment, only the numerical column type category has more than one possible
        // column type.
        assert!(
            self.columns
                .iter()
                .flatten()
                .all(|el| ColumnTypeCategory::from(el.column_type())
                    == ColumnTypeCategory::Numerical)
        );
        merged_numerical_columns_type(self.columns.iter().flatten()).into()
    }
}

struct GroupedColumnsHandle {
    required_column_type: Option<ColumnType>,
    /// True if the column is required with the plain codec.
    is_required_plain: bool,
    columns: Vec<Option<DynamicColumnHandle>>,
}

impl GroupedColumnsHandle {
    fn new(num_columnars: usize) -> Self {
        GroupedColumnsHandle {
            required_column_type: None,
            is_required_plain: false,
            columns: vec![None; num_columnars],
        }
    }

    /// Returns the codec of the merged column: plain if it is required plain, or if one of the
    /// inputs is plain (even if all of its rows are deleted by the merge).
    fn str_codec_after_merge(&self) -> StrColumnCodec {
        let has_plain_input = self
            .columns
            .iter()
            .flatten()
            .any(|handle| handle.str_codec() == Some(StrColumnCodec::Plain));
        if self.is_required_plain || has_plain_input {
            StrColumnCodec::Plain
        } else {
            StrColumnCodec::Dictionary
        }
    }
    fn open(self, merge_row_order: &MergeRowOrder) -> io::Result<GroupedColumns> {
        let mut columns: Vec<Option<DynamicColumn>> = Vec::new();
        for (columnar_id, column) in self.columns.iter().enumerate() {
            if let Some(column) = column {
                let column = column.open()?;
                // We skip columns that end up with 0 documents.
                // That way, we make sure they don't end up influencing the merge type or
                // creating empty columns.

                if is_empty_after_merge(merge_row_order, &column, columnar_id) {
                    columns.push(None);
                } else if column.is_numerical()
                    && !has_values_after_merge(merge_row_order, &column, columnar_id)
                {
                    // Only empty arrays are left. The values that are being deleted should not
                    // influence the merge type either.
                    let column_index = column.column_index().clone();
                    let numerical_type = column
                        .column_type()
                        .numerical_type()
                        .expect("the column is numerical");
                    columns.push(Some(retype_numerical_column_without_values(
                        numerical_type,
                        column_index,
                    )));
                } else {
                    columns.push(Some(column));
                }
            } else {
                columns.push(None);
            }
        }
        Ok(GroupedColumns {
            required_column_type: self.required_column_type,
            columns,
        })
    }

    /// Set the dynamic column for a given columnar.
    fn set_column(&mut self, columnar_id: usize, column: DynamicColumnHandle) {
        self.columns[columnar_id] = Some(column);
    }

    /// Force the existence of a column, as well as its type and codec.
    fn require_type(&mut self, required_type_and_codec: ColumnTypeAndCodec) -> io::Result<()> {
        self.is_required_plain |= required_type_and_codec.is_plain();
        let required_type = required_type_and_codec.column_type();
        if let Some(existing_required_type) = self.required_column_type {
            if existing_required_type == required_type {
                // This was just a duplicate in the `required_columns`.
                // Nothing to do.
                return Ok(());
            } else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Required column conflicts with another required column of the same type \
                     category.",
                ));
            }
        }
        self.required_column_type = Some(required_type);
        Ok(())
    }
}

/// Returns the type of the merged numerical column.
///
/// This function picks the first numerical type out of i64, u64, f64 (order matters
/// here), that is compatible with all the `columns`.
///
/// # Panics
/// Panics if one of the column is not numerical.
fn merged_numerical_columns_type<'a>(
    columns: impl Iterator<Item = &'a DynamicColumn>,
) -> NumericalType {
    let mut compatible_numerical_types = CompatibleNumericalTypes::default();
    for column in columns {
        let (min_value, max_value) =
            min_max_if_numerical(column).expect("All columns re required to be numerical");
        if column.num_values() == 0u32 {
            // The column only contains empty arrays: it is compatible with any numerical type.
            continue;
        }
        compatible_numerical_types.accept_value(min_value);
        compatible_numerical_types.accept_value(max_value);
    }
    compatible_numerical_types.to_numerical_type()
}

/// Returns true if all of the rows of the column are null after the merge.
///
/// A column that only contains empty arrays has no values, but it is not empty.
fn is_empty_after_merge(
    merge_row_order: &MergeRowOrder,
    column: &DynamicColumn,
    columnar_ord: usize,
) -> bool {
    if column.num_values() == 0u32 {
        let has_empty_array = match column.column_index() {
            ColumnIndex::Multivalued(multivalued_index) => {
                multivalued_index.num_non_null_docs() > 0
            }
            _ => false,
        };
        if !has_empty_array {
            // It was empty before the merge.
            return true;
        }
    }
    match merge_row_order {
        MergeRowOrder::Stack(_) => {
            // If we are stacking the columnar, no rows are being deleted.
            false
        }
        MergeRowOrder::Shuffled(shuffled) => {
            if let Some(alive_bitset) = &shuffled.alive_bitsets[columnar_ord] {
                let column_index = column.column_index();
                match column_index {
                    ColumnIndex::Empty { .. } => true,
                    ColumnIndex::Full => alive_bitset.len() == 0,
                    ColumnIndex::Optional(optional_index) => {
                        for doc in optional_index.iter_non_null_docs() {
                            if alive_bitset.contains(doc) {
                                return false;
                            }
                        }
                        true
                    }
                    ColumnIndex::Multivalued(multivalued_index) => {
                        for alive_docid in alive_bitset.iter() {
                            if multivalued_index.range_opt(alive_docid).is_some() {
                                return false;
                            }
                        }
                        true
                    }
                }
            } else {
                // No document is being deleted.
                // The shuffle is applying a permutation.
                false
            }
        }
    }
}

/// Returns false if all of the values of the column are deleted by the merge.
///
/// This should only be called on columns for which `is_empty_after_merge` returned false.
fn has_values_after_merge(
    merge_row_order: &MergeRowOrder,
    column: &DynamicColumn,
    columnar_ord: usize,
) -> bool {
    if column.num_values() == 0u32 {
        return false;
    }
    let MergeRowOrder::Shuffled(shuffled) = merge_row_order else {
        return true;
    };
    let Some(alive_bitset) = &shuffled.alive_bitsets[columnar_ord] else {
        return true;
    };
    let ColumnIndex::Multivalued(multivalued_index) = column.column_index() else {
        // In the other indexes, all of the non-null rows have a value.
        return true;
    };
    alive_bitset
        .iter()
        .any(|alive_docid| !multivalued_index.range(alive_docid).is_empty())
}

/// Groups the columns of the columnar readers by column name and type category.
/// Key functionality is that `open` of the Columns is done lazy per group.
///
/// The groups are not ordered: see `merge_columnar_with_codecs` for the serialization order.
fn group_columns_for_merge<'a>(
    columnar_readers: &'a [&'a ColumnarReader],
    required_columns: &'a [(String, ColumnTypeAndCodec)],
) -> io::Result<HashMap<(String, ColumnTypeCategory), GroupedColumnsHandle>> {
    let mut columns: HashMap<(String, ColumnTypeCategory), GroupedColumnsHandle> = HashMap::new();

    for &(ref column_name, column_type_and_codec) in required_columns {
        columns
            .entry((
                column_name.clone(),
                column_type_and_codec.column_type().into(),
            ))
            .or_insert_with(|| GroupedColumnsHandle::new(columnar_readers.len()))
            .require_type(column_type_and_codec)?;
    }

    for (columnar_id, columnar_reader) in columnar_readers.iter().enumerate() {
        let column_name_and_handle = columnar_reader.iter_columns()?;
        for (column_name, handle) in column_name_and_handle {
            let column_category: ColumnTypeCategory = handle.column_type().into();
            columns
                .entry((column_name, column_category))
                .or_insert_with(|| GroupedColumnsHandle::new(columnar_readers.len()))
                .set_column(columnar_id, handle);
        }
    }
    Ok(columns)
}

fn coerce_columns(
    column_type: ColumnType,
    columns: &mut [Option<DynamicColumn>],
) -> io::Result<()> {
    for column_opt in columns.iter_mut() {
        if let Some(column) = column_opt.take() {
            *column_opt = Some(coerce_column(column_type, column)?);
        }
    }
    Ok(())
}

fn coerce_column(column_type: ColumnType, column: DynamicColumn) -> io::Result<DynamicColumn> {
    if let Some(numerical_type) = column_type.numerical_type() {
        if column.is_numerical() && column.num_values() == 0u32 {
            return Ok(retype_numerical_column_without_values(
                numerical_type,
                column.into_column_index(),
            ));
        }
        column
            .coerce_numerical(numerical_type)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, ""))
    } else {
        if column.column_type() != column_type {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "Cannot coerce column of type `{:?}` to `{column_type:?}`",
                    column.column_type()
                ),
            ));
        }
        Ok(column)
    }
}

/// Returns a numerical column without any value.
///
/// A column whose rows are all null or empty arrays can be coerced to any numerical type.
fn retype_numerical_column_without_values(
    numerical_type: NumericalType,
    index: ColumnIndex,
) -> DynamicColumn {
    match numerical_type {
        NumericalType::I64 => DynamicColumn::I64(Column {
            index,
            values: Arc::new(EmptyColumnValues),
        }),
        NumericalType::U64 => DynamicColumn::U64(Column {
            index,
            values: Arc::new(EmptyColumnValues),
        }),
        NumericalType::F64 => DynamicColumn::F64(Column {
            index,
            values: Arc::new(EmptyColumnValues),
        }),
    }
}

/// Returns the (min, max) of a column provided it is numerical (i64, u64. f64).
///
/// The min and the max are simply the numerical value as defined by `ColumnValue::min_value()`,
/// and `ColumnValue::max_value()`.
///
/// It is important to note that these values are only guaranteed to be lower/upper bound
/// (as opposed to min/max value).
/// If a column is empty, the min and max values are currently set to 0.
fn min_max_if_numerical(column: &DynamicColumn) -> Option<(NumericalValue, NumericalValue)> {
    match column {
        DynamicColumn::I64(column) => Some((column.min_value().into(), column.max_value().into())),
        DynamicColumn::U64(column) => Some((column.min_value().into(), column.max_value().into())),
        DynamicColumn::F64(column) => Some((column.min_value().into(), column.max_value().into())),
        DynamicColumn::Bool(_)
        | DynamicColumn::IpAddr(_)
        | DynamicColumn::DateTime(_)
        | DynamicColumn::Bytes(_)
        | DynamicColumn::Str(_) => None,
    }
}

#[cfg(test)]
mod tests;
