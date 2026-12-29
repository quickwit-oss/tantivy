use std::io::{self, Write};
use std::ops::{Range, RangeInclusive};
use std::sync::Arc;

use common::{BinarySerializable, OwnedBytes, UniqueId, VInt};

use crate::column::Column;
use crate::column_index::{SerializableColumnIndex, open_column_index, serialize_column_index};
use crate::column_values::{ColumnValues, open_u128_mapped, serialize_column_values_u128};
use crate::iterable::Iterable;
use crate::{RowId, Version};

const MODE_RUNS: u8 = 1;
const MODE_COMPACT_SPACE: u8 = 2;

/// Minimum average run length required to select the run-table encoding over `CompactSpace`.
/// Each run takes ~17-20 B (~150 bits), so avg run >= 128 guarantees <= ~1.25 bits/val.
const MIN_AVG_RUN_LEN: usize = 128;

/// Run count threshold after which `detect_runs` checks the running average and bails out early
/// on non-sequential data instead of scanning the entire column.
const EARLY_BAILOUT_RUNS: usize = 1_024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Run {
    start_row: RowId,
    count: u32,
    offset: u128,
}

impl Run {
    #[inline]
    fn end_val(&self) -> u128 {
        self.offset + (self.count - 1) as u128
    }
}

fn detect_runs(iter: impl Iterator<Item = u128>) -> Option<(Vec<(u128, u32)>, u32)> {
    let mut runs: Vec<(u128, u32)> = Vec::new();
    let mut num_vals = 0u32;
    for val in iter {
        num_vals = num_vals.checked_add(1)?;
        if let Some((offset, count)) = runs.last_mut()
            && offset.checked_add(*count as u128) == Some(val)
        {
            *count += 1;
            continue;
        }
        runs.push((val, 1));
        if runs.len() >= EARLY_BAILOUT_RUNS
            && (num_vals as u64) < (runs.len() as u64) * (MIN_AVG_RUN_LEN as u64 / 2)
        {
            return None;
        }
    }
    if (num_vals as usize) < MIN_AVG_RUN_LEN || runs.len() > num_vals as usize / MIN_AVG_RUN_LEN {
        return None;
    }
    Some((runs, num_vals))
}

fn serialize_runs(num_vals: u32, runs: &[(u128, u32)], wrt: &mut impl Write) -> io::Result<()> {
    MODE_RUNS.serialize(wrt)?;
    VInt(num_vals as u64).serialize(wrt)?;
    VInt(runs.len() as u64).serialize(wrt)?;
    for &(offset, count) in runs {
        offset.serialize(wrt)?;
        VInt(count as u64).serialize(wrt)?;
    }
    Ok(())
}

/// Dedicated run-table reader for `ColumnType::UniqueId`, storing contiguous `+1` runs
/// as `(offset, count)` pairs directly without touching `u128_based` codecs.
#[derive(Debug, Clone)]
struct UniqueIdRunsReader {
    /// Runs in ascending `start_row` order (partitioning `0..num_vals`).
    runs: Vec<Run>,
    min_value: UniqueId,
    max_value: UniqueId,
    num_vals: u32,
}

impl UniqueIdRunsReader {
    fn open(mut data: OwnedBytes) -> io::Result<Self> {
        let expected_num_vals = u32::try_from(VInt::deserialize(&mut data)?.0).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "UniqueIdRunsReader num_vals overflow",
            )
        })?;
        let num_runs = usize::try_from(VInt::deserialize(&mut data)?.0).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "UniqueIdRunsReader run count overflow",
            )
        })?;
        if num_runs == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "UniqueIdRunsReader invalid run count",
            ));
        }

        let mut runs = Vec::with_capacity(num_runs.min(data.len() / std::mem::size_of::<u128>()));
        let mut start_row: RowId = 0;
        let mut min_value = u128::MAX;
        let mut max_value = 0u128;

        for _ in 0..num_runs {
            let offset = u128::deserialize(&mut data)?;
            let count = u32::try_from(VInt::deserialize(&mut data)?.0).map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "UniqueIdRunsReader run count exceeds u32::MAX",
                )
            })?;
            if count == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "UniqueIdRunsReader encountered zero-length run",
                ));
            }
            let end_val = offset.checked_add((count - 1) as u128).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "UniqueIdRunsReader u128 overflow",
                )
            })?;
            min_value = min_value.min(offset);
            max_value = max_value.max(end_val);
            runs.push(Run {
                start_row,
                count,
                offset,
            });
            start_row = start_row.checked_add(count).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "UniqueIdRunsReader row count overflow",
                )
            })?;
        }
        if !data.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "UniqueIdRunsReader unexpected trailing bytes",
            ));
        }
        if start_row != expected_num_vals {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "UniqueIdRunsReader num_vals mismatch",
            ));
        }

        Ok(Self {
            runs,
            min_value: UniqueId::from_u128(min_value),
            max_value: UniqueId::from_u128(max_value),
            num_vals: start_row,
        })
    }

    #[inline]
    fn find_run_idx(&self, doc: RowId) -> usize {
        let pos = self.runs.partition_point(|r| r.start_row <= doc);
        debug_assert!(pos > 0);
        pos - 1
    }
}

impl ColumnValues<UniqueId> for UniqueIdRunsReader {
    #[inline]
    fn get_val(&self, doc: RowId) -> UniqueId {
        debug_assert!(doc < self.num_vals);
        let run = &self.runs[self.find_run_idx(doc)];
        UniqueId::from_u128(run.offset + (doc - run.start_row) as u128)
    }

    #[inline]
    fn min_value(&self) -> UniqueId {
        self.min_value
    }

    #[inline]
    fn max_value(&self) -> UniqueId {
        self.max_value
    }

    #[inline]
    fn num_vals(&self) -> u32 {
        self.num_vals
    }

    fn iter(&self) -> Box<dyn Iterator<Item = UniqueId> + '_> {
        Box::new(
            self.runs
                .iter()
                .flat_map(|r| (r.offset..=r.end_val()).map(UniqueId::from_u128)),
        )
    }

    fn get_row_ids_for_value_range(
        &self,
        value_range: RangeInclusive<UniqueId>,
        row_id_range: Range<RowId>,
        row_id_hits: &mut Vec<RowId>,
    ) {
        if value_range.is_empty() {
            return;
        }
        let row_end = row_id_range.end.min(self.num_vals);
        if row_id_range.start >= row_end {
            return;
        }
        let from_value = value_range.start().to_u128();
        let to_value = value_range.end().to_u128();
        if to_value < self.min_value.to_u128() || from_value > self.max_value.to_u128() {
            return;
        }

        let start_idx = self.find_run_idx(row_id_range.start);
        // Linear scan over runs overlapping `row_id_range`. Could be sped up with an
        // interval tree built at `open()`, but not worth the complexity while run counts are low.
        for run in &self.runs[start_idx..] {
            if run.start_row >= row_end {
                break;
            }
            let run_end_value = run.end_val();
            if run.offset > to_value || run_end_value < from_value {
                continue;
            }
            let overlap_val_start = from_value.max(run.offset);
            let overlap_val_end = to_value.min(run_end_value);

            let matched_start_row =
                (run.start_row + (overlap_val_start - run.offset) as u32).max(row_id_range.start);
            let matched_end_row =
                (run.start_row + (overlap_val_end - run.offset) as u32 + 1).min(row_end);
            if matched_start_row < matched_end_row {
                row_id_hits.extend(matched_start_row..matched_end_row);
            }
        }
    }
}

/// Serializes a `ColumnType::UniqueId` column using its dedicated run-table format when values
/// consist of contiguous `+1` runs, falling back to `CompactSpace` otherwise.
pub fn serialize_column_unique_id(
    column_index: SerializableColumnIndex<'_>,
    iterable: &dyn Iterable<UniqueId>,
    output: &mut impl Write,
) -> io::Result<()> {
    let column_index_num_bytes = serialize_column_index(column_index, output)?;
    if let Some((runs, num_vals)) = detect_runs(iterable.boxed_iter().map(UniqueId::to_u128)) {
        serialize_runs(num_vals, &runs, output)?;
    } else {
        MODE_COMPACT_SPACE.serialize(output)?;
        serialize_column_values_u128(iterable, output)?;
    }
    output.write_all(&column_index_num_bytes.to_le_bytes())?;
    Ok(())
}

/// Serializes a single contiguous `UniqueId` run (`start_id..start_id + num_docs`) directly in
/// `O(1)` time without scanning or allocating.
pub(crate) fn serialize_generated_unique_id_column(
    start_id: UniqueId,
    num_docs: u32,
    output: &mut impl Write,
) -> io::Result<()> {
    let column_index_num_bytes = serialize_column_index(SerializableColumnIndex::Full, output)?;
    if num_docs == 0 {
        let empty: &[UniqueId] = &[];
        MODE_COMPACT_SPACE.serialize(output)?;
        serialize_column_values_u128(&empty, output)?;
    } else {
        let start_u128 = start_id.to_u128();
        if start_u128.checked_add((num_docs - 1) as u128).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "UniqueId run overflows u128::MAX",
            ));
        }
        serialize_runs(num_docs, &[(start_u128, num_docs)], output)?;
    }
    output.write_all(&column_index_num_bytes.to_le_bytes())?;
    Ok(())
}

/// Opens a `ColumnType::UniqueId` column from its serialized bytes.
pub fn open_column_unique_id(
    bytes: OwnedBytes,
    format_version: Version,
) -> io::Result<Column<UniqueId>> {
    let (body, column_index_num_bytes_payload) = bytes.rsplit(4);
    let column_index_num_bytes = u32::from_le_bytes(
        column_index_num_bytes_payload
            .as_slice()
            .try_into()
            .unwrap(),
    );
    let (column_index_data, mut column_values_data) = body.split(column_index_num_bytes as usize);
    let column_index = open_column_index(column_index_data, format_version)?;
    let mode = u8::deserialize(&mut column_values_data)?;
    let column_values: Arc<dyn ColumnValues<UniqueId>> = match mode {
        MODE_RUNS => Arc::new(UniqueIdRunsReader::open(column_values_data)?),
        MODE_COMPACT_SPACE => open_u128_mapped::<UniqueId>(column_values_data)?,
        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unknown UniqueId column encoding mode `{other}`"),
            ));
        }
    };
    Ok(Column {
        index: column_index,
        values: column_values,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CURRENT_VERSION;

    #[test]
    fn test_unique_id_runs_roundtrip_and_range_lookup() {
        let bases = [
            UniqueId::from_u128(0x0196_0000_0000_0001_0000_0000_0000_0000),
            UniqueId::from_u128(0x0196_0000_0000_0005_0000_0000_0000_0000),
            UniqueId::from_u128(0x0196_0000_0000_0002_0000_0000_0000_0000),
            UniqueId::from_u128(0x0196_0000_0000_0009_0000_0000_0000_0000),
        ];
        let mut vals = Vec::new();
        for base in bases {
            for i in 0..200u128 {
                vals.push(UniqueId::from_u128(base.to_u128() + i));
            }
        }

        let mut out = Vec::new();
        serialize_column_unique_id(SerializableColumnIndex::Full, &vals.as_slice(), &mut out)
            .unwrap();
        assert!(
            out.len() < 120,
            "expected tiny run table, got {} B",
            out.len()
        );

        let col = open_column_unique_id(OwnedBytes::new(out), CURRENT_VERSION).unwrap();
        assert_eq!(col.values.num_vals(), 800);
        assert_eq!(
            col.first(242),
            Some(UniqueId::from_u128(bases[1].to_u128() + 42))
        );

        let target = UniqueId::from_u128(bases[2].to_u128() + 17);
        let mut hits = Vec::new();
        col.get_docids_for_value_range(target..=target, 0..800, &mut hits);
        assert_eq!(hits, vec![417]);
    }

    #[test]
    fn test_unique_id_random_falls_back_to_compact_space() {
        let random_vals: Vec<UniqueId> = (0..500u128)
            .map(|i| UniqueId::from_u128(i.wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C_C060_5CED_C835)))
            .collect();
        let mut out = Vec::new();
        serialize_column_unique_id(
            SerializableColumnIndex::Full,
            &random_vals.as_slice(),
            &mut out,
        )
        .unwrap();

        let col = open_column_unique_id(OwnedBytes::new(out), CURRENT_VERSION).unwrap();
        assert_eq!(col.values.num_vals(), 500);
        assert_eq!(col.first(123), Some(random_vals[123]));
    }

    #[test]
    fn test_unique_id_rejects_corrupt_bytes() {
        // Invalid mode byte
        let mut bad_mode = Vec::new();
        let idx_len = serialize_column_index(SerializableColumnIndex::Full, &mut bad_mode).unwrap();
        99u8.serialize(&mut bad_mode).unwrap();
        bad_mode.extend_from_slice(&idx_len.to_le_bytes());
        assert!(open_column_unique_id(OwnedBytes::new(bad_mode), CURRENT_VERSION).is_err());

        // num_runs = 0
        let mut zero_runs = Vec::new();
        let idx_len =
            serialize_column_index(SerializableColumnIndex::Full, &mut zero_runs).unwrap();
        MODE_RUNS.serialize(&mut zero_runs).unwrap();
        VInt(1).serialize(&mut zero_runs).unwrap();
        VInt(0).serialize(&mut zero_runs).unwrap();
        zero_runs.extend_from_slice(&idx_len.to_le_bytes());
        assert!(open_column_unique_id(OwnedBytes::new(zero_runs), CURRENT_VERSION).is_err());

        // num_vals mismatch
        let mut mismatch = Vec::new();
        let idx_len = serialize_column_index(SerializableColumnIndex::Full, &mut mismatch).unwrap();
        serialize_runs(99, &[(100u128, 10)], &mut mismatch).unwrap();
        mismatch.extend_from_slice(&idx_len.to_le_bytes());
        assert!(open_column_unique_id(OwnedBytes::new(mismatch), CURRENT_VERSION).is_err());
    }
}
