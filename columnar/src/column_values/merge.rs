use std::fmt::Debug;
use std::io;
use std::ops::Range;
use std::sync::Arc;

use crate::iterable::{BlockFiller, Iterable};
use crate::{ColumnIndex, ColumnValues, MergeRowOrder, RowId};

pub(crate) struct MergedColumnValues<'a, T> {
    pub(crate) column_indexes: &'a [ColumnIndex],
    pub(crate) column_values: &'a [Option<Arc<dyn ColumnValues<T>>>],
    pub(crate) merge_row_order: &'a MergeRowOrder,
}

impl<T: Copy + PartialOrd + Debug + 'static> Iterable<T> for MergedColumnValues<'_, T> {
    fn boxed_iter(&self) -> Box<dyn Iterator<Item = T> + '_> {
        match self.merge_row_order {
            MergeRowOrder::Stack(_) => Box::new(
                self.column_values
                    .iter()
                    .flatten()
                    .flat_map(|column_value| column_value.iter()),
            ),
            MergeRowOrder::Shuffled(shuffle_merge_order) => Box::new(
                shuffle_merge_order
                    .iter_new_to_old_row_addrs()
                    .flat_map(|row_addr| {
                        let column_index = &self.column_indexes[row_addr.segment_ord as usize];
                        let column_values =
                            self.column_values[row_addr.segment_ord as usize].as_ref()?;
                        let value_range = column_index.value_row_ids(row_addr.row_id);
                        Some((value_range, column_values))
                    })
                    .flat_map(|(value_range, column_values)| {
                        value_range
                            .into_iter()
                            .map(|val| column_values.get_val(val))
                    }),
            ),
        }
    }

    /// Same sequence as `boxed_iter`, decoded with one `get_range` call per contiguous run
    /// of values instead of one `get_val` call per value.
    fn try_for_each_block(&self, sink: &mut dyn FnMut(&[T]) -> io::Result<()>) -> io::Result<()>
    where T: Copy {
        let Some(first_column) = self.column_values.iter().flatten().next() else {
            return Ok(());
        };
        let mut filler = BlockFiller::new(first_column.min_value());
        match self.merge_row_order {
            MergeRowOrder::Stack(_) => {
                for column_values in self.column_values.iter().flatten() {
                    filler.push_range(&**column_values, 0..column_values.num_vals(), sink)?;
                }
            }
            MergeRowOrder::Shuffled(shuffle_merge_order) => {
                // Consecutive rows of the same segment whose values are contiguous (the common
                // case when the new order keeps runs of an old segment) form one run.
                let mut run: Option<(usize, Range<RowId>)> = None;
                for row_addr in shuffle_merge_order.iter_new_to_old_row_addrs() {
                    let segment_ord = row_addr.segment_ord as usize;
                    if self.column_values[segment_ord].is_none() {
                        continue;
                    }
                    let value_range =
                        self.column_indexes[segment_ord].value_row_ids(row_addr.row_id);
                    if value_range.is_empty() {
                        continue;
                    }
                    match &mut run {
                        Some((run_segment, run_range))
                            if *run_segment == segment_ord
                                && run_range.end == value_range.start =>
                        {
                            run_range.end = value_range.end;
                        }
                        _ => {
                            if let Some((run_segment, run_range)) =
                                run.replace((segment_ord, value_range))
                            {
                                self.push_run(&mut filler, run_segment, run_range, sink)?;
                            }
                        }
                    }
                }
                if let Some((run_segment, run_range)) = run {
                    self.push_run(&mut filler, run_segment, run_range, sink)?;
                }
            }
        }
        filler.finish(sink)
    }
}

impl<T: Copy + PartialOrd + Debug + 'static> MergedColumnValues<'_, T> {
    fn push_run(
        &self,
        filler: &mut BlockFiller<T>,
        segment_ord: usize,
        range: Range<RowId>,
        sink: &mut dyn FnMut(&[T]) -> io::Result<()>,
    ) -> io::Result<()> {
        let column_values = self.column_values[segment_ord]
            .as_ref()
            .expect("runs are only built for segments with values");
        filler.push_range(&**column_values, range, sink)
    }
}
