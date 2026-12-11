use std::io;
use std::ops::Range;
use std::sync::Arc;

use crate::{ColumnValues, RowId};

/// Length of the blocks [`Iterable::try_for_each_block`] hands out by default.
pub const ITERABLE_BLOCK_LEN: usize = 1024;

pub trait Iterable<T = u64> {
    fn boxed_iter(&self) -> Box<dyn Iterator<Item = T> + '_>;

    /// Calls `sink` on consecutive blocks of values whose concatenation is exactly the
    /// sequence `boxed_iter` yields, stopping at the first error.
    ///
    /// Blocks may have any length, including zero. This lets a consumer pay one dynamic call
    /// per block rather than per value; a source that can decode many values at once (e.g.
    /// with `ColumnValues::get_range`) should override it. The default implementation fills
    /// a stack buffer of [`ITERABLE_BLOCK_LEN`] values from `boxed_iter` when that buffer
    /// takes at most [`MAX_STAGING_BYTES`]; for a larger `T`, it hands out one value at a
    /// time. It allocates nothing beyond what `boxed_iter` allocates.
    fn try_for_each_block(&self, sink: &mut dyn FnMut(&[T]) -> io::Result<()>) -> io::Result<()>
    where T: Copy {
        let iter = self.boxed_iter();
        if size_of::<T>().saturating_mul(ITERABLE_BLOCK_LEN) <= MAX_STAGING_BYTES {
            for_each_block_staged(iter, sink)
        } else {
            for_each_value(iter, sink)
        }
    }
}

/// Largest stack buffer, in bytes, the default [`Iterable::try_for_each_block`] stages
/// values in (16 KiB: [`ITERABLE_BLOCK_LEN`] values of up to 16 bytes).
pub const MAX_STAGING_BYTES: usize = 16 * 1024;

/// Hands out the values of `iter` in blocks of [`ITERABLE_BLOCK_LEN`], staged on the stack.
///
/// Not inlined, so that its buffer is only on the stack while it runs: the caller takes
/// this path only when the buffer is at most [`MAX_STAGING_BYTES`].
#[inline(never)]
fn for_each_block_staged<T: Copy>(
    mut iter: Box<dyn Iterator<Item = T> + '_>,
    sink: &mut dyn FnMut(&[T]) -> io::Result<()>,
) -> io::Result<()> {
    let Some(first) = iter.next() else {
        return Ok(());
    };
    // The buffer is initialized with copies of the first value, which also is its first
    // element: `T` need not implement `Default`.
    let mut buffer = [first; ITERABLE_BLOCK_LEN];
    let mut len = 1;
    loop {
        for (slot, val) in buffer[len..].iter_mut().zip(&mut iter) {
            *slot = val;
            len += 1;
        }
        if len == 0 {
            return Ok(());
        }
        sink(&buffer[..len])?;
        if len < ITERABLE_BLOCK_LEN {
            return Ok(());
        }
        len = 0;
    }
}

/// Hands out the values of `iter` one at a time, for values too large to stage.
#[inline(never)]
fn for_each_value<T: Copy>(
    iter: Box<dyn Iterator<Item = T> + '_>,
    sink: &mut dyn FnMut(&[T]) -> io::Result<()>,
) -> io::Result<()> {
    for val in iter {
        sink(std::slice::from_ref(&val))?;
    }
    Ok(())
}

impl<T: Copy> Iterable<T> for &[T] {
    fn boxed_iter(&self) -> Box<dyn Iterator<Item = T> + '_> {
        Box::new(self.iter().copied())
    }

    fn try_for_each_block(&self, sink: &mut dyn FnMut(&[T]) -> io::Result<()>) -> io::Result<()>
    where T: Copy {
        if self.is_empty() {
            return Ok(());
        }
        sink(self)
    }
}

impl<T: Copy> Iterable<T> for Range<T>
where Range<T>: Iterator<Item = T>
{
    fn boxed_iter(&self) -> Box<dyn Iterator<Item = T> + '_> {
        Box::new(self.clone())
    }
}

impl Iterable for Arc<dyn crate::ColumnValues<RowId>> {
    fn boxed_iter(&self) -> Box<dyn Iterator<Item = u64> + '_> {
        Box::new(self.iter().map(|row_id| row_id as u64))
    }

    fn try_for_each_block(&self, sink: &mut dyn FnMut(&[u64]) -> io::Result<()>) -> io::Result<()> {
        let mut row_ids = [0 as RowId; ITERABLE_BLOCK_LEN];
        let mut vals = [0u64; ITERABLE_BLOCK_LEN];
        let num_vals = self.num_vals() as u64;
        let mut start = 0u64;
        while start < num_vals {
            let len = (num_vals - start).min(ITERABLE_BLOCK_LEN as u64) as usize;
            self.get_range(start, &mut row_ids[..len]);
            for (val, &row_id) in vals.iter_mut().zip(&row_ids[..len]) {
                *val = row_id as u64;
            }
            sink(&vals[..len])?;
            start += len as u64;
        }
        Ok(())
    }
}

/// Collects values into full blocks of [`ITERABLE_BLOCK_LEN`] values, for sources that
/// produce them a few at a time from `ColumnValues::get_range`.
pub(crate) struct BlockFiller<T> {
    buffer: [T; ITERABLE_BLOCK_LEN],
    len: usize,
}

impl<T: Copy + PartialOrd + 'static> BlockFiller<T> {
    /// `fill` only initializes the buffer: it is never handed to a sink.
    pub(crate) fn new(fill: T) -> Self {
        BlockFiller {
            buffer: [fill; ITERABLE_BLOCK_LEN],
            len: 0,
        }
    }

    /// Appends the values `range` of `column`, handing every full block to `sink`.
    pub(crate) fn push_range(
        &mut self,
        column: &dyn ColumnValues<T>,
        range: Range<RowId>,
        sink: &mut dyn FnMut(&[T]) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut start = range.start;
        while start < range.end {
            let len = ((range.end - start) as usize).min(ITERABLE_BLOCK_LEN - self.len);
            column.get_range(start as u64, &mut self.buffer[self.len..self.len + len]);
            self.len += len;
            start += len as RowId;
            if self.len == ITERABLE_BLOCK_LEN {
                sink(&self.buffer)?;
                self.len = 0;
            }
        }
        Ok(())
    }

    /// Hands the last, partial block to `sink`.
    pub(crate) fn finish(self, sink: &mut dyn FnMut(&[T]) -> io::Result<()>) -> io::Result<()> {
        if self.len > 0 {
            sink(&self.buffer[..self.len])?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::{ITERABLE_BLOCK_LEN, Iterable, MAX_STAGING_BYTES};

    /// A source that only implements `boxed_iter`, so it gets the default
    /// `try_for_each_block`.
    struct Repeat<T> {
        make: fn(usize) -> T,
        len: usize,
    }

    impl<T: Copy> Iterable<T> for Repeat<T> {
        fn boxed_iter(&self) -> Box<dyn Iterator<Item = T> + '_> {
            Box::new((0..self.len).map(self.make))
        }
    }

    /// Returns the values and the block lengths `try_for_each_block` hands out.
    fn blocks<T: Copy>(source: &Repeat<T>) -> (Vec<T>, Vec<usize>) {
        let mut vals = Vec::new();
        let mut lens = Vec::new();
        source
            .try_for_each_block(&mut |block: &[T]| -> io::Result<()> {
                vals.extend_from_slice(block);
                lens.push(block.len());
                Ok(())
            })
            .unwrap();
        (vals, lens)
    }

    #[test]
    fn test_default_blocks_small_values_are_staged() {
        for len in [0, 1, ITERABLE_BLOCK_LEN - 1, ITERABLE_BLOCK_LEN, 2500] {
            let source = Repeat::<u64> {
                make: |i| i as u64 * 3,
                len,
            };
            let (vals, lens) = blocks(&source);
            assert_eq!(vals, source.boxed_iter().collect::<Vec<_>>());
            assert!(
                lens.iter()
                    .all(|&block_len| block_len <= ITERABLE_BLOCK_LEN)
            );
            assert_eq!(lens.len(), len.div_ceil(ITERABLE_BLOCK_LEN));
        }
        // 16-byte values still fit the staging bound.
        assert!(size_of::<u128>() * ITERABLE_BLOCK_LEN <= MAX_STAGING_BYTES);
        let source = Repeat::<u128> {
            make: |i| (i as u128) << 70,
            len: 1500,
        };
        let (vals, lens) = blocks(&source);
        assert_eq!(vals, source.boxed_iter().collect::<Vec<_>>());
        assert_eq!(lens, vec![ITERABLE_BLOCK_LEN, 1500 - ITERABLE_BLOCK_LEN]);
    }

    /// A 4 KiB value would need a 4 MiB staging array; the default hands such values
    /// out one at a time, and runs on a small stack.
    #[test]
    fn test_default_blocks_large_values_on_a_small_stack() {
        std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(|| {
                let source = Repeat::<[u8; 4096]> {
                    make: |i| [i as u8; 4096],
                    len: 3,
                };
                let mut firsts = Vec::new();
                let mut lens = Vec::new();
                source
                    .try_for_each_block(&mut |block: &[[u8; 4096]]| -> io::Result<()> {
                        lens.push(block.len());
                        firsts.extend(block.iter().map(|val| {
                            assert!(val.iter().all(|&byte| byte == val[0]));
                            val[0]
                        }));
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(firsts, vec![0, 1, 2]);
                assert_eq!(lens, vec![1, 1, 1]);
                let empty = Repeat::<[u8; 4096]> {
                    make: |i| [i as u8; 4096],
                    len: 0,
                };
                empty
                    .try_for_each_block(&mut |_: &[[u8; 4096]]| -> io::Result<()> {
                        panic!("no block for an empty source")
                    })
                    .unwrap();
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn test_default_blocks_stop_at_the_first_error() {
        let source = Repeat::<[u8; 64]> {
            make: |i| [i as u8; 64],
            len: 10,
        };
        let mut calls = 0;
        let err = source
            .try_for_each_block(&mut |_: &[[u8; 64]]| -> io::Result<()> {
                calls += 1;
                if calls == 2 {
                    return Err(io::Error::other("stop"));
                }
                Ok(())
            })
            .unwrap_err();
        assert_eq!(err.to_string(), "stop");
        assert_eq!(calls, 2);
    }
}
