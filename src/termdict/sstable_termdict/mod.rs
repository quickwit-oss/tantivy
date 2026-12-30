use std::io;

mod merger;

use std::iter::ExactSizeIterator;

use common::VInt;
use sstable::SSTable;
use sstable::value::{ValueReader, ValueWriter};
use tantivy_bitpacker::{BitPacker, BitUnpacker, compute_num_bits};
use tantivy_fst::automaton::AlwaysMatch;

pub use self::merger::TermMerger;
use crate::postings::TermInfo;

/// The term dictionary contains all of the terms in
/// `tantivy index` in a sorted manner.
///
/// The `Fst` crate is used to associate terms to their
/// respective `TermOrdinal`. The `TermInfoStore` then makes it
/// possible to fetch the associated `TermInfo`.
pub type TermDictionary = sstable::Dictionary<TermSSTable>;

/// Builder for the new term dictionary.
pub type TermDictionaryBuilder<W> = sstable::Writer<W, TermInfoValueWriter>;

/// `TermStreamer` acts as a cursor over a range of terms of a segment.
/// Terms are guaranteed to be sorted.
pub type TermStreamer<'a, A = AlwaysMatch, K = Vec<u8>> = sstable::Streamer<'a, TermSSTable, A, K>;

/// SSTable used to store TermInfo objects.
#[derive(Clone)]
pub struct TermSSTable;

pub type TermStreamerBuilder<'a, A = AlwaysMatch, K = Vec<u8>> =
    sstable::StreamerBuilder<'a, TermSSTable, A, K>;

impl SSTable for TermSSTable {
    type Value = TermInfo;
    type ValueReader = TermInfoValueReader;
    type ValueWriter = TermInfoValueWriter;
}

const TERM_INFO_COLUMNAR_VERSION: u32 = 4;

pub struct TermInfoValueReader {
    term_infos: Vec<TermInfo>,
    version: u32,
}

impl Default for TermInfoValueReader {
    fn default() -> Self {
        TermInfoValueReader {
            term_infos: Vec::new(),
            version: TERM_INFO_COLUMNAR_VERSION,
        }
    }
}

/// Advances past `remaining` VInts by counting bytes with the stop bit (`0x80`) set.
fn skip_vints(data: &[u8], mut remaining: usize) -> usize {
    let mut pos = 0usize;
    while remaining >= 8 && pos + 8 <= data.len() {
        let word = u64::from_le_bytes(data[pos..pos + 8].try_into().unwrap());
        remaining -= (word & 0x8080_8080_8080_8080).count_ones() as usize;
        pos += 8;
    }
    while remaining > 0 {
        if data[pos] >= 128 {
            remaining -= 1;
        }
        pos += 1;
    }
    pos
}

fn packed_column_bytes(nbits: u8, num_els: usize) -> usize {
    (nbits as usize * num_els).div_ceil(8)
}

fn write_u64_column(buffer: &mut Vec<u8>, values: &[u64]) {
    let mut min = u64::MAX;
    let mut max = 0u64;
    for &v in values {
        min = min.min(v);
        max = max.max(v);
    }
    if values.is_empty() {
        min = 0;
    }
    VInt(min).serialize_into_vec(buffer);
    let nbits = compute_num_bits(max.saturating_sub(min));
    buffer.push(nbits);
    if nbits == 0 {
        return;
    }
    let mut packer = BitPacker::new();
    for &v in values {
        packer.write(v - min, nbits, buffer).unwrap();
    }
    packer.close(buffer).unwrap();
}

fn skip_column(data: &mut &[u8], num_els: usize) -> io::Result<()> {
    VInt::deserialize_u64(data)?;
    if data.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated TermInfo column",
        ));
    }
    let nbits = data[0];
    *data = &data[1..];
    let packed_len = packed_column_bytes(nbits, num_els);
    if data.len() < packed_len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated TermInfo column payload",
        ));
    }
    *data = &data[packed_len..];
    Ok(())
}

fn read_column(data: &mut &[u8], num_els: usize) -> io::Result<Vec<u64>> {
    let min = VInt::deserialize_u64(data)?;
    if data.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated TermInfo column",
        ));
    }
    let nbits = data[0];
    *data = &data[1..];
    let packed_len = packed_column_bytes(nbits, num_els);
    if data.len() < packed_len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated TermInfo column payload",
        ));
    }
    let packed = &data[..packed_len];
    let unpacker = BitUnpacker::new(nbits);
    let mut out = Vec::with_capacity(num_els);
    for i in 0..num_els {
        out.push(min + unpacker.get(i as u32, packed));
    }
    *data = &data[packed_len..];
    Ok(out)
}

fn column_value(min: u64, nbits: u8, packed: &[u8], idx: usize) -> u64 {
    min + BitUnpacker::new(nbits).get(idx as u32, packed)
}

fn read_column_header<'a>(data: &mut &'a [u8], num_els: usize) -> io::Result<(u64, u8, &'a [u8])> {
    let min = VInt::deserialize_u64(data)?;
    if data.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated TermInfo column",
        ));
    }
    let nbits = data[0];
    *data = &data[1..];
    let packed_len = packed_column_bytes(nbits, num_els);
    if data.len() < packed_len {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated TermInfo column payload",
        ));
    }
    let packed = &data[..packed_len];
    *data = &data[packed_len..];
    Ok((min, nbits, packed))
}

impl ValueReader for TermInfoValueReader {
    type Value = TermInfo;

    #[inline(always)]
    fn value(&self, idx: usize) -> &TermInfo {
        &self.term_infos[idx]
    }

    fn set_sstable_version(&mut self, version: u32) {
        self.version = version;
    }

    fn load(&mut self, mut data: &[u8]) -> io::Result<usize> {
        let len_before = data.len();
        self.term_infos.clear();
        let num_els = VInt::deserialize_u64(&mut data)? as usize;
        if num_els == 0 {
            return Ok(len_before - data.len());
        }
        self.term_infos.reserve(num_els);
        if self.version < TERM_INFO_COLUMNAR_VERSION {
            let mut postings_start = VInt::deserialize_u64(&mut data)? as usize;
            let mut positions_start = VInt::deserialize_u64(&mut data)? as usize;
            for _ in 0..num_els {
                let doc_freq = VInt::deserialize_u64(&mut data)? as u32;
                let postings_num_bytes = VInt::deserialize_u64(&mut data)?;
                let positions_num_bytes = VInt::deserialize_u64(&mut data)?;
                let postings_end = postings_start + postings_num_bytes as usize;
                let positions_end = positions_start + positions_num_bytes as usize;
                self.term_infos.push(TermInfo {
                    doc_freq,
                    postings_range: postings_start..postings_end,
                    positions_range: positions_start..positions_end,
                });
                postings_start = postings_end;
                positions_start = positions_end;
            }
        } else {
            let mut postings_start = VInt::deserialize_u64(&mut data)? as usize;
            let mut positions_start = VInt::deserialize_u64(&mut data)? as usize;
            let doc_freqs = read_column(&mut data, num_els)?;
            let postings_lens = read_column(&mut data, num_els)?;
            let positions_lens = read_column(&mut data, num_els)?;
            for i in 0..num_els {
                let postings_end = postings_start + postings_lens[i] as usize;
                let positions_end = positions_start + positions_lens[i] as usize;
                self.term_infos.push(TermInfo {
                    doc_freq: doc_freqs[i] as u32,
                    postings_range: postings_start..postings_end,
                    positions_range: positions_start..positions_end,
                });
                postings_start = postings_end;
                positions_start = positions_end;
            }
        }
        Ok(len_before - data.len())
    }

    fn skip(&self, mut data: &[u8]) -> io::Result<Option<usize>> {
        let len_before = data.len();
        let num_els = VInt::deserialize_u64(&mut data)? as usize;
        if self.version < TERM_INFO_COLUMNAR_VERSION {
            let header_len = len_before - data.len();
            return Ok(Some(header_len + skip_vints(data, num_els * 3 + 2)));
        }
        if num_els == 0 {
            return Ok(Some(len_before - data.len()));
        }
        VInt::deserialize_u64(&mut data)?;
        VInt::deserialize_u64(&mut data)?;
        for _ in 0..3 {
            skip_column(&mut data, num_els)?;
        }
        Ok(Some(len_before - data.len()))
    }

    fn load_single(&mut self, mut data: &[u8], idx: usize) -> io::Result<TermInfo> {
        let num_els = VInt::deserialize_u64(&mut data)? as usize;
        if idx >= num_els {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "TermInfo index out of bounds",
            ));
        }
        let mut postings_start = VInt::deserialize_u64(&mut data)? as usize;
        let mut positions_start = VInt::deserialize_u64(&mut data)? as usize;
        if self.version < TERM_INFO_COLUMNAR_VERSION {
            for _ in 0..idx {
                VInt::deserialize_u64(&mut data)?;
                postings_start += VInt::deserialize_u64(&mut data)? as usize;
                positions_start += VInt::deserialize_u64(&mut data)? as usize;
            }
            let doc_freq = VInt::deserialize_u64(&mut data)? as u32;
            let postings_num_bytes = VInt::deserialize_u64(&mut data)? as usize;
            let positions_num_bytes = VInt::deserialize_u64(&mut data)? as usize;
            return Ok(TermInfo {
                doc_freq,
                postings_range: postings_start..postings_start + postings_num_bytes,
                positions_range: positions_start..positions_start + positions_num_bytes,
            });
        }
        let (doc_min, doc_nbits, doc_packed) = read_column_header(&mut data, num_els)?;
        let (post_min, post_nbits, post_packed) = read_column_header(&mut data, num_els)?;
        let (pos_min, pos_nbits, pos_packed) = read_column_header(&mut data, num_els)?;
        for i in 0..idx {
            postings_start += column_value(post_min, post_nbits, post_packed, i) as usize;
            positions_start += column_value(pos_min, pos_nbits, pos_packed, i) as usize;
        }
        let doc_freq = column_value(doc_min, doc_nbits, doc_packed, idx) as u32;
        let postings_num_bytes = column_value(post_min, post_nbits, post_packed, idx) as usize;
        let positions_num_bytes = column_value(pos_min, pos_nbits, pos_packed, idx) as usize;
        Ok(TermInfo {
            doc_freq,
            postings_range: postings_start..postings_start + postings_num_bytes,
            positions_range: positions_start..positions_start + positions_num_bytes,
        })
    }
}

#[derive(Default)]
pub struct TermInfoValueWriter {
    term_infos: Vec<TermInfo>,
}

impl ValueWriter for TermInfoValueWriter {
    type Value = TermInfo;

    fn write(&mut self, term_info: &TermInfo) {
        self.term_infos.push(term_info.clone());
    }

    fn serialize_block(&self, buffer: &mut Vec<u8>) {
        VInt(self.term_infos.len() as u64).serialize_into_vec(buffer);
        if self.term_infos.is_empty() {
            return;
        }
        VInt(self.term_infos[0].postings_range.start as u64).serialize_into_vec(buffer);
        VInt(self.term_infos[0].positions_range.start as u64).serialize_into_vec(buffer);
        let doc_freqs: Vec<u64> = self
            .term_infos
            .iter()
            .map(|term_info| term_info.doc_freq as u64)
            .collect();
        let postings_lens: Vec<u64> = self
            .term_infos
            .iter()
            .map(|term_info| term_info.postings_range.len() as u64)
            .collect();
        let positions_lens: Vec<u64> = self
            .term_infos
            .iter()
            .map(|term_info| term_info.positions_range.len() as u64)
            .collect();
        write_u64_column(buffer, &doc_freqs);
        write_u64_column(buffer, &postings_lens);
        write_u64_column(buffer, &positions_lens);
    }

    fn clear(&mut self) {
        self.term_infos.clear();
    }
}

#[cfg(test)]
mod tests {
    use common::VInt;
    use sstable::value::{ValueReader, ValueWriter};

    use crate::postings::TermInfo;
    use crate::termdict::sstable_termdict::TermInfoValueReader;

    #[test]
    fn test_block_terminfos() {
        let mut term_info_writer = super::TermInfoValueWriter::default();
        term_info_writer.write(&TermInfo {
            doc_freq: 120u32,
            postings_range: 17..45,
            positions_range: 10..122,
        });
        term_info_writer.write(&TermInfo {
            doc_freq: 10u32,
            postings_range: 45..450,
            positions_range: 122..1100,
        });
        term_info_writer.write(&TermInfo {
            doc_freq: 17u32,
            postings_range: 450..462,
            positions_range: 1100..1302,
        });
        let mut buffer = Vec::new();
        term_info_writer.serialize_block(&mut buffer);
        let mut term_info_reader = TermInfoValueReader::default();
        let num_bytes: usize = term_info_reader.load(&buffer[..]).unwrap();
        assert_eq!(
            term_info_reader.value(0),
            &TermInfo {
                doc_freq: 120u32,
                postings_range: 17..45,
                positions_range: 10..122
            }
        );
        assert_eq!(buffer.len(), num_bytes);
        buffer.extend_from_slice(&[0xFF, 0x01, 0x80]);
        assert_eq!(term_info_reader.skip(&buffer).unwrap(), Some(num_bytes));
        for idx in 0..3 {
            assert_eq!(
                &term_info_reader
                    .load_single(&buffer[..num_bytes], idx)
                    .unwrap(),
                term_info_reader.value(idx)
            );
        }
        assert!(
            term_info_reader
                .load_single(&buffer[..num_bytes], 3)
                .is_err()
        );
    }

    #[test]
    fn test_columnar_terminfo_constant_columns() {
        let mut term_info_writer = super::TermInfoValueWriter::default();
        for i in 0..1000 {
            let start = i * 4;
            term_info_writer.write(&TermInfo {
                doc_freq: 1,
                postings_range: start..start + 4,
                positions_range: 0..0,
            });
        }
        let mut buffer = Vec::new();
        term_info_writer.serialize_block(&mut buffer);
        assert!(
            buffer.len() < 40,
            "constant TermInfo columns should be compact, got {} bytes",
            buffer.len()
        );
        let mut reader = TermInfoValueReader::default();
        let num_bytes = reader.load(&buffer).unwrap();
        assert_eq!(num_bytes, buffer.len());
        assert_eq!(
            reader.value(0),
            &TermInfo {
                doc_freq: 1,
                postings_range: 0..4,
                positions_range: 0..0,
            }
        );
        assert_eq!(
            reader.value(999),
            &TermInfo {
                doc_freq: 1,
                postings_range: 3996..4000,
                positions_range: 0..0,
            }
        );
        assert_eq!(reader.skip(&buffer).unwrap(), Some(num_bytes));
        assert_eq!(
            reader.load_single(&buffer, 10).unwrap().postings_range,
            40..44
        );
    }

    #[test]
    fn test_block_terminfos_v3_compat() {
        let mut buffer = Vec::new();
        VInt(3).serialize_into_vec(&mut buffer);
        VInt(17).serialize_into_vec(&mut buffer);
        VInt(10).serialize_into_vec(&mut buffer);
        for (doc_freq, postings_len, positions_len) in
            [(120u64, 28u64, 112u64), (10, 405, 978), (17, 12, 202)]
        {
            VInt(doc_freq).serialize_into_vec(&mut buffer);
            VInt(postings_len).serialize_into_vec(&mut buffer);
            VInt(positions_len).serialize_into_vec(&mut buffer);
        }
        let mut reader = TermInfoValueReader::default();
        reader.set_sstable_version(3);
        let num_bytes = reader.load(&buffer).unwrap();
        assert_eq!(num_bytes, buffer.len());
        assert_eq!(
            reader.value(0),
            &TermInfo {
                doc_freq: 120,
                postings_range: 17..45,
                positions_range: 10..122,
            }
        );
        assert_eq!(
            reader.value(2),
            &TermInfo {
                doc_freq: 17,
                postings_range: 450..462,
                positions_range: 1100..1302,
            }
        );
        assert_eq!(
            reader.load_single(&buffer, 1).unwrap(),
            TermInfo {
                doc_freq: 10,
                postings_range: 45..450,
                positions_range: 122..1100,
            }
        );
    }
}
