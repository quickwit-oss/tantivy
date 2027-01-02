use std::sync::Arc;
use std::{fmt, io, mem};

use common::BinarySerializable;
use common::file_slice::FileSlice;
use common::json_path_writer::JSON_PATH_SEGMENT_SEP;
use sstable::{Dictionary, RangeSSTable};

use crate::columnar::{ColumnTypeAndCodec, format_version};
use crate::dynamic_column::{DynamicColumnHandle, IpColumnCache};
use crate::{RowId, Version};

fn io_invalid_data(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

/// The ColumnarReader makes it possible to access a set of columns
/// associated to field names.
#[derive(Clone)]
pub struct ColumnarReader {
    column_dictionary: Dictionary<RangeSSTable>,
    column_data: FileSlice,
    num_docs: RowId,
    format_version: Version,
    ip_column_cache: Arc<IpColumnCache>,
}

impl fmt::Debug for ColumnarReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let num_rows = self.num_docs();
        let columns = self.list_columns().unwrap();
        let num_cols = columns.len();
        let mut debug_struct = f.debug_struct("Columnar");
        debug_struct
            .field("num_rows", &num_rows)
            .field("num_cols", &num_cols);
        for (col_name, dynamic_column_handle) in columns.into_iter().take(5) {
            let col = dynamic_column_handle.open().unwrap();
            if col.num_values() > 10 {
                debug_struct.field(&col_name, &"..");
            } else {
                debug_struct.field(&col_name, &col);
            }
        }
        if num_cols > 5 {
            debug_struct.finish_non_exhaustive()?;
        } else {
            debug_struct.finish()?;
        }
        Ok(())
    }
}

/// Parses the last byte of a column key.
///
/// Plain-encoded columns are only valid in a columnar whose version allows them.
fn parse_column_code(column_code: u8, format_version: Version) -> io::Result<ColumnTypeAndCodec> {
    let column_type_and_codec = ColumnTypeAndCodec::try_from_code(column_code)
        .map_err(|_| io_invalid_data(format!("Unknown column code `{column_code}`")))?;
    if column_type_and_codec.is_plain() && !format_version.allows_plain_codec() {
        return Err(io_invalid_data(format!(
            "Plain-encoded column code `{column_code}` in a columnar of version {format_version}"
        )));
    }
    Ok(column_type_and_codec)
}

/// Functions by both the async/sync code listing columns.
/// It takes a stream from the column sstable and return the list of
/// `DynamicColumn` available in it.
fn read_all_columns_in_stream(
    mut stream: sstable::Streamer<'_, RangeSSTable>,
    column_data: &FileSlice,
    format_version: Version,
    ip_column_cache: &Arc<IpColumnCache>,
) -> io::Result<Vec<DynamicColumnHandle>> {
    let mut results = Vec::new();
    while stream.advance() {
        let key_bytes: &[u8] = stream.key();
        let Some(column_code) = key_bytes.last().copied() else {
            return Err(io_invalid_data("Empty column name.".to_string()));
        };
        let column_type_and_codec = parse_column_code(column_code, format_version)?;
        let range = stream.value();
        let file_slice = column_data.slice(range.start as usize..range.end as usize);
        let ip_column_cache = (column_type_and_codec == ColumnTypeAndCodec::IpAddr)
            .then(|| (range.clone(), Arc::clone(ip_column_cache)));
        let dynamic_column_handle = DynamicColumnHandle {
            file_slice,
            column_type_and_codec,
            format_version,
            ip_column_cache,
        };
        results.push(dynamic_column_handle);
    }
    Ok(results)
}

fn column_dictionary_prefix_for_column_name(column_name: &str) -> String {
    // Each column is a associated to a given `column_key`,
    // that starts by `column_name\0column_header`.
    //
    // Listing the columns associated to the given column name is therefore equivalent to
    // listing `column_key` with the prefix `column_name\0`.
    format!("{}{}", column_name, '\0')
}

fn column_dictionary_prefix_for_subpath(root_path: &str) -> String {
    format!("{}{}", root_path, JSON_PATH_SEGMENT_SEP as char)
}

impl ColumnarReader {
    /// Opens a new Columnar file.
    pub fn open<F>(file_slice: F) -> io::Result<ColumnarReader>
    where FileSlice: From<F> {
        Self::open_inner(file_slice.into())
    }

    fn open_inner(file_slice: FileSlice) -> io::Result<ColumnarReader> {
        let (file_slice_without_sstable_len, footer_slice) = file_slice
            .split_from_end(mem::size_of::<u64>() + 4 + format_version::VERSION_FOOTER_NUM_BYTES);
        let footer_bytes = footer_slice.read_bytes()?;
        let sstable_len = u64::deserialize(&mut &footer_bytes[0..8])?;
        let num_rows = u32::deserialize(&mut &footer_bytes[8..12])?;
        let version_footer_bytes: [u8; format_version::VERSION_FOOTER_NUM_BYTES] =
            footer_bytes[12..].try_into().unwrap();
        let format_version = format_version::parse_footer(version_footer_bytes)?;
        let (column_data, sstable) =
            file_slice_without_sstable_len.split_from_end(sstable_len as usize);
        let column_dictionary = Dictionary::open(sstable)?;
        Ok(ColumnarReader {
            column_dictionary,
            column_data,
            num_docs: num_rows,
            format_version,
            ip_column_cache: Arc::new(IpColumnCache::default()),
        })
    }

    pub fn num_docs(&self) -> RowId {
        self.num_docs
    }
    // Iterate over the columns in a sorted way
    pub fn iter_columns(
        &self,
    ) -> io::Result<impl Iterator<Item = (String, DynamicColumnHandle)> + '_> {
        let mut stream = self.column_dictionary.stream()?;
        Ok(std::iter::from_fn(move || {
            if stream.advance() {
                let key_bytes: &[u8] = stream.key();
                let column_code: u8 = key_bytes.last().cloned().unwrap();
                // TODO Error Handling. The API gets quite ugly when returning the error here, so
                // instead we could just check the first N columns upfront.
                let column_type_and_codec =
                    parse_column_code(column_code, self.format_version).unwrap();
                let range = stream.value().clone();
                let column_name =
                // The last two bytes are respectively the 0u8 separator and the column_type.
                String::from_utf8_lossy(&key_bytes[..key_bytes.len() - 2]).to_string();
                let file_slice = self
                    .column_data
                    .slice(range.start as usize..range.end as usize);
                let ip_column_cache = (column_type_and_codec == ColumnTypeAndCodec::IpAddr)
                    .then(|| (range, Arc::clone(&self.ip_column_cache)));
                let column_handle = DynamicColumnHandle {
                    file_slice,
                    column_type_and_codec,
                    format_version: self.format_version,
                    ip_column_cache,
                };
                Some((column_name, column_handle))
            } else {
                None
            }
        }))
    }

    // TODO Add unit tests
    pub fn list_columns(&self) -> io::Result<Vec<(String, DynamicColumnHandle)>> {
        Ok(self.iter_columns()?.collect())
    }

    pub async fn read_columns_async(
        &self,
        column_name: &str,
    ) -> io::Result<Vec<DynamicColumnHandle>> {
        let prefix = column_dictionary_prefix_for_column_name(column_name);
        let stream = self
            .column_dictionary
            .prefix_range(prefix)
            .into_stream_async()
            .await?;
        read_all_columns_in_stream(
            stream,
            &self.column_data,
            self.format_version,
            &self.ip_column_cache,
        )
    }

    /// Get all columns for the given column name.
    ///
    /// There can be more than one column associated to a given column name, provided they have
    /// different types.
    pub fn read_columns(&self, column_name: &str) -> io::Result<Vec<DynamicColumnHandle>> {
        let prefix = column_dictionary_prefix_for_column_name(column_name);
        let stream = self.column_dictionary.prefix_range(prefix).into_stream()?;
        read_all_columns_in_stream(
            stream,
            &self.column_data,
            self.format_version,
            &self.ip_column_cache,
        )
    }

    pub async fn read_subpath_columns_async(
        &self,
        root_path: &str,
    ) -> io::Result<Vec<DynamicColumnHandle>> {
        let prefix = column_dictionary_prefix_for_subpath(root_path);
        let stream = self
            .column_dictionary
            .prefix_range(prefix)
            .into_stream_async()
            .await?;
        read_all_columns_in_stream(
            stream,
            &self.column_data,
            self.format_version,
            &self.ip_column_cache,
        )
    }

    /// Get all inner columns for a given JSON prefix, i.e columns for which the name starts
    /// with the prefix then contain the [`JSON_PATH_SEGMENT_SEP`].
    ///
    /// There can be more than one column associated to each path within the JSON structure,
    /// provided they have different types.
    pub fn read_subpath_columns(&self, root_path: &str) -> io::Result<Vec<DynamicColumnHandle>> {
        let prefix = column_dictionary_prefix_for_subpath(root_path);
        let stream = self
            .column_dictionary
            .prefix_range(prefix.as_bytes())
            .into_stream()?;
        read_all_columns_in_stream(
            stream,
            &self.column_data,
            self.format_version,
            &self.ip_column_cache,
        )
    }

    /// Return the number of columns in the columnar.
    pub fn num_columns(&self) -> usize {
        self.column_dictionary.num_terms()
    }
}

#[cfg(test)]
mod tests {
    use common::json_path_writer::JSON_PATH_SEGMENT_SEP;

    use crate::{ColumnType, ColumnarReader, ColumnarWriter, DynamicColumn};

    #[test]
    fn test_list_columns() {
        let mut columnar_writer = ColumnarWriter::default();
        columnar_writer.record_column_type("col1", ColumnType::Str, false);
        columnar_writer.record_column_type("col2", ColumnType::U64, false);
        let mut buffer = Vec::new();
        columnar_writer.serialize(1, None, &mut buffer).unwrap();
        let columnar = ColumnarReader::open(buffer).unwrap();
        let columns = columnar.list_columns().unwrap();
        assert_eq!(columns.len(), 2);
        assert_eq!(&columns[0].0, "col1");
        assert_eq!(columns[0].1.column_type(), ColumnType::Str);
        assert_eq!(&columns[1].0, "col2");
        assert_eq!(columns[1].1.column_type(), ColumnType::U64);
    }

    #[test]
    fn test_generated_tie_breaker_column() {
        let mut columnar_writer = ColumnarWriter::default();
        columnar_writer.record_tie_breaker_column("tie");
        let mut buffer = Vec::new();
        columnar_writer.serialize(1_025, None, &mut buffer).unwrap();

        let columnar = ColumnarReader::open(buffer).unwrap();
        let handles = columnar.read_columns("tie").unwrap();
        assert_eq!(handles[0].column_type(), ColumnType::I64);
        let DynamicColumn::I64(column) = handles[0].open().unwrap() else {
            panic!("expected an i64 tie-breaker column");
        };
        assert_eq!(column.index.get_cardinality(), crate::Cardinality::Full);
        for doc in 1..1_025 {
            assert_eq!(column.first(doc), Some(column.first(doc - 1).unwrap() + 1));
        }
    }

    #[test]
    fn test_list_columns_strict_typing_prevents_coercion() {
        let mut columnar_writer = ColumnarWriter::default();
        columnar_writer.record_column_type("count", ColumnType::U64, false);
        columnar_writer.record_numerical(1, "count", 1u64);
        let mut buffer = Vec::new();
        columnar_writer.serialize(2, None, &mut buffer).unwrap();
        let columnar = ColumnarReader::open(buffer).unwrap();
        let columns = columnar.list_columns().unwrap();
        assert_eq!(columns.len(), 1);
        assert_eq!(&columns[0].0, "count");
        assert_eq!(columns[0].1.column_type(), ColumnType::U64);
    }

    #[test]
    fn test_read_columns() {
        let mut columnar_writer = ColumnarWriter::default();
        columnar_writer.record_column_type("col", ColumnType::U64, false);
        columnar_writer.record_numerical(1, "col", 1u64);
        let mut buffer = Vec::new();
        columnar_writer.serialize(2, None, &mut buffer).unwrap();
        let columnar = ColumnarReader::open(buffer).unwrap();
        {
            let columns = columnar.read_columns("col").unwrap();
            assert_eq!(columns.len(), 1);
            assert_eq!(columns[0].column_type(), ColumnType::U64);
        }
        {
            let columns = columnar.read_columns("other").unwrap();
            assert_eq!(columns.len(), 0);
        }
    }

    #[test]
    fn test_read_subpath_columns() {
        let mut columnar_writer = ColumnarWriter::default();
        columnar_writer.record_str(
            0,
            &format!("col1{}subcol1", JSON_PATH_SEGMENT_SEP as char),
            "hello",
        );
        columnar_writer.record_numerical(
            0,
            &format!("col1{}subcol2", JSON_PATH_SEGMENT_SEP as char),
            1i64,
        );
        columnar_writer.record_str(1, "col1", "hello");
        columnar_writer.record_str(0, "col2", "hello");
        let mut buffer = Vec::new();
        columnar_writer.serialize(2, None, &mut buffer).unwrap();

        let columnar = ColumnarReader::open(buffer).unwrap();
        {
            let columns = columnar.read_subpath_columns("col1").unwrap();
            assert_eq!(columns.len(), 2);
            assert_eq!(columns[0].column_type(), ColumnType::Str);
            assert_eq!(columns[1].column_type(), ColumnType::I64);
        }
        {
            let columns = columnar.read_subpath_columns("col1.subcol1").unwrap();
            assert_eq!(columns.len(), 0);
        }
        {
            let columns = columnar.read_subpath_columns("col2").unwrap();
            assert_eq!(columns.len(), 0);
        }
        {
            let columns = columnar.read_subpath_columns("other").unwrap();
            assert_eq!(columns.len(), 0);
        }
    }

    #[test]
    #[should_panic(expected = "Input type forbidden")]
    fn test_list_columns_strict_typing_panics_on_wrong_types() {
        let mut columnar_writer = ColumnarWriter::default();
        columnar_writer.record_column_type("count", ColumnType::U64, false);
        columnar_writer.record_numerical(1, "count", 1i64);
    }

    #[test]
    fn test_ip_column_shares_decoded_column_while_alive_and_frees_on_drop() {
        use std::net::{Ipv4Addr, Ipv6Addr};
        use std::ops::Range;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use common::file_slice::{FileHandle, FileSlice};
        use common::{HasLen, OwnedBytes};

        use crate::DynamicColumnHandle;
        use crate::column_values::CompactSpaceU64Accessor;

        #[derive(Debug)]
        struct CountingFileHandle {
            bytes: OwnedBytes,
            reads: Arc<AtomicUsize>,
        }

        impl HasLen for CountingFileHandle {
            fn len(&self) -> usize {
                self.bytes.len()
            }
        }

        impl FileHandle for CountingFileHandle {
            fn read_bytes(&self, range: Range<usize>) -> std::io::Result<OwnedBytes> {
                self.reads.fetch_add(1, Ordering::SeqCst);
                Ok(self.bytes.slice(range))
            }
        }

        let mut writer = ColumnarWriter::default();
        let src_ips: Vec<Ipv6Addr> = (0..64u32)
            .map(|i| Ipv4Addr::new(10, 0, (i / 16) as u8, (i % 16) as u8).to_ipv6_mapped())
            .collect();
        let dst_ips: Vec<Ipv6Addr> = (0..64u32)
            .map(|i| Ipv4Addr::new(192, 168, 1, i as u8).to_ipv6_mapped())
            .collect();
        for (doc, (&src, &dst)) in src_ips.iter().zip(&dst_ips).enumerate() {
            // Leave doc 0 missing in `src_ip` so we exercise OptionalIndex too.
            if doc > 0 {
                writer.record_ip_addr(doc as u32, "src_ip", src);
            }
            writer.record_ip_addr(doc as u32, "dst_ip", dst);
        }
        let mut buffer = Vec::new();
        writer
            .serialize(src_ips.len() as u32, None, &mut buffer)
            .unwrap();

        let reads = Arc::new(AtomicUsize::new(0));
        let file_slice = FileSlice::new(Arc::new(CountingFileHandle {
            bytes: OwnedBytes::new(buffer),
            reads: Arc::clone(&reads),
        }));
        let columnar = ColumnarReader::open(file_slice).unwrap();
        let columnar_clone = columnar.clone();

        let src_handle = columnar.read_columns("src_ip").unwrap().pop().unwrap();
        let src_handle_clone = columnar_clone
            .read_columns("src_ip")
            .unwrap()
            .pop()
            .unwrap();
        let src_handle_iter = columnar
            .iter_columns()
            .unwrap()
            .find(|(name, _)| name == "src_ip")
            .unwrap()
            .1;
        let dst_handle = columnar.read_columns("dst_ip").unwrap().pop().unwrap();

        let open_handle = |handle: &DynamicColumnHandle| match handle.open().unwrap() {
            DynamicColumn::IpAddr(col) => col,
            other => panic!("expected IpAddr column, got {other:?}"),
        };

        reads.store(0, Ordering::SeqCst);
        let col1 = open_handle(&src_handle);
        assert_eq!(reads.load(Ordering::SeqCst), 1, "first open reads once");

        let col2 = open_handle(&src_handle);
        let col3 = open_handle(&src_handle_clone);
        let col4 = open_handle(&src_handle_iter);
        assert!(
            Arc::ptr_eq(&col1.values, &col2.values),
            "repeated opens on the same ColumnarReader must share the decoded IP column"
        );
        assert!(
            Arc::ptr_eq(&col1.values, &col3.values),
            "cloned ColumnarReaders must share the decoded IP column"
        );
        assert!(
            Arc::ptr_eq(&col1.values, &col4.values),
            "iter_columns handles must share the decoded IP column"
        );
        assert_eq!(
            reads.load(Ordering::SeqCst),
            1,
            "cache hits must not re-read column bytes"
        );

        // Distinct IP columns in the same columnar must not collide.
        let dst_col = open_handle(&dst_handle);
        assert!(!Arc::ptr_eq(&col1.values, &dst_col.values));
        assert_eq!(reads.load(Ordering::SeqCst), 2);
        assert_eq!(col1.first(0), None);
        assert_eq!(col1.first(5), Some(src_ips[5]));
        assert_eq!(dst_col.first(5), Some(dst_ips[5]));

        // Compact u64 view (used by aggregations) must share the same cached decode and still
        // downcast to CompactSpaceU64Accessor.
        let u64_col = src_handle.open_u64_lenient().unwrap().unwrap();
        assert_eq!(
            reads.load(Ordering::SeqCst),
            2,
            "open_u64_lenient must reuse the live cached IP column"
        );
        let accessor = u64_col
            .values
            .clone()
            .downcast_arc::<CompactSpaceU64Accessor>()
            .ok()
            .expect("u64 lenient IP column must downcast to CompactSpaceU64Accessor");
        let compact = u64_col.first(5).unwrap() as u32;
        assert_eq!(
            Ipv6Addr::from(accessor.compact_to_u128(compact)),
            src_ips[5]
        );

        // Holding only the u64 accessor keeps the shared decode alive; dropping all live handles
        // frees it so SegmentReader/ColumnarReader retains zero decoded CompactSpace memory.
        let weak = Arc::downgrade(&col1.values);
        drop(col1);
        drop(col2);
        drop(col3);
        drop(col4);
        assert!(
            weak.upgrade().is_some(),
            "CompactSpaceU64Accessor should keep the shared decoded IP column alive"
        );
        drop(accessor);
        drop(u64_col);
        assert!(
            weak.upgrade().is_none(),
            "decoded IP column must be freed once all live handles drop"
        );

        // Re-opening after full drop cleanly decodes again and reads exact values.
        let col_reopened = open_handle(&src_handle);
        assert_eq!(
            reads.load(Ordering::SeqCst),
            3,
            "re-opening after drop must decode again"
        );
        assert_eq!(col_reopened.first(0), None);
        assert_eq!(col_reopened.first(5), Some(src_ips[5]));
    }
}
