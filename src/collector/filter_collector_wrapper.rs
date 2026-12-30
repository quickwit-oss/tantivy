// # Custom collector example
//
// This example shows how you can implement your own
// collector. As an example, we will compute a collector
// that computes the standard deviation of a given fast field.
//
// Of course, you can have a look at the tantivy's built-in collectors
// such as the `CountCollector` for more examples.
use std::fmt::Debug;
use std::marker::PhantomData;

use columnar::{Column, DictionaryEncodedBytesColumn, DynamicColumn, HasAssociatedColumnType};
use common::{BitSet, StrictlySortedU32Slice, StrictlySortedU32Vec};

use crate::collector::{Collector, SegmentCollector};
use crate::schema::Schema;
use crate::{DocId, Score, SegmentReader};

/// The `FilterCollector` filters docs using a fast field value and a predicate.
///
/// Only the documents containing at least one value for which the predicate returns `true`
/// will be passed on to the next collector.
///
/// In other words,
/// - documents with no values are filtered out.
/// - documents with several values are accepted if at least one value matches the predicate.
///
///
/// ```rust
/// use tantivy::collector::{TopDocs, FilterCollector};
/// use tantivy::query::QueryParser;
/// use tantivy::schema::{Schema, TEXT, FAST};
/// use tantivy::{doc, DocAddress, Index};
///
/// # fn main() -> tantivy::Result<()> {
/// let mut schema_builder = Schema::builder();
/// let title = schema_builder.add_text_field("title", TEXT);
/// let price = schema_builder.add_u64_field("price", FAST);
/// let schema = schema_builder.build();
/// let index = Index::create_in_ram(schema);
///
/// let mut index_writer = index.writer_with_num_threads(1, 20_000_000)?;
/// index_writer.add_document(doc!(title => "The Name of the Wind", price => 30_200u64))?;
/// index_writer.add_document(doc!(title => "The Diary of Muadib", price => 29_240u64))?;
/// index_writer.add_document(doc!(title => "A Dairy Cow", price => 21_240u64))?;
/// index_writer.add_document(doc!(title => "The Diary of a Young Girl", price => 20_120u64))?;
/// index_writer.commit()?;
///
/// let reader = index.reader()?;
/// let searcher = reader.searcher();
///
/// let query_parser = QueryParser::for_index(&index, vec![title]);
/// let query = query_parser.parse_query("diary")?;
/// let no_filter_collector = FilterCollector::new("price".to_string(), |value: u64| value > 20_120u64, TopDocs::with_limit(2).order_by_score());
/// let top_docs = searcher.search(&query, &no_filter_collector)?;
///
/// assert_eq!(top_docs.len(), 1);
/// assert_eq!(top_docs[0].1, DocAddress::new(0, 1));
///
/// let filter_all_collector: FilterCollector<_, _, u64> = FilterCollector::new("price".to_string(), |value| value < 5u64, TopDocs::with_limit(2).order_by_score());
/// let filtered_top_docs = searcher.search(&query, &filter_all_collector)?;
///
/// assert_eq!(filtered_top_docs.len(), 0);
/// # Ok(())
/// # }
/// ```
///
/// Note that this is limited to fast fields which implement the
/// [`FastValue`][crate::fastfield::FastValue] trait, e.g. `u64` but not `&[u8]`.
/// To filter based on a bytes fast field, use a [`BytesFilterCollector`] instead.
pub struct FilterCollector<TCollector, TPredicate, TPredicateValue>
where TPredicate: 'static + Clone
{
    field: String,
    collector: TCollector,
    predicate: TPredicate,
    t_predicate_value: PhantomData<TPredicateValue>,
}

impl<TCollector, TPredicate, TPredicateValue>
    FilterCollector<TCollector, TPredicate, TPredicateValue>
where
    TCollector: Collector + Send + Sync,
    TPredicate: Fn(TPredicateValue) -> bool + Send + Sync + Clone,
{
    /// Create a new `FilterCollector`.
    pub fn new(field: String, predicate: TPredicate, collector: TCollector) -> Self {
        Self {
            field,
            predicate,
            collector,
            t_predicate_value: PhantomData,
        }
    }
}

impl<TCollector, TPredicate, TPredicateValue> Collector
    for FilterCollector<TCollector, TPredicate, TPredicateValue>
where
    TCollector: Collector + Send + Sync,
    TPredicate: 'static + Fn(TPredicateValue) -> bool + Send + Sync + Clone,
    TPredicateValue: HasAssociatedColumnType,
    DynamicColumn: Into<Option<columnar::Column<TPredicateValue>>>,
{
    type Fruit = TCollector::Fruit;

    type Child = FilterSegmentCollector<TCollector::Child, TPredicate, TPredicateValue>;

    fn check_schema(&self, schema: &Schema) -> crate::Result<()> {
        self.collector.check_schema(schema)?;
        Ok(())
    }

    fn for_segment(
        &self,
        segment_local_id: u32,
        segment_reader: &SegmentReader,
    ) -> crate::Result<Self::Child> {
        let column_opt = segment_reader.fast_fields().column_opt(&self.field)?;

        let segment_collector = self
            .collector
            .for_segment(segment_local_id, segment_reader)?;

        Ok(FilterSegmentCollector {
            column_opt,
            segment_collector,
            predicate: self.predicate.clone(),
            t_predicate_value: PhantomData,
            filtered_docs: StrictlySortedU32Vec::with_capacity(crate::COLLECT_BLOCK_BUFFER_LEN),
        })
    }

    fn requires_scoring(&self) -> bool {
        self.collector.requires_scoring()
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<<TCollector::Child as SegmentCollector>::Fruit>,
    ) -> crate::Result<TCollector::Fruit> {
        self.collector.merge_fruits(segment_fruits)
    }
}

pub struct FilterSegmentCollector<TSegmentCollector, TPredicate, TPredicateValue> {
    column_opt: Option<Column<TPredicateValue>>,
    segment_collector: TSegmentCollector,
    predicate: TPredicate,
    t_predicate_value: PhantomData<TPredicateValue>,
    filtered_docs: StrictlySortedU32Vec,
}

impl<TSegmentCollector, TPredicate, TPredicateValue>
    FilterSegmentCollector<TSegmentCollector, TPredicate, TPredicateValue>
where
    TPredicateValue: PartialOrd + Copy + Debug + Send + Sync + 'static,
    TPredicate: 'static + Fn(TPredicateValue) -> bool + Send + Sync,
{
    #[inline]
    fn accept_document(&self, doc_id: DocId) -> bool {
        if let Some(column) = &self.column_opt {
            for val in column.values_for_doc(doc_id) {
                if (self.predicate)(val) {
                    return true;
                }
            }
        }
        false
    }
}

impl<TSegmentCollector, TPredicate, TPredicateValue> SegmentCollector
    for FilterSegmentCollector<TSegmentCollector, TPredicate, TPredicateValue>
where
    TSegmentCollector: SegmentCollector,
    TPredicateValue: HasAssociatedColumnType,
    TPredicate: 'static + Fn(TPredicateValue) -> bool + Send + Sync, /* DynamicColumn: Into<Option<columnar::Column<TPredicateValue>>> */
{
    type Fruit = TSegmentCollector::Fruit;

    fn collect(&mut self, doc: u32, score: Score) {
        if self.accept_document(doc) {
            self.segment_collector.collect(doc, score);
        }
    }

    fn collect_block(&mut self, docs: StrictlySortedU32Slice<'_>) {
        self.filtered_docs.clear();
        for &doc in docs {
            // TODO: `accept_document` could be further optimized to do batch lookups of column
            // values for single-valued columns.
            if self.accept_document(doc) {
                self.filtered_docs.push(doc);
            }
        }
        if !self.filtered_docs.is_empty() {
            self.segment_collector
                .collect_block(self.filtered_docs.as_sorted_ref());
        }
    }

    fn harvest(self) -> TSegmentCollector::Fruit {
        self.segment_collector.harvest()
    }
}

/// A variant of the [`FilterCollector`] specialized for bytes fast fields, i.e.
///
/// it transparently wraps an inner [`Collector`] but filters documents
/// based on the result of applying the predicate to the bytes fast field.
///
/// A document is accepted if and only if the predicate returns `true` for at least one value.
///
/// In other words,
/// - documents with no values are filtered out.
/// - documents with several values are accepted if at least one value matches the predicate.
///
/// ```rust
/// use tantivy::collector::{TopDocs, BytesFilterCollector};
/// use tantivy::query::QueryParser;
/// use tantivy::schema::{Schema, TEXT, FAST};
/// use tantivy::{doc, DocAddress, Index};
///
/// # fn main() -> tantivy::Result<()> {
/// let mut schema_builder = Schema::builder();
/// let title = schema_builder.add_text_field("title", TEXT);
/// let barcode = schema_builder.add_bytes_field("barcode", FAST);
/// let schema = schema_builder.build();
/// let index = Index::create_in_ram(schema);
///
/// let mut index_writer = index.writer_with_num_threads(1, 20_000_000)?;
/// index_writer.add_document(doc!(title => "The Name of the Wind", barcode => &b"010101"[..]))?;
/// index_writer.add_document(doc!(title => "The Diary of Muadib", barcode => &b"110011"[..]))?;
/// index_writer.add_document(doc!(title => "A Dairy Cow", barcode => &b"110111"[..]))?;
/// index_writer.add_document(doc!(title => "The Diary of a Young Girl", barcode => &b"011101"[..]))?;
/// index_writer.add_document(doc!(title => "Bridget Jones's Diary"))?;
/// index_writer.commit()?;
///
/// let reader = index.reader()?;
/// let searcher = reader.searcher();
///
/// let query_parser = QueryParser::for_index(&index, vec![title]);
/// let query = query_parser.parse_query("diary")?;
/// let filter_collector = BytesFilterCollector::new("barcode".to_string(), |bytes: &[u8]| bytes.starts_with(b"01"), TopDocs::with_limit(2).order_by_score());
/// let top_docs = searcher.search(&query, &filter_collector)?;
///
/// assert_eq!(top_docs.len(), 1);
/// assert_eq!(top_docs[0].1, DocAddress::new(0, 3));
/// # Ok(())
/// # }
/// ```
pub struct BytesFilterCollector<TCollector, TPredicate>
where TPredicate: 'static + Clone
{
    field: String,
    collector: TCollector,
    predicate: TPredicate,
}

impl<TCollector, TPredicate> BytesFilterCollector<TCollector, TPredicate>
where
    TCollector: Collector + Send + Sync,
    TPredicate: Fn(&[u8]) -> bool + Send + Sync + Clone,
{
    /// Create a new `BytesFilterCollector`.
    pub fn new(field: String, predicate: TPredicate, collector: TCollector) -> Self {
        Self {
            field,
            predicate,
            collector,
        }
    }
}

impl<TCollector, TPredicate> Collector for BytesFilterCollector<TCollector, TPredicate>
where
    TCollector: Collector + Send + Sync,
    TPredicate: 'static + Fn(&[u8]) -> bool + Send + Sync + Clone,
{
    type Fruit = TCollector::Fruit;

    type Child = BytesFilterSegmentCollector<TCollector::Child, TPredicate>;

    fn check_schema(&self, schema: &Schema) -> crate::Result<()> {
        self.collector.check_schema(schema)
    }

    fn for_segment(
        &self,
        segment_local_id: u32,
        segment_reader: &SegmentReader,
    ) -> crate::Result<Self::Child> {
        let column_opt = open_bytes_filter_column(segment_reader, &self.field, &self.predicate)?;

        let segment_collector = self
            .collector
            .for_segment(segment_local_id, segment_reader)?;

        Ok(BytesFilterSegmentCollector {
            column_opt,
            segment_collector,
            predicate: self.predicate.clone(),
            filtered_docs: StrictlySortedU32Vec::with_capacity(crate::COLLECT_BLOCK_BUFFER_LEN),
        })
    }

    fn requires_scoring(&self) -> bool {
        self.collector.requires_scoring()
    }

    fn merge_fruits(
        &self,
        segment_fruits: Vec<<TCollector::Child as SegmentCollector>::Fruit>,
    ) -> crate::Result<TCollector::Fruit> {
        self.collector.merge_fruits(segment_fruits)
    }
}

/// The bytes column of a segment, read by the [`BytesFilterSegmentCollector`].
enum BytesFilterColumn {
    /// The predicate is evaluated once per term of the dictionary, when the segment is opened.
    Dictionary {
        term_ords: Column<u64>,
        /// Term ordinals whose value matches the predicate.
        matching_term_ords: BitSet,
    },
    #[cfg(feature = "plain_codec")]
    Plain {
        plain_value_reader: columnar::PlainValueReader,
    },
}

/// Opens the bytes column of `field`, whatever its codec.
fn open_bytes_filter_column(
    segment_reader: &SegmentReader,
    field: &str,
    predicate: &impl Fn(&[u8]) -> bool,
) -> crate::Result<Option<BytesFilterColumn>> {
    let Some(bytes_column) = segment_reader.fast_fields().bytes_column(field)? else {
        return Ok(None);
    };
    #[cfg(feature = "plain_codec")]
    let bytes_column = match bytes_column {
        columnar::BytesColumn::DictionaryEncoded(bytes_column) => bytes_column,
        columnar::BytesColumn::Plain(plain_bytes_column) => {
            return Ok(Some(BytesFilterColumn::Plain {
                plain_value_reader: plain_bytes_column.reader(),
            }));
        }
    };
    #[cfg(not(feature = "plain_codec"))]
    let Some(bytes_column) = bytes_column.into_dictionary_encoded() else {
        return Err(crate::fastfield::plain_codec_not_supported(field));
    };
    let matching_term_ords = matching_term_ords(&bytes_column, predicate)?;
    Ok(Some(BytesFilterColumn::Dictionary {
        term_ords: bytes_column.ords().clone(),
        matching_term_ords,
    }))
}

/// Streams the whole dictionary of `bytes_column`, and returns the term ordinals whose value
/// matches `predicate`.
fn matching_term_ords(
    bytes_column: &DictionaryEncodedBytesColumn,
    predicate: &impl Fn(&[u8]) -> bool,
) -> crate::Result<BitSet> {
    // A segment never has more distinct terms than values, and value row ids are `u32`.
    let num_terms =
        u32::try_from(bytes_column.num_terms()).expect("the number of terms should fit in a u32");
    let mut matching_term_ords = BitSet::with_max_value(num_terms);
    let mut term_streamer = bytes_column.dictionary().stream()?;
    while term_streamer.advance() {
        if predicate(term_streamer.key()) {
            matching_term_ords.insert(term_streamer.term_ord() as u32);
        }
    }
    Ok(matching_term_ords)
}

pub struct BytesFilterSegmentCollector<TSegmentCollector, TPredicate>
where TPredicate: 'static
{
    column_opt: Option<BytesFilterColumn>,
    segment_collector: TSegmentCollector,
    /// Only read for plain columns: dictionary columns use `matching_term_ords`.
    #[cfg_attr(not(feature = "plain_codec"), allow(dead_code))]
    predicate: TPredicate,
    filtered_docs: StrictlySortedU32Vec,
}

impl<TSegmentCollector, TPredicate> BytesFilterSegmentCollector<TSegmentCollector, TPredicate>
where
    TSegmentCollector: SegmentCollector,
    TPredicate: 'static + Fn(&[u8]) -> bool + Send + Sync,
{
    /// Returns true if at least one value of `doc_id` matches the predicate.
    ///
    /// With the plain codec, a value that fails to be read is treated as not matching.
    #[inline]
    fn accept_document(&mut self, doc_id: DocId) -> bool {
        let Some(column) = &mut self.column_opt else {
            return false;
        };
        match column {
            BytesFilterColumn::Dictionary {
                term_ords,
                matching_term_ords,
            } => {
                for term_ord in term_ords.values_for_doc(doc_id) {
                    if matching_term_ords.contains(term_ord as u32) {
                        return true;
                    }
                }
            }
            #[cfg(feature = "plain_codec")]
            BytesFilterColumn::Plain { plain_value_reader } => {
                let value_range = plain_value_reader
                    .column()
                    .column_index()
                    .value_row_ids(doc_id);
                for value_idx in value_range {
                    // A value that fails to be read does not match.
                    let Ok(value) = plain_value_reader.read_value(value_idx) else {
                        continue;
                    };
                    if (self.predicate)(value) {
                        return true;
                    }
                }
            }
        }
        false
    }
}

impl<TSegmentCollector, TPredicate> SegmentCollector
    for BytesFilterSegmentCollector<TSegmentCollector, TPredicate>
where
    TSegmentCollector: SegmentCollector,
    TPredicate: 'static + Fn(&[u8]) -> bool + Send + Sync,
{
    type Fruit = TSegmentCollector::Fruit;

    fn collect(&mut self, doc: u32, score: Score) {
        if self.accept_document(doc) {
            self.segment_collector.collect(doc, score);
        }
    }

    fn collect_block(&mut self, docs: StrictlySortedU32Slice<'_>) {
        self.filtered_docs.clear();
        for &doc in docs {
            // TODO: `accept_document` could be further optimized to do batch lookups of column
            // values for single-valued columns.
            if self.accept_document(doc) {
                self.filtered_docs.push(doc);
            }
        }
        if !self.filtered_docs.is_empty() {
            self.segment_collector
                .collect_block(self.filtered_docs.as_sorted_ref());
        }
    }

    fn harvest(self) -> TSegmentCollector::Fruit {
        self.segment_collector.harvest()
    }
}

#[cfg(all(test, feature = "plain_codec"))]
mod tests {
    use columnar::StrColumnCodec;

    use super::BytesFilterCollector;
    use crate::collector::DocSetCollector;
    use crate::query::AllQuery;
    use crate::schema::{BytesOptions, Schema, FAST};
    use crate::{DocAddress, Index, IndexWriter, TantivyDocument};

    #[test]
    fn test_bytes_filter_collector_plain_codec() {
        let mut schema_builder = Schema::builder();
        let plain_field = schema_builder.add_bytes_field(
            "plain",
            BytesOptions::default().set_fast_codec(StrColumnCodec::Plain),
        );
        let dictionary_field = schema_builder.add_bytes_field("dictionary", FAST);
        let index = Index::create_in_ram(schema_builder.build());
        let mut index_writer: IndexWriter = index.writer_for_tests().unwrap();
        // Doc 0 matches with its second value, doc 2 has no value.
        let doc_values: [&[&[u8]]; 4] = [&[b"10", b"01a"], &[b"11"], &[], &[b"01b"]];
        for values in doc_values {
            let mut document = TantivyDocument::new();
            for value in values {
                document.add_bytes(plain_field, value);
                document.add_bytes(dictionary_field, value);
            }
            index_writer.add_document(document).unwrap();
        }
        index_writer.commit().unwrap();
        let searcher = index.reader().unwrap().searcher();

        let filtered_docs = |field_name: &str| {
            let collector = BytesFilterCollector::new(
                field_name.to_string(),
                |bytes: &[u8]| bytes.starts_with(b"01"),
                DocSetCollector,
            );
            searcher.search(&AllQuery, &collector).unwrap()
        };
        let plain_docs = filtered_docs("plain");
        let expected_docs = [DocAddress::new(0, 0), DocAddress::new(0, 3)]
            .into_iter()
            .collect();
        assert_eq!(plain_docs, expected_docs);
        assert_eq!(plain_docs, filtered_docs("dictionary"));
    }
}
