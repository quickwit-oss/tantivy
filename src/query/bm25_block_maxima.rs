//! Optional snapshot-specific bounds for BM25 term scorers.

use std::collections::BTreeMap;
use std::io::Read;
use std::sync::Arc;

use common::BinarySerializable;
use fnv::FnvHashMap;

use super::{Bm25StatisticsProvider, Bm25Weight};
use crate::index::SegmentId;
use crate::postings::compression::COMPRESSION_BLOCK_SIZE;
use crate::postings::TermInfo;
use crate::schema::{Field, FieldType, IndexRecordOption};
use crate::{Score, Searcher, TantivyError};

// Bump when BM25 normalization, fieldnorm decoding or block layout changes.
const VERSION: &[u8] = b"BM25MAX\x01";

type TermMaxima = FnvHashMap<usize, Arc<[Score]>>;

pub(crate) struct BlockMaxima {
    pub(crate) field: Field,
    average: Score,
    segments: BTreeMap<SegmentId, TermMaxima>,
}

#[derive(Clone, Default)]
pub(crate) enum Bounds {
    #[default]
    Standard,
    Short,
    Conservative,
    Exact(Arc<[Score]>),
}

impl BlockMaxima {
    pub(crate) fn bounds(
        &self,
        segment: SegmentId,
        info: &TermInfo,
        weight: &Bm25Weight,
    ) -> Bounds {
        // A custom statistics provider may change the normalization. A weight
        // can also be applied to a reader outside the original searcher.
        if self.average != weight.average_fieldnorm {
            return Bounds::Conservative;
        }
        let Some(terms) = self.segments.get(&segment) else {
            return Bounds::Conservative;
        };
        if (info.doc_freq as usize) < COMPRESSION_BLOCK_SIZE {
            // A lone VInt block is already loaded and scored exactly.
            return Bounds::Short;
        }
        match terms.get(&info.postings_range.start) {
            Some(values) => Bounds::Exact(Arc::clone(values)),
            None => Bounds::Conservative,
        }
    }
}

fn invalid() -> TantivyError {
    TantivyError::InvalidArgument("Invalid or incompatible BM25 block maxima".into())
}

fn statistics(searcher: &Searcher, field: Field) -> crate::Result<(u64, u64)> {
    if field.field_id() as usize >= searcher.schema().num_fields() {
        return Err(invalid());
    }
    let entry = searcher.schema().get_field_entry(field);
    let ty = entry.field_type();
    if !matches!(ty, FieldType::Str(_))
        || !entry.has_fieldnorms()
        || !ty
            .get_index_record_option()
            .is_some_and(IndexRecordOption::has_freq)
    {
        return Err(TantivyError::InvalidArgument(
            "BM25 block maxima require a text field with frequencies and fieldnorms".into(),
        ));
    }
    Ok((
        searcher.total_num_tokens(field)?,
        searcher.total_num_docs()?,
    ))
}

fn read_terms(input: &mut &[u8]) -> crate::Result<TermMaxima> {
    let mut terms = TermMaxima::default();
    for _ in 0..u64::deserialize(input)? {
        let offset = usize::try_from(u64::deserialize(input)?).map_err(|_| invalid())?;
        let df = u32::deserialize(input)? as usize;
        let len = df.div_ceil(COMPRESSION_BLOCK_SIZE);
        if df < COMPRESSION_BLOCK_SIZE || len > input.len() / 4 {
            return Err(invalid());
        }
        let mut factors = Vec::with_capacity(len);
        for _ in 0..len {
            let factor = Score::from_bits(u32::deserialize(input)?);
            if !(0.0..=1.0).contains(&factor) {
                return Err(invalid());
            }
            factors.push(factor);
        }
        if terms.insert(offset, factors.into()).is_some() {
            return Err(invalid());
        }
    }
    Ok(terms)
}

impl Searcher {
    /// Builds an optional cache for a text field with frequencies and fieldnorms.
    ///
    /// This scans the dictionary and decodes posting lists with at least one full
    /// block. Each block stores the largest BM25 frequency factor computed with
    /// the global average field length. For a finite nonnegative term weight,
    /// multiplication is monotone, so multiplying this maximum gives the same
    /// result as taking the maximum of the individually scored documents.
    ///
    /// Only term queries requesting frequencies use the cache. Index files and
    /// individual document scores are unchanged. The bytes are a versioned,
    /// rebuildable cache, not part of the index format.
    ///
    /// Persist the returned bytes separately from the index and pass them to
    /// [Self::with_bm25_block_maxima] when opening the same snapshot.
    pub fn build_bm25_block_maxima(&self, field: Field) -> crate::Result<Vec<u8>> {
        let (tokens, docs) = statistics(self, field)?;
        let weight = Bm25Weight::new_without_explain(1.0, tokens as Score / docs.max(1) as Score);
        let mut out = VERSION.to_vec();
        field.serialize(&mut out)?;
        tokens.serialize(&mut out)?;
        docs.serialize(&mut out)?;
        for reader in self.segment_readers() {
            out.extend_from_slice(reader.segment_id().uuid_string().as_bytes());
            let inv = reader.inverted_index(field)?;
            let norms = reader.get_fieldnorms_reader(field)?;
            let mut terms = inv.terms().stream()?;
            let count_pos = out.len();
            let mut count = 0u64;
            count.serialize(&mut out)?;
            while terms.advance() {
                let info = terms.value();
                if (info.doc_freq as usize) < COMPRESSION_BLOCK_SIZE {
                    continue;
                }
                let mut blocks =
                    inv.read_block_postings_from_terminfo(info, IndexRecordOption::WithFreqs)?;
                // The postings offset identifies the term within this segment and field.
                (info.postings_range.start as u64).serialize(&mut out)?;
                info.doc_freq.serialize(&mut out)?;
                count += 1;
                // Include the tail for long lists. No extra lookup is needed for
                // a shallow seek into the last, possibly unloaded, block.
                while blocks.block_len() > 0 {
                    let maximum = blocks
                        .docs()
                        .iter()
                        .zip(blocks.freqs())
                        .map(|(&doc, &tf)| weight.tf_factor(norms.fieldnorm_id(doc), tf))
                        .fold(0.0, Score::max);
                    maximum.to_bits().serialize(&mut out)?;
                    blocks.advance();
                }
            }
            out[count_pos..count_pos + 8].copy_from_slice(&count.to_le_bytes());
        }
        let checksum = crc32fast::hash(&out);
        checksum.serialize(&mut out)?;
        Ok(out)
    }

    /// Attaches [Self::build_bm25_block_maxima] data to this searcher only.
    ///
    /// The cache is optional and replaces any previously attached cache.
    /// A different field, segment set or collection statistics, a damaged
    /// checksum or an unsupported version returns an error. Rebuild the cache
    /// after a change to the snapshot. Custom scoring statistics with a
    /// different average use a conservative term bound.
    ///
    /// ```
    /// # use tantivy::{Index, schema::{Schema,TEXT}};
    /// # fn example() -> tantivy::Result<()> {
    /// # let mut schema = Schema::builder();
    /// # let body = schema.add_text_field("body", TEXT);
    /// # let index = Index::create_in_ram(schema.build());
    /// let searcher = index.reader()?.searcher();
    /// let cache = searcher.build_bm25_block_maxima(body)?;
    /// let searcher = searcher.with_bm25_block_maxima(body, &cache)?;
    /// # Ok(())
    /// # }
    /// # example().unwrap();
    /// ```
    pub fn with_bm25_block_maxima(mut self, field: Field, data: &[u8]) -> crate::Result<Self> {
        let (tokens, docs) = statistics(&self, field)?;
        let (bytes, mut checksum) = data.split_at(data.len().checked_sub(4).ok_or_else(invalid)?);
        let mut input = bytes.strip_prefix(VERSION).ok_or_else(invalid)?;
        if crc32fast::hash(bytes) != u32::deserialize(&mut checksum)?
            || Field::deserialize(&mut input)? != field
            || u64::deserialize(&mut input)? != tokens
            || u64::deserialize(&mut input)? != docs
        {
            return Err(invalid());
        }
        let mut segments = BTreeMap::new();
        for _ in self.segment_readers() {
            let mut id = [0u8; 32];
            input.read_exact(&mut id)?;
            let id = SegmentId::from_uuid_string(std::str::from_utf8(&id).map_err(|_| invalid())?)
                .map_err(|_| invalid())?;
            if !self.generation().segments().contains_key(&id) || segments.contains_key(&id) {
                return Err(invalid());
            }
            segments.insert(id, read_terms(&mut input)?);
        }
        if !input.is_empty() {
            return Err(invalid());
        }
        self.block_maxima = Some(Arc::new(BlockMaxima {
            field,
            average: tokens as Score / docs.max(1) as Score,
            segments,
        }));
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::merge_policy::NoMergePolicy;
    use crate::query::{BooleanQuery, EnableScoring, Query, Scorer, TermQuery};
    use crate::schema::{Schema, TEXT};
    use crate::{DocSet, Index, IndexWriter, Term};

    #[test]
    fn different_average_lengths() -> crate::Result<()> {
        let mut schema = Schema::builder();
        let body = schema.add_text_field("body", TEXT);
        let index = Index::create_in_ram(schema.build());
        let mut writer: IndexWriter = index.writer_with_num_threads(1, 32_000_000)?;
        writer.set_merge_policy(Box::new(NoMergePolicy));
        for i in 0..256 {
            let text = match i {
                0 => "x x ".to_owned() + &"pad ".repeat(14),
                129 => "x x ".to_owned() + &"pad ".repeat(8),
                _ => "x".to_owned(),
            };
            writer.add_document(doc!(body => text))?;
        }
        writer.add_document(doc!(body => "y"))?;
        writer.commit()?;
        for _ in 0..256 {
            writer.add_document(doc!(body => "y ".to_owned() + &"pad ".repeat(198)))?;
        }
        writer.commit()?;
        let s = index.reader()?.searcher();
        let bytes = s.build_bm25_block_maxima(body)?;
        let s = s.with_bm25_block_maxima(body, &bytes)?;
        let x = Term::from_field_text(body, "x");
        let y = Term::from_field_text(body, "y");
        let single = TermQuery::new(x.clone(), IndexRecordOption::WithFreqs);
        let union = BooleanQuery::new_multiterms_query(vec![x, y]);
        for query in [&single as &dyn Query, &union] {
            let w = query.weight(EnableScoring::enabled_from_searcher(&s))?;
            let mut full = (0, 0.0f32);
            let mut pruned = full;
            for r in s.segment_readers() {
                w.for_each(r, &mut |d, v| {
                    if v > full.1 {
                        full = (d, v);
                    }
                })?;
                w.for_each_pruning(pruned.1, r, &mut |d, v| {
                    pruned = (d, v);
                    v
                })?;
            }
            assert_eq!(full.0, 129);
            assert_eq!(pruned, full);
        }
        Ok(())
    }

    #[test]
    fn cache_identity_and_shallow_seeks() -> crate::Result<()> {
        let mut schema = Schema::builder();
        let body = schema.add_text_field("body", TEXT);
        let other = schema.add_text_field("other", TEXT);
        let index = Index::create_in_ram(schema.build());
        let mut writer: IndexWriter = index.writer_with_num_threads(1, 32_000_000)?;
        for i in 0..257 {
            let freq = match i {
                0 => 2,
                220 => 5,
                256 => 300,
                _ => 1,
            };
            writer.add_document(doc!(body => "x ".repeat(freq)))?;
        }
        writer.commit()?;
        let s = index.reader()?.searcher();
        let bytes = s.build_bm25_block_maxima(body)?;
        assert!(s.clone().with_bm25_block_maxima(other, &bytes).is_err());
        let mut damaged = bytes.clone();
        damaged[32] ^= 1;
        for bad in [&damaged[..], &bytes[..2], &bytes[..bytes.len() - 1]] {
            assert!(s.clone().with_bm25_block_maxima(body, bad).is_err());
        }
        let cached = s.clone().with_bm25_block_maxima(body, &bytes)?;
        assert!(s.block_maxima.is_none());
        let term = Term::from_field_text(body, "x");
        let query = TermQuery::new(term, IndexRecordOption::WithFreqs);
        let r = cached.segment_reader(0);
        let w = query.specialized_weight(EnableScoring::enabled_from_searcher(&cached))?;
        let mut scorer = w.term_scorer_for_test(r, 2.0)?.unwrap();
        let mut scores = [0f32; 3];
        let mut docs = scorer.clone();

        while docs.doc() != crate::TERMINATED {
            let i = docs.doc() as usize / COMPRESSION_BLOCK_SIZE;
            scores[i] = scores[i].max(docs.score());
            docs.advance();
        }
        for (i, expected) in scores.into_iter().enumerate() {
            scorer.seek_block((i * COMPRESSION_BLOCK_SIZE) as u32);
            assert_eq!(scorer.block_max_score(), expected);
            assert!(scorer.max_score() >= expected);
        }
        writer.add_document(doc!(body=>"long ".repeat(1000)))?;
        writer.commit()?;
        let next = index.reader()?.searcher();
        assert!(next.clone().with_bm25_block_maxima(body, &bytes).is_err());
        let custom = query.specialized_weight(EnableScoring::enabled_from_statistics_provider(
            &next, &cached,
        ))?;
        let mut scorer = custom.term_scorer_for_test(r, 1.0)?.unwrap();
        assert_eq!(scorer.block_max_score(), scorer.max_score());
        Ok(())
    }
}
