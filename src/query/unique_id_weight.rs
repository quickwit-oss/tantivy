use crate::query::explanation::does_not_match;
use crate::query::vec_docset::VecDocSet;
use crate::query::{ConstScorer, EmptyScorer, Explanation, Scorer, Weight};
use crate::{DocId, Score, SegmentReader, UniqueId};

/// Specialized [`Weight`] for [`TermQuery`](crate::query::TermQuery) on a
/// [`FieldType::UniqueId`](crate::schema::FieldType::UniqueId) field.
///
/// Looks up the target `UniqueId` directly against the `.fast` column (skipping `.term`/`.idx`).
pub(crate) struct UniqueIdTermWeight {
    field_name: String,
    target: UniqueId,
}

impl UniqueIdTermWeight {
    pub(crate) fn new(field_name: String, target: UniqueId) -> Self {
        Self { field_name, target }
    }

    fn lookup_hits(&self, reader: &SegmentReader) -> crate::Result<Vec<DocId>> {
        let Some(col) = reader
            .fast_fields()
            .column_opt::<UniqueId>(&self.field_name)?
        else {
            return Ok(Vec::new());
        };
        let mut hits = Vec::new();
        col.get_docids_for_value_range(self.target..=self.target, 0..reader.max_doc(), &mut hits);
        Ok(hits)
    }
}

impl Weight for UniqueIdTermWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> crate::Result<Box<dyn Scorer>> {
        let hits = self.lookup_hits(reader)?;
        if hits.is_empty() {
            Ok(Box::new(EmptyScorer))
        } else {
            Ok(Box::new(ConstScorer::new(VecDocSet::from(hits), boost)))
        }
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> crate::Result<Explanation> {
        let hits = self.lookup_hits(reader)?;
        if hits.binary_search(&doc).is_ok() {
            Ok(Explanation::new("UniqueId match", 1.0))
        } else {
            Err(does_not_match(doc))
        }
    }

    fn count(&self, reader: &SegmentReader) -> crate::Result<u32> {
        let hits = self.lookup_hits(reader)?;
        if let Some(alive_bitset) = reader.alive_bitset() {
            Ok(hits
                .into_iter()
                .filter(|&doc| alive_bitset.is_alive(doc))
                .count() as u32)
        } else {
            Ok(hits.len() as u32)
        }
    }

    fn for_each(
        &self,
        reader: &SegmentReader,
        callback: &mut dyn FnMut(DocId, Score),
    ) -> crate::Result<()> {
        for doc in self.lookup_hits(reader)? {
            callback(doc, 1.0);
        }
        Ok(())
    }

    fn for_each_no_score(
        &self,
        reader: &SegmentReader,
        callback: &mut dyn FnMut(&[DocId]),
    ) -> crate::Result<()> {
        let hits = self.lookup_hits(reader)?;
        if !hits.is_empty() {
            callback(&hits);
        }
        Ok(())
    }

    fn for_each_pruning(
        &self,
        threshold: Score,
        reader: &SegmentReader,
        callback: &mut dyn FnMut(DocId, Score) -> Score,
    ) -> crate::Result<()> {
        let mut current_threshold = threshold;
        for doc in self.lookup_hits(reader)? {
            if 1.0 > current_threshold {
                current_threshold = callback(doc, 1.0);
            }
        }
        Ok(())
    }
}

/// Specialized [`Weight`] for [`TermSetQuery`](crate::query::TermSetQuery) on a
/// [`FieldType::UniqueId`](crate::schema::FieldType::UniqueId) field.
///
/// Resolves a batch of sorted `UniqueId`s directly against the `.fast` column (skipping FST/index).
pub(crate) struct UniqueIdSetWeight {
    field_name: String,
    sorted_ids: Vec<UniqueId>,
}

impl UniqueIdSetWeight {
    pub(crate) fn new(field_name: String, sorted_ids: Vec<UniqueId>) -> Self {
        Self {
            field_name,
            sorted_ids,
        }
    }

    fn lookup_hits(&self, reader: &SegmentReader) -> crate::Result<Vec<DocId>> {
        if self.sorted_ids.is_empty() {
            return Ok(Vec::new());
        }
        let Some(col) = reader
            .fast_fields()
            .column_opt::<UniqueId>(&self.field_name)?
        else {
            return Ok(Vec::new());
        };
        let min_val = col.min_value();
        let max_val = col.max_value();
        let lo = self.sorted_ids.partition_point(|&id| id < min_val);
        let hi = self.sorted_ids.partition_point(|&id| id <= max_val);
        if lo >= hi {
            return Ok(Vec::new());
        }
        let max_doc = reader.max_doc();
        let mut hits = Vec::with_capacity(hi - lo);
        for &target in &self.sorted_ids[lo..hi] {
            col.get_docids_for_value_range(target..=target, 0..max_doc, &mut hits);
        }
        hits.sort_unstable();
        hits.dedup();
        Ok(hits)
    }
}

impl Weight for UniqueIdSetWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> crate::Result<Box<dyn Scorer>> {
        let hits = self.lookup_hits(reader)?;
        if hits.is_empty() {
            Ok(Box::new(EmptyScorer))
        } else {
            Ok(Box::new(ConstScorer::new(VecDocSet::from(hits), boost)))
        }
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> crate::Result<Explanation> {
        let hits = self.lookup_hits(reader)?;
        if hits.binary_search(&doc).is_ok() {
            Ok(Explanation::new("UniqueId set match", 1.0))
        } else {
            Err(does_not_match(doc))
        }
    }

    fn count(&self, reader: &SegmentReader) -> crate::Result<u32> {
        let hits = self.lookup_hits(reader)?;
        if let Some(alive_bitset) = reader.alive_bitset() {
            Ok(hits
                .into_iter()
                .filter(|&doc| alive_bitset.is_alive(doc))
                .count() as u32)
        } else {
            Ok(hits.len() as u32)
        }
    }

    fn for_each(
        &self,
        reader: &SegmentReader,
        callback: &mut dyn FnMut(DocId, Score),
    ) -> crate::Result<()> {
        for doc in self.lookup_hits(reader)? {
            callback(doc, 1.0);
        }
        Ok(())
    }

    fn for_each_no_score(
        &self,
        reader: &SegmentReader,
        callback: &mut dyn FnMut(&[DocId]),
    ) -> crate::Result<()> {
        let hits = self.lookup_hits(reader)?;
        if !hits.is_empty() {
            callback(&hits);
        }
        Ok(())
    }
}
