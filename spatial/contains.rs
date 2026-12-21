//! Find indexed geometries that contain the query.

use common::BitSet;

use super::cell_index_reader::CellIndexReader;
use super::coverage::Coverage;
use super::edge_resolver::EdgeResolver;
use super::geometry_set::GeometrySet;
use super::plane::Predicate;
use super::region_coverer::CovererOptions;
use super::surface::Surface;

/// Prepared query over a complete geometry value.
pub struct Contains<S: Surface>(Coverage<S>);

impl<S: Surface> Contains<S> {
    /// Prepare the query once for all segments.
    pub fn new(set: GeometrySet<S>, _options: CovererOptions) -> Self {
        Self(Coverage::new(set, Predicate::Contains))
    }

    /// Return matching documents in one segment.
    pub fn search<'a>(
        &self,
        reader: &'a CellIndexReader<'a>,
        terms_filter: Option<&BitSet>,
        edge_resolver: &mut EdgeResolver<'a, S>,
        max_doc: u32,
    ) -> BitSet {
        self.0.search(reader, terms_filter, edge_resolver, max_doc)
    }
}
