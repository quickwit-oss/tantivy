//! Intersects query over the field's surface.
//!
//! Plane decides the relation over complete values with boundary-inclusive contact.
//! Sphere uses the covering walk below. For each candidate geometry encountered during
//! the covering walk: first-encounter containment tests (both directions), then edge crossing tests
//! in every cell where the geometry appears. A hit bitset skips confirmed geometries. A
//! containment-tested bitset ensures the containment tests run at most once per geometry.

use std::collections::BinaryHeap;

use common::BitSet;

use super::cell_index_reader::CellIndexReader;
use super::covering::{covering_contains_center, covering_split, CoveringCell};
use super::edge_crosser::EdgeCrosser;
use super::edge_provider::EdgeProvider;
use super::edge_resolver::EdgeResolver;
use super::geometry_set::GeometrySet;
use super::plane::query::PlaneQuery;
use super::plane::Predicate;
use super::query_edge_provider::QueryEdgeProvider;
use super::region_coverer::CovererOptions;
use super::s2cell_id::S2CellId;
use super::s2padded_cell::S2PaddedCell;
use super::shape_index_region::index_contains_point;
use super::surface::Surface;
use crate::spatial::clip_options::ClipOptions;
use crate::spatial::clipper::Clipper;
use crate::spatial::shape_index::ShapeIndex;

/// Prepared intersects query, built once from a geometry and applied per segment.
pub struct Intersects<S: Surface> {
    plane: Option<PlaneQuery>,
    query_index: ShapeIndex,
    query_edges: QueryEdgeProvider<S>,
}

impl<S: Surface> Intersects<S> {
    /// Build the query from a smashed GeometrySet.
    pub fn new(set: GeometrySet<S>, _options: CovererOptions) -> Self {
        let builder = Clipper::new(ClipOptions::default());
        let plane = PlaneQuery::prepare(&set);
        let query_index = if plane.is_some() {
            ShapeIndex::default()
        } else {
            builder.build(std::slice::from_ref(&set))
        };

        let query_edges = QueryEdgeProvider { set };

        Self {
            plane,
            query_index,
            query_edges,
        }
    }

    fn contains_point(&self, point: &S::Point) -> bool {
        let members = &self.query_edges.set.members;
        members.iter().enumerate().any(|(member, member_set)| {
            member_set.closed
                && index_contains_point::<S, _>(
                    &self.query_index,
                    &self.query_edges,
                    (0, member as u32),
                    point,
                )
        })
    }

    /// Search one segment for geometries that intersect the query.
    pub fn search<'a>(
        &self,
        reader: &'a CellIndexReader<'a>,
        terms_filter: Option<&BitSet>,
        edge_resolver: &mut EdgeResolver<'a, S>,
        max_doc: u32,
    ) -> BitSet {
        if let Some(plane) = &self.plane {
            return plane.search(
                reader,
                terms_filter,
                edge_resolver,
                max_doc,
                Predicate::Intersects,
                false,
            );
        }
        let geometry_count = edge_resolver.geometry_count(0);
        let mut seen = BitSet::with_max_value(geometry_count);
        let mut doc_ids = BitSet::with_max_value(max_doc);
        let mut containment_tested = BitSet::with_max_value(geometry_count);

        // Cheap query-point-in-candidate path. The segment cell containing each query member's
        // first vertex already tells us whether each indexed polygon contains the cell center; the
        // cell's clipped edges tell us whether the query vertex is on the same side.
        for query_edge_set in &self.query_edges.set.members {
            if query_edge_set.vertices.is_empty() {
                continue;
            }
            let query_vertex = &query_edge_set.vertices[0];
            let query_point_cell_id = S::cell_id_from_point(query_vertex);
            if let Some(qpc) = reader.find(query_point_cell_id) {
                let cell_center = S::cell_center(qpc.cell_id);
                for shape in &qpc.shapes {
                    let gid = shape.geometry_id.1;
                    let doc_id = edge_resolver.doc_id_for(shape.geometry_id);
                    if let Some(filter) = terms_filter {
                        if !filter.contains(doc_id) {
                            seen.insert(gid);
                            continue;
                        }
                    }
                    let located = edge_resolver.locate(shape.geometry_id);
                    if !located.closed {
                        continue;
                    }
                    let mut inside = shape.contains_center;
                    if !shape.edge_indices.is_empty() {
                        let mut crosser = S::EdgeCrosser::new(&cell_center, query_vertex);
                        for &edge_idx in &shape.edge_indices {
                            let (v0, v1) = located.edge(edge_idx);
                            if crosser.edge_or_vertex_crossing_two(&v0, &v1) {
                                inside = !inside;
                            }
                        }
                    }
                    if !inside {
                        continue;
                    }
                    seen.insert(gid);
                    doc_ids.insert(located.doc_id);
                }
            }
        }

        let mut heap = BinaryHeap::new();

        for query_cell in &self.query_index.cells {
            let cell_id = query_cell.cell_id;

            let (index_start, index_end) = reader.range_for_cell(cell_id, 0, reader.cell_count());

            let first_index_level = if index_start < index_end {
                reader.cell_id_at(index_start).level()
            } else {
                0
            };

            // Each member needs its own crossing parity.
            for shape in &query_cell.shapes {
                if index_start == index_end
                    && shape.edge_indices.is_empty()
                    && !shape.contains_center
                {
                    continue;
                }
                heap.push((
                    CoveringCell {
                        pcell: S2PaddedCell::new(cell_id, S::CELL_PADDING),
                        query_edges: shape.edge_indices.clone(),
                        contains_center: shape.contains_center,
                        index_start,
                        index_end,
                        first_index_level,
                    },
                    shape.geometry_id.1,
                ));
            }
        }

        while let Some((entry, member)) = heap.pop() {
            let member_set = self.query_edges.get_edge_set((0, member));
            debug_assert!(!entry.contains_center || member_set.closed);
            if entry.query_edges.is_empty()
                && entry.contains_center
                && entry.first_index_level > entry.pcell.level()
            {
                if !reader.doc_ids_data.is_empty() && terms_filter.is_none() {
                    reader.visit_doc_ids(entry.index_start, entry.index_end, |doc_id| {
                        doc_ids.insert(doc_id);
                        true
                    });
                } else {
                    for pos in entry.index_start..entry.index_end {
                        let cell = reader.cell_at(pos);
                        for clipped in &cell.shapes {
                            let gid = clipped.geometry_id.1;
                            if seen.contains(gid) {
                                continue;
                            }
                            seen.insert(gid);
                            let doc_id = edge_resolver.doc_id_for(clipped.geometry_id);
                            if let Some(filter) = terms_filter {
                                if !filter.contains(doc_id) {
                                    continue;
                                }
                            }
                            doc_ids.insert(doc_id);
                        }
                    }
                }
            } else if entry.pcell.level() < entry.first_index_level && !entry.pcell.id().is_leaf() {
                let get_edge = |idx: u32| self.query_edges.get_edge((0, member), idx);
                let start_for_cell = |cell_id: S2CellId, lo: u32, hi: u32| {
                    let start = reader.start_for_cell(cell_id, lo, hi);
                    let level = if start < hi {
                        reader.cell_id_at(start).level()
                    } else {
                        0
                    };
                    (start, level)
                };
                let mut children = covering_split(&entry, &get_edge, &start_for_cell);
                // A line can cross the path to a child center without enclosing it.
                if member_set.closed {
                    let parent_center = entry.pcell.get_center();
                    covering_contains_center::<S>(
                        &parent_center,
                        &mut children,
                        &get_edge,
                        &|point| member_set.contains_point(point),
                    );
                }
                for child in children {
                    heap.push((child, member));
                }
            } else {
                for pos in entry.index_start..entry.index_end {
                    let cell = reader.cell_at(pos);
                    for clipped in &cell.shapes {
                        let gid = clipped.geometry_id.1;

                        if seen.contains(gid) {
                            continue;
                        }

                        let doc_id = edge_resolver.doc_id_for(clipped.geometry_id);
                        if let Some(filter) = terms_filter {
                            if !filter.contains(doc_id) {
                                seen.insert(gid);
                                continue;
                            }
                        }

                        if !containment_tested.contains(gid) {
                            containment_tested.insert(gid);

                            let located = edge_resolver.locate(clipped.geometry_id);
                            let first_vertex = located.vertex(0);
                            if self.contains_point(&first_vertex) {
                                seen.insert(gid);
                                doc_ids.insert(located.doc_id);
                                continue;
                            }
                        }

                        if !clipped.edge_indices.is_empty() && !entry.query_edges.is_empty() {
                            let located = edge_resolver.locate(clipped.geometry_id);
                            if located.vertex_count >= 2 {
                                let crossed = 'crossing: {
                                    for &candidate_edge_idx in &clipped.edge_indices {
                                        let (cv0, cv1) = located.edge(candidate_edge_idx);
                                        let mut crosser = S::EdgeCrosser::new(&cv0, &cv1);
                                        for &query_edge_idx in &entry.query_edges {
                                            let (qv0, qv1) = self
                                                .query_edges
                                                .get_edge((0, member), query_edge_idx);
                                            if crosser.crossing_sign_two(&qv0, &qv1) > 0 {
                                                break 'crossing true;
                                            }
                                        }
                                    }
                                    false
                                };
                                if crossed {
                                    seen.insert(gid);
                                    doc_ids.insert(doc_id);
                                }
                            }
                        }
                    }
                }
            }
        }

        doc_ids
    }
}

#[cfg(test)]
#[path = "tests/intersects_tests.rs"]
mod tests;
