//! Intersects query over the field's surface.
//!
//! Plane decides the relation over complete values with boundary-inclusive contact.
//! Sphere tests closed arcs where the two coverings meet. If the boundaries
//! do not meet, one vertex per connected member suffices for containment.
//! Test both directions since either polygon may enclose the other.

use std::collections::BinaryHeap;
use std::time::Duration;

use common::BitSet;

use super::cell_index_reader::CellIndexReader;
use super::clipped_shape::GeometryId;
use super::covering::{covering_contains_center, covering_split, CoveringCell};
use super::crossings::S2EdgeCrosser;
use super::distance_bounds::xyz;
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

// Sides of the first edge-free interior cell still touched by a
// descendant. The low two bits are the u sides and the next two the v sides.
const ALL_SIDES: u8 = 0b1111;

fn child_sides<S: Surface>(sides: u8, parent: &S2PaddedCell<S>, child: S2CellId) -> u8 {
    let (i, j) = parent.get_child_ij(i32::from(child.child_position()));
    sides & ((1 << i) | (4 << j))
}

/// Work done locating stored polygons that contain a query vertex.
#[derive(Clone, Debug, Default)]
pub struct ContainmentStats {
    pub elapsed: Duration,
    pub point_lookups: u64,
    pub empty_lookups: u64,
    pub stored_cells_opened: u64,
    pub candidates: CandidateStats,
    pub geometry_locates: u64,
    pub complete_member_contains_tests: u64,
    pub documents_added: u64,
}

/// Document checks on individual geometry listings.
#[derive(Clone, Debug, Default)]
pub struct CandidateStats {
    pub clipped_shape_refs: u64,
    pub seen_skips: u64,
    pub document_lookups: u64,
    pub filtered_skips: u64,
    pub settled_document_skips: u64,
}

pub(super) struct Matches<'a> {
    pub terms_filter: Option<&'a BitSet>,
    pub seen: BitSet,
    pub containment_tested: BitSet,
    pub doc_ids: BitSet,
}

impl<'a> Matches<'a> {
    pub fn new(geometry_count: u32, max_doc: u32, terms_filter: Option<&'a BitSet>) -> Self {
        Self {
            terms_filter,
            seen: BitSet::with_max_value(geometry_count),
            containment_tested: BitSet::with_max_value(geometry_count),
            doc_ids: BitSet::with_max_value(max_doc),
        }
    }

    // A failed spatial test does not settle a geometry. A later cell
    // may supply a different pair of edges.
    #[inline]
    pub fn candidate<S: Surface>(
        &mut self,
        id: GeometryId,
        resolver: &EdgeResolver<'_, S>,
        mut stats: Option<&mut CandidateStats>,
    ) -> Option<u32> {
        if let Some(stats) = &mut stats {
            stats.clipped_shape_refs += 1;
        }
        if self.seen.contains(id.1) {
            if let Some(stats) = stats {
                stats.seen_skips += 1;
            }
            return None;
        }
        if let Some(stats) = &mut stats {
            stats.document_lookups += 1;
        }
        let doc_id = resolver.doc_id_for(id);
        if self
            .terms_filter
            .is_some_and(|filter| !filter.contains(doc_id))
        {
            if let Some(stats) = stats {
                stats.filtered_skips += 1;
            }
        } else if self.doc_ids.contains(doc_id) {
            if let Some(stats) = stats {
                stats.settled_document_skips += 1;
            }
        } else {
            return Some(doc_id);
        }
        self.seen.insert(id.1);
        None
    }
}

/// Prepared intersects query, built once from a geometry and applied per segment.
pub struct Intersects<S: Surface> {
    plane: Option<PlaneQuery>,
    pub(super) query_index: ShapeIndex,
    pub(super) query_edges: QueryEdgeProvider<S>,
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

    pub(super) fn contains_point(&self, point: &S::Point) -> bool {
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

    // A polygon can contain a whole query member without meeting any
    // of its edges. Locate candidates by one vertex per member and test
    // their complete rings. A miss says nothing about the next member.
    pub(super) fn find_containers<'a, const RECORD: bool>(
        &self,
        reader: &'a CellIndexReader<'a>,
        edge_resolver: &mut EdgeResolver<'a, S>,
        matches: &mut Matches<'_>,
        first_only: bool,
        stats: &mut ContainmentStats,
    ) -> bool {
        for member in &self.query_edges.set.members {
            let Some(point) = member.vertices.first() else {
                continue;
            };
            if RECORD {
                stats.point_lookups += 1;
            }
            let Some(cell) = reader.find(S::cell_id_from_point(point)) else {
                if RECORD {
                    stats.empty_lookups += 1;
                }
                continue;
            };
            if RECORD {
                stats.stored_cells_opened += 1;
            }
            for shape in &cell.shapes {
                let Some(doc_id) = matches.candidate(
                    shape.geometry_id,
                    edge_resolver,
                    RECORD.then_some(&mut stats.candidates),
                ) else {
                    continue;
                };
                if RECORD {
                    stats.geometry_locates += 1;
                }
                let located = edge_resolver.locate(shape.geometry_id);
                if !located.closed {
                    continue;
                }
                if RECORD {
                    stats.complete_member_contains_tests += 1;
                }
                if located.contains_point(point) {
                    matches.seen.insert(shape.geometry_id.1);
                    matches.doc_ids.insert(doc_id);
                    if RECORD {
                        stats.documents_added += 1;
                    }
                    if first_only {
                        return true;
                    }
                }
            }
        }
        false
    }

    /// Search one segment for geometries that intersect the query.
    pub fn search<'a>(
        &self,
        reader: &'a CellIndexReader<'a>,
        terms_filter: Option<&BitSet>,
        edge_resolver: &mut EdgeResolver<'a, S>,
        max_doc: u32,
    ) -> BitSet {
        self.search_inner(reader, terms_filter, edge_resolver, max_doc, false)
    }

    pub(super) fn search_inner<'a>(
        &self,
        reader: &'a CellIndexReader<'a>,
        terms_filter: Option<&BitSet>,
        edge_resolver: &mut EdgeResolver<'a, S>,
        max_doc: u32,
        first_only: bool,
    ) -> BitSet {
        if let Some(plane) = &self.plane {
            return plane.search(
                reader,
                terms_filter,
                edge_resolver,
                max_doc,
                Predicate::Intersects,
                first_only,
            );
        }
        if reader.cell_count() == 0 || terms_filter.is_some_and(|filter| filter.len() == 0) {
            return BitSet::with_max_value(max_doc);
        }
        let mut matches = Matches::new(edge_resolver.geometry_count(0), max_doc, terms_filter);
        if self.find_containers::<false>(
            reader,
            edge_resolver,
            &mut matches,
            first_only,
            &mut ContainmentStats::default(),
        ) {
            return matches.doc_ids;
        }
        let mut heap = BinaryHeap::new();

        for query_cell in &self.query_index.cells {
            let cell_id = query_cell.cell_id;

            let (index_start, index_end) = reader.range_for_cell(cell_id, 0, reader.cell_count());

            if index_start == index_end {
                continue;
            }
            let first_index_level = reader.cell_id_at(index_start).level();

            // Each member needs its own crossing parity.
            for shape in &query_cell.shapes {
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
                    ALL_SIDES,
                ));
            }
        }

        while let Some((entry, member, sides)) = heap.pop() {
            let member_set = self.query_edges.get_edge_set((0, member));
            debug_assert!(!entry.contains_center || member_set.closed);
            // A listing has either an edge meeting the padded cell
            // within clipping error or a polygon containing its center.
            // Only a descendant clear of all four sides has a leaf
            // width to spare for padding and clipping error.
            let interior = entry.query_edges.is_empty() && entry.contains_center;
            if interior && sides == 0 && entry.first_index_level >= entry.pcell.level() {
                let mut admit = |doc_id| {
                    if terms_filter.is_none_or(|filter| filter.contains(doc_id)) {
                        matches.doc_ids.insert(doc_id);
                        return first_only;
                    }
                    false
                };
                if reader.has_doc_ids() {
                    let mut stop = false;
                    reader.visit_doc_ids(entry.index_start, entry.index_end, |doc_id| {
                        stop = admit(doc_id);
                        !stop
                    });
                    if stop {
                        return matches.doc_ids;
                    }
                } else {
                    for pos in entry.index_start..entry.index_end {
                        for shape in &reader.cell_at(pos).shapes {
                            let gid = shape.geometry_id.1;
                            if !matches.seen.contains(gid) {
                                matches.seen.insert(gid);
                                if admit(edge_resolver.doc_id_for(shape.geometry_id)) {
                                    return matches.doc_ids;
                                }
                            }
                        }
                    }
                }
            } else if entry.pcell.level() < entry.first_index_level {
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
                if member_set.closed && !interior {
                    let parent_center = entry.pcell.get_center();
                    covering_contains_center::<S>(
                        &parent_center,
                        &mut children,
                        &get_edge,
                        &|point| member_set.contains_point(point),
                    );
                }
                for child in children {
                    let sides = if interior {
                        child_sides(sides, &entry.pcell, child.pcell.id())
                    } else {
                        ALL_SIDES
                    };
                    heap.push((child, member, sides));
                }
            } else {
                for pos in entry.index_start..entry.index_end {
                    let cell = reader.cell_at(pos);
                    for clipped in &cell.shapes {
                        let gid = clipped.geometry_id.1;
                        let test_edges =
                            !clipped.edge_indices.is_empty() && !entry.query_edges.is_empty();
                        if !test_edges && matches.containment_tested.contains(gid) {
                            continue;
                        }
                        let Some(doc_id) =
                            matches.candidate(clipped.geometry_id, edge_resolver, None)
                        else {
                            continue;
                        };
                        let located = edge_resolver.locate(clipped.geometry_id);
                        if !matches.containment_tested.contains(gid) {
                            matches.containment_tested.insert(gid);
                            if self.contains_point(&located.vertex(0)) {
                                matches.seen.insert(gid);
                                matches.doc_ids.insert(doc_id);
                                if first_only {
                                    return matches.doc_ids;
                                }
                                continue;
                            }
                        }

                        if !test_edges {
                            continue;
                        }
                        for &index in &clipped.edge_indices {
                            let (a, b) = located.edge(index);
                            let edge = S2EdgeCrosser::new(&xyz(&a), &xyz(&b));
                            if entry.query_edges.iter().any(|&query_index| {
                                let (c, d) = self.query_edges.get_edge((0, member), query_index);
                                edge.intersects(&xyz(&c), &xyz(&d))
                            }) {
                                matches.seen.insert(gid);
                                matches.doc_ids.insert(doc_id);
                                if first_only {
                                    return matches.doc_ids;
                                }
                                break;
                            }
                        }
                    }
                }
            }
        }

        matches.doc_ids
    }
}

#[cfg(test)]
#[path = "tests/intersects_tests.rs"]
mod tests;
