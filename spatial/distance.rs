//! Find indexed geometries within a distance of the query geometry.
//!
//! At zero distance use Intersects. At positive distances search the
//! stored cell ranges for both the query interior and the points near
//! its boundary. A stored polygon may also enclose a query member.

use std::time::{Duration, Instant};

use common::BitSet;

use super::cell_index_reader::CellIndexReader;
use super::crossings::S2EdgeCrosser;
use super::distance_bounds::{discovery_distance, xyz, Bounds, EdgeBall};
use super::distance_tree::{Decision, QueryTree};
use super::edge_provider::EdgeProvider;
use super::edge_resolver::EdgeResolver;
use super::geometry_set::GeometrySet;
use super::intersects::{CandidateStats, ContainmentStats, Intersects, Matches};
use super::region_coverer::CovererOptions;
use super::s1chord_angle::S1ChordAngle;
use super::s2cell_id::S2CellId;
use super::s2edge_distances::edge_pair_within;
use super::shape_index::ShapeCell;
use super::surface::Surface;

/// Work performed while searching the stored cell ranges.
#[derive(Clone, Debug, Default)]
pub struct DistancePhaseStats {
    pub elapsed: Duration,
    /// Count only leaves passed to visit_cell.
    pub stored_cells_opened: u64,
    pub candidates: CandidateStats,
    /// Count pairs that reach the crossing or distance test.
    pub edge_pairs: u64,
    /// Count pairs rejected by disjoint edge balls.
    pub edge_bound_skips: u64,
    /// Count the face lookups and the three cuts per split.
    pub range_lookups: u64,
    pub geometry_locates: u64,
    pub stored_edge_fetches: u64,
    pub query_contains_tests: u64,
    pub query_nodes: u64,
    pub query_nodes_rejected: u64,
    pub query_edge_bounds: u64,
    pub hint_tests: u64,
    pub hint_accepts: u64,
    pub vertex_tests: u64,
    pub vertex_accepts: u64,
    pub edge_tests: u64,
    pub edge_accepts: u64,
    pub interior_tests: u64,
    /// Included in accepted_ranges, accepted_positions and bulk_documents_added.
    pub interior_accepts: u64,
    pub interior_positions: u64,
    pub interior_documents_added: u64,
    pub accepted_ranges: u64,
    pub accepted_range_levels: [u64; 31],
    pub accepted_leaves: u64,
    /// Directory positions covered, even if the search stops at the first match.
    pub accepted_positions: u64,
    pub bulk_sidecar_refs: u64,
    /// IDs read from distinct lists instead of the sidecar.
    pub bulk_list_refs: u64,
    /// Raw sidecar IDs covered by those lists.
    pub bulk_replaced_refs: u64,
    /// Cells decoded during bulk admission, excluding any read for the precheck.
    pub bulk_cells_decoded: u64,
    pub bulk_shape_refs: u64,
    pub bulk_seen_skips: u64,
    pub bulk_filtered_skips: u64,
    pub bulk_repeat_skips: u64,
    /// Included in documents_added.
    pub bulk_documents_added: u64,
    pub boundary_rejected_ranges: u64,
    pub rejected_positions: u64,
    pub range_splits: u64,
    /// Stored leaves checked before testing the spatial bound.
    pub leaf_prechecks: u64,
    /// Document references read by the precheck, not by bulk admission.
    pub precheck_sidecar_refs: u64,
    /// Probes stopped at the first eligible document not yet matched.
    pub precheck_short_circuits: u64,
    /// Leaves skipped because every listed document matched or was excluded.
    pub sidecar_settled_leaves: u64,
    /// Singletons decoded for the geometry precheck or the rim visit.
    pub leaf_decodes: u64,
    /// Leaves skipped without testing the bound because every geometry was seen.
    pub all_seen_leaves: u64,
    /// Stored leaves included in boundary_rejected_ranges.
    pub rejected_leaves: u64,
    pub occupied_leaf_levels: [u64; 31],
    pub rejected_range_levels: [u64; 31],
    pub documents_added: u64,
    pub queue_pops: u64,
    pub queue_high_water: usize,
    /// Count empty intervals, including an empty fourth child found without a lookup.
    pub empty_lookups: u64,
}

/// Diagnostic phases of Sphere distance search.
#[derive(Clone, Debug, Default)]
pub struct DistanceStats {
    /// Only a nonpositive or NaN distance calls Intersects directly.
    pub intersects_elapsed: Option<Duration>,
    pub containment: ContainmentStats,
    pub occupied: DistancePhaseStats,
}

// Keep the scan out of the tree walk so the loop can keep the slice and
// the bitset in registers. An accepted range needs no geometry lookups.
#[inline(never)]
fn accept_doc_ids<const RECORD: bool>(
    bytes: &[u8],
    terms_filter: Option<&BitSet>,
    doc_ids: &mut BitSet,
    stats: &mut DistancePhaseStats,
) {
    for chunk in bytes.chunks_exact(4) {
        let doc_id = u32::from_le_bytes(chunk.try_into().unwrap());
        if RECORD {
            stats.bulk_sidecar_refs += 1;
        }
        if terms_filter.is_some_and(|filter| !filter.contains(doc_id)) {
            if RECORD {
                stats.bulk_filtered_skips += 1;
            }
            continue;
        }
        if doc_ids.contains(doc_id) {
            if RECORD {
                stats.bulk_repeat_skips += 1;
            }
            continue;
        }
        doc_ids.insert(doc_id);
        if RECORD {
            stats.bulk_documents_added += 1;
            stats.documents_added += 1;
        }
    }
}

#[inline(never)]
fn accept_doc_range<const RECORD: bool>(
    reader: &CellIndexReader<'_>,
    range: std::ops::Range<u32>,
    terms_filter: Option<&BitSet>,
    doc_ids: &mut BitSet,
    stats: &mut DistancePhaseStats,
) {
    let slices = reader.doc_id_slices(range.start, range.end);
    if !slices.head.is_empty() {
        accept_doc_ids::<RECORD>(slices.head, terms_filter, doc_ids, stats);
    }
    if RECORD {
        stats.bulk_replaced_refs += slices.replaced as u64;
        stats.bulk_list_refs += slices.lists.len() as u64;
    }
    // Each ID occurs only once per block. Let insert report repeats
    // across blocks instead of testing the bit first.
    for &doc_id in slices.lists {
        if terms_filter.is_some_and(|filter| !filter.contains(doc_id)) {
            if RECORD {
                stats.bulk_filtered_skips += 1;
            }
            continue;
        }
        let added = doc_ids.insert(doc_id);
        if RECORD {
            if added {
                stats.bulk_documents_added += 1;
                stats.documents_added += 1;
            } else {
                stats.bulk_repeat_skips += 1;
            }
        }
    }
    if !slices.tail.is_empty() {
        accept_doc_ids::<RECORD>(slices.tail, terms_filter, doc_ids, stats);
    }
}

/// Return the smallest S2 cell containing this sorted range of persisted cells.
///
/// The first and last cells determine that ancestor because the cell directory is
/// ordered and non-nesting. If the range contains more than one cell, those two
/// cells must occupy different immediate children of the returned ancestor;
/// otherwise that child would be a smaller common ancestor. A split therefore
/// always produces smaller nonempty ranges. Recomputing the ancestor for each
/// child range also jumps over levels where all of its persisted cells follow the
/// same branch. The cell directory supplies the tree without stored child links.
fn range_cell(reader: &CellIndexReader<'_>, start: u32, end: u32) -> S2CellId {
    let first = reader.cell_id_at(start);
    if end - start == 1 {
        return first;
    }
    let level = first.common_ancestor_level(reader.cell_id_at(end - 1));
    assert!(level >= 0);
    first.parent(level as i32)
}

// The directory cells are disjoint descendants of cell. None can cross a
// child boundary, so the start of one child is the end of the preceding one.
fn child_ranges<const RECORD: bool>(
    reader: &CellIndexReader<'_>,
    cell: S2CellId,
    start: u32,
    end: u32,
    stats: &mut DistancePhaseStats,
) -> [(u32, u32); 4] {
    let mut cut = |pos, lo| {
        if RECORD {
            stats.range_lookups += 1;
        }
        reader.start_for_cell(cell.child(pos), lo, end)
    };
    let a = cut(1, start);
    let b = cut(2, a);
    let c = cut(3, b);
    [(start, a), (a, b), (b, c), (c, end)]
}

struct Band {
    distance: S1ChordAngle,
    tree: QueryTree,
    // Each edge has a member number and a vertex offset within that member.
    edges: Vec<(u32, u32)>,
    balls: Vec<EdgeBall>,
}

impl Band {
    fn new<S: Surface>(query: &Intersects<S>, distance: S1ChordAngle) -> Self {
        let query_edges = &query.query_edges;
        let query_index = &query.query_index;
        let mut edges = Vec::new();
        let mut edge_ids = Vec::new();
        for (member_id, member) in query_edges.set.members.iter().enumerate() {
            let mut ids = vec![u32::MAX; member.vertices.len()];
            for ring in member.ring_offsets.windows(2) {
                let start = ring[0];
                let end = ring[1];
                let edge_end = if end > start + 1 { end - 1 } else { end };
                for (offset, id) in ids[start..edge_end].iter_mut().enumerate() {
                    *id = edges.len() as u32;
                    edges.push((member_id as u32, (start + offset) as u32));
                }
            }
            edge_ids.push(ids);
        }
        let seeds: Vec<_> = query_index
            .cells
            .iter()
            .map(|cell| {
                let ids = cell
                    .shapes
                    .iter()
                    .flat_map(|shape| {
                        let member = shape.geometry_id.1 as usize;
                        let ids = &edge_ids[member];
                        shape
                            .edge_indices
                            .iter()
                            .map(move |&edge| ids[edge as usize])
                    })
                    .collect();
                (cell.cell_id, ids)
            })
            .collect();
        let get_edge = |id: u32| {
            let (member, edge) = edges[id as usize];
            query_edges.get_edge((0, member), edge)
        };
        let tree = QueryTree::build::<S>(seeds, &get_edge);
        let discovery = discovery_distance(distance);
        let balls = (0..edges.len())
            .map(|id| {
                let (a, b) = get_edge(id as u32);
                EdgeBall::new(xyz(&a), xyz(&b)).expanded(discovery)
            })
            .collect();
        Self {
            distance,
            tree,
            edges,
            balls,
        }
    }

    fn edge<S: Surface>(&self, query: &Intersects<S>, id: u32) -> (S::Point, S::Point) {
        let (member, edge) = self.edges[id as usize];
        query.query_edges.get_edge((0, member), edge)
    }
}

/// Prepared distance query, built once from query geometry and applied per segment.
pub struct Distance<S: Surface> {
    intersects: Intersects<S>,
    band: Option<Band>,
    first_only: bool,
}

impl<S: Surface> Distance<S> {
    /// Build the query from a smashed GeometrySet. Distance is in radians.
    /// Nonpositive values and NaN select the intersection path. Positive values are capped at PI.
    /// Panics if a positive distance is requested on the plane.
    pub fn new(set: GeometrySet<S>, max_distance: f64, options: CovererOptions) -> Self {
        if max_distance > 0.0 {
            assert_eq!(
                S::DIMENSIONS,
                3,
                "positive planar distance is not implemented"
            );
        }
        let intersects = Intersects::new(set, options);
        let band = (max_distance > 0.0).then(|| {
            let distance = S1ChordAngle::from_radians(max_distance.min(std::f64::consts::PI));
            Band::new(&intersects, distance)
        });
        Self {
            intersects,
            band,
            first_only: false,
        }
    }

    /// Build a distance query that stops after the first matching document.
    pub fn any_within(set: GeometrySet<S>, max_distance: f64, options: CovererOptions) -> Self {
        let mut query = Self::new(set, max_distance, options);
        query.first_only = true;
        query
    }

    /// Search one segment. Deleted geometry may still be present in the spatial files.
    /// Filter deleted documents here or from the full result. With any_within, terms_filter
    /// must exclude them before search can stop at its first match.
    pub fn search<'a>(
        &self,
        reader: &'a CellIndexReader<'a>,
        terms_filter: Option<&BitSet>,
        edge_resolver: &mut EdgeResolver<'a, S>,
        max_doc: u32,
    ) -> BitSet {
        self.search_inner::<false>(
            reader,
            terms_filter,
            edge_resolver,
            max_doc,
            &mut DistanceStats::default(),
        )
    }

    /// Run a diagnostic Sphere search. Counters and phase clocks are separate from normal search.
    /// Panics if the surface is not Sphere.
    pub fn search_with_stats<'a>(
        &self,
        reader: &'a CellIndexReader<'a>,
        terms_filter: Option<&BitSet>,
        edge_resolver: &mut EdgeResolver<'a, S>,
        max_doc: u32,
        stats: &mut DistanceStats,
    ) -> BitSet {
        assert_eq!(S::DIMENSIONS, 3, "distance diagnostics require Sphere");
        *stats = DistanceStats::default();
        self.search_inner::<true>(reader, terms_filter, edge_resolver, max_doc, stats)
    }

    /// Number of cells in the adaptive Sphere query index, including interior cells.
    pub fn query_cell_count(&self) -> usize {
        self.intersects.query_index.cells.len()
    }

    pub fn query_tree_node_count(&self) -> Option<usize> {
        self.band.as_ref().map(|band| band.tree.node_count())
    }

    /// Query boundary leaves by cell level, excluding edge-free interior cells.
    pub fn query_leaf_levels(&self) -> Option<&[u64; 31]> {
        self.band.as_ref().map(|band| &band.tree.leaf_levels)
    }

    fn search_inner<'a, const RECORD: bool>(
        &self,
        reader: &'a CellIndexReader<'a>,
        terms_filter: Option<&BitSet>,
        edge_resolver: &mut EdgeResolver<'a, S>,
        max_doc: u32,
        stats: &mut DistanceStats,
    ) -> BitSet {
        let Some(band) = &self.band else {
            let started = RECORD.then(Instant::now);
            let hits = self.intersects.search_inner(
                reader,
                terms_filter,
                edge_resolver,
                max_doc,
                self.first_only,
            );
            stats.intersects_elapsed = started.map(|start| start.elapsed());
            return hits;
        };
        if reader.cell_count() == 0 || terms_filter.is_some_and(|filter| filter.len() == 0) {
            return BitSet::with_max_value(max_doc);
        }
        let mut matches = Matches::new(edge_resolver.geometry_count(0), max_doc, terms_filter);
        let mut find_containers =
            |matches: &mut Matches<'_>, resolver: &mut EdgeResolver<'a, S>| {
                let started = RECORD.then(Instant::now);
                let stop = self.intersects.find_containers::<RECORD>(
                    reader,
                    resolver,
                    matches,
                    self.first_only,
                    &mut stats.containment,
                );
                if let Some(started) = started {
                    stats.containment.elapsed = started.elapsed();
                }
                stop
            };

        // A polygon query can settle large stored polygons by accepting
        // interior ranges before we have to read the complete rings.
        let walk_first = !self.first_only
            && self
                .intersects
                .query_edges
                .set
                .members
                .iter()
                .all(|member| member.closed);
        if !walk_first && find_containers(&mut matches, edge_resolver) {
            return matches.doc_ids;
        }
        let started = RECORD.then(Instant::now);
        self.occupied_walk::<RECORD>(
            band,
            reader,
            edge_resolver,
            &mut matches,
            &mut stats.occupied,
        );
        if let Some(started) = started {
            stats.occupied.elapsed = started.elapsed();
        }
        if walk_first {
            find_containers(&mut matches, edge_resolver);
        }
        matches.doc_ids
    }

    fn occupied_walk<'a, const RECORD: bool>(
        &self,
        band: &Band,
        reader: &'a CellIndexReader<'a>,
        edge_resolver: &mut EdgeResolver<'a, S>,
        matches: &mut Matches<'_>,
        stats: &mut DistancePhaseStats,
    ) {
        let tree = &band.tree;
        if tree.roots.nodes.is_empty() {
            return;
        }
        let bounds = Bounds::new(band.distance);
        let has_polygons = self
            .intersects
            .query_edges
            .set
            .members
            .iter()
            .any(|member| member.closed);
        let mut pending = Vec::new();
        for face in 0..6 {
            if RECORD {
                stats.range_lookups += 1;
            }
            let (start, end) =
                reader.range_for_cell(S2CellId::from_face(face), 0, reader.cell_count());
            if start < end {
                // Nearby edges can lie on another face, so every query root is a candidate.
                pending.push((
                    start,
                    end,
                    range_cell(reader, start, end),
                    tree.roots.clone(),
                ));
            } else if RECORD {
                stats.empty_lookups += 1;
            }
        }
        if RECORD {
            stats.queue_high_water = pending.len();
        }
        let get_edge = |id| {
            let (a, b) = band.edge(&self.intersects, id);
            (xyz(&a), xyz(&b))
        };
        let mut query_edges = Vec::new();
        while let Some((start, end, cell, query_nodes)) = pending.pop() {
            if RECORD {
                stats.queue_pops += 1;
            }
            let singleton = end - start == 1;
            let mut leaf = None;
            if singleton {
                if RECORD {
                    stats.leaf_prechecks += 1;
                }
                if !reader.has_doc_ids() {
                    let stored = reader.cell_at(start);
                    if RECORD {
                        stats.leaf_decodes += 1;
                    }
                    if stored
                        .shapes
                        .iter()
                        .all(|shape| matches.seen.contains(shape.geometry_id.1))
                    {
                        if RECORD {
                            stats.all_seen_leaves += 1;
                        }
                        continue;
                    }
                    leaf = Some(stored);
                } else {
                    // Bulk admission settles documents without marking their geometries.
                    let mut settled = true;
                    reader.visit_doc_ids(start, end, |doc_id| {
                        if RECORD {
                            stats.precheck_sidecar_refs += 1;
                        }
                        settled = matches
                            .terms_filter
                            .is_some_and(|filter| !filter.contains(doc_id))
                            || matches.doc_ids.contains(doc_id);
                        settled
                    });
                    if settled {
                        if RECORD {
                            stats.sidecar_settled_leaves += 1;
                        }
                        continue;
                    }
                    if RECORD {
                        stats.precheck_short_circuits += 1;
                    }
                }
            }
            let decision =
                tree.retain::<S, RECORD>(cell, singleton, query_nodes, bounds, &get_edge, stats);
            let Decision::Retain(retained) = decision else {
                let interior = matches!(decision, Decision::BeyondBoundary);
                if interior {
                    // No query edge can reach the padded range. Its center
                    // and every supported listing are on the same side.
                    if RECORD && has_polygons {
                        stats.interior_tests += 1;
                    }
                    if !has_polygons || !self.intersects.contains_point(&S::cell_center(cell)) {
                        if RECORD {
                            stats.boundary_rejected_ranges += 1;
                            stats.rejected_positions += u64::from(end - start);
                            stats.rejected_range_levels[cell.level() as usize] += 1;
                            stats.rejected_leaves += u64::from(singleton);
                        }
                        continue;
                    }
                }
                if RECORD {
                    stats.accepted_ranges += 1;
                    stats.accepted_range_levels[cell.level() as usize] += 1;
                    stats.accepted_positions += u64::from(end - start);
                    stats.accepted_leaves += u64::from(singleton);
                }
                let before = stats.bulk_documents_added;
                let stop = self.accept_range::<RECORD>(
                    reader,
                    start..end,
                    leaf.as_ref(),
                    edge_resolver,
                    matches,
                    stats,
                );
                if RECORD && interior {
                    stats.interior_accepts += 1;
                    stats.interior_positions += u64::from(end - start);
                    stats.interior_documents_added += stats.bulk_documents_added - before;
                }
                if stop {
                    return;
                }
                continue;
            };
            if singleton {
                let stored = leaf.get_or_insert_with(|| {
                    if RECORD {
                        stats.leaf_decodes += 1;
                    }
                    reader.cell_at(start)
                });
                if RECORD {
                    stats.occupied_leaf_levels[cell.level() as usize] += 1;
                }
                tree.edge_ids(&retained.nodes, &mut query_edges);
                if self.visit_cell::<RECORD>(
                    band,
                    stored,
                    &query_edges,
                    edge_resolver,
                    matches,
                    stats,
                ) {
                    return;
                }
            } else {
                if RECORD {
                    stats.range_splits += 1;
                }
                let ranges = child_ranges::<RECORD>(reader, cell, start, end, stats);
                for (pos, (child_start, child_end)) in ranges.into_iter().enumerate() {
                    if child_start < child_end {
                        assert!(child_end - child_start < end - start);
                        let child_cell = range_cell(reader, child_start, child_end);
                        assert!(cell.child(pos as i32).contains(child_cell));
                        pending.push((child_start, child_end, child_cell, retained.clone()));
                    } else if RECORD {
                        stats.empty_lookups += 1;
                    }
                }
                if RECORD {
                    stats.queue_high_water = stats.queue_high_water.max(pending.len());
                }
            }
        }
    }

    // Acceptance assumes each listed value has a point in the enlarged
    // range cap. An edge near the cell or a genuinely interior cell center
    // suffices. Merely listing every edge somewhere would not suffice.
    fn accept_range<'a, const RECORD: bool>(
        &self,
        reader: &'a CellIndexReader<'a>,
        range: std::ops::Range<u32>,
        leaf: Option<&ShapeCell>,
        edge_resolver: &EdgeResolver<'a, S>,
        matches: &mut Matches<'_>,
        stats: &mut DistancePhaseStats,
    ) -> bool {
        // The sidecar names documents, not geometries. Leave the geometry
        // bits alone on both paths. A later visit checks the document bit
        // before locating the geometry.
        if !self.first_only && reader.has_doc_ids() {
            accept_doc_range::<RECORD>(
                reader,
                range,
                matches.terms_filter,
                &mut matches.doc_ids,
                stats,
            );
            return false;
        }
        let mut admit = |doc_id, stats: &mut DistancePhaseStats| {
            if matches
                .terms_filter
                .is_some_and(|filter| !filter.contains(doc_id))
            {
                if RECORD {
                    stats.bulk_filtered_skips += 1;
                }
            } else if matches.doc_ids.contains(doc_id) {
                if RECORD {
                    stats.bulk_repeat_skips += 1;
                }
            } else {
                matches.doc_ids.insert(doc_id);
                if RECORD {
                    stats.bulk_documents_added += 1;
                    stats.documents_added += 1;
                }
                return self.first_only;
            }
            false
        };
        if reader.has_doc_ids() {
            let mut stop = false;
            reader.visit_doc_ids(range.start, range.end, |doc_id| {
                if RECORD {
                    stats.bulk_sidecar_refs += 1;
                }
                stop = admit(doc_id, stats);
                !stop
            });
            return stop;
        }
        for pos in range {
            let decoded;
            let cell = if let Some(cell) = leaf {
                cell
            } else {
                decoded = reader.cell_at(pos);
                if RECORD {
                    stats.bulk_cells_decoded += 1;
                }
                &decoded
            };
            for shape in &cell.shapes {
                debug_assert!(shape.contains_center || !shape.edge_indices.is_empty());
                if RECORD {
                    stats.bulk_shape_refs += 1;
                }
                if matches.seen.contains(shape.geometry_id.1) {
                    if RECORD {
                        stats.bulk_seen_skips += 1;
                    }
                    continue;
                }
                if admit(edge_resolver.doc_id_for(shape.geometry_id), stats) {
                    return true;
                }
            }
        }
        false
    }

    /// Check candidate geometries for containment or an edge pair within the requested distance.
    fn visit_cell<'a, const RECORD: bool>(
        &self,
        band: &Band,
        cell: &ShapeCell,
        query_edges: &[u32],
        edge_resolver: &mut EdgeResolver<'a, S>,
        matches: &mut Matches<'_>,
        stats: &mut DistancePhaseStats,
    ) -> bool {
        if RECORD {
            stats.stored_cells_opened += 1;
        }
        for clipped in &cell.shapes {
            let Some(doc_id) = matches.candidate(
                clipped.geometry_id,
                edge_resolver,
                RECORD.then_some(&mut stats.candidates),
            ) else {
                continue;
            };
            let gid = clipped.geometry_id.1;
            if RECORD {
                stats.geometry_locates += 1;
            }
            let located = edge_resolver.locate(clipped.geometry_id);
            if located.vertex_count == 0 {
                continue;
            }
            let mut found = false;
            if !matches.containment_tested.contains(gid) {
                // This uses the complete query index, not this cell's retained edge subset.
                matches.containment_tested.insert(gid);
                if RECORD {
                    stats.query_contains_tests += 1;
                }
                found = self.intersects.contains_point(&located.vertex(0));
            }
            if !found {
                'pairs: for &candidate_edge in &clipped.edge_indices {
                    if RECORD {
                        stats.stored_edge_fetches += 1;
                    }
                    let (a, b) = located.edge(candidate_edge);
                    let stored_ball = EdgeBall::new(xyz(&a), xyz(&b));
                    let edge = S2EdgeCrosser::new(&xyz(&a), &xyz(&b));
                    for &query_edge in query_edges {
                        if stored_ball.disjoint(&band.balls[query_edge as usize]) {
                            if RECORD {
                                stats.edge_bound_skips += 1;
                            }
                            continue;
                        }
                        if RECORD {
                            stats.edge_pairs += 1;
                        }
                        let (c, d) = band.edge(&self.intersects, query_edge);
                        found = edge_pair_within(&edge, &xyz(&c), &xyz(&d), band.distance);
                        if found {
                            break 'pairs;
                        }
                    }
                }
            }
            if found {
                matches.seen.insert(gid);
                if RECORD {
                    stats.documents_added += 1;
                }
                matches.doc_ids.insert(doc_id);
                if self.first_only {
                    return true;
                }
            }
        }
        false
    }
}

#[cfg(test)]
#[path = "tests/distance_tests.rs"]
mod tests;
