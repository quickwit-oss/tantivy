//! Find indexed geometries within a distance of the query geometry.
//!
//! Flood searches the query interior and the boundary separately. Occupied
//! searches both in one walk over the stored cells.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet};
use std::time::{Duration, Instant};

use common::BitSet;

use super::cell_index_reader::CellIndexReader;
use super::clip_options::ClipOptions;
use super::clipper::Clipper;
use super::covering::{split_edges, CoveringCell};
use super::crossings::S2EdgeCrosser;
use super::distance_boundary::DistanceBoundary;
use super::distance_bounds::{discovery_distance, xyz, Bounds, EdgeBall};
use super::distance_tree::{Decision, QueryTree};
use super::edge_crosser::EdgeCrosser;
use super::edge_provider::EdgeProvider;
use super::edge_resolver::EdgeResolver;
use super::geometry_set::GeometrySet;
use super::plane::query::PlaneQuery;
use super::plane::Predicate;
use super::query_edge_provider::QueryEdgeProvider;
use super::region_coverer::CovererOptions;
use super::s1chord_angle::S1ChordAngle;
use super::s2cell_id::S2CellId;
use super::s2edge_distances::edge_pair_within;
use super::s2padded_cell::S2PaddedCell;
use super::shape_index::{ShapeCell, ShapeIndex};
use super::shape_index_region::index_contains_point;
use super::surface::Surface;

/// Work performed by one phase of a diagnostic Sphere search.
#[derive(Clone, Debug, Default)]
pub struct DistancePhaseStats {
    pub elapsed: Duration,
    /// In the occupied walk, count only leaves passed to visit_cell.
    pub stored_cells_opened: u64,
    pub clipped_shape_refs: u64,
    pub document_lookups: u64,
    pub seen_skips: u64,
    pub settled_document_skips: u64,
    pub filtered_skips: u64,
    /// Count pairs that reach the crossing or distance test.
    pub edge_pairs: u64,
    /// Count pairs rejected by disjoint edge balls.
    pub edge_bound_skips: u64,
    pub containment_edges: u64,
    pub point_lookups: u64,
    /// In the occupied walk, count the face lookups and the three cuts per split.
    pub range_lookups: u64,
    pub kd_nearest_calls: u64,
    pub kd_within_calls: u64,
    pub geometry_locates: u64,
    pub stored_edge_fetches: u64,
    pub query_contains_tests: u64,
    pub query_nodes: u64,
    pub query_nodes_rejected: u64,
    pub query_edge_bounds: u64,
    pub complete_member_contains_tests: u64,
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

/// Diagnostic phases of Sphere distance search, not an Intersects prepass.
#[derive(Clone, Debug, Default)]
pub struct DistanceStats {
    pub containment: DistancePhaseStats,
    pub covering: DistancePhaseStats,
    pub flood: DistancePhaseStats,
    pub occupied: DistancePhaseStats,
}

/// Traversal used to find stored geometries within the requested distance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DistanceWalk {
    Flood,
    Occupied,
}

/// A sweep cell in the flood fill priority queue.
struct SweepEntry {
    chord_to_nearest: f64,
    cell_id: S2CellId,
    search_threshold: f64,
}

impl PartialEq for SweepEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for SweepEntry {}

impl PartialOrd for SweepEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SweepEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .chord_to_nearest
            .total_cmp(&self.chord_to_nearest)
            .then_with(|| other.cell_id.cmp(&self.cell_id))
    }
}

struct Matches {
    seen: BitSet,
    containment_tested: BitSet,
    doc_ids: BitSet,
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

/// Prepared distance query, built once from query geometry and applied per segment.
pub struct Distance<S: Surface> {
    plane: Option<PlaneQuery>,
    query_index: ShapeIndex,
    query_edges: QueryEdgeProvider<S>,
    // Each edge has a member number and a vertex offset within that member. Ring gaps are skipped.
    edges: Vec<(u32, u32)>,
    edge_ids: Vec<Vec<u32>>,
    query_balls: Vec<EdgeBall>,
    boundary: Option<DistanceBoundary>,
    query_tree: Option<QueryTree>,
    max_distance: Option<S1ChordAngle>,
    first_only: bool,
}

impl<S: Surface> Distance<S> {
    /// Build the query from a smashed GeometrySet. Distance is in radians.
    /// Nonpositive values and NaN select the intersection path. Positive values are capped at PI.
    /// Panics if a positive distance is requested on the plane.
    pub fn new(set: GeometrySet<S>, max_distance: f64, options: CovererOptions) -> Self {
        Self::new_with_walk(set, max_distance, options, DistanceWalk::Flood)
    }

    /// Select the distance walk. The occupied walk can accept a whole
    /// range through the document id file.
    pub fn new_with_walk(
        set: GeometrySet<S>,
        max_distance: f64,
        _options: CovererOptions,
        walk: DistanceWalk,
    ) -> Self {
        if S::DIMENSIONS == 2 {
            assert!(
                !(max_distance > 0.0),
                "positive planar distance is not implemented"
            );
        }
        let plane = PlaneQuery::prepare(&set);
        let query_index = if plane.is_some() {
            ShapeIndex::default()
        } else {
            Clipper::new(ClipOptions::default()).build(std::slice::from_ref(&set))
        };
        let mut edges = Vec::new();
        let mut edge_ids = Vec::new();
        for (member_id, member) in set.members.iter().enumerate() {
            let mut ids = vec![u32::MAX; member.vertices.len()];
            for ring in member.ring_offsets.windows(2) {
                let start = ring[0];
                let end = ring[1];
                let edge_end = if end == start + 1 {
                    end
                } else {
                    end.saturating_sub(1)
                };
                for edge in start..edge_end {
                    ids[edge] = edges.len() as u32;
                    edges.push((member_id as u32, edge as u32));
                }
            }
            edge_ids.push(ids);
        }
        let query_edges = QueryEdgeProvider { set };
        let max_distance = (max_distance > 0.0)
            .then(|| S1ChordAngle::from_radians(max_distance.min(std::f64::consts::PI)));
        let mut boundary = None;
        let mut query_tree = None;
        let mut query_balls = Vec::new();
        if let Some(distance) = max_distance {
            assert_eq!(
                S::DIMENSIONS,
                3,
                "positive planar distance is not implemented"
            );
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
            match walk {
                DistanceWalk::Flood => {
                    boundary = Some(DistanceBoundary::build::<S>(distance, seeds, &get_edge));
                }
                DistanceWalk::Occupied => {
                    query_tree = Some(QueryTree::build::<S>(seeds, &get_edge));
                    let discovery = discovery_distance(distance);
                    query_balls = (0..edges.len())
                        .map(|id| {
                            let (a, b) = get_edge(id as u32);
                            EdgeBall::new(xyz(&a), xyz(&b)).expanded(discovery)
                        })
                        .collect();
                }
            }
        }
        Self {
            plane,
            query_index,
            query_edges,
            edges,
            edge_ids,
            query_balls,
            boundary,
            query_tree,
            max_distance,
            first_only: false,
        }
    }

    /// Build a distance query that stops after the first matching document.
    pub fn any_within(set: GeometrySet<S>, max_distance: f64, options: CovererOptions) -> Self {
        let mut query = Self::new(set, max_distance, options);
        query.first_only = true;
        query
    }

    fn edge(&self, id: u32) -> (S::Point, S::Point) {
        let (member, edge) = self.edges[id as usize];
        self.query_edges.get_edge((0, member), edge)
    }

    fn member_contains(&self, member: u32, point: &S::Point) -> bool {
        self.query_edges.set.members[member as usize].closed
            && index_contains_point::<S, _>(
                &self.query_index,
                &self.query_edges,
                (0, member),
                point,
            )
    }

    fn contains(&self, point: &S::Point) -> bool {
        (0..self.query_edges.set.members.len() as u32)
            .any(|member| self.member_contains(member, point))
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

    /// Uniform boundary level and seed count, when positive distance uses the flood.
    pub fn flood_cover(&self) -> Option<(i32, usize)> {
        self.boundary
            .as_ref()
            .map(|boundary| (boundary.level, boundary.cells.len()))
    }

    /// Number of cells in the adaptive Sphere query index, including interior cells.
    pub fn query_cell_count(&self) -> usize {
        self.query_index.cells.len()
    }

    pub fn query_tree_node_count(&self) -> Option<usize> {
        self.query_tree.as_ref().map(QueryTree::node_count)
    }

    /// Query boundary leaves by cell level, excluding edge-free interior cells.
    pub fn query_leaf_levels(&self) -> Option<&[u64; 31]> {
        self.query_tree.as_ref().map(|tree| &tree.leaf_levels)
    }

    fn search_inner<'a, const RECORD: bool>(
        &self,
        reader: &'a CellIndexReader<'a>,
        terms_filter: Option<&BitSet>,
        edge_resolver: &mut EdgeResolver<'a, S>,
        max_doc: u32,
        stats: &mut DistanceStats,
    ) -> BitSet {
        if let Some(plane) = &self.plane {
            return plane.search(
                reader,
                terms_filter,
                edge_resolver,
                max_doc,
                Predicate::Intersects,
                self.first_only,
            );
        }
        let geometry_count = edge_resolver.geometry_count(0);
        let mut matches = Matches {
            seen: BitSet::with_max_value(geometry_count),
            containment_tested: BitSet::with_max_value(geometry_count),
            doc_ids: BitSet::with_max_value(max_doc),
        };
        if reader.cell_count() == 0 || terms_filter.is_some_and(|filter| filter.len() == 0) {
            return matches.doc_ids;
        }

        let mut walk =
            |tree: &QueryTree, matches: &mut Matches, resolver: &mut EdgeResolver<'a, S>| {
                let started = RECORD.then(Instant::now);
                self.occupied_walk::<RECORD>(
                    tree,
                    reader,
                    terms_filter,
                    resolver,
                    matches,
                    &mut stats.occupied,
                );
                if let Some(started) = started {
                    stats.occupied.elapsed = started.elapsed();
                }
            };

        // A polygon query can accept interior ranges and settle large stored
        // polygons without reading their rings. Keep the original order for
        // first matches and queries that include points or lines.
        let walk_first = self.query_tree.as_ref().filter(|_| {
            !self.first_only
                && self
                    .query_edges
                    .set
                    .members
                    .iter()
                    .all(|member| member.closed)
        });
        if let Some(tree) = walk_first {
            walk(tree, &mut matches, edge_resolver);
        }
        let walked = walk_first.is_some();

        let started = RECORD.then(Instant::now);
        // A candidate containing a query component need not have an edge in the query region.
        for member in &self.query_edges.set.members {
            let Some(query_vertex) = member.vertices.first() else {
                continue;
            };
            if RECORD {
                stats.containment.point_lookups += 1;
            }
            if let Some(cell) = reader.find(S::cell_id_from_point(query_vertex)) {
                if RECORD {
                    stats.containment.stored_cells_opened += 1;
                }
                let center = S::cell_center(cell.cell_id);
                for shape in &cell.shapes {
                    if RECORD {
                        stats.containment.clipped_shape_refs += 1;
                    }
                    let gid = shape.geometry_id.1;
                    if matches.seen.contains(gid) {
                        if RECORD {
                            stats.containment.seen_skips += 1;
                        }
                        continue;
                    }
                    if RECORD {
                        stats.containment.document_lookups += 1;
                    }
                    let doc_id = edge_resolver.doc_id_for(shape.geometry_id);
                    if terms_filter.is_some_and(|filter| !filter.contains(doc_id)) {
                        if RECORD {
                            stats.containment.filtered_skips += 1;
                        }
                        matches.seen.insert(gid);
                        continue;
                    }
                    // Bulk matches set the document bit without marking individual members.
                    if walked && matches.doc_ids.contains(doc_id) {
                        if RECORD {
                            stats.containment.settled_document_skips += 1;
                        }
                        matches.seen.insert(gid);
                        continue;
                    }
                    if RECORD {
                        stats.containment.geometry_locates += 1;
                    }
                    let located = edge_resolver.locate(shape.geometry_id);
                    if !located.closed {
                        continue;
                    }
                    let inside = if self.query_tree.is_some() {
                        // Use complete stored rings rather than a clipped cell's interior state.
                        if RECORD {
                            stats.containment.complete_member_contains_tests += 1;
                        }
                        located.contains_point(query_vertex)
                    } else {
                        let mut inside = shape.contains_center;
                        let mut crosser = S::EdgeCrosser::new(&center, query_vertex);
                        for &edge in &shape.edge_indices {
                            if RECORD {
                                stats.containment.containment_edges += 1;
                                stats.containment.stored_edge_fetches += 1;
                            }
                            let (a, b) = located.edge(edge);
                            inside ^= crosser.edge_or_vertex_crossing_two(&a, &b);
                        }
                        inside
                    };
                    if inside {
                        matches.seen.insert(gid);
                        if RECORD && !matches.doc_ids.contains(located.doc_id) {
                            stats.containment.documents_added += 1;
                        }
                        matches.doc_ids.insert(located.doc_id);
                        if self.first_only {
                            if let Some(started) = started {
                                stats.containment.elapsed = started.elapsed();
                            }
                            return matches.doc_ids;
                        }
                    }
                }
            } else if RECORD {
                stats.containment.empty_lookups += 1;
            }
        }
        if let Some(started) = started {
            stats.containment.elapsed = started.elapsed();
        }
        if let Some(tree) = &self.query_tree {
            if !walked {
                walk(tree, &mut matches, edge_resolver);
            }
            return matches.doc_ids;
        }

        let started = RECORD.then(Instant::now);
        // Keep covering entries separate for each member. Counting crossings across members
        // together would exclude points inside two overlapping polygons.
        let mut heap = BinaryHeap::new();
        for cell in &self.query_index.cells {
            if RECORD {
                stats.covering.range_lookups += 1;
            }
            let (start, end) = reader.range_for_cell(cell.cell_id, 0, reader.cell_count());
            if start == end {
                if RECORD {
                    stats.covering.empty_lookups += 1;
                }
                continue;
            }
            for shape in &cell.shapes {
                let member = shape.geometry_id.1;
                heap.push((
                    CoveringCell {
                        pcell: S2PaddedCell::<S>::new(cell.cell_id, S::CELL_PADDING),
                        query_edges: shape
                            .edge_indices
                            .iter()
                            .map(|&edge| self.edge_ids[member as usize][edge as usize])
                            .collect(),
                        contains_center: shape.contains_center,
                        index_start: start,
                        index_end: end,
                        first_index_level: reader.cell_id_at(start).level(),
                    },
                    member,
                ));
            }
        }

        if RECORD {
            stats.covering.queue_high_water = heap.len();
        }
        while let Some((entry, member)) = heap.pop() {
            if RECORD {
                stats.covering.queue_pops += 1;
            }
            if !entry.query_edges.is_empty() && entry.pcell.level() < entry.first_index_level {
                let mut children =
                    split_edges(&entry.pcell, &entry.query_edges, &|id| self.edge(id));
                for pos in 0..4 {
                    let (i, j) = entry.pcell.get_child_ij(pos);
                    let pcell = S2PaddedCell::from_parent(&entry.pcell, i, j);
                    if RECORD {
                        stats.covering.range_lookups += 1;
                    }
                    let (start, end) =
                        reader.range_for_cell(pcell.id(), entry.index_start, entry.index_end);
                    if start == end {
                        if RECORD {
                            stats.covering.empty_lookups += 1;
                        }
                        continue;
                    }
                    let query_edges = std::mem::take(&mut children[i][j]);
                    // A child can be inside the polygon even when its parent's center is outside.
                    // Check the child's center before discarding a child without edges.
                    let contains_center = self.member_contains(member, &pcell.get_center());
                    if query_edges.is_empty() && !contains_center {
                        continue;
                    }
                    heap.push((
                        CoveringCell {
                            pcell,
                            query_edges,
                            contains_center,
                            index_start: start,
                            index_end: end,
                            first_index_level: reader.cell_id_at(start).level(),
                        },
                        member,
                    ));
                    if RECORD {
                        stats.covering.queue_high_water =
                            stats.covering.queue_high_water.max(heap.len());
                    }
                }
            } else {
                for pos in entry.index_start..entry.index_end {
                    if self.visit_cell::<RECORD>(
                        &reader.cell_at(pos),
                        &entry.query_edges,
                        terms_filter,
                        edge_resolver,
                        &mut matches,
                        &mut stats.covering,
                    ) {
                        if let Some(started) = started {
                            stats.covering.elapsed = started.elapsed();
                        }
                        return matches.doc_ids;
                    }
                }
            }
        }

        if let Some(started) = started {
            stats.covering.elapsed = started.elapsed();
        }
        if let Some(boundary) = &self.boundary {
            let started = RECORD.then(Instant::now);
            self.flood_fill::<RECORD>(
                boundary,
                reader,
                terms_filter,
                edge_resolver,
                &mut matches,
                &mut stats.flood,
            );
            if let Some(started) = started {
                stats.flood.elapsed = started.elapsed();
            }
        }
        matches.doc_ids
    }

    fn occupied_walk<'a, const RECORD: bool>(
        &self,
        tree: &QueryTree,
        reader: &'a CellIndexReader<'a>,
        terms_filter: Option<&BitSet>,
        edge_resolver: &mut EdgeResolver<'a, S>,
        matches: &mut Matches,
        stats: &mut DistancePhaseStats,
    ) {
        if tree.roots.nodes.is_empty() {
            return;
        }
        let bounds = Bounds::new(self.max_distance.unwrap());
        let has_polygons = self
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
            let (a, b) = self.edge(id);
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
                        settled = terms_filter.is_some_and(|filter| !filter.contains(doc_id))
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
                    // No query edge can reach the padded range. The center
                    // tells us which side of the boundary the range is on.
                    if RECORD && has_polygons {
                        stats.interior_tests += 1;
                    }
                    if !has_polygons || !self.contains(&S::cell_center(cell)) {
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
                    terms_filter,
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
                    stored,
                    &query_edges,
                    terms_filter,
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
        terms_filter: Option<&BitSet>,
        edge_resolver: &EdgeResolver<'a, S>,
        matches: &mut Matches,
        stats: &mut DistancePhaseStats,
    ) -> bool {
        // The sidecar names documents, not geometries. Leave the geometry
        // bits alone on both paths. A later visit checks the document bit
        // before locating the geometry.
        if !self.first_only && reader.has_doc_ids() {
            accept_doc_range::<RECORD>(reader, range, terms_filter, &mut matches.doc_ids, stats);
            return false;
        }
        let mut admit = |doc_id, stats: &mut DistancePhaseStats| {
            if terms_filter.is_some_and(|filter| !filter.contains(doc_id)) {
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
    /// A stored cell may extend beyond the flood cell, so overlap alone cannot establish a match.
    /// A failed check leaves the geometry eligible for later cells with different edge pairs.
    fn visit_cell<'a, const RECORD: bool>(
        &self,
        cell: &ShapeCell,
        query_edges: &[u32],
        terms_filter: Option<&BitSet>,
        edge_resolver: &mut EdgeResolver<'a, S>,
        matches: &mut Matches,
        stats: &mut DistancePhaseStats,
    ) -> bool {
        if RECORD {
            stats.stored_cells_opened += 1;
        }
        for clipped in &cell.shapes {
            if RECORD {
                stats.clipped_shape_refs += 1;
            }
            let gid = clipped.geometry_id.1;
            if matches.seen.contains(gid) {
                if RECORD {
                    stats.seen_skips += 1;
                }
                continue;
            }
            if RECORD {
                stats.document_lookups += 1;
            }
            let doc_id = edge_resolver.doc_id_for(clipped.geometry_id);
            if terms_filter.is_some_and(|filter| !filter.contains(doc_id)) {
                if RECORD {
                    stats.filtered_skips += 1;
                }
                matches.seen.insert(gid);
                continue;
            }
            if matches.doc_ids.contains(doc_id) {
                if RECORD {
                    stats.settled_document_skips += 1;
                }
                matches.seen.insert(gid);
                continue;
            }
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
                found = self.contains(&located.vertex(0));
            }
            if !found {
                'pairs: for &candidate_edge in &clipped.edge_indices {
                    if RECORD {
                        stats.stored_edge_fetches += 1;
                    }
                    let (a, b) = located.edge(candidate_edge);
                    let stored_ball =
                        (!self.query_balls.is_empty()).then(|| EdgeBall::new(xyz(&a), xyz(&b)));
                    let mut pair = self
                        .max_distance
                        .map(|limit| (S2EdgeCrosser::new(&xyz(&a), &xyz(&b)), limit));
                    for &query_edge in query_edges {
                        if let Some(ball) = &stored_ball {
                            if ball.disjoint(&self.query_balls[query_edge as usize]) {
                                if RECORD {
                                    stats.edge_bound_skips += 1;
                                }
                                continue;
                            }
                        }
                        if RECORD {
                            stats.edge_pairs += 1;
                        }
                        let (c, d) = self.edge(query_edge);
                        if let Some((edge, limit)) = &mut pair {
                            found = edge_pair_within(edge, &xyz(&c), &xyz(&d), *limit);
                        } else {
                            found = S::EdgeCrosser::new(&a, &b).crossing_sign_two(&c, &d) > 0;
                        }
                        if found {
                            break 'pairs;
                        }
                    }
                }
            }
            if found {
                matches.seen.insert(gid);
                if RECORD && !matches.doc_ids.contains(located.doc_id) {
                    stats.documents_added += 1;
                }
                matches.doc_ids.insert(located.doc_id);
                if self.first_only {
                    return true;
                }
            }
        }
        false
    }

    fn flood_fill<'a, const RECORD: bool>(
        &self,
        boundary: &DistanceBoundary,
        reader: &'a CellIndexReader<'a>,
        terms_filter: Option<&BitSet>,
        edge_resolver: &mut EdgeResolver<'a, S>,
        matches: &mut Matches,
        stats: &mut DistancePhaseStats,
    ) {
        let mut visited = HashSet::new();
        let mut heap = BinaryHeap::new();
        for &cell_id in &boundary.cells {
            visited.insert(cell_id);
            heap.push(SweepEntry {
                chord_to_nearest: 0.0,
                cell_id,
                search_threshold: boundary.search_threshold::<S>(cell_id),
            });
        }
        let mut query_edges = Vec::new();
        if RECORD {
            stats.queue_high_water = heap.len();
        }
        while let Some(sweep) = heap.pop() {
            if RECORD {
                stats.queue_pops += 1;
            }
            let center = xyz(&S::cell_center(sweep.cell_id));
            let threshold = sweep.search_threshold;
            if RECORD {
                stats.range_lookups += 1;
            }
            let (start, end) = reader.range_for_cell(sweep.cell_id, 0, reader.cell_count());
            if start != end {
                query_edges.clear();
                if RECORD {
                    stats.kd_within_calls += 1;
                }
                boundary
                    .tree
                    .search_within(&center, threshold, &mut |edges| {
                        query_edges.extend_from_slice(edges);
                        true
                    });
                query_edges.sort_unstable();
                query_edges.dedup();
                for pos in start..end {
                    if self.visit_cell::<RECORD>(
                        &reader.cell_at(pos),
                        &query_edges,
                        terms_filter,
                        edge_resolver,
                        matches,
                        stats,
                    ) {
                        return;
                    }
                }
            } else if RECORD {
                stats.empty_lookups += 1;
            }

            // A shortest arc from the query to a point within D stays within D along its length.
            // Every grid cell on that arc passes the distance bound, so the flood can reach it.
            // The four edge neighbors maintain connectivity across cube faces. Wrapped diagonals
            // may add extra cells at cube corners; visit_cell still checks their geometry.
            let (_, i, j, _) = sweep.cell_id.to_face_ij_orientation();
            let size = S2CellId::size_ij_for_level(boundary.level);
            for di in -1i32..=1 {
                for dj in -1i32..=1 {
                    if di == 0 && dj == 0 {
                        continue;
                    }
                    let neighbor = S2CellId::from_face_ij_wrap(
                        sweep.cell_id.face(),
                        i + di * size,
                        j + dj * size,
                    )
                    .parent(boundary.level);
                    if !visited.insert(neighbor) {
                        continue;
                    }
                    let center = xyz(&S::cell_center(neighbor));
                    if RECORD {
                        stats.kd_nearest_calls += 1;
                    }
                    if let Some((chord, _)) = boundary.tree.nearest(&center) {
                        let search_threshold = boundary.search_threshold::<S>(neighbor);
                        if chord <= search_threshold {
                            heap.push(SweepEntry {
                                chord_to_nearest: chord,
                                cell_id: neighbor,
                                search_threshold,
                            });
                            if RECORD {
                                stats.queue_high_water = stats.queue_high_water.max(heap.len());
                            }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "tests/distance_tests.rs"]
mod tests;
