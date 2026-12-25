use std::collections::HashSet;

use common::CountingWriter;

use super::*;
use crate::spatial::cell_index_reader::{CellIndexSource, DocIdBlocks};
use crate::spatial::clipped_shape::ClippedShape;
use crate::spatial::crossings::S2EdgeCrosser;
use crate::spatial::edge_reader::EdgeReader;
use crate::spatial::field_writer::SurfaceFieldWriter;
use crate::spatial::geometry::{to_geometry_set, Geometry};
use crate::spatial::geometry_set::EdgeSet;
use crate::spatial::intersects::Intersects;
use crate::spatial::merge_field::{merge_field, MergeSource};
use crate::spatial::plane::Plane;
use crate::spatial::s2edge_distances::update_edge_pair_min_distance;
use crate::spatial::shape_index::{write_cell_footer, ShapeIndex};
use crate::spatial::sphere::Sphere;

const EARTH_RADIUS: f64 = 6_371_000.0;

#[test]
fn test_child_ranges() {
    for face in 0..6 {
        for level in 0..30 {
            let parent = S2CellId::from_face_pos_level(face, 0, level);
            for mask in 0u32..16 {
                if mask.count_ones() < 2 {
                    continue;
                }
                let mut index = ShapeIndex::new();
                for pos in 0..4 {
                    if mask & (1 << pos) == 0 {
                        continue;
                    }
                    let child = parent.child(pos);
                    if pos % 2 == 0 && !child.is_leaf() {
                        index.cells.push(ShapeCell::new(child.range_min()));
                        index.cells.push(ShapeCell::new(child.range_max()));
                    } else {
                        index.cells.push(ShapeCell::new(child));
                    }
                }
                let mut bytes = Vec::new();
                index.write(&mut CountingWriter::wrap(&mut bytes));
                let reader = CellIndexReader::open(&bytes).unwrap();
                let end = reader.cell_count();
                for start in 0..end - 1 {
                    let cell = range_cell(&reader, start, end);
                    let mut stats = DistancePhaseStats::default();
                    let ranges = child_ranges::<true>(&reader, cell, start, end, &mut stats);
                    assert_eq!(stats.range_lookups, 3);
                    for (pos, range) in ranges.into_iter().enumerate() {
                        let child = cell.child(pos as i32);
                        assert_eq!(range, reader.range_for_cell(child, start, end));
                    }
                }
            }
        }
    }
}

struct Fixture {
    cells: Vec<u8>,
    edges: Vec<u8>,
    doc_ids: Vec<u8>,
    max_doc: u32,
}

impl Fixture {
    fn new(geometries: &[Geometry<Plane>]) -> Self {
        Self::build(geometries, false)
    }

    fn build(geometries: &[Geometry<Plane>], merge: bool) -> Self {
        if merge {
            let middle = geometries.len() / 2;
            let inputs = [
                Self::new(&geometries[..middle]),
                Self::new(&geometries[middle..]),
            ];
            let mapping = [
                (0..middle as u32).map(Some).collect::<Vec<_>>(),
                (middle as u32..geometries.len() as u32)
                    .map(Some)
                    .collect::<Vec<_>>(),
            ];
            return Self::merge(inputs, mapping);
        }
        let mut writer = SurfaceFieldWriter::<Sphere>::new();
        for (doc, geometry) in geometries.iter().enumerate() {
            writer.add_set(to_geometry_set(&geometry.project::<Sphere>(), doc as u32));
        }
        Self::from_writer(writer, geometries.len() as u32)
    }

    fn from_writer(writer: SurfaceFieldWriter<Sphere>, max_doc: u32) -> Self {
        let mut cells = CountingWriter::wrap(Vec::new());
        let mut edges = CountingWriter::wrap(Vec::new());
        let mut docs = CountingWriter::wrap(Vec::new());
        writer
            .serialize(&mut cells, &mut edges, &mut docs, None)
            .unwrap();
        Self {
            cells: cells.finish(),
            edges: edges.finish(),
            doc_ids: docs.finish(),
            max_doc,
        }
    }

    fn merge(inputs: [Self; 2], mapping: [Vec<Option<u32>>; 2]) -> Self {
        let sources: Vec<_> = inputs
            .iter()
            .enumerate()
            .map(|(index, input)| MergeSource {
                cells_bytes: &input.cells,
                edges_bytes: &input.edges,
                segment_name: index.to_string(),
            })
            .collect();
        let mut cells = CountingWriter::wrap(Vec::new());
        let mut edges = CountingWriter::wrap(Vec::new());
        let mut docs = CountingWriter::wrap(Vec::new());
        let mut max_doc = 0;
        let alive = mapping.each_ref().map(|ids| {
            max_doc += ids.iter().flatten().count() as u32;
            if ids.iter().all(Option::is_some) {
                return None;
            }
            let mut live = BitSet::with_max_value(ids.len() as u32);
            for (doc, id) in ids.iter().enumerate() {
                if id.is_some() {
                    live.insert(doc as u32);
                }
            }
            Some(common::ReadOnlyBitSet::from(&live))
        });
        merge_field::<Sphere, _, _, _>(
            &sources, &alive, &mut cells, &mut edges, &mut docs, &mapping,
        )
        .unwrap();
        Self {
            cells: cells.finish(),
            edges: edges.finish(),
            doc_ids: docs.finish(),
            max_doc,
        }
    }

    fn check_interior_cells(&self) {
        let cells = CellIndexReader::open(&self.cells).unwrap();
        let edges = EdgeReader::<Sphere>::open(&self.edges).unwrap();
        let mut interiors = 0;
        for cell in cells.iter() {
            for shape in cell.shapes {
                if shape.edge_indices.is_empty() {
                    let entry = edges.locate_entry(shape.geometry_id.1);
                    assert!(shape.contains_center && entry.closed);
                    assert!(entry.contains_point(&Sphere::cell_center(cell.cell_id)));
                    interiors += 1;
                }
            }
        }
        assert!(interiors > 0);
    }

    fn reference_matches(&self, geometry: &Geometry<Plane>, meters: f64) -> Vec<u32> {
        let set = to_geometry_set(&geometry.project::<Sphere>(), 0);
        // Read complete geometries without consulting the cell index. This checks traversal
        // and document IDs. The distance calculation itself is shared with the query.
        let reader = EdgeReader::<Sphere>::open(&self.edges).unwrap();
        let mut actual = Vec::new();
        let mut pos = 0;
        while pos < reader.geometry_count() {
            let (head, candidate) = reader.read_geometry_set(pos);
            if full_distance(&set, &candidate) <= S1ChordAngle::from_radians(meters / EARTH_RADIUS)
            {
                actual.push(candidate.doc_id);
            }
            pos = head + candidate.members.len() as u32;
        }
        actual.sort_unstable();
        actual.dedup();
        actual
    }

    fn check_reference(&self, geometry: &Geometry<Plane>, meters: f64) {
        self.check(geometry, meters, &self.reference_matches(geometry, meters));
    }

    fn occupied_stats(
        &self,
        geometry: &Geometry<Plane>,
        meters: f64,
        filter: Option<&BitSet>,
    ) -> (BitSet, DistanceStats) {
        let reader = CellIndexReader::open(&self.cells).unwrap();
        let mut resolver =
            EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&self.edges).unwrap()]);
        let query = Distance::new(
            to_geometry_set(&geometry.project::<Sphere>(), 0),
            meters / EARTH_RADIUS,
            CovererOptions::default(),
        );
        let mut stats = DistanceStats::default();
        let hits =
            query.search_with_stats(&reader, filter, &mut resolver, self.max_doc, &mut stats);
        (hits, stats)
    }

    fn check_contact(&self, geometry: &Geometry<Plane>, expected: &[u32]) {
        let set = to_geometry_set(&geometry.project::<Sphere>(), 0);
        let intersects = Intersects::new(set.clone(), CovererOptions::default());
        let first = Distance::any_within(set.clone(), 0.0, CovererOptions::default());
        let zero = Distance::new(set, 0.0, CovererOptions::default());
        let mut filter = BitSet::with_max_value(self.max_doc);
        for doc in (0..self.max_doc).step_by(2) {
            filter.insert(doc);
        }
        for reader in [
            CellIndexReader::open(&self.cells).unwrap(),
            CellIndexReader::open_with_doc_ids(&self.cells, &self.doc_ids).unwrap(),
        ] {
            let mut resolver =
                EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&self.edges).unwrap()]);
            for terms in [None, Some(&filter)] {
                let hits = intersects.search(&reader, terms, &mut resolver, self.max_doc);
                let near = zero.search(&reader, terms, &mut resolver, self.max_doc);
                let any = first.search(&reader, terms, &mut resolver, self.max_doc);
                assert_eq!(any.len(), hits.len().min(1));
                for doc in 0..self.max_doc {
                    let want = expected.contains(&doc) && terms.is_none_or(|f| f.contains(doc));
                    assert_eq!(hits.contains(doc), want, "Intersects, document {doc}");
                    assert!(!any.contains(doc) || want);
                    assert_eq!(near.contains(doc), want, "Distance, document {doc}");
                }
            }
        }
    }

    fn check(&self, geometry: &Geometry<Plane>, meters: f64, expected: &[u32]) {
        let set = to_geometry_set(&geometry.project::<Sphere>(), 0);
        if meters > 0.0 {
            assert_eq!(
                self.reference_matches(geometry, meters),
                expected,
                "reference fixture at {meters}m"
            );
        }
        let mut query = Distance::new(set, meters / EARTH_RADIUS, CovererOptions::default());
        for reader in [
            CellIndexReader::open(&self.cells).unwrap(),
            CellIndexReader::open_with_doc_ids(&self.cells, &self.doc_ids).unwrap(),
        ] {
            let mut resolver =
                EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&self.edges).unwrap()]);
            let mut filter = BitSet::with_max_value(self.max_doc);
            for doc in 0..self.max_doc {
                filter.insert(doc);
            }
            for first_only in [false, true] {
                query.first_only = first_only;
                for terms_filter in [None, Some(&filter)] {
                    let hits = query.search(&reader, terms_filter, &mut resolver, self.max_doc);
                    let mut stats = DistanceStats::default();
                    let diagnostic = query.search_with_stats(
                        &reader,
                        terms_filter,
                        &mut resolver,
                        self.max_doc,
                        &mut stats,
                    );
                    assert_eq!(diagnostic.len(), hits.len());
                    for doc in 0..self.max_doc {
                        assert_eq!(diagnostic.contains(doc), hits.contains(doc));
                    }
                    assert_eq!(
                        stats.intersects_elapsed.is_some(),
                        meters <= 0.0 || meters.is_nan()
                    );
                    assert_eq!(
                        stats.containment.documents_added + stats.occupied.documents_added,
                        if meters > 0.0 { hits.len() as u64 } else { 0 },
                    );
                    let probe = &stats.containment;
                    assert_eq!(
                        probe.candidates.clipped_shape_refs,
                        probe.candidates.seen_skips + probe.candidates.document_lookups
                    );
                    assert_eq!(
                        probe.candidates.document_lookups,
                        probe.candidates.filtered_skips
                            + probe.candidates.settled_document_skips
                            + probe.geometry_locates
                    );
                    let occupied = &stats.occupied;
                    if reader.has_doc_ids() {
                        assert_eq!(occupied.all_seen_leaves, 0);
                        assert_eq!(occupied.leaf_decodes, occupied.stored_cells_opened);
                        assert_eq!(
                            occupied.leaf_prechecks,
                            occupied.sidecar_settled_leaves + occupied.precheck_short_circuits
                        );
                    } else {
                        assert_eq!(occupied.sidecar_settled_leaves, 0);
                        assert_eq!(occupied.leaf_decodes, occupied.leaf_prechecks);
                    }
                    if !first_only && occupied.queue_pops != 0 {
                        assert_eq!(
                            occupied.accepted_positions
                                + occupied.rejected_positions
                                + occupied.sidecar_settled_leaves
                                + occupied.all_seen_leaves
                                + occupied.stored_cells_opened,
                            u64::from(reader.cell_count())
                        );
                    }
                    assert!(occupied.interior_accepts <= occupied.interior_tests);
                    assert!(occupied.interior_positions <= occupied.accepted_positions);
                    assert!(occupied.interior_documents_added <= occupied.bulk_documents_added);
                    assert_eq!(
                        occupied.occupied_leaf_levels.iter().sum::<u64>(),
                        occupied.stored_cells_opened
                    );
                    assert_eq!(
                        occupied.rejected_range_levels.iter().sum::<u64>(),
                        occupied.boundary_rejected_ranges
                    );
                    assert_eq!(
                        occupied.accepted_range_levels.iter().sum::<u64>(),
                        occupied.accepted_ranges
                    );
                    assert_eq!(
                        occupied.hint_accepts
                            + occupied.vertex_accepts
                            + occupied.edge_accepts
                            + occupied.interior_accepts,
                        occupied.accepted_ranges
                    );
                    assert!(occupied.rejected_leaves <= occupied.boundary_rejected_ranges);
                    assert_eq!(
                        occupied.leaf_prechecks,
                        occupied.sidecar_settled_leaves
                            + occupied.all_seen_leaves
                            + occupied.rejected_leaves
                            + occupied.stored_cells_opened
                            + occupied.accepted_leaves
                    );
                    assert_eq!(
                        occupied.queue_pops,
                        occupied.range_splits
                            + occupied.sidecar_settled_leaves
                            + occupied.all_seen_leaves
                            + occupied.boundary_rejected_ranges
                            + occupied.stored_cells_opened
                            + occupied.accepted_ranges
                    );
                    if occupied.queue_pops != 0 {
                        assert_eq!(occupied.range_lookups, 6 + 3 * occupied.range_splits);
                    }
                    if !first_only && occupied.queue_pops != 0 {
                        assert_eq!(
                            occupied.queue_pops + occupied.empty_lookups,
                            6 + 4 * occupied.range_splits
                        );
                    }
                    assert_eq!(
                        stats.containment.point_lookups,
                        stats.containment.stored_cells_opened + stats.containment.empty_lookups
                    );
                    assert_eq!(
                        occupied.candidates.clipped_shape_refs,
                        occupied.candidates.seen_skips + occupied.candidates.document_lookups
                    );
                    assert_eq!(
                        hits.len(),
                        if first_only {
                            expected.len().min(1)
                        } else {
                            expected.len()
                        },
                        "distance {meters}, first_only {first_only}, sidecar {}",
                        reader.has_doc_ids()
                    );
                    for doc in 0..self.max_doc {
                        if hits.contains(doc) {
                            assert!(expected.contains(&doc), "unexpected doc {doc}");
                        }
                    }
                }
            }
            for &doc in expected {
                filter.remove(doc);
            }
            assert_eq!(
                query
                    .search(&reader, Some(&filter), &mut resolver, self.max_doc)
                    .len(),
                0
            );
        }
    }
}

fn member_edges(member: &EdgeSet<Sphere>) -> Vec<([f64; 3], [f64; 3])> {
    let mut edges = Vec::new();
    for ring in member.ring_offsets.windows(2) {
        let vertices = &member.vertices[ring[0]..ring[1]];
        if vertices.len() == 1 {
            edges.push((vertices[0], vertices[0]));
        }
        edges.extend(vertices.windows(2).map(|v| (v[0], v[1])));
    }
    edges
}

fn inside(point: &[f64; 3], member: &EdgeSet<Sphere>) -> bool {
    if !member.closed {
        return false;
    }
    let mut inside = member.contains_hilbert_start;
    let mut crosser = S2EdgeCrosser::new(&Sphere::hilbert_start(), point);
    for (a, b) in member_edges(member) {
        inside ^= crosser.edge_or_vertex_crossing_two(&a, &b);
    }
    inside
}

fn full_distance(a: &GeometrySet<Sphere>, b: &GeometrySet<Sphere>) -> S1ChordAngle {
    let mut distance = S1ChordAngle::infinity();
    for am in &a.members {
        for bm in &b.members {
            if am.vertices.iter().any(|v| inside(v, bm))
                || bm.vertices.iter().any(|v| inside(v, am))
            {
                return S1ChordAngle::zero();
            }
            for (a0, a1) in member_edges(am) {
                for (b0, b1) in member_edges(bm) {
                    update_edge_pair_min_distance(&a0, &a1, &b0, &b1, &mut distance);
                }
            }
        }
    }
    distance
}

fn square(x: f64, y: f64, radius: f64) -> Geometry<Plane> {
    Geometry::Polygon(vec![vec![
        [x - radius, y - radius],
        [x + radius, y - radius],
        [x + radius, y + radius],
        [x - radius, y + radius],
        [x - radius, y - radius],
    ]])
}

fn check_query_inside_candidate(query: &Geometry<Plane>, contained_member: usize) {
    // The candidate straddles the equator, keeping its edges in the face cell.
    // The cell center at (0, 0) lies outside both indexed polygons.
    let fixture = Fixture::new(&[square(10.0, 0.001, 0.01), square(30.0, -20.0, 0.01)]);
    let set = to_geometry_set(&query.project::<Sphere>(), 0);
    let vertex = &set.members[contained_member].vertices[0];
    let reader = CellIndexReader::open_with_doc_ids(&fixture.cells, &fixture.doc_ids).unwrap();
    let mut resolver = EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&fixture.edges).unwrap()]);
    let cell = reader.find(Sphere::cell_id_from_point(vertex)).unwrap();
    let shape = cell.find_shape((0, 0)).unwrap();
    let candidate = resolver.locate(shape.geometry_id);
    assert_eq!(candidate.doc_id, 0);
    assert!(candidate.closed);
    assert!(!shape.contains_center);
    assert!(!shape.edge_indices.is_empty());

    let center = Sphere::cell_center(cell.cell_id);
    let mut crosser = S2EdgeCrosser::new(&center, vertex);
    let crossings = shape
        .edge_indices
        .iter()
        .filter(|&&edge| {
            let (a, b) = candidate.edge(edge);
            crosser.edge_or_vertex_crossing_two(&a, &b)
        })
        .count();
    assert_eq!(crossings, 1, "the query vertex must be inside by parity");

    // Neither edge crossings nor an indexed vertex inside the query can supply the hit.
    for gid in 0..2 {
        let indexed = resolver.locate((0, gid)).to_edge_set();
        assert!(!inside(&center, &indexed));
        for (member_id, member) in set.members.iter().enumerate() {
            for vertex in &member.vertices {
                assert_eq!(
                    inside(vertex, &indexed),
                    gid == 0 && member_id == contained_member,
                    "query member {member_id}, indexed geometry {gid}"
                );
            }
            assert!(indexed
                .vertices
                .iter()
                .all(|vertex| !inside(vertex, member)));
            for (a, b) in member_edges(&indexed) {
                let mut crosser = S2EdgeCrosser::new(&a, &b);
                for (c, d) in member_edges(member) {
                    assert_eq!(crosser.crossing_sign_two(&c, &d), -1);
                }
            }
        }
    }

    let intersects = Intersects::new(set, CovererOptions::default());
    let hits = intersects.search(&reader, None, &mut resolver, fixture.max_doc);
    assert_eq!(hits.len(), 1);
    assert!(hits.contains(0));
    fixture.check(query, 0.0, &[0]);
    fixture.check(query, 2.0_f64.powi(-60) * EARTH_RADIUS, &[0]);
    fixture.check(query, 1.0, &[0]);
}

#[test]
fn test_query_inside_candidate_with_boundary_edges() {
    check_query_inside_candidate(&square(10.003, 0.004, 0.002), 0);
}

#[test]
fn test_later_query_member_inside_candidate_with_boundary_edges() {
    let Geometry::Polygon(outside) = square(-20.0, 25.0, 0.002) else {
        unreachable!()
    };
    let Geometry::Polygon(inside) = square(10.003, 0.004, 0.002) else {
        unreachable!()
    };
    // Member 0 is disjoint; only member 1 exercises the pre-scan.
    check_query_inside_candidate(&Geometry::MultiPolygon(vec![outside, inside]), 1);
}

#[test]
fn test_boundary_cell_points_and_holes() {
    let fixture = Fixture::new(&[
        Geometry::Point([0.0101, 0.0]),
        Geometry::Point([0.0099, 0.0]),
        Geometry::Point([0.0, 0.0]),
    ]);
    fixture.check(&square(0.0, 0.0, 0.01), 60.96, &[0, 1, 2]);
    let Geometry::Polygon(mut rings) = square(0.0, 0.0, 0.1) else {
        unreachable!()
    };
    let Geometry::Polygon(hole) = square(0.0, 0.0, 0.01) else {
        unreachable!()
    };
    rings.push(hole[0].iter().rev().copied().collect());
    fixture.check(&Geometry::Polygon(rings), 60.96, &[0, 1]);
}

#[test]
fn test_small_distance_preserves_holes_and_member_interiors() {
    let Geometry::Polygon(mut shell) = square(2.0, 2.0, 1.0) else {
        unreachable!()
    };
    let Geometry::Polygon(hole) = square(2.0, 2.0, 0.1) else {
        unreachable!()
    };
    shell.push(hole[0].iter().rev().copied().collect());
    let polygon = Geometry::Polygon(shell);
    let point = Geometry::Point([2.0, 2.0]);
    let inside = Geometry::Point([2.2, 2.0]);
    let meters = 2.0_f64.powi(-60) * EARTH_RADIUS;
    let stored = Fixture::new(std::slice::from_ref(&polygon));
    stored.check(&point, meters, &[]);
    stored.check(&inside, meters, &[0]);
    stored.check(&square(2.0, 2.0, 0.01), meters, &[]);

    let points = Fixture::new(&[point, inside]);
    points.check(&polygon, meters, &[1]);
    let overlap = Geometry::GeometryCollection(vec![polygon, square(2.25, 2.0, 0.1)]);
    points.check(&overlap, meters, &[1]);
}

#[test]
fn test_point_queries_and_zero_distance_convention() {
    let fixture = Fixture::new(&[Geometry::LineString(vec![[-0.01, 0.0], [0.01, 0.0]])]);
    fixture.check(&Geometry::Point([0.0, 0.0001]), 60.96, &[0]);
    for meters in [0.0, -1.0, f64::NAN] {
        fixture.check(&Geometry::Point([0.0, 0.0001]), meters, &[]);
        fixture.check(&Geometry::Point([0.0, 0.0]), meters, &[0]);
    }
    fixture.check(
        &Geometry::LineString(vec![[0.01, 0.0], [0.02, 0.01]]),
        0.0,
        &[0],
    );
    fixture.check(
        &Geometry::LineString(vec![[0.0, -0.01], [0.0, 0.01]]),
        0.0,
        &[0],
    );
}

#[test]
fn test_multipart_members_keep_edge_identity_and_union_interiors() {
    let fixture = Fixture::new(&[
        Geometry::LineString(vec![[-10.0, 0.0], [10.0, 2.0]]),
        Geometry::Point([1.0, 1.0]),
        Geometry::Point([-1.5, -1.5]),
    ]);
    let query = Geometry::MultiPolygon(vec![
        vec![vec![[-2.0, -2.0], [-1.0, -2.0], [-1.0, -1.0], [-2.0, -2.0]]],
        vec![vec![
            [0.5, 0.5],
            [1.5, 0.5],
            [1.5, 1.5],
            [0.5, 1.5],
            [0.5, 0.5],
        ]],
    ]);
    fixture.check(&query, 2000.0, &[0, 1, 2]);
    let fixture = Fixture::new(&[Geometry::Point([0.0, 0.0])]);
    fixture.check(
        &Geometry::GeometryCollection(vec![square(-0.01, 0.0, 0.03), square(0.01, 0.0, 0.03)]),
        61.0,
        &[0],
    );
    fixture.check(
        &Geometry::MultiPoint(vec![[10.0, 10.0], [0.0, 0.0001]]),
        61.0,
        &[0],
    );
}

#[test]
fn test_ancestor_cell_does_not_imply_a_match() {
    let lon = -100.123456;
    let lat = 29.123456;
    let fixture = Fixture::new(&[Geometry::LineString(vec![
        [lon, lat],
        [lon, lat + (20_000.0 / EARTH_RADIUS).to_degrees()],
    ])]);
    let reader = CellIndexReader::open(&fixture.cells).unwrap();
    assert_eq!(reader.cell_count(), 1);
    assert_eq!(reader.cell_id_at(0).level(), 8);
    fixture.check(
        &square(-100.096648471341865, 29.123725796481775, 15.0 / 111_195.0),
        61.0,
        &[],
    );
    fixture.check(
        &square(-99.939694714843384, 29.127287110041216, 15.0 / 111_195.0),
        2000.0,
        &[],
    );
    fixture.check(&square(lon + 0.0003, lat + 0.001, 0.0001), 61.0, &[0]);
}

#[test]
fn test_query_cells_cover_sparse_edges_across_faces() {
    let query = Distance::new(
        to_geometry_set(&square(44.99, 0.0, 0.02).project::<Sphere>(), 0),
        61.0 / EARTH_RADIUS,
        CovererOptions::default(),
    );
    let band = query.band.as_ref().unwrap();
    for &(member, edge) in &band.edges {
        let (a, b) = query.intersects.query_edges.get_edge((0, member), edge);
        for i in 0..=100 {
            let t = i as f64 / 100.0;
            let p = std::array::from_fn::<_, 3, _>(|axis| a[axis] * (1.0 - t) + b[axis] * t);
            let norm = p.iter().map(|v| v * v).sum::<f64>().sqrt();
            let p = p.map(|v| v / norm);
            let id = Sphere::cell_id_from_point(&p);
            let cell = query.intersects.query_index.find_cell(id).unwrap();
            assert!(cell
                .find_shape((0, member))
                .unwrap()
                .edge_indices
                .contains(&edge));
        }
    }
    let fixture = Fixture::new(&[Geometry::Point([45.0101, 0.0])]);
    fixture.check(&square(44.99, 0.0, 0.02), 61.0, &[0]);
}

#[test]
fn test_whole_sphere_radius_and_empty_query() {
    let fixture = Fixture::new(&[Geometry::Point([0.0, 0.0]), Geometry::Point([180.0, 0.0])]);
    fixture.check(&Geometry::Point([0.0, 0.0]), 8_000_000.0, &[0]);
    fixture.check(&Geometry::Point([0.0, 0.0]), f64::INFINITY, &[0, 1]);
    fixture.check(&Geometry::GeometryCollection(vec![]), 61.0, &[]);
}

#[test]
fn test_merged_mixed_levels_preserve_interior_and_sparse_boundary_hits() {
    let mut geometries = vec![
        Geometry::Point([0.0101, 0.0]),
        Geometry::Point([-0.0101, 0.0]),
        Geometry::Point([0.0, 0.0101]),
        Geometry::Point([0.0, -0.0101]),
        square(0.0, 0.0, 0.001),
        square(0.0, 0.0, 0.1),
        Geometry::LineString(vec![[-0.2, 0.1], [0.2, 0.12]]),
    ];
    for i in 0..80 {
        geometries.push(Geometry::Point([0.009 + i as f64 * 0.0000001, 0.009]));
    }
    let fixture = Fixture::build(&geometries, true);
    assert!(
        !fixture.doc_ids.is_empty(),
        "expected a doc-id sidecar after merging"
    );
    let cells = CellIndexReader::open(&fixture.cells).unwrap();
    let levels: HashSet<_> = cells.iter().map(|cell| cell.cell_id.level()).collect();
    assert!(levels.len() > 1, "expected cells at different levels");
    fixture.check_reference(&square(0.0, 0.0, 0.01), 61.0);
    fixture.check_reference(&Geometry::Point([0.0, 0.0]), 61.0);
}

#[test]
fn test_distance_across_faces_dateline_and_poles() {
    let wrap = |lon: f64| (lon + 180.0).rem_euclid(360.0) - 180.0;
    for [lon, lat] in [
        [45.0, 0.0],
        [135.0, 0.0],
        [179.9999, 0.0],
        [45.0, 35.264389682754654],
        [0.0, 89.98],
        [-45.0, -35.264389682754654],
    ] {
        let query = Geometry::LineString(vec![[wrap(lon - 0.03), lat], [wrap(lon + 0.03), lat]]);
        let geometries: Vec<_> = (-4..=4)
            .flat_map(|i| {
                (-4..=4).map(move |j| {
                    Geometry::Point([wrap(lon + i as f64 * 0.01), lat + j as f64 * 0.004])
                })
            })
            .collect();
        Fixture::new(&geometries).check_reference(&query, 1000.0);
    }
}

#[test]
fn test_middle_of_a_query_arc_on_a_face_without_either_endpoint() {
    let line = Geometry::LineString(vec![[-80.0, 0.0], [80.0, 0.0]]);
    let values = [
        Geometry::Point([0.0, 0.0]),
        Geometry::Point([0.0, 0.001]),
        Geometry::Point([0.0, 0.03]),
        Geometry::LineString(vec![[3.0, -2.0], [3.0, 2.0]]),
    ];
    for merged in [false, true] {
        let fixture = Fixture::build(&values, merged);
        fixture.check_contact(&line, &[0, 3]);
        fixture.check(&line, 2.0_f64.powi(-60) * EARTH_RADIUS, &[0, 3]);
        fixture.check(&line, 1000.0, &[0, 1, 3]);
    }
}

#[test]
fn test_occupied_walk_finds_long_stored_edges_across_faces() {
    let mut geometries = vec![Geometry::LineString(vec![[-85.0, 44.4], [-85.0, 45.4]])];
    for latitude in [44.83, 45.02] {
        for i in -20..=20 {
            for j in -8..=8 {
                geometries.push(Geometry::Point([
                    -85.0 + i as f64 * 0.0005,
                    latitude + j as f64 * 0.0005,
                ]));
            }
        }
    }
    let fixture = Fixture::new(&geometries);
    let cells = CellIndexReader::open(&fixture.cells).unwrap();
    let edges = EdgeReader::<Sphere>::open(&fixture.edges).unwrap();
    let mut faces = HashSet::new();
    let mut occurrences = 0;
    for cell in cells.iter() {
        for shape in &cell.shapes {
            if edges.doc_id_for(shape.geometry_id.1) == 0 && !shape.edge_indices.is_empty() {
                faces.insert(cell.cell_id.face());
                occurrences += 1;
            }
        }
    }
    assert!(occurrences > 4);
    assert_eq!(faces, HashSet::from([2, 4]));
    let mut resolver = EdgeResolver::new(vec![edges]);
    let mut filter = BitSet::with_max_value(fixture.max_doc);
    filter.insert(0);
    for latitude in [44.83, 45.02] {
        let point = Geometry::Point([-84.995, latitude]);
        fixture.check_reference(&point, 500.0);
        let query = Distance::new(
            to_geometry_set(&point.project::<Sphere>(), 0),
            500.0 / EARTH_RADIUS,
            CovererOptions::default(),
        );
        let mut stats = DistanceStats::default();
        let hits = query.search_with_stats(
            &cells,
            Some(&filter),
            &mut resolver,
            fixture.max_doc,
            &mut stats,
        );
        assert!(hits.contains(0));
        assert_eq!(stats.occupied.interior_tests, 0);
        assert_eq!(stats.occupied.documents_added, 1);
    }
}

#[test]
fn test_occupied_checks_unsettled_polygons_at_the_rim() {
    // The first polygon surrounds the query. Give the distant polygon
    // a false interior listing in the same cell, keeping its real edges.
    let fixture = Fixture::new(&[square(10.0, 0.0, 0.1), square(100.0, 0.0, 0.1)]);
    let polygon = square(10.0, 0.0, 0.001);
    assert_eq!(fixture.reference_matches(&polygon, 1.0), [0]);
    let mut index = ShapeIndex {
        cells: CellIndexReader::open(&fixture.cells)
            .unwrap()
            .iter()
            .collect(),
    };
    let cell = &mut index.cells[0];
    assert!(cell.find_shape((0, 0)).is_some());
    cell.add_shape(ClippedShape::new((0, 1), true));
    let mut cells = Vec::new();
    let mut docs = Vec::new();
    index.write_with_doc_ids(
        &mut CountingWriter::wrap(&mut cells),
        Some(&mut CountingWriter::wrap(&mut docs)),
        Some(&[0, 1]),
    );
    let reader = CellIndexReader::open_with_doc_ids(&cells, &docs).unwrap();
    let mut resolver = EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&fixture.edges).unwrap()]);
    let query = Distance::new(
        to_geometry_set(&polygon.project::<Sphere>(), 0),
        1.0 / EARTH_RADIUS,
        CovererOptions::default(),
    );
    let mut stats = DistanceStats::default();
    let hits = query.search_with_stats(&reader, None, &mut resolver, fixture.max_doc, &mut stats);
    assert!(hits.contains(0));
    assert!(!hits.contains(1));
    assert_eq!(stats.occupied.accepted_ranges, 0);
    assert_eq!(stats.occupied.stored_cells_opened, 1);
    assert_eq!(stats.occupied.query_contains_tests, 2);
    assert_eq!(stats.occupied.documents_added, 0);
    assert_eq!(stats.containment.complete_member_contains_tests, 2);
    assert_eq!(stats.containment.documents_added, 1);
}

#[test]
fn test_occupied_bulk_match_spares_the_stored_rings() {
    let fixture = Fixture::new(&[square(10.0, 0.0, 0.1)]);
    let reader = CellIndexReader::open_with_doc_ids(&fixture.cells, &fixture.doc_ids).unwrap();
    let mut resolver = EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&fixture.edges).unwrap()]);
    let polygon = square(10.0, 0.0, 0.001);
    let mut query = Distance::new(
        to_geometry_set(&polygon.project::<Sphere>(), 0),
        2.0,
        CovererOptions::default(),
    );
    for first in [false, true] {
        query.first_only = first;
        let mut stats = DistanceStats::default();
        let hits =
            query.search_with_stats(&reader, None, &mut resolver, fixture.max_doc, &mut stats);
        assert!(hits.contains(0));
        assert_eq!(stats.occupied.bulk_documents_added, u64::from(!first));
        assert_eq!(
            stats.containment.candidates.settled_document_skips,
            u64::from(!first)
        );
        assert_eq!(stats.containment.geometry_locates, u64::from(first));
        assert_eq!(
            stats.containment.complete_member_contains_tests,
            u64::from(first)
        );
    }
}

#[test]
fn test_occupied_skips_all_values_of_a_matched_document() {
    let mut writer = SurfaceFieldWriter::<Sphere>::new();
    let point = Geometry::<Plane>::Point([10.0, 0.0]);
    writer.add_set(to_geometry_set(&point.project::<Sphere>(), 0));
    for doc in 0..2 {
        writer.add_set(to_geometry_set(
            &square(10.0, 0.0, 0.1).project::<Sphere>(),
            doc,
        ));
    }
    let fixture = Fixture::from_writer(writer, 2);
    let reader = CellIndexReader::open_with_doc_ids(&fixture.cells, &fixture.doc_ids).unwrap();
    let mut resolver = EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&fixture.edges).unwrap()]);
    let mut filter = BitSet::with_max_value(2);
    filter.insert(0);
    let polygons =
        Geometry::GeometryCollection(vec![square(10.0, 0.0, 0.001), square(10.01, 0.0, 0.001)]);
    let query = Distance::new(
        to_geometry_set(&polygons.project::<Sphere>(), 0),
        2.0,
        CovererOptions::default(),
    );
    let mut stats = DistanceStats::default();
    let hits = query.search_with_stats(&reader, Some(&filter), &mut resolver, 2, &mut stats);
    assert!(hits.contains(0));
    assert!(!hits.contains(1));
    assert_eq!(stats.occupied.bulk_documents_added, 1);
    assert_eq!(stats.containment.candidates.filtered_skips, 1);
    assert_eq!(stats.containment.candidates.settled_document_skips, 2);
    assert_eq!(stats.containment.candidates.seen_skips, 3);
    assert_eq!(stats.containment.geometry_locates, 0);
}

#[test]
fn test_occupied_checks_containment_first_for_mixed_queries() {
    let fixture = Fixture::new(&[square(10.0, 0.0, 0.1)]);
    let mixed = Geometry::GeometryCollection(vec![
        square(10.0, 0.0, 0.001),
        Geometry::LineString(vec![[10.0, 0.0], [10.01, 0.0]]),
    ]);
    let (hits, stats) = fixture.occupied_stats(&mixed, 1.0, None);
    assert!(hits.contains(0));
    assert_eq!(stats.containment.documents_added, 1);
    assert_eq!(stats.containment.candidates.settled_document_skips, 0);
    assert_eq!(stats.occupied.all_seen_leaves, 1);
}

#[test]
fn test_occupied_skips_seen_leaf_before_query_descent() {
    let point = Geometry::<Plane>::Point([0.0, 0.0]);
    let fixture = Fixture::new(&[square(0.0, 0.0, 1.0), point.clone()]);
    let mut filter = BitSet::with_max_value(fixture.max_doc);
    filter.insert(0);
    let (hits, stats) = fixture.occupied_stats(&point, 61.0, Some(&filter));
    assert!(hits.contains(0));
    assert!(!hits.contains(1));
    assert_eq!(stats.containment.candidates.filtered_skips, 1);
    assert_eq!(stats.containment.documents_added, 1);
    assert!(stats.intersects_elapsed.is_none());
    assert_eq!(stats.occupied.leaf_prechecks, 1);
    assert_eq!(stats.occupied.all_seen_leaves, 1);
    assert_eq!(stats.occupied.query_nodes, 0);
    assert_eq!(stats.occupied.stored_cells_opened, 0);
    assert_eq!(stats.occupied.candidates.clipped_shape_refs, 0);
    assert_eq!(stats.occupied.boundary_rejected_ranges, 0);
}

#[test]
fn test_occupied_skips_line_matched_on_another_face() {
    // The line crosses faces 0 and 1 near a cube corner. The point is on face 2.
    let fixture = Fixture::new(&[Geometry::LineString(vec![[44.99, 35.263], [45.01, 35.263]])]);
    let point = Geometry::Point([45.0, 35.265]);
    let (hits, stats) = fixture.occupied_stats(&point, 500.0, None);
    assert!(hits.contains(0));
    assert!(stats.intersects_elapsed.is_none());
    assert_eq!(stats.occupied.documents_added, 1);
    assert_eq!(stats.occupied.leaf_prechecks, 2);
    assert_eq!(stats.occupied.stored_cells_opened, 1);
    assert_eq!(stats.occupied.all_seen_leaves, 1);
}

#[test]
fn test_occupied_prechecks_mixed_and_distant_leaves() {
    // The polygon contains the query on face 0. On face 1 it shares
    // a leaf with a point in range. The last point is on face 3.
    let fixture = Fixture::new(&[
        square(45.0, 0.0, 0.01),
        Geometry::Point([45.001, 0.0]),
        Geometry::Point([180.0, 0.0]),
    ]);
    let point = Geometry::<Plane>::Point([44.999, 0.0]);
    fixture.check(&point, 500.0, &[0, 1]);
    let (hits, stats) = fixture.occupied_stats(&point, 500.0, None);
    assert!(hits.contains(1));
    assert_eq!(stats.containment.documents_added, 1);
    assert!(stats.intersects_elapsed.is_none());
    let occupied = stats.occupied;
    assert_eq!(occupied.leaf_prechecks, 3);
    assert_eq!(occupied.all_seen_leaves, 1);
    assert_eq!(occupied.rejected_leaves, 1);
    assert_eq!(occupied.boundary_rejected_ranges, 1);
    assert_eq!(occupied.stored_cells_opened, 1);
    assert_eq!(occupied.candidates.clipped_shape_refs, 2);
    assert_eq!(occupied.candidates.seen_skips, 1);
    assert_eq!(occupied.documents_added, 1);
}

#[derive(Clone)]
struct BlockField {
    key: (u32, u32),
    cells: Vec<u8>,
    ids: Vec<u8>,
}

impl CellIndexSource for BlockField {
    type Id = (u32, u32);

    fn identity(&self) -> Self::Id {
        self.key
    }

    fn cells_bytes(&self) -> &[u8] {
        &self.cells
    }

    fn doc_ids_bytes(&self) -> &[u8] {
        &self.ids
    }
}

fn block_field() -> BlockField {
    let mut cells = vec![0; 24];
    write_cell_footer(&mut cells, 1, 0).unwrap();
    BlockField {
        key: (1, 2),
        cells,
        ids: vec![0; 4096],
    }
}

#[test]
fn test_doc_id_blocks_reopen_the_same_field() {
    let original = block_field();
    let mut reopened = original.clone();
    let blocks = DocIdBlocks::build(&original).unwrap();
    assert_ne!(original.ids.as_ptr(), reopened.ids.as_ptr());
    drop(original);
    assert!(blocks.open_reader(&reopened).unwrap().has_doc_ids());
    for other in [(2, 2), (1, 3)] {
        reopened.key = other;
        assert!(blocks.open_reader(&reopened).is_err());
    }
}

#[test]
fn test_doc_id_blocks_check_the_directory_and_sidecar() {
    let mut source = block_field();
    let blocks = DocIdBlocks::build(&source).unwrap();
    source.ids.truncate(4);
    assert!(blocks.open_reader(&source).is_err());
    assert_eq!(DocIdBlocks::build(&source).unwrap().num_bytes(), 4);
    source.ids.pop();
    assert!(DocIdBlocks::build(&source).is_err());
    source.ids.clear();
    assert!(DocIdBlocks::build(&source).is_err());

    let mut source = block_field();
    source.cells.truncate(24);
    write_cell_footer(&mut source.cells, 0, 24).unwrap();
    assert!(blocks.open_reader(&source).is_err());
    source.cells.resize(28, 0);
    write_cell_footer(&mut source.cells, 1, 4).unwrap();
    assert!(blocks.open_reader(&source).is_err());
}

#[test]
fn test_doc_id_blocks_stop_at_range_boundaries() {
    // Document 2 occurs in the head and the lists. Document 3 occurs in
    // the lists and the tail. A range ending inside a block cannot use it.
    let mut ids = vec![2u32; 2048];
    ids.extend((0..1024).map(|i| 2 + i % 2));
    ids.extend([3, 4]);
    let bytes: Vec<_> = ids.iter().flat_map(|id| id.to_le_bytes()).collect();
    let mut filter = BitSet::with_max_value(5);
    filter.insert(2);
    filter.insert(4);
    for (start, end, replaced, visits) in [
        (1024, 2048, 1024, 1),
        (1023, 2048, 1024, 1),
        (1025, 2048, 0, 0),
        (1024, 2047, 0, 0),
        (1024, 2049, 1024, 1),
        (1, 3074, 2048, 3),
        (2049, 3074, 0, 0),
    ] {
        // Bulk admission reads only the directory and sidecar.
        let mut directory = Vec::new();
        for (face, pos) in [0u64, start, end].into_iter().enumerate() {
            directory.extend(S2CellId::from_face(face as i32).0.to_le_bytes());
            directory.extend(0u64.to_le_bytes());
            directory.extend((pos * 4).to_le_bytes());
        }
        write_cell_footer(&mut directory, 3, 0).unwrap();
        let field = BlockField {
            key: (1, 2),
            cells: directory,
            ids: bytes.clone(),
        };
        let blocks = DocIdBlocks::build(&field).unwrap();
        let raw = CellIndexReader::open_with_doc_ids(&field.cells, &field.ids).unwrap();
        let indexed = blocks.open_reader(&field).unwrap();
        for eligible in [None, Some(&filter)] {
            let mut expected = BitSet::with_max_value(5);
            expected.insert(0);
            let mut actual = expected.clone();
            let mut stats = DistancePhaseStats::default();
            accept_doc_range::<false>(&raw, 1..2, eligible, &mut expected, &mut stats);
            accept_doc_range::<true>(&indexed, 1..2, eligible, &mut actual, &mut stats);
            assert_eq!(actual.len(), expected.len());
            assert_eq!(actual.tinyset(0), expected.tinyset(0));
            assert_eq!(stats.bulk_replaced_refs, replaced);
            assert_eq!(stats.bulk_sidecar_refs, end - start - replaced);
            assert_eq!(stats.bulk_list_refs, visits);
            assert_eq!(stats.bulk_documents_added, actual.len() as u64 - 1);
            assert_eq!(
                stats.bulk_list_refs + stats.bulk_sidecar_refs,
                stats.bulk_documents_added + stats.bulk_repeat_skips + stats.bulk_filtered_skips
            );
        }
    }
}

#[test]
fn test_doc_id_blocks_require_whole_id_alignment() {
    let mut directory = Vec::new();
    directory.extend(S2CellId::from_face(0).0.to_le_bytes());
    directory.extend(0u64.to_le_bytes());
    directory.extend(1u64.to_le_bytes());
    write_cell_footer(&mut directory, 1, 0).unwrap();
    let field = BlockField {
        key: (1, 2),
        cells: directory,
        ids: vec![0; 2 * 4096],
    };
    let blocks = DocIdBlocks::build(&field).unwrap();
    let reader = blocks.open_reader(&field).unwrap();
    let slices = reader.doc_id_slices(0, 1);
    assert_eq!(slices.head, &field.ids[1..]);
    assert!(slices.lists.is_empty());
}

#[test]
fn test_occupied_first_match_keeps_sidecar_order_with_blocks() {
    // Document 1 occurs first on disk, but not in the sorted list.
    let point = Geometry::<Plane>::Point([1.23, 2.34]);
    let value = Geometry::<Plane>::MultiPoint(vec![[1.23, 2.34]; 1024]);
    let mut writer = SurfaceFieldWriter::<Sphere>::new();
    writer.add_set(to_geometry_set(&point.project::<Sphere>(), 1));
    writer.add_set(to_geometry_set(&value.project::<Sphere>(), 0));
    let fixture = Fixture::from_writer(writer, 2);
    assert_eq!(&fixture.doc_ids[..4], &1u32.to_le_bytes());
    let field = BlockField {
        key: (1, 2),
        cells: fixture.cells,
        ids: fixture.doc_ids,
    };
    let blocks = DocIdBlocks::build(&field).unwrap();
    let reader = blocks.open_reader(&field).unwrap();
    let mut resolver = EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&fixture.edges).unwrap()]);
    let mut query = Distance::new(
        to_geometry_set(&point.project::<Sphere>(), 0),
        2.0,
        CovererOptions::default(),
    );
    for first in [false, true] {
        query.first_only = first;
        let mut stats = DistanceStats::default();
        let result =
            query.search_with_stats(&reader, None, &mut resolver, fixture.max_doc, &mut stats);
        assert_eq!(result.len(), if first { 1 } else { 2 });
        assert!(result.contains(1));
        assert_eq!(
            stats.occupied.bulk_replaced_refs,
            if first { 0 } else { 1024 }
        );
        assert_eq!(stats.occupied.bulk_sidecar_refs, 1);
    }
}

#[test]
fn test_occupied_admits_repeated_documents_through_the_last_cell() {
    // Face 1 is visited first. Document 1 repeats there and on face 0.
    let fixture = Fixture::new(&[
        Geometry::Point([0.0, 0.0]),
        Geometry::MultiPoint(vec![[1.0, 0.0], [90.0, 0.0], [91.0, 0.0]]),
        Geometry::Point([92.0, 0.0]),
    ]);
    let reader = CellIndexReader::open_with_doc_ids(&fixture.cells, &fixture.doc_ids).unwrap();
    assert_eq!(reader.cell_count(), 2);
    assert_eq!(reader.doc_id_slices(0, 2).head, fixture.doc_ids);
    assert_eq!(reader.doc_id_slices(1, 2).head, &fixture.doc_ids[8..]);
    assert!(reader.doc_id_slices(2, 2).head.is_empty());
    assert!(reader.doc_id_slices(2, 1).head.is_empty());
    let mut resolver = EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&fixture.edges).unwrap()]);
    let point = Geometry::<Plane>::Point([45.0, 0.0]);
    let mut query = Distance::new(
        to_geometry_set(&point.project::<Sphere>(), 0),
        2.0,
        CovererOptions::default(),
    );
    let mut live = BitSet::with_max_value(fixture.max_doc);
    live.insert(0);
    live.insert(2);
    for (first, filter, expected, refs, repeats, excluded) in [
        (false, None, vec![0, 1, 2], 5, 2, 0),
        (false, Some(&live), vec![0, 2], 5, 0, 3),
        (true, None, vec![1], 1, 0, 0),
        (true, Some(&live), vec![2], 3, 0, 2),
    ] {
        query.first_only = first;
        let mut stats = DistanceStats::default();
        let hits = query.search(&reader, filter, &mut resolver, fixture.max_doc);
        let diagnostic =
            query.search_with_stats(&reader, filter, &mut resolver, fixture.max_doc, &mut stats);
        for result in [hits, diagnostic] {
            assert_eq!(result.len(), expected.len());
            assert!(expected.iter().all(|&doc| result.contains(doc)));
        }
        let work = stats.occupied;
        assert_eq!(work.bulk_sidecar_refs, refs);
        assert_eq!(work.bulk_repeat_skips, repeats);
        assert_eq!(work.bulk_filtered_skips, excluded);
        assert_eq!(work.bulk_documents_added, expected.len() as u64);
    }
}

#[test]
fn test_occupied_prechecks_the_last_document_in_the_last_cell() {
    // Face 1 is visited first. Only its last point is eligible. The point
    // on face 0 is excluded without ever meeting the query vertex.
    let points = [
        Geometry::Point([0.0, 0.0]),
        Geometry::Point([90.0, 0.001]),
        Geometry::Point([90.0, 0.0]),
    ];
    for merged in [false, true] {
        let fixture = Fixture::build(&points, merged);
        let reader = CellIndexReader::open_with_doc_ids(&fixture.cells, &fixture.doc_ids).unwrap();
        let mut resolver =
            EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&fixture.edges).unwrap()]);
        assert_eq!(reader.cell_count(), 2);
        let mut docs = Vec::new();
        reader.visit_doc_ids(1, 2, |id| {
            docs.push(id);
            true
        });
        assert_eq!(docs, [1, 2]);
        let mut live = BitSet::with_max_value(fixture.max_doc);
        live.insert(2);
        let mut query = Distance::new(
            to_geometry_set(&points[2].project::<Sphere>(), 0),
            200.0 / EARTH_RADIUS,
            CovererOptions::default(),
        );
        let mut stats = DistanceStats::default();
        let hits =
            query.search_with_stats(&reader, None, &mut resolver, fixture.max_doc, &mut stats);
        assert_eq!(hits.len(), 2);
        assert_eq!(stats.occupied.rejected_leaves, 1);
        assert_eq!(stats.occupied.leaf_decodes, 1);
        for first in [false, true] {
            query.first_only = first;
            let mut stats = DistanceStats::default();
            let hits = query.search_with_stats(
                &reader,
                Some(&live),
                &mut resolver,
                fixture.max_doc,
                &mut stats,
            );
            assert_eq!(hits.len(), 1);
            assert!(hits.contains(2));
            let work = stats.occupied;
            assert_eq!(work.leaf_prechecks, if first { 1 } else { 2 });
            assert_eq!(work.precheck_sidecar_refs, if first { 2 } else { 3 });
            assert_eq!(work.precheck_short_circuits, 1);
            assert_eq!(work.sidecar_settled_leaves, u64::from(!first));
            assert_eq!(work.leaf_decodes, 1);
            assert_eq!(work.stored_cells_opened, 1);
        }
    }
}

#[test]
fn test_occupied_bulk_match_skips_another_value_of_the_document() {
    // Two groups on the same face force a split. The first group visited
    // settles the document without marking any of its members seen.
    let mut writer = SurfaceFieldWriter::<Sphere>::new();
    for point in [[-10.0, -10.0], [10.0, 10.0]] {
        let value = Geometry::<Plane>::MultiPoint(vec![point; 8]);
        writer.add_set(to_geometry_set(&value.project::<Sphere>(), 0));
    }
    let fixture = Fixture::from_writer(writer, 1);
    let reader = CellIndexReader::open_with_doc_ids(&fixture.cells, &fixture.doc_ids).unwrap();
    assert_eq!(reader.cell_count(), 2);
    let mut resolver = EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&fixture.edges).unwrap()]);
    let point = Geometry::<Plane>::Point([10.0, 10.0]);
    let query = Distance::new(
        to_geometry_set(&point.project::<Sphere>(), 0),
        1.1,
        CovererOptions::default(),
    );
    let mut stats = DistanceStats::default();
    let hits = query.search_with_stats(&reader, None, &mut resolver, fixture.max_doc, &mut stats);
    assert!(hits.contains(0));
    assert_eq!(stats.containment.documents_added, 0);
    let work = stats.occupied;
    assert_eq!(work.leaf_prechecks, 2);
    assert_eq!(work.accepted_leaves, 1);
    assert_eq!(work.bulk_documents_added, 1);
    assert_eq!(work.bulk_sidecar_refs, 8);
    assert_eq!(work.precheck_sidecar_refs, 9);
    assert_eq!(work.precheck_short_circuits, 1);
    assert_eq!(work.sidecar_settled_leaves, 1);
    assert_eq!(work.leaf_decodes, 0);
    assert_eq!(work.stored_cells_opened, 0);
}

#[test]
fn test_distance_rim_and_leaf_scale_queries() {
    for meters in [0.000001, 61.0, 2000.0] {
        let degrees = (meters / EARTH_RADIUS).to_degrees();
        let fixture = Fixture::new(&[
            Geometry::Point([degrees * 0.99999999, 0.0]),
            Geometry::Point([degrees * 1.00000001, 0.0]),
            Geometry::Point([-degrees * 0.99999999, 0.0]),
        ]);
        fixture.check(&Geometry::Point([0.0, 0.0]), meters, &[0, 2]);
    }
}

#[test]
fn test_edge_pair_within() {
    use crate::spatial::math::normalize;

    let x = [1.0, 0.0, 0.0];
    let y = [0.0, 1.0, 0.0];
    let z = [0.0, 0.0, 1.0];
    let tiny = 2.0f64.powi(-60);
    let near = [1.0, tiny, 0.0];
    let far = [-1.0, 2.0f64.powi(-48), 0.0];
    let high = normalize(&[1.0, 1.0, 1.0]);
    let low = normalize(&[1.0, 1.0, -1.0]);
    let p = [1.0 + f64::EPSILON, 0.0, 0.0];
    let q = [-1.0 - f64::EPSILON, 0.0, 0.0];
    let edges = [
        (p, p),
        (q, q),
        (x, x),
        (near, near),
        (far, far),
        (x, near),
        (x, far),
        (x, y),
        (high, low),
        (low, z),
        (y, z),
        (z, z),
    ];
    for (a, b) in edges {
        let edge = S2EdgeCrosser::new(&a, &b);
        for (c, d) in edges {
            let mut distance = S1ChordAngle::infinity();
            update_edge_pair_min_distance(&a, &b, &c, &d, &mut distance);
            for limit in [distance.predecessor(), distance, distance.successor()] {
                assert_eq!(edge_pair_within(&edge, &c, &d, limit), distance <= limit);
                if !limit.is_special() && distance <= limit {
                    let query = EdgeBall::new(c, d).expanded(discovery_distance(limit));
                    assert!(!EdgeBall::new(a, b).disjoint(&query));
                }
            }
        }
    }
}

#[test]
fn test_occupied_skips_distant_edges_in_the_same_query_leaf() {
    let fixture = Fixture::new(&[Geometry::Point([0.0, 0.0])]);
    let points = Geometry::MultiPoint(vec![[1.0, 0.0], [0.001, 0.0]]);
    let (hits, stats) = fixture.occupied_stats(&points, 200.0, None);
    assert!(hits.contains(0));
    let work = stats.occupied;
    assert_eq!(work.stored_edge_fetches, 1);
    assert_eq!(work.edge_pairs + work.edge_bound_skips, 2);
    assert_eq!(work.edge_bound_skips, 1);
}

#[test]
fn test_computed_distance_threshold_is_inclusive() {
    for meters in [61.0, 2000.0] {
        let candidate = Geometry::Point([(meters / EARTH_RADIUS).to_degrees(), 0.0]);
        let fixture = Fixture::new(&[candidate.clone()]);
        let set = to_geometry_set(&Geometry::<Plane>::Point([0.0, 0.0]).project::<Sphere>(), 0);
        let distance = full_distance(&set, &to_geometry_set(&candidate.project::<Sphere>(), 0));
        let mut query = Distance::new(set, meters / EARTH_RADIUS, CovererOptions::default());
        for reader in [
            CellIndexReader::open(&fixture.cells).unwrap(),
            CellIndexReader::open_with_doc_ids(&fixture.cells, &fixture.doc_ids).unwrap(),
        ] {
            let mut resolver =
                EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&fixture.edges).unwrap()]);
            // Set the chord threshold directly so conversion to radians and back cannot change it.
            // The boundary search still includes its rounding allowance around this distance.
            for (limit, expected) in [
                (
                    S1ChordAngle::from_length2(distance.length2().next_down()),
                    0,
                ),
                (distance, 1),
                (S1ChordAngle::from_length2(distance.length2().next_up()), 1),
            ] {
                query.band.as_mut().unwrap().distance = limit;
                for first_only in [false, true] {
                    query.first_only = first_only;
                    assert_eq!(
                        query
                            .search(&reader, None, &mut resolver, fixture.max_doc)
                            .len(),
                        expected
                    );
                }
            }
        }
    }
}

#[test]
fn test_long_fiber_parcel_grid_matches_full_geometry() {
    let lon = -100.123456;
    let lat = 29.123456;
    let fixture = Fixture::new(&[Geometry::LineString(vec![
        [lon, lat],
        [lon, lat + (20_000.0 / EARTH_RADIUS).to_degrees()],
    ])]);
    // Test nearby parcels and distant parcels against a line stored in one large index cell.
    for row in 0..10 {
        for column in 0..10 {
            let query = square(
                lon + column as f64 * 0.001,
                lat + row as f64 * 0.01,
                0.00015,
            );
            fixture.check_reference(&query, 61.0);
            fixture.check_reference(&query, 2000.0);
        }
    }
}

#[test]
fn test_occupied_accepts_the_middle_of_a_long_line() {
    // The line stays on face 0. Its endpoints are both over 100 km from
    // the points on face 1. Only the middle of the line is close enough.
    let line = Geometry::<Plane>::LineString(vec![[44.99, -1.0], [44.99, 1.0]]);
    let mut values: Vec<_> = (0..32)
        .map(|i| {
            let lon = 45.001 + i as f64 * 0.0001;
            Geometry::MultiPoint(vec![[lon, 0.01], [lon, 0.011]])
        })
        .collect();
    values.push(Geometry::Point([180.0, 0.0]));
    for merged in [false, true] {
        let fixture = Fixture::build(&values, merged);
        assert_eq!(
            fixture.reference_matches(&line, 10000.0),
            (0..32).collect::<Vec<_>>()
        );
        let mut query = Distance::new(
            to_geometry_set(&line.project::<Sphere>(), 0),
            10000.0 / EARTH_RADIUS,
            CovererOptions::default(),
        );
        let first = u32::from_le_bytes(fixture.doc_ids[..4].try_into().unwrap());
        assert!(first < 32);
        let mut selective = BitSet::with_max_value(fixture.max_doc);
        selective.insert((first + 1) % 32);
        let mut distant = BitSet::with_max_value(fixture.max_doc);
        distant.insert(32);
        for first_only in [false, true] {
            query.first_only = first_only;
            for (filter, count) in [
                (None, if first_only { 1 } else { 32 }),
                (Some(&selective), 1),
                (Some(&distant), 0),
            ] {
                let mut results = Vec::new();
                for sidecar in [false, true] {
                    let docs: &[u8] = if sidecar { &fixture.doc_ids } else { &[] };
                    let reader = CellIndexReader::open_with_doc_ids(&fixture.cells, docs).unwrap();
                    let mut resolver = EdgeResolver::new(vec![EdgeReader::<Sphere>::open(
                        &fixture.edges,
                    )
                    .unwrap()]);
                    let mut stats = DistanceStats::default();
                    let hits = query.search_with_stats(
                        &reader,
                        filter,
                        &mut resolver,
                        fixture.max_doc,
                        &mut stats,
                    );
                    let actual: Vec<_> = (0..fixture.max_doc)
                        .filter(|&doc| hits.contains(doc))
                        .collect();
                    assert_eq!(actual.len(), count);
                    assert!(actual
                        .iter()
                        .all(|&doc| doc < 32 && filter.is_none_or(|set| set.contains(doc))));
                    let work = stats.occupied;
                    assert_eq!(work.interior_tests, 0);
                    assert!(work.edge_accepts > 0);
                    assert_eq!(work.bulk_documents_added, count as u64);
                    assert_eq!(
                        work.bulk_sidecar_refs + work.bulk_shape_refs,
                        work.bulk_documents_added
                            + work.bulk_repeat_skips
                            + work.bulk_filtered_skips
                            + work.bulk_seen_skips
                    );
                    if sidecar {
                        assert_eq!(work.bulk_cells_decoded + work.bulk_shape_refs, 0);
                    } else if !first_only {
                        assert_eq!(
                            work.bulk_cells_decoded,
                            work.accepted_positions - work.accepted_leaves
                        );
                        assert!(work.bulk_cells_decoded > 0);
                    }
                    if !first_only && filter.is_none() {
                        assert_eq!(work.bulk_repeat_skips, 32);
                    }
                    results.push((
                        actual,
                        work.queue_pops,
                        work.accepted_ranges,
                        work.bulk_sidecar_refs + work.bulk_shape_refs,
                    ));
                }
                assert_eq!(results[0], results[1]);
            }
        }
    }
}

#[test]
fn test_occupied_rim_at_the_computed_distance_across_faces() {
    let point = Geometry::<Plane>::Point([44.9999, 0.0]);
    let candidate = Geometry::Point([45.0001, 0.0]);
    let fixture = Fixture::new(&[candidate.clone()]);
    let set = to_geometry_set(&point.project::<Sphere>(), 0);
    let distance = full_distance(&set, &to_geometry_set(&candidate.project::<Sphere>(), 0));
    let mut query = Distance::new(set, distance.to_radians(), CovererOptions::default());
    let reader = CellIndexReader::open_with_doc_ids(&fixture.cells, &fixture.doc_ids).unwrap();
    let mut resolver = EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&fixture.edges).unwrap()]);
    for (limit, expected) in [
        (distance.predecessor(), 0),
        (distance, 1),
        (distance.successor(), 1),
    ] {
        query.band.as_mut().unwrap().distance = limit;
        let mut stats = DistanceStats::default();
        let hits =
            query.search_with_stats(&reader, None, &mut resolver, fixture.max_doc, &mut stats);
        assert_eq!(hits.len(), expected);
        assert_eq!(stats.occupied.accepted_ranges, 0);
        assert_eq!(stats.occupied.edge_pairs, 1);
        assert_eq!(stats.occupied.edge_bound_skips, 0);
    }
}

#[test]
fn test_occupied_interior_cells_near_a_face_boundary() {
    let Geometry::Polygon(mut rings) = square(45.0, 0.0, 0.12) else {
        unreachable!()
    };
    let Geometry::Polygon(hole) = square(45.0, 0.0, 0.02) else {
        unreachable!()
    };
    rings.push(hole[0].iter().rev().copied().collect());
    let mut values = vec![Geometry::Polygon(rings)];
    for i in 0..80 {
        values.push(Geometry::Point([45.005 + i as f64 * 0.0001, 0.06]));
    }
    for merged in [false, true] {
        let fixture = Fixture::build(&values, merged);
        fixture.check_interior_cells();
        let mut filter = BitSet::with_max_value(fixture.max_doc);
        filter.insert(0);
        let (hits, stats) = fixture.occupied_stats(&square(45.0, 0.0, 2.0), 1.0, Some(&filter));
        assert!(hits.contains(0));
        assert_eq!(stats.containment.documents_added, 0);
        assert_eq!(stats.occupied.interior_documents_added, 1);
        fixture.check(&Geometry::Point([44.999, 0.0]), 500.0, &[]);
        fixture.check_reference(&Geometry::Point([44.999, 0.06]), 2000.0);
    }
}

#[test]
fn test_occupied_inside_ranges_respect_holes_filters_and_deletes() {
    let Geometry::Polygon(mut rings) = square(10.0, 10.0, 1.0) else {
        unreachable!()
    };
    let Geometry::Polygon(hole) = square(10.0, 10.0, 0.1) else {
        unreachable!()
    };
    rings.push(hole[0].iter().rev().copied().collect());
    let shape =
        Geometry::GeometryCollection(vec![Geometry::Polygon(rings), square(10.0, 10.0, 0.025)]);
    let mut query = Distance::new(
        to_geometry_set(&shape.project::<Sphere>(), 0),
        1.0 / EARTH_RADIUS,
        CovererOptions::default(),
    );
    // The groups lie in the hole, the shell and an island in the hole.
    let mut values = Vec::new();
    for (x, y) in [(10.0, 10.06), (10.0, 10.5), (10.0, 10.0)] {
        for i in 0..24 {
            values.push(Geometry::Point([x + i as f64 * 0.0001, y]));
        }
    }
    let fresh = Fixture::new(&values);
    let merged = Fixture::merge(
        [Fixture::new(&values[..48]), Fixture::new(&values[48..])],
        [
            (0..47).map(Some).chain([None]).collect(),
            (47..71).map(Some).collect(),
        ],
    );
    for fixture in [&fresh, &merged] {
        let expected: Vec<_> = (24..fixture.max_doc).collect();
        assert_eq!(fixture.reference_matches(&shape, 1.0), expected);
        let mut hole_only = BitSet::with_max_value(fixture.max_doc);
        hole_only.insert(0);
        let mut live = BitSet::with_max_value(fixture.max_doc);
        live.insert(0);
        live.insert(fixture.max_doc - 1);
        {
            let reader =
                CellIndexReader::open_with_doc_ids(&fixture.cells, &fixture.doc_ids).unwrap();
            let mut resolver =
                EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&fixture.edges).unwrap()]);
            for first in [false, true] {
                query.first_only = first;
                for (filter, count) in [
                    (None, if first { 1 } else { expected.len() }),
                    (Some(&live), 1),
                    (Some(&hole_only), 0),
                ] {
                    let mut stats = DistanceStats::default();
                    let hits = query.search_with_stats(
                        &reader,
                        filter,
                        &mut resolver,
                        fixture.max_doc,
                        &mut stats,
                    );
                    assert_eq!(hits.len(), count);
                    for doc in 0..fixture.max_doc {
                        if hits.contains(doc) {
                            assert!(expected.contains(&doc));
                            assert!(filter.is_none_or(|f| f.contains(doc)));
                        }
                    }
                    assert_eq!(stats.containment.documents_added, 0);
                    assert!(stats.intersects_elapsed.is_none());
                    assert_eq!(stats.occupied.interior_documents_added, count as u64);
                    assert_eq!(stats.occupied.edge_pairs, 0);
                    assert_eq!(stats.occupied.edge_bound_skips, 0);
                    if count == 0 {
                        assert!(stats.occupied.bulk_filtered_skips > 0);
                    }
                }
            }
        }
    }
}

#[test]
fn test_exact_contact_precedes_the_distance_threshold() {
    use crate::spatial::s2edge_distances::is_edge_pair_distance_less;

    // The computed distance to the projection on the short arc can
    // round up to 2^-53 radians. Both arcs lie on the equator.
    let point = Geometry::Point([73.0, 0.0]);
    let short = Geometry::LineString(vec![[72.0, 0.0], [74.0, 0.0]]);
    let p = Sphere::project(73.0, 0.0);
    let a = Sphere::project(72.0, 0.0);
    let b = Sphere::project(74.0, 0.0);
    let zero = S1ChordAngle::zero();
    assert!(!is_edge_pair_distance_less(&p, &p, &a, &b, zero));
    assert!(is_edge_pair_distance_less(&p, &p, &a, &b, zero.successor()));
    let values = [
        short.clone(),
        Geometry::LineString(vec![[71.0, 0.0], [75.0, 0.0]]),
        point.clone(),
        Geometry::Point([73.0, 1e-10]),
    ];
    for merged in [false, true] {
        let fixture = Fixture::build(&values, merged);
        fixture.check_contact(&point, &[0, 1, 2]);
        fixture.check_contact(&short, &[0, 1, 2]);
        let meters = 2.0_f64.powi(-60) * EARTH_RADIUS;
        fixture.check(&point, meters, &[0, 1, 2]);
        let (hits, _) = fixture.occupied_stats(&short, meters, None);
        assert_eq!(hits.len(), 3);
        assert!(hits.contains(0) && hits.contains(1) && hits.contains(2));

        // Squaring the latitude difference underflows, but the
        // represented directions are distinct.
        fixture.check_contact(&Geometry::Point([73.0, 1e-170]), &[]);
    }
}

#[test]
fn test_occupied_tiny_distance_across_a_padded_divider() {
    // The point lies just outside the diagonal. The other points force
    // a split and the first point can be listed on both sides of it.
    let point = Geometry::Point([-2.1917166307861003e-13; 2]);
    let mut points = vec![point.clone()];
    points.extend((1..=11).map(|x| Geometry::Point([x as f64, 4.0])));
    let mut ring = vec![[-31.0, 26.0], [31.0, -26.000000000000576]];
    ring.extend((9..=31).rev().step_by(2).map(|x| [x as f64, 26.0]));
    ring.push(ring[0]);
    let polygon = Geometry::Polygon(vec![ring.clone()]);
    ring[1][1] = -26.0000000000007;
    let nearer = Geometry::Polygon(vec![ring]);
    Fixture::new(std::slice::from_ref(&polygon)).check_contact(&point, &[]);
    Fixture::new(&points[..1]).check_contact(&polygon, &[]);
    for merged in [false, true] {
        let fixture = Fixture::build(&points, merged);
        fixture.check_contact(&polygon, &(1..fixture.max_doc).collect::<Vec<_>>());
        fixture.check_contact(&nearer, &(0..fixture.max_doc).collect::<Vec<_>>());
    }
    let distance = full_distance(
        &to_geometry_set(&polygon.project::<Sphere>(), 0),
        &to_geometry_set(&point.project::<Sphere>(), 0),
    );
    for (power, expected) in [(-60, false), (-48, true)] {
        let limit = 2.0_f64.powi(power);
        assert_eq!(distance <= S1ChordAngle::from_radians(limit), expected);
        let query = Distance::new(
            to_geometry_set(&polygon.project::<Sphere>(), 0),
            limit,
            CovererOptions::default(),
        );
        for fixture in [
            Fixture::new(&points[..1]),
            Fixture::new(&points),
            Fixture::build(&points, true),
        ] {
            {
                let reader =
                    CellIndexReader::open_with_doc_ids(&fixture.cells, &fixture.doc_ids).unwrap();
                let mut resolver =
                    EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&fixture.edges).unwrap()]);
                let mut stats = DistanceStats::default();
                let hits = query.search_with_stats(
                    &reader,
                    None,
                    &mut resolver,
                    fixture.max_doc,
                    &mut stats,
                );
                assert_eq!(hits.contains(0), expected);
                assert_eq!(
                    hits.len(),
                    fixture.max_doc as usize - usize::from(!expected)
                );
                assert!(stats.occupied.edge_pairs > 0);
            }
        }
    }
}

#[test]
fn test_occupied_interior_across_three_faces() {
    let latitude = 35.264389682754654;
    let mut values = vec![square(45.0, latitude, 0.1)];
    for (x, y) in [
        (44.98, latitude - 0.02),
        (45.02, latitude - 0.02),
        (45.0, latitude + 0.02),
    ] {
        for i in 0..32 {
            values.push(Geometry::Point([x + 0.0001 * i as f64, y]));
        }
    }
    let shape = square(45.0, latitude, 1.0);
    for merged in [false, true] {
        let fixture = Fixture::build(&values, merged);
        fixture.check_interior_cells();
        let mut faces = [false; 6];
        for cell in CellIndexReader::open(&fixture.cells).unwrap().iter() {
            faces[cell.cell_id.face() as usize] = true;
        }
        assert_eq!(faces, [true, true, true, false, false, false]);
        fixture.check_contact(&shape, &(0..fixture.max_doc).collect::<Vec<_>>());
        fixture.check_reference(&shape, 10000.0);
        let (hits, stats) = fixture.occupied_stats(&shape, 10000.0, None);
        assert_eq!(hits.len(), values.len());
        assert!(stats.occupied.interior_documents_added > 0);

        let first = Distance::any_within(
            to_geometry_set(&shape.project::<Sphere>(), 0),
            10000.0 / EARTH_RADIUS,
            CovererOptions::default(),
        );
        let cells = CellIndexReader::open(&fixture.cells).unwrap();
        let mut resolver =
            EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&fixture.edges).unwrap()]);
        let mut live = BitSet::with_max_value(fixture.max_doc);
        live.insert(1);
        let found = first.search(&cells, Some(&live), &mut resolver, fixture.max_doc);
        assert_eq!(found.len(), 1);
        assert!(found.contains(1));
    }
}

#[test]
fn test_occupied_first_live_document_in_an_interior_face() {
    // The polygon's boundary is clear of face 0, even at its corners.
    let polygon = square(0.0, 0.0, 60.0);
    let mut values = Vec::new();
    for x in [-10.0, 10.0] {
        for i in 0..24 {
            values.push(Geometry::Point([x + 0.001 * i as f64, 10.0]));
        }
    }
    let fixture = Fixture::new(&values);
    let mut query = Distance::new(
        to_geometry_set(&polygon.project::<Sphere>(), 0),
        1000.0 / EARTH_RADIUS,
        CovererOptions::default(),
    );
    query.first_only = true;
    let first = u32::from_le_bytes(fixture.doc_ids[..4].try_into().unwrap());
    let second = u32::from_le_bytes(fixture.doc_ids[4..8].try_into().unwrap());
    assert_ne!(first, second);
    let mut live = BitSet::with_max_value(fixture.max_doc);
    live.insert(second);
    {
        let cells = CellIndexReader::open_with_doc_ids(&fixture.cells, &fixture.doc_ids).unwrap();
        let mut resolver =
            EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&fixture.edges).unwrap()]);
        let mut stats = DistanceStats::default();
        let hits = query.search_with_stats(
            &cells,
            Some(&live),
            &mut resolver,
            fixture.max_doc,
            &mut stats,
        );
        assert!(hits.contains(second));
        let work = stats.occupied;
        assert_eq!(work.queue_pops, 1);
        assert_eq!(work.accepted_range_levels[0], 1);
        assert_eq!(work.interior_documents_added, 1);
        assert_eq!(work.bulk_filtered_skips, 1);
        assert_eq!(work.bulk_sidecar_refs, 2);
    }

    // A line on another face can add a match outside the polygon.
    let mixed = Geometry::GeometryCollection(vec![
        polygon,
        Geometry::LineString(vec![[100.0, 1.0], [101.0, 1.0]]),
    ]);
    values.push(Geometry::Point([100.5, 1.001]));
    values.push(Geometry::Point([100.5, 1.2]));
    let fixture = Fixture::new(&values);
    let expected = fixture.reference_matches(&mixed, 1000.0);
    assert_eq!(expected, (0..49).collect::<Vec<_>>());
    let (hits, stats) = fixture.occupied_stats(&mixed, 1000.0, None);
    assert_eq!(hits.len(), expected.len());
    assert!(expected.iter().all(|&doc| hits.contains(doc)));
    assert_eq!(stats.occupied.interior_documents_added, 48);
}
