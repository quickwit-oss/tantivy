use common::CountingWriter;

use super::*;
use crate::spatial::covering::{crossing_parity, split_edges};
use crate::spatial::distance::Distance;
use crate::spatial::edge_crosser::EdgeCrosser;
use crate::spatial::edge_reader::EdgeReader;
use crate::spatial::edge_writer::EdgeWriter;
use crate::spatial::geometry::{to_geometry_set, Geometry};
use crate::spatial::geometry_set::EdgeSet;
use crate::spatial::plane::Plane;
use crate::spatial::sphere::Sphere;

struct Fixture<S: Surface> {
    sets: Vec<GeometrySet<S>>,
    cells: Vec<u8>,
    edges: Vec<u8>,
    doc_ids: Vec<u8>,
}

impl<S: Surface> Fixture<S> {
    fn new(geometries: &[Geometry<S>]) -> Self {
        let sets: Vec<_> = geometries
            .iter()
            .enumerate()
            .map(|(doc, geometry)| to_geometry_set(geometry, doc as u32))
            .collect();
        let index = Clipper::new(ClipOptions::default()).build(&sets);
        let doc_ids: Vec<_> = sets
            .iter()
            .flat_map(|set| set.members.iter().map(|_| set.doc_id))
            .collect();
        let mut cells = CountingWriter::wrap(Vec::new());
        let mut docs = CountingWriter::wrap(Vec::new());
        index.write_with_doc_ids(&mut cells, Some(&mut docs), Some(&doc_ids));

        let mut write = CountingWriter::wrap(Vec::new());
        let mut edges = EdgeWriter::new(&mut write);
        for set in &sets {
            edges.insert(set);
        }
        edges.finish();
        Self {
            sets,
            cells: cells.finish(),
            edges: write.finish(),
            doc_ids: docs.finish(),
        }
    }

    fn reader(&self) -> CellIndexReader<'_> {
        CellIndexReader::open_with_doc_ids(&self.cells, &self.doc_ids).unwrap()
    }

    fn check(&self, query: &Intersects<S>, expected: &[u32])
    where S: Clone {
        let near = (S::DIMENSIONS == 3).then(|| {
            Distance::new(
                query.query_edges.set.clone(),
                2.0_f64.powi(-60),
                CovererOptions::default(),
            )
        });
        let max_doc = self.sets.len() as u32;
        let all = BitSet::with_max_value_and_full(max_doc);
        let mut without_first = all.clone();
        without_first.remove(0);
        let remaining: Vec<_> = expected.iter().copied().filter(|&doc| doc != 0).collect();
        for sidecar in [false, true] {
            let reader = if sidecar {
                self.reader()
            } else {
                CellIndexReader::open(&self.cells).unwrap()
            };
            for (terms_filter, wanted) in [
                (None, expected),
                (Some(&all), expected),
                (Some(&without_first), remaining.as_slice()),
            ] {
                let mut resolver =
                    EdgeResolver::new(vec![EdgeReader::<S>::open(&self.edges).unwrap()]);
                let hits = query.search(&reader, terms_filter, &mut resolver, max_doc);
                let first = query.search_inner(&reader, terms_filter, &mut resolver, max_doc, true);
                assert_eq!(first.len(), wanted.len().min(1));
                assert!((0..max_doc).all(|doc| !first.contains(doc) || hits.contains(doc)));
                if let Some(near) = &near {
                    let within = near.search(&reader, terms_filter, &mut resolver, max_doc);
                    assert!(wanted.iter().all(|&doc| within.contains(doc)));
                }
                let actual: Vec<_> = (0..max_doc).filter(|&doc| hits.contains(doc)).collect();
                assert_eq!(actual, wanted, "sidecar {sidecar}, filter {terms_filter:?}");
            }
        }
    }
}

fn rectangle<S: Surface>(x0: f64, y0: f64, x1: f64, y1: f64) -> Geometry<S> {
    Geometry::Polygon(vec![vec![
        S::face_uv_to_point(0, x0, y0),
        S::face_uv_to_point(0, x1, y0),
        S::face_uv_to_point(0, x1, y1),
        S::face_uv_to_point(0, x0, y1),
        S::face_uv_to_point(0, x0, y0),
    ]])
}

fn query<S: Surface>(geometries: Vec<Geometry<S>>) -> Intersects<S> {
    Intersects::new(
        to_geometry_set(&Geometry::GeometryCollection(geometries), 0),
        CovererOptions::default(),
    )
}

fn query_index<S: Surface>(query: &Intersects<S>) -> &ShapeIndex {
    query
        .plane
        .as_ref()
        .map_or(&query.query_index, |plane| plane.index())
}

fn inside<S: Surface>(point: &S::Point, member: &EdgeSet<S>) -> bool {
    if !member.closed {
        return false;
    }
    let mut inside = member.contains_hilbert_start;
    let mut crosser = S::EdgeCrosser::new(&S::hilbert_start(), point);
    for ring in member.ring_offsets.windows(2) {
        for edge in member.vertices[ring[0]..ring[1]].windows(2) {
            inside ^= crosser.edge_or_vertex_crossing_two(&edge[0], &edge[1]);
        }
    }
    inside
}

fn check_later_member_crossing<S: Surface + Clone>() {
    let first = rectangle::<S>(-0.7, -0.7, -0.6, -0.6);
    let second = rectangle::<S>(0.2, 0.34, 0.4, 0.36);
    let fixture = Fixture::new(&[rectangle::<S>(0.29, 0.25, 0.31, 0.45)]);
    let candidate = &fixture.sets[0].members[0];
    let multipart = query(vec![first.clone(), second.clone()]);
    assert_eq!(query_index(&multipart).cells.len(), 1);
    assert_eq!(fixture.reader().cell_count(), 1);
    assert!(
        query_index(&multipart).cells[0].cell_id.level() < fixture.reader().cell_id_at(0).level()
    );
    for member in &multipart.query_edges.set.members {
        assert!(member.vertices.iter().all(|p| !inside::<S>(p, candidate)));
        assert!(candidate.vertices.iter().all(|p| !inside::<S>(p, member)));
    }
    let crossings: Vec<_> = multipart
        .query_edges
        .set
        .members
        .iter()
        .map(|member| {
            candidate
                .vertices
                .windows(2)
                .map(|edge| {
                    let mut crosser = S::EdgeCrosser::new(&edge[0], &edge[1]);
                    member
                        .vertices
                        .windows(2)
                        .filter(|q| crosser.crossing_sign_two(&q[0], &q[1]) > 0)
                        .count()
                })
                .sum::<usize>()
        })
        .collect();
    assert_eq!(crossings, vec![0, 4]);
    fixture.check(&query(vec![second.clone()]), &[0]);
    fixture.check(&query(vec![first.clone()]), &[]);
    fixture.check(&multipart, &[0]);
    fixture.check(&query(vec![second, first]), &[0]);
}

fn check_later_member_containment<S: Surface + Clone>() {
    let first = rectangle::<S>(0.1, 0.1, 0.2, 0.2);
    let second = rectangle::<S>(0.4, 0.4, 0.5, 0.5);
    let point = S::face_uv_to_point(0, 0.45, 0.45);
    let fixture = Fixture::new(&[
        Geometry::Point(point),
        rectangle::<S>(-0.7, -0.7, -0.6, -0.6),
    ]);
    let multipart = query(vec![first.clone(), second.clone()]);
    assert_eq!(query_index(&multipart).cells.len(), 1);
    assert_eq!(fixture.reader().cell_count(), 1);
    let cell = &query_index(&multipart).cells[0];
    assert!(!cell.shapes.iter().all(|s| s.edge_indices.is_empty()));
    assert!(fixture.reader().cell_id_at(0).level() <= cell.cell_id.level());
    assert!(!inside::<S>(&point, &multipart.query_edges.set.members[0]));
    assert!(inside::<S>(&point, &multipart.query_edges.set.members[1]));
    assert!(!fixture.sets[0].members[0].closed);
    assert_eq!(fixture.sets[0].members[0].vertices.len(), 1);
    fixture.check(&query(vec![second.clone()]), &[0]);
    fixture.check(&query(vec![first.clone()]), &[]);
    fixture.check(&multipart, &[0]);
    let reversed = query(vec![second, first]);
    let first_member = first_heap_member(&fixture, &reversed);
    assert!(!inside::<S>(
        &point,
        &reversed.query_edges.set.members[first_member]
    ));
    fixture.check(&reversed, &[0]);
}

fn first_heap_member<S: Surface>(fixture: &Fixture<S>, query: &Intersects<S>) -> usize {
    let cell = &query_index(query).cells[0];
    let mut heap = BinaryHeap::new();
    for shape in &cell.shapes {
        heap.push((
            CoveringCell::<S> {
                pcell: S2PaddedCell::new(cell.cell_id, S::CELL_PADDING),
                query_edges: shape.edge_indices.clone(),
                contains_center: shape.contains_center,
                index_start: 0,
                index_end: 1,
                first_index_level: fixture.reader().cell_id_at(0).level(),
            },
            shape.geometry_id.1,
        ));
    }
    let (_, member) = heap.pop().unwrap();
    member as usize
}

#[test]
fn test_later_member_crossing_plane() {
    check_later_member_crossing::<Plane>();
}

#[test]
fn test_later_member_crossing_sphere() {
    check_later_member_crossing::<Sphere>();
}

#[test]
fn test_later_member_containment_plane() {
    check_later_member_containment::<Plane>();
}

#[test]
fn test_later_member_containment_sphere() {
    check_later_member_containment::<Sphere>();
}

#[test]
fn test_open_line_does_not_contain_point_on_sphere() {
    let uv = |u, v| Sphere::face_uv_to_point(0, u, v);
    let line = query::<Sphere>(vec![Geometry::LineString(vec![
        uv(-0.2, 0.5),
        uv(0.2, 0.5),
    ])]);
    let point = uv(0.0, 0.8);
    // The second point keeps the index at face level. The ray from the face
    // center to the first point crosses the line, but the point is not on it.
    let fixture = Fixture::new(&[Geometry::Point(point), Geometry::Point(uv(-0.5, -0.5))]);
    let face = S2CellId::from_face(0);
    assert_eq!(fixture.reader().cell_count(), 1);
    assert_eq!(fixture.reader().cell_id_at(0), face);
    assert_eq!(line.query_index.cells[0].cell_id, face);
    fixture.check(&line, &[]);
}

fn check_sphere_descendant(geometry: Geometry<Sphere>, expected: &[u32]) {
    let query = query(vec![geometry]);
    let fixture = Fixture::new(&[Geometry::Point(Sphere::face_uv_to_point(0, 0.8, 0.8))]);
    let candidate = fixture.reader().cell_id_at(0);
    assert_eq!(fixture.reader().cell_count(), 1);
    assert!(candidate.level() > 2);
    let cell = &query.query_index.cells[0];
    assert_eq!(cell.cell_id, S2CellId::from_face(0));

    // The path to the child center crosses one edge. Only a polygon can
    // give the edge-free grandchild an interior.
    let shape = &cell.shapes[0];
    assert!(!shape.contains_center);
    let get_edge = |idx| query.query_edges.get_edge(shape.geometry_id, idx);
    let mut pcell = S2PaddedCell::<Sphere>::new(cell.cell_id, Sphere::CELL_PADDING);
    let mut edges = shape.edge_indices.clone();
    for level in 1..=2 {
        let mut quadrants = split_edges(&pcell, &edges, &get_edge);
        let (i, j) = pcell.get_child_ij(candidate.child_position_at_level(level) as i32);
        edges = std::mem::take(&mut quadrants[i][j]);
        let child = S2PaddedCell::from_parent(&pcell, i, j);
        if level == 1 {
            assert!(crossing_parity::<Sphere>(
                &pcell.get_center(),
                &child.get_center(),
                &edges,
                &get_edge
            ));
        }
        pcell = child;
    }
    assert!(edges.is_empty());
    fixture.check(&query, expected);
}

#[test]
fn test_open_line_does_not_fill_descendants_on_sphere() {
    let uv = |u, v| Sphere::face_uv_to_point(0, u, v);
    check_sphere_descendant(Geometry::LineString(vec![uv(0.0, 0.3), uv(0.3, 0.0)]), &[]);
}

#[test]
fn test_polygon_fills_descendants_on_sphere() {
    // Extend past the face so no edge reaches the northeast grandchild.
    check_sphere_descendant(rectangle(-0.1, 0.25, 1.25, 1.25), &[0]);
}

#[test]
fn test_line_and_polygon_descendants_on_sphere() {
    let uv = |u, v| Sphere::face_uv_to_point(0, u, v);
    let line = Geometry::LineString(vec![uv(0.0, 0.3), uv(0.3, 0.0)]);
    let polygon = rectangle::<Sphere>(-0.1, 0.25, 1.25, 1.25);
    // Together the points would keep the index at level one. Both lie
    // beyond the line, but only the first is inside the polygon.
    let inside = Fixture::new(&[Geometry::Point(uv(0.8, 0.8))]);
    let outside = Fixture::new(&[Geometry::Point(uv(0.8, 0.1))]);
    assert!(inside.reader().cell_id_at(0).level() > 2);
    assert!(outside.reader().cell_id_at(0).level() > 2);
    for mixed in [
        query(vec![line.clone(), polygon.clone()]),
        query(vec![polygon, line]),
    ] {
        let cell = &mixed.query_index.cells[0];
        assert_eq!(cell.cell_id, S2CellId::from_face(0));
        assert_eq!(cell.shapes.len(), 2);
        inside.check(&mixed, &[0]);
        outside.check(&mixed, &[]);
    }
}

#[test]
fn test_line_and_polygon_containment_on_sphere() {
    let uv = |u, v| Sphere::face_uv_to_point(0, u, v);
    let fixture = Fixture::new(&[
        Geometry::Point(uv(0.0, 0.25)),
        Geometry::Point(uv(0.0, 0.8)),
    ]);
    let line = Geometry::LineString(vec![uv(-0.2, 0.5), uv(0.2, 0.5)]);
    let polygon = rectangle::<Sphere>(-0.1, 0.2, 0.1, 0.3);
    let mixed = query(vec![polygon.clone(), line.clone()]);
    assert_eq!(fixture.reader().cell_id_at(0), S2CellId::from_face(0));
    assert_eq!(mixed.query_index.cells.len(), 1);
    // The line gets the first containment test. It must find the polygon
    // around document zero, not the point beyond the line.
    assert_eq!(first_heap_member(&fixture, &mixed), 1);
    fixture.check(&mixed, &[0]);
    fixture.check(&query(vec![line, polygon]), &[0]);
}

#[test]
fn test_open_line_crossings_after_descent_on_sphere() {
    let uv = |u, v| Sphere::face_uv_to_point(0, u, v);
    let fixture = Fixture::new(&[
        Geometry::LineString(vec![uv(0.3, 0.25), uv(0.3, 0.45)]),
        rectangle::<Sphere>(0.29, 0.25, 0.31, 0.45),
    ]);
    let line = query(vec![Geometry::LineString(vec![
        uv(-0.2, 0.35),
        uv(0.7, 0.35),
    ])]);
    assert_eq!(line.query_index.cells[0].cell_id.level(), 0);
    assert_eq!(fixture.reader().cell_count(), 1);
    assert!(fixture.reader().cell_id_at(0).level() > 0);
    fixture.check(&line, &[0, 1]);
}

#[test]
fn test_open_line_inside_indexed_polygon_on_sphere() {
    let uv = |u, v| Sphere::face_uv_to_point(0, u, v);
    let fixture = Fixture::new(&[rectangle::<Sphere>(-0.5, -0.5, 0.5, 0.5)]);
    let inside = Geometry::LineString(vec![uv(0.1, 0.1), uv(0.2, 0.2)]);
    let outside = Geometry::LineString(vec![uv(-0.8, -0.75), uv(-0.6, -0.55)]);
    fixture.check(&query(vec![inside.clone()]), &[0]);
    fixture.check(&query(vec![outside.clone()]), &[]);
    fixture.check(&query(vec![outside, inside]), &[0]);
}

#[test]
fn test_overlapping_members_have_separate_interiors() {
    let a = rectangle::<Plane>(-0.8, -0.2, 0.8, 0.8);
    let b = rectangle::<Plane>(-0.2, 0.2, 0.6, 0.9);
    let fixture = Fixture::new(&[rectangle::<Plane>(0.29, 0.39, 0.31, 0.41)]);
    let multipart = query(vec![a.clone(), b.clone()]);
    assert_eq!(query_index(&multipart).cells.len(), 1);
    let cell = &query_index(&multipart).cells[0];
    assert_eq!(cell.cell_id, S2CellId::from_face(0));
    assert_eq!(fixture.reader().cell_count(), 1);
    let candidate_cell = fixture.reader().cell_id_at(0);
    assert!(candidate_cell.level() > 3);
    assert!(cell.shapes[0].contains_center);
    assert!(!cell.shapes[1].contains_center);

    for shape in &cell.shapes {
        let get_edge = |idx| multipart.query_edges.get_edge(shape.geometry_id, idx);
        let mut pcell = S2PaddedCell::<Plane>::new(cell.cell_id, Plane::CELL_PADDING);
        let mut edges = shape.edge_indices.clone();
        for level in 1..=3 {
            let mut quadrants = split_edges(&pcell, &edges, &get_edge);
            let child = candidate_cell.parent(level);
            let (i, j) = pcell.get_child_ij(child.child_position() as i32);
            edges = std::mem::take(&mut quadrants[i][j]);
            pcell = S2PaddedCell::from_parent(&pcell, i, j);
        }
        assert!(edges.is_empty());
        assert!(inside::<Plane>(
            &pcell.get_center(),
            &multipart.query_edges.set.members[shape.geometry_id.1 as usize]
        ));
    }
    fixture.check(&query(vec![a.clone()]), &[0]);
    fixture.check(&query(vec![b.clone()]), &[0]);
    fixture.check(&multipart, &[0]);
    fixture.check(&query(vec![b, a]), &[0]);
}

#[test]
fn test_interior_ranges_clear_the_padded_rim() {
    use crate::spatial::surface::cell_bound_uv;

    for face in 0..6 {
        let leaf = S2CellId::from_face_ij(face, 0, 0);
        for root in [leaf.parent(0), leaf.parent(26)] {
            let nominal = cell_bound_uv::<Sphere>(root);
            let mut stack = vec![(root, ALL_SIDES)];
            while let Some((id, sides)) = stack.pop() {
                let cell = S2PaddedCell::<Sphere>::new(id, Sphere::CELL_PADDING);
                let padded = cell.bound();
                assert_eq!(sides == 0, nominal.contains(&padded));
                if id.level() < root.level() + 4 {
                    for child in id.children() {
                        stack.push((child, child_sides(sides, &cell, child)));
                    }
                }
            }
        }
    }
}

#[test]
fn test_closed_arcs_use_represented_directions() {
    use crate::spatial::distance_bounds::{discovery_distance, EdgeBall};
    use crate::spatial::s1chord_angle::S1ChordAngle;

    let discovery = discovery_distance(S1ChordAngle::from_radians(2.0_f64.powi(-60)));
    let x = [1.0, 0.0, 0.0];
    let y = [0.0, 1.0, 0.0];
    let z = [0.0, 0.0, 1.0];
    let p = [1.0 + f64::EPSILON, 0.0, 0.0];
    let opposite = [-p[0], 0.0, 0.0];
    let near = [-1.0, 1e-20, 0.0];
    let west = [0.8, -0.6, 0.0];
    let east = [0.8, 0.6, 0.0];
    for (a, b, c, d, expected) in [
        (x, x, p, p, true),
        (x, x, opposite, opposite, false),
        (x, y, p, p, true),
        (x, y, opposite, opposite, false),
        (x, y, p, z, true),
        (x, y, opposite, z, false),
        (x, near, y, y, true),
        (west, east, x, x, true),
        (x, near, opposite, opposite, false),
        // Both arcs straddle the other's great circle, but they can
        // cross it at opposite ends of a diameter.
        (west, east, [0.8, 0.0, 0.6], [0.8, 0.0, -0.6], true),
        (west, east, [-0.8, 0.0, 0.6], [-0.8, 0.0, -0.6], false),
    ] {
        for (u, v) in [(a, b), (b, a)] {
            for (s, t) in [(c, d), (d, c)] {
                assert_eq!(S2EdgeCrosser::new(&u, &v).intersects(&s, &t), expected);
                assert_eq!(S2EdgeCrosser::new(&s, &t).intersects(&u, &v), expected);
                if expected {
                    let a = EdgeBall::new(u, v);
                    let b = EdgeBall::new(s, t);
                    assert!(!a.disjoint(&EdgeBall::new(s, t).expanded(discovery)));
                    assert!(!b.disjoint(&a.expanded(discovery)));
                }
            }
        }
    }
}

fn check_pair(a: &Geometry<Sphere>, b: &Geometry<Sphere>, contact: bool) {
    let expected: &[u32] = if contact { &[0] } else { &[] };
    for (stored, requested) in [(a, b), (b, a)] {
        let fixture = Fixture::new(std::slice::from_ref(stored));
        fixture.check(&query(vec![requested.clone()]), expected);
    }
}

#[test]
fn test_sphere_line_contacts() {
    let p = Sphere::project;
    let a = p(-2.0, 0.0);
    let b = p(2.0, 0.0);
    let middle = p(0.0, 0.0);
    let above = p(0.0, 1e-10);
    let north = p(0.0, 1.0);
    let south = p(0.0, -1.0);
    check_pair(&Geometry::Point(a), &Geometry::Point(a), true);
    check_pair(&Geometry::Point(middle), &Geometry::Point(above), false);

    // All points on the equator have an exactly zero z coordinate.
    for ends in [[a, b], [b, a]] {
        let line = Geometry::LineString(ends.to_vec());
        for point in [a, b, middle] {
            check_pair(&line, &Geometry::Point(point), true);
        }
        check_pair(&line, &Geometry::Point(above), false);
        for vertices in [
            vec![a, b],
            vec![p(-1.0, 0.0), p(1.0, 0.0)],
            vec![middle, p(3.0, 0.0)],
            vec![b, p(3.0, 0.0)],
            vec![middle, north],
            vec![south, north],
            vec![p(-1.0, 1.0), middle, p(1.0, 1.0)],
        ] {
            check_pair(&line, &Geometry::LineString(vertices), true);
        }
        for vertices in [vec![above, north], vec![p(2.0001, 0.0), p(3.0, 0.0)]] {
            check_pair(&line, &Geometry::LineString(vertices), false);
        }
    }
}

#[test]
fn test_sphere_polygon_contacts() {
    let uv = |u, v| Sphere::face_uv_to_point(0, u, v);
    let mut corners = [uv(-0.5, 0.0), uv(0.5, 0.0), uv(0.5, 0.5), uv(-0.5, 0.5)];
    let south = rectangle(-0.5, -0.5, 0.5, 0.0);
    let apart = rectangle(-0.5, -0.5, 0.5, -1e-10);
    let pin = rectangle(0.5, -0.5, 0.7, 0.0);
    let touch = Geometry::Polygon(vec![vec![
        uv(0.0, 0.0),
        uv(-0.1, -0.1),
        uv(0.1, -0.1),
        uv(0.0, 0.0),
    ]]);
    let along = Geometry::LineString(vec![uv(-0.25, 0.0), uv(0.25, 0.0)]);
    let end = Geometry::LineString(vec![uv(0.0, -0.1), uv(0.0, 0.0)]);
    for _ in 0..4 {
        let mut ring = corners.to_vec();
        ring.push(ring[0]);
        let polygon = Geometry::Polygon(vec![ring.clone()]);
        ring.reverse();
        check_pair(&polygon, &polygon, true);
        check_pair(&polygon, &Geometry::Polygon(vec![ring]), true);
        for shape in [&south, &pin, &touch, &along, &end] {
            check_pair(&polygon, shape, true);
        }
        check_pair(&polygon, &apart, false);
        corners.rotate_left(1);
    }

    let shell = rectangle::<Sphere>(-0.8, -0.8, 0.8, 0.8);
    let Geometry::Polygon(mut rings) = shell else {
        unreachable!()
    };
    let Geometry::Polygon(hole) = south else {
        unreachable!()
    };
    rings.extend(hole);
    let polygon = Geometry::Polygon(rings);
    check_pair(&polygon, &along, true);
    check_pair(&polygon, &Geometry::Point(uv(0.0, 0.0)), true);
    check_pair(&polygon, &Geometry::Point(uv(0.0, -1e-10)), false);
    let far = Geometry::Point(uv(0.9, 0.9));
    for members in [vec![along.clone(), far.clone()], vec![far.clone(), along]] {
        check_pair(&polygon, &Geometry::GeometryCollection(members), true);
    }
    check_pair(&polygon, &far, false);
}

#[test]
fn test_sphere_contacts_across_faces() {
    for v in [0.0, 1.0] {
        let p = Sphere::face_uv_to_point(0, 1.0, v);
        let q = Sphere::face_uv_to_point(1, -1.0, v);
        assert_eq!(p, q);
        let a = Geometry::LineString(vec![Sphere::face_uv_to_point(0, 0.8, v), p]);
        let b = Geometry::LineString(vec![q, Sphere::face_uv_to_point(1, -0.8, v)]);
        check_pair(&a, &b, true);
        check_pair(&a, &Geometry::Point(q), true);
        check_pair(
            &a,
            &Geometry::Point(Sphere::face_uv_to_point(1, -0.999, v)),
            false,
        );
    }
}
