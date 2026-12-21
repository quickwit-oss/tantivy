use common::{CountingWriter, ReadOnlyBitSet};

use super::*;
use crate::spatial::contains::Contains;
use crate::spatial::edge_reader::EdgeReader;
use crate::spatial::edge_writer::EdgeWriter;
use crate::spatial::geometry::{to_geometry_set, Geometry};
use crate::spatial::merge_field::{merge_field, MergeSource};
use crate::spatial::region_coverer::CovererOptions;
use crate::spatial::sphere::Sphere;
use crate::spatial::within::Within;

type Shape = Geometry<Sphere>;
type Point = [f64; 3];

struct Fixture {
    cells: Vec<u8>,
    edges: Vec<u8>,
    docs: Vec<u8>,
    max_doc: u32,
}

impl Fixture {
    fn new(values: &[(u32, &Shape)]) -> Self {
        let sets: Vec<_> = values
            .iter()
            .map(|&(doc, g)| to_geometry_set(g, doc))
            .collect();
        let doc_ids: Vec<_> = sets
            .iter()
            .flat_map(|s| s.members.iter().map(|_| s.doc_id))
            .collect();
        let index = Clipper::new(ClipOptions::default().with_max_edges_per_cell(3)).build(&sets);
        let mut cells = CountingWriter::wrap(Vec::new());
        let mut docs = CountingWriter::wrap(Vec::new());
        index.write_with_doc_ids(&mut cells, Some(&mut docs), Some(&doc_ids));
        let mut edges = CountingWriter::wrap(Vec::new());
        let mut writer = EdgeWriter::new(&mut edges);
        for set in &sets {
            writer.insert(set);
        }
        writer.finish();
        Self {
            cells: cells.finish(),
            edges: edges.finish(),
            docs: docs.finish(),
            max_doc: values.last().unwrap().0 + 1,
        }
    }

    #[track_caller]
    fn check(&self, query: &Shape, contains: bool, expected: &[u32]) {
        let set = to_geometry_set(query, 0);
        let options = CovererOptions::default();
        let mut filter = BitSet::with_max_value_and_full(self.max_doc);
        filter.remove(0);
        for sidecar in [false, true] {
            let cells = if sidecar {
                CellIndexReader::open_with_doc_ids(&self.cells, &self.docs).unwrap()
            } else {
                CellIndexReader::open(&self.cells).unwrap()
            };
            for terms in [None, Some(&filter)] {
                let mut resolver =
                    EdgeResolver::new(vec![EdgeReader::<Sphere>::open(&self.edges).unwrap()]);
                let result = if contains {
                    Contains::new(set.clone(), options.clone()).search(
                        &cells,
                        terms,
                        &mut resolver,
                        self.max_doc,
                    )
                } else {
                    Within::new(set.clone(), options.clone()).search(
                        &cells,
                        terms,
                        &mut resolver,
                        self.max_doc,
                    )
                };
                let docs: Vec<_> = (0..self.max_doc)
                    .filter(|&doc| result.contains(doc))
                    .collect();
                let wanted: Vec<_> = expected
                    .iter()
                    .copied()
                    .filter(|&doc| terms.is_none_or(|t| t.contains(doc)))
                    .collect();
                assert_eq!(docs, wanted, "contains {contains}, sidecar {sidecar}");
            }
        }
    }
}

#[track_caller]
fn check(cover: &Shape, subject: &Shape, expected: bool) {
    let wanted: &[u32] = if expected { &[0] } else { &[] };
    Fixture::new(&[(0, cover)]).check(subject, true, wanted);
    Fixture::new(&[(0, subject)]).check(cover, false, wanted);
}

fn p(x: f64, y: f64) -> Point {
    Sphere::project(x, y)
}

fn ring(x: f64, y: f64, u: f64, v: f64) -> Vec<Point> {
    vec![p(x, y), p(u, y), p(u, v), p(x, v), p(x, y)]
}

fn square(size: f64) -> Shape {
    Geometry::Polygon(vec![ring(-size, -size, size, size)])
}

fn line(a: Point, b: Point) -> Shape {
    Geometry::LineString(vec![a, b])
}

#[test]
fn test_points_and_open_chains() {
    let a = p(-2., 0.);
    let b = p(0., 0.);
    let c = p(2., 0.);
    let north = p(0., 1.);
    let road = line(a, c);
    let area = Geometry::Polygon(vec![ring(-2., 0., 2., 2.)]);
    for start in [a, b, c] {
        check(&road, &Geometry::Point(start), true);
        check(&area, &Geometry::Point(start), true);
        check(&Geometry::Point(start), &Geometry::Point(start), true);
    }
    check(&Geometry::Point(b), &Geometry::Point(north), false);
    check(&Geometry::Point(b), &road, false);
    check(&area, &Geometry::Point(north), true);
    check(&area, &Geometry::Point(p(0., -0.1)), false);
    check(&road, &Geometry::Point(north), false);
    check(&road, &Geometry::Point(p(5., 0.)), false);
    check(&road, &line(p(-1., 1.), p(1., 1.)), false);
    check(&road, &line(c, a), true);
    check(&road, &line(b, p(3., 0.)), false);
    check(&road, &line(p(1., 0.), p(-1., 0.)), true);
    check(
        &Geometry::MultiLineString(vec![vec![a, b], vec![c, b]]),
        &road,
        true,
    );
    check(
        &Geometry::MultiLineString(vec![vec![a, b], vec![c, p(0.1, 0.)]]),
        &road,
        false,
    );
    for (start, end) in [(a, north), (north, a)] {
        check(&area, &line(start, end), true);
        check(
            &area,
            &Geometry::LineString(vec![start, end, a, p(-3., -1.)]),
            false,
        );
    }
    check(&area, &road, true);
    check(&area, &line(p(0., -1.), north), false);
    check(
        &area,
        &Geometry::LineString(vec![north, b, p(1., 1.)]),
        true,
    );
    let empty = Geometry::GeometryCollection(vec![]);
    check(&empty, &empty, false);
    check(&area, &empty, false);
    check(&empty, &area, false);
    check(
        &area,
        &Geometry::GeometryCollection(vec![Geometry::LineString(vec![]), road]),
        true,
    );
}

#[test]
fn test_polygon_material_and_holes() {
    let inner = square(2.);
    let outer = square(5.);
    check(&inner, &outer, false);
    check(&outer, &inner, true);
    check(&inner, &inner, true);
    check(
        &inner,
        &Geometry::Polygon(vec![ring(2., 2., 3., 3.)]),
        false,
    );
    check(
        &inner,
        &Geometry::Polygon(vec![ring(1., 1., 3., 3.)]),
        false,
    );
    let h = ring(0., 0., 1., 1.);
    let lake = Geometry::Polygon(vec![ring(-5., -5., 5., 5.), h.clone()]);
    let island = Geometry::Polygon(vec![h.clone()]);
    check(&lake, &inner, false);
    check(&lake, &island, false);
    check(&lake, &Geometry::Point(p(0.5, 0.5)), false);
    check(&lake, &Geometry::Point(p(0.5, 0.)), true);
    check(&lake, &line(p(0.2, 0.), p(0.8, 0.)), true);
    check(&lake, &line(p(-1., 0.5), p(1.5, 0.5)), false);
    let perforated = Geometry::Polygon(vec![ring(-2., -2., 2., 2.), h.clone()]);
    check(&lake, &perforated, true);
    check(&outer, &perforated, true);
    check(
        &lake,
        &Geometry::Polygon(vec![ring(-2., -2., 0., 0.)]),
        true,
    );
    let fill = Geometry::GeometryCollection(vec![lake.clone(), island]);
    check(&fill, &inner, true);
    check(&fill, &outer, true);
    let partial = Geometry::Polygon(vec![vec![h[0], h[1], h[2], h[0]]]);
    check(
        &Geometry::GeometryCollection(vec![lake.clone(), partial]),
        &inner,
        false,
    );
    check(
        &Geometry::GeometryCollection(vec![square(1.), outer]),
        &inner,
        true,
    );
    // The hole touches the subject at its reflex vertex. The far
    // side of the hole is inside the subject despite the contact.
    let reflex = Geometry::Polygon(vec![vec![
        p(0., 0.),
        p(0., -2.),
        p(2., -2.),
        p(2., 2.),
        p(-2., 2.),
        p(-2., 0.),
        p(0., 0.),
    ]]);
    check(&lake, &reflex, false);
    check(&fill, &reflex, true);
}

#[test]
fn test_union_handoff() {
    let bottom = ring(-10., -10., 10., 0.);
    let top = vec![p(0., 0.), p(5., 10.), p(-5., 10.), p(0., 0.)];
    let through = line(p(0., -5.), p(0., 5.));
    let miss = line(p(-0.01, -5.), p(-0.01, 5.));
    for rings in [[bottom.clone(), top.clone()], [top, bottom.clone()]] {
        let cover = Geometry::MultiPolygon(rings.into_iter().map(|r| vec![r]).collect());
        check(&cover, &through, true);
        check(&cover, &miss, false);
    }
    let mixed = Geometry::GeometryCollection(vec![
        Geometry::Polygon(vec![bottom]),
        line(p(0., 0.), p(0., 6.)),
    ]);
    check(&mixed, &through, true);
    check(&mixed, &miss, false);
    let v = ring(-5., -5., 5., 5.);
    let halves = Geometry::GeometryCollection(vec![
        Geometry::Polygon(vec![vec![v[0], v[1], v[2], v[0]]]),
        Geometry::Polygon(vec![vec![v[0], v[2], v[3], v[0]]]),
    ]);
    check(&halves, &square(2.), true);
    check(&halves, &square(5.), true);
    check(&halves, &square(6.), false);
}

#[test]
fn test_disconnected_members() {
    let west = Geometry::Polygon(vec![ring(-8., -2., -4., 2.)]);
    let east = Geometry::Polygon(vec![ring(4., -2., 8., 2.)]);
    let cover = Geometry::GeometryCollection(vec![west.clone(), east.clone()]);
    let lanes = Geometry::MultiLineString(vec![
        vec![p(-7., 0.), p(-5., 0.)],
        vec![p(5., 0.), p(7., 0.)],
    ]);
    check(&cover, &lanes, true);
    check(&west, &lanes, false);
    check(&east, &lanes, false);
    check(&cover, &line(p(-7., 0.), p(7., 0.)), false);

    // Two values of one document cannot supply a joint cover.
    Fixture::new(&[(0, &west), (0, &east), (1, &cover)]).check(&lanes, true, &[1]);
}

#[test]
fn test_crossings_one_step_apart() {
    // Latitude zero cuts the two facing edges at the same direction
    // if and only if their y coordinates agree.
    let cover = |y| {
        let box_at = |a: [f64; 2], b: [f64; 2]| {
            Geometry::Polygon(vec![vec![
                [a[0], a[1], -0.36],
                [b[0], b[1], -0.36],
                [b[0], b[1], 0.36],
                [a[0], a[1], 0.36],
                [a[0], a[1], -0.36],
            ]])
        };
        Geometry::GeometryCollection(vec![
            box_at([0.8, -0.48], [0.8, 0.48]),
            box_at([0.8, y], [0.48, 0.8]),
        ])
    };
    let route = line([1., 0., 0.], [0.6, 0.8, 0.]);
    check(&cover(0.48), &route, true);
    check(&cover(0.48f64.next_up()), &route, false);
    check(&cover(0.48f64.next_down()), &route, true);
}

#[test]
fn test_union_pocket() {
    // The three bars cover the entire outline of the triangle.
    // The corners of the uncovered pocket are all proper crossings.
    let left = vec![p(-0.5, 0.), p(0.5, 0.), p(2.5, 4.), p(1.5, 4.), p(-0.5, 0.)];
    let right = vec![p(3.5, 0.), p(4.5, 0.), p(2.5, 4.), p(1.5, 4.), p(3.5, 0.)];
    let mut bars = vec![
        Geometry::Polygon(vec![ring(0., 0., 4., 1.)]),
        Geometry::Polygon(vec![left]),
        Geometry::Polygon(vec![right]),
    ];
    let outline = vec![p(0.5, 0.5), p(3.5, 0.5), p(2., 3.5), p(0.5, 0.5)];
    let triangle = Geometry::Polygon(vec![outline.clone()]);
    check(
        &Geometry::GeometryCollection(bars.clone()),
        &Geometry::LineString(outline),
        true,
    );
    check(
        &Geometry::GeometryCollection(bars.clone()),
        &triangle,
        false,
    );
    bars.push(Geometry::Polygon(vec![ring(0., 0., 4., 4.)]));
    check(&Geometry::GeometryCollection(bars), &triangle, true);
}

#[test]
fn test_pinched_exterior_and_touching_rings() {
    // The island touches the lake at its north and south vertices.
    // Either side of the island can contain a separate pocket.
    let north = p(0., 2.);
    let south = p(0., -2.);
    let lake = vec![
        p(2., -2.),
        p(2., 2.),
        north,
        p(-2., 2.),
        p(-2., -2.),
        south,
        p(2., -2.),
    ];
    let island = vec![south, p(1., 0.), north, p(-1., 0.), south];
    let cover = Geometry::GeometryCollection(vec![
        Geometry::Polygon(vec![ring(-8., -8., 8., 8.), lake]),
        Geometry::Polygon(vec![island.clone()]),
    ]);
    check(&cover, &Geometry::Polygon(vec![island]), true);
    for r in [ring(-4., -4., 0., 4.), ring(0., -4., 4., 4.)] {
        check(&cover, &Geometry::LineString(r.clone()), true);
        check(&cover, &Geometry::Polygon(vec![r]), false);
    }
    let touch = p(0., 0.);
    let boundary = vec![touch, p(1., 1.), p(-1., 1.), touch];
    let area = Geometry::Polygon(vec![ring(-2., 0., 2., 2.), boundary.clone()]);
    check(&area, &Geometry::LineString(boundary), true);
    check(&area, &line(p(-2., 0.), p(2., 0.)), true);
    check(&area, &line(touch, p(0., 1.5)), false);
}

#[test]
fn test_ring_start_winding_and_straight_vertices() {
    let polygon = Geometry::Polygon(vec![ring(-2., 0., 2., 2.)]);
    let mut points = vec![p(-2., 0.), p(0., 0.), p(2., 0.), p(2., 2.), p(-2., 2.)];
    for _ in 0..2 {
        for _ in 0..points.len() {
            let mut closed = points.clone();
            closed.push(points[0]);
            let split = Geometry::Polygon(vec![closed]);
            check(&split, &polygon, true);
            check(&polygon, &split, true);
            check(&split, &line(p(-1., 0.), p(1., 0.)), true);
            check(&split, &line(p(-1., 0.), p(1., -0.1)), false);
            points.rotate_left(1);
        }
        points.reverse();
    }
}

#[test]
fn test_face_edges_and_corners() {
    for v in [0., 1.] {
        let a = Sphere::face_uv_to_point(0, 0.8, v);
        let b = Sphere::face_uv_to_point(0, 1., v);
        let c = Sphere::face_uv_to_point(1, -0.8, v);
        assert_eq!(b, Sphere::face_uv_to_point(1, -1., v));
        let route = Geometry::LineString(vec![a, b, c]);
        check(&route, &Geometry::Point(b), true);
        check(&route, &line(c, b), true);
        check(&line(a, b), &route, false);
        check(
            &Geometry::MultiLineString(vec![vec![a, b], vec![c, b]]),
            &route,
            true,
        );
    }
    let x = [1., 0., 0.];
    let scaled = [1. + f64::EPSILON, 0., 0.];
    let y = [0., 1., 0.];
    check(&line(x, y), &line(y, scaled), true);
    check(&line(x, y), &Geometry::Point([-1., 0., 0.]), false);
}

#[test]
fn test_union_of_cube_faces() {
    let faces: Vec<_> = (0..6)
        .map(|face| {
            let corners = [(-1., -1.), (1., -1.), (1., 1.), (-1., 1.), (-1., -1.)];
            let vertices = corners
                .map(|(u, v)| Sphere::face_uv_to_point(face, u, v))
                .to_vec();
            Geometry::Polygon(vec![vertices])
        })
        .collect();
    let world = Geometry::GeometryCollection(faces.clone());
    let partial = Geometry::GeometryCollection(faces[1..].to_vec());
    let across = Geometry::Polygon(vec![ring(-60., -10., 60., 10.)]);
    check(&world, &across, true);
    check(&partial, &across, false);
    check(&world, &world, true);
    check(&partial, &world, false);
}

#[test]
fn test_value_heads_after_deletion_and_merge() {
    let one = square(1.);
    let two = square(2.);
    let three = square(3.);
    let outside = Geometry::Point(p(6., 6.));
    let siblings = Geometry::GeometryCollection(vec![one.clone(), outside.clone()]);
    let a = Fixture::new(&[
        (0, &one),
        (0, &three),
        (1, &siblings),
        (2, &one),
        (2, &outside),
    ]);
    let b = Fixture::new(&[(0, &three), (0, &one), (1, &outside), (2, &two)]);
    a.check(&two, true, &[0]);
    a.check(&two, false, &[0, 2]);
    b.check(&two, true, &[0, 2]);
    b.check(&two, false, &[0, 2]);

    let sources = [&a, &b].map(|s| MergeSource {
        cells_bytes: &s.cells,
        edges_bytes: &s.edges,
        segment_name: String::new(),
    });
    let mut live = BitSet::with_max_value_and_full(3);
    live.remove(2);
    let alive = [None, Some(ReadOnlyBitSet::from(&live))];
    let map = [
        vec![Some(0), Some(1), Some(2)],
        vec![Some(3), Some(4), None],
    ];
    let mut cells = CountingWriter::wrap(Vec::new());
    let mut edges = CountingWriter::wrap(Vec::new());
    let mut docs = CountingWriter::wrap(Vec::new());
    merge_field::<Sphere, _, _, _>(&sources, &alive, &mut cells, &mut edges, &mut docs, &map)
        .unwrap();
    let merged = Fixture {
        cells: cells.finish(),
        edges: edges.finish(),
        docs: docs.finish(),
        max_doc: 5,
    };
    merged.check(&two, true, &[0, 3]);
    merged.check(&two, false, &[0, 2, 3]);
}
