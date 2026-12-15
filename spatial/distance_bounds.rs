//! Conservative center and radius bounds for spherical distance searches.

use super::math::{norm2, sub};
use super::s1chord_angle::{S1ChordAngle, RELATIVE_SUM_ERROR};
use super::s2cell_id::S2CellId;
use super::s2edge_distances::{get_update_min_distance_max_error, update_min_distance};
use super::s2padded_cell::S2PaddedCell;
use super::surface::Surface;

pub(super) fn discovery_distance(distance: S1ChordAngle) -> S1ChordAngle {
    expand(distance, discovery_error(distance))
}

// The ball with diameter AB contains the whole minor arc. At any interior
// point P of the arc, the inscribed angle APB is at least a right angle.
// The center is the midpoint of the chord, not a point on the sphere.
pub(super) struct EdgeBall {
    center: [f64; 3],
    radius: f64,
}

impl EdgeBall {
    pub fn new(a: [f64; 3], b: [f64; 3]) -> Self {
        Self {
            center: std::array::from_fn(|i| (a[i] + b[i]) * 0.5),
            radius: norm2(&sub(&a, &b)).sqrt() * 0.5,
        }
    }

    pub fn expanded(mut self, discovery: S1ChordAngle) -> Self {
        // Discovery allows for the final distance test. Allow also for
        // normalization and rounding both centers, radii and their gap.
        if discovery == S1ChordAngle::straight() {
            self.radius = f64::INFINITY;
        } else {
            self.radius += discovery.length2().sqrt().next_up() + 4096.0 * f64::EPSILON;
        }
        self
    }

    #[inline]
    pub fn disjoint(&self, other: &Self) -> bool {
        let sum = self.radius + other.radius;
        norm2(&sub(&self.center, &other.center)) > sum * sum
    }
}

// With normalized inputs the interior error is below 20 epsilons (see
// discovery_error). For endpoints, allow four epsilons for the product
// of the two lengths and 2.5 for arithmetic, times a squared chord of at
// most four. Use the same absolute allowance on both sides of the test.
const DISTANCE_ERROR: f64 = 32.0 * f64::EPSILON;

#[derive(Clone, Copy)]
pub(super) struct Bounds {
    pub discovery: S1ChordAngle,
    pub limit: f64,
}

impl Bounds {
    pub fn new(distance: S1ChordAngle) -> Self {
        Self {
            discovery: discovery_distance(distance),
            // Leave room for the final edge pair calculation to round up.
            limit: (distance.length2() - DISTANCE_ERROR).next_down(),
        }
    }

    pub fn acceptance(self, radius: S1ChordAngle) -> Option<Acceptance> {
        (radius.length2() <= self.limit).then_some(Acceptance {
            radius,
            limit: self.limit,
        })
    }
}

pub(super) struct Acceptance {
    radius: S1ChordAngle,
    limit: f64,
}

impl Acceptance {
    pub fn covers(&self, measured: S1ChordAngle) -> bool {
        // The center distance can round down. Add the radius as an
        // angle, not a squared chord. A sum saturated at PI cannot pass.
        measured.length2() <= self.limit
            && add_upper(expand(measured, DISTANCE_ERROR), self.radius).length2() <= self.limit
    }
}

pub(super) fn edge_candidate(
    point: &[f64; 3],
    a: &[f64; 3],
    b: &[f64; 3],
    threshold: S1ChordAngle,
) -> Option<S1ChordAngle> {
    let mut distance = S1ChordAngle::infinity();
    update_min_distance(point, a, b, &mut distance);
    debug_assert!(!distance.is_special());
    // Only an overestimate needs correction. The error bound increases up to 60 degrees;
    // beyond that discovery_error bounds the whole interval below the computed distance.
    // Subtract the squared-chord error, not another angle, and round down once more.
    let lower = distance
        .plus_error(-discovery_error(distance))
        .predecessor();
    (lower <= threshold).then_some(distance)
}

pub(super) fn search_threshold(
    distance: S1ChordAngle,
    first_radius: S1ChordAngle,
    second_radius: S1ChordAngle,
) -> f64 {
    // distance is already widened for the final edge-pair comparison.
    // Adding squared chord lengths would underestimate the sum of the angles.
    let sum = add_upper(add_upper(distance, first_radius), second_radius);
    let threshold = expand(sum, sum.get_s2point_constructor_max_error());
    if threshold == S1ChordAngle::straight() {
        // Squared coordinate distances can round above four.
        return f64::INFINITY;
    }
    threshold.length2()
}

fn discovery_error(distance: S1ChordAngle) -> f64 {
    let error = get_update_min_distance_max_error(distance);
    if distance.length2() <= 1.0 {
        // Up to 60 degrees the primitive's error bound is increasing, so its value at D
        // bounds every computed distance that could pass the final <= D comparison.
        return error;
    }
    // The interior-distance bound eventually decreases, then drops to zero at 90 degrees.
    // With a, b in [0, 1] and a^2 = b * (2 - b), its expression is at most
    // (2.5 + 2 * sqrt(3)) + 8.5 + (2 + 2 * sqrt(3) / 3) + 6.5 / 4 < 20, times epsilon,
    // plus an O(epsilon^2) term. The point-distance bound is at most 18 epsilon + 16 epsilon^2.
    // 32 epsilon covers both bounds, including rounding. Keep the smaller bound for distances
    // up to 60 degrees so small distance queries do not search unnecessarily large areas.
    error.max(32.0 * f64::EPSILON)
}

pub(super) fn xyz<P: AsRef<[f64]>>(point: &P) -> [f64; 3] {
    let p = point.as_ref();
    [p[0], p[1], p[2]]
}

/// Enclose the padded cell around the cell's own center. These cells
/// are convex and lie in a hemisphere, so a cap containing their corners contains their edges
/// and interior. S2Cell::get_cap_bound uses a different center and cannot supply this radius.
pub(super) fn cell_radius<S: Surface>(id: S2CellId) -> S1ChordAngle {
    let center = xyz(&S::cell_center(id));
    let cell = S2PaddedCell::<S>::new(id, S::CELL_PADDING);
    let mut radius = S1ChordAngle::zero();
    for k in 0..4 {
        let uv = cell.bound().get_vertex(k);
        let vertex = xyz(&S::face_uv_to_point(id.face(), uv[0], uv[1]));
        let distance = S1ChordAngle::from_points(&center, &vertex);
        radius = radius.max(expand(
            distance,
            distance.get_s2point_constructor_max_error(),
        ));
    }
    radius
}

// A listed edge may lie just beyond the computed padded corners. Allow
// 2^-40 radians for rounding the corners and clipping (less than nine
// epsilons per UV coordinate). The face map does not increase distances.
// Use this radius for rejection as well as acceptance. An ancestor can
// rule out a query edge for every descendant's padded rectangle, even
// though the spherical caps themselves need not nest. A shared side
// uses the same grid coordinate and padding at both levels. Other
// sides differ by at least one leaf width.
pub(super) fn support_radius<S: Surface>(id: S2CellId) -> S1ChordAngle {
    add_upper(
        cell_radius::<S>(id),
        S1ChordAngle::from_radians(4096.0 * f64::EPSILON),
    )
}

fn expand(angle: S1ChordAngle, error: f64) -> S1ChordAngle {
    // S1ChordAngle addition requires finite inputs, including at PI.
    S1ChordAngle::from_length2((angle.length2() + error.next_up()).next_up())
}

pub(super) fn add_upper(a: S1ChordAngle, b: S1ChordAngle) -> S1ChordAngle {
    let sum = a + b;
    expand(sum, RELATIVE_SUM_ERROR * sum.length2())
}

#[cfg(test)]
mod tests {
    use num_rational::BigRational;

    use super::*;
    use crate::spatial::s2edge_distances::update_edge_pair_min_distance;
    use crate::spatial::sphere::Sphere;

    fn edge_is_farther(
        point: &[f64; 3],
        a: &[f64; 3],
        b: &[f64; 3],
        threshold: S1ChordAngle,
    ) -> bool {
        edge_candidate(point, a, b, threshold).is_none()
    }

    #[test]
    fn test_acceptance_encloses_unrounded_corner_directions() {
        use crate::spatial::s2coords::face_uv_to_xyz;
        use crate::spatial::s2edge_clipping::{EDGE_CLIP_ERROR_UV_COORD, FACE_CLIP_ERROR_UV_COORD};

        let id = S2CellId(0x9fed71fb2db00000);
        let center = Sphere::cell_center(id);
        let radius = cell_radius::<Sphere>(id);
        let test = Bounds::new(S1ChordAngle::right())
            .acceptance(support_radius::<Sphere>(id))
            .unwrap();
        let dot = |a: [f64; 3], b: [f64; 3]| -> BigRational {
            a.into_iter()
                .zip(b)
                .map(|(x, y)| {
                    BigRational::from_float(x).unwrap() * BigRational::from_float(y).unwrap()
                })
                .sum()
        };
        let error = FACE_CLIP_ERROR_UV_COORD + EDGE_CLIP_ERROR_UV_COORD;
        for padding in [Sphere::CELL_PADDING, Sphere::CELL_PADDING + error] {
            let cell = S2PaddedCell::<Sphere>::new(id, padding);
            for i in 0..4 {
                let uv = cell.bound().get_vertex(i);
                let corner = face_uv_to_xyz(id.face(), uv[0], uv[1]);
                // Compare cosines without rounding the normalized corner.
                let inside = |r: S1ChordAngle| {
                    let two = BigRational::from_integer(2.into());
                    let d = BigRational::from_float(r.length2()).unwrap();
                    (dot(center, corner) * &two).pow(2)
                        >= (two - d).pow(2) * dot(center, center) * dot(corner, corner)
                };
                assert!(inside(test.radius));
                if i == 0 && padding == Sphere::CELL_PADDING {
                    assert!(!inside(radius));
                }
            }
        }
    }

    #[test]
    fn test_acceptance_leaves_the_margin_for_the_rim() {
        let tiny = Bounds::new(S1ChordAngle::from_radians(1e-8));
        assert!(tiny.acceptance(S1ChordAngle::zero()).is_none());
        let radius = S1ChordAngle::from_radians(0.01);
        let straight = Bounds::new(S1ChordAngle::straight())
            .acceptance(radius)
            .unwrap();
        assert!(!straight.covers(S1ChordAngle::from_radians(std::f64::consts::PI - 0.005)));
        let test = Bounds::new(S1ChordAngle::from_radians(0.04))
            .acceptance(radius)
            .unwrap();
        assert!(test.covers(S1ChordAngle::from_radians(0.029)));
        assert!(!test.covers(S1ChordAngle::from_radians(0.03).predecessor()));
    }

    #[test]
    fn test_padded_leaf_bounds_fit_every_ancestor() {
        for face in 0..6 {
            for (u, v) in [(0.0, 0.0), (-1.0, 1.0), (0.7, -0.7), (1.0, 1.0)] {
                let leaf = Sphere::cell_id_from_point(&Sphere::face_uv_to_point(face, u, v));
                for level in 1..=30 {
                    let id = leaf.parent(level);
                    let bounds = S2PaddedCell::<Sphere>::new(id, Sphere::CELL_PADDING).bound();
                    for ancestor in 0..level {
                        let parent =
                            S2PaddedCell::<Sphere>::new(id.parent(ancestor), Sphere::CELL_PADDING)
                                .bound();
                        for axis in 0..2 {
                            assert!(parent[axis].lo() <= bounds[axis].lo());
                            assert!(parent[axis].hi() >= bounds[axis].hi());
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn test_radius_uses_the_cell_center() {
        let mut ids = vec![S2CellId(0x0555350000000000)];
        for face in 0..6 {
            for level in [0, 1, 8, 17, 30] {
                for (u, v) in [(0.0, 0.0), (-0.999, 0.999), (0.7, -0.7)] {
                    ids.push(
                        Sphere::cell_id_from_point(&Sphere::face_uv_to_point(face, u, v))
                            .parent(level),
                    );
                }
            }
        }
        for id in ids {
            let center = Sphere::cell_center(id);
            let radius = cell_radius::<Sphere>(id);
            let cell = S2PaddedCell::<Sphere>::new(id, Sphere::CELL_PADDING);
            for i in 0..=8 {
                for j in 0..=8 {
                    let bound = cell.bound();
                    let u = bound[0].lo() + bound[0].length() * (i as f64 / 8.0);
                    let v = bound[1].lo() + bound[1].length() * (j as f64 / 8.0);
                    let point = Sphere::face_uv_to_point(id.face(), u, v);
                    assert!(S1ChordAngle::from_points(&center, &point) <= radius);
                }
            }
        }
    }

    #[test]
    fn test_cell_points_meet_the_length_error_bound() {
        let one = BigRational::from_integer(1.into());
        let epsilon = BigRational::from_float(f64::EPSILON).unwrap();
        let u = &epsilon / BigRational::from_integer(2.into());
        let three_u = &u * BigRational::from_integer(3.into());
        let gamma3 = &three_u / (&one - &three_u);
        let two_epsilon = &epsilon * BigRational::from_integer(2.into());
        let lower = (&one - &two_epsilon).pow(2);
        let upper = (&one + &two_epsilon).pow(2);

        // Normal dot products, sqrt and division give these squared-length limits.
        let normalized_lower = (&one - &u).pow(2) / ((&one + &gamma3) * (&one + &u).pow(2));
        let normalized_upper = (&one + &u).pow(2) / ((&one - &gamma3) * (&one - &u).pow(2));
        assert!(normalized_lower >= lower);
        assert!(normalized_upper <= upper);
        let check = |point: [f64; 3]| {
            let norm: BigRational = point
                .iter()
                .map(|&coordinate| BigRational::from_float(coordinate).unwrap().pow(2))
                .sum();
            assert!(norm >= lower && norm <= upper);
        };
        for face in 0..6 {
            for level in [0, 1, 8, 17, 30] {
                for (u, v) in [(0.0, 0.0), (-0.999, 0.999), (0.7, -0.7)] {
                    let id = Sphere::cell_id_from_point(&Sphere::face_uv_to_point(face, u, v))
                        .parent(level);
                    check(Sphere::cell_center(id));
                    let cell = S2PaddedCell::<Sphere>::new(id, Sphere::CELL_PADDING);
                    for corner in 0..4 {
                        let uv = cell.bound().get_vertex(corner);
                        check(Sphere::face_uv_to_point(id.face(), uv[0], uv[1]));
                    }
                }
            }
        }
    }

    #[test]
    fn test_angle_composition_includes_the_cross_term() {
        let d = S1ChordAngle::from_radians(2000.0 / 6_371_000.0);
        let r = S1ChordAngle::from_radians(100.0 / 6_371_000.0);
        let expected = S1ChordAngle::from_radians(2200.0 / 6_371_000.0);
        assert!(add_upper(add_upper(d, r), r) >= expected);
        assert!(d.length2() + 2.0 * r.length2() < expected.length2());
        assert_eq!(
            add_upper(S1ChordAngle::straight(), r),
            S1ChordAngle::straight()
        );
    }

    #[test]
    fn test_discovery_error_bounds_all_accepted_distances() {
        // In particular, the error near 85 degrees is larger than the endpoint-only error
        // returned at 90 degrees; evaluating the latter alone is not an interval bound.
        for degrees in [60.0_f64, 70.0, 85.0, 90.0, 120.0, 180.0] {
            let limit = S1ChordAngle::from_radians(degrees.to_radians());
            let error = discovery_error(limit);
            for i in 0..=1000 {
                let accepted = S1ChordAngle::from_length2(limit.length2() * i as f64 / 1000.0);
                assert!(get_update_min_distance_max_error(accepted) <= error);
            }
        }
    }

    #[test]
    fn test_threshold_covers_mixed_cells_and_faces() {
        for first_face in 0..6 {
            for second_face in 0..6 {
                for (first_level, second_level) in [(0, 0), (0, 17), (12, 8), (17, 30), (30, 30)] {
                    let first_id = Sphere::cell_id_from_point(&Sphere::face_uv_to_point(
                        first_face, -0.7, 0.5,
                    ))
                    .parent(first_level);
                    let second_id = Sphere::cell_id_from_point(&Sphere::face_uv_to_point(
                        second_face,
                        -0.65,
                        0.55,
                    ))
                    .parent(second_level);
                    let first = S2PaddedCell::<Sphere>::new(first_id, Sphere::CELL_PADDING);
                    let second = S2PaddedCell::<Sphere>::new(second_id, Sphere::CELL_PADDING);
                    let a = Sphere::cell_center(first_id);
                    let b = Sphere::cell_center(second_id);
                    let center_distance: f64 = a.iter().zip(b).map(|(a, b)| (a - b).powi(2)).sum();
                    for i in 0..4 {
                        for j in 0..4 {
                            let uv = first.bound().get_vertex(i);
                            let p = Sphere::face_uv_to_point(first_face, uv[0], uv[1]);
                            let uv = second.bound().get_vertex(j);
                            let q = Sphere::face_uv_to_point(second_face, uv[0], uv[1]);
                            let distance = discovery_distance(S1ChordAngle::from_points(&p, &q));
                            assert!(
                                center_distance
                                    <= search_threshold(
                                        distance,
                                        cell_radius::<Sphere>(first_id),
                                        cell_radius::<Sphere>(second_id),
                                    )
                            );
                        }
                    }
                }
            }
        }
        assert_eq!(
            search_threshold(
                S1ChordAngle::straight(),
                S1ChordAngle::zero(),
                S1ChordAngle::zero(),
            ),
            f64::INFINITY
        );
    }

    #[test]
    fn test_point_edge_bound_retains_accepted_edge_pairs() {
        for stored_face in 0..6 {
            for query_face in 0..6 {
                for level in [0, 1, 8, 17, 30] {
                    let id = Sphere::cell_id_from_point(&Sphere::face_uv_to_point(
                        stored_face,
                        -0.7,
                        0.5,
                    ))
                    .parent(level);
                    let cell = S2PaddedCell::<Sphere>::new(id, Sphere::CELL_PADDING);
                    let center = Sphere::cell_center(id);
                    let radius = cell_radius::<Sphere>(id);
                    for i in 0..4 {
                        let uv = cell.bound().get_vertex(i);
                        let a = Sphere::face_uv_to_point(stored_face, uv[0], uv[1]);
                        let uv = cell.bound().get_vertex((i + 1) % 4);
                        let b = Sphere::face_uv_to_point(stored_face, uv[0], uv[1]);
                        for (u, v) in [(0.0, 0.0), (-1.0, 1.0), (0.7, -0.7)] {
                            let c = Sphere::face_uv_to_point(query_face, u, v);
                            let d = Sphere::face_uv_to_point(query_face, -u, -v);
                            let mut distance = S1ChordAngle::infinity();
                            update_edge_pair_min_distance(&a, &b, &c, &d, &mut distance);
                            assert!(!edge_is_farther(
                                &center,
                                &c,
                                &d,
                                add_upper(discovery_distance(distance), radius),
                            ));
                        }
                    }
                }
            }
        }
        let p = [1.0, 0.0, 0.0];
        assert!(!edge_is_farther(&p, &p, &p, S1ChordAngle::zero()));
        let opposite = [-1.0, 0.0, 0.0];
        assert!(!edge_is_farther(
            &p,
            &opposite,
            &opposite,
            S1ChordAngle::straight(),
        ));
        assert!(edge_is_farther(
            &p,
            &opposite,
            &opposite,
            S1ChordAngle::right(),
        ));
    }
}
