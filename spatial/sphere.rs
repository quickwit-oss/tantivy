//! Implementation of a unit sphere surface.

use std::sync::LazyLock;

use crate::spatial::containment::{
    brute_force_contains, brute_force_contains_source, compute_origin_inside,
    compute_origin_inside_source,
};
use crate::spatial::crossings::S2EdgeCrosser;
use crate::spatial::math::normalize;
use crate::spatial::s2cell_id::S2CellId;
use crate::spatial::s2coords::{
    face_uv_to_xyz, get_face, st_to_ij, uv_to_st, valid_face_xyz_to_uv, xyz_to_face_uv,
};
use crate::spatial::s2edge_clipping::clip_to_padded_face;
use crate::spatial::s2loop_measures::is_normalized;
use crate::spatial::surface::Surface;

static HILBERT_START: LazyLock<[f64; 3]> =
    LazyLock::new(|| normalize(&face_uv_to_xyz(0, -1.0, -1.0)));

/// The origin should not be a point that is commonly used in edge tests in order to avoid
/// triggering code to handle degenerate cases.  (This rules out the north and south poles.)  It
/// should also not be on the boundary of any low-level S2Cell for the same reason.
///
/// The point chosen here is about 66km from the north pole towards the East Siberian Sea.  See the
/// unittest for more details.  It is written out explicitly using floating-point literals because
/// the optimizer doesn't seem willing to evaluate Normalize() at compile time.
pub const ORIGIN: [f64; 3] = [
    -0.00999946643502502,
    0.002592454260932412,
    0.999946643502502,
    // x: -0.0099994664350250197,
    // y: 0.0025924542609324121,
    // z: 0.99994664350250195,
];

/// Implementation of a unit sphere surface.
#[derive(Clone)]
pub struct Sphere;

impl Surface for Sphere {
    const DIMENSIONS: usize = 3;
    type Point = [f64; 3];
    type EdgeCrosser = S2EdgeCrosser;

    fn project(lon: f64, lat: f64) -> [f64; 3] {
        let lat = lat.to_radians();
        let lon = lon.to_radians();
        let cos_lat = lat.cos();
        [cos_lat * lon.cos(), cos_lat * lon.sin(), lat.sin()]
    }

    #[inline]
    fn hilbert_start() -> Self::Point {
        *HILBERT_START
    }

    fn normalize_ring(ring: &mut Vec<Self::Point>) {
        if !is_normalized(ring) {
            ring.reverse();
        }
    }

    #[inline]
    fn point_from_le_bytes(bytes: &[u8]) -> Self::Point {
        let mut point = [0.0f64; 3];
        for i in 0..3 {
            point[i] = f64::from_le_bytes(bytes[i * 8..(i + 1) * 8].try_into().unwrap());
        }
        point
    }

    #[inline]
    fn edge_length(a: &Self::Point, b: &Self::Point) -> f64 {
        ((a[0] - b[0]).powi(2) + (a[1] - b[1]).powi(2) + (a[2] - b[2]).powi(2)).sqrt()
    }

    #[inline]
    fn origin_inside(ring: &[Self::Point]) -> bool {
        compute_origin_inside(ring)
    }

    fn origin_inside_source<F>(len: usize, vertex: F) -> bool
    where F: Fn(usize) -> Self::Point {
        compute_origin_inside_source(len, vertex)
    }

    const CELL_PADDING: f64 = crate::spatial::clipper::CELL_PADDING;

    const FACE_COUNT: i32 = 6;

    #[inline]
    fn get_face(point: &Self::Point) -> i32 {
        get_face(point)
    }

    #[inline]
    fn point_to_face_uv(face: i32, point: &Self::Point) -> (f64, f64) {
        valid_face_xyz_to_uv(face, point)
    }

    #[inline]
    fn face_uv_to_point(face: i32, u: f64, v: f64) -> Self::Point {
        normalize(&face_uv_to_xyz(face, u, v))
    }

    #[inline]
    fn clip_to_face(
        v0: &Self::Point,
        v1: &Self::Point,
        face: i32,
        padding: f64,
    ) -> Option<([f64; 2], [f64; 2])> {
        clip_to_padded_face(v0, v1, face, padding)
    }

    #[inline]
    fn uv_to_st(u: f64) -> f64 {
        uv_to_st(u)
    }

    #[inline]
    fn st_to_uv(s: f64) -> f64 {
        crate::spatial::s2coords::st_to_uv(s)
    }

    #[inline]
    fn cell_id_from_point(point: &Self::Point) -> S2CellId {
        let (face, u, v) = xyz_to_face_uv(point);
        let i = st_to_ij(uv_to_st(u));
        let j = st_to_ij(uv_to_st(v));
        S2CellId::from_face_ij(face, i, j)
    }

    #[inline]
    fn contains_point(point: &Self::Point, ring: &[Self::Point], origin_inside: bool) -> bool {
        brute_force_contains(point, ring, origin_inside)
    }

    fn contains_point_source<F>(
        point: &Self::Point,
        len: usize,
        vertex: F,
        origin_inside: bool,
    ) -> bool
    where
        F: Fn(usize) -> Self::Point,
    {
        brute_force_contains_source(point, len, vertex, origin_inside)
    }
}

#[cfg(test)]
mod tests {
    use num_rational::BigRational;
    use num_traits::ToPrimitive;

    use super::*;
    use crate::spatial::s2coords::{face_uv_to_xyz, ij_to_st_min};
    use crate::spatial::s2padded_cell::S2PaddedCell;

    #[test]
    fn test_point_location_against_exact_uv() {
        let rational = |x| BigRational::from_float(x).unwrap();
        let zero = rational(0.0);
        let epsilon = rational(f64::EPSILON);
        // Division contributes eps/4, inverse projection 2*eps after forward
        // propagation, and rounded cell bounds 5*eps/6. This is not a distance tolerance.
        let bound = &epsilon * BigRational::new(37.into(), 12.into());
        let mut maximum = zero.clone();
        let mut worst = None;
        let mut count = 0;
        let mut faces = [0; 6];
        let mut observe = |point: [f64; 3]| {
            let cell = Sphere::cell_id_from_point(&point);
            let rect = S2PaddedCell::<Sphere>::new(cell, 0.0).bound();
            let [x, y, z] = point;
            let (u, v, w) = match cell.face() {
                0 => (y, z, x),
                1 => (-x, z, y),
                2 => (-x, -y, z),
                3 => (-z, -y, -x),
                4 => (-z, x, -y),
                _ => (y, x, -z),
            };
            assert!(w > 0.0);
            for (axis, numerator) in [u, v].into_iter().enumerate() {
                let exact = rational(numerator) / rational(w);
                let displacement = (rational(rect[axis].lo()) - &exact)
                    .max(&exact - rational(rect[axis].hi()))
                    .max(zero.clone());
                assert!(
                    displacement <= bound,
                    "point={point:?}, cell={:016x}, axis={axis}, error={displacement}",
                    cell.0
                );
                if displacement > maximum {
                    maximum = displacement;
                    worst = Some((point.map(f64::to_bits), cell.0, axis));
                }
            }
            count += 1;
            faces[cell.face() as usize] += 1;
        };

        let limit = 1 << 30;
        let mut indices = vec![
            0,
            1,
            2,
            127,
            1 << 20,
            1 << 28,
            (1 << 29) - 2,
            (1 << 29) - 1,
            1 << 29,
            (1 << 29) + 1,
            (1 << 29) + 2,
            3 << 28,
            limit - (1 << 20),
            limit - 128,
            limit - 2,
            limit - 1,
            limit,
        ];
        let mut state = 0x68043_u64;
        for _ in 0..32 {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            indices.push(((state >> 32) % (limit as u64 + 1)) as i32);
        }
        indices.sort_unstable();
        indices.dedup();
        let step = |mut value: f64, offset: i32| {
            for _ in 0..offset.unsigned_abs() {
                value = if offset < 0 {
                    value.next_down()
                } else {
                    value.next_up()
                };
            }
            value
        };
        for face in 0..6 {
            for &index in &indices {
                let boundary = Sphere::st_to_uv(ij_to_st_min(index));
                for offset in -2..=2 {
                    let u = step(boundary, offset);
                    let v = step(boundary, -offset);
                    for (u, v) in [(u, v), (u, -v), (u, 0.375), (0.375, u)] {
                        let point = face_uv_to_xyz(face, u, v);
                        observe(point);
                        observe(point.map(|x| x * 0.625));
                        observe(point.map(|x| x * 1.75));
                        observe(normalize(&point));
                    }
                }
            }
            for u in [0.0, -0.0] {
                for v in [0.0, -0.0] {
                    observe(face_uv_to_xyz(face, u, v));
                }
            }
        }
        assert!(faces.iter().all(|&count| count > 0));
        assert!(maximum > zero);
        let in_epsilon = maximum / epsilon;
        eprintln!(
            "point-location controls: {count} points; maximum UV displacement {} eps (exact \
             {in_epsilon}); worst {worst:?}",
            in_epsilon.to_f64().unwrap()
        );
    }
}
