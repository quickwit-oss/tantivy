//! Locations along an original minor arc and the disk on either side of it.

use std::ops::Range;

use num_rational::BigRational;
use num_traits::{One, Signed, Zero};

use crate::spatial::crossings::{side, S2EdgeCrosser};
use crate::spatial::distance_bounds::xyz;
use crate::spatial::exact::{exact_cross, exact_dot, to_exact};
use crate::spatial::math::cross;

type Point = [f64; 3];
pub(super) type Span = Range<BigRational>;
pub(super) const LEFT: u8 = 1;
pub(super) const RIGHT: u8 = 2;
pub(super) const BOTH: u8 = LEFT | RIGHT;

pub(super) fn whole() -> Span {
    BigRational::zero()..BigRational::one()
}

// An isolated cut splits a run even when neither adjacent interval
// is covered. Two touching polygons can pinch the exterior in two.
pub(super) fn gaps(mut intervals: Vec<Span>) -> Vec<Span> {
    intervals.sort_unstable_by(|a, b| a.start.cmp(&b.start));
    let mut start = BigRational::zero();
    let mut gaps = Vec::new();
    for interval in intervals {
        if start < interval.start {
            gaps.push(start.clone()..interval.start);
        }
        start = start.max(interval.end);
    }
    if start < BigRational::one() {
        gaps.push(start..BigRational::one());
    }
    gaps
}

fn orientation(a: &Point, b: &Point, c: &Point) -> i32 {
    side(a, b, c, &cross(a, b))
}

// The normals are parallel. Compare one nonzero coordinate to tell
// whether the two arcs run in the same direction.
fn aligned(a: &Point, b: &Point, c: &Point, d: &Point) -> bool {
    let ab = exact_cross(&to_exact(a), &to_exact(b));
    let cd = exact_cross(&to_exact(c), &to_exact(d));
    ab.iter()
        .zip(cd)
        .any(|(x, y)| !x.is_zero() && x.is_positive() == y.is_positive())
}

// At V the disk runs counterclockwise from the outgoing ray to
// the ray back to the previous vertex. A coincident ray has disk
// on just one side. A straight subdivision has a half disk.
fn wedge(prev: &Point, v: &Point, next: &Point, to: &Point) -> u8 {
    let outgoing = orientation(v, next, to);
    if outgoing == 0 && aligned(v, next, v, to) {
        return LEFT;
    }
    let incoming = orientation(v, to, prev);
    if incoming == 0 && aligned(v, prev, v, to) {
        return RIGHT;
    }
    let inside = match orientation(v, next, prev) {
        1 => outgoing > 0 && incoming > 0,
        -1 => outgoing > 0 || incoming > 0,
        _ => outgoing > 0,
    };
    if inside {
        BOTH
    } else {
        0
    }
}

fn reverse(bits: u8) -> u8 {
    ((bits & LEFT) << 1) | ((bits & RIGHT) >> 1)
}

struct Event {
    position: BigRational,
    before: u8,
    after: u8,
}

pub(super) struct Arc {
    pub a: Point,
    pub b: Point,
}

impl Arc {
    // For P in the direction uA + vB, v/(u+v) increases from zero
    // to one. P x B and A x P give the two coefficients in units
    // of A x B. No normalization of P is needed.
    fn position(&self, p: &Point) -> Option<BigRational> {
        if *p == self.a {
            return Some(BigRational::zero());
        }
        if *p == self.b {
            return Some(BigRational::one());
        }
        if !S2EdgeCrosser::new(&self.a, &self.b).intersects(p, p) {
            return None;
        }
        let p = to_exact(p);
        let u = exact_cross(&p, &to_exact(&self.b));
        let v = exact_cross(&to_exact(&self.a), &p);
        u.into_iter().zip(v).find_map(|(u, v)| {
            let sum = u + &v;
            (!sum.is_zero()).then(|| v / sum)
        })
    }

    pub fn overlap(&self, other: &Arc) -> Option<Span> {
        if orientation(&self.a, &self.b, &other.a) != 0
            || orientation(&self.a, &self.b, &other.b) != 0
        {
            return None;
        }
        let mut ends = Vec::new();
        ends.extend(self.position(&other.a));
        ends.extend(self.position(&other.b));
        if other.position(&self.a).is_some() {
            ends.push(BigRational::zero());
        }
        if other.position(&self.b).is_some() {
            ends.push(BigRational::one());
        }
        ends.sort_unstable();
        ends.dedup();
        (ends.len() == 2).then(|| ends[0].clone()..ends[1].clone())
    }

    // CD is known to meet AB. A vertex event uses both adjacent
    // edges of its own ring, including at the repeated closing vertex.
    fn events<P: AsRef<[f64]>>(&self, ring: &[P], edge: usize, events: &mut Vec<Event>) {
        let n = ring.len() - 1;
        let mut vertex = false;
        for i in [edge, (edge + 1) % n] {
            let v = xyz(&ring[i]);
            if let Some(position) = self.position(&v) {
                vertex = true;
                let prev = xyz(&ring[(i + n - 1) % n]);
                let next = xyz(&ring[(i + 1) % n]);
                let before = if position.is_zero() {
                    0
                } else {
                    reverse(wedge(&prev, &v, &next, &self.a))
                };
                let after = if position.is_one() {
                    0
                } else {
                    wedge(&prev, &v, &next, &self.b)
                };
                events.push(Event {
                    position,
                    before,
                    after,
                });
            }
        }
        if vertex {
            return;
        }

        // Neither end of CD lies on AB. Either CD contains all of
        // AB, or its plane cuts AB once, possibly at an endpoint.
        let c = xyz(&ring[edge]);
        let d = xyz(&ring[edge + 1]);
        let a = orientation(&c, &d, &self.a);
        let b = orientation(&c, &d, &self.b);
        if a == 0 && b == 0 {
            let after = if aligned(&self.a, &self.b, &c, &d) {
                LEFT
            } else {
                RIGHT
            };
            events.push(Event {
                position: BigRational::zero(),
                before: 0,
                after,
            });
            return;
        }
        let position = if a == 0 {
            BigRational::zero()
        } else if b == 0 {
            BigRational::one()
        } else {
            // Solve (uA + vB) . (C x D) = 0. The endpoint
            // determinants have opposite signs.
            let normal = exact_cross(&to_exact(&c), &to_exact(&d));
            let u = exact_dot(&to_exact(&self.b), &normal).abs();
            let v = exact_dot(&to_exact(&self.a), &normal).abs();
            &v / (u + &v)
        };
        events.push(Event {
            position,
            before: if a > 0 { BOTH } else { 0 },
            after: if b > 0 { BOTH } else { 0 },
        });
    }

    // Read the first interval looking backwards from the first
    // contact. Each later interval starts with a new absolute state.
    pub fn ring<P: AsRef<[f64]>>(
        &self,
        ring: &[P],
        edges: impl Iterator<Item = usize>,
        mut visit: impl FnMut(Span, u8),
    ) {
        let mut events = Vec::new();
        for edge in edges {
            self.events(ring, edge, &mut events);
        }
        events.sort_unstable_by(|a, b| a.position.cmp(&b.position));
        events.dedup_by(|a, b| a.position == b.position);
        let mut start = BigRational::zero();
        let mut sides = events
            .first()
            .expect("a ring meeting the carrier must have a contact event")
            .before;
        for event in events {
            if start < event.position {
                debug_assert_eq!(sides, event.before);
                visit(start..event.position.clone(), sides);
            }
            start = event.position;
            sides = event.after;
        }
        if !start.is_one() {
            visit(start..BigRational::one(), sides);
        }
    }
}
