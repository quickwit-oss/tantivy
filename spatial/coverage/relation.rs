//! Closed coverage of one complete spherical value by another.
//!
//! First check every point, line and polygon boundary of the subject.
//! Along a polygon boundary the cover must supply the material side.
//! An uncovered region can still lie wholly inside the subject. Such
//! a region borders an exposed ring of the cover, so check the far
//! side of each exposed run against the subject.

use std::collections::BTreeMap;
use std::ops::Range;

use super::arc::{gaps, whole, Arc, Span, BOTH, LEFT, RIGHT};
use crate::spatial::clip_options::ClipOptions;
use crate::spatial::clipper::Clipper;
use crate::spatial::crossings::S2EdgeCrosser;
use crate::spatial::distance_bounds::xyz;
use crate::spatial::edge_provider::EdgeProvider;
use crate::spatial::geometry_set::{EdgeSet, GeometryKind};
use crate::spatial::query_edge_provider::QueryEdgeProvider;
use crate::spatial::shape_index::ShapeIndex;
use crate::spatial::shape_index_region::index_contains_point;
use crate::spatial::surface::Surface;

/// Edge indices are local to one member and skip the gaps between rings.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub struct Edge {
    pub member: u32,
    pub index: u32,
}

pub(super) type Contacts = BTreeMap<Edge, Vec<Edge>>;

pub(super) fn record(contacts: &mut Contacts, a: Edge, b: Edge) {
    contacts.entry(a).or_default().push(b);
}

pub(super) fn finish(contacts: &mut Contacts) {
    for edges in contacts.values_mut() {
        edges.sort_unstable();
        edges.dedup();
    }
}

pub struct Probe {
    side: u8,
    pieces: Vec<Span>,
}

pub(super) type Probes = BTreeMap<Edge, Probe>;

pub(super) struct Value<'a, S: Surface> {
    pub edges: &'a QueryEdgeProvider<S>,
    pub index: Option<&'a ShapeIndex>,
}

fn chain(member: u32, ends: &[usize]) -> Range<Edge> {
    Edge {
        member,
        index: ends[0] as u32,
    }..Edge {
        member,
        index: (ends[1] - 1) as u32,
    }
}

fn against(edges: &[Edge], member: u32) -> &[Edge] {
    &edges[edges.partition_point(|e| e.member < member)
        ..edges.partition_point(|e| e.member <= member)]
}

impl<S: Surface> Value<'_, S> {
    pub fn start(&self, edge: Edge) -> S::Point {
        self.edges.set.members[edge.member as usize].vertices[edge.index as usize]
    }

    fn arc(&self, edge: Edge) -> Arc {
        let (a, b) = self.edges.get_edge((0, edge.member), edge.index);
        Arc {
            a: xyz(&a),
            b: xyz(&b),
        }
    }

    // The caller has ruled out boundary contact. Only the query has a
    // fresh index. Use the original rings on the stored side.
    fn inside(&self, member: u32, point: &S::Point) -> bool {
        match self.index {
            Some(index) => index_contains_point::<S, _>(index, self.edges, (0, member), point),
            None => self.edges.set.members[member as usize].contains_point(point),
        }
    }

    fn in_area(&self, point: &S::Point) -> bool {
        self.edges
            .set
            .members
            .iter()
            .enumerate()
            .any(|(id, m)| m.closed && self.inside(id as u32, point))
    }

    // When any ring meets the carrier, an untouched shell contains it
    // and untouched holes miss it. Valid nesting gives those two facts
    // at the contact and neither can change without another contact.
    fn polygon(
        &self,
        member: u32,
        carrier: &Arc,
        start: &S::Point,
        contacts: &[Edge],
        side: u8,
        covered: &mut Vec<Span>,
    ) {
        if contacts.is_empty() {
            if self.inside(member, start) {
                covered.push(whole());
            }
            return;
        }
        let polygon = &self.edges.set.members[member as usize];
        let mut excluded = [Vec::new(), Vec::new()];
        let mut remaining = contacts;
        while let Some(first) = remaining.first() {
            let ring = polygon
                .ring_offsets
                .partition_point(|&i| i <= first.index as usize)
                - 1;
            let begin = polygon.ring_offsets[ring];
            let end = polygon.ring_offsets[ring + 1];
            let count = remaining.partition_point(|edge| (edge.index as usize) < end);
            let indices = remaining[..count]
                .iter()
                .map(|edge| edge.index as usize - begin);
            carrier.ring(&polygon.vertices[begin..end], indices, |span, disk| {
                // Each ring was normalized independently. The interior
                // of a hole is on its left, just like the shell disk.
                let outside = if ring == 0 { BOTH ^ disk } else { disk };
                for (mask, intervals) in [LEFT, RIGHT].into_iter().zip(&mut excluded) {
                    if outside & side & mask != 0 {
                        intervals.push(span.clone());
                    }
                }
                // Keep isolated contacts as cuts for the reverse walk.
                covered.push(span.start.clone()..span.start);
            });
            remaining = &remaining[count..];
        }
        for (mask, intervals) in [LEFT, RIGHT].into_iter().zip(excluded) {
            if side & mask != 0 {
                covered.extend(gaps(intervals));
            }
        }
    }

    // A line may use either side of a polygon or a coincident line
    // interval. Area coverage requires the specified material side.
    fn uncovered(
        &self,
        source: &Self,
        edge: Edge,
        contacts: &[Edge],
        side: u8,
        omit: Option<u32>,
    ) -> Vec<Span> {
        let carrier = source.arc(edge);
        let start = source.start(edge);
        let mut covered = Vec::new();
        for (id, member) in self.edges.set.members.iter().enumerate() {
            let id = id as u32;
            if Some(id) == omit || member.vertices.is_empty() {
                continue;
            }
            let incident = against(contacts, id);
            if member.closed {
                self.polygon(id, &carrier, &start, incident, side, &mut covered);
            } else if side == BOTH && member.kind == GeometryKind::LineString {
                for &other in incident {
                    covered.extend(carrier.overlap(&self.arc(other)));
                }
            }
        }
        gaps(covered)
    }

    fn forward(&self, subject: &Self, id: u32, member: &EdgeSet<S>, contacts: &Contacts) -> bool {
        if member.kind == GeometryKind::Point {
            return contacts.contains_key(&Edge {
                member: id,
                index: 0,
            }) || self.in_area(&member.vertices[0]);
        }
        for (ring, ends) in member.ring_offsets.windows(2).enumerate() {
            if ends[0] == ends[1] {
                continue;
            }
            let mut touched = contacts.range(chain(id, ends)).peekable();
            if touched.peek().is_none() {
                if !self.in_area(&member.vertices[ends[0]]) {
                    return false;
                }
                continue;
            }
            let side = if !member.closed {
                BOTH
            } else if ring == 0 {
                LEFT
            } else {
                RIGHT
            };
            // A contact at a vertex belongs to both adjacent edges.
            // A run of untouched edges therefore stays on the same
            // side as the adjoining tested interval of this chain.
            for (&edge, others) in touched {
                if !self.uncovered(subject, edge, others, side, None).is_empty() {
                    return false;
                }
            }
        }
        true
    }

    // Only boundaries of different polygons can hide part of a ring
    // in the union. Look for those contacts over the whole value.
    fn self_contacts(&self) -> Contacts {
        let mut contacts = Contacts::new();
        if self.edges.set.members.iter().filter(|m| m.closed).count() < 2 {
            return contacts;
        }
        let stored;
        let index = match self.index {
            Some(index) => index,
            None => {
                stored = Clipper::new(ClipOptions::default())
                    .build(std::slice::from_ref(&self.edges.set));
                &stored
            }
        };
        for cell in &index.cells {
            for (i, left) in cell.shapes.iter().enumerate() {
                let u = left.geometry_id.1;
                if !self.edges.set.members[u as usize].closed {
                    continue;
                }
                for right in &cell.shapes[i + 1..] {
                    let v = right.geometry_id.1;
                    if !self.edges.set.members[v as usize].closed {
                        continue;
                    }
                    for &index in &left.edge_indices {
                        let edge = Edge { member: u, index };
                        let ab = self.arc(edge);
                        let crosser = S2EdgeCrosser::new(&ab.a, &ab.b);
                        for &index in &right.edge_indices {
                            let other = Edge { member: v, index };
                            let cd = self.arc(other);
                            if crosser.intersects(&cd.a, &cd.b) {
                                record(&mut contacts, edge, other);
                                record(&mut contacts, other, edge);
                            }
                        }
                    }
                }
            }
        }
        finish(&mut contacts);
        contacts
    }

    // Once the subject boundary is covered, each open component of
    // the complement lies wholly inside or outside the subject. Every
    // such component borders the far side of an exposed ring interval.
    // Inspect both sides of each cut along a ring, or one edge if no
    // other polygon meets that ring.
    pub fn probes(&self) -> Probes {
        let contacts = self.self_contacts();
        let mut probes = Probes::new();
        for (id, m) in self.edges.set.members.iter().enumerate() {
            if !m.closed {
                continue;
            }
            let id = id as u32;
            for (ring, ends) in m.ring_offsets.windows(2).enumerate() {
                if ends[0] == ends[1] {
                    continue;
                }
                let side = if ring == 0 { RIGHT } else { LEFT };
                let mut add = |edge, others: &[Edge]| {
                    let pieces = self.uncovered(self, edge, others, side, Some(id));
                    if !pieces.is_empty() {
                        probes.insert(edge, Probe { side, pieces });
                    }
                };
                let range = chain(id, ends);
                let mut cuts = contacts.range(range.clone()).peekable();
                if cuts.peek().is_none() {
                    add(range.start, &[]);
                } else {
                    for (&edge, others) in cuts {
                        add(edge, others);
                    }
                }
            }
        }
        probes
    }

    fn encloses(&self, cover: &Self, edge: Edge, probe: &Probe, contacts: &[Edge]) -> bool {
        let carrier = cover.arc(edge);
        let start = cover.start(edge);
        let mut inside = Vec::new();
        for (id, member) in self.edges.set.members.iter().enumerate() {
            if !member.closed || member.vertices.is_empty() {
                continue;
            }
            let id = id as u32;
            inside.clear();
            self.polygon(
                id,
                &carrier,
                &start,
                against(contacts, id),
                probe.side,
                &mut inside,
            );
            if inside.iter().any(|span| {
                !span.is_empty()
                    && probe
                        .pieces
                        .iter()
                        .any(|piece| span.start < piece.end && piece.start < span.end)
            }) {
                return true;
            }
        }
        false
    }

    pub fn covers(
        &self,
        subject: &Self,
        contacts: &Contacts,
        prepared: Option<(&Probes, &[Edge])>,
    ) -> bool {
        let mut nonempty = false;
        let mut area = false;
        for (id, member) in subject.edges.set.members.iter().enumerate() {
            if member.vertices.is_empty() {
                continue;
            }
            nonempty = true;
            area |= member.closed;
            if !self.forward(subject, id as u32, member, contacts) {
                return false;
            }
        }
        if !area {
            return nonempty;
        }
        // The map visits subject edges in order, so the reverse
        // lists are already sorted by member and edge.
        let mut reverse = Contacts::new();
        for (&edge, others) in contacts {
            for &other in others {
                record(&mut reverse, other, edge);
            }
        }
        let clear = |edge, probe: &Probe| {
            let incident = reverse.get(&edge).map_or(&[][..], Vec::as_slice);
            !subject.encloses(self, edge, probe, incident)
        };
        match prepared {
            Some((probes, nominated)) => nominated.iter().all(|&edge| clear(edge, &probes[&edge])),
            None => self
                .probes()
                .iter()
                .all(|(&edge, probe)| clear(edge, probe)),
        }
    }
}
