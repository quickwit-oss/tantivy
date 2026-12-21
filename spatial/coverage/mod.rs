//! Discover possible values through the cell index. Only the complete
//! value relation can admit a document.

mod arc;
mod relation;

use common::BitSet;
use rustc_hash::FxHashMap;

use self::relation::{finish, record, Contacts, Edge, Probes, Value};
use super::cell_index_reader::CellIndexReader;
use super::clip_options::ClipOptions;
use super::clipper::Clipper;
use super::covering::{covering_contains_center, covering_split, CoveringCell};
use super::crossings::S2EdgeCrosser;
use super::distance_bounds::xyz;
use super::edge_provider::EdgeProvider;
use super::edge_resolver::EdgeResolver;
use super::geometry_set::GeometrySet;
use super::plane::query::PlaneQuery;
use super::plane::Predicate;
use super::query_edge_provider::QueryEdgeProvider;
use super::s2cell_id::S2CellId;
use super::s2padded_cell::S2PaddedCell;
use super::shape_index::ShapeIndex;
use super::surface::Surface;

pub(super) enum Coverage<S: Surface> {
    Plane(PlaneQuery, Predicate),
    Sphere {
        edges: QueryEdgeProvider<S>,
        index: ShapeIndex,
        // Only CoveredBy has the covering value at preparation time.
        probes: Option<Probes>,
    },
}

impl<S: Surface> Coverage<S> {
    pub fn new(set: GeometrySet<S>, predicate: Predicate) -> Self {
        if let Some(plane) = PlaneQuery::prepare(&set) {
            return Self::Plane(plane, predicate);
        }
        let index = Clipper::new(ClipOptions::default()).build(std::slice::from_ref(&set));
        let edges = QueryEdgeProvider { set };
        let probes = matches!(predicate, Predicate::CoveredBy).then(|| {
            Value {
                edges: &edges,
                index: Some(&index),
            }
            .probes()
        });
        Self::Sphere {
            edges,
            index,
            probes,
        }
    }

    pub fn search(
        &self,
        reader: &CellIndexReader<'_>,
        filter: Option<&BitSet>,
        resolver: &EdgeResolver<'_, S>,
        max_doc: u32,
    ) -> BitSet {
        let (edges, index, probes) = match self {
            Self::Plane(plane, predicate) => {
                return plane.search(reader, filter, resolver, max_doc, *predicate, false)
            }
            Self::Sphere {
                edges,
                index,
                probes,
            } => (edges, index, probes),
        };
        let mut hits = BitSet::with_max_value(max_doc);
        let Some(vertex) = edges.set.members.iter().find_map(|m| m.vertices.first()) else {
            return hits;
        };
        let query = Value {
            edges,
            index: Some(index),
        };
        let mut walk = Walk {
            reader,
            resolver,
            filter,
            edges,
            covered_by: probes.is_some(),
            heads: BitSet::with_max_value(resolver.geometry_count(0)),
            contacts: FxHashMap::default(),
        };

        // A stored cover must contain this vertex, possibly on its
        // boundary. A cell lookup nominates it without deciding ownership.
        if !walk.covered_by {
            let Some(cell) = reader.find(S::cell_id_from_point(vertex)) else {
                return hits;
            };
            for shape in cell.shapes {
                let entry = resolver.locate(shape.geometry_id);
                if filter.is_none_or(|f| f.contains(entry.doc_id)) {
                    walk.heads.insert(entry.head);
                }
            }
            if walk.heads.len() == 0 {
                return hits;
            }
        }
        walk.collect(index);
        let mut reverse = FxHashMap::<u32, Vec<Edge>>::default();
        if let Some(probes) = probes {
            // A probe can begin between two proper crossings. If its
            // carrier starts outside the subject and reaches the subject,
            // it must meet the boundary somewhere along the way.
            for &edge in probes.keys() {
                if let Some(cell) = reader.find(S::cell_id_from_point(&query.start(edge))) {
                    for shape in cell.shapes {
                        let entry = resolver.locate(shape.geometry_id);
                        if entry.closed && walk.heads.contains(entry.head) {
                            reverse.entry(entry.head).or_default().push(edge);
                        }
                    }
                }
            }
            for (&head, contacts) in &walk.contacts {
                for edge in contacts.values().flatten() {
                    if probes.contains_key(edge) {
                        reverse.entry(head).or_default().push(*edge);
                    }
                }
            }
        }

        let heads = &walk.heads;
        let candidates = (0..heads.max_value().div_ceil(64)).flat_map(|bucket| {
            heads
                .tinyset(bucket)
                .into_iter()
                .map(move |bit| bucket * 64 + bit)
        });
        for head in candidates {
            let doc = resolver.doc_id_for((0, head));
            if hits.contains(doc) {
                continue;
            }
            let (_, set) = resolver.read_geometry_set((0, head));
            let stored_edges = QueryEdgeProvider { set };
            let stored = Value {
                edges: &stored_edges,
                index: None,
            };
            let mut contacts = walk.contacts.remove(&head).unwrap_or_default();
            finish(&mut contacts);
            let matched = if let Some(probes) = probes {
                let mut nominated = reverse.remove(&head).unwrap_or_default();
                nominated.sort_unstable();
                nominated.dedup();
                query.covers(&stored, &contacts, Some((probes, &nominated)))
            } else {
                stored.covers(&query, &contacts, None)
            };
            if matched {
                hits.insert(doc);
            }
        }
        hits
    }
}

struct Walk<'a, 'b, S: Surface> {
    reader: &'a CellIndexReader<'b>,
    resolver: &'a EdgeResolver<'b, S>,
    filter: Option<&'a BitSet>,
    edges: &'a QueryEdgeProvider<S>,
    covered_by: bool,
    heads: BitSet,
    contacts: FxHashMap<u32, Contacts>,
}

impl<S: Surface> Walk<'_, '_, S> {
    fn collect(&mut self, index: &ShapeIndex) {
        let mut stack = Vec::new();
        for cell in &index.cells {
            let (start, end) =
                self.reader
                    .range_for_cell(cell.cell_id, 0, self.reader.cell_count());
            if start == end {
                continue;
            }
            for shape in &cell.shapes {
                if shape.edge_indices.is_empty() && !self.covered_by {
                    continue;
                }
                stack.push((
                    shape.geometry_id,
                    CoveringCell {
                        pcell: S2PaddedCell::<S>::new(cell.cell_id, S::CELL_PADDING),
                        query_edges: shape.edge_indices.clone(),
                        contains_center: self.covered_by && shape.contains_center,
                        index_start: start,
                        index_end: end,
                        first_index_level: self.reader.cell_id_at(start).level(),
                    },
                ));
            }
        }
        while let Some((id, entry)) = stack.pop() {
            let get_edge = |i| self.edges.get_edge(id, i);
            if !entry.query_edges.is_empty() && entry.pcell.level() < entry.first_index_level {
                let start_for_cell = |cell: S2CellId, lo, hi| {
                    let start = self.reader.start_for_cell(cell, lo, hi);
                    (
                        start,
                        if start < hi {
                            self.reader.cell_id_at(start).level()
                        } else {
                            0
                        },
                    )
                };
                let mut children = covering_split(&entry, &get_edge, &start_for_cell);
                let member = self.edges.get_edge_set(id);
                if self.covered_by && member.closed {
                    covering_contains_center(
                        &entry.pcell.get_center(),
                        &mut children,
                        &get_edge,
                        &|p| member.contains_point(p),
                    );
                }
                stack.extend(children.into_iter().map(|child| (id, child)));
                continue;
            }

            // A covered value has at least one edge occurrence in an
            // occupied query cell, including an edge-free query interior.
            // A center-only stored listing says nothing about its extent.
            for pos in entry.index_start..entry.index_end {
                for clipped in self.reader.cell_at(pos).shapes {
                    if clipped.edge_indices.is_empty() {
                        continue;
                    }
                    let located = self.resolver.locate(clipped.geometry_id);
                    let head = located.head;
                    if self.covered_by {
                        if self.filter.is_some_and(|f| !f.contains(located.doc_id)) {
                            continue;
                        }
                        self.heads.insert(head);
                    } else if !self.heads.contains(head) {
                        continue;
                    }
                    if entry.query_edges.is_empty() {
                        continue;
                    }
                    for index in clipped.edge_indices {
                        let (a, b) = located.edge(index);
                        let crosser = S2EdgeCrosser::new(&xyz(&a), &xyz(&b));
                        for &query_index in &entry.query_edges {
                            let (c, d) = get_edge(query_index);
                            if crosser.intersects(&xyz(&c), &xyz(&d)) {
                                let stored = Edge {
                                    member: clipped.geometry_id.1 - head,
                                    index,
                                };
                                let query = Edge {
                                    member: id.1,
                                    index: query_index,
                                };
                                let contacts = self.contacts.entry(head).or_default();
                                if self.covered_by {
                                    record(contacts, stored, query);
                                } else {
                                    record(contacts, query, stored);
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "../tests/coverage_tests.rs"]
mod tests;
