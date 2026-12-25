//! Adaptive query-boundary cells for the occupied distance walk.

use super::distance::DistancePhaseStats;
use super::distance_bounds::{
    add_upper, edge_candidate, search_threshold, support_radius, xyz, Bounds,
};
use super::s1chord_angle::S1ChordAngle;
use super::s2cell_id::S2CellId;
use super::surface::Surface;

enum Contents {
    Edges(Vec<u32>),
    Children(Vec<usize>),
}

struct Node {
    center: [f64; 3],
    radius: S1ChordAngle,
    sample: [f64; 3],
    contents: Contents,
}

#[derive(Clone, Default)]
pub(super) struct Candidates {
    pub nodes: Vec<usize>,
    hint: Option<usize>,
}

pub(super) enum Decision {
    Accept,
    BeyondBoundary,
    Retain(Candidates),
}

pub(super) struct QueryTree {
    pub roots: Candidates,
    nodes: Vec<Node>,
    pub leaf_levels: [u64; 31],
}

impl QueryTree {
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    pub fn build<S: Surface>(
        mut cells: Vec<(S2CellId, Vec<u32>)>,
        get_edge: &impl Fn(u32) -> (S::Point, S::Point),
    ) -> Self {
        cells.retain(|(_, edges)| !edges.is_empty());
        assert!(cells
            .windows(2)
            .all(|pair| pair[0].0.range_max() < pair[1].0.range_min()));
        let mut tree = Self {
            roots: Candidates::default(),
            nodes: Vec::new(),
            leaf_levels: [0; 31],
        };
        let mut start = 0;
        for face in 0..6 {
            let end = start + cells[start..].partition_point(|(id, _)| id.face() == face);
            if start < end {
                let root = tree.build_range::<S>(&mut cells, start, end, get_edge);
                tree.roots.nodes.push(root);
            }
            start = end;
        }
        assert_eq!(start, cells.len());
        tree
    }

    fn build_range<S: Surface>(
        &mut self,
        cells: &mut [(S2CellId, Vec<u32>)],
        start: usize,
        end: usize,
        get_edge: &impl Fn(u32) -> (S::Point, S::Point),
    ) -> usize {
        let first = cells[start].0;
        let level = first.common_ancestor_level(cells[end - 1].0);
        assert!(level >= 0);
        let id = first.parent(level as i32);
        let center = xyz(&S::cell_center(id));
        let contents = if end - start == 1 {
            self.leaf_levels[id.level() as usize] += 1;
            let mut edges = std::mem::take(&mut cells[start].1);
            edges.sort_unstable();
            edges.dedup();
            Contents::Edges(edges)
        } else {
            let mut children = Vec::new();
            let mut cursor = start;
            for pos in 0..4 {
                let child = id.child(pos);
                let next =
                    cursor + cells[cursor..end].partition_point(|(cell, _)| child.contains(*cell));
                if cursor < next {
                    assert!(next - cursor < end - start);
                    children.push(self.build_range::<S>(cells, cursor, next, get_edge));
                }
                cursor = next;
            }
            assert_eq!(cursor, end);
            Contents::Children(children)
        };
        // A query cell center need not lie on the query. Keep an actual
        // vertex near the center, even when this node spans several cells.
        let key = |p: &[f64; 3]| S1ChordAngle::from_points(&center, p);
        let sample = match &contents {
            Contents::Edges(edges) => edges
                .iter()
                .flat_map(|&edge| {
                    let (a, b) = get_edge(edge);
                    [xyz(&a), xyz(&b)]
                })
                .min_by_key(key),
            Contents::Children(children) => children
                .iter()
                .map(|&i| self.nodes[i].sample)
                .min_by_key(key),
        }
        .unwrap();
        let index = self.nodes.len();
        self.nodes.push(Node {
            center,
            radius: support_radius::<S>(id),
            sample,
            contents,
        });
        index
    }

    /// A stored leaf forces descent to query leaves unless a single
    /// point on the query puts the entire stored range within reach.
    pub fn retain<S: Surface, const RECORD: bool>(
        &self,
        stored_cell: S2CellId,
        stored_leaf: bool,
        candidates: Candidates,
        bounds: Bounds,
        get_edge: &impl Fn(u32) -> ([f64; 3], [f64; 3]),
        stats: &mut DistancePhaseStats,
    ) -> Decision {
        let center = xyz(&S::cell_center(stored_cell));
        let radius = support_radius::<S>(stored_cell);
        let acceptance = bounds.acceptance(radius);
        let mut nearest = S1ChordAngle::infinity();
        let mut hint = candidates.hint;
        if let (Some(test), Some(index)) = (&acceptance, hint) {
            // Children inherit the vertex, not the distance from the parent.
            nearest = S1ChordAngle::from_points(&center, &self.nodes[index].sample);
            if RECORD {
                stats.hint_tests += 1;
            }
            if test.covers(nearest) {
                if RECORD {
                    stats.hint_accepts += 1;
                }
                return Decision::Accept;
            }
        }
        let edge_threshold = add_upper(bounds.discovery, radius);
        let mut pending = candidates.nodes;
        let mut retained = Vec::new();
        while let Some(index) = pending.pop() {
            let node = &self.nodes[index];
            if RECORD {
                stats.query_nodes += 1;
            }
            let center_distance: f64 = center
                .iter()
                .zip(node.center)
                .map(|(a, b)| (a - b) * (a - b))
                .sum();
            if center_distance > search_threshold(bounds.discovery, radius, node.radius) {
                if RECORD {
                    stats.query_nodes_rejected += 1;
                }
                continue;
            }
            match &node.contents {
                Contents::Edges(edges) => {
                    let possible = edges.iter().find_map(|&edge| {
                        if RECORD {
                            stats.query_edge_bounds += 1;
                        }
                        let (a, b) = get_edge(edge);
                        edge_candidate(&center, &a, &b, edge_threshold)
                    });
                    if let Some(distance) = possible {
                        // The nearest point may be far from either endpoint.
                        if let Some(test) = &acceptance {
                            if RECORD {
                                stats.edge_tests += 1;
                            }
                            if test.covers(distance) {
                                if RECORD {
                                    stats.edge_accepts += 1;
                                }
                                return Decision::Accept;
                            }
                        }
                        retained.push(index);
                    } else if RECORD {
                        stats.query_nodes_rejected += 1;
                    }
                }
                Contents::Children(children) => {
                    if let Some(test) = &acceptance {
                        let distance = S1ChordAngle::from_points(&center, &node.sample);
                        if RECORD {
                            stats.vertex_tests += 1;
                        }
                        if distance < nearest {
                            nearest = distance;
                            hint = Some(index);
                            if test.covers(distance) {
                                if RECORD {
                                    stats.vertex_accepts += 1;
                                }
                                return Decision::Accept;
                            }
                        }
                    }
                    if stored_leaf || node.radius > radius {
                        pending.extend(children.iter().rev().copied());
                    } else {
                        retained.push(index);
                    }
                }
            }
        }
        if retained.is_empty() {
            return Decision::BeyondBoundary;
        }
        Decision::Retain(Candidates {
            nodes: retained,
            hint,
        })
    }

    pub fn edge_ids(&self, leaves: &[usize], output: &mut Vec<u32>) {
        output.clear();
        for &leaf in leaves {
            let Contents::Edges(edges) = &self.nodes[leaf].contents else {
                panic!("query branch used as a leaf");
            };
            output.extend_from_slice(edges);
        }
        output.sort_unstable();
        output.dedup();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spatial::clip_options::ClipOptions;
    use crate::spatial::clipper::Clipper;
    use crate::spatial::distance_bounds::discovery_distance;
    use crate::spatial::geometry_set::GeometrySet;
    use crate::spatial::math::normalize;
    use crate::spatial::s2edge_distances::update_edge_pair_min_distance;
    use crate::spatial::sphere::Sphere;

    fn rejection_only(discovery: S1ChordAngle) -> Bounds {
        Bounds {
            discovery,
            limit: -1.0,
        }
    }

    impl Decision {
        fn retained(self) -> Candidates {
            match self {
                Self::Retain(candidates) => candidates,
                Self::BeyondBoundary => Candidates::default(),
                Self::Accept => panic!("unexpected acceptance"),
            }
        }
    }

    #[test]
    fn test_vertex_hint_is_measured_from_each_child() {
        let parent = S2CellId::from_face(0).child(0).child(1).child(2);
        let near = parent.child(0).child(0).child(0);
        let far = parent.child(3).child(3).child(3);
        let p = Sphere::cell_center(near);
        let other = S2CellId::from_face(0).child(3).child(3).child(3);
        let get_edge = |id| {
            let point = if id == 0 {
                p
            } else {
                Sphere::cell_center(other)
            };
            (point, point)
        };
        let tree = QueryTree::build::<Sphere>(vec![(near, vec![0]), (other, vec![1])], &get_edge);
        let bounds = Bounds::new(S1ChordAngle::from_radians(
            1.05 * support_radius::<Sphere>(parent).to_radians(),
        ));
        let mut stats = DistancePhaseStats::default();
        let mut classify = |cell, candidates| {
            tree.retain::<Sphere, true>(cell, false, candidates, bounds, &get_edge, &mut stats)
        };
        let candidates = classify(parent, tree.roots.clone()).retained();
        assert!(candidates.hint.is_some());
        assert!(matches!(
            classify(far, candidates.clone()),
            Decision::BeyondBoundary
        ));
        assert!(matches!(classify(near, candidates), Decision::Accept));
        assert!(matches!(
            classify(near, tree.roots.clone()),
            Decision::Accept
        ));
        assert_eq!(stats.hint_accepts, 1);
        assert_eq!(stats.vertex_accepts, 1);
    }

    #[test]
    fn test_query_tree_keeps_faces_and_coarse_leaves() {
        let cells = (0..6)
            .map(|face| (S2CellId::from_face(face), vec![face as u32, face as u32]))
            .collect();
        let get_edge = |id| {
            let point = Sphere::cell_center(S2CellId::from_face(id as i32));
            (point, point)
        };
        let tree = QueryTree::build::<Sphere>(cells, &get_edge);
        assert_eq!(tree.roots.nodes.len(), 6);
        assert_eq!(tree.nodes.len(), 6);
        assert_eq!(tree.leaf_levels[0], 6);
        for face in 0..6 {
            let cell = S2CellId::from_face(face).child(0).child(3);
            let leaves = tree
                .retain::<Sphere, false>(
                    cell,
                    true,
                    tree.roots.clone(),
                    rejection_only(S1ChordAngle::straight()),
                    &get_edge,
                    &mut DistancePhaseStats::default(),
                )
                .retained();
            let mut edges = Vec::new();
            tree.edge_ids(&leaves.nodes, &mut edges);
            assert_eq!(edges, vec![0, 1, 2, 3, 4, 5]);
        }
    }

    #[test]
    fn test_query_tree_refines_without_empty_children() {
        let face = S2CellId::from_face(0);
        let first = face.child(0).child(0);
        let last = face.child(3).child(3);
        let get_edge = |id| {
            let point = Sphere::cell_center(if id == 0 { first } else { last });
            (point, point)
        };
        let tree = QueryTree::build::<Sphere>(
            vec![
                (first, vec![0]),
                (face.child(1), Vec::new()),
                (last, vec![1]),
            ],
            &get_edge,
        );
        assert_eq!(tree.roots.nodes.len(), 1);
        assert_eq!(tree.nodes.len(), 3);
        assert_eq!(tree.leaf_levels[2], 2);
        let distance = discovery_distance(S1ChordAngle::from_radians(1e-6));
        let mut stats = DistancePhaseStats::default();
        let parent = tree
            .retain::<Sphere, true>(
                face,
                false,
                tree.roots.clone(),
                rejection_only(distance),
                &get_edge,
                &mut stats,
            )
            .retained();
        assert_eq!(parent.nodes, tree.roots.nodes);
        let leaf = Sphere::cell_id_from_point(&get_edge(0).0).parent(20);
        let leaves = tree
            .retain::<Sphere, true>(
                leaf,
                true,
                parent,
                rejection_only(distance),
                &get_edge,
                &mut stats,
            )
            .retained();
        let mut edges = Vec::new();
        tree.edge_ids(&leaves.nodes, &mut edges);
        assert_eq!(edges, vec![0]);
        assert!(stats.query_nodes_rejected > 0);
        assert!(stats.query_edge_bounds > 0);
    }

    #[test]
    fn test_query_branch_bound_includes_the_clipping_allowance() {
        use crate::spatial::distance_bounds::cell_radius;
        use crate::spatial::s2edge_clipping::{EDGE_CLIP_ERROR_UV_COORD, FACE_CLIP_ERROR_UV_COORD};
        use crate::spatial::s2padded_cell::S2PaddedCell;

        let mid = 1 << 29;
        let near = S2CellId::from_face_ij(0, mid + 1024, mid + 1024).parent(24);
        let far = S2CellId::from_face_ij(0, mid + 2047, mid + 2047).parent(24);
        let parent = near.parent(20);
        let stored = S2CellId::from_face_ij(0, mid - 4096, mid - 4096).parent(19);
        let padding = Sphere::CELL_PADDING + (FACE_CLIP_ERROR_UV_COORD + EDGE_CLIP_ERROR_UV_COORD);
        let [u, v] = S2PaddedCell::<Sphere>::new(near, padding)
            .bound()
            .get_vertex(0);
        let get_edge = |id| {
            let point = if id == 0 {
                Sphere::face_uv_to_point(0, u, v)
            } else {
                Sphere::cell_center(far)
            };
            (point, point)
        };
        let mut cells = vec![(near, vec![0]), (far, vec![1])];
        cells.sort_by_key(|pair| pair.0);
        let tree = QueryTree::build::<Sphere>(cells, &get_edge);

        // Put the branch just beyond the unadjusted bound. It should
        // survive for refinement, not necessarily produce a match.
        let separation =
            S1ChordAngle::from_points(&Sphere::cell_center(stored), &Sphere::cell_center(parent));
        let radius = support_radius::<Sphere>(stored);
        let raw = cell_radius::<Sphere>(parent);
        let distance = separation.to_radians()
            - radius.to_radians()
            - raw.to_radians()
            - 2048.0 * f64::EPSILON;
        let bounds = Bounds::new(S1ChordAngle::from_radians(distance));
        assert!(separation.length2() > search_threshold(bounds.discovery, radius, raw));
        let result = tree.retain::<Sphere, false>(
            stored,
            false,
            tree.roots.clone(),
            bounds,
            &get_edge,
            &mut DistancePhaseStats::default(),
        );
        assert!(matches!(result, Decision::Retain(_)));
    }

    #[test]
    fn test_inherited_rejection_outside_the_parent_cap() {
        // The child cap reaches past the parent cap, but the padded
        // child cell does not. The first point keeps the parent in play.
        // The second is in the protruding part of the child cap.
        let a = Sphere::face_uv_to_point(0, -0.5, -0.5);
        let b = Sphere::face_uv_to_point(0, 1.10, 1.11);
        let parent = S2CellId::from_face(0);
        let child = Sphere::cell_id_from_point(&Sphere::face_uv_to_point(0, 0.5, 0.5)).parent(1);
        let cells = vec![
            (Sphere::cell_id_from_point(&a), vec![0]),
            (Sphere::cell_id_from_point(&b), vec![1]),
        ];
        let get_edge = |id| if id == 0 { (a, a) } else { (b, b) };
        let tree = QueryTree::build::<Sphere>(cells, &get_edge);
        let bounds = Bounds::new(S1ChordAngle::from_radians(0.001));
        let classify = |cell, candidates| {
            tree.retain::<Sphere, false>(
                cell,
                false,
                candidates,
                bounds,
                &get_edge,
                &mut DistancePhaseStats::default(),
            )
        };
        let inherited = classify(parent, tree.roots.clone()).retained();
        assert_eq!(inherited.nodes.len(), 1);
        assert!(matches!(
            classify(child, inherited),
            Decision::BeyondBoundary
        ));
        let fresh = classify(child, tree.roots.clone()).retained();
        let mut ids = Vec::new();
        tree.edge_ids(&fresh.nodes, &mut ids);
        assert_eq!(ids, [1]);
    }

    #[test]
    fn test_inherited_rejection_keeps_a_padded_corner() {
        use crate::spatial::distance_bounds::cell_radius;
        use crate::spatial::s2edge_clipping::{EDGE_CLIP_ERROR_UV_COORD, FACE_CLIP_ERROR_UV_COORD};
        use crate::spatial::s2padded_cell::S2PaddedCell;

        // The lower corner is common to a range and a much smaller child.
        // Put a query point at the limit of the clipping allowance there.
        let parent = S2CellId(0x6fe55f3f30000000);
        let (face, i, j, _) = parent.to_face_ij_orientation();
        let mask = -parent.size_ij();
        let child = S2CellId::from_face_ij(face, i & mask, j & mask).parent(24);
        let padding = Sphere::CELL_PADDING + (FACE_CLIP_ERROR_UV_COORD + EDGE_CLIP_ERROR_UV_COORD);
        let corner = |id| {
            S2PaddedCell::<Sphere>::new(id, padding)
                .bound()
                .get_vertex(0)
        };
        assert_eq!(corner(parent), corner(child));
        let [u, v] = corner(parent);
        let point = Sphere::face_uv_to_point(face, u, v);
        let bounds = Bounds::new(S1ChordAngle::from_radians(2.0_f64.powi(-60)));
        let raw = add_upper(bounds.discovery, cell_radius::<Sphere>(parent));
        assert!(edge_candidate(&Sphere::cell_center(parent), &point, &point, raw).is_none());

        let get_edge = |_| (point, point);
        let id = Sphere::cell_id_from_point(&point);
        let tree = QueryTree::build::<Sphere>(vec![(id, vec![0])], &get_edge);
        let mut candidates = tree.roots.clone();
        for cell in [parent, child] {
            candidates = tree
                .retain::<Sphere, false>(
                    cell,
                    cell == child,
                    candidates,
                    bounds,
                    &get_edge,
                    &mut DistancePhaseStats::default(),
                )
                .retained();
            assert_eq!(candidates.nodes.len(), 1);
        }
    }

    #[test]
    fn test_query_tree_retains_direct_matches_after_inherited_pruning() {
        let mut set = GeometrySet::<Sphere>::new(0);
        let mut edges = Vec::new();
        for face in 0..6 {
            let a = Sphere::face_uv_to_point(face, -0.7, 0.5);
            let b = Sphere::face_uv_to_point(face, 0.4, -0.3);
            set.push_line_string(vec![a, b]);
            edges.push((a, b));
            let p = Sphere::face_uv_to_point(face, -0.699, 0.501);
            set.push_point(p);
            edges.push((p, p));
        }
        let a = Sphere::project(-85.0, 44.5);
        let b = Sphere::project(-85.0, 45.3);
        set.push_line_string(vec![a, b]);
        edges.push((a, b));
        let index = Clipper::new(ClipOptions {
            max_edges_per_cell: 1,
            ..ClipOptions::default()
        })
        .build(&[set]);
        let cells = index
            .cells
            .iter()
            .map(|cell| {
                let ids = cell
                    .shapes
                    .iter()
                    .flat_map(|shape| {
                        shape.edge_indices.iter().map(|&edge| {
                            assert_eq!(edge, 0);
                            shape.geometry_id.1
                        })
                    })
                    .collect();
                (cell.cell_id, ids)
            })
            .collect();
        let get_edge = |id: u32| edges[id as usize];
        let tree = QueryTree::build::<Sphere>(cells, &get_edge);
        assert!(tree.nodes.len() > tree.roots.nodes.len());
        for &(a, b) in &edges {
            let middle = normalize(&[a[0] + b[0], a[1] + b[1], a[2] + b[2]]);
            for point in [a, b, middle, [-a[0], -a[1], -a[2]]] {
                for radians in [1e-12, 0.01, 0.3, std::f64::consts::PI] {
                    let distance = S1ChordAngle::from_radians(radians);
                    let mut candidates = tree.roots.clone();
                    for level in [0, 4, 12, 30] {
                        let cell = Sphere::cell_id_from_point(&point).parent(level);
                        candidates = tree
                            .retain::<Sphere, false>(
                                cell,
                                level == 30,
                                candidates,
                                rejection_only(discovery_distance(distance)),
                                &get_edge,
                                &mut DistancePhaseStats::default(),
                            )
                            .retained();
                    }
                    let mut retained = Vec::new();
                    tree.edge_ids(&candidates.nodes, &mut retained);
                    for (edge, &(c, d)) in edges.iter().enumerate() {
                        let mut actual = S1ChordAngle::infinity();
                        update_edge_pair_min_distance(&point, &point, &c, &d, &mut actual);
                        if actual <= distance {
                            assert!(retained.contains(&(edge as u32)));
                        }
                    }
                }
            }
        }
    }
}
