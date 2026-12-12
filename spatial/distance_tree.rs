//! Adaptive query-boundary cells for the occupied distance walk.

use super::distance::DistancePhaseStats;
use super::distance_bounds::{add_upper, cell_radius, edge_is_farther, search_threshold, xyz};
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
    contents: Contents,
}

pub(super) struct QueryTree {
    pub roots: Vec<usize>,
    nodes: Vec<Node>,
    pub leaf_levels: [u64; 31],
}

impl QueryTree {
    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    pub fn build<S: Surface>(mut cells: Vec<(S2CellId, Vec<u32>)>) -> Self {
        cells.retain(|(_, edges)| !edges.is_empty());
        assert!(cells
            .windows(2)
            .all(|pair| pair[0].0.range_max() < pair[1].0.range_min()));
        let mut tree = Self {
            roots: Vec::new(),
            nodes: Vec::new(),
            leaf_levels: [0; 31],
        };
        let mut start = 0;
        for face in 0..6 {
            let end = start + cells[start..].partition_point(|(id, _)| id.face() == face);
            if start < end {
                let root = tree.build_range::<S>(&mut cells, start, end);
                tree.roots.push(root);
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
    ) -> usize {
        let first = cells[start].0;
        let level = first.common_ancestor_level(cells[end - 1].0);
        assert!(level >= 0);
        let id = first.parent(level as i32);
        let index = self.nodes.len();
        self.nodes.push(Node {
            center: xyz(&S::cell_center(id)),
            radius: cell_radius::<S>(id),
            contents: Contents::Children(Vec::new()),
        });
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
                    children.push(self.build_range::<S>(cells, cursor, next));
                }
                cursor = next;
            }
            assert_eq!(cursor, end);
            Contents::Children(children)
        };
        self.nodes[index].contents = contents;
        index
    }

    /// Retain boundary candidates, not query-interior matches. distance already includes
    /// the final edge-pair error. A persisted stored leaf forces descent to query leaves.
    pub fn retain<S: Surface, const RECORD: bool>(
        &self,
        stored_cell: S2CellId,
        stored_leaf: bool,
        candidates: &[usize],
        distance: S1ChordAngle,
        get_edge: &impl Fn(u32) -> ([f64; 3], [f64; 3]),
        stats: &mut DistancePhaseStats,
    ) -> Vec<usize> {
        let center = xyz(&S::cell_center(stored_cell));
        let radius = cell_radius::<S>(stored_cell);
        let edge_threshold = add_upper(distance, radius);
        let mut pending = candidates.to_vec();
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
            if center_distance > search_threshold(distance, radius, node.radius) {
                if RECORD {
                    stats.query_nodes_rejected += 1;
                }
                continue;
            }
            match &node.contents {
                Contents::Edges(edges) => {
                    let possible = edges.iter().any(|&edge| {
                        if RECORD {
                            stats.query_edge_bounds += 1;
                        }
                        let (a, b) = get_edge(edge);
                        !edge_is_farther(&center, &a, &b, edge_threshold)
                    });
                    if possible {
                        retained.push(index);
                    } else if RECORD {
                        stats.query_nodes_rejected += 1;
                    }
                }
                Contents::Children(children) => {
                    if stored_leaf || node.radius > radius {
                        pending.extend(children.iter().rev().copied());
                    } else {
                        retained.push(index);
                    }
                }
            }
        }
        retained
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

    #[test]
    fn test_query_tree_keeps_faces_and_coarse_leaves() {
        let cells = (0..6)
            .map(|face| (S2CellId::from_face(face), vec![face as u32, face as u32]))
            .collect();
        let tree = QueryTree::build::<Sphere>(cells);
        assert_eq!(tree.roots.len(), 6);
        assert_eq!(tree.nodes.len(), 6);
        assert_eq!(tree.leaf_levels[0], 6);
        let get_edge = |id| {
            let point = Sphere::cell_center(S2CellId::from_face(id as i32));
            (point, point)
        };
        for face in 0..6 {
            let cell = S2CellId::from_face(face).child(0).child(3);
            let leaves = tree.retain::<Sphere, false>(
                cell,
                true,
                &tree.roots,
                S1ChordAngle::straight(),
                &get_edge,
                &mut DistancePhaseStats::default(),
            );
            let mut edges = Vec::new();
            tree.edge_ids(&leaves, &mut edges);
            assert_eq!(edges, vec![0, 1, 2, 3, 4, 5]);
        }
    }

    #[test]
    fn test_query_tree_refines_without_empty_children() {
        let face = S2CellId::from_face(0);
        let first = face.child(0).child(0);
        let last = face.child(3).child(3);
        let tree = QueryTree::build::<Sphere>(vec![
            (first, vec![0]),
            (face.child(1), Vec::new()),
            (last, vec![1]),
        ]);
        assert_eq!(tree.roots.len(), 1);
        assert_eq!(tree.nodes.len(), 3);
        assert_eq!(tree.leaf_levels[2], 2);
        let get_edge = |id| {
            let point = Sphere::cell_center(if id == 0 { first } else { last });
            (point, point)
        };
        let distance = discovery_distance(S1ChordAngle::from_radians(1e-6));
        let mut stats = DistancePhaseStats::default();
        let parent =
            tree.retain::<Sphere, true>(face, false, &tree.roots, distance, &get_edge, &mut stats);
        assert_eq!(parent, tree.roots);
        let leaf = Sphere::cell_id_from_point(&get_edge(0).0).parent(20);
        let leaves =
            tree.retain::<Sphere, true>(leaf, true, &parent, distance, &get_edge, &mut stats);
        let mut edges = Vec::new();
        tree.edge_ids(&leaves, &mut edges);
        assert_eq!(edges, vec![0]);
        assert!(stats.query_nodes_rejected > 0);
        assert!(stats.query_edge_bounds > 0);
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
        let tree = QueryTree::build::<Sphere>(cells);
        assert!(tree.nodes.len() > tree.roots.len());
        let get_edge = |id: u32| edges[id as usize];
        for &(a, b) in &edges {
            let middle = normalize(&[a[0] + b[0], a[1] + b[1], a[2] + b[2]]);
            for point in [a, b, middle, [-a[0], -a[1], -a[2]]] {
                for radians in [1e-12, 0.01, 0.3, std::f64::consts::PI] {
                    let distance = S1ChordAngle::from_radians(radians);
                    let mut candidates = tree.roots.clone();
                    for level in [0, 4, 12, 30] {
                        let cell = Sphere::cell_id_from_point(&point).parent(level);
                        candidates = tree.retain::<Sphere, false>(
                            cell,
                            level == 30,
                            &candidates,
                            discovery_distance(distance),
                            &get_edge,
                            &mut DistancePhaseStats::default(),
                        );
                    }
                    let mut retained = Vec::new();
                    tree.edge_ids(&candidates, &mut retained);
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
