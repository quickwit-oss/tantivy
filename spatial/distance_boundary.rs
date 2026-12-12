//! Uniform cover of the query boundary and distance bounds for the flood fill.

use std::collections::BTreeMap;

use super::boundary_tree::{BoundaryNode, BoundaryTree};
use super::covering::split_edges;
use super::distance_bounds::{cell_radius, discovery_distance, search_threshold, xyz};
use super::s1chord_angle::S1ChordAngle;
use super::s2cell_id::S2CellId;
use super::s2metrics::S2Metrics;
use super::s2padded_cell::S2PaddedCell;
use super::surface::Surface;

pub(super) struct DistanceBoundary {
    pub level: i32,
    pub cells: Vec<S2CellId>,
    pub tree: BoundaryTree,
    max_radius: S1ChordAngle,
    search_distance: S1ChordAngle,
}

impl DistanceBoundary {
    pub fn build<S: Surface>(
        distance: S1ChordAngle,
        seeds: impl IntoIterator<Item = (S2CellId, Vec<u32>)>,
        get_edge: &impl Fn(u32) -> (S::Point, S::Point),
    ) -> Self {
        let level = S2Metrics::get_level_for_min_width(distance.to_radians() / 2.0);
        let mut cells: BTreeMap<S2CellId, Vec<u32>> = BTreeMap::new();
        let mut pending: Vec<_> = seeds.into_iter().collect();
        while let Some((id, edges)) = pending.pop() {
            if edges.is_empty() {
                continue;
            }
            if id.level() >= level {
                cells.entry(id.parent(level)).or_default().extend(edges);
                continue;
            }
            let pcell = S2PaddedCell::<S>::new(id, S::CELL_PADDING);
            let mut children = split_edges(&pcell, &edges, get_edge);
            for pos in 0..4 {
                let (i, j) = pcell.get_child_ij(pos);
                let edges = std::mem::take(&mut children[i][j]);
                if !edges.is_empty() {
                    pending.push((id.child(pos), edges));
                }
            }
        }

        let mut max_radius = S1ChordAngle::zero();
        let nodes = cells
            .iter_mut()
            .map(|(&id, edges)| {
                edges.sort_unstable();
                edges.dedup();
                max_radius = max_radius.max(cell_radius::<S>(id));
                BoundaryNode {
                    point: xyz(&S::cell_center(id)),
                    edge_indices: std::mem::take(edges),
                }
            })
            .collect();
        Self {
            level,
            cells: cells.into_keys().collect(),
            tree: BoundaryTree::build(nodes),
            max_radius,
            // The edge distance calculation can round down. Allow for that error while finding
            // candidates, so they reach the final comparison at the requested distance.
            search_distance: discovery_distance(distance),
        }
    }

    pub fn search_threshold<S: Surface>(&self, cell: S2CellId) -> f64 {
        search_threshold(
            self.search_distance,
            cell_radius::<S>(cell),
            self.max_radius,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spatial::sphere::Sphere;

    #[test]
    fn test_boundary_retains_both_sides_of_a_divider() {
        for swap in [false, true] {
            let point = |u, v| {
                if swap {
                    Sphere::face_uv_to_point(0, v, u)
                } else {
                    Sphere::face_uv_to_point(0, u, v)
                }
            };
            let a = point(0.0, -0.5);
            let b = point(0.0, 0.5);
            let boundary = DistanceBoundary::build::<Sphere>(
                S1ChordAngle::from_radians(0.2),
                [(S2CellId::from_face(0), vec![0])],
                &|_| (a, b),
            );
            assert!(boundary.level > 0);
            for i in 0..=16 {
                let v = -0.49 + 0.98 * i as f64 / 16.0;
                for u in [-1e-8, 1e-8] {
                    let id = Sphere::cell_id_from_point(&point(u, v)).parent(boundary.level);
                    assert!(boundary.cells.contains(&id), "missing boundary cell {id:?}");
                }
            }
        }
    }
}
