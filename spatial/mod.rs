//! Spatial module.
//!
//! Geospatial indexing using S2 cell partitioning. Polygon edges are stored in a streaming
//! binary format backed by an S2 cell index, enabling polygon containment queries at search
//! engine scale.
//!
//! References:
//!
//! https://s2geometry.io/
//! https://s2geometry.io/about/overview
//! https://s2geometry.io/devguide/s2cell_hierarchy.html
//! https://proj.org/en/stable/operations/projections/s2.html
//! https://s2geometry.io/resources/earthcube.html

pub mod boundary_tree;
pub mod cell_index_reader;
pub mod cell_union;
pub mod clip_options;
pub mod clipped_shape;
pub mod clipper;
pub mod collapse;
pub mod containment;
pub mod contains;
mod coverage;
pub mod covering;
pub mod crossings;
pub mod delta;
pub mod distance;
mod distance_boundary;
mod distance_bounds;
mod distance_tree;
pub mod edge_crosser;
pub mod edge_provider;
pub mod edge_reader;
pub mod edge_resolver;
pub mod edge_writer;
pub mod exact;
pub mod field_writer;
pub mod geometry_set;
pub mod interleaver;
pub mod intersects;
pub mod latlng_rect;
pub mod math;
pub mod merge;
pub mod merge_field;
pub mod plane;
pub mod query_edge_provider;
pub mod r1interval;
pub mod r2rect;
pub mod region;
pub mod region_coverer;
pub mod s1chord_angle;
pub mod s1interval;
pub mod s2cap;
pub mod s2cell;
pub mod s2cell_id;
pub mod s2coords;
pub mod s2edge_clipping;
pub mod s2edge_distances;
pub mod s2loop_measures;
pub mod s2metrics;
pub mod s2padded_cell;
pub mod shape_index;
pub mod shape_index_region;
pub mod sphere;
pub mod surface;
pub mod within;
pub mod xor;

pub use field_writer::SurfaceFieldWriter;

#[cfg(test)]
#[path = "tests/plane_support_tests.rs"]
mod plane_support_tests;

#[cfg(test)]
#[path = "tests/geometry.rs"]
mod geometry;

#[cfg(test)]
#[path = "tests/partition.rs"]
mod partition;
