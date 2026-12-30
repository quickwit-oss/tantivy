//! Dense 128-bit UUID field support.
//!
//! Each newly finalized segment allocates one starting `u128` (`id_start`) from an
//! [`IdStartProvider`] and derives `dense_uuid(doc_id) = id_start + doc_id as u128`.
//! Merging segments preserves IDs as a table of group `id_start`s plus run-length encoded
//! `(group_id, is_alive, run_len)` entries, supporting stacked merges, deletes, and
//! `sort_by_field` interleaved merges in one unified format.

mod plugin;
mod reader;
#[cfg(test)]
mod tests;

use std::sync::Mutex;

use uuid::Uuid;

pub use self::plugin::DenseUuidPlugin;
pub(crate) use self::plugin::{
    dense_uuid_fields, deserialize_dense_uuids, order_readers_for_merge, write_segment_dense_uuids,
};
pub(crate) use self::reader::DenseUuidCursor;
pub use self::reader::{DenseUuidReader, DenseUuidRun};

const NODE_MASK: u128 = (1u128 << 48) - 1;

/// Formats a `DenseUuid` value as a lowercase hyphenated UUID string.
pub fn format_dense_uuid(id: u128) -> String {
    Uuid::from_u128(id).to_string()
}

/// Parses a UUID string (hyphenated or 32-char hex) into a `DenseUuid` `u128`.
pub fn parse_dense_uuid(s: &str) -> Result<u128, uuid::Error> {
    Uuid::parse_str(s).map(|uuid| uuid.as_u128())
}

/// Allocates starting 128-bit IDs for newly finalized segments.
pub trait IdStartProvider: Send + Sync + 'static {
    /// Allocates a contiguous range of `num_docs` IDs and returns the starting ID.
    fn next_id_start(&self, num_docs: u32) -> crate::Result<u128>;
}

/// Default [`IdStartProvider`] seeded with a random UUIDv4.
///
/// Bumps sequentially inside the low 48 node bits so every generated ID stays a valid
/// RFC 4122 UUIDv4, re-seeding only if adding `num_docs` would carry past bit 47.
pub struct RandomIdStartProvider {
    next: Mutex<u128>,
}

impl Default for RandomIdStartProvider {
    fn default() -> Self {
        Self::new()
    }
}

impl RandomIdStartProvider {
    /// Creates a provider with a fresh random UUIDv4 seed.
    pub fn new() -> Self {
        let seed = fresh_v4_seed();
        Self {
            next: Mutex::new(seed),
        }
    }
}

fn fresh_v4_seed() -> u128 {
    // Clear bit 47 so a fresh seed always has at least 2^47 (~140 trillion) IDs before carrying.
    Uuid::new_v4().as_u128() & !(1u128 << 47)
}

impl IdStartProvider for RandomIdStartProvider {
    fn next_id_start(&self, num_docs: u32) -> crate::Result<u128> {
        let mut next = self.next.lock().unwrap();
        let node = *next & NODE_MASK;
        if node + u128::from(num_docs) > NODE_MASK {
            *next = fresh_v4_seed();
        }
        let start = *next;
        *next = start + u128::from(num_docs);
        Ok(start)
    }
}
