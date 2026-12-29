use std::str::FromStr;
use std::{fmt, io};

use serde::{Deserialize, Deserializer, Serialize, Serializer, de};

use crate::BinarySerializable;

/// A 128-bit unique document identifier (`high 96 bits = seed`, `low 32 bits = sequential doc id`).
///
/// Formats as a fixed-width 32-character lowercase hexadecimal string in text/JSON
/// and as a raw 128-bit unsigned integer in binary formats (postcard, `BinarySerializable`).
#[derive(Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UniqueId(u128);

impl UniqueId {
    /// Creates a `UniqueId` from its raw `u128` representation.
    #[inline]
    pub const fn from_u128(val: u128) -> Self {
        Self(val)
    }

    /// Returns the raw `u128` representation.
    #[inline]
    pub const fn to_u128(self) -> u128 {
        self.0
    }

    /// Creates a `UniqueId` from a 96-bit big-endian seed (high 96 bits) and a 32-bit doc offset
    /// (low 32 bits).
    #[inline]
    pub const fn from_seed_and_doc_id(seed: [u8; 12], doc_id: u32) -> Self {
        let mut bytes = [0u8; 16];
        let mut i = 0;
        while i < 12 {
            bytes[i] = seed[i];
            i += 1;
        }
        let doc_bytes = doc_id.to_be_bytes();
        bytes[12] = doc_bytes[0];
        bytes[13] = doc_bytes[1];
        bytes[14] = doc_bytes[2];
        bytes[15] = doc_bytes[3];
        Self(u128::from_be_bytes(bytes))
    }

    /// Returns the high 96-bit seed in big-endian byte order.
    #[inline]
    pub const fn seed(self) -> [u8; 12] {
        let bytes = self.0.to_be_bytes();
        let mut seed = [0u8; 12];
        let mut i = 0;
        while i < 12 {
            seed[i] = bytes[i];
            i += 1;
        }
        seed
    }

    /// Returns the low 32-bit sequential doc ID component.
    #[inline]
    pub const fn doc_id(self) -> u32 {
        self.0 as u32
    }

    /// Returns big-endian 16-byte representation (lexicographically order-preserving).
    #[inline]
    pub const fn to_be_bytes(self) -> [u8; 16] {
        self.0.to_be_bytes()
    }

    /// Constructs a `UniqueId` from big-endian 16 bytes.
    #[inline]
    pub const fn from_be_bytes(bytes: [u8; 16]) -> Self {
        Self(u128::from_be_bytes(bytes))
    }

    /// Checked addition of an offset (used when validating run ranges).
    #[inline]
    pub const fn checked_add(self, offset: u128) -> Option<Self> {
        match self.0.checked_add(offset) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    /// Checked subtraction of an offset.
    #[inline]
    pub const fn checked_sub(self, offset: u128) -> Option<Self> {
        match self.0.checked_sub(offset) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }
}

impl From<u128> for UniqueId {
    #[inline]
    fn from(val: u128) -> Self {
        Self(val)
    }
}

impl From<UniqueId> for u128 {
    #[inline]
    fn from(id: UniqueId) -> Self {
        id.0
    }
}

impl fmt::Display for UniqueId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

impl fmt::Debug for UniqueId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "UniqueId({:032x})", self.0)
    }
}

/// Error returned when parsing a [`UniqueId`] from a string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseUniqueIdError;

impl fmt::Display for ParseUniqueIdError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid UniqueId: expected 32 hexadecimal characters")
    }
}

impl std::error::Error for ParseUniqueIdError {}

impl FromStr for UniqueId {
    type Err = ParseUniqueIdError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.len() != 32 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(ParseUniqueIdError);
        }
        u128::from_str_radix(s, 16)
            .map(Self)
            .map_err(|_| ParseUniqueIdError)
    }
}

impl BinarySerializable for UniqueId {
    fn serialize<W: io::Write + ?Sized>(&self, writer: &mut W) -> io::Result<()> {
        <u128 as BinarySerializable>::serialize(&self.0, writer)
    }

    fn deserialize<R: io::Read>(reader: &mut R) -> io::Result<Self> {
        <u128 as BinarySerializable>::deserialize(reader).map(Self)
    }
}

impl Serialize for UniqueId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            serializer.collect_str(self)
        } else {
            <u128 as Serialize>::serialize(&self.0, serializer)
        }
    }
}

impl<'de> Deserialize<'de> for UniqueId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if deserializer.is_human_readable() {
            struct UniqueIdVisitor;
            impl de::Visitor<'_> for UniqueIdVisitor {
                type Value = UniqueId;

                fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                    formatter.write_str("a 32-character hexadecimal UniqueId string")
                }

                fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                    UniqueId::from_str(v).map_err(E::custom)
                }
            }
            deserializer.deserialize_str(UniqueIdVisitor)
        } else {
            <u128 as Deserialize>::deserialize(deserializer).map(Self)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_unique_id_hex_and_seed_roundtrip() {
        let seed = [
            0x01, 0x96, 0xa3, 0xf2, 0x8c, 0x10, 0xde, 0xad, 0xbe, 0xef, 0x12, 0x34,
        ];
        let id = UniqueId::from_seed_and_doc_id(seed, 42);
        assert_eq!(id.seed(), seed);
        assert_eq!(id.doc_id(), 42);
        let hex = id.to_string();
        assert_eq!(hex.len(), 32);
        assert_eq!(hex, "0196a3f28c10deadbeef12340000002a");
        assert_eq!(UniqueId::from_str(&hex).unwrap(), id);
        assert_eq!(UniqueId::from_str(&hex.to_uppercase()).unwrap(), id);
        assert!(UniqueId::from_str("0000").is_err());
        assert!(UniqueId::from_str("0196a3f2-8c10-dead-beef-12340000002a").is_err());
    }
}
