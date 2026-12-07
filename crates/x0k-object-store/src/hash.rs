//! Content hashes that name their algorithm.
//!
//! A content hash is a digest and the algorithm that computed it: BLAKE3, which
//! names every object stored today, or WILLIAM3, Willow'25's payload digest,
//! which names blobs once they move into Willow (`state-representation`: a blob
//! is `x0k:blob/<alg>:<hex>`). Its text form is `<alg>:<hex>` and its URI
//! `x0k:blob/<alg>:<hex>`.
//!
//! [`ContentHash::parse`] reads every spelling stored data holds: the URI, the
//! text form, `x0k:object/<hex>`, `b3:<hex>`, and bare hex, each without an
//! algorithm read as BLAKE3. A hash still displays and serializes as it always
//! has, bare hex for BLAKE3, so nothing stored changes; writers move to the
//! prefixed forms ([`ContentHash::text`], [`ContentHash::uri`]) in one pass.

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::str::FromStr;

/// The algorithm a content hash was computed with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum HashAlg {
    /// BLAKE3, which names every object stored today.
    Blake3,
    /// WILLIAM3, Willow'25's payload digest.
    #[cfg(feature = "x0k-integration")]
    William3,
}

impl HashAlg {
    /// The algorithm's name in a hash's text form.
    pub fn name(self) -> &'static str {
        match self {
            HashAlg::Blake3 => "blake3",
            #[cfg(feature = "x0k-integration")]
            HashAlg::William3 => "william3",
        }
    }

    fn named(name: &str) -> Option<HashAlg> {
        match name {
            "blake3" | "b3" => Some(HashAlg::Blake3),
            #[cfg(feature = "x0k-integration")]
            "william3" => Some(HashAlg::William3),
            _ => None,
        }
    }

    /// The digest of `bytes` under this algorithm.
    fn digest(self, bytes: &[u8]) -> [u8; 32] {
        match self {
            HashAlg::Blake3 => *blake3::hash(bytes).as_bytes(),
            #[cfg(feature = "x0k-integration")]
            HashAlg::William3 => *x0k_types::entry::PayloadDigest::from_payload(bytes).as_bytes(),
        }
    }
}

/// Why a spelling is not a content hash.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ContentHashError {
    #[error("a content hash names no algorithm called `{0}`")]
    UnknownAlgorithm(String),
    #[error("a content hash's digest is 64 lowercase hex digits")]
    NotADigest,
}

/// A content hash: a 32-byte digest and the algorithm that computed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ContentHash {
    alg: HashAlg,
    digest: [u8; 32],
}

const URI_PREFIX: &str = "x0k:blob/";
const OBJECT_PREFIX: &str = "x0k:object/";

impl ContentHash {
    /// The BLAKE3 hash of `bytes`, as every object is named today.
    pub fn from_bytes(bytes: &[u8]) -> Self {
        Self::of(HashAlg::Blake3, bytes)
    }

    /// The hash of `bytes` under `alg`.
    pub fn of(alg: HashAlg, bytes: &[u8]) -> Self {
        ContentHash { alg, digest: alg.digest(bytes) }
    }

    /// A hash from its parts.
    pub fn from_digest(alg: HashAlg, digest: [u8; 32]) -> Self {
        ContentHash { alg, digest }
    }

    pub fn alg(&self) -> HashAlg {
        self.alg
    }

    pub fn digest(&self) -> &[u8; 32] {
        &self.digest
    }

    /// The digest as 64 lowercase hex digits, without its algorithm.
    pub fn hex(&self) -> String {
        hex_of(&self.digest)
    }

    /// The first two hex digits, the object store's fan-out directory.
    pub fn prefix(&self) -> String {
        self.hex()[..2].to_string()
    }

    /// Whether `bytes` hash to this digest under this hash's algorithm.
    pub fn verifies(&self, bytes: &[u8]) -> bool {
        self.alg.digest(bytes) == self.digest
    }

    /// The text form, `<alg>:<hex>`.
    pub fn text(&self) -> String {
        format!("{}:{}", self.alg.name(), self.hex())
    }

    /// The URI, `x0k:blob/<alg>:<hex>`.
    pub fn uri(&self) -> String {
        format!("{URI_PREFIX}{}", self.text())
    }

    /// Read any spelling of a content hash: `x0k:blob/<alg>:<hex>`,
    /// `x0k:blob/<hex>`, `<alg>:<hex>` (`blake3`, `b3` or `william3`),
    /// `x0k:object/<hex>`, or bare hex. A spelling without an algorithm is
    /// BLAKE3. The digest is 64 lowercase hex digits.
    pub fn parse(spelling: &str) -> Result<Self, ContentHashError> {
        let rest = spelling
            .strip_prefix(URI_PREFIX)
            .or_else(|| spelling.strip_prefix(OBJECT_PREFIX).filter(|rest| !rest.contains(':')))
            .unwrap_or(spelling);
        let (alg, hex) = match rest.split_once(':') {
            Some((name, hex)) => (HashAlg::named(name).ok_or_else(|| ContentHashError::UnknownAlgorithm(name.to_string()))?, hex),
            None => (HashAlg::Blake3, rest),
        };
        Ok(ContentHash { alg, digest: digest_of(hex).ok_or(ContentHashError::NotADigest)? })
    }
}

fn hex_of(digest: &[u8; 32]) -> String {
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn digest_of(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
        return None;
    }
    let mut digest = [0u8; 32];
    for (at, byte) in digest.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[2 * at..2 * at + 2], 16).ok()?;
    }
    Some(digest)
}

/// How a hash is written today: bare hex for BLAKE3, the text form for
/// WILLIAM3, which no older reader holds.
impl fmt::Display for ContentHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.alg {
            HashAlg::Blake3 => f.write_str(&self.hex()),
            #[cfg(feature = "x0k-integration")]
            HashAlg::William3 => f.write_str(&self.text()),
        }
    }
}

impl FromStr for ContentHash {
    type Err = ContentHashError;

    fn from_str(spelling: &str) -> Result<Self, Self::Err> {
        ContentHash::parse(spelling)
    }
}

impl Serialize for ContentHash {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ContentHash {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let spelling = String::deserialize(deserializer)?;
        ContentHash::parse(&spelling).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hash_deterministic() {
        let h1 = ContentHash::from_bytes(b"hello world");
        let h2 = ContentHash::from_bytes(b"hello world");
        assert_eq!(h1, h2);
    }

    #[test]
    fn test_hash_different_content() {
        let h1 = ContentHash::from_bytes(b"hello");
        let h2 = ContentHash::from_bytes(b"world");
        assert_ne!(h1, h2);
    }

    #[test]
    fn test_hash_prefix() {
        let h = ContentHash::from_bytes(b"test");
        assert_eq!(h.prefix().len(), 2);
    }

    #[test]
    fn test_hash_is_blake3() {
        let h = ContentHash::from_bytes(b"hello world");
        let expected = blake3::hash(b"hello world").to_hex().to_string();
        assert_eq!(h.hex(), expected);
        assert_eq!(h.alg(), HashAlg::Blake3);
    }

    #[test]
    fn every_spelling_of_a_hash_reads_back_to_it() {
        let blake3 = ContentHash::from_bytes(b"spelled");
        let hex = blake3.hex();
        for spelling in [
            hex.clone(),
            format!("blake3:{hex}"),
            format!("b3:{hex}"),
            format!("x0k:object/{hex}"),
            format!("x0k:blob/{hex}"),
            format!("x0k:blob/blake3:{hex}"),
            blake3.text(),
            blake3.uri(),
            blake3.to_string(),
        ] {
            assert_eq!(ContentHash::parse(&spelling), Ok(blake3), "`{spelling}` reads as the BLAKE3 hash");
        }
        #[cfg(feature = "x0k-integration")]
        {
            let william3 = ContentHash::of(HashAlg::William3, b"spelled");
            for spelling in [william3.text(), william3.uri(), william3.to_string(), format!("william3:{}", william3.hex())] {
                assert_eq!(ContentHash::parse(&spelling), Ok(william3), "`{spelling}` reads as the WILLIAM3 hash");
            }
            assert_eq!(william3.uri(), format!("x0k:blob/william3:{}", william3.hex()));
        }
        assert_eq!(blake3.to_string(), hex, "a BLAKE3 hash is written as it always was");
    }

    #[test]
    fn a_spelling_that_is_not_a_hash_is_refused_by_name() {
        let hex = ContentHash::from_bytes(b"x").hex();
        assert_eq!(ContentHash::parse(&format!("sha256:{hex}")), Err(ContentHashError::UnknownAlgorithm("sha256".into())));
        assert_eq!(ContentHash::parse(&hex.to_uppercase()), Err(ContentHashError::NotADigest));
        assert_eq!(ContentHash::parse(&hex[..62]), Err(ContentHashError::NotADigest));
        assert_eq!(ContentHash::parse(""), Err(ContentHashError::NotADigest));
    }

    #[test]
    fn a_digest_verifies_under_its_own_algorithm_only() {
        let data = b"verified bytes";
        let blake3 = ContentHash::of(HashAlg::Blake3, data);
        assert!(blake3.verifies(data), "BLAKE3 verifies its own bytes");
        assert!(!blake3.verifies(b"other bytes"), "BLAKE3 refuses other bytes");
        #[cfg(feature = "x0k-integration")]
        {
            let william3 = ContentHash::of(HashAlg::William3, data);
            assert!(william3.verifies(data), "WILLIAM3 verifies its own bytes");
            assert!(!william3.verifies(b"other bytes"), "WILLIAM3 refuses other bytes");
            let relabelled = ContentHash::from_digest(HashAlg::William3, *blake3.digest());
            assert!(!relabelled.verifies(data), "a digest under the wrong algorithm does not verify");
            assert_eq!(*william3.digest(),
                *x0k_types::entry::PayloadDigest::from_payload(data).as_bytes(), "WILLIAM3 is Willow'25's payload digest");
        }
    }

    #[test]
    fn a_hash_serializes_as_it_always_has_and_reads_every_spelling() {
        let blake3 = ContentHash::from_bytes(b"serde");
        let json = serde_json::to_string(&blake3).unwrap();
        assert_eq!(json, format!("\"{}\"", blake3.hex()), "a BLAKE3 hash is still bare hex on disk");
        assert_eq!(serde_json::from_str::<ContentHash>(&json).unwrap(), blake3);
        let prefixed = format!("\"{}\"", blake3.uri());
        assert_eq!(serde_json::from_str::<ContentHash>(&prefixed).unwrap(), blake3);
        #[cfg(feature = "x0k-integration")]
        {
            let william3 = ContentHash::of(HashAlg::William3, b"serde");
            let json = serde_json::to_string(&william3).unwrap();
            assert_eq!(serde_json::from_str::<ContentHash>(&json).unwrap(), william3);
        }
    }
}
