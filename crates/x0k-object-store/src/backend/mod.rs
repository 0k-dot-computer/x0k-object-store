//! Object store backends

use anyhow::Result;
use async_trait::async_trait;

use crate::hash::ContentHash;

pub mod credentials;
pub mod disk;
pub mod local;
#[cfg(feature = "s3")]
pub mod s3;
#[cfg(all(test, feature = "s3"))]
pub(crate) mod s3_stub;

/// Backend trait for content-addressed storage
#[async_trait]
pub trait Backend: Send + Sync {
    /// Retrieve content by hash
    async fn get(&self, hash: &ContentHash) -> Result<Vec<u8>>;

    /// Store content at the given hash
    async fn put(&self, hash: &ContentHash, content: &[u8]) -> Result<()>;

    /// Check if content exists
    async fn exists(&self, hash: &ContentHash) -> Result<bool>;

    /// Delete content by hash
    async fn delete(&self, hash: &ContentHash) -> Result<()>;
}

/// A backend that names every object it holds in one pass, so a push sweep
/// diffs against one listing instead of asking after each object.
#[async_trait]
pub trait Listable: Backend {
    /// Every object the backend holds, by hash.
    async fn held_hashes(&self) -> Result<Vec<ContentHash>>;
}
