//! The object-store payload residency, behind the engine's
//! [`PayloadProvider`] interface.
//!
//! `sync-engine-modularity` §Decision 5: the engine moves digests and
//! never assumes where bytes rest. This driver rests them in the
//! content-addressed [`ObjectStore`] — entry `payload_digest`s are
//! blake3, [`ContentHash`] is blake3 hex, so the mapping is pure
//! encoding. Resolution inherits the store's residency fallback
//! (local → peer-fetch → remote) unchanged.

use std::sync::Arc;

use async_trait::async_trait;
use x0k_sync::payload::{payload_digest, PayloadError, PayloadProvider};

use crate::hash::{ContentHash, HashAlg};
use crate::store::ObjectStore;

fn digest_to_hash(digest: &[u8; 32]) -> ContentHash {
    ContentHash::from_digest(HashAlg::Blake3, *digest)
}

/// [`PayloadProvider`] over a content-addressed [`ObjectStore`].
#[derive(Clone)]
pub struct ObjectStorePayloadProvider {
    store: Arc<ObjectStore>,
}

impl ObjectStorePayloadProvider {
    pub fn new(store: Arc<ObjectStore>) -> Self {
        Self { store }
    }
}

impl std::fmt::Debug for ObjectStorePayloadProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ObjectStorePayloadProvider").finish()
    }
}

#[async_trait]
impl PayloadProvider for ObjectStorePayloadProvider {
    async fn resolve(&self, digest: &[u8; 32]) -> Result<Option<Vec<u8>>, PayloadError> {
        let hash = digest_to_hash(digest);
        // `ObjectStore::get` reports absence-in-every-backend as an
        // error indistinguishable from a backend fault; absence is the
        // overwhelmingly common case on this path (a digest some peer
        // named that we don't hold), so map failure to `None` and let
        // the caller's retry discipline handle real faults.
        let bytes = match self.store.get(&hash).await {
            Ok(bytes) => bytes,
            Err(_) => return Ok(None),
        };
        let actual = payload_digest(&bytes);
        if actual != *digest {
            return Err(PayloadError::DigestMismatch {
                expected: hash.hex(),
                actual: blake3::Hash::from_bytes(actual).to_hex().to_string(),
            });
        }
        Ok(Some(bytes))
    }

    async fn store(&self, bytes: &[u8]) -> Result<[u8; 32], PayloadError> {
        let hash = self
            .store
            .put(bytes)
            .await
            .map_err(|e| PayloadError::Backend(format!("object store put: {e}")))?;
        debug_assert_eq!(hash, digest_to_hash(&payload_digest(bytes)));
        Ok(payload_digest(bytes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn object_store_provider_conforms() {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = Arc::new(ObjectStore::with_local_path(dir.path().to_path_buf()));
        x0k_sync::payload::check_conformance(&ObjectStorePayloadProvider::new(store)).await;
    }
}
