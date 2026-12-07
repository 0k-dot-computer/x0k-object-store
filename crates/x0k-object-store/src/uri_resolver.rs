//! `ObjectResolver` — substrate resolver for `x0k:object/<blake3>` URIs.
//!
//! Reads from the content-addressed `ObjectStore`. The class is inherently
//! content-state — the URI's identifier IS the Blake3 hex of the bytes — so
//! `current_locator` returns `Ok(None)` and the registry's `pin()` synthesizes
//! `RevisionLocator::ObjectStoreHash(<id>)` from the URI directly.
//!
//! Companion: `corpora/x0k/decisions/architecture/substrate/provenance.md` §7,
//! `.claude/plans/unified-entity-uri-plan.md` Phase 2.

use crate::{ContentHash, ObjectStore};
use std::sync::Arc;
use x0k_types::{EntityUri, ResolveError, ResolvedEntity, RevisionLocator, UriResolver};

const OBJECT_RESOLVER_CLASSES: &[&str] = &["object"];

/// Object-store-backed substrate resolver. Wraps an `Arc<ObjectStore>` so
/// the resolver can be cloned cheaply across the `UriRegistry`.
pub struct ObjectResolver {
    store: Arc<ObjectStore>,
}

impl ObjectResolver {
    pub fn new(store: Arc<ObjectStore>) -> Self {
        Self { store }
    }
}

impl UriResolver for ObjectResolver {
    fn classes(&self) -> &[&'static str] {
        OBJECT_RESOLVER_CLASSES
    }

    fn resolve(&self, uri: &EntityUri) -> Result<ResolvedEntity, ResolveError> {
        if uri.class != "object" {
            return Err(ResolveError::NoResolver {
                class: uri.class.clone(),
            });
        }
        let hash = match ContentHash::parse(&uri.identifier) {
            Ok(hash) if is_blake3_hex(&uri.identifier) => hash,
            _ => {
                return Err(ResolveError::InvalidIdentifier {
                    reason: format!(
                        "object URI identifier `{}` is not 64 lowercase hex chars",
                        uri.identifier
                    ),
                });
            }
        };
        let bytes = block_on(self.store.get(&hash)).map_err(|e| {
            // The store returns "Object <h> not found in any backend" for
            // missing — distinguish from other I/O errors.
            let msg = e.to_string();
            if msg.contains("not found") {
                ResolveError::NotFound {
                    uri: uri.to_string(),
                }
            } else {
                ResolveError::Substrate { reason: msg }
            }
        })?;
        Ok(ResolvedEntity::Bytes(bytes))
    }

    fn current_locator(&self, uri: &EntityUri) -> Result<Option<RevisionLocator>, ResolveError> {
        if uri.class != "object" {
            return Err(ResolveError::NoResolver {
                class: uri.class.clone(),
            });
        }
        // Inherently content-state — registry synthesizes the locator from
        // the URI's identifier.
        Ok(None)
    }
}

fn is_blake3_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Block on a future from a synchronous caller. Mirrors the bridge in
/// `x0k-vcs::uri_resolver` — uses `tokio::runtime::Handle::try_current`
/// so the resolver works whether called from sync or async contexts.
fn block_on<F, T>(fut: F) -> T
where
    F: std::future::Future<Output = T>,
{
    if let Ok(rt) = tokio::runtime::Handle::try_current() {
        tokio::task::block_in_place(|| rt.block_on(fut))
    } else {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build single-threaded tokio runtime");
        rt.block_on(fut)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn fixture() -> (TempDir, Arc<ObjectStore>) {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(ObjectStore::with_local_path(dir.path().to_path_buf()));
        (dir, store)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn round_trip_put_then_resolve() {
        let (_d, store) = fixture();
        let payload = b"some bytes for the content store";
        let hash = store.put(payload).await.unwrap();

        let resolver = ObjectResolver::new(store.clone());
        let uri = format!("x0k:object/{}", hash.hex())
            .parse::<EntityUri>()
            .unwrap();
        match resolver.resolve(&uri).unwrap() {
            ResolvedEntity::Bytes(b) => assert_eq!(b, payload),
            other => panic!("expected Bytes, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn missing_hash_is_not_found() {
        let (_d, store) = fixture();
        let resolver = ObjectResolver::new(store);
        let uri: EntityUri =
            "x0k:object/0000000000000000000000000000000000000000000000000000000000000000"
                .parse()
                .unwrap();
        match resolver.resolve(&uri) {
            Err(ResolveError::NotFound { .. }) => {}
            other => panic!("expected NotFound, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rejects_non_hex_identifier() {
        let (_d, store) = fixture();
        let resolver = ObjectResolver::new(store);
        // Build an EntityUri directly so we bypass any future parser checks.
        let uri = EntityUri::new("object", "not-hex-not-64");
        match resolver.resolve(&uri) {
            Err(ResolveError::InvalidIdentifier { .. }) => {}
            other => panic!("expected InvalidIdentifier, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn current_locator_for_object_class_is_none() {
        let (_d, store) = fixture();
        let resolver = ObjectResolver::new(store);
        let uri: EntityUri =
            "x0k:object/000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
                .parse()
                .unwrap();
        assert_eq!(resolver.current_locator(&uri).unwrap(), None);
    }
}
