//! Curated write-replication to an external backup disk.
//!
//! Per `corpora/x0k/decisions/architecture/substrate/external-disk-storage-tier.md` §3: backing up
//! is a distinct operation from the read path — a **curated replication** of a
//! selected content set onto an external write target, **re-verified on
//! write**. The target uses the same x0k fan-out layout
//! (`<root>/<first-2-hex>/<full-hash>`) so a disk written here is readable by
//! the [`crate::backend::disk::DiskBackend`] read tier on any node.
//!
//! Two properties define the operation:
//!
//! - **Incremental by construction.** Because the target is content-addressed,
//!   an object already present is re-hashed before being skipped. Re-running a backup
//!   copies only what changed in the curated set since last run.
//! - **Verified on write.** Every object is re-hashed *after* it lands on the
//!   target; the computed hash must equal the addressed hash or the object is
//!   reported failed. A drawer drive's failure mode is silent bit-rot over
//!   years — re-hashing turns "we copied some bytes" into "we copied these
//!   exact objects and proved it."

use anyhow::Result;
use std::path::PathBuf;

use crate::backend::local::LocalBackend;
use crate::backend::Backend;
use crate::hash::ContentHash;
use crate::store::ObjectStore;

/// Per-object outcome of a replication run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectOutcome {
    /// The object was already present, re-hashed, and verified on the target.
    Skipped,
    /// The object was copied and verified bit-for-bit on the target.
    Copied,
    /// The object failed: either the source couldn't be read or the written
    /// bytes re-hashed to something other than the addressed hash (the run
    /// continues; this is reported, not fatal).
    Failed(String),
}

/// Summary of a curated replication run.
#[derive(Debug, Default, Clone)]
pub struct BackupReport {
    pub copied: Vec<ContentHash>,
    pub skipped: Vec<ContentHash>,
    pub failed: Vec<(ContentHash, String)>,
}

impl BackupReport {
    /// True when every selected object is present-and-verified on the target.
    /// A completed, verified backup is a durability proof (§3).
    pub fn fully_verified(&self) -> bool {
        self.failed.is_empty()
    }

    fn record(&mut self, hash: ContentHash, outcome: ObjectOutcome) {
        match outcome {
            ObjectOutcome::Skipped => self.skipped.push(hash),
            ObjectOutcome::Copied => self.copied.push(hash),
            ObjectOutcome::Failed(why) => self.failed.push((hash, why)),
        }
    }
}

/// Replicate a curated content set into a backup disk rooted at `target_root`.
///
/// `selection` names *what* to replicate by content hash — the resolved set of
/// a curation predicate ("everything tagged films", "this collection"). The
/// source bytes for each hash come from `source`'s `get_for_transfer` (which walks
/// the read tiers, so the curated set may be sourced from the films drive
/// in-place rather than the local cache).
///
/// Each object is `put` onto the target's [`LocalBackend`] (same fan-out
/// layout) then **re-read and re-hashed**; a mismatch fails that object and
/// the run continues.
pub async fn replicate_to_disk(
    source: &ObjectStore,
    target_root: impl Into<PathBuf>,
    selection: &[ContentHash],
) -> Result<BackupReport> {
    let target = LocalBackend::open_target(target_root.into())?;
    let mut report = BackupReport::default();

    for hash in selection {
        let outcome = replicate_one(source, &target, hash).await;
        report.record(*hash, outcome);
    }

    tracing::info!(
        copied = report.copied.len(),
        skipped = report.skipped.len(),
        failed = report.failed.len(),
        "External-disk backup run complete"
    );
    Ok(report)
}

/// Replicate one object: verify before skipping, otherwise repair and verify.
async fn replicate_one(
    source: &ObjectStore,
    target: &LocalBackend,
    hash: &ContentHash,
) -> ObjectOutcome {
    // Pinned by backup_repairs_partial_existing_object: a partial final-path
    // file from an interrupted writer is not evidence of possession.
    if let Ok(existing) = target.get(hash).await {
        if ContentHash::from_bytes(&existing) == *hash {
            return ObjectOutcome::Skipped;
        }
    }

    let content = match source.get_for_transfer(hash).await {
        Ok(c) => c,
        Err(e) => return ObjectOutcome::Failed(format!("source read failed: {e}")),
    };

    if let Err(e) = target.put(hash, &content).await {
        return ObjectOutcome::Failed(format!("target write failed: {e}"));
    }

    // Verify-on-write: re-read what landed and re-hash it. The address IS the
    // expected hash, so the check is free in concept.
    match target.get(hash).await {
        Ok(written) => {
            let actual = ContentHash::from_bytes(&written);
            if &actual == hash {
                ObjectOutcome::Copied
            } else {
                ObjectOutcome::Failed(format!(
                    "verify failed: wrote bytes hashing to {actual}, expected {hash}"
                ))
            }
        }
        Err(e) => ObjectOutcome::Failed(format!("verify read-back failed: {e}")),
    }
}

/// Audit an existing backup disk: re-hash every object the `selection` names
/// and report which are present-and-verified vs missing/rotted. This is the
/// "two years later" read-back check — it proves a drawer drive still holds
/// the curated set bit-for-bit, or names exactly which objects rotted.
pub async fn verify_backup(
    target_root: impl Into<PathBuf>,
    selection: &[ContentHash],
) -> Result<BackupReport> {
    let target = LocalBackend::open_target(target_root.into())?;
    let mut report = BackupReport::default();

    for hash in selection {
        let outcome = match target.get(hash).await {
            Ok(bytes) => {
                let actual = ContentHash::from_bytes(&bytes);
                if &actual == hash {
                    ObjectOutcome::Skipped // present + verified
                } else {
                    ObjectOutcome::Failed(format!("rotted: now hashes to {actual}"))
                }
            }
            Err(e) => ObjectOutcome::Failed(format!("missing: {e}")),
        };
        report.record(*hash, outcome);
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn destination() -> tempfile::TempDir {
        match std::env::var_os("X0K_BACKUP_TEST_ROOT") {
            Some(root) => tempfile::Builder::new()
                .prefix("x0k-backup-dogfood-")
                .tempdir_in(root)
                .unwrap(),
            None => tempfile::tempdir().unwrap(),
        }
    }

    #[tokio::test]
    async fn peer_backup_does_not_fill_the_receivers_cache() {
        use crate::store::FnPeerFetch;
        use std::sync::Arc;
        let internal = tempfile::tempdir().unwrap();
        let target = destination();
        let store = ObjectStore::with_local_path(internal.path().join("must-remain-absent"));
        let content = b"peer bytes go only to the chosen backup drive".to_vec();
        let hash = ContentHash::from_bytes(&content);
        store.set_peer_fetcher(Arc::new(FnPeerFetch(move |_| {
            let content = content.clone();
            Box::pin(async move { Ok(content) })
                as futures::future::BoxFuture<'static, Result<Vec<u8>>>
        })));
        let report = replicate_to_disk(&store, target.path(), std::slice::from_ref(&hash))
            .await
            .unwrap();
        assert!(report.fully_verified());
        assert!(store.list_local_hashes().await.unwrap().is_empty());
        assert!(!internal.path().join("must-remain-absent").exists());
        assert_eq!(
            std::fs::read(target.path().join(hash.prefix()).join(hash.hex())).unwrap(),
            b"peer bytes go only to the chosen backup drive"
        );
    }

    #[tokio::test]
    async fn backup_refuses_missing_target_without_creating_it() {
        let parent = destination();
        let root = parent.path().join("absent-drive");
        let source = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(source.path().into());
        let hash = store.put(b"do not create a missing mount").await.unwrap();
        assert!(replicate_to_disk(&store, &root, &[hash]).await.is_err());
        assert!(!root.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn backup_refuses_symlinked_object_directory() {
        let source = tempfile::tempdir().unwrap();
        let target = destination();
        let outside = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(source.path().into());
        let hash = store.put(b"do not escape the drive").await.unwrap();
        std::os::unix::fs::symlink(outside.path(), target.path().join(hash.prefix())).unwrap();
        let report = replicate_to_disk(&store, target.path(), &[hash])
            .await
            .unwrap();
        assert!(!report.fully_verified());
        assert_eq!(std::fs::read_dir(outside.path()).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn corrupt_source_cannot_publish_an_object() {
        let source = tempfile::tempdir().unwrap();
        let target = destination();
        let store = ObjectStore::with_local_path(source.path().into());
        let hash = store.put(b"source integrity matters").await.unwrap();
        std::fs::write(
            source.path().join(hash.prefix()).join(hash.hex()),
            b"corrupt source",
        )
        .unwrap();
        let report = replicate_to_disk(&store, target.path(), std::slice::from_ref(&hash))
            .await
            .unwrap();
        assert!(!report.fully_verified());
        assert!(!target.path().join(hash.prefix()).join(hash.hex()).exists());
    }

    #[tokio::test]
    async fn backup_repairs_partial_existing_object() {
        let source = tempfile::tempdir().unwrap();
        let target = destination();
        let store = ObjectStore::with_local_path(source.path().into());
        let content = b"complete disposable backup object";
        let hash = store.put(content).await.unwrap();
        let path = target.path().join(hash.prefix()).join(hash.hex());
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &content[..7]).unwrap();

        let report = replicate_to_disk(&store, target.path(), std::slice::from_ref(&hash))
            .await
            .unwrap();
        assert!(report.fully_verified());
        assert_eq!(report.copied, vec![hash]);
        assert_eq!(std::fs::read(path).unwrap(), content);
    }

    #[tokio::test]
    async fn backup_does_not_verify_corruption_without_a_repair_source() {
        let source = tempfile::tempdir().unwrap();
        let target = destination();
        let store = ObjectStore::with_local_path(source.path().into());
        let hash = ContentHash::from_bytes(b"missing original");
        let path = target.path().join(hash.prefix()).join(hash.hex());
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"corrupt").unwrap();

        let report = replicate_to_disk(&store, target.path(), &[hash])
            .await
            .unwrap();
        assert!(!report.fully_verified());
        assert_eq!(report.failed.len(), 1);
        assert!(report.skipped.is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn backup_refuses_replaced_target() {
        use crate::store::FnPeerFetch;
        use std::sync::Arc;
        let source = tempfile::tempdir().unwrap();
        let parent = destination();
        let root = parent.path().join("target");
        std::fs::create_dir(&root).unwrap();
        let old = parent.path().join("removed-target");
        let store = ObjectStore::with_local_path(source.path().into());
        let content = b"never write onto replacement drive".to_vec();
        let hash = ContentHash::from_bytes(&content);
        let switched = root.clone();
        store.set_peer_fetcher(Arc::new(FnPeerFetch(move |_| {
            let content = content.clone();
            let switched = switched.clone();
            let old = old.clone();
            Box::pin(async move {
                std::fs::rename(&switched, old)?;
                std::fs::create_dir(&switched)?;
                Ok(content)
            }) as futures::future::BoxFuture<'static, Result<Vec<u8>>>
        })));
        let report = replicate_to_disk(&store, &root, &[hash]).await.unwrap();
        assert!(!report.fully_verified());
        assert_eq!(std::fs::read_dir(root).unwrap().count(), 0);
    }

    #[tokio::test]
    async fn replicate_round_trips_and_verifies() {
        let store_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(store_dir.path().to_path_buf());

        // Publish a few blobs into the source store.
        let h1 = store.put(b"first curated blob").await.unwrap();
        let h2 = store.put(b"second curated blob").await.unwrap();
        let h3 = store.put(b"third curated blob").await.unwrap();
        let selection = vec![h1, h2, h3];

        // Replicate the curated set onto the backup target.
        let report = replicate_to_disk(&store, target_dir.path(), &selection)
            .await
            .unwrap();
        assert_eq!(report.copied.len(), 3);
        assert!(report.skipped.is_empty());
        assert!(report.fully_verified());

        // The bytes on the target match the source bit-for-bit.
        let target = LocalBackend::new(target_dir.path().to_path_buf());
        assert_eq!(target.get(&h1).await.unwrap(), b"first curated blob");
        assert_eq!(target.get(&h2).await.unwrap(), b"second curated blob");
        assert_eq!(target.get(&h3).await.unwrap(), b"third curated blob");
    }

    #[tokio::test]
    async fn rerun_is_incremental() {
        let store_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(store_dir.path().to_path_buf());

        let h1 = store.put(b"already there").await.unwrap();
        let first = replicate_to_disk(&store, target_dir.path(), std::slice::from_ref(&h1))
            .await
            .unwrap();
        assert_eq!(first.copied.len(), 1);

        // A second blob is added; re-running skips the present one, copies the new.
        let h2 = store.put(b"newly added").await.unwrap();
        let second = replicate_to_disk(&store, target_dir.path(), &[h1, h2])
            .await
            .unwrap();
        assert_eq!(second.skipped, vec![h1]);
        assert_eq!(second.copied, vec![h2]);
    }

    #[tokio::test]
    async fn verify_catches_tampering() {
        let store_dir = tempfile::tempdir().unwrap();
        let target_dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(store_dir.path().to_path_buf());

        let good = store.put(b"sound object").await.unwrap();
        let rotten = store.put(b"will be tampered").await.unwrap();
        let missing = ContentHash::from_bytes(b"never backed up");

        replicate_to_disk(&store, target_dir.path(), &[good, rotten])
            .await
            .unwrap();

        // Tamper: overwrite the rotten object's file with different bytes,
        // keeping its (now-wrong) hash-named path — simulating bit-rot.
        let rotten_path = target_dir.path().join(rotten.prefix()).join(rotten.hex());
        tokio::fs::write(&rotten_path, b"corrupted on the drawer drive")
            .await
            .unwrap();

        let report = verify_backup(
            target_dir.path(),
            &[good, rotten, missing],
        )
        .await
        .unwrap();

        assert!(!report.fully_verified());
        assert!(report.skipped.contains(&good)); // present + verified
                                                 // Both the rotted and the never-backed-up object are caught.
        let failed: Vec<&ContentHash> = report.failed.iter().map(|(h, _)| h).collect();
        assert!(failed.contains(&&rotten));
        assert!(failed.contains(&&missing));
    }
}
