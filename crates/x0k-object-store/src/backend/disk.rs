//! External-disk read tier (reference-in-place).
//!
//! Per `corpora/x0k/decisions/architecture/substrate/external-disk-storage-tier.md` §1, §4: a
//! mounted external disk participates as a read-only [`Backend`]. Two on-disk
//! shapes coexist behind one tier:
//!
//! - **x0k-shaped fan-out** (`<root>/<first-2-hex>/<full-hash>`): a disk
//!   written by another x0k node, readable with no import step — the directory
//!   *is* the index.
//! - **Reference-in-place** (a films drive of ordinary files): arbitrary files
//!   hashed *lazily* into a `hash → path` map. No bytes are copied; the films
//!   live where they live. The map is rebuildable state, not a durability
//!   proof.
//!
//! The tier is read-only in the resolution path: `put`/`delete` are rejected.
//! `get` never promotes a hit "down" into the local cache — a 4 GB film
//! faulted from the films drive must not silently fill the main disk
//! (§2). Promotion is the explicit ingest/backup operation in `backup.rs`.

use anyhow::{bail, Result};
use async_trait::async_trait;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use crate::volume::ResolvedVolumeBinding;

use super::Backend;
use crate::hash::ContentHash;

/// A read-only backend over a mounted external disk, addressing its contents
/// by content hash. Reference-in-place: ordinary files are hashed lazily and
/// memoized in a `hash → path` index that is rebuilt by re-scanning.
pub struct DiskBackend {
    binding: Arc<ResolvedVolumeBinding>,
    /// Mount path the disk is rooted at (e.g. `/mnt/filme`).
    mount: PathBuf,
    /// Memoized `hash → path` index. Built lazily on first miss by scanning
    /// the mount and hashing files. Rebuildable; never a durability proof.
    index: RwLock<HashMap<ContentHash, PathBuf>>,
    /// Whether the full scan has been performed at least once. A second miss
    /// after a completed scan is a genuine not-found, not a stale index.
    scanned: RwLock<bool>,
}

impl DiskBackend {
    /// Create a read tier from its owner's resolved volume binding.
    /// The content index is built lazily on first request or via [`Self::index`].
    pub fn new(binding: Arc<ResolvedVolumeBinding>) -> Self {
        Self {
            mount: binding.mount_path().into(),
            binding,
            index: RwLock::new(HashMap::new()),
            scanned: RwLock::new(false),
        }
    }

    /// Is the mount currently present? An unmounted/removed disk drops out of
    /// the resolution set (§5); `get` checks this before scanning so a tier
    /// gone-by-the-read fails over to the next tier rather than erroring.
    pub fn is_present(&self) -> bool {
        self.binding.identity().is_ok()
    }

    /// Eagerly build the full `hash → path` index by walking the mount and
    /// hashing every regular file. Returns the number of objects indexed.
    ///
    /// This is the "background index pass" of §4: it amortizes the lazy
    /// first-request cost and makes the whole drive's content known. A films
    /// archive wanted as a backup proof needs this; an occasional read source
    /// is fine with the lazy path.
    pub async fn index(&self) -> Result<usize> {
        let map = self.scan().await?;
        let n = map.len();
        *self.index.write().expect("index lock poisoned") = map;
        *self.scanned.write().expect("scanned lock poisoned") = true;
        Ok(n)
    }

    /// Walk the mount, hashing every regular file into a `hash → path` map.
    /// Recognizes the x0k fan-out shape (a 64-hex filename whose bytes hash to
    /// itself) without re-reading, but still verifies by content so a renamed
    /// or corrupted fan-out file is addressed by its *true* hash.
    async fn scan(&self) -> Result<HashMap<ContentHash, PathBuf>> {
        let mount = self.mount.clone();
        let binding = self.binding.clone();
        // Walking + hashing is blocking, file-heavy work; keep it off the
        // async reactor.
        tokio::task::spawn_blocking(move || -> Result<HashMap<ContentHash, PathBuf>> {
            binding.identity()?;
            let mut map = HashMap::new();
            let mut stack = vec![mount.clone()];
            while let Some(dir) = stack.pop() {
                let entries = match std::fs::read_dir(&dir) {
                    Ok(e) => e,
                    // A disk that vanishes mid-scan, or an unreadable subtree,
                    // is skipped rather than aborting the whole index.
                    Err(_) => continue,
                };
                for entry in entries.flatten() {
                    let path = entry.path();
                    let Ok(ft) = entry.file_type() else { continue };
                    if ft.is_dir() {
                        stack.push(path);
                    } else if ft.is_file() {
                        if let Ok(bytes) = binding.read_relative(path.strip_prefix(&mount)?) {
                            let hash = ContentHash::from_bytes(&bytes);
                            // First-wins: a hash already mapped keeps its
                            // earlier path (dedup across identical files).
                            map.entry(hash).or_insert(path);
                        }
                    }
                }
            }
            binding.identity()?;
            Ok(map)
        })
        .await?
    }

    /// Hash a single file at `path` (relative to the mount) and memoize it.
    /// Used by the lazy path when a requested hash isn't indexed yet but the
    /// caller knows a candidate path.
    pub async fn index_file(&self, path: impl AsRef<Path>) -> Result<ContentHash> {
        let relative = path.as_ref().to_path_buf();
        let binding = self.binding.clone();
        let bytes = tokio::task::spawn_blocking(move || binding.read_relative(&relative)).await??;
        let path = self.mount.join(path);
        let hash = ContentHash::from_bytes(&bytes);
        self.index
            .write()
            .expect("index lock poisoned")
            .insert(hash, path);
        Ok(hash)
    }

    fn lookup(&self, hash: &ContentHash) -> Option<PathBuf> {
        self.index
            .read()
            .expect("index lock poisoned")
            .get(hash)
            .cloned()
    }

    /// Resolve a hash to a path, scanning lazily on first miss. Returns `None`
    /// if the disk is absent or the hash is genuinely not present after a full
    /// scan.
    async fn resolve(&self, hash: &ContentHash) -> Result<Option<PathBuf>> {
        if !self.is_present() {
            return Ok(None);
        }
        // x0k fan-out fast path: if the disk holds an object at the canonical
        // fan-out location, take it without a full scan.
        let fanout = self.mount.join(hash.prefix()).join(hash.hex());
        if tokio::fs::try_exists(&fanout).await.unwrap_or(false) {
            return Ok(Some(fanout));
        }
        if let Some(path) = self.lookup(hash) {
            return Ok(Some(path));
        }
        // Already fully scanned and still a miss → genuine not-found.
        if *self.scanned.read().expect("scanned lock poisoned") {
            return Ok(None);
        }
        // Lazy scan: build the index once, then look up.
        self.index().await?;
        Ok(self.lookup(hash))
    }
}

#[async_trait]
impl Backend for DiskBackend {
    /// Returns bytes only after rehashing them: a fan-out name and an index
    /// entry are both claims about content that the disk can falsify (a file
    /// edited after indexing, a corrupt hash-named file). A mismatch drops the
    /// index entry and fails the read.
    async fn get(&self, hash: &ContentHash) -> Result<Vec<u8>> {
        let Some(path) = self.resolve(hash).await? else {
            bail!("Object {hash} not present on external disk {}", self.mount.display())
        };
        let relative = path.strip_prefix(&self.mount)?.to_path_buf();
        let binding = self.binding.clone();
        let bytes = tokio::task::spawn_blocking(move || binding.read_relative(&relative)).await??;
        let actual = ContentHash::from_bytes(&bytes);
        if actual != *hash {
            let mut index = self.index.write().expect("index lock poisoned");
            if index.get(hash) == Some(&path) {
                index.remove(hash);
            }
            bail!(
                "external disk file {} holds {actual}, not requested object {hash}",
                path.display()
            );
        }
        Ok(bytes)
    }

    async fn put(&self, _hash: &ContentHash, _content: &[u8]) -> Result<()> {
        bail!(
            "external-disk read tier is read-only; writes go through the explicit backup operation"
        )
    }

    async fn exists(&self, hash: &ContentHash) -> Result<bool> {
        Ok(self.resolve(hash).await?.is_some())
    }

    async fn delete(&self, _hash: &ContentHash) -> Result<()> {
        bail!("external-disk read tier is read-only")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture_disk(path: impl AsRef<Path>) -> DiskBackend {
        DiskBackend::new(Arc::new(ResolvedVolumeBinding::test_directory(path.as_ref()).unwrap()))
    }

    #[tokio::test]
    async fn reference_in_place_hashes_arbitrary_file() {
        // A "films drive" of ordinary files: a file under the mount becomes
        // fetchable by its BLAKE3 hash with no copy.
        let dir = tempfile::tempdir().unwrap();
        let film = dir.path().join("Some Movie (1999)/movie.txt");
        tokio::fs::create_dir_all(film.parent().unwrap())
            .await
            .unwrap();
        let bytes = b"pretend this is a film";
        tokio::fs::write(&film, bytes).await.unwrap();

        let disk = fixture_disk(dir.path());
        let hash = ContentHash::from_bytes(bytes);

        assert!(disk.exists(&hash).await.unwrap());
        assert_eq!(disk.get(&hash).await.unwrap(), bytes);
    }

    #[tokio::test]
    async fn reads_c0k_fanout_without_full_scan() {
        let dir = tempfile::tempdir().unwrap();
        let bytes = b"fanout object";
        let hash = ContentHash::from_bytes(bytes);
        let obj = dir.path().join(hash.prefix()).join(hash.hex());
        tokio::fs::create_dir_all(obj.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&obj, bytes).await.unwrap();

        let disk = fixture_disk(dir.path());
        // No scan has run; the fan-out fast path must still resolve.
        assert_eq!(disk.get(&hash).await.unwrap(), bytes);
        assert!(!*disk.scanned.read().unwrap());
    }

    #[tokio::test]
    async fn absent_mount_resolves_to_none() {
        let dir = tempfile::tempdir().unwrap();
        let disk = fixture_disk(dir.path());
        drop(dir);
        let hash = ContentHash::from_bytes(b"x");
        assert!(!disk.is_present());
        assert!(!disk.exists(&hash).await.unwrap());
        assert!(disk.get(&hash).await.is_err());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn indexing_rejects_escape_and_replaced_mount() {
        let parent = tempfile::tempdir().unwrap();
        let mount = parent.path().join("mount");
        std::fs::create_dir(&mount).unwrap();
        std::fs::write(parent.path().join("outside"), b"outside").unwrap();
        std::fs::write(mount.join("inside"), b"original").unwrap();
        std::os::unix::fs::symlink(parent.path().join("outside"), mount.join("link")).unwrap();
        let disk = fixture_disk(&mount);
        assert!(disk.index_file("../outside").await.is_err());
        assert!(disk.index_file(parent.path().join("outside")).await.is_err());
        assert!(disk.index_file("link").await.is_err());
        let hash = disk.index_file("inside").await.unwrap();
        assert_eq!(disk.get(&hash).await.unwrap(), b"original");
        std::fs::rename(&mount, parent.path().join("detached")).unwrap();
        std::fs::create_dir(&mount).unwrap();
        std::fs::write(mount.join("inside"), b"replacement").unwrap();
        assert!(!disk.is_present());
        assert!(disk.index_file("inside").await.is_err());
        assert!(disk.get(&hash).await.is_err());
    }

    #[tokio::test]
    async fn corrupt_fanout_file_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let hash = ContentHash::from_bytes(b"fanout object");
        let obj = dir.path().join(hash.prefix()).join(hash.hex());
        std::fs::create_dir_all(obj.parent().unwrap()).unwrap();
        std::fs::write(&obj, b"bit-rotted bytes").unwrap();
        let disk = fixture_disk(dir.path());
        let err = disk.get(&hash).await.unwrap_err().to_string();
        assert!(err.contains("not requested object"), "{err}");
    }

    #[tokio::test]
    async fn indexed_file_changed_after_indexing_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("doc.txt"), b"original").unwrap();
        let disk = fixture_disk(dir.path());
        let hash = disk.index_file("doc.txt").await.unwrap();
        std::fs::write(dir.path().join("doc.txt"), b"edited later").unwrap();
        assert!(disk.get(&hash).await.is_err());
        assert!(disk.lookup(&hash).is_none(), "a falsified entry leaves the index");
    }

    #[tokio::test]
    async fn writes_are_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let disk = fixture_disk(dir.path());
        let hash = ContentHash::from_bytes(b"x");
        assert!(disk.put(&hash, b"x").await.is_err());
        assert!(disk.delete(&hash).await.is_err());
    }

    /// Real-disk proof against the operator's films drive at `/mnt/filme`.
    /// Self-skips if the mount is absent (CI, other machines), so it never
    /// flakes; on the host where the drive is mounted it proves a real film-
    /// drive file is fetchable through `ObjectStore::get` by its true BLAKE3
    /// hash, with no copy and no local promotion.
    #[tokio::test]
    async fn real_films_drive_file_is_fetchable_by_hash() {
        use crate::store::ObjectStore;
        use std::sync::Arc;

        let mount = Path::new("/mnt/filme");
        let probe = mount.join("code.txt");
        if !probe.is_file() {
            eprintln!("/mnt/filme/code.txt absent — skipping real-disk proof");
            return;
        }

        // Compute the file's true BLAKE3 hash directly from its bytes.
        let bytes = tokio::fs::read(&probe).await.unwrap();
        let hash = ContentHash::from_bytes(&bytes);

        // Build a store whose ONLY source of these bytes is the films drive
        // read tier (local root is an empty temp dir). We index the known path
        // directly rather than scanning all 751 GB — the lazy-on-known-path
        // flow (a background index pass would map the same hash → path).
        let local_dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(local_dir.path().to_path_buf());
        let disk = Arc::new(fixture_disk(mount));
        let indexed = disk.index_file("code.txt").await.unwrap();
        assert_eq!(indexed, hash, "indexed file hashes to its true BLAKE3");
        store.register_read_tier(disk);

        // get(hash) resolves the real film-drive file via the disk tier.
        let fetched = store.get(&hash).await.unwrap();
        assert_eq!(fetched, bytes);
        // And it was NOT copied into the local cache.
        assert!(!store.exists_local(&hash).await.unwrap());
    }

    #[tokio::test]
    async fn missing_hash_after_scan_is_not_found() {
        let dir = tempfile::tempdir().unwrap();
        tokio::fs::write(dir.path().join("a.txt"), b"a")
            .await
            .unwrap();
        let disk = fixture_disk(dir.path());
        let absent = ContentHash::from_bytes(b"not on disk");
        assert!(!disk.exists(&absent).await.unwrap());
        // The scan ran; a second miss is cheap (no rescan).
        assert!(*disk.scanned.read().unwrap());
    }
}
