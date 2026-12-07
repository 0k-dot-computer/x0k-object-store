//! Local filesystem backend
//!
//! Stores objects at `~/.0k/objects/<first-2-hex>/<full-hash>` with
//! fan-out to avoid huge directories.

use anyhow::{ensure, Context, Result};
use async_trait::async_trait;
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
#[cfg(unix)]
use std::{fs::File, os::unix::fs::MetadataExt};
use std::sync::Arc;

use super::Backend;
use crate::hash::{ContentHash, HashAlg};

/// Observed identity of a pinned directory, independent of capture contents.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct DirectoryIdentity {
    pub device: u64,
    pub inode: u64,
}

/// Local filesystem content-addressed store
#[derive(Clone)]
pub struct LocalBackend {
    root: PathBuf,
    volume: Option<Arc<crate::volume::ResolvedVolumeBinding>>,
    #[cfg(unix)]
    pinned: Option<Arc<File>>,
}

impl LocalBackend {
    /// Create a new local backend at the given root directory
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            volume: None,
            #[cfg(unix)]
            pinned: None,
        }
    }

    /// Open an existing backup target. Never create its mount path. Operations
    /// remain anchored to this directory handle and refuse path replacement.
    pub fn open_target(root: PathBuf) -> Result<Self> {
        #[cfg(unix)]
        {
            ensure!(
                std::fs::symlink_metadata(&root)?.is_dir(),
                "backup target must be an existing directory"
            );
            let root = root.canonicalize()?;
            let directory = Arc::new(File::open(&root)?);
            let target = Self {
                root,
                volume: None,
                pinned: Some(directory),
            };
            target.check_target()?;
            Ok(target)
        }
        #[cfg(not(unix))]
        anyhow::bail!("pinned backup targets are not supported on this platform")
    }

    pub(crate) fn root(&self) -> &std::path::Path { &self.root }

    pub(crate) fn bind_volume(&mut self, volume: Arc<crate::volume::ResolvedVolumeBinding>) {
        self.volume = Some(volume);
    }

    pub(crate) fn target_identity(&self) -> Result<crate::volume::TargetIdentity> {
        Ok(crate::volume::TargetIdentity { directory: Some(self.directory_identity()?),
            volume: self.volume.as_ref().map(|binding| binding.identity()).transpose()?, bucket: None })
    }

    pub(crate) fn open_child_directory(&self, relative: &std::path::Path) -> Result<Self> {
        ensure!(!relative.as_os_str().is_empty(), "store directory must be a confined child");
        #[cfg(unix)]
        {
            let directory = self.open_directory_relative(relative, true)?;
            let child = Self { root: self.root.join(relative), volume: self.volume.clone(),
                pinned: Some(Arc::new(directory)) };
            child.check_target()?;
            Ok(child)
        }
        #[cfg(not(unix))]
        anyhow::bail!("pinned directories are unsupported on this platform")
    }

    /// Preserve the original handle; never acquire authority by reopening a path.
    #[cfg(feature = "x0k-integration")]
    pub(crate) fn pinned_clone(&self) -> Result<Self> {
        self.directory_identity()?;
        Ok(self.clone())
    }

    pub(crate) fn directory_identity(&self) -> Result<DirectoryIdentity> {
        #[cfg(unix)]
        {
            self.check_target()?;
            let opened = self.pinned.as_ref().context("target directory is not pinned")?.metadata()?;
            Ok(DirectoryIdentity { device: opened.dev(), inode: opened.ino() })
        }
        #[cfg(not(unix))]
        anyhow::bail!("pinned targets are not supported on this platform")
    }

    #[cfg(unix)]
    fn check_target(&self) -> Result<()> {
        if let Some(volume) = &self.volume { volume.identity()?; }
        if let Some(directory) = &self.pinned {
            let opened = directory.metadata()?;
            let present = std::fs::symlink_metadata(&self.root)
                .context("backup target is no longer mounted at its opened path")?;
            // Pinned by backup_refuses_replaced_target. A replacement directory
            // at the same path cannot acquire the original write capability.
            ensure!(
                present.is_dir() && present.dev() == opened.dev() && present.ino() == opened.ino(),
                "backup target identity changed; refusing replacement destination"
            );
        }
        Ok(())
    }

    #[cfg(unix)]
    fn open_directory_relative(&self, relative: &std::path::Path, create: bool) -> Result<File> {
        use rustix::fs::{mkdirat, openat, Mode, OFlags};
        self.check_target()?;
        let root = self.pinned.as_ref().context("target directory is not pinned")?;
        let mut directory = root.try_clone()?;
        for component in relative.components() {
            let std::path::Component::Normal(name) = component else {
                anyhow::bail!("directory path escapes pinned root");
            };
            if create {
                match mkdirat(&directory, name, Mode::RWXU) {
                    Ok(()) => rustix::fs::fsync(&directory)?,
                    Err(rustix::io::Errno::EXIST) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            directory = File::from(openat(&directory, name,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC, Mode::empty())?);
            ensure!(directory.metadata()?.dev() == root.metadata()?.dev(),
                "directory is on a different filesystem");
        }
        self.check_target()?;
        Ok(directory)
    }

    #[cfg(unix)]
    fn prefix_directory(&self, hash: &ContentHash, create: bool) -> Result<File> {
        self.open_directory_relative(std::path::Path::new(&hash.prefix()), create)
    }

    pub(crate) fn read_relative_file(&self, relative: &std::path::Path) -> Result<Vec<u8>> {
        #[cfg(unix)]
        {
            use rustix::fs::{openat, Mode, OFlags};
            ensure!(relative.components().all(|c| matches!(c, std::path::Component::Normal(_))),
                "file path escapes pinned root");
            let parent = relative.parent().context("missing relative file parent")?;
            let name = relative.file_name().context("missing relative filename")?;
            let directory = self.open_directory_relative(parent, false)?;
            let mut file = File::from(openat(&directory, name,
                OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC, Mode::empty())?);
            let metadata = file.metadata()?;
            ensure!(metadata.is_file() && metadata.dev() == self.directory_identity()?.device,
                "not a regular file on the bound filesystem");
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)?;
            self.check_target()?;
            Ok(bytes)
        }
        #[cfg(not(unix))]
        anyhow::bail!("pinned reads are unsupported on this platform")
    }

    #[cfg(unix)]
    fn read_pinned(&self, hash: &ContentHash) -> Result<Vec<u8>> {
        self.read_relative_file(&std::path::Path::new(&hash.prefix()).join(hash.hex()))
    }

    /// Publish only verified bytes; a failure before rename leaves the
    /// incumbent untouched. No partially written object gets a final name.
    fn put_sync(&self, hash: &ContentHash, content: &[u8]) -> Result<()> {
        ensure_blake3(hash)?;
        ensure!(
            ContentHash::from_bytes(content) == *hash,
            "object bytes do not match their address"
        );
        #[cfg(unix)]
        {
            use rustix::fs::{openat, renameat, unlinkat, AtFlags, Mode, OFlags};
            if self.pinned.is_none() {
                std::fs::create_dir_all(&self.root)?;
                return Self::open_target(self.root.clone())?.put_sync(hash, content);
            }
            let directory = self.prefix_directory(hash, true)?;
            let temporary = format!(".x0k-pending-{}", uuid::Uuid::new_v4());
            let result = (|| -> Result<()> {
                let mut file = File::from(openat(
                    &directory,
                    temporary.as_str(),
                    OFlags::RDWR
                        | OFlags::CREATE
                        | OFlags::EXCL
                        | OFlags::NOFOLLOW
                        | OFlags::CLOEXEC,
                    Mode::RUSR | Mode::WUSR,
                )?);
                file.write_all(content)?;
                file.sync_all()?;
                verify_file(&mut file, hash)?;
                self.check_target()?;
                renameat(&directory, temporary.as_str(), &directory, hash.hex().as_str())?;
                rustix::fs::fsync(&directory)?;
                #[cfg(target_os = "macos")]
                rustix::fs::fcntl_fullfsync(&file)?;
                self.check_target()?;
                Ok(())
            })();
            let _ = unlinkat(&directory, temporary.as_str(), AtFlags::empty());
            result
        }
        #[cfg(not(unix))]
        {
            let path = self.object_path(hash);
            let parent = path.parent().context("object path has no parent")?;
            std::fs::create_dir_all(parent)?;
            let mut temporary = tempfile::NamedTempFile::new_in(parent)?;
            temporary.write_all(content)?;
            temporary.as_file().sync_all()?;
            verify_file(temporary.as_file_mut(), hash)?;
            temporary.persist(path)?;
            Ok(())
        }
    }

    /// Get the storage path for a given hash
    fn object_path(&self, hash: &ContentHash) -> PathBuf {
        self.root.join(hash.prefix()).join(hash.hex())
    }

    /// The length of the file holding `hash`, from its metadata; `None` when
    /// it cannot be read. A hint for budgeting, never a check.
    pub(crate) async fn len_hint(&self, hash: &ContentHash) -> Option<u64> {
        tokio::fs::metadata(self.object_path(hash)).await.ok().map(|metadata| metadata.len())
    }

    /// List locally-materialized object hashes.
    pub async fn list_hashes(&self) -> Result<Vec<ContentHash>> {
        let mut hashes = Vec::new();
        let mut prefixes = match tokio::fs::read_dir(&self.root).await {
            Ok(prefixes) => prefixes,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(hashes),
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("Failed to read object root {}", self.root.display())
                });
            }
        };

        while let Some(prefix_entry) = prefixes.next_entry().await? {
            let prefix_path = prefix_entry.path();
            if !prefix_path.is_dir() {
                continue;
            }
            let prefix = prefix_entry.file_name();
            let prefix = prefix.to_string_lossy();
            if prefix.len() != 2 || !prefix.chars().all(|c| c.is_ascii_hexdigit()) {
                continue;
            }

            let mut entries = tokio::fs::read_dir(prefix_path).await?;
            while let Some(entry) = entries.next_entry().await? {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if name.len() != 64 || !name.chars().all(|c| c.is_ascii_hexdigit()) {
                    continue;
                }
                if !name.starts_with(prefix.as_ref()) {
                    continue;
                }
                if let Ok(hash) = ContentHash::parse(&name) {
                    hashes.push(hash);
                }
            }
        }

        hashes.sort();
        hashes.dedup();
        Ok(hashes)
    }
}

#[async_trait]
impl super::Listable for LocalBackend {
    async fn held_hashes(&self) -> Result<Vec<ContentHash>> {
        LocalBackend::list_hashes(self).await
    }
}

#[async_trait]
impl Backend for LocalBackend {
    async fn get(&self, hash: &ContentHash) -> Result<Vec<u8>> {
        ensure_blake3(hash)?;
        #[cfg(unix)]
        if self.pinned.is_some() {
            let target = self.clone();
            let hash = *hash;
            return tokio::task::spawn_blocking(move || target.read_pinned(&hash)).await?;
        }
        let path = self.object_path(hash);
        tokio::fs::read(&path)
            .await
            .with_context(|| format!("Failed to read object {}", hash))
    }

    async fn put(&self, hash: &ContentHash, content: &[u8]) -> Result<()> {
        let target = self.clone();
        let hash = *hash;
        let content = content.to_vec();
        tokio::task::spawn_blocking(move || target.put_sync(&hash, &content)).await?
    }

    async fn exists(&self, hash: &ContentHash) -> Result<bool> {
        ensure_blake3(hash)?;
        #[cfg(unix)]
        self.check_target()?;
        let path = self.object_path(hash);
        Ok(path.exists())
    }

    async fn delete(&self, hash: &ContentHash) -> Result<()> {
        ensure_blake3(hash)?;
        #[cfg(unix)]
        ensure!(
            self.pinned.is_none(),
            "backup target deletion requires a separate capability"
        );
        let path = self.object_path(hash);
        if path.exists() {
            tokio::fs::remove_file(&path)
                .await
                .with_context(|| format!("Failed to delete object {}", hash))?;
        }
        Ok(())
    }
}

/// Refuse an address this backend cannot hold: objects are named by their
/// BLAKE3 digest.
fn ensure_blake3(hash: &ContentHash) -> Result<()> {
    ensure!(
        hash.alg() == HashAlg::Blake3,
        "object address must be a lowercase BLAKE3 digest"
    );
    Ok(())
}

fn verify_file(file: &mut std::fs::File, expected: &ContentHash) -> Result<()> {
    file.seek(SeekFrom::Start(0))?;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let count = file.read(&mut buffer)?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
    }
    ensure!(
        ContentHash::from_digest(HashAlg::Blake3, *hasher.finalize().as_bytes()) == *expected,
        "written object failed read-back verification"
    );
    Ok(())
}

/// Get the default object store root path (`~/.0k/objects`).
///
/// PHASE-D: ambient default, callers migrating. Discovery belongs to the
/// assembly side — production callers resolve the root via
/// `x0k_env::profile::objects_dir()` and pass it to [`ObjectStore::open`].
/// This helper survives for `ObjectStore::new` back-compat only; it is
/// never called during edge construction with an explicit root.
///
/// [`ObjectStore::open`]: crate::store::ObjectStore::open
pub fn default_store_root() -> Result<PathBuf> {
    let home = dirs::home_dir().context("Could not determine home directory")?;
    Ok(home.join(".0k").join("objects"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn wrong_address_write_preserves_published_object() {
        let dir = tempfile::tempdir().unwrap();
        let backend = LocalBackend::new(dir.path().into());
        let content = b"verified incumbent";
        let hash = ContentHash::from_bytes(content);
        backend.put(&hash, content).await.unwrap();
        assert!(backend.put(&hash, b"wrong bytes").await.is_err());
        assert_eq!(backend.get(&hash).await.unwrap(), content);
    }

    #[tokio::test]
    async fn test_local_put_get() {
        let dir = tempfile::tempdir().unwrap();
        let backend = LocalBackend::new(dir.path().to_path_buf());

        let content = b"hello world";
        let hash = ContentHash::from_bytes(content);

        backend.put(&hash, content).await.unwrap();
        assert!(backend.exists(&hash).await.unwrap());

        let retrieved = backend.get(&hash).await.unwrap();
        assert_eq!(retrieved, content);
    }

    #[tokio::test]
    async fn test_local_delete() {
        let dir = tempfile::tempdir().unwrap();
        let backend = LocalBackend::new(dir.path().to_path_buf());

        let content = b"test data";
        let hash = ContentHash::from_bytes(content);

        backend.put(&hash, content).await.unwrap();
        assert!(backend.exists(&hash).await.unwrap());

        backend.delete(&hash).await.unwrap();
        assert!(!backend.exists(&hash).await.unwrap());
    }

    #[tokio::test]
    async fn test_local_get_missing() {
        let dir = tempfile::tempdir().unwrap();
        let backend = LocalBackend::new(dir.path().to_path_buf());

        let hash = ContentHash::from_bytes(b"never stored");
        assert!(backend.get(&hash).await.is_err());
    }

    #[tokio::test]
    async fn test_local_fan_out() {
        let dir = tempfile::tempdir().unwrap();
        let backend = LocalBackend::new(dir.path().to_path_buf());

        let content = b"fan out test";
        let hash = ContentHash::from_bytes(content);

        backend.put(&hash, content).await.unwrap();

        // Verify fan-out directory structure
        let expected_path = dir.path().join(hash.prefix()).join(hash.hex());
        assert!(expected_path.exists());
    }
}
