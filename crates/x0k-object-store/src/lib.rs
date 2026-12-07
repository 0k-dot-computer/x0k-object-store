//! Content-addressed object store with local and S3-compatible backends
//!
//! Provides directory-scoped manifests (`.x0k-objects.toml`) tracked by jj,
//! while actual large files are stored in a content-addressed object store.

pub mod backend;
pub mod backup;
#[cfg(feature = "x0k-integration")]
pub mod capture;
pub mod volume;
pub mod hash;
pub mod manifest;
#[cfg(feature = "sync")]
pub mod payload_provider;
pub mod sealed;
pub mod sealed_stream;
pub mod selection;
pub mod store;
pub mod sync;
pub mod tree;
#[cfg(feature = "x0k-integration")]
pub mod uri_resolver;

pub use backend::disk::DiskBackend;
pub use backup::{replicate_to_disk, verify_backup, BackupReport, ObjectOutcome};
pub use hash::{ContentHash, ContentHashError, HashAlg};
pub use manifest::{Manifest, ObjectEntry, MANIFEST_FILENAME};
#[cfg(feature = "sync")]
pub use payload_provider::ObjectStorePayloadProvider;
pub use sealed::Sealer;
pub use selection::{CuratedSet, Selector};
pub use store::{FnPeerFetch, ObjectStore, ObjectStoreConfig, PeerFetch, PushLocalReport, PushProgress};
pub use sync::{SyncDestination, SyncDestinationConfig};
pub use tree::{
    fetch_all, manifest_dirs, reconcile_manifest_moves, reconcile_moves, verify_tree, FetchReport,
    MoveRecord, ReconcileMovesReport, VerifyReport, VerifyScope,
};
#[cfg(feature = "x0k-integration")]
pub use uri_resolver::ObjectResolver;

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};
#[cfg(feature = "x0k-integration")]
use std::{collections::BTreeMap, collections::HashMap};

#[cfg(feature = "x0k-integration")]
use x0k_env::activity::{emit_artifact_lineage_milestone, ArtifactLineageMilestoneSpec};
#[cfg(feature = "x0k-integration")]
use x0k_types::{ArtifactLineageRecord, FileMaterializationRecord};

#[cfg(feature = "x0k-integration")]
fn emit_object_store_lineage(
    activity_type: &str,
    activity_data: String,
    artifact: ArtifactLineageRecord,
    file_materialization: Option<FileMaterializationRecord>,
    metadata: HashMap<String, String>,
) {
    let provenance =
        x0k_env::provenance::current_execution_provenance("artifact_lineage", "object_store");
    emit_artifact_lineage_milestone(ArtifactLineageMilestoneSpec {
        provenance: &provenance,
        activity_type,
        activity_data,
        artifact: &artifact,
        file_materialization: file_materialization.as_ref(),
        metadata,
        storage_tier: x0k_types::sink_types::StorageTier::Record,
        correlation_id: None,
        started_at_us: None,
        ended_at_us: None,
        source_file: Some(file!()),
        source_line: Some(line!()),
        source_function: None,
        source_module: Some(module_path!()),
        span_name: Some(activity_type),
    });
}

/// Add a file to the object store and its directory's manifest.
///
/// 1. Reads the file
/// 2. Stores content in the object store
/// 3. Adds entry to the nearest manifest (creating if needed)
/// 4. Appends the file to the nearest .gitignore
pub async fn add_file(store: &ObjectStore, file_path: &Path) -> Result<ContentHash> {
    add_file_to(store, file_path, None).await
}

/// Add a file to the object store and to the manifest in `manifest_dir`
/// (default: the file's own directory).
///
/// With a `manifest_dir`, the file may sit anywhere beneath it: its manifest
/// key and its `.gitignore` line (in `manifest_dir/.gitignore`) are the path
/// relative to `manifest_dir`, `/`-separated. That is what lets one manifest
/// cover a whole record directory with nested keys.
pub async fn add_file_to(
    store: &ObjectStore,
    file_path: &Path,
    manifest_dir: Option<&Path>,
) -> Result<ContentHash> {
    let file_path = file_path
        .canonicalize()
        .with_context(|| format!("File not found: {}", file_path.display()))?;

    let content = tokio::fs::read(&file_path)
        .await
        .with_context(|| format!("Failed to read {}", file_path.display()))?;

    let size = content.len() as u64;
    let hash = store.put(&content).await?;

    let dir = match manifest_dir {
        Some(dir) => dir
            .canonicalize()
            .with_context(|| format!("Manifest directory not found: {}", dir.display()))?,
        None => file_path
            .parent()
            .context("File has no parent directory")?
            .to_path_buf(),
    };
    let dir = dir.as_path();
    let relative = file_path.strip_prefix(dir).with_context(|| {
        format!(
            "{} is not inside manifest directory {}",
            file_path.display(),
            dir.display()
        )
    })?;
    let filename = manifest_key(relative)
        .with_context(|| format!("Path is not valid UTF-8: {}", relative.display()))?;

    // Load or create manifest
    let mut manifest = Manifest::load(dir)?.unwrap_or_default();
    manifest.add(&filename, hash, size);
    manifest.save(dir)?;

    // Append to .gitignore if not already present
    ensure_gitignored(dir, &filename)?;

    tracing::info!(
        hash = %hash,
        size,
        path = %file_path.display(),
        "Added file to object store"
    );

    #[cfg(feature = "x0k-integration")]
    emit_object_store_lineage(
        "artifact.object_store.imported",
        format!("Imported {} into object store", file_path.display()),
        ArtifactLineageRecord {
            artifact_id: hash.hex(),
            kind: "object_store.object".to_string(),
            native_artifact_id: None,
            content_hash: Some(hash.hex()),
            input_artifact_ids: Vec::new(),
            metadata: BTreeMap::from([
                ("operation".to_string(), "import".to_string()),
                ("manifest_dir".to_string(), dir.display().to_string()),
                ("relative_path".to_string(), filename.to_string()),
                ("size_bytes".to_string(), size.to_string()),
            ]),
        },
        Some(FileMaterializationRecord {
            artifact_id: hash.hex(),
            path: file_path.display().to_string(),
            materialization_root: Some(dir.display().to_string()),
            content_hash: Some(hash.hex()),
            materialized_at_ms: Some(x0k_types::timestamp::now_millis()),
        }),
        HashMap::new(),
    );

    Ok(hash)
}

/// Fetch a file from the object store and materialize it at the given path.
pub async fn fetch_file(store: &ObjectStore, dir: &Path, relative_path: &str) -> Result<()> {
    let manifest =
        Manifest::load(dir)?.with_context(|| format!("No manifest found in {}", dir.display()))?;

    let hash = manifest
        .get_hash(relative_path)?
        .with_context(|| format!("'{}' not found in manifest", relative_path))?;

    let content = store.get(&hash).await?;
    let target = dir.join(relative_path);

    if let Some(parent) = target.parent() {
        tokio::fs::create_dir_all(parent).await?;
    }

    tokio::fs::write(&target, &content)
        .await
        .with_context(|| format!("Failed to write {}", target.display()))?;

    tracing::info!(
        hash = %hash,
        path = %target.display(),
        "Fetched and materialized file"
    );

    #[cfg(feature = "x0k-integration")]
    emit_object_store_lineage(
        "artifact.object_store.materialized",
        format!("Materialized {} from object store", target.display()),
        ArtifactLineageRecord {
            artifact_id: hash.hex(),
            kind: "object_store.object".to_string(),
            native_artifact_id: None,
            content_hash: Some(hash.hex()),
            input_artifact_ids: Vec::new(),
            metadata: BTreeMap::from([
                ("operation".to_string(), "materialize".to_string()),
                ("manifest_dir".to_string(), dir.display().to_string()),
                ("relative_path".to_string(), relative_path.to_string()),
            ]),
        },
        Some(FileMaterializationRecord {
            artifact_id: hash.hex(),
            path: target.display().to_string(),
            materialization_root: Some(dir.display().to_string()),
            content_hash: Some(hash.hex()),
            materialized_at_ms: Some(x0k_types::timestamp::now_millis()),
        }),
        HashMap::new(),
    );

    Ok(())
}

/// Manifest key for a path relative to its manifest directory: components
/// joined with `/` on every platform. `None` if the path is not UTF-8 or is
/// empty.
pub(crate) fn manifest_key(relative: &Path) -> Option<String> {
    let parts: Option<Vec<&str>> = relative
        .components()
        .map(|c| match c {
            std::path::Component::Normal(part) => part.to_str(),
            _ => None,
        })
        .collect();
    parts.filter(|p| !p.is_empty()).map(|p| p.join("/"))
}

/// A `.gitignore` line matching exactly `key` (a manifest key relative to
/// the `.gitignore`'s directory). Glob metacharacters and a leading `#`/`!`
/// are escaped so an odd filename cannot widen or invert the rule. A key
/// containing `/` is anchored by git already; a bare name is left unanchored,
/// as it always was.
fn gitignore_pattern(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    for (i, ch) in key.chars().enumerate() {
        let leading_special = i == 0 && (ch == '#' || ch == '!');
        if leading_special || matches!(ch, '*' | '?' | '[' | '\\') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

/// Ensure a file is listed in the directory's .gitignore
pub(crate) fn ensure_gitignored(dir: &Path, key: &str) -> Result<()> {
    let gitignore_path = dir.join(".gitignore");
    let filename = gitignore_pattern(key);
    let filename = filename.as_str();
    let entry = format!("{}\n", filename);

    if gitignore_path.exists() {
        let content = std::fs::read_to_string(&gitignore_path)?;
        // Check if already ignored (exact line match)
        if content.lines().any(|line| line.trim() == filename) {
            return Ok(());
        }
        // Append
        let mut new_content = content;
        if !new_content.ends_with('\n') && !new_content.is_empty() {
            new_content.push('\n');
        }
        new_content.push_str(&entry);
        std::fs::write(&gitignore_path, new_content)?;
    } else {
        std::fs::write(&gitignore_path, entry)?;
    }

    Ok(())
}

/// Ensure a single file from a manifest is materialized on disk.
/// No-op if the file already exists with correct size.
pub async fn ensure_materialized(
    store: &ObjectStore,
    dir: &Path,
    relative_path: &str,
) -> Result<PathBuf> {
    let target = dir.join(relative_path);
    let manifest =
        Manifest::load(dir)?.with_context(|| format!("No manifest in {}", dir.display()))?;
    let entry = manifest
        .get_entry(relative_path)
        .with_context(|| format!("'{}' not in manifest", relative_path))?;

    // Fast path: file exists and size matches
    if let Ok(meta) = tokio::fs::metadata(&target).await {
        if meta.len() == entry.size {
            return Ok(target);
        }
    }

    // Materialize from object store
    fetch_file(store, dir, relative_path).await?;
    Ok(target)
}

/// Ensure all files in a manifest directory are materialized.
pub async fn ensure_all_materialized(store: &ObjectStore, dir: &Path) -> Result<Vec<PathBuf>> {
    let manifest =
        Manifest::load(dir)?.with_context(|| format!("No manifest in {}", dir.display()))?;
    let mut paths = Vec::new();
    for key in manifest.objects.keys() {
        paths.push(ensure_materialized(store, dir, key).await?);
    }
    Ok(paths)
}

/// Blocking version of `ensure_materialized` for use in sync contexts.
/// Requires an active tokio runtime.
pub fn ensure_materialized_blocking(
    store: &ObjectStore,
    dir: &Path,
    relative_path: &str,
) -> Result<PathBuf> {
    tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(ensure_materialized(store, dir, relative_path))
    })
}

/// Config file name, both per-user and in the repo's `config/`.
pub const CONFIG_FILENAME: &str = "x0k-object-store.toml";

/// Load object store config from the first location that exists, in order:
///   1. `$XDG_CONFIG_HOME/x0k/x0k-object-store.toml` (or
///      `~/.config/x0k/...`) — a per-host override, resolved via the shared
///      `x0k_env::user_config_dir()`. It replaces the repo file wholesale.
///   2. `<workspace>/config/x0k-object-store.toml`, with the workspace found
///      by `x0k_env::find_config_dir()` (`X0K_CONFIG_DIR` / `X0K_DEV_ROOT`).
///   3. The same file in the nearest checkout enclosing the current
///      directory (an ancestor holding `.git` or `.jj`), so a bare CLI run
///      anywhere in the tree picks up the fleet remote with no env set.
///
/// Returns the default (no remote configured) if none exists.
#[cfg(feature = "x0k-integration")]
fn resolve_user_config_dir() -> Option<PathBuf> {
    x0k_env::user_config_dir()
}

#[cfg(not(feature = "x0k-integration"))]
fn resolve_user_config_dir() -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os("X0K_CONFIG_USER_LAYER").filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(dir));
    }
    if let Some(xdg) = std::env::var_os("XDG_CONFIG_HOME").filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(xdg).join("x0k"));
    }
    dirs::config_dir().map(|d| d.join("x0k"))
}

#[cfg(feature = "x0k-integration")]
fn resolve_repo_config_dir() -> Option<PathBuf> {
    x0k_env::find_config_dir().ok()
}

#[cfg(not(feature = "x0k-integration"))]
fn resolve_repo_config_dir() -> Option<PathBuf> {
    if let Some(dir) = std::env::var_os("X0K_CONFIG_DIR").filter(|v| !v.is_empty()) {
        return Some(PathBuf::from(dir));
    }
    std::env::var_os("X0K_DEV_ROOT")
        .filter(|v| !v.is_empty())
        .map(|root| PathBuf::from(root).join("config"))
}

pub fn load_config() -> Result<ObjectStoreConfig> {
    let user_path = resolve_user_config_dir().map(|d| d.join(CONFIG_FILENAME));
    let repo_path = resolve_repo_config_dir().map(|d| d.join(CONFIG_FILENAME));
    let checkout_path = std::env::current_dir()
        .ok()
        .and_then(|cwd| checkout_config_path(&cwd));

    for candidate in [user_path, repo_path, checkout_path].into_iter().flatten() {
        if candidate.exists() {
            let content = std::fs::read_to_string(&candidate)
                .with_context(|| format!("Failed to read {}", candidate.display()))?;
            return toml::from_str(&content)
                .with_context(|| format!("Failed to parse {}", candidate.display()));
        }
    }

    Ok(ObjectStoreConfig::default())
}

/// `config/x0k-object-store.toml` of the nearest enclosing checkout, if that
/// file exists.
pub fn checkout_config_path(start: &Path) -> Option<PathBuf> {
    #[cfg(feature = "x0k-integration")]
    {
        x0k_env::checkout_config_dir(start)
            .map(|dir| dir.join(CONFIG_FILENAME))
            .filter(|path| path.is_file())
    }
    #[cfg(not(feature = "x0k-integration"))]
    {
        for ancestor in start.ancestors() {
            if ancestor.join(".git").exists() || ancestor.join(".jj").exists() {
                let candidate = ancestor.join("config").join(CONFIG_FILENAME);
                return candidate.is_file().then_some(candidate);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_add_and_fetch_file() {
        let store_dir = tempfile::tempdir().unwrap();
        let work_dir = tempfile::tempdir().unwrap();

        let store = ObjectStore::with_local_path(store_dir.path().to_path_buf());

        // Create a test file
        let test_file = work_dir.path().join("test.bin");
        tokio::fs::write(&test_file, b"binary content here")
            .await
            .unwrap();

        // Add it
        let hash = add_file(&store, &test_file).await.unwrap();

        // Verify manifest was created
        let manifest = Manifest::load(work_dir.path()).unwrap().unwrap();
        assert!(manifest.objects.contains_key("test.bin"));

        // Verify .gitignore was created
        let gitignore = std::fs::read_to_string(work_dir.path().join(".gitignore")).unwrap();
        assert!(gitignore.contains("test.bin"));

        // Remove the file
        tokio::fs::remove_file(&test_file).await.unwrap();
        assert!(!test_file.exists());

        // Fetch it back
        fetch_file(&store, work_dir.path(), "test.bin")
            .await
            .unwrap();
        assert!(test_file.exists());

        let retrieved = tokio::fs::read(&test_file).await.unwrap();
        assert_eq!(retrieved, b"binary content here");

        // Verify hash matches
        assert_eq!(hash, ContentHash::from_bytes(b"binary content here"));
    }

    #[tokio::test]
    async fn add_with_manifest_dir_writes_one_record_manifest_with_nested_keys() {
        let store_dir = tempfile::tempdir().unwrap();
        let record = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(store_dir.path().to_path_buf());
        let rec = record.path();
        std::fs::create_dir_all(rec.join("live/deep")).unwrap();
        std::fs::write(rec.join("top.png"), b"top").unwrap();
        std::fs::write(rec.join("live/deep/frame.png"), b"frame").unwrap();

        add_file_to(&store, &rec.join("top.png"), Some(rec))
            .await
            .unwrap();
        add_file_to(&store, &rec.join("live/deep/frame.png"), Some(rec))
            .await
            .unwrap();

        let manifest = Manifest::load(rec).unwrap().unwrap();
        let keys: Vec<_> = manifest.objects.keys().cloned().collect();
        assert_eq!(keys, vec!["live/deep/frame.png", "top.png"]);
        assert!(!rec.join("live/deep").join(MANIFEST_FILENAME).exists());
        assert!(!rec.join("live/deep/.gitignore").exists());
        let gitignore = std::fs::read_to_string(rec.join(".gitignore")).unwrap();
        assert_eq!(gitignore, "top.png\nlive/deep/frame.png\n");

        // The nested key fetches back to its nested place.
        std::fs::remove_file(rec.join("live/deep/frame.png")).unwrap();
        fetch_file(&store, rec, "live/deep/frame.png")
            .await
            .unwrap();
        assert_eq!(
            std::fs::read(rec.join("live/deep/frame.png")).unwrap(),
            b"frame"
        );
    }

    #[tokio::test]
    async fn add_rejects_a_file_outside_the_manifest_dir() {
        let store_dir = tempfile::tempdir().unwrap();
        let a = tempfile::tempdir().unwrap();
        let b = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(store_dir.path().to_path_buf());
        std::fs::write(a.path().join("x.bin"), b"x").unwrap();
        let err = add_file_to(&store, &a.path().join("x.bin"), Some(b.path()))
            .await
            .unwrap_err();
        assert!(format!("{err:#}").contains("not inside manifest directory"));
        assert!(Manifest::load(b.path()).unwrap().is_none());
    }

    #[test]
    fn gitignore_pattern_escapes_metacharacters() {
        assert_eq!(gitignore_pattern("plain.png"), "plain.png");
        assert_eq!(gitignore_pattern("a/b[1]*.png"), r"a/b\[1]\*.png");
        assert_eq!(gitignore_pattern("#hash"), "\\#hash");
        assert_eq!(gitignore_pattern("!bang"), "\\!bang");
    }

    #[test]
    fn checkout_config_path_finds_the_enclosing_checkout() {
        let root = tempfile::tempdir().unwrap();
        let r = root.path();
        std::fs::create_dir_all(r.join(".git")).unwrap();
        std::fs::create_dir_all(r.join("config")).unwrap();
        std::fs::create_dir_all(r.join("a/b")).unwrap();
        assert_eq!(checkout_config_path(&r.join("a/b")), None);

        std::fs::write(
            r.join("config").join(CONFIG_FILENAME),
            "[remote]\nendpoint = \"http://example.invalid:3900\"\nbucket = \"b\"\n",
        )
        .unwrap();
        let found = checkout_config_path(&r.join("a/b")).unwrap();
        assert_eq!(found, r.join("config").join(CONFIG_FILENAME));
        let config: ObjectStoreConfig =
            toml::from_str(&std::fs::read_to_string(found).unwrap()).unwrap();
        let remote = config.remote.unwrap();
        assert_eq!(remote.bucket, "b");
        assert_eq!(remote.credentials_file, None);
    }

    #[test]
    fn test_ensure_gitignored_creates() {
        let dir = tempfile::tempdir().unwrap();
        ensure_gitignored(dir.path(), "big.bin").unwrap();
        let content = std::fs::read_to_string(dir.path().join(".gitignore")).unwrap();
        assert_eq!(content, "big.bin\n");
    }

    #[test]
    fn test_ensure_gitignored_appends() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(".gitignore"), "existing.txt\n").unwrap();
        ensure_gitignored(dir.path(), "big.bin").unwrap();
        let content = std::fs::read_to_string(dir.path().join(".gitignore")).unwrap();
        assert_eq!(content, "existing.txt\nbig.bin\n");
    }

    #[test]
    fn test_ensure_gitignored_no_duplicate() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join(".gitignore"), "big.bin\n").unwrap();
        ensure_gitignored(dir.path(), "big.bin").unwrap();
        let content = std::fs::read_to_string(dir.path().join(".gitignore")).unwrap();
        assert_eq!(content, "big.bin\n");
    }

    #[tokio::test]
    async fn test_ensure_materialized_already_exists() {
        let store_dir = tempfile::tempdir().unwrap();
        let work_dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(store_dir.path().to_path_buf());

        // Create and add a test file
        let test_file = work_dir.path().join("model.bin");
        tokio::fs::write(&test_file, b"model data").await.unwrap();
        add_file(&store, &test_file).await.unwrap();

        // File still exists — ensure_materialized should be a no-op
        let path = ensure_materialized(&store, work_dir.path(), "model.bin")
            .await
            .unwrap();
        assert_eq!(path, test_file);
        assert_eq!(tokio::fs::read(&test_file).await.unwrap(), b"model data");
    }

    #[tokio::test]
    async fn test_ensure_materialized_fetches_missing() {
        let store_dir = tempfile::tempdir().unwrap();
        let work_dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(store_dir.path().to_path_buf());

        // Create, add, then remove the file
        let test_file = work_dir.path().join("data.bin");
        tokio::fs::write(&test_file, b"important data")
            .await
            .unwrap();
        add_file(&store, &test_file).await.unwrap();
        tokio::fs::remove_file(&test_file).await.unwrap();
        assert!(!test_file.exists());

        // ensure_materialized should fetch it back
        let path = ensure_materialized(&store, work_dir.path(), "data.bin")
            .await
            .unwrap();
        assert_eq!(path, test_file);
        assert_eq!(
            tokio::fs::read(&test_file).await.unwrap(),
            b"important data"
        );
    }

    #[tokio::test]
    async fn test_ensure_all_materialized() {
        let store_dir = tempfile::tempdir().unwrap();
        let work_dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(store_dir.path().to_path_buf());

        // Add two files
        let file_a = work_dir.path().join("a.bin");
        let file_b = work_dir.path().join("b.bin");
        tokio::fs::write(&file_a, b"aaa").await.unwrap();
        tokio::fs::write(&file_b, b"bbb").await.unwrap();
        add_file(&store, &file_a).await.unwrap();
        add_file(&store, &file_b).await.unwrap();

        // Remove both
        tokio::fs::remove_file(&file_a).await.unwrap();
        tokio::fs::remove_file(&file_b).await.unwrap();

        // Materialize all
        let paths = ensure_all_materialized(&store, work_dir.path())
            .await
            .unwrap();
        assert_eq!(paths.len(), 2);
        assert!(file_a.exists());
        assert!(file_b.exists());
    }
}
