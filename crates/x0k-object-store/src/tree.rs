//! Tree-wide operations over every manifest under a root: the walk itself,
//! a fetch that keeps going past misses, and `verify`.
//!
//! The walk descends into dot-directories (`.agents/`, `.claude/`), because
//! records and skill workspaces live there. It skips VCS metadata and build
//! or dependency forests (`.git`, `.jj`, `target`, `node_modules`), does not
//! follow symlinks, and stops at nested checkouts — a subdirectory holding its
//! own `.git` or `.jj` (e.g. `.claude/worktrees/*`) is someone else's tree.

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};

use crate::hash::ContentHash;
use crate::manifest::{Manifest, ObjectEntry};
use crate::store::ObjectStore;

/// Directory names the manifest walk never enters.
pub const SKIPPED_DIR_NAMES: &[&str] = &[".git", ".jj", "target", "node_modules"];

/// Every directory under `root` (including `root`) that holds a manifest,
/// sorted.
pub fn manifest_dirs(root: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    collect_manifest_dirs(root, &mut out)?;
    out.sort();
    Ok(out)
}

fn collect_manifest_dirs(dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    if dir.join(crate::MANIFEST_FILENAME).is_file() {
        out.push(dir.to_path_buf());
    }
    let entries =
        std::fs::read_dir(dir).with_context(|| format!("Failed to read {}", dir.display()))?;
    for entry in entries {
        let entry = entry?;
        // `file_type` does not follow symlinks, so a link to a directory is
        // not a directory here and cannot create a cycle.
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry.file_name();
        if SKIPPED_DIR_NAMES.iter().any(|s| name == *s) {
            continue;
        }
        let path = entry.path();
        if path.join(".git").exists() || path.join(".jj").exists() {
            continue;
        }
        collect_manifest_dirs(&path, out)?;
    }
    Ok(())
}

/// One manifest entry that could not be fetched.
#[derive(Debug)]
pub struct FetchMiss {
    pub path: PathBuf,
    pub hash: String,
    pub error: anyhow::Error,
}

/// Outcome of [`fetch_all`].
#[derive(Debug, Default)]
pub struct FetchReport {
    pub fetched: Vec<PathBuf>,
    /// Entries whose file already existed and was left alone.
    pub already_present: usize,
    pub missing: Vec<FetchMiss>,
}

/// Materialize every manifest entry under `root` whose file is absent.
/// A failed entry is recorded and the walk continues; the caller decides
/// how to fail (the CLI exits non-zero after listing every miss).
pub async fn fetch_all(store: &ObjectStore, root: &Path) -> Result<FetchReport> {
    let mut report = FetchReport::default();
    for dir in manifest_dirs(root)? {
        let Some(manifest) = Manifest::load(&dir)? else {
            continue;
        };
        for (key, entry) in &manifest.objects {
            let target = dir.join(key);
            if target.exists() {
                report.already_present += 1;
                continue;
            }
            match crate::fetch_file(store, &dir, key).await {
                Ok(()) => report.fetched.push(target),
                Err(error) => report.missing.push(FetchMiss {
                    path: target,
                    hash: entry.hash.clone(),
                    error,
                }),
            }
        }
    }
    Ok(report)
}

/// Where `verify` requires each object to be.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "cli", derive(clap::ValueEnum))]
pub enum VerifyScope {
    /// Materialized with the right hash, or held in the local store.
    Local,
    /// Present on the remote.
    Remote,
    /// Both of the above.
    Both,
    /// Either of the above.
    Any,
}

/// What is wrong with one manifest entry.
#[derive(Debug)]
pub enum VerifyProblem {
    /// The materialized file's size or BLAKE3 differs from the manifest.
    WrongContent { actual_hash: String, actual_size: u64 },
    /// Not available locally (no correct file, not in the local store).
    NotLocal,
    /// Not present on the remote.
    NotRemote,
    /// Not available locally or remotely (`--scope any`).
    Nowhere,
    /// The check itself failed (unreadable file, remote error).
    CheckFailed(anyhow::Error),
}

impl std::fmt::Display for VerifyProblem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::WrongContent {
                actual_hash,
                actual_size,
            } => write!(
                f,
                "materialized file differs (hash {actual_hash}, {actual_size} bytes)"
            ),
            Self::NotLocal => write!(f, "not available locally"),
            Self::NotRemote => write!(f, "not on the remote"),
            Self::Nowhere => write!(f, "neither local nor on the remote"),
            Self::CheckFailed(e) => write!(f, "check failed: {e:#}"),
        }
    }
}

/// One failing entry.
#[derive(Debug)]
pub struct VerifyFailure {
    pub path: PathBuf,
    pub hash: String,
    pub problem: VerifyProblem,
}

/// Outcome of [`verify_tree`].
#[derive(Debug, Default)]
pub struct VerifyReport {
    pub checked: usize,
    pub failures: Vec<VerifyFailure>,
}

impl VerifyReport {
    pub fn is_clean(&self) -> bool {
        self.failures.is_empty()
    }
}

/// Check every manifest entry under `root` against `scope`. Independently of
/// scope, a materialized file must match its manifest hash and size.
pub async fn verify_tree(
    store: &ObjectStore,
    root: &Path,
    scope: VerifyScope,
) -> Result<VerifyReport> {
    let mut report = VerifyReport::default();
    for dir in manifest_dirs(root)? {
        let Some(manifest) = Manifest::load(&dir)? else {
            continue;
        };
        for (key, entry) in &manifest.objects {
            report.checked += 1;
            let path = dir.join(key);
            if let Some(problem) = verify_entry(store, &path, entry, scope).await {
                report.failures.push(VerifyFailure {
                    path,
                    hash: entry.hash.clone(),
                    problem,
                });
            }
        }
    }
    Ok(report)
}

async fn verify_entry(
    store: &ObjectStore,
    path: &Path,
    entry: &ObjectEntry,
    scope: VerifyScope,
) -> Option<VerifyProblem> {
    // A materialized file is checked whatever the scope: wrong bytes in the
    // tree are the failure `verify` exists to catch.
    let materialized = match tokio::fs::read(path).await {
        Ok(bytes) => {
            let actual = ContentHash::from_bytes(&bytes);
            let actual_size = bytes.len() as u64;
            if actual.hex() != entry.hash || actual_size != entry.size {
                return Some(VerifyProblem::WrongContent {
                    actual_hash: actual.hex(),
                    actual_size,
                });
            }
            true
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => {
            return Some(VerifyProblem::CheckFailed(
                anyhow::Error::new(e).context(format!("reading {}", path.display())),
            ))
        }
    };

    let hash = match entry.content_hash() {
        Ok(hash) => hash,
        Err(e) => return Some(VerifyProblem::CheckFailed(e)),
    };
    scope_problem(store, &hash, materialized, scope)
        .await
        .unwrap_or_else(|e| Some(VerifyProblem::CheckFailed(e)))
}

async fn scope_problem(
    store: &ObjectStore,
    hash: &ContentHash,
    materialized: bool,
    scope: VerifyScope,
) -> Result<Option<VerifyProblem>> {
    let local = materialized || store.exists_local(hash).await?;
    Ok(match scope {
        VerifyScope::Local => (!local).then_some(VerifyProblem::NotLocal),
        VerifyScope::Remote => {
            (!store.exists_remote(hash).await?).then_some(VerifyProblem::NotRemote)
        }
        VerifyScope::Both if !local => Some(VerifyProblem::NotLocal),
        VerifyScope::Both => {
            (!store.exists_remote(hash).await?).then_some(VerifyProblem::NotRemote)
        }
        VerifyScope::Any if local => None,
        VerifyScope::Any => {
            (!store.exists_remote(hash).await?).then_some(VerifyProblem::Nowhere)
        }
    })
}


/// One tracked file whose path moved within a manifest directory without its
/// content changing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MoveRecord {
    pub from: String,
    pub to: String,
    pub hash: String,
    pub size: u64,
}

/// Outcome of [`reconcile_manifest_moves`] for one manifest directory.
#[derive(Debug, Default, Clone)]
pub struct ReconcileMovesReport {
    pub manifest_dir: PathBuf,
    pub moved: Vec<MoveRecord>,
    pub still_missing: Vec<String>,
}

fn collect_manifest_tree_files(root: &Path, dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    let entries =
        std::fs::read_dir(dir).with_context(|| format!("Failed to read {}", dir.display()))?;
    for entry in entries {
        let entry = entry?;
        let ft = entry.file_type()?;
        let name = entry.file_name();
        if ft.is_dir() {
            if SKIPPED_DIR_NAMES.iter().any(|s| name == *s) {
                continue;
            }
            let path = entry.path();
            if path.join(".git").exists() || path.join(".jj").exists() {
                continue;
            }
            if path != root && path.join(crate::MANIFEST_FILENAME).is_file() {
                continue;
            }
            collect_manifest_tree_files(root, &path, out)?;
        } else if ft.is_file() {
            if name == crate::MANIFEST_FILENAME || name == ".gitignore" {
                continue;
            }
            out.push(entry.path());
        }
    }
    Ok(())
}

fn hash_file_streaming(path: &Path) -> Result<(ContentHash, u64)> {
    use std::io::Read;
    let mut file = std::fs::File::open(path)
        .with_context(|| format!("Failed to open {}", path.display()))?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    let digest = *hasher.finalize().as_bytes();
    Ok((ContentHash::from_digest(crate::HashAlg::Blake3, digest), total))
}

/// Update one directory's `.x0k-objects.toml` when tracked files have moved to
/// new paths with identical BLAKE3 hashes and byte sizes, without re-copying or
/// re-uploading any object bytes.
pub fn reconcile_manifest_moves(dir: &Path) -> Result<ReconcileMovesReport> {
    let mut report = ReconcileMovesReport {
        manifest_dir: dir.to_path_buf(),
        moved: Vec::new(),
        still_missing: Vec::new(),
    };
    let Some(mut manifest) = Manifest::load(dir)? else {
        return Ok(report);
    };

    let missing: Vec<(String, ObjectEntry)> = manifest
        .objects
        .iter()
        .filter(|(key, _)| !dir.join(key).exists())
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    if missing.is_empty() {
        return Ok(report);
    }

    let wanted_sizes: std::collections::BTreeSet<u64> =
        missing.iter().map(|(_, entry)| entry.size).collect();

    let mut files = Vec::new();
    collect_manifest_tree_files(dir, dir, &mut files)?;
    files.sort();

    let mut candidates: std::collections::BTreeMap<(String, u64), Vec<String>> =
        std::collections::BTreeMap::new();
    for path in files {
        let Ok(rel) = path.strip_prefix(dir) else { continue };
        let Some(key) = crate::manifest_key(rel) else { continue };
        if manifest.objects.contains_key(&key) {
            continue;
        }
        let Ok(meta) = std::fs::metadata(&path) else { continue };
        if !wanted_sizes.contains(&meta.len()) {
            continue;
        }
        if let Ok((hash, size)) = hash_file_streaming(&path) {
            candidates
                .entry((hash.hex(), size))
                .or_default()
                .push(key);
        }
    }

    let mut changed = false;
    for (old_key, entry) in missing {
        let lookup = (entry.hash.clone(), entry.size);
        let matched = candidates
            .get_mut(&lookup)
            .and_then(|list| (!list.is_empty()).then(|| list.remove(0)));
        if let Some(new_key) = matched {
            manifest.objects.remove(&old_key);
            manifest.objects.insert(new_key.clone(), entry.clone());
            crate::ensure_gitignored(dir, &new_key)?;
            report.moved.push(MoveRecord {
                from: old_key,
                to: new_key,
                hash: entry.hash,
                size: entry.size,
            });
            changed = true;
        } else {
            report.still_missing.push(old_key);
        }
    }

    if changed {
        manifest.save(dir)?;
    }
    Ok(report)
}

/// Walk every manifest under `root` and reconcile moved files by BLAKE3 hash.
pub fn reconcile_moves(root: &Path) -> Result<Vec<ReconcileMovesReport>> {
    let mut reports = Vec::new();
    for dir in manifest_dirs(root)? {
        let report = reconcile_manifest_moves(&dir)?;
        if !report.moved.is_empty() || !report.still_missing.is_empty() {
            reports.push(report);
        }
    }
    Ok(reports)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store(dir: &Path) -> ObjectStore {
        ObjectStore::with_local_path(dir.to_path_buf())
    }

    #[test]
    fn walk_enters_dot_dirs_but_not_vcs_build_or_nested_checkouts() {
        let root = tempfile::tempdir().unwrap();
        let r = root.path();
        for d in [
            ".agents/skills/w",
            ".claude/plans/p",
            "plain",
            ".git/x",
            "target/x",
            "node_modules/x",
            ".claude/worktrees/wt/sub",
        ] {
            std::fs::create_dir_all(r.join(d)).unwrap();
            std::fs::write(r.join(d).join(crate::MANIFEST_FILENAME), "[objects]\n").unwrap();
        }
        std::fs::write(r.join(".claude/worktrees/wt/.git"), "gitdir: elsewhere\n").unwrap();

        let found: Vec<_> = manifest_dirs(r)
            .unwrap()
            .into_iter()
            .map(|p| p.strip_prefix(r).unwrap().to_path_buf())
            .collect();
        assert_eq!(
            found,
            vec![
                PathBuf::from(".agents/skills/w"),
                PathBuf::from(".claude/plans/p"),
                PathBuf::from("plain"),
            ]
        );
    }

    #[tokio::test]
    async fn fetch_all_keeps_going_past_misses() {
        let store_dir = tempfile::tempdir().unwrap();
        let tree = tempfile::tempdir().unwrap();
        let s = store(store_dir.path());

        let rec = tree.path().join(".agents/rec");
        std::fs::create_dir_all(rec.join("nested")).unwrap();
        std::fs::write(rec.join("a.bin"), b"aaa").unwrap();
        std::fs::write(rec.join("nested/b.bin"), b"bbb").unwrap();
        crate::add_file_to(&s, &rec.join("a.bin"), Some(&rec))
            .await
            .unwrap();
        crate::add_file_to(&s, &rec.join("nested/b.bin"), Some(&rec))
            .await
            .unwrap();
        // A manifest entry whose object no store holds, sorting before the
        // good ones, so a stop-at-first-miss fetch would fetch nothing.
        let mut manifest = Manifest::load(&rec).unwrap().unwrap();
        manifest.add("0-lost.bin", ContentHash::from_bytes(b"never stored"), 12);
        manifest.save(&rec).unwrap();
        std::fs::remove_file(rec.join("a.bin")).unwrap();
        std::fs::remove_file(rec.join("nested/b.bin")).unwrap();

        let report = fetch_all(&s, tree.path()).await.unwrap();
        assert_eq!(report.fetched.len(), 2, "{report:?}");
        assert_eq!(report.missing.len(), 1);
        assert!(report.missing[0].path.ends_with("0-lost.bin"));
        assert_eq!(std::fs::read(rec.join("nested/b.bin")).unwrap(), b"bbb");
    }

    #[tokio::test]
    async fn verify_catches_wrong_content_and_absence() {
        let store_dir = tempfile::tempdir().unwrap();
        let tree = tempfile::tempdir().unwrap();
        let s = store(store_dir.path());
        let rec = tree.path().join("rec");
        std::fs::create_dir_all(&rec).unwrap();
        for (name, body) in [("ok.bin", "ok"), ("bad.bin", "bad"), ("gone.bin", "gone")] {
            std::fs::write(rec.join(name), body).unwrap();
            crate::add_file_to(&s, &rec.join(name), Some(&rec))
                .await
                .unwrap();
        }
        let clean = verify_tree(&s, tree.path(), VerifyScope::Local)
            .await
            .unwrap();
        assert!(clean.is_clean(), "{clean:?}");
        assert_eq!(clean.checked, 3);

        std::fs::write(rec.join("bad.bin"), "tampered").unwrap();
        std::fs::remove_file(rec.join("gone.bin")).unwrap();
        let gone = ContentHash::from_bytes(b"gone");
        s.delete_local(&gone).await.unwrap();

        let report = verify_tree(&s, tree.path(), VerifyScope::Local)
            .await
            .unwrap();
        let mut failures: Vec<_> = report
            .failures
            .iter()
            .map(|f| (f.path.file_name().unwrap().to_owned(), &f.problem))
            .collect();
        failures.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(failures.len(), 2, "{report:?}");
        assert!(matches!(failures[0].1, VerifyProblem::WrongContent { .. }));
        assert!(matches!(failures[1].1, VerifyProblem::NotLocal));

        // No remote configured: a remote-scope check fails loudly per entry
        // rather than passing or reporting a quiet miss.
        let remote = verify_tree(&s, tree.path(), VerifyScope::Remote)
            .await
            .unwrap();
        assert!(remote
            .failures
            .iter()
            .any(|f| matches!(f.problem, VerifyProblem::CheckFailed(_))));
    }

    #[tokio::test]
    async fn reconcile_moves_updates_manifest_by_hash_without_recopying() {
        let store_dir = tempfile::tempdir().unwrap();
        let tree = tempfile::tempdir().unwrap();
        let s = store(store_dir.path());
        let dir = tree.path().join("media");
        std::fs::create_dir_all(dir.join("sub")).unwrap();
        let payload = b"large asset bytes moved without recopy";
        std::fs::write(dir.join("old.bin"), payload).unwrap();
        let hash = crate::add_file_to(&s, &dir.join("old.bin"), Some(&dir))
            .await
            .unwrap();

        s.delete_local(&hash).await.unwrap();
        std::fs::rename(dir.join("old.bin"), dir.join("sub/new.bin")).unwrap();

        let reports = reconcile_moves(tree.path()).unwrap();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].moved.len(), 1);
        assert_eq!(reports[0].moved[0].from, "old.bin");
        assert_eq!(reports[0].moved[0].to, "sub/new.bin");
        assert_eq!(reports[0].moved[0].hash, hash.hex());
        assert!(reports[0].still_missing.is_empty());

        let manifest = Manifest::load(&dir).unwrap().unwrap();
        assert!(manifest.get_entry("old.bin").is_none());
        assert_eq!(manifest.get_entry("sub/new.bin").unwrap().hash, hash.hex());
        assert!(!s.exists_local(&hash).await.unwrap(), "reconcile_moves must not re-copy bytes");
        let gitignore = std::fs::read_to_string(dir.join(".gitignore")).unwrap();
        assert!(gitignore.contains("sub/new.bin"));
    }
}
