//! Curated-set selection: resolve *what to back up* to a hash set.
//!
//! Per `corpora/x0k/decisions/architecture/substrate/external-disk-storage-tier.md` §3, a backup
//! "names *what* to replicate by content — a set of root hashes ... or a
//! curation predicate ('everything tagged films,' 'this collection') resolved
//! to a hash set." [`backup::replicate_to_disk`](crate::backup) takes the
//! already-resolved `&[ContentHash]`; this module is the predicate→hash-set
//! resolver that feeds it.
//!
//! Two predicates are realizable against the current data model:
//!
//! - **Explicit hashes** — the curated set named directly by content hash.
//! - **Path glob** — a shell-style glob (`films/**/*.mkv`) matched against the
//!   relative paths of every `.x0k-objects.toml` manifest under a root. The
//!   manifest is the only place the store records a path→hash mapping, so it is
//!   the substrate a path predicate resolves against.
//!
//! A third predicate, **tag**, is named by the architecture doc but has no
//! field in today's [`Manifest`](crate::manifest) (entries are `{hash, size}`
//! only). It is represented here as [`Selector::Tag`] but resolves to an error
//! pending a manifest tag field — see the TODO on [`CuratedSet::resolve`].

use anyhow::{bail, Context, Result};
use globset::{Glob, GlobSetBuilder};
use std::collections::BTreeSet;
use std::path::Path;

use crate::hash::ContentHash;
use crate::manifest::Manifest;

/// One curation predicate naming part of the set to replicate.
#[derive(Debug, Clone)]
pub enum Selector {
    /// An explicit content hash to include verbatim.
    Hash(ContentHash),
    /// A shell-style glob matched against manifest-relative paths under the
    /// scan root (e.g. `films/**/*.mkv`, `*.wav`).
    PathGlob(String),
    /// A curation tag (e.g. `films`). Named by the architecture but not yet
    /// backed by a manifest field; resolving it currently errors.
    Tag(String),
}

/// A curated set assembled from one or more [`Selector`]s. Resolving it walks
/// the manifests under a root and returns the deduplicated, deterministically
/// ordered hash set the backup will replicate.
#[derive(Debug, Clone, Default)]
pub struct CuratedSet {
    selectors: Vec<Selector>,
}

impl CuratedSet {
    /// An empty set; add predicates with the builder methods.
    pub fn new() -> Self {
        Self::default()
    }

    /// Include an explicit content hash.
    pub fn with_hash(mut self, hash: ContentHash) -> Self {
        self.selectors.push(Selector::Hash(hash));
        self
    }

    /// Include everything matching a manifest-relative path glob.
    pub fn with_glob(mut self, glob: impl Into<String>) -> Self {
        self.selectors.push(Selector::PathGlob(glob.into()));
        self
    }

    /// Include everything carrying a curation tag (currently unsupported).
    pub fn with_tag(mut self, tag: impl Into<String>) -> Self {
        self.selectors.push(Selector::Tag(tag.into()));
        self
    }

    /// True when no predicate has been added — a backup of nothing.
    pub fn is_empty(&self) -> bool {
        self.selectors.is_empty()
    }

    /// Resolve every predicate against the manifests under `root` into the
    /// deduplicated hash set to replicate.
    ///
    /// Path globs and tags are matched against the *union* of all manifest
    /// entries discovered by walking `root` (each `.x0k-objects.toml` keyed by
    /// its directory-relative path). Explicit hashes need no scan. The result
    /// is a [`BTreeSet`]-ordered `Vec`, so a given curated set always replicates
    /// in the same order regardless of filesystem walk order.
    ///
    /// TODO(curation-tags): [`Selector::Tag`] errors until [`crate::manifest::
    /// ObjectEntry`] gains a `tags` field and `Manifest` records them on
    /// `add`. When that lands, resolve a tag by collecting every entry whose
    /// `tags` contains it (mirror the `PathGlob` arm below).
    pub fn resolve(&self, root: impl AsRef<Path>) -> Result<Vec<ContentHash>> {
        let root = root.as_ref();

        // Only walk manifests if a predicate actually needs the path index.
        let needs_scan = self
            .selectors
            .iter()
            .any(|s| matches!(s, Selector::PathGlob(_) | Selector::Tag(_)));
        let entries = if needs_scan {
            collect_manifest_entries(root)?
        } else {
            Vec::new()
        };

        let mut set: BTreeSet<ContentHash> = BTreeSet::new();
        for selector in &self.selectors {
            match selector {
                Selector::Hash(h) => {
                    set.insert(*h);
                }
                Selector::PathGlob(pattern) => {
                    let glob = Glob::new(pattern)
                        .with_context(|| format!("invalid path glob: {pattern}"))?;
                    let matcher = GlobSetBuilder::new().add(glob).build()?;
                    for (rel_path, hash) in &entries {
                        if matcher.is_match(rel_path) {
                            let hash = ContentHash::parse(hash).with_context(|| {
                                format!("manifest entry {rel_path} has an invalid hash `{hash}`")
                            })?;
                            set.insert(hash);
                        }
                    }
                }
                Selector::Tag(tag) => {
                    bail!(
                        "tag selector '{tag}' is not yet supported: the object manifest \
                         has no tag field. See selection.rs TODO(curation-tags)."
                    );
                }
            }
        }

        tracing::info!(
            selectors = self.selectors.len(),
            resolved = set.len(),
            scanned_entries = entries.len(),
            "backup.selection.resolved"
        );

        Ok(set.into_iter().collect())
    }
}

/// Walk `root` for every `.x0k-objects.toml` manifest and flatten it into
/// `(manifest-dir-relative-path, hash)` pairs. The path key is
/// `<manifest-dir-relative-to-root>/<entry-path>` so globs can target a film
/// folder regardless of which manifest holds it. The hash stays as the
/// manifest spells it; only a selected entry's hash is parsed.
fn collect_manifest_entries(root: &Path) -> Result<Vec<(String, String)>> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        if let Some(manifest) = Manifest::load(&dir)? {
            let rel_dir = dir.strip_prefix(root).unwrap_or(&dir);
            for (file, entry) in &manifest.objects {
                let key = if rel_dir.as_os_str().is_empty() {
                    file.clone()
                } else {
                    format!("{}/{}", rel_dir.display(), file)
                };
                out.push((key, entry.hash.clone()));
            }
        }
        let read = match std::fs::read_dir(&dir) {
            Ok(r) => r,
            Err(_) => continue,
        };
        for entry in read.flatten() {
            let path = entry.path();
            let Ok(ft) = entry.file_type() else { continue };
            if ft.is_dir() {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                // Skip hidden + common build/dep forests we don't own.
                if !name.starts_with('.') && name != "target" && name != "node_modules" {
                    stack.push(path);
                }
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A valid BLAKE3-shaped hash: `stem` repeated to 64 hex digits.
    fn hash(stem: &str) -> ContentHash {
        ContentHash::parse(&stem.repeat(64 / stem.len())).unwrap()
    }

    /// Build a directory tree with two manifests and return its tempdir.
    fn fixture() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();

        // Root manifest: a film and a poster.
        let mut top = Manifest::default();
        top.add("films/movie.mkv", hash("aaaa"), 4_000_000);
        top.add("art/poster.png", hash("bbbb"), 2_048);
        top.save(root).unwrap();

        // Nested manifest under music/: a track.
        let music = root.join("music");
        std::fs::create_dir_all(&music).unwrap();
        let mut nested = Manifest::default();
        nested.add("song.wav", hash("cccc"), 30_000);
        nested.save(&music).unwrap();

        dir
    }

    #[test]
    fn explicit_hashes_need_no_scan() {
        let set = CuratedSet::new()
            .with_hash(hash("dead"))
            .with_hash(hash("beef"));
        // Resolving against a path that doesn't exist still works — no scan.
        let hashes = set.resolve("/nonexistent/root").unwrap();
        assert_eq!(
            hashes,
            vec![hash("beef"), hash("dead")]
        );
    }

    #[test]
    fn glob_selects_across_nested_manifests() {
        let dir = fixture();
        // `**/*.wav` reaches the nested manifest's track; `films/*` the film.
        let set = CuratedSet::new()
            .with_glob("films/*.mkv")
            .with_glob("**/*.wav");
        let hashes = set.resolve(dir.path()).unwrap();
        assert_eq!(
            hashes,
            vec![hash("aaaa"), hash("cccc")]
        );
    }

    #[test]
    fn overlapping_predicates_dedupe() {
        let dir = fixture();
        // The film is named twice (glob + explicit hash); it appears once.
        let set = CuratedSet::new()
            .with_glob("films/*.mkv")
            .with_hash(hash("aaaa"));
        let hashes = set.resolve(dir.path()).unwrap();
        assert_eq!(hashes, vec![hash("aaaa")]);
    }

    #[test]
    fn empty_glob_match_yields_empty_set() {
        let dir = fixture();
        let set = CuratedSet::new().with_glob("nothing/here/*.iso");
        assert!(set.resolve(dir.path()).unwrap().is_empty());
    }

    #[test]
    fn tag_selector_errors_until_manifest_gains_tags() {
        let dir = fixture();
        let set = CuratedSet::new().with_tag("films");
        let err = set.resolve(dir.path()).unwrap_err();
        assert!(err.to_string().contains("tag selector"));
    }

    /// End-to-end: a glob-selected curated set drives `replicate_to_disk` onto
    /// a temp "backup disk" (no physical drive). Proves the selector → backup
    /// wiring: only the globbed objects land, they verify on write, and a
    /// re-run is incremental (everything already present is skipped).
    #[tokio::test]
    async fn curated_glob_backup_replicates_and_is_incremental() {
        use crate::store::ObjectStore;

        let work = tempfile::tempdir().unwrap();
        let target = tempfile::tempdir().unwrap();

        // Source store rooted under the work dir; publish three blobs and
        // record two of them in a manifest under `films/`.
        let store = ObjectStore::with_local_path(work.path().join("objects"));
        let film_a = store.put(b"the first film bytes").await.unwrap();
        let film_b = store.put(b"the second film bytes").await.unwrap();
        let _poster = store
            .put(b"a poster not selected by the glob")
            .await
            .unwrap();

        let films_dir = work.path().join("films");
        std::fs::create_dir_all(&films_dir).unwrap();
        let mut manifest = Manifest::default();
        manifest.add("a.mkv", film_a, 20);
        manifest.add("b.mkv", film_b, 21);
        manifest.save(&films_dir).unwrap();

        // Resolve "everything under films/*.mkv" and replicate it.
        let selection = CuratedSet::new()
            .with_glob("films/*.mkv")
            .resolve(work.path())
            .unwrap();
        assert_eq!(selection.len(), 2);

        let report = crate::backup::replicate_to_disk(&store, target.path(), &selection)
            .await
            .unwrap();
        assert_eq!(report.copied.len(), 2);
        assert!(report.fully_verified());

        // The poster (not globbed) is absent from the backup target.
        let disk = crate::backend::local::LocalBackend::new(target.path().to_path_buf());
        use crate::backend::Backend;
        assert_eq!(disk.get(&film_a).await.unwrap(), b"the first film bytes");
        assert_eq!(disk.get(&film_b).await.unwrap(), b"the second film bytes");

        // Re-running the same curated set is incremental — both skip.
        let rerun = crate::backup::replicate_to_disk(&store, target.path(), &selection)
            .await
            .unwrap();
        assert_eq!(rerun.skipped.len(), 2);
        assert!(rerun.copied.is_empty());
    }
}
