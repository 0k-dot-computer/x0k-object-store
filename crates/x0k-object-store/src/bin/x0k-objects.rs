//! x0k-objects CLI
//!
//! Content-addressed object store management.
//!
//! `put [<file>|-]` is the manifest-free way in: it stores bytes from a file
//! or stdin in the local store under their BLAKE3 hash and prints that hash,
//! so a shell tool can make the store an object's home and keep the hash
//! itself (fleet-mail's transcript segments). It needs no x0kd and no
//! network, and the hourly `push --all-local` carries the object to the
//! remote like any other. `get-by-hash` reads it back.

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use std::io::Read;
use std::path::{Path, PathBuf};
use tracing::info;

use x0k_object_store::{
    add_file_to, fetch_all, fetch_file, load_config, manifest_dirs, reconcile_moves,
    replicate_to_disk, verify_backup, verify_tree, ContentHash, CuratedSet, Manifest, ObjectStore,
    VerifyScope, MANIFEST_FILENAME,
};

#[derive(Parser)]
#[command(name = "x0k-objects")]
#[command(about = "Content-addressed object store for large files")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Hash file(s), store in object store, add to manifest
    Add {
        /// File paths to add. Directories are skipped with a warning.
        #[arg(required = true)]
        paths: Vec<PathBuf>,
        /// Write every file into the manifest (and `.gitignore`) in this
        /// directory, keyed by its path relative to it, instead of beside
        /// each file. One manifest can then cover a whole record directory.
        #[arg(long)]
        manifest_dir: Option<PathBuf>,
    },
    /// Store bytes in the local store under their BLAKE3 hash and print the
    /// bare hash on one line. Writes no manifest and reaches no x0kd or
    /// network. Idempotent: bytes the store already holds print the same
    /// hash. `push --all-local` carries the object to the remote.
    Put {
        /// File to store; `-` or nothing reads stdin.
        file: Option<PathBuf>,
    },
    /// Download from store and materialize at path. Keeps going past objects
    /// no tier holds, lists every miss at the end, and exits non-zero if any.
    Fetch {
        /// Specific file paths to fetch (relative to manifest directory)
        paths: Vec<String>,
        /// Fetch all files in all manifests under current directory,
        /// including dot-directories (not `.git`, `.jj`, `target`,
        /// `node_modules`, or nested checkouts)
        #[arg(long)]
        all: bool,
    },
    /// Check every manifest entry under the current directory: a
    /// materialized file must match its manifest hash, and each object must
    /// be where `--scope` says. Lists every failure; exits non-zero if any.
    Verify {
        /// Where each object must be available.
        #[arg(long, value_enum, default_value = "local")]
        scope: VerifyScope,
        /// Root to scan for manifests. Defaults to the current directory.
        #[arg(long)]
        root: Option<PathBuf>,
    },
    /// Prove the configured remote answers with this host's credentials
    /// (lists one key). Exits non-zero, with the reason, if it does not.
    ProbeRemote,
    /// Upload local objects to remote
    Push {
        /// Specific file paths to push
        paths: Vec<String>,
        /// Push all entries from the manifest in the current directory
        #[arg(long)]
        all: bool,
        /// Walk all manifests under the current directory and push every
        /// referenced object. Idempotent: objects already present on the
        /// remote are skipped.
        #[arg(long)]
        recursive: bool,
        /// Push every object in the local store, whether or not any manifest
        /// names it (daemon-internal blobs included). Idempotent: objects
        /// already on the remote are skipped. Keeps going past failures,
        /// reports counts, and exits non-zero if any object failed.
        #[arg(long, conflicts_with_all = ["paths", "all", "recursive"])]
        all_local: bool,
    },
    /// Fetch a single blob by its bare BLAKE3 content hash from this process's
    /// own store: local, then the configured remote. It has no peer tier: no
    /// session runtime installs a fetcher on a standalone CLI's store, so a
    /// blob only another device holds is a miss here. `x0k objects fetch
    /// --hash <hash>` asks the running x0kd instead, whose session store reads
    /// the owner's devices over iroh.
    /// The fetched bytes are BLAKE3-verified against the requested hash before
    /// they are written. The genome resolver's `faultInByHash`
    /// (`corpora/x0k/implementation/orchestration/ensure-service.md`) shells this
    /// command, so it reaches a remote but not a peer.
    GetByHash {
        /// Bare 64-hex BLAKE3 content hash of the blob to fetch.
        hash: String,
        /// Where to write the fetched bytes. Defaults to the blob's
        /// content-addressed home under the local store
        /// (`~/.0k/objects/<h[0:2]>/<h>`), which is also where a peer-fetch
        /// caches it — so a second call resolves locally with no network.
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Show manifest entries and which are materialized/missing
    Status,
    /// Remove file(s) from manifest (doesn't delete from store)
    Rm {
        /// File paths to remove from tracking
        #[arg(required = true)]
        paths: Vec<String>,
    },
    /// Update `.x0k-objects.toml` entries when tracked files moved path with
    /// matching BLAKE3 hashes, without re-copying bytes.
    ReconcileMoves {
        /// Root to scan for manifests. Defaults to the current directory.
        #[arg(long)]
        root: Option<PathBuf>,
    },
    /// Replicate a curated content set to an external backup disk, verified
    /// on write. Incremental by construction: objects already present on the
    /// target (same hash) are skipped. The curated set is named by any mix of
    /// `--hash`, `--glob` (matched against manifests under the scan root), and
    /// `--tag`.
    Backup {
        /// Destination disk root (x0k fan-out layout). Defaults to the
        /// drawer-drive mount.
        #[arg(long, default_value = "/mnt/x0k-backup")]
        target: PathBuf,
        /// Explicit content hash to include (repeatable).
        #[arg(long = "hash")]
        hashes: Vec<String>,
        /// Manifest-relative path glob to include, e.g. `films/**/*.mkv`
        /// (repeatable).
        #[arg(long = "glob")]
        globs: Vec<String>,
        /// Curation tag to include (repeatable). Not yet supported — the
        /// manifest has no tag field; errors if used.
        #[arg(long = "tag")]
        tags: Vec<String>,
        /// Root to scan for manifests when resolving `--glob`/`--tag`.
        /// Defaults to the current directory.
        #[arg(long)]
        root: Option<PathBuf>,
    },
    /// Audit an existing backup disk: re-hash a curated set already on the
    /// target and report which objects are present-and-verified vs
    /// missing/rotted. The "two years later" read-back check.
    VerifyBackup {
        /// Backup disk root to audit.
        #[arg(long, default_value = "/mnt/x0k-backup")]
        target: PathBuf,
        /// Explicit content hash to verify (repeatable).
        #[arg(long = "hash")]
        hashes: Vec<String>,
        /// Manifest-relative path glob to verify (repeatable).
        #[arg(long = "glob")]
        globs: Vec<String>,
        /// Curation tag to verify (repeatable; unsupported, see `backup`).
        #[arg(long = "tag")]
        tags: Vec<String>,
        /// Root to scan for manifests when resolving `--glob`/`--tag`.
        #[arg(long)]
        root: Option<PathBuf>,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    // Without X0K_CONFIG_DIR / X0K_DEV_ROOT, adopt the `config/` of the
    // checkout the command runs in, so a bare run anywhere in the tree finds
    // both the logging config and the fleet remote. Outside any checkout the
    // CLI still works, local-only and without file logging.
    #[cfg(feature = "x0k-integration")]
    {
        if x0k_env::find_config_dir().is_err() {
            if let Some(dir) = std::env::current_dir()
                .ok()
                .and_then(|cwd| x0k_env::checkout_config_dir(&cwd))
            {
                let _ = x0k_env::set_config_dir(dir);
            }
        }
        if let Err(e) = x0k_env::init_logging("x0k-objects") {
            eprintln!("x0k-objects: logging disabled: {e}");
        }
    }
    let cli = Cli::parse();

    let config = load_config().unwrap_or_default();
    // The CLI is an assembly: it resolves the shared default root and
    // hands it to the edge explicitly.
    let store = ObjectStore::open(default_objects_dir(), config);

    match cli.command {
        Commands::Add {
            paths,
            manifest_dir,
        } => cmd_add(&store, &paths, manifest_dir.as_deref()).await,
        Commands::Put { file } => cmd_put(&store, file.as_deref()).await,
        Commands::Fetch { paths, all } => cmd_fetch(&store, &paths, all).await,
        Commands::Verify { scope, root } => cmd_verify(&store, scope, root).await,
        Commands::ProbeRemote => cmd_probe_remote(&store).await,
        Commands::Push {
            all_local: true, ..
        } => cmd_push_all_local(&store).await,
        Commands::Push {
            paths,
            all,
            recursive,
            all_local: false,
        } => cmd_push(&store, &paths, all, recursive).await,
        Commands::GetByHash { hash, out } => cmd_get_by_hash(&store, &hash, out).await,
        Commands::Status => cmd_status(&store).await,
        Commands::Rm { paths } => cmd_rm(&paths),
        Commands::ReconcileMoves { root } => cmd_reconcile_moves(root),
        Commands::Backup {
            target,
            hashes,
            globs,
            tags,
            root,
        } => cmd_backup(&store, &target, &hashes, &globs, &tags, root).await,
        Commands::VerifyBackup {
            target,
            hashes,
            globs,
            tags,
            root,
        } => cmd_verify_backup(&target, &hashes, &globs, &tags, root).await,
    }
}

/// Assemble a [`CuratedSet`] from the CLI's `--hash`/`--glob`/`--tag` flags and
/// resolve it to the deduplicated hash set under `root` (current dir if unset).
fn resolve_selection(
    hashes: &[String],
    globs: &[String],
    tags: &[String],
    root: Option<PathBuf>,
) -> Result<Vec<ContentHash>> {
    let mut set = CuratedSet::new();
    for h in hashes {
        let hash = ContentHash::parse(h).with_context(|| format!("`{h}` is not a content hash"))?;
        set = set.with_hash(hash);
    }
    for g in globs {
        set = set.with_glob(g.clone());
    }
    for t in tags {
        set = set.with_tag(t.clone());
    }
    if set.is_empty() {
        anyhow::bail!("empty selection: pass at least one --hash, --glob, or --tag");
    }
    let scan_root = match root {
        Some(r) => r,
        None => std::env::current_dir()?,
    };
    set.resolve(scan_root)
}

async fn cmd_backup(
    store: &ObjectStore,
    target: &std::path::Path,
    hashes: &[String],
    globs: &[String],
    tags: &[String],
    root: Option<PathBuf>,
) -> Result<()> {
    let selection = resolve_selection(hashes, globs, tags, root)?;
    println!(
        "Backing up {} curated object(s) to {}",
        selection.len(),
        target.display()
    );

    // `replicate_to_disk` is incremental (skips verified hashes) and verifies
    // every written object on write — that property is intrinsic, not a flag.
    let report = replicate_to_disk(store, target.to_path_buf(), &selection).await?;

    println!(
        "copied {}  skipped {}  failed {}",
        report.copied.len(),
        report.skipped.len(),
        report.failed.len()
    );
    for (hash, why) in &report.failed {
        eprintln!("FAILED {hash}: {why}");
    }
    if report.fully_verified() {
        println!("backup fully verified");
        Ok(())
    } else {
        anyhow::bail!(
            "backup incomplete: {} object(s) failed",
            report.failed.len()
        );
    }
}

async fn cmd_verify_backup(
    target: &std::path::Path,
    hashes: &[String],
    globs: &[String],
    tags: &[String],
    root: Option<PathBuf>,
) -> Result<()> {
    let selection = resolve_selection(hashes, globs, tags, root)?;
    println!(
        "Verifying {} curated object(s) on {}",
        selection.len(),
        target.display()
    );
    let report = verify_backup(target.to_path_buf(), &selection).await?;
    println!(
        "present+verified {}  failed {}",
        report.skipped.len(),
        report.failed.len()
    );
    for (hash, why) in &report.failed {
        eprintln!("FAILED {hash}: {why}");
    }
    if report.fully_verified() {
        println!("backup fully verified");
        Ok(())
    } else {
        anyhow::bail!(
            "verify incomplete: {} object(s) failed",
            report.failed.len()
        );
    }
}

/// Fetch one blob by bare content hash through the full store ladder
/// (local → external read tiers → peer → remote), hash-verify the bytes, and
/// materialize them. The peer tier is the `PeerFetch` callback installed by the
/// session runtime over the BlobFetch ALPN (`x0k-operations/src/session/runtime.rs`,
/// `set_peer_fetcher`); `ObjectStore::get` walks straight through it, so on a
/// fresh node this subcommand faults the blob in over iroh and caches it locally.
///
/// Verification is the security boundary the genome resolver relies on: we
/// BLAKE3-re-hash the returned bytes and refuse to write anything that does not
/// hash to the requested value. (`ObjectStore::get` already verifies at the
/// peer-fetch boundary; this second check makes the CLI a standalone trust gate
/// for any tier and is what the resolver's rung-4b verify-before-exec mirrors.)
async fn cmd_get_by_hash(store: &ObjectStore, hash: &str, out: Option<PathBuf>) -> Result<()> {
    let requested =
        ContentHash::parse(hash).with_context(|| format!("`{hash}` is not a content hash"))?;
    let bytes = store
        .get(&requested)
        .await
        .with_context(|| format!("blob {hash} not found in any store tier"))?;

    let observed = ContentHash::from_bytes(&bytes);
    if observed != requested {
        anyhow::bail!(
            "get-by-hash integrity failure: requested {}, store returned bytes hashing to {}",
            requested,
            observed
        );
    }
    info!(
        hash = %requested,
        size = bytes.len(),
        "get-by-hash resolved and verified blob through the store ladder"
    );

    match out {
        Some(path) => {
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    tokio::fs::create_dir_all(parent).await.ok();
                }
            }
            tokio::fs::write(&path, &bytes)
                .await
                .with_context(|| format!("failed to write {}", path.display()))?;
            println!("{} {}", requested, path.display());
        }
        None => {
            // No explicit destination: `get` has already cached the bytes into
            // the local backend, so report the content-addressed home where they
            // now live (the same path the genome resolver's `blobPath` reads).
            println!("{} (cached in local store)", requested);
        }
    }
    Ok(())
}

async fn cmd_add(
    store: &ObjectStore,
    paths: &[PathBuf],
    manifest_dir: Option<&std::path::Path>,
) -> Result<()> {
    for path in paths {
        if path.is_dir() {
            eprintln!("skipping directory {}", path.display());
            continue;
        }
        let hash = add_file_to(store, path, manifest_dir).await?;
        println!("{} {}", hash, path.display());
    }
    Ok(())
}

/// Store one file's bytes, or stdin's, through [`ObjectStore::put`] and
/// print the hash. No manifest is touched: the caller keeps the hash.
async fn cmd_put(store: &ObjectStore, file: Option<&Path>) -> Result<()> {
    let bytes = match file {
        Some(path) if path != Path::new("-") => tokio::fs::read(path)
            .await
            .with_context(|| format!("failed to read {}", path.display()))?,
        _ => {
            let mut bytes = Vec::new();
            std::io::stdin()
                .read_to_end(&mut bytes)
                .context("failed to read stdin")?;
            bytes
        }
    };
    let hash = store.put(&bytes).await?;
    info!(%hash, size = bytes.len(), "put stored bytes in the local store");
    println!("{}", hash.hex());
    Ok(())
}

async fn cmd_fetch(store: &ObjectStore, paths: &[String], all: bool) -> Result<()> {
    let cwd = std::env::current_dir()?;

    let mut misses: Vec<(String, anyhow::Error)> = Vec::new();
    if all {
        let report = fetch_all(store, &cwd).await?;
        for path in &report.fetched {
            println!("fetched {}", path.display());
        }
        println!(
            "--- {} fetched, {} already present, {} missing ---",
            report.fetched.len(),
            report.already_present,
            report.missing.len()
        );
        for miss in report.missing {
            let label = format!("{} ({})", miss.path.display(), miss.hash);
            misses.push((label, miss.error));
        }
    } else if paths.is_empty() {
        anyhow::bail!("Specify file paths or use --all");
    } else {
        for path in paths {
            match fetch_file(store, &cwd, path).await {
                Ok(()) => println!("fetched {}", path),
                Err(e) => misses.push((path.clone(), e)),
            }
        }
    }

    if misses.is_empty() {
        return Ok(());
    }
    for (label, error) in &misses {
        eprintln!("MISSING {label}: {error:#}");
    }
    anyhow::bail!("{} object(s) could not be fetched", misses.len())
}

async fn cmd_verify(store: &ObjectStore, scope: VerifyScope, root: Option<PathBuf>) -> Result<()> {
    let root = match root {
        Some(r) => r,
        None => std::env::current_dir()?,
    };
    let report = verify_tree(store, &root, scope).await?;
    for failure in &report.failures {
        eprintln!(
            "FAILED {} ({}): {}",
            failure.path.display(),
            failure.hash,
            failure.problem
        );
    }
    println!(
        "--- {} checked, {} failed (scope {:?}) ---",
        report.checked,
        report.failures.len(),
        scope
    );
    if report.is_clean() {
        Ok(())
    } else {
        anyhow::bail!("verify failed for {} object(s)", report.failures.len())
    }
}

async fn cmd_probe_remote(store: &ObjectStore) -> Result<()> {
    store.probe_remote().await?;
    println!("remote ok");
    Ok(())
}

async fn cmd_push(store: &ObjectStore, paths: &[String], all: bool, recursive: bool) -> Result<()> {
    let cwd = std::env::current_dir()?;

    if recursive {
        let mut hashes: std::collections::BTreeMap<String, String> = Default::default();
        collect_manifest_hashes(&cwd, &mut hashes)?;
        if hashes.is_empty() {
            println!("No manifests found under {}", cwd.display());
            return Ok(());
        }
        let mut pushed = 0u64;
        for (label, hex) in &hashes {
            let hash = ContentHash::parse(hex)
                .with_context(|| format!("{label}: `{hex}` is not a content hash"))?;
            store.push(&hash).await?;
            println!("pushed {}", label);
            pushed += 1;
        }
        println!("--- {} unique objects pushed ---", pushed);
    } else if all {
        push_all_from_manifest(store, &cwd).await?;
    } else if paths.is_empty() {
        anyhow::bail!("Specify file paths, --all, or --recursive");
    } else {
        let manifest = Manifest::load(&cwd)?.context("No manifest found in current directory")?;
        for path in paths {
            let hash = manifest
                .get_hash(path)?
                .with_context(|| format!("'{}' not in manifest", path))?;
            store.push(&hash).await?;
            println!("pushed {}", path);
        }
    }

    Ok(())
}

async fn cmd_push_all_local(store: &ObjectStore) -> Result<()> {
    let report = store
        .push_all_local(&mut |so_far| {
            println!(
                "progress: {} of {} local objects checked: {} pushed, {} already remote, {} failed ({} remote objects listed)",
                so_far.checked(),
                so_far.local,
                so_far.pushed,
                so_far.already_remote,
                so_far.failed,
                so_far.listed_remote
            )
        })
        .await?;
    for (hash, why) in &report.failed {
        eprintln!("FAILED {hash}: {why:#}");
    }
    println!(
        "--- {} local objects: {} pushed, {} already remote, {} failed ---",
        report.pushed.len() + report.already_remote.len() + report.failed.len(),
        report.pushed.len(),
        report.already_remote.len(),
        report.failed.len()
    );
    if report.is_clean() {
        Ok(())
    } else {
        anyhow::bail!("{} local object(s) could not be pushed", report.failed.len())
    }
}

async fn push_all_from_manifest(store: &ObjectStore, dir: &std::path::Path) -> Result<()> {
    if let Some(manifest) = Manifest::load(dir)? {
        for (path, entry) in &manifest.objects {
            let hash = entry.content_hash()?;
            store.push(&hash).await?;
            println!("pushed {}", path);
        }
    }
    Ok(())
}

/// Collect (display_label -> hash_hex) pairs from every manifest under `root`
/// (the same walk as `fetch --all`). Display label is
/// `"<relative-manifest-dir>/<file>"` so duplicate file names in different
/// manifests stay distinguishable in output. The BTreeMap dedupes by label;
/// multiple labels can map to the same hash, which is fine — `push` is
/// idempotent against the remote.
fn collect_manifest_hashes(
    root: &std::path::Path,
    out: &mut std::collections::BTreeMap<String, String>,
) -> Result<()> {
    for dir in manifest_dirs(root)? {
        let Some(manifest) = Manifest::load(&dir)? else {
            continue;
        };
        let rel_dir = dir.strip_prefix(root).unwrap_or(&dir);
        for (file, entry) in &manifest.objects {
            let label = if rel_dir.as_os_str().is_empty() {
                file.clone()
            } else {
                format!("{}/{}", rel_dir.display(), file)
            };
            out.insert(label, entry.hash.clone());
        }
    }
    Ok(())
}

async fn cmd_status(store: &ObjectStore) -> Result<()> {
    let cwd = std::env::current_dir()?;
    let manifest = match Manifest::load(&cwd)? {
        Some(m) => m,
        None => {
            println!("No {} in current directory", MANIFEST_FILENAME);
            return Ok(());
        }
    };

    if manifest.is_empty() {
        println!("Manifest is empty");
        return Ok(());
    }

    for (path, entry) in &manifest.objects {
        let file_exists = cwd.join(path).exists();
        let in_store = match entry.content_hash() {
            Ok(hash) => store.exists_local(&hash).await.unwrap_or(false),
            Err(_) => false,
        };

        let status = match (file_exists, in_store) {
            (true, true) => "ok",
            (false, true) => "missing (run fetch)",
            (true, false) => "not in store (run add)",
            (false, false) => "missing + not in store",
        };

        println!(
            "{:8} {:>10}  {}  {}",
            status,
            human_size(entry.size),
            &entry.hash[..12],
            path
        );
    }

    Ok(())
}

fn cmd_rm(paths: &[String]) -> Result<()> {
    let cwd = std::env::current_dir()?;
    let mut manifest = Manifest::load(&cwd)?.context("No manifest found in current directory")?;

    for path in paths {
        if manifest.remove(path) {
            println!("removed {}", path);
        } else {
            println!("not found: {}", path);
        }
    }

    if manifest.is_empty() {
        // Remove the manifest file entirely
        let manifest_path = cwd.join(MANIFEST_FILENAME);
        if manifest_path.exists() {
            std::fs::remove_file(&manifest_path)?;
            info!("Removed empty manifest");
        }
    } else {
        manifest.save(&cwd)?;
    }

    Ok(())
}

fn human_size(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = 1024 * KB;
    const GB: u64 = 1024 * MB;

    if bytes >= GB {
        format!("{:.1} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.1} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.1} KB", bytes as f64 / KB as f64)
    } else {
        format!("{} B", bytes)
    }
}

#[cfg(feature = "x0k-integration")]
fn default_objects_dir() -> PathBuf {
    x0k_env::profile::objects_dir()
}

#[cfg(not(feature = "x0k-integration"))]
fn default_objects_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os("X0K_OBJECTS_DIR").filter(|v| !v.is_empty()) {
        return PathBuf::from(dir);
    }
    if let Some(home) = std::env::var_os("X0K_HOME").filter(|v| !v.is_empty()) {
        return PathBuf::from(home).join("objects");
    }
    if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        return PathBuf::from(home).join(".0k").join("objects");
    }
    dirs::home_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join(".0k")
        .join("objects")
}

fn cmd_reconcile_moves(root: Option<PathBuf>) -> Result<()> {
    let root = match root {
        Some(r) => r,
        None => std::env::current_dir()?,
    };
    let reports = reconcile_moves(&root)?;
    let mut moved_total = 0usize;
    let mut missing_total = 0usize;
    for report in &reports {
        for m in &report.moved {
            moved_total += 1;
            println!(
                "moved {} -> {} ({})",
                report.manifest_dir.join(&m.from).display(),
                report.manifest_dir.join(&m.to).display(),
                &m.hash[..12],
            );
        }
        for missing in &report.still_missing {
            missing_total += 1;
            eprintln!("still missing: {}", report.manifest_dir.join(missing).display());
        }
    }
    println!("{moved_total} moved, {missing_total} still missing");
    Ok(())
}
