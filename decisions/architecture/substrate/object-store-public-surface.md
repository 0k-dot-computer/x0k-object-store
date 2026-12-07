# The object store's public surface

```turtle folio:document
architecture:object-store-public-surface a x0k:Architecture ;
    x0k:status "proposed" ;
    x0k:summary "The published object store (x0k-object-store) promises BLAKE3 content addressing, a two-character fan-out layout on disk, directory-scoped .x0k-objects.toml manifests with move-by-hash path updates, a read-only external-disk tier (DiskBackend) supporting fan-out and lazy reference-in-place indexing, curated glob/hash backup replication and read-back verification, and the standalone x0k-objects CLI. x0k's identity types, URI manifest registration, artifact lineage emission, WILLIAM3 Willow digests, and PayloadProvider sync adapter sit behind optional features severed at publication." ;
    x0k:concerns "storage", "content-addressing", "durability", "interfaces", "publication" ;
    x0k:motivatedBy architecture:publication-is-the-shipping-unit,
        design:publish-a-region-as-a-repository,
        intent:f6e00973-23d9-1874-59bd-8612dfc0153b ;
    x0k:mentions architecture:external-disk-storage-tier,
        architecture:storage-inventory,
        architecture:content-fetch-plane,
        architecture:timeline-public-surface,
        architecture:plan-vm-public-surface .
```

## Brief

The object store is published on its own as `x0k-object-store` under the MIT license. A developer who adopts it gets a content-addressed BLAKE3 blob store, directory-scoped `.x0k-objects.toml` manifests small enough to commit to git or jj, a read-only external-disk tier that addresses files in place without copying bytes, curated backup replication that re-hashes every written object, and the `x0k-objects` command-line tool. This decision fixes what that publication promises, so outside tools and pipelines can store, move, verify, and back up large files without depending on x0k's daemon, identity, or sync crates.

x0k is one user behind this surface. Where x0k adds private integrations — artifact lineage telemetry, `x0k:object/*` URI manifest registration, Willow `WILLIAM3` digests, node-bound capture catalogs, and the `x0k-sync` `PayloadProvider` adapter — those sit behind optional Cargo features severed when the standalone repository is projected.

## Context

Teams managing large media, hardware CAD, build evidence, or archive drives outside git typically choose between Git LFS (central server, single pointer format, no external-disk read tier), git-annex (Haskell toolchain, symlink-heavy trees), or ad-hoc `rsync` scripts (path-addressed, no bit-rot verification, full re-copies on rename).

`x0k-object-store` already implements a local content-addressed store, optional S3 remote tier, `.x0k-objects.toml` manifests, `DiskBackend` for mounted drives (`external-disk-storage-tier`), `CuratedSet` glob/hash selection, and `replicate_to_disk` / `verify_backup`. However, its crate manifest linked `x0k-env`, `x0k-types`, and `x0k-sync` unconditionally, preventing any outside consumer from compiling or adopting it standalone.

This decision follows `timeline-public-surface` and `plan-vm-public-surface`: promise only the object store's own formats, operations, and CLI verbs, version them explicitly, and keep x0k behind feature boundaries.

## Decision

### 1. BLAKE3 content addressing and two-character fan-out layout

**Decides:** how objects are addressed and laid out on local and external disks.
**Invariants:** an object's standalone address is its 64-character lowercase hex BLAKE3-256 digest; on-disk objects live at `<root>/<hash[0..2]>/<hash>`; every read-back verification recomputes BLAKE3 over the stored bytes.
**On failure:** any hash string that is not a valid 64-hex digest is rejected by `ContentHash::parse` before filesystem path construction; any object whose bytes fail to hash to its address is reported as corrupted and never silently treated as valid.
**Checked by:** `hash::tests` and `backend::local::tests` in `x0k-object-store`.

The standalone crate addresses blobs by `ContentHash` using `HashAlg::Blake3`. `ContentHash::parse` accepts bare 64-hex digests, `blake3:<hex>`, `b3:<hex>`, `x0k:blob/blake3:<hex>`, and `x0k:object/<hex>`. `LocalBackend` and backup targets store objects atomically (write to temporary file, sync, rename) at `<root>/<first-2-hex>/<full-hash>`, so any node or tool can inspect or mirror a store directory with no separate index database.

### 2. Directory-scoped `.x0k-objects.toml` manifests and move-by-hash updates

**Decides:** how version-controlled working trees track large files and survive path moves.
**Invariants:** each tracked directory holds a TOML table `[objects]` mapping `/`-separated relative paths to `{ hash, size }`; moving a tracked file to a new path whose bytes hash to a recorded entry updates the manifest key in place without re-copying or re-uploading object bytes.
**On failure:** a malformed manifest or unparseable entry hash fails loudly naming the file; a missing file with no matching moved file stays reported as missing by `verify`.
**Checked by:** `manifest::tests`, `tree::tests`, and `tree_cli` in `x0k-object-store`.

`.x0k-objects.toml` keeps git and jj repositories free of binary blobs while remaining human-readable and diffable. `tree::manifest_dirs` walks a root including dot-directories while skipping `.git`, `.jj`, `target`, `node_modules`, symlinks, and nested checkouts.

When a user reorganizes a tree and moves a tracked file, `tree::reconcile_moves` (and `x0k-objects reconcile-moves`) scans missing manifest entries against untracked files in the same directory tree, matches by BLAKE3 hash and byte size, and rewrites the manifest path entry (and `.gitignore`) without touching the object store or remote backend.

### 3. Read tiers and `DiskBackend` reference-in-place layout

**Decides:** how `ObjectStore` resolves reads across local cache, mounted external disks, and optional S3 remotes.
**Invariants:** `ObjectStore::get` consults tiers in order: local cache, mounted external `DiskBackend` tiers, optional caller-supplied peer fetcher, optional S3 remote; `DiskBackend` is read-only and never promotes fetched bytes into the local cache; an unmounted disk drops cleanly out of resolution.
**On failure:** a `put` or `delete` on `DiskBackend` returns an error; a vanished mount fails over to the next tier rather than aborting lookup.
**Checked by:** `backend::disk::tests` and `store::tests` in `x0k-object-store`.

`DiskBackend` supports two on-disk shapes under one read-only `Backend` implementation:

- **Fan-out stores** written by `LocalBackend` or `replicate_to_disk`, addressed directly at `<mount>/<h[0..2]>/<h>`.
- **Reference-in-place drives** holding ordinary directory trees, hashed lazily into an in-memory `ContentHash → PathBuf` index (or eagerly via `DiskBackend::index`) without copying bytes onto the host disk.

### 4. Curated backup replication and read-back verification

**Decides:** how a selected subset of objects is replicated to removable media and audited later.
**Invariants:** `CuratedSet` resolves explicit `Selector::Hash` and manifest-relative `Selector::Glob` rules to a deduplicated hash set; `replicate_to_disk` verifies every existing target file before skipping and re-hashes every newly written object after writing; `verify_backup` re-hashes every selected object on the target disk and classifies it as verified, missing, or rotted.
**On failure:** an error on one object records `ObjectOutcome::Failed(reason)` in `BackupReport` and continues the run so every failure is reported; `BackupReport::fully_verified()` is false whenever `failed` is non-empty.
**Checked by:** `selection::tests` and `backup::tests` in `x0k-object-store`.

### 5. Standalone `x0k-objects` CLI surface

**Decides:** the command-line verbs shipped with the standalone crate.
**Invariants:** the `x0k-objects` binary runs with zero x0k daemon, zero network requirement for local operations, and explicit local store root resolution (`X0K_OBJECTS_DIR`, `X0K_ROOT/objects`, or `~/.0k/objects`).
**On failure:** every verification or fetch command reports all misses or corruptions and exits non-zero when any entry fails.
**Checked by:** `tree_cli` and `get_by_hash_cli` in `x0k-object-store`.

The standalone CLI provides: `add`, `put`, `fetch`, `verify`, `probe-remote`, `push`, `get-by-hash`, `status`, `rm`, `reconcile-moves`, `backup`, and `verify-backup`.

### 6. x0k sits behind optional features severed at publication

**Decides:** what the standalone publication does not depend on and how the boundary is enforced.
**Invariants:** `x0k-object-store` built with `--no-default-features --features s3,cli` has zero private `x0k-*` crate dependencies in its normal and dev dependency closures; workspace builds with default features retain full x0k integration.
**On failure:** `standalone_dep_gate` fails `cargo test` if any private `x0k-*` crate enters the standalone dependency tree.
**Checked by:** `standalone_dep_gate` and `x0k-tangle publish-repo` clean-clone CI.

The following integrations live behind optional features (`x0k-integration` and `sync`) that remain enabled in the x0k workspace default feature set and are severed in `publication:x0k-object-store`:

- `x0k-env`: user/checkout config discovery, file logging initialization, and artifact lineage activity emission.
- `x0k-types`: `HashAlg::William3` (`PayloadDigest`), `EntityUri` / `global_uri_manifest` registration, `ObjectResolver` (`uri_resolver`), `ResolvedVolumeBinding::resource_key`, and node-bound `capture` catalogs.
- `x0k-sync`: `ObjectStorePayloadProvider` (`payload_provider`).

## Rationale

Separating x0k-specific integrations behind optional features instead of forking a second crate guarantees one implementation of hashing, manifest parsing, `DiskBackend`, and backup verification serves both x0k and outside adopters (`principle:lasting-shape`).

An alternative was publishing only `.x0k-objects.toml` as a tiny schema crate without `DiskBackend` or `backup`. That alternative was rejected because external-drive indexing, move-by-hash reconciliation, and verify-on-write backups are the concrete capabilities outside adopters need alongside the manifest format.

## Related Decisions

- `architecture:publication-is-the-shipping-unit` — governs how a region projects into a standalone repository with severed features.
- `architecture:external-disk-storage-tier` — defines the external-disk read tier and curated backup semantics realized here.
- `architecture:timeline-public-surface` and `architecture:plan-vm-public-surface` — sibling public-surface decisions establishing the same boundary pattern.
