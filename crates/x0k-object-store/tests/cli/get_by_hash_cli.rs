//! End-to-end test of the `x0k-objects get-by-hash` CLI surface.
//!
//! This is the fresh-node-callable surface the genome resolver's rung-4b
//! peer-fetch shells (`faultInByHash` in
//! `knowledge/implementation/orchestration/ensure-service.md`): given a bare
//! BLAKE3 hash, it walks the `ObjectStore::get` ladder
//! (local -> external read tiers -> peer -> remote), BLAKE3-verifies the bytes,
//! and materializes them. The *peer* tier (over the BlobFetch ALPN) is exercised
//! at the protocol layer in `x0k-core/tests/suite/filesystem_persistence_test.rs`
//! (`test_blob_transfer_between_devices`) with a local fixture peer; here we
//! drive the **real built binary** so the CLI's resolve -> verify -> write path
//! is covered end to end against a fixture store, no remote node required.

use std::path::PathBuf;
use std::process::Command;

use x0k_object_store::{ContentHash, ObjectStore};

/// Build a command for the freshly-built `x0k-objects` binary with `HOME`
/// pointed at an isolated temp dir, so the CLI's `x0k_env::profile::objects_dir()`
/// (which roots at `$HOME/.0k/objects`) resolves to the fixture store we seeded.
fn cli(home: &std::path::Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_x0k-objects"));
    cmd.env("HOME", home);
    // Keep the run hermetic: no profile override, no inherited dev root, and
    // no inherited X0K_HOME, which outranks HOME (a test job runs with its own).
    cmd.env_remove("X0K_HOME");
    cmd.env_remove("X0K_PROFILE");
    cmd
}

/// The fixture peer is a populated local store. We seed a blob into the exact
/// content-addressed home the CLI reads, then drive `get-by-hash` and assert it
/// resolves, verifies, and writes the original bytes to `--out`.
#[tokio::test]
async fn get_by_hash_resolves_and_writes_through_the_ladder() {
    let home = tempfile::tempdir().unwrap();
    let objects_root = home.path().join(".0k").join("objects");

    // Seed: put the blob into the store the CLI will read (local tier of the
    // ladder). This stands in for "the blob is present on this node" — exactly
    // the post-condition a successful peer-fetch leaves, since `ObjectStore::get`
    // caches a peer/remote hit into the local backend.
    let payload = b"a blob the genome resolver faults in by hash".to_vec();
    let store = ObjectStore::with_local_path(objects_root.clone());
    let hash = store.put(&payload).await.unwrap();

    // Drive the real CLI binary: get-by-hash <hash> --out <path>.
    let out_path: PathBuf = home.path().join("fetched.bin");
    let output = cli(home.path())
        .args(["get-by-hash", &hash.hex(), "--out", out_path.to_str().unwrap()])
        .output()
        .expect("run x0k-objects get-by-hash");

    assert!(
        output.status.success(),
        "get-by-hash failed: stdout={:?} stderr={:?}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );

    let written = std::fs::read(&out_path).expect("CLI wrote the blob to --out");
    assert_eq!(written, payload, "CLI materialized the original bytes");
    // The written bytes hash back to the requested hash — the CLI's verify gate.
    assert_eq!(ContentHash::from_bytes(&written).hex(), hash.hex());
}

/// A hash no tier holds must fail cleanly (non-zero exit), not write garbage.
#[tokio::test]
async fn get_by_hash_absent_blob_fails() {
    let home = tempfile::tempdir().unwrap();
    // Empty store: never seeded.
    let absent = ContentHash::from_bytes(b"never stored anywhere");

    let output = cli(home.path())
        .args(["get-by-hash", &absent.hex()])
        .output()
        .expect("run x0k-objects get-by-hash on absent blob");

    assert!(
        !output.status.success(),
        "get-by-hash on an absent blob should fail, but it succeeded: stdout={:?}",
        String::from_utf8_lossy(&output.stdout),
    );
}
