//! End-to-end tests of the tree-wide CLI surfaces the evidence migration
//! rests on: `add --manifest-dir`, `fetch --all` into dot-directories and
//! past misses, `verify`, and `probe-remote`; and of `put`, which stores
//! bytes by content hash with no manifest for a shell tool to name later.
//!
//! Each test drives the real binary with `HOME`/`XDG_CONFIG_HOME` in a temp
//! dir and the working directory outside any checkout, so no user or repo
//! config (and no real credential) is ever read.

use std::path::Path;
use std::process::{Command, Output};

use x0k_object_store::{Manifest, ObjectStore};

const FAKE_SECRET: &str = "fake-secret-must-never-be-printed";

fn cli(home: &Path, cwd: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_x0k-objects"));
    cmd.current_dir(cwd)
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join(".config"))
        // The home is scratch, so the user layer the CLI reads is this test's.
        .env_remove("X0K_CONFIG_USER_LAYER")
        // X0K_HOME outranks HOME, and a test job runs with its own.
        .env_remove("X0K_HOME")
        .env_remove("X0K_PROFILE")
        .env_remove("X0K_CONFIG_DIR")
        .env_remove("X0K_DEV_ROOT")
        .env_remove("AWS_ACCESS_KEY_ID")
        .env_remove("AWS_SECRET_ACCESS_KEY");
    cmd
}

fn run(cmd: &mut Command) -> Output {
    cmd.output().expect("run x0k-objects")
}

fn text(out: &Output) -> String {
    format!(
        "stdout={}\nstderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

/// A record directory under a dot-directory, sealed into one manifest with
/// nested keys, deleted, then fetched back from the tree root.
#[test]
fn record_under_dot_dir_round_trips_with_one_manifest() {
    let home = tempfile::tempdir().unwrap();
    let tree = tempfile::tempdir().unwrap();
    let rec = tree.path().join(".agents/skills/demo-workspace/run-1");
    std::fs::create_dir_all(rec.join("frames")).unwrap();
    std::fs::write(rec.join("summary.png"), b"summary").unwrap();
    std::fs::write(rec.join("frames/0001.png"), b"frame one").unwrap();

    let out = run(cli(home.path(), tree.path()).args([
        "add",
        "--manifest-dir",
        rec.to_str().unwrap(),
        rec.join("summary.png").to_str().unwrap(),
        rec.join("frames").to_str().unwrap(), // a directory: skipped, not fatal
        rec.join("frames/0001.png").to_str().unwrap(),
    ]));
    assert!(out.status.success(), "{}", text(&out));
    assert!(String::from_utf8_lossy(&out.stderr).contains("skipping directory"));

    let manifest = Manifest::load(&rec).unwrap().unwrap();
    assert_eq!(
        manifest.objects.keys().cloned().collect::<Vec<_>>(),
        vec!["frames/0001.png", "summary.png"]
    );
    assert!(!rec.join("frames/.x0k-objects.toml").exists());

    std::fs::remove_file(rec.join("summary.png")).unwrap();
    std::fs::remove_file(rec.join("frames/0001.png")).unwrap();

    let out = run(cli(home.path(), tree.path()).args(["fetch", "--all"]));
    assert!(out.status.success(), "{}", text(&out));
    assert_eq!(std::fs::read(rec.join("frames/0001.png")).unwrap(), b"frame one");
    assert_eq!(std::fs::read(rec.join("summary.png")).unwrap(), b"summary");

    let out = run(cli(home.path(), tree.path()).arg("verify"));
    assert!(out.status.success(), "{}", text(&out));
}

/// A miss does not stop the fetch: every other object is materialized, the
/// miss is named at the end, and the exit is non-zero.
#[tokio::test]
async fn fetch_all_reports_every_miss_and_exits_non_zero() {
    let home = tempfile::tempdir().unwrap();
    let tree = tempfile::tempdir().unwrap();
    let store = ObjectStore::with_local_path(home.path().join(".0k/objects"));
    let rec = tree.path().join("rec");
    std::fs::create_dir_all(&rec).unwrap();

    let mut manifest = Manifest::default();
    let present = store.put(b"present").await.unwrap();
    manifest.add("b-present.bin", present, 7);
    manifest.add(
        "a-lost.bin",
        x0k_object_store::ContentHash::from_bytes(b"lost"),
        4,
    );
    manifest.add(
        "c-lost.bin",
        x0k_object_store::ContentHash::from_bytes(b"also lost"),
        9,
    );
    manifest.save(&rec).unwrap();

    let out = run(cli(home.path(), tree.path()).args(["fetch", "--all"]));
    assert!(!out.status.success(), "{}", text(&out));
    assert_eq!(std::fs::read(rec.join("b-present.bin")).unwrap(), b"present");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("a-lost.bin") && stderr.contains("c-lost.bin"), "{stderr}");
    assert!(stderr.contains("2 object(s) could not be fetched"), "{stderr}");

    // Explicit paths keep going too.
    std::fs::remove_file(rec.join("b-present.bin")).unwrap();
    let out = run(cli(home.path(), &rec).args(["fetch", "a-lost.bin", "b-present.bin"]));
    assert!(!out.status.success(), "{}", text(&out));
    assert!(rec.join("b-present.bin").exists());

    // verify names the two absent objects and fails.
    let out = run(cli(home.path(), tree.path()).arg("verify"));
    assert!(!out.status.success(), "{}", text(&out));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("a-lost.bin") && stderr.contains("c-lost.bin"), "{stderr}");
    assert!(!stderr.contains("b-present.bin"), "{stderr}");
}

/// `verify` catches bytes in the tree that no longer match the manifest.
#[test]
fn verify_fails_on_tampered_file() {
    let home = tempfile::tempdir().unwrap();
    let tree = tempfile::tempdir().unwrap();
    std::fs::write(tree.path().join("x.bin"), b"original").unwrap();
    let out = run(cli(home.path(), tree.path()).args(["add", "x.bin"]));
    assert!(out.status.success(), "{}", text(&out));
    std::fs::write(tree.path().join("x.bin"), b"tampered").unwrap();

    let out = run(cli(home.path(), tree.path()).arg("verify"));
    assert!(!out.status.success(), "{}", text(&out));
    assert!(String::from_utf8_lossy(&out.stderr).contains("materialized file differs"));
}

/// No remote configured: `probe-remote` and `verify --scope remote` fail.
#[test]
fn probe_remote_without_config_fails() {
    let home = tempfile::tempdir().unwrap();
    let tree = tempfile::tempdir().unwrap();
    let out = run(cli(home.path(), tree.path()).arg("probe-remote"));
    assert!(!out.status.success(), "{}", text(&out));
    assert!(String::from_utf8_lossy(&out.stderr).contains("No remote backend configured"));
}

/// `push --all-local` with no remote refuses loudly instead of reporting a
/// clean sweep, and it cannot be combined with the manifest-scoped modes.
#[test]
fn push_all_local_without_remote_fails() {
    let home = tempfile::tempdir().unwrap();
    let tree = tempfile::tempdir().unwrap();
    let out = run(cli(home.path(), tree.path()).args(["push", "--all-local"]));
    assert!(!out.status.success(), "{}", text(&out));
    assert!(String::from_utf8_lossy(&out.stderr).contains("No remote backend configured"));

    let out = run(cli(home.path(), tree.path()).args(["push", "--all-local", "--recursive"]));
    assert!(!out.status.success(), "{}", text(&out));
}

fn write_user_config(home: &Path, credentials_file: &Path) {
    let dir = home.join(".config/x0k");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("x0k-object-store.toml"),
        format!(
            "[remote]\nendpoint = \"http://127.0.0.1:9\"\nbucket = \"b\"\nprefix = \"v1\"\n\
             region = \"garage\"\ncredentials_file = \"{}\"\n",
            credentials_file.display()
        ),
    )
    .unwrap();
}

/// A configured remote whose credentials file is absent: the probe names the
/// file rather than claiming no remote is configured.
#[test]
fn probe_remote_names_a_missing_credentials_file() {
    let home = tempfile::tempdir().unwrap();
    let tree = tempfile::tempdir().unwrap();
    let creds = home.path().join("no-such-credentials");
    write_user_config(home.path(), &creds);

    let out = run(cli(home.path(), tree.path()).arg("probe-remote"));
    assert!(!out.status.success(), "{}", text(&out));
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("configured but unavailable"), "{stderr}");
    assert!(stderr.contains(creds.to_str().unwrap()), "{stderr}");
}

/// Credentials come from the file when the environment lacks them; an
/// unreachable endpoint fails the probe, and the secret appears nowhere in
/// the output.
#[test]
fn probe_remote_reads_the_file_and_never_prints_the_secret() {
    let home = tempfile::tempdir().unwrap();
    let tree = tempfile::tempdir().unwrap();
    let creds = home.path().join("garage-credentials");
    std::fs::write(
        &creds,
        format!("AWS_ACCESS_KEY_ID=GKfake\nAWS_SECRET_ACCESS_KEY={FAKE_SECRET}\n"),
    )
    .unwrap();
    write_user_config(home.path(), &creds);

    let out = run(cli(home.path(), tree.path()).arg("probe-remote"));
    assert!(!out.status.success(), "{}", text(&out));
    let all = text(&out);
    assert!(!all.contains("configured but unavailable"), "{all}");
    assert!(!all.contains(FAKE_SECRET), "{all}");
}

/// `put` with stdin piped in, its output and status.
fn put_stdin(home: &Path, cwd: &Path, args: &[&str], bytes: &[u8]) -> Output {
    use std::io::Write;
    let mut child = cli(home, cwd)
        .args(args)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn x0k-objects put");
    child.stdin.take().unwrap().write_all(bytes).unwrap();
    child.wait_with_output().expect("wait for x0k-objects put")
}

/// The one line `put` prints: the bytes' bare content hash.
fn printed_hash(out: &Output) -> String {
    assert!(out.status.success(), "{}", text(out));
    let stdout = String::from_utf8(out.stdout.clone()).unwrap();
    stdout
        .strip_suffix('\n')
        .unwrap_or_else(|| panic!("put prints one line: {stdout:?}"))
        .to_string()
}

/// `put <file>` stores the bytes under their BLAKE3 hash in the local store
/// `add` writes to, prints that hash and nothing else, and `get-by-hash`
/// reads the same bytes back.
#[test]
fn put_then_get_by_hash_returns_the_bytes() {
    let home = tempfile::tempdir().unwrap();
    let tree = tempfile::tempdir().unwrap();
    let bytes = b"age-encryption.org/v1 ciphertext of a transcript segment";
    std::fs::write(tree.path().join("segment.age"), bytes).unwrap();

    let hash = printed_hash(&run(
        cli(home.path(), tree.path()).args(["put", "segment.age"])
    ));
    let expected = x0k_object_store::ContentHash::from_bytes(bytes);
    assert_eq!(hash, expected.hex());
    let home_path = home
        .path()
        .join(".0k/objects")
        .join(expected.prefix())
        .join(expected.hex());
    assert_eq!(std::fs::read(&home_path).unwrap(), bytes);

    let back = tree.path().join("back.bin");
    let out = run(cli(home.path(), tree.path()).args([
        "get-by-hash",
        &hash,
        "--out",
        back.to_str().unwrap(),
    ]));
    assert!(out.status.success(), "{}", text(&out));
    assert_eq!(std::fs::read(&back).unwrap(), bytes);
}

/// Putting bytes the store already holds succeeds and prints the same hash;
/// the store still holds one object.
#[tokio::test]
async fn put_twice_is_idempotent() {
    let home = tempfile::tempdir().unwrap();
    let tree = tempfile::tempdir().unwrap();
    std::fs::write(tree.path().join("segment.age"), b"segment held twice").unwrap();

    let first = printed_hash(&run(
        cli(home.path(), tree.path()).args(["put", "segment.age"])
    ));
    let second = printed_hash(&run(
        cli(home.path(), tree.path()).args(["put", "segment.age"])
    ));
    assert_eq!(first, second);

    let store = ObjectStore::with_local_path(home.path().join(".0k/objects"));
    let held = store.list_local_hashes().await.unwrap();
    assert_eq!(
        held.iter().map(|h| h.hex()).collect::<Vec<_>>(),
        vec![first]
    );
}

/// `put` writes no manifest and no `.gitignore`, beside the file or in the
/// directory it runs in: the directory holds exactly what it held before.
#[test]
fn put_writes_no_manifest() {
    let home = tempfile::tempdir().unwrap();
    let tree = tempfile::tempdir().unwrap();
    let dir = tree.path().join("segments");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("segment.age"), b"segment with no manifest").unwrap();

    let out =
        run(cli(home.path(), tree.path()).args(["put", dir.join("segment.age").to_str().unwrap()]));
    printed_hash(&out);

    let listing = |p: &Path| {
        let mut names: Vec<String> = std::fs::read_dir(p)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    };
    assert_eq!(listing(&dir), vec!["segment.age".to_string()]);
    assert_eq!(listing(tree.path()), vec!["segments".to_string()]);
    assert!(Manifest::load(&dir).unwrap().is_none());
    assert!(Manifest::load(tree.path()).unwrap().is_none());
}

/// `put -`, and `put` with no argument, read the bytes from stdin.
#[test]
fn put_reads_stdin() {
    let home = tempfile::tempdir().unwrap();
    let tree = tempfile::tempdir().unwrap();
    let bytes = b"segment piped in on stdin";
    let expected = x0k_object_store::ContentHash::from_bytes(bytes).hex();

    let dash = printed_hash(&put_stdin(home.path(), tree.path(), &["put", "-"], bytes));
    assert_eq!(dash, expected);
    let bare = printed_hash(&put_stdin(home.path(), tree.path(), &["put"], bytes));
    assert_eq!(bare, expected);
    assert!(std::fs::read_dir(tree.path()).unwrap().next().is_none());
}

/// An object `put` stored is in the store `push --all-local` sweeps. The
/// remote is an unreachable scratch endpoint, so the sweep counts the one
/// object and fails to push it by name; nothing leaves the host.
#[test]
fn put_object_is_in_the_all_local_sweep() {
    let home = tempfile::tempdir().unwrap();
    let tree = tempfile::tempdir().unwrap();
    let creds = home.path().join("garage-credentials");
    std::fs::write(
        &creds,
        "AWS_ACCESS_KEY_ID=GKfake\nAWS_SECRET_ACCESS_KEY=fake\n",
    )
    .unwrap();
    write_user_config(home.path(), &creds);

    let hash = printed_hash(&put_stdin(
        home.path(),
        tree.path(),
        &["put", "-"],
        b"segment bound for R2",
    ));

    let out = run(cli(home.path(), tree.path()).args(["push", "--all-local"]));
    assert!(!out.status.success(), "{}", text(&out));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("--- 1 local objects: 0 pushed, 0 already remote, 1 failed ---"),
        "{}",
        text(&out)
    );
    assert!(
        String::from_utf8_lossy(&out.stderr).contains(&format!("FAILED {hash}")),
        "{}",
        text(&out)
    );
}

/// Moving a tracked file within its manifest tree and running `reconcile-moves`
/// updates `.x0k-objects.toml` by BLAKE3 hash without re-copying bytes.
#[test]
fn reconcile_moves_cli_updates_manifest_without_recopying() {
    let home = tempfile::tempdir().unwrap();
    let tree = tempfile::tempdir().unwrap();
    let dir = tree.path().join("assets");
    std::fs::create_dir_all(dir.join("archive")).unwrap();
    let file = dir.join("clip.bin");
    std::fs::write(&file, b"cli move-by-hash bytes").unwrap();

    let out = run(cli(home.path(), tree.path()).args([
        "add",
        "--manifest-dir",
        dir.to_str().unwrap(),
        file.to_str().unwrap(),
    ]));
    assert!(out.status.success(), "add failed:
{}", text(&out));

    let moved = dir.join("archive/clip-renamed.bin");
    std::fs::rename(&file, &moved).unwrap();

    let out = run(cli(home.path(), tree.path()).args([
        "reconcile-moves",
        "--root",
        tree.path().to_str().unwrap(),
    ]));
    assert!(out.status.success(), "reconcile-moves failed:
{}", text(&out));
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("1 moved, 0 still missing"),
        "unexpected output:
{}",
        text(&out),
    );

    let manifest = Manifest::load(&dir).unwrap().unwrap();
    assert!(manifest.get_entry("clip.bin").is_none());
    assert!(manifest.get_entry("archive/clip-renamed.bin").is_some());

    let out = run(cli(home.path(), tree.path()).args([
        "verify",
        "--scope",
        "local",
        "--root",
        tree.path().to_str().unwrap(),
    ]));
    assert!(out.status.success(), "verify after reconcile-moves failed:
{}", text(&out));
}
