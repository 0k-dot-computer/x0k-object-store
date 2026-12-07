# A disk is more than its mount path

```turtle folio:document
implementation:object-store\/volume a x0k:Implementation ;
    x0k:status "draft" ;
    x0k:summary "Registered filesystem UUID binding and pinned mount-directory handles for external disk tiers." ;
    x0k:concerns "mounted-storage", "volume-identity" ;
    x0k:cites implementation:object-store\/capture ;
    folio:tangleCrate "crates/x0k-object-store" ;
    folio:tangleRoot "src/volume.rs" .
```

Alice registers a disk by filesystem UUID and mount path. Registration survives
an unplugged disk; it is not evidence that the disk is present. Resolution observes
the mounted filesystem and pins its directory handle. A directory left behind at
the mount path cannot impersonate the registered volume.

The storage owner holds the binding. Capture writes and disk read tiers borrow it;
fleet addressing supplies only the device identity. Location observations belong
in a receipt, outside the portable capture catalog.

<a name="chunk-volume-module"></a><sub>[`src/volume.rs`](../../crates/x0k-object-store/src/volume.rs) · `#volume-module` · assembles [registration](#chunk-registration) · [observation](#chunk-observation) · [binding](#chunk-binding) · [native-observation](#chunk-native-observation) · [volume-tests](#chunk-volume-tests)</sub>

```rust {#volume-module}
//! Registered filesystem identity and a retained mount-directory capability.
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use crate::backend::local::{DirectoryIdentity, LocalBackend};
<<registration>>
<<observation>>
<<binding>>
<<native-observation>>
<<volume-tests>>
```

## Durable expectation and observed presence

The registration records what Alice intends to use. The observation records what
this node mounted. Neither serialized value contains the pinned handle. A capture
destination can also be an object-storage bucket; its identity is the endpoint,
bucket and key prefix it was opened with, since a bucket has no filesystem to
observe.

<a name="chunk-registration"></a><sub>[`src/volume.rs`](../../crates/x0k-object-store/src/volume.rs) · `#registration`</sub>

```rust {#registration}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VolumeRegistration {
    pub filesystem_uuid: String,
    pub mount_path: PathBuf,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VolumeIdentity {
    pub filesystem_uuid: String,
    pub mount_path: PathBuf,
    pub mount_directory: DirectoryIdentity,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetIdentity {
    pub directory: Option<DirectoryIdentity>,
    pub volume: Option<VolumeIdentity>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket: Option<BucketIdentity>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BucketIdentity {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
}
```

<a name="chunk-observation"></a><sub>[`src/volume.rs`](../../crates/x0k-object-store/src/volume.rs) · `#observation`</sub>

```rust {#observation}
#[derive(Debug, Clone, PartialEq, Eq)]
struct MountedFilesystem { filesystem_uuid: String, mount_path: PathBuf }
```

## One binding through storage ownership

The resolved binding is not deserializable. Its retained directory capability is
what makes observation useful for subsequent I/O.

<a name="chunk-binding"></a><sub>[`src/volume.rs`](../../crates/x0k-object-store/src/volume.rs) · `#binding`</sub>

```rust {#binding}
#[derive(Clone)]
pub struct ResolvedVolumeBinding {
    #[cfg_attr(not(feature = "x0k-integration"), allow(dead_code))]
    registration: VolumeRegistration,
    identity: VolumeIdentity,
    mount: LocalBackend,
}
impl ResolvedVolumeBinding {
    pub fn open(registration: VolumeRegistration) -> Result<Self> {
        Self::open_with_probe(registration, observe_mounted_filesystem)
    }
    fn open_with_probe(
        registration: VolumeRegistration,
        mut probe: impl FnMut(&Path) -> Result<MountedFilesystem>,
    ) -> Result<Self> {
        ensure!(registration.mount_path.is_absolute(), "volume mount path must be absolute");
        ensure!(!registration.filesystem_uuid.is_empty() && registration.filesystem_uuid.len() <= 128 &&
            registration.filesystem_uuid.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
            "invalid registered filesystem UUID");
        let observed = probe(&registration.mount_path)?;
        ensure!(observed.filesystem_uuid.eq_ignore_ascii_case(&registration.filesystem_uuid),
            "mounted filesystem UUID differs from registered volume");
        let mount = LocalBackend::open_target(registration.mount_path.clone())?;
        ensure!(observed.mount_path.canonicalize()? == mount.root(),
            "registered path is not the filesystem mount root");
        let after = probe(&registration.mount_path)?;
        ensure!(after.filesystem_uuid.eq_ignore_ascii_case(&registration.filesystem_uuid) &&
            after.mount_path.canonicalize()? == mount.root(), "filesystem changed during volume resolution");
        let identity = VolumeIdentity { filesystem_uuid: registration.filesystem_uuid.to_ascii_lowercase(),
            mount_path: mount.root().into(), mount_directory: mount.directory_identity()? };
        Ok(Self { registration, identity, mount })
    }
    #[cfg(feature = "x0k-integration")]
    pub fn resource_key(&self) -> Result<x0k_types::resource_reference::ResourceKey> {
        Ok(x0k_types::resource_reference::ResourceKey::new(
            format!("volume/{}", self.registration.filesystem_uuid.to_ascii_lowercase()))?)
    }
    pub(crate) fn open_store_directory(
        self: &std::sync::Arc<Self>, relative: &Path,
    ) -> Result<LocalBackend> {
        self.identity()?;
        let mut local = self.mount.open_child_directory(relative)?;
        local.bind_volume(self.clone());
        local.directory_identity()?;
        Ok(local)
    }
    pub(crate) fn read_relative(&self, relative: &Path) -> Result<Vec<u8>> {
        self.identity()?;
        let bytes = self.mount.read_relative_file(relative)?;
        self.identity()?;
        Ok(bytes)
    }
    #[cfg(test)]
    pub(crate) fn test_directory(path: &Path) -> Result<Self> {
        Self::open_with_probe(VolumeRegistration { filesystem_uuid: "fixture-volume".into(),
            mount_path: path.into() }, |path| Ok(MountedFilesystem {
                filesystem_uuid: "fixture-volume".into(), mount_path: path.into() }))
    }
    pub(crate) fn mount_path(&self) -> &Path { &self.identity.mount_path }
    pub fn identity(&self) -> Result<VolumeIdentity> {
        ensure!(self.mount.directory_identity()? == self.identity.mount_directory,
            "registered volume mount identity changed");
        Ok(self.identity.clone())
    }
}
```

## The operating system supplies filesystem identity

Resolution checks the UUID before pinning and observes it again afterwards.
The returned mount root must equal the pinned directory. Subsequent I/O checks
that original handle's device and inode; it does not run a subprocess per block.

Resolution uses the host's mount inventory, not a marker file on the disk.
A failed observation never falls back to an ordinary directory.

<a name="chunk-native-observation"></a><sub>[`src/volume.rs`](../../crates/x0k-object-store/src/volume.rs) · `#native-observation`</sub>

```rust {#native-observation}
#[cfg(target_os = "macos")]
fn observe_mounted_filesystem(path: &Path) -> Result<MountedFilesystem> {
    use std::{io::Write, process::{Command, Stdio}};
    let disk = Command::new("/usr/sbin/diskutil").args(["info", "-plist"]).arg(path).output()?;
    ensure!(disk.status.success(), "cannot observe mounted filesystem");
    ensure!(disk.stdout.len() <= 128 * 1024, "filesystem observation exceeds metadata bound");
    let mut convert = Command::new("/usr/bin/plutil").args(["-convert", "json", "-o", "-", "-"])
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null()).spawn()?;
    convert.stdin.take().context("mount metadata conversion stdin")?.write_all(&disk.stdout)?;
    let output = convert.wait_with_output()?;
    ensure!(output.status.success(), "cannot decode filesystem observation");
    let value: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    Ok(MountedFilesystem {
        filesystem_uuid: value["VolumeUUID"].as_str().context("mounted filesystem has no UUID")?.into(),
        mount_path: value["MountPoint"].as_str().context("filesystem is not mounted")?.into(),
    })
}
#[cfg(target_os = "linux")]
fn observe_mounted_filesystem(path: &Path) -> Result<MountedFilesystem> {
    let output = std::process::Command::new("findmnt").args(["--json", "--output", "UUID,TARGET", "--target"])
        .arg(path).output()?;
    ensure!(output.status.success(), "cannot observe mounted filesystem");
    ensure!(output.stdout.len() <= 128 * 1024, "filesystem observation exceeds metadata bound");
    let value: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    let rows = value["filesystems"].as_array().context("missing mount observations")?;
    ensure!(rows.len() == 1, "ambiguous filesystem observation");
    Ok(MountedFilesystem {
        filesystem_uuid: rows[0]["uuid"].as_str().context("mounted filesystem has no UUID")?.into(),
        mount_path: rows[0]["target"].as_str().context("filesystem is not mounted")?.into(),
    })
}
#[cfg(not(any(target_os = "macos", target_os = "linux")))]
fn observe_mounted_filesystem(_path: &Path) -> Result<MountedFilesystem> {
    anyhow::bail!("filesystem UUID observation is unsupported on this platform")
}
```

<a name="chunk-volume-tests"></a><sub>[`src/volume.rs`](../../crates/x0k-object-store/src/volume.rs) · `#volume-tests`</sub>

```rust {#volume-tests}
#[cfg(test)]
mod tests {
    use super::*;
    fn registration(path: &Path) -> VolumeRegistration {
        VolumeRegistration { filesystem_uuid: "expected-volume".into(), mount_path: path.into() }
    }
    fn observed(path: &Path, uuid: &str) -> MountedFilesystem {
        MountedFilesystem { filesystem_uuid: uuid.into(), mount_path: path.into() }
    }
    #[test]
    fn wrong_or_absent_uuid_cannot_bind_an_existing_directory() {
        let dir = tempfile::tempdir().unwrap();
        for uuid in ["other-volume", ""] {
            assert!(ResolvedVolumeBinding::open_with_probe(registration(dir.path()),
                |path| Ok(observed(path, uuid))).is_err(), "accepted UUID {uuid:?}");
        }
    }
    #[test]
    fn registration_does_not_create_a_missing_mount() {
        let parent = tempfile::tempdir().unwrap();
        let missing = parent.path().join("absent");
        assert!(ResolvedVolumeBinding::open_with_probe(registration(&missing),
            |path| Ok(observed(path, "expected-volume"))).is_err());
        assert!(!missing.exists());
    }
    #[test]
    fn resolution_refuses_a_subdirectory_and_a_changed_second_observation() {
        let parent = tempfile::tempdir().unwrap();
        let child = parent.path().join("child");
        std::fs::create_dir(&child).unwrap();
        assert!(ResolvedVolumeBinding::open_with_probe(registration(&child),
            |_| Ok(observed(parent.path(), "expected-volume"))).is_err());
        let mut calls = 0;
        assert!(ResolvedVolumeBinding::open_with_probe(registration(parent.path()), |path| {
            calls += 1;
            Ok(observed(path, if calls == 1 { "expected-volume" } else { "other-volume" }))
        }).is_err());
        assert_eq!(calls, 2);
    }
    #[test]
    fn uuid_case_does_not_change_the_stable_resource_id() {
        let dir = tempfile::tempdir().unwrap();
        let binding = ResolvedVolumeBinding::open_with_probe(registration(dir.path()),
            |path| Ok(observed(path, "EXPECTED-VOLUME"))).unwrap();
        #[cfg(feature = "x0k-integration")]
        assert_eq!(binding.resource_key().unwrap().as_str(), "volume/expected-volume");
        assert_eq!(binding.identity().unwrap().filesystem_uuid, "expected-volume");
    }
    #[tokio::test]
    async fn bound_store_retries_and_refuses_replaced_child_or_mount() {
        use crate::store::ObjectStore;
        use std::sync::Arc;
        let parent = tempfile::tempdir().unwrap();
        let mount = parent.path().join("mount");
        std::fs::create_dir(&mount).unwrap();
        let bound = Arc::new(ResolvedVolumeBinding::test_directory(&mount).unwrap());
        let store = ObjectStore::open_volume_target(bound.clone(), Path::new("backup/objects")).unwrap();
        let hash = store.put(b"retry-safe object").await.unwrap();
        assert_eq!(store.put(b"retry-safe object").await.unwrap(), hash);
        assert_eq!(store.get(&hash).await.unwrap(), b"retry-safe object");
        assert_eq!(store.target_identity().unwrap().volume.unwrap(), bound.identity().unwrap());
        std::fs::rename(mount.join("backup/objects"), mount.join("backup/detached")).unwrap();
        std::fs::create_dir(mount.join("backup/objects")).unwrap();
        assert!(store.put(b"replacement child").await.is_err());
        assert!(store.get(&hash).await.is_err());
        let next = ObjectStore::open_volume_target(bound.clone(), Path::new("next/objects")).unwrap();
        std::fs::rename(&mount, parent.path().join("detached-mount")).unwrap();
        std::fs::create_dir(&mount).unwrap();
        assert!(next.put(b"replacement volume").await.is_err());
        assert!(!mount.join("next").exists());
        assert!(ObjectStore::open_volume_target(bound, Path::new("new/objects")).is_err());
    }
    #[cfg(unix)]
    #[test]
    fn volume_children_cannot_escape_through_paths_or_symlinks() {
        use crate::store::ObjectStore;
        use std::sync::Arc;
        let parent = tempfile::tempdir().unwrap();
        let mount = parent.path().join("mount");
        std::fs::create_dir(&mount).unwrap();
        std::os::unix::fs::symlink(parent.path(), mount.join("escape")).unwrap();
        let bound = Arc::new(ResolvedVolumeBinding::test_directory(&mount).unwrap());
        for path in ["../outside", "/absolute", "escape/objects"] {
            assert!(ObjectStore::open_volume_target(bound.clone(), Path::new(path)).is_err());
        }
        assert!(!parent.path().join("objects").exists());
    }
    #[cfg(feature = "x0k-integration")]
    #[tokio::test]
    #[ignore = "requires explicitly selected mounted drive and filesystem UUID"]
    async fn native_selected_volume_round_trip() {
        use crate::{store::ObjectStore, backend::{disk::DiskBackend, Backend}};
        use std::sync::Arc;
        let mount = PathBuf::from(std::env::var("X0K_VOLUME_PROOF_MOUNT").expect("selected mount"));
        let uuid = std::env::var("X0K_VOLUME_PROOF_UUID").expect("expected filesystem UUID");
        let registration = VolumeRegistration { filesystem_uuid: uuid, mount_path: mount.clone() };
        let mut wrong = registration.clone();
        wrong.filesystem_uuid = "wrong-volume".into();
        assert!(ResolvedVolumeBinding::open(wrong).is_err());
        let mut absent = registration.clone();
        absent.mount_path = mount.join(".x0k-absent-volume-proof");
        assert!(!absent.mount_path.exists());
        assert!(ResolvedVolumeBinding::open(absent.clone()).is_err());
        assert!(!absent.mount_path.exists());
        let mut config = crate::ObjectStoreConfig::default();
        config.volumes.insert("proof-drive".into(), registration.clone());
        let local = x0k_types::NodeId::from_bytes([7;32]);
        let device = x0k_types::Did::from_public_key_hex(&local.to_hex()).unwrap();
        let selected = x0k_types::resource_reference::ResourceKey::new("volume/proof-drive").unwrap();
        let authorized = crate::capture::resolve_capture_destination(local, device, &selected, &config).unwrap();
        assert_eq!(authorized.reference().node_id().unwrap(), local);
        assert_eq!(authorized.reference().resource().as_str(),
            format!("volume/{}", registration.filesystem_uuid.to_ascii_lowercase()));
        assert!(authorized.store().target_identity().unwrap().volume.is_some());
        let proof = b"owner-resolved destination proof";
        let addressed = authorized.store().put(proof).await.unwrap();
        assert_eq!(authorized.store().get(&addressed).await.unwrap(), proof);
        let bound = Arc::new(ResolvedVolumeBinding::open(registration).unwrap());
        let relative = Path::new("x0k-backup-dogfood/volume-proof/objects");
        let store = ObjectStore::open_volume_target(bound.clone(), relative).unwrap();
        let bytes = b"x0k registered-volume round-trip proof v1";
        let hash = store.put(bytes).await.unwrap();
        assert_eq!(store.put(bytes).await.unwrap(), hash);
        assert_eq!(store.get(&hash).await.unwrap(), bytes);
        let disk = DiskBackend::new(bound.clone());
        let indexed = disk.index_file(relative.join(hash.prefix()).join(hash.hex())).await.unwrap();
        assert_eq!(indexed, hash);
        assert_eq!(disk.get(&hash).await.unwrap(), bytes);
        let root = crate::sealed_stream::put_plain_stream(&store, &mut bytes.as_slice()).await.unwrap();
        let manifest = crate::capture::CaptureManifest { version: 1,
            source_node: x0k_types::NodeId::from_bytes([7;32]), source_resource: None, source_scope: "volume-fixture-proof".into(),
            providers: std::collections::BTreeMap::from([("fixture".into(), crate::capture::ProviderArtifact {
                root, protection: crate::capture::StreamProtection::Plaintext, restore_format: "fixture/v1".into()
            })]), gaps: vec![], exclusions: std::collections::BTreeMap::new() };
        let required = std::collections::BTreeSet::from(["fixture".into()]);
        let published = crate::capture::publish_capture_on_target(&store, &manifest, &required).await.unwrap();
        let verified = crate::capture::verify_capture_on_target(&store, &published.manifest_hash, &required).await.unwrap();
        assert_eq!(published.destination, verified.destination);
        assert_eq!(published.destination.volume.unwrap(), bound.identity().unwrap());
        println!("volume proof {} {}", hash, serde_json::to_string(&verified).unwrap());
        assert_eq!(store.target_identity().unwrap().volume.unwrap(), bound.identity().unwrap());
    }
    #[test]
    fn a_binding_refuses_replacement_even_with_matching_registration() {
        let parent = tempfile::tempdir().unwrap();
        let mount = parent.path().join("mount");
        std::fs::create_dir(&mount).unwrap();
        let bound = ResolvedVolumeBinding::open_with_probe(registration(&mount),
            |path| Ok(observed(path, "expected-volume"))).unwrap();
        assert!(bound.identity().is_ok());
        std::fs::rename(&mount, parent.path().join("detached")).unwrap();
        std::fs::create_dir(&mount).unwrap();
        assert!(bound.identity().is_err());
    }
}
```

A durable registration can be present while its observed binding is absent.
Keeping those states distinct prevents presence from being manufactured by a path.

## Measured destination proof

On 2026-10-05 the explicitly selected APFS drive at `/Volumes/x0k-build`
resolved to UUID `45304c53-4221-43c1-a369-1c79690d41fe`. The native ignored
test was then invoked with that mount and UUID. It rejected the wrong UUID
and absent mount, repeated the content-addressed write, read the same bytes
through `DiskBackend`, published a fixture capture and verified it offline.
The publication and verification receipts retained the same directory identity
(device 16777249, inode 251140) and volume mount identity (inode 2).
The 41-byte fixture catalog hash was
`084f8c33dc779b3015c4dd578b06cb90cf0fc8998216c6be5f07bf28b591f21e`.
Its source scope is explicitly `volume-fixture-proof`; this does not prove an
Arca transfer or whole-system coverage.

The full object-store library suite passed 108 tests; the separately invoked
native drive test passed once. Fixtures exercised wrong or absent UUID,
mount replacement, destination-child replacement, retry, read-tier replacement
and path/symlink escape. Before UUID enforcement, the wrong-UUID test failed
because the scaffold accepted `other-volume`.
