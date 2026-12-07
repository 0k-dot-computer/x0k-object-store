//! ObjectStore composing local + optional remote backends

use anyhow::{Context, Result};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tracing::{debug, warn};

/// Upper bound on a single peer-fetch tier attempt inside [`ObjectStore::get`].
/// A reachable-but-doesn't-hold-it peer, or a wedged BlobFetch substream, must
/// not stall the whole read (which holds caller-side locks / idempotency keys).
/// Generous enough for a real cross-node blob transfer over iroh, short enough
/// that a stall degrades to "not found this call, retry later" rather than a
/// multi-minute hang. See the DM-read forensics note at the call site.
const PEER_FETCH_TIMEOUT: Duration = Duration::from_secs(20);

use crate::backend::local::LocalBackend;
use crate::backend::{Backend, Listable};
use crate::hash::ContentHash;
use crate::sealed::{no_sealer_installed, Sealer};

#[cfg(feature = "s3")]
use crate::backend::s3::{S3Backend, S3Config};

/// Peer-fetcher callback: asks the network layer to fetch a blob by hash
/// from a connected peer. Returns the verified bytes on success.
///
/// Wired by `x0k-network` after the session reaches Running state; the
/// network layer holds the BlobFetch protocol and knows which peers are
/// reachable. See `.claude/plans/blob-sync-multiplexing.md` Phase 1.
pub trait PeerFetch: Send + Sync + 'static {
    fn fetch_from_peers(
        &self,
        hash: ContentHash,
    ) -> futures::future::BoxFuture<'static, Result<Vec<u8>>>;

    /// Fetch asking each peer to answer from its own holdings only — the hop
    /// a read-through takes, so a peer that lacks the blob says so instead
    /// of reading through in turn. A fetcher that cannot mark its requests
    /// local-only refuses: a read-through never forwards an unmarked ask.
    fn fetch_from_peers_local_only(
        &self,
        hash: ContentHash,
    ) -> futures::future::BoxFuture<'static, Result<Vec<u8>>> {
        Box::pin(async move {
            anyhow::bail!("peer fetcher cannot ask peers local-only for {hash}")
        })
    }
}

/// How the peer tier of [`ObjectStore::resolve`] asks its peers.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PeerAsk {
    /// A peer may read through its own tiers to answer.
    Forwardable,
    /// A peer answers from what it holds; see [`PeerFetch::fetch_from_peers_local_only`].
    LocalOnly,
}

/// A function-based [`PeerFetch`] implementation. Wrapping a closure in
/// this struct lets callers pass an `Arc<FnPeerFetch<F>>` as the trait
/// object without writing out a custom impl.
pub struct FnPeerFetch<F>(pub F);

impl<F> PeerFetch for FnPeerFetch<F>
where
    F: Fn(ContentHash) -> futures::future::BoxFuture<'static, Result<Vec<u8>>>
        + Send
        + Sync
        + 'static,
{
    fn fetch_from_peers(
        &self,
        hash: ContentHash,
    ) -> futures::future::BoxFuture<'static, Result<Vec<u8>>> {
        (self.0)(hash)
    }
}

/// Where one read's time went, tier by tier, and which tier answered.
#[derive(Default)]
struct ResolveSteps {
    answered_by: &'static str,
    local: std::time::Duration,
    read_tiers: std::time::Duration,
    peer: std::time::Duration,
}

/// Composed object store: local cache + ordered external read tiers + optional
/// peer + optional remote.
///
/// Resolution order (`ObjectStore::get`) is cheapest-reachable-first, walked
/// as an ordered list and first-hit-wins (per
/// `corpora/x0k/decisions/architecture/substrate/external-disk-storage-tier.md` §2):
///   1. Local cache (instant).
///   2. External read tier(s) — mounted disks, registration-ordered. Read-only
///      and presence-gated; a hit is **not** promoted into the local cache (a
///      4 GB film must not silently fill the main disk).
///   3. Peer fetch (if a `PeerFetch` is installed) — closes the
///      local-first blob gap per `object-store-blob-sync.md`.
///   4. Remote (S3-compatible) backend, if configured.
///   5. Not-found error.
///
/// Where a store's own objects live: a directory, or, for a capture
/// destination, an object-storage bucket. Everything else about the store
/// (read tiers, peer fetch, sealing) is the same over either.
#[derive(Clone)]
enum Primary {
    Disk(LocalBackend),
    #[cfg(feature = "s3")]
    Bucket(Arc<S3Backend>, crate::volume::BucketIdentity),
}

impl Primary {
    async fn exists(&self, hash: &ContentHash) -> Result<bool> {
        match self {
            Primary::Disk(disk) => disk.exists(hash).await,
            #[cfg(feature = "s3")]
            Primary::Bucket(bucket, _) => bucket.exists(hash).await,
        }
    }
    /// The length a bucket attests it holds for `hash`. A disk attests
    /// nothing: reading it back is the check.
    async fn attested_len(&self, _hash: &ContentHash) -> Result<Option<u64>> {
        match self {
            Primary::Disk(_) => Ok(None),
            #[cfg(feature = "s3")]
            Primary::Bucket(bucket, _) => bucket.stored_len(_hash).await,
        }
    }
    async fn get(&self, hash: &ContentHash) -> Result<Vec<u8>> {
        match self {
            Primary::Disk(disk) => disk.get(hash).await,
            #[cfg(feature = "s3")]
            Primary::Bucket(bucket, _) => bucket.get(hash).await,
        }
    }
    async fn put(&self, hash: &ContentHash, content: &[u8]) -> Result<()> {
        match self {
            Primary::Disk(disk) => disk.put(hash, content).await,
            #[cfg(feature = "s3")]
            Primary::Bucket(bucket, _) => bucket.put(hash, content).await,
        }
    }
    async fn delete(&self, hash: &ContentHash) -> Result<()> {
        match self {
            Primary::Disk(disk) => disk.delete(hash).await,
            #[cfg(feature = "s3")]
            Primary::Bucket(bucket, _) => bucket.delete(hash).await,
        }
    }
    /// The stored length of `hash`, when the primary can say without
    /// reading it.
    async fn len_hint(&self, hash: &ContentHash) -> Option<u64> {
        match self {
            Primary::Disk(disk) => disk.len_hint(hash).await,
            #[cfg(feature = "s3")]
            Primary::Bucket(..) => None,
        }
    }
    async fn list_hashes(&self) -> Result<Vec<ContentHash>> {
        match self {
            Primary::Disk(disk) => disk.list_hashes().await,
            #[cfg(feature = "s3")]
            Primary::Bucket(..) => anyhow::bail!("listing a bucket target is not supported"),
        }
    }
    #[cfg(feature = "x0k-integration")]
    fn pinned_clone(&self) -> Result<Self> {
        match self {
            Primary::Disk(disk) => Ok(Primary::Disk(disk.pinned_clone()?)),
            #[cfg(feature = "s3")]
            Primary::Bucket(bucket, identity) => Ok(Primary::Bucket(bucket.clone(), identity.clone())),
        }
    }
    fn target_identity(&self) -> Result<crate::volume::TargetIdentity> {
        match self {
            Primary::Disk(disk) => disk.target_identity(),
            #[cfg(feature = "s3")]
            Primary::Bucket(_, identity) => Ok(crate::volume::TargetIdentity {
                directory: None, volume: None, bucket: Some(identity.clone()) }),
        }
    }
}

pub struct ObjectStore {
    local: Primary,
    /// External read tiers (mounted disks), consulted between local and peer
    /// in registration order. Each is read-only in the resolution path; a hit
    /// returns bytes directly and is never cached down to local.
    read_tiers: RwLock<Vec<Arc<dyn Backend>>>,
    peer_fetcher: RwLock<Option<Arc<dyn PeerFetch>>>,
    /// Per-call bound on the peer-fetch tier (see [`PEER_FETCH_TIMEOUT`]).
    /// Overridable so tests can drive the timeout path without a 20s wait.
    peer_fetch_timeout: RwLock<Duration>,
    /// Key custody for the sealed path (`encrypt-at-rest` §3). The store holds
    /// a handle, never a key: everything it can do with custody is ask for
    /// bytes to be sealed or opened. Absent by default — a store with no
    /// sealer simply has no sealed path, and says so rather than degrading to
    /// a plaintext write.
    sealer: RwLock<Option<Arc<dyn Sealer>>>,
    #[cfg(feature = "s3")]
    remote: Option<S3Backend>,
    /// Why a configured remote could not be built (e.g. no credentials), kept
    /// so [`ObjectStore::probe_remote`] can say so instead of "not configured".
    #[cfg(feature = "s3")]
    remote_init_error: Option<anyhow::Error>,
}

/// What one [`ObjectStore::push_all_local`] sweep did, per object.
#[derive(Debug, Default)]
pub struct PushLocalReport {
    /// Uploaded by this sweep.
    pub pushed: Vec<ContentHash>,
    /// Already on the remote; nothing sent.
    pub already_remote: Vec<ContentHash>,
    /// Not pushed, with the reason (unreadable, corrupt, or the remote refused).
    pub failed: Vec<(ContentHash, anyhow::Error)>,
}

impl PushLocalReport {
    /// Every local object is now on the remote.
    pub fn is_clean(&self) -> bool {
        self.failed.is_empty()
    }
}

/// How far a push sweep has got, reported as it goes so a run stopped
/// part-way still says what it did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PushProgress {
    /// Objects in the local cache.
    pub local: usize,
    /// Objects the remote's listing named.
    pub listed_remote: usize,
    /// Of the local objects, those the remote already holds.
    pub already_remote: usize,
    /// Uploaded so far.
    pub pushed: usize,
    /// Not pushed so far.
    pub failed: usize,
}

impl PushProgress {
    /// Local objects settled so far: already there, pushed or failed.
    pub fn checked(&self) -> usize {
        self.already_remote + self.pushed + self.failed
    }
}

/// Uploads a push sweep keeps in flight at once: each spends most of its
/// time on its round trips, so a few at once fill the link one alone leaves
/// idle.
const PUSH_CONCURRENCY: usize = 4;
/// Local bytes, in MiB, a push sweep holds in memory across its uploads in
/// flight. An object this size or larger goes up alone.
const PUSH_IN_FLIGHT_MIB: u32 = 1024;
/// A push sweep reports its progress each time this many more objects
/// settle, and at least every [`PUSH_PROGRESS_INTERVAL`].
const PUSH_PROGRESS_EVERY: usize = 1000;
const PUSH_PROGRESS_INTERVAL: Duration = Duration::from_secs(30);

/// Configuration for the object store
#[derive(Debug, Clone, serde::Deserialize, Default)]
pub struct ObjectStoreConfig {
    /// Durable volume registrations. Presence is resolved separately by the storage owner.
    #[serde(default)]
    pub volumes: std::collections::BTreeMap<String, crate::volume::VolumeRegistration>,
    #[cfg(feature = "s3")]
    pub remote: Option<S3Config>,
    /// Object-storage buckets registered as capture destinations, by name.
    #[cfg(feature = "s3")]
    #[serde(default)]
    pub buckets: std::collections::BTreeMap<String, S3Config>,
}

impl ObjectStore {
    /// Primary constructor: create a store rooted at an explicit local
    /// directory, with optional remote backends from `config`.
    ///
    /// The edge never discovers its own root — the assembly resolves the
    /// location (e.g. `x0k_env::profile::objects_dir()` for the shared
    /// `~/.0k/objects` default) and passes it in explicitly, per
    /// `corpora/x0k/decisions/architecture/surfaces/core-and-edges.md`
    /// ("construction takes explicit paths/keys/config, never ambient
    /// discovery").
    pub fn open(root: impl Into<std::path::PathBuf>, _config: ObjectStoreConfig) -> Self {
        #[cfg(feature = "s3")]
        let (remote, remote_init_error) = match _config.remote.as_ref().map(S3Backend::from_config)
        {
            None => (None, None),
            Some(Ok(backend)) => (Some(backend), None),
            Some(Err(e)) => {
                warn!("Failed to initialize S3 backend: {e:#}");
                (None, Some(e))
            }
        };

        Self {
            local: Primary::Disk(LocalBackend::new(root.into())),
            read_tiers: RwLock::new(Vec::new()),
            peer_fetcher: RwLock::new(None),
            peer_fetch_timeout: RwLock::new(PEER_FETCH_TIMEOUT),
            sealer: RwLock::new(None),
            #[cfg(feature = "s3")]
            remote,
            #[cfg(feature = "s3")]
            remote_init_error,
        }
    }

    /// Create with the ambient default local root (`~/.0k/objects`).
    ///
    /// PHASE-D: ambient default, callers migrating. Prefer [`ObjectStore::open`]
    /// with an assembly-resolved root; this wrapper survives only for callers
    /// that cannot be updated in this pass (x0k-ui messenger source).
    pub fn new(config: ObjectStoreConfig) -> Result<Self> {
        let root = crate::backend::local::default_store_root()
            .context("Failed to initialize local backend")?;
        Ok(Self::open(root, config))
    }

    /// Create with explicit local path and default config (no remotes).
    /// Shorthand for `ObjectStore::open(path, ObjectStoreConfig::default())`.
    pub fn with_local_path(path: std::path::PathBuf) -> Self {
        Self::open(path, ObjectStoreConfig::default())
    }

    /// Open an existing disk target with directory-anchored I/O. Refuse a
    /// missing root or its replacement; never configure an ambient remote.
    pub fn open_target(root: std::path::PathBuf) -> Result<Self> {
        let local = LocalBackend::open_target(root.clone())?;
        let mut store = Self::with_local_path(root);
        store.local = Primary::Disk(local);
        Ok(store)
    }

    /// Open a confined CAS child using the registered volume's retained handle.
    pub fn open_volume_target(
        volume: Arc<crate::volume::ResolvedVolumeBinding>, relative: &std::path::Path,
    ) -> Result<Self> {
        let local = volume.open_store_directory(relative)?;
        let mut store = Self::with_local_path(local.root().into());
        store.local = Primary::Disk(local);
        Ok(store)
    }

    /// Open an object-storage bucket as a capture destination: its objects are
    /// written to and read from the bucket only, never a local directory.
    #[cfg(feature = "s3")]
    pub fn open_bucket_target(config: &S3Config) -> Result<Self> {
        let backend = Arc::new(S3Backend::from_config(config)?);
        let identity = crate::volume::BucketIdentity { endpoint: config.endpoint.clone(),
            bucket: config.bucket.clone(), prefix: config.prefix.clone() };
        Ok(Self {
            local: Primary::Bucket(backend, identity),
            read_tiers: RwLock::new(Vec::new()),
            peer_fetcher: RwLock::new(None),
            peer_fetch_timeout: RwLock::new(PEER_FETCH_TIMEOUT),
            sealer: RwLock::new(None),
            remote: None,
            remote_init_error: None,
        })
    }

    /// A destination-only view retaining this store's original directory handle.
    /// No peer, read tier or remote can satisfy missing destination bytes.
    #[cfg(feature = "x0k-integration")]
    pub(crate) fn offline_target_view(&self) -> Result<Self> {
        let local = self.local.pinned_clone()?;
        Ok(Self {
            local,
            read_tiers: RwLock::new(Vec::new()),
            peer_fetcher: RwLock::new(None),
            peer_fetch_timeout: RwLock::new(PEER_FETCH_TIMEOUT),
            sealer: RwLock::new(self.sealer.read().expect("sealer lock poisoned").clone()),
            #[cfg(feature = "s3")]
            remote: None,
            #[cfg(feature = "s3")]
            remote_init_error: None,
        })
    }

    /// A view that seals with `sealer` over this store's own primary, read
    /// tiers and peer tier, without a remote. Custody stays with the view: the
    /// store it was taken from keeps the sealer it had, so a backup capture can
    /// seal through a shared live store without leaving custody on it.
    pub fn sealing_view(&self, sealer: Arc<dyn Sealer>) -> Self {
        let local = match &self.local {
            Primary::Disk(disk) => Primary::Disk(disk.clone()),
            #[cfg(feature = "s3")]
            Primary::Bucket(bucket, identity) => Primary::Bucket(bucket.clone(), identity.clone()),
        };
        Self {
            local,
            read_tiers: RwLock::new(self.read_tiers.read().expect("read_tiers lock poisoned").clone()),
            peer_fetcher: RwLock::new(self.peer_fetcher.read().expect("peer fetcher lock poisoned").clone()),
            peer_fetch_timeout: RwLock::new(*self.peer_fetch_timeout.read().expect("peer timeout lock poisoned")),
            sealer: RwLock::new(Some(sealer)),
            #[cfg(feature = "s3")]
            remote: None,
            #[cfg(feature = "s3")]
            remote_init_error: None,
        }
    }

    /// Validate and report the original directory identity of a pinned target.
    pub fn target_identity(&self) -> Result<crate::volume::TargetIdentity> {
        self.local.target_identity()
    }

    /// Register an external read tier (a mounted disk), appended after any
    /// already-registered tiers. Tiers are consulted between local and peer in
    /// registration order, first-hit-wins (`external-disk-storage-tier` §2).
    ///
    /// The backend is read-only in the resolution path: `get` reads from it
    /// but never writes to it, and a hit is not promoted into the local cache.
    /// A backend that reports itself absent (an unmounted disk) is simply
    /// skipped on each `get`.
    pub fn register_read_tier(&self, backend: Arc<dyn Backend>) {
        self.read_tiers
            .write()
            .expect("read_tiers lock poisoned")
            .push(backend);
    }

    /// Drop all registered external read tiers (e.g. on unmount/teardown).
    pub fn clear_read_tiers(&self) {
        self.read_tiers
            .write()
            .expect("read_tiers lock poisoned")
            .clear();
    }

    /// Install a peer-fetch callback. The network layer calls this after
    /// the session reaches Running so missed local lookups can resolve
    /// peer-to-peer over the BlobFetch ALPN. See `.claude/plans/blob-sync-multiplexing.md`
    /// Phase 1.
    pub fn set_peer_fetcher(&self, fetcher: Arc<dyn PeerFetch>) {
        *self
            .peer_fetcher
            .write()
            .expect("peer_fetcher lock poisoned") = Some(fetcher);
    }

    /// Remove the peer-fetch callback (e.g. on session shutdown).
    pub fn clear_peer_fetcher(&self) {
        *self
            .peer_fetcher
            .write()
            .expect("peer_fetcher lock poisoned") = None;
    }

    /// Override the peer-fetch tier's per-call timeout (tests only — drives
    /// the timeout path without the production 20s wait).
    #[doc(hidden)]
    pub fn set_peer_fetch_timeout_for_test(&self, timeout: Duration) {
        *self
            .peer_fetch_timeout
            .write()
            .expect("peer_fetch_timeout lock poisoned") = timeout;
    }

    /// Local-only read: local cache + external read tiers, NO peer-fetch and
    /// NO remote tier — never blocks on the network. For latency-sensitive
    /// read paths (a DM thread render) that must return what is present NOW
    /// and let the sync-side fetchers (payload sweep, eager push) bring the
    /// rest: the in-read peer-fetch tier blocks up to `peer_fetch_timeout`
    /// PER missing blob, which turned one in-flight message into a
    /// tens-of-seconds `get-dm` stall (2026-07-05 dm-latency forensics).
    pub async fn get_local(&self, hash: &ContentHash) -> Result<Vec<u8>> {
        if self.local.exists(hash).await? {
            return self.local.get(hash).await;
        }
        let tiers = {
            let guard = self.read_tiers.read().expect("read_tiers lock poisoned");
            guard.clone()
        };
        for tier in &tiers {
            if let Ok(true) = tier.exists(hash).await {
                if let Ok(content) = tier.get(hash).await {
                    return Ok(content);
                }
            }
        }
        anyhow::bail!("object {hash} not present locally")
    }

    /// Fetch: walk the tiers cheapest-reachable-first, first-hit-wins —
    /// local → external disk(s) → peer → remote — caching locally only where
    /// the tier's contract allows it (peer and remote, not external disks).
    pub async fn get(&self, hash: &ContentHash) -> Result<Vec<u8>> {
        self.resolve(hash, true, PeerAsk::Forwardable).await
    }

    /// [`Self::get`] for a node serving a peer's by-hash request it could not
    /// answer locally: the same tiers, caching the hit, but each peer is asked
    /// to answer from its own holdings only. Two owner nodes reading through
    /// for each other therefore stop after one hop instead of looping.
    pub async fn get_read_through(&self, hash: &ContentHash) -> Result<Vec<u8>> {
        self.resolve(hash, true, PeerAsk::LocalOnly).await
    }

    /// Resolve and verify addressed bytes for a transfer without materializing
    /// a peer or remote hit in the receiver's local cache. The caller owns the
    /// destination; this does not redirect the session's ordinary store.
    pub async fn get_for_transfer(&self, hash: &ContentHash) -> Result<Vec<u8>> {
        let content = self.resolve(hash, false, PeerAsk::Forwardable).await?;
        anyhow::ensure!(
            ContentHash::from_bytes(&content) == *hash,
            "transfer source bytes do not match their content address"
        );
        Ok(content)
    }

    /// A read that takes this long says which tier answered and where the
    /// time went (`object_store.resolve.slow`): a local hit is a file read,
    /// and anything slower is a tier being waited on.
    const SLOW_RESOLVE: std::time::Duration = std::time::Duration::from_millis(200);

    async fn resolve(&self, hash: &ContentHash, promote: bool, ask: PeerAsk) -> Result<Vec<u8>> {
        let started = std::time::Instant::now();
        let mut steps = ResolveSteps::default();
        let outcome = self.resolve_through_tiers(hash, promote, ask, &mut steps).await;
        let elapsed = started.elapsed();
        if elapsed >= Self::SLOW_RESOLVE {
            tracing::info!(
                activity.type = "object_store.resolve.slow",
                %hash,
                answered_by = steps.answered_by,
                found = outcome.is_ok(),
                local_ms = steps.local.as_millis() as u64,
                read_tiers_ms = steps.read_tiers.as_millis() as u64,
                peer_ms = steps.peer.as_millis() as u64,
                remote_ms = elapsed.saturating_sub(steps.local + steps.read_tiers + steps.peer).as_millis() as u64,
                total_ms = elapsed.as_millis() as u64,
                "object_store.resolve.slow"
            );
        }
        outcome
    }

    async fn resolve_through_tiers(
        &self, hash: &ContentHash, promote: bool, ask: PeerAsk, steps: &mut ResolveSteps,
    ) -> Result<Vec<u8>> {
        let step = std::time::Instant::now();
        // Try local first
        if self.local.exists(hash).await? {
            debug!(%hash, "Object found in local cache");
            let content = self.local.get(hash).await;
            steps.local = step.elapsed();
            steps.answered_by = "local";
            return content;
        }
        steps.local = step.elapsed();
        let step = std::time::Instant::now();

        // External read tiers (mounted disks), in registration order. A tier
        // present at the start of the call may be gone by the read (an
        // unmounted disk): a miss or error fails over to the next tier rather
        // than aborting the get. A hit is returned directly and is NOT
        // promoted into the local cache — reading a film must not fill the
        // main disk (`external-disk-storage-tier` §2).
        let tiers = {
            let guard = self.read_tiers.read().expect("read_tiers lock poisoned");
            guard.clone()
        };
        for tier in &tiers {
            match tier.exists(hash).await {
                Ok(true) => match tier.get(hash).await {
                    Ok(content) => {
                        debug!(%hash, "Object found on external read tier");
                        steps.read_tiers = step.elapsed();
                        steps.answered_by = "read_tier";
                        return Ok(content);
                    }
                    Err(e) => {
                        debug!(%hash, error = %e, "External tier read failed; trying next tier");
                    }
                },
                Ok(false) => {}
                Err(e) => {
                    debug!(%hash, error = %e, "External tier exists-check failed; trying next tier");
                }
            }
        }

        steps.read_tiers = step.elapsed();
        let step = std::time::Instant::now();

        // Try peer fetch (Phase 1 of blob-sync-multiplexing). This sits
        // between local and remote in the resolution order: peers are the
        // canonical replication tier per `object-store-blob-sync` §1; a
        // remote object backend is a deployment posture, not a
        // requirement.
        let fetcher_opt = {
            let guard = self
                .peer_fetcher
                .read()
                .expect("peer_fetcher lock poisoned");
            guard.clone()
        };
        if let Some(fetcher) = fetcher_opt {
            debug!(%hash, "Object not found locally, attempting peer fetch");
            // Bound the peer fetch: a peer that is reachable but does not hold
            // the blob (or a wedged BlobFetch substream) must not hang the
            // whole `get` — an unbounded await here stalled DM reads for 20+
            // minutes while holding the caller's idempotency key (2026-07-04
            // DM-delivery forensics). On timeout we fall through to remote (or
            // the not-found bail) exactly as a peer-fetch *error* does; the
            // blob remains fetchable on a later call once it propagates.
            let timeout = *self
                .peer_fetch_timeout
                .read()
                .expect("peer_fetch_timeout lock poisoned");
            let fetch = match ask {
                PeerAsk::Forwardable => fetcher.fetch_from_peers(*hash),
                PeerAsk::LocalOnly => fetcher.fetch_from_peers_local_only(*hash),
            };
            match tokio::time::timeout(timeout, fetch).await {
                Ok(Ok(content)) => {
                    // Cache locally so subsequent reads hit the fast path.
                    if promote {
                        if let Err(e) = self.local.put(hash, &content).await {
                            warn!(%hash, error = %e, "Failed to cache peer-fetched object locally");
                        }
                    }
                    steps.peer = step.elapsed();
                    steps.answered_by = "peer";
                    return Ok(content);
                }
                Ok(Err(e)) => {
                    debug!(%hash, error = %e, "Peer fetch failed; falling through to remote");
                }
                Err(_) => {
                    warn!(%hash, timeout_ms = timeout.as_millis() as u64,
                          "Peer fetch timed out; falling through to remote");
                }
            }
        }

        steps.peer = step.elapsed();

        // Try remote
        #[cfg(feature = "s3")]
        if let Some(ref remote) = self.remote {
            steps.answered_by = "remote";
            if remote.exists(hash).await? {
                debug!(%hash, promote, "Object found in remote");
                let content = remote.get(hash).await?;
                if promote {
                    self.local.put(hash, &content).await?;
                }
                return Ok(content);
            }
        }
        steps.answered_by = "none";

        anyhow::bail!("Object {} not found in any backend", hash)
    }

    /// Store: hash content, store locally, return hash
    pub async fn put(&self, content: &[u8]) -> Result<ContentHash> {
        let hash = ContentHash::from_bytes(content);
        self.local.put(&hash, content).await?;
        debug!(%hash, size = content.len(), "Stored object locally");
        record_object_in_manifest(&hash);
        Ok(hash)
    }

    /// Install key custody, enabling the sealed path.
    ///
    /// The assembly does this — it is the layer that knows the profile
    /// identity and which classes the owner has enabled. The store learns
    /// nothing from the handle beyond "I can seal for these classes".
    pub fn set_sealer(&self, sealer: Arc<dyn Sealer>) {
        *self.sealer.write().expect("sealer lock poisoned") = Some(sealer);
    }

    /// Drop key custody. Sealed reads and writes fail from here on; already
    /// stored ciphertext is untouched and still replicates.
    pub fn clear_sealer(&self) {
        *self.sealer.write().expect("sealer lock poisoned") = None;
    }

    /// Whether a sealed path exists on this store.
    pub fn has_sealer(&self) -> bool {
        self.sealer.read().expect("sealer lock poisoned").is_some()
    }

    pub(crate) fn sealer(&self) -> Result<Arc<dyn Sealer>> {
        self.sealer
            .read()
            .expect("sealer lock poisoned")
            .clone()
            .ok_or_else(no_sealer_installed)
    }

    /// Seal `content` for `class_label` and store the ciphertext, returning
    /// the **ciphertext's** hash.
    ///
    /// That return value is the whole of `encrypt-at-rest` §2's identity
    /// clause in one line: what the caller records, what a peer fetches, what
    /// the durability controller re-hashes to prove a holding, are all the
    /// same digest over bytes none of them can read. A plaintext digest, if a
    /// subsystem needs one, is its own business above this boundary.
    ///
    /// Plaintext exists only as the argument. It is never written, never
    /// logged, and never named in an error.
    pub async fn put_sealed(&self, content: &[u8], class_label: &str) -> Result<ContentHash> {
        self.put_sealed_with(content, class_label, self.sealer()?.as_ref(), usize::MAX).await
    }

    /// Keep one admitted custody handle for a compound bounded write.
    pub(crate) async fn put_sealed_with(
        &self, content: &[u8], class_label: &str, custody: &dyn Sealer, max_bytes: usize,
    ) -> Result<ContentHash> {
        let sealed = custody.seal(class_label, content)?;
        anyhow::ensure!(sealed.len() <= max_bytes, "sealed object exceeds admitted byte bound");
        let hash = self.put(&sealed).await?;
        debug!(
            %hash,
            class = class_label,
            sealed_bytes = sealed.len(),
            "Stored sealed object locally"
        );
        Ok(hash)
    }

    /// Fetch a sealed object by its ciphertext hash and unseal it.
    ///
    /// The fetch walks the ordinary tiers — local, external disk, peer,
    /// remote — because a sealed blob is an ordinary blob to every one of
    /// them. Only the last step is different, and only this process can take
    /// it.
    pub async fn get_sealed(&self, hash: &ContentHash) -> Result<Vec<u8>> {
        let sealer = self.sealer()?;
        let sealed = self.get(hash).await?;
        sealer.open(&sealed)
    }

    /// Push a local object to the remote backend
    pub async fn push(&self, _hash: &ContentHash) -> Result<()> {
        #[cfg(feature = "s3")]
        if let Some(ref remote) = self.remote {
            if !remote.exists(_hash).await? {
                let content = self.local.get(_hash).await?;
                remote.put(_hash, &content).await?;
                debug!(%_hash, "Pushed object to remote");
            } else {
                debug!(%_hash, "Object already exists in remote");
            }
            return Ok(());
        }

        anyhow::bail!("No remote backend configured")
    }

    /// Push every object in the local cache to the remote, whether or not any
    /// manifest names it. Daemon-internal blobs are referenced by no manifest,
    /// so `push --recursive` can never reach them; this sweep does. Idempotent:
    /// objects the remote already holds are skipped. Errors only when no
    /// remote is configured or the local store cannot be listed; per-object
    /// failures, and a remote that cannot be listed, which fails each object,
    /// are collected in the report so one bad object does not stop the
    /// sweep. `progress` hears how far it has got once the remote is listed,
    /// then every `PUSH_PROGRESS_EVERY` objects or
    /// `PUSH_PROGRESS_INTERVAL`, whichever comes first.
    pub async fn push_all_local(
        &self, _progress: &mut (dyn FnMut(&PushProgress) + Send),
    ) -> Result<PushLocalReport> {
        #[cfg(feature = "s3")]
        if let Some(ref remote) = self.remote {
            return self.push_all_local_to(remote, _progress).await;
        }
        anyhow::bail!("No remote backend configured")
    }

    /// [`ObjectStore::push_all_local`] against an explicit destination, the
    /// seam the tests drive with a second local directory or an S3 stub as
    /// the "remote". The sweep lists the remote once, and uploads only the
    /// local objects that listing does not name, `PUSH_CONCURRENCY` at a
    /// time within `PUSH_IN_FLIGHT_MIB` of memory. Each object is re-hashed
    /// before upload: a local file whose bytes no longer match its name is
    /// reported, never pushed under that name.
    pub async fn push_all_local_to(
        &self, remote: &dyn Listable, progress: &mut (dyn FnMut(&PushProgress) + Send),
    ) -> Result<PushLocalReport> {
        use futures::StreamExt;
        let local = self.list_local_hashes().await?;
        let mut report = PushLocalReport::default();
        // Without the listing nothing is known to be there: every object
        // fails with its reason, as a failed per-object check would, and
        // the next sweep tries them all again.
        let held: std::collections::HashSet<[u8; 32]> = match remote.held_hashes().await {
            Ok(held) => held.iter().map(|hash| *hash.digest()).collect(),
            Err(e) => {
                let why = format!("{e:#}");
                report.failed = local
                    .into_iter()
                    .map(|hash| (hash, anyhow::anyhow!("listing the remote failed: {why}")))
                    .collect();
                return Ok(report);
            }
        };
        let mut missing = Vec::new();
        for hash in local.iter().cloned() {
            if held.contains(hash.digest()) {
                report.already_remote.push(hash);
            } else {
                missing.push(hash);
            }
        }
        let so_far = |report: &PushLocalReport| PushProgress {
            local: local.len(),
            listed_remote: held.len(),
            already_remote: report.already_remote.len(),
            pushed: report.pushed.len(),
            failed: report.failed.len(),
        };
        progress(&so_far(&report));

        let budget = tokio::sync::Semaphore::new(PUSH_IN_FLIGHT_MIB as usize);
        let mut uploads = futures::stream::iter(missing)
            .map(|hash| self.push_one_to(remote, &budget, hash))
            .buffer_unordered(PUSH_CONCURRENCY);
        let start = tokio::time::Instant::now() + PUSH_PROGRESS_INTERVAL;
        let mut ticker = tokio::time::interval_at(start, PUSH_PROGRESS_INTERVAL);
        let mut unreported = 0;
        loop {
            tokio::select! {
                settled = uploads.next() => {
                    match settled {
                        None => break,
                        Some((hash, Ok(()))) => report.pushed.push(hash),
                        Some((hash, Err(e))) => report.failed.push((hash, e)),
                    }
                    unreported += 1;
                    if unreported >= PUSH_PROGRESS_EVERY {
                        progress(&so_far(&report));
                        unreported = 0;
                    }
                }
                _ = ticker.tick() => progress(&so_far(&report)),
            }
        }
        Ok(report)
    }

    /// Upload one local object the remote lacks, holding its share of the
    /// sweep's memory budget while its bytes are in hand.
    async fn push_one_to(
        &self, remote: &dyn Listable, budget: &tokio::sync::Semaphore, hash: ContentHash,
    ) -> (ContentHash, Result<()>) {
        let result = async {
            let mib = self.local.len_hint(&hash).await.map_or(PUSH_IN_FLIGHT_MIB, |len| {
                u32::try_from(len.div_ceil(1 << 20)).unwrap_or(u32::MAX).clamp(1, PUSH_IN_FLIGHT_MIB)
            });
            let _in_hand = budget.acquire_many(mib).await.context("the push budget closed")?;
            let content = self.local.get(&hash).await?;
            let observed = ContentHash::from_bytes(&content);
            anyhow::ensure!(observed == hash, "local bytes hash to {observed}; not pushed");
            remote.put(&hash, &content).await
        }
        .await;
        (hash, result)
    }

    /// Prove a remote is configured, initialized and answering with this
    /// host's credentials. Fails with the reason otherwise: not configured,
    /// configured but not initialized (the init error), or unreachable.
    pub async fn probe_remote(&self) -> Result<()> {
        #[cfg(feature = "s3")]
        {
            if let Some(ref remote) = self.remote {
                return remote.probe().await;
            }
            if let Some(ref e) = self.remote_init_error {
                anyhow::bail!("Remote backend configured but unavailable: {e:#}");
            }
        }
        anyhow::bail!("No remote backend configured")
    }

    /// Check whether the remote holds an object. Errors when no remote is
    /// configured or the check itself fails (auth, network), so a miss is
    /// never confused with an outage.
    pub async fn exists_remote(&self, _hash: &ContentHash) -> Result<bool> {
        #[cfg(feature = "s3")]
        if let Some(ref remote) = self.remote {
            return remote.exists(_hash).await;
        }
        anyhow::bail!("No remote backend configured")
    }

    /// Check if an object exists locally
    pub async fn exists_local(&self, hash: &ContentHash) -> Result<bool> {
        self.local.exists(hash).await
    }

    /// The stored length the primary attests for `hash` without being read:
    /// a bucket's HEAD, which reports `None` for an object it lacks. A disk
    /// primary attests nothing and always answers `None`, so a caller that
    /// gets `None` reads the object to know.
    pub async fn attested_len(&self, hash: &ContentHash) -> Result<Option<u64>> {
        self.local.attested_len(hash).await
    }

    /// List content hashes currently materialized in the local cache.
    pub async fn list_local_hashes(&self) -> Result<Vec<ContentHash>> {
        self.local.list_hashes().await
    }

    /// Delete from local cache only
    pub async fn delete_local(&self, hash: &ContentHash) -> Result<()> {
        self.local.delete(hash).await
    }
}

/// Best-effort: record a freshly-stored object in the global URI manifest
/// (`provenance.md` §8 Phase 4 hook). Skips silently if no manifest is
/// installed in this process. Failures are logged at `warn!` so a manifest
/// outage cannot block the put.
#[cfg(feature = "x0k-integration")]
fn record_object_in_manifest(hash: &ContentHash) {
    let Some(manifest) = x0k_types::global_uri_manifest() else {
        return;
    };
    let uri = match format!("x0k:object/{}", hash.hex()).parse::<x0k_types::EntityUri>() {
        Ok(u) => u,
        Err(e) => {
            tracing::warn!(error = %e, "URI manifest: object URI parse failed; skipping record");
            return;
        }
    };
    let locator = x0k_types::RevisionLocator::ObjectStoreHash(hash.hex());
    if let Err(e) = manifest.record(&uri, locator, "x0k-object-store::put") {
        tracing::warn!(error = %e, %uri, "URI manifest: object put record failed");
    }
}

#[cfg(not(feature = "x0k-integration"))]
fn record_object_in_manifest(_hash: &ContentHash) {}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    #[tokio::test]
    async fn backup_store_refuses_missing_and_replaced_root() {
        let scratch = tempfile::tempdir().unwrap();
        let root = scratch.path().join("objects");
        assert!(ObjectStore::open_target(root.clone()).is_err());
        assert!(!root.exists());
        std::fs::create_dir(&root).unwrap();
        let store = ObjectStore::open_target(root.clone()).unwrap();
        let hash = store.put(b"verified target").await.unwrap();
        assert_eq!(store.get(&hash).await.unwrap(), b"verified target");
        std::fs::rename(&root, scratch.path().join("removed")).unwrap();
        std::fs::create_dir(&root).unwrap();
        assert!(store.put(b"replacement").await.is_err());
        assert!(store.get(&hash).await.is_err());
        assert_eq!(std::fs::read_dir(&root).unwrap().count(), 0);
    }

    use super::*;

    #[tokio::test]
    async fn test_store_put_get() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().to_path_buf());

        let content = b"test content for store";
        let hash = store.put(content).await.unwrap();

        let retrieved = store.get(&hash).await.unwrap();
        assert_eq!(retrieved, content);
    }

    #[tokio::test]
    async fn test_store_put_is_content_addressed() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().to_path_buf());

        let content = b"same content";
        let h1 = store.put(content).await.unwrap();
        let h2 = store.put(content).await.unwrap();
        assert_eq!(h1, h2);
    }

    #[tokio::test]
    async fn test_store_get_missing() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().to_path_buf());

        let hash = ContentHash::from_bytes(b"nonexistent");
        assert!(store.get(&hash).await.is_err());
    }

    #[tokio::test]
    async fn test_store_list_local_hashes() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().to_path_buf());

        let h1 = store.put(b"first listed blob").await.unwrap();
        let h2 = store.put(b"second listed blob").await.unwrap();

        let mut expected = vec![h1, h2];
        expected.sort();

        assert_eq!(store.list_local_hashes().await.unwrap(), expected);
    }

    #[tokio::test]
    async fn test_store_list_local_hashes_missing_root_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("missing-objects-root");
        let store = ObjectStore::with_local_path(root);

        assert!(store.list_local_hashes().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_store_push_no_remote() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().to_path_buf());

        let content = b"push test";
        let hash = store.put(content).await.unwrap();
        assert!(store.push(&hash).await.is_err()); // No remote configured
    }

    /// `push_all_local` reaches objects no manifest names. A second local
    /// directory stands in for the remote: the sweep uploads what is missing,
    /// skips what is there, and a rerun sends nothing.
    #[tokio::test]
    async fn push_all_local_sends_every_local_object_once() {
        let store_dir = tempfile::tempdir().unwrap();
        let remote_dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(store_dir.path().to_path_buf());
        let remote = LocalBackend::new(remote_dir.path().to_path_buf());

        let a = store.put(b"unreferenced daemon blob a").await.unwrap();
        let b = store.put(b"unreferenced daemon blob b").await.unwrap();
        let c = store.put(b"blob the remote already has").await.unwrap();
        remote
            .put(&c, b"blob the remote already has")
            .await
            .unwrap();

        let first = store.push_all_local_to(&remote, &mut |_| {}).await.unwrap();
        assert!(first.is_clean());
        let mut pushed = first.pushed.clone();
        pushed.sort();
        let mut expected = vec![a, b];
        expected.sort();
        assert_eq!(pushed, expected);
        assert_eq!(first.already_remote, vec![c]);
        assert_eq!(remote.get(&a).await.unwrap(), b"unreferenced daemon blob a");

        let second = store.push_all_local_to(&remote, &mut |_| {}).await.unwrap();
        assert!(second.pushed.is_empty());
        assert_eq!(second.already_remote.len(), 3);
    }

    /// A local object whose bytes no longer match its name is reported and
    /// never uploaded; the sweep still pushes the rest.
    #[tokio::test]
    async fn push_all_local_refuses_a_corrupt_local_object() {
        let store_dir = tempfile::tempdir().unwrap();
        let remote_dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(store_dir.path().to_path_buf());
        let remote = LocalBackend::new(remote_dir.path().to_path_buf());

        let good = store.put(b"a sound object").await.unwrap();
        let bad = store.put(b"an object about to rot").await.unwrap();
        let bad_path = store_dir.path().join(bad.prefix()).join(bad.hex());
        tokio::fs::write(&bad_path, b"rotted").await.unwrap();

        let report = store.push_all_local_to(&remote, &mut |_| {}).await.unwrap();
        assert_eq!(report.pushed, vec![good]);
        assert_eq!(report.failed.len(), 1);
        assert_eq!(report.failed[0].0, bad);
        assert!(!remote.exists(&bad).await.unwrap());
    }

    #[tokio::test]
    async fn push_all_local_without_remote_fails() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().to_path_buf());
        store.put(b"stranded").await.unwrap();
        let err = store.push_all_local(&mut |_| {}).await.unwrap_err();
        assert!(err.to_string().contains("No remote backend configured"));
    }

    /// External read tier resolves through `get`: a file present only on a
    /// mounted disk (reference-in-place) is fetchable by its hash, and the hit
    /// is NOT promoted into the local cache (§2 — reading a film must not fill
    /// the main disk).
    #[tokio::test]
    async fn external_read_tier_resolves_via_get_without_local_promotion() {
        use crate::backend::disk::DiskBackend;

        let store_dir = tempfile::tempdir().unwrap();
        let disk_dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(store_dir.path().to_path_buf());

        // A "film": an ordinary file on the external disk, not in local.
        let bytes = b"a film that lives only on the external disk";
        let film = disk_dir.path().join("Movie (2001)/movie.bin");
        tokio::fs::create_dir_all(film.parent().unwrap())
            .await
            .unwrap();
        tokio::fs::write(&film, bytes).await.unwrap();
        let hash = ContentHash::from_bytes(bytes);

        // Not local; not resolvable yet.
        assert!(!store.exists_local(&hash).await.unwrap());
        assert!(store.get(&hash).await.is_err());

        // Register the disk as a read tier; now get resolves it.
        store.register_read_tier(Arc::new(DiskBackend::new(Arc::new(crate::volume::ResolvedVolumeBinding::test_directory(disk_dir.path()).unwrap()))));
        assert_eq!(store.get(&hash).await.unwrap(), bytes);

        // Crucially: the hit was NOT promoted into the local cache.
        assert!(!store.exists_local(&hash).await.unwrap());
    }

    /// Default tier list preserves prior behavior: with no external tiers
    /// registered, a missing object still falls through to a not-found error.
    #[tokio::test]
    async fn default_tier_list_unchanged_behavior() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().to_path_buf());

        let content = b"round trip via local";
        let hash = store.put(content).await.unwrap();
        assert_eq!(store.get(&hash).await.unwrap(), content);

        let absent = ContentHash::from_bytes(b"absent everywhere");
        assert!(store.get(&absent).await.is_err());
    }

    /// Edge contract (`core-and-edges` §Decision):
    /// the store is constructible from an explicit temp-dir root alone —
    /// zero env vars set, zero config files read, no ambient discovery —
    /// and all bytes land under that root.
    #[tokio::test]
    async fn peer_fetch_that_hangs_times_out_and_bails_not_found() {
        use std::time::Instant;
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().join("objects"));
        let missing = ContentHash::from_bytes(b"never-stored");

        // A peer fetcher that hangs forever. Without the bound, `get` would
        // await it indefinitely (the DM-read hang). The test overrides the
        // production 20s bound via the shorter test hook so it stays fast.
        store.set_peer_fetch_timeout_for_test(std::time::Duration::from_millis(200));
        store.set_peer_fetcher(std::sync::Arc::new(FnPeerFetch(|_hash: ContentHash| {
            Box::pin(futures::future::pending::<Result<Vec<u8>>>())
                as futures::future::BoxFuture<'static, Result<Vec<u8>>>
        })));

        let started = Instant::now();
        let result = store.get(&missing).await;
        let elapsed = started.elapsed();
        assert!(
            result.is_err(),
            "hanging peer fetch must degrade to not-found"
        );
        assert!(
            elapsed < std::time::Duration::from_secs(5),
            "get must return promptly on peer-fetch timeout, took {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn constructs_hermetically_no_ambient_state() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("objects-root");
        let store = ObjectStore::open(root.clone(), ObjectStoreConfig::default());

        let content = b"hermetic construction";
        let hash = store.put(content).await.unwrap();
        assert_eq!(store.get(&hash).await.unwrap(), content);

        // Every byte the store wrote lives under the explicit root.
        let materialized = root.join(hash.prefix()).join(hash.hex());
        assert!(materialized.exists());
    }

    // ---- the sealed path (`encrypt-at-rest` §2) ----------------------------

    /// A stand-in for key custody, so these tests exercise the *store's*
    /// contract rather than a cipher: the store hands over plaintext and
    /// stores whatever comes back, and that is all it may know. The real
    /// handle lives beneath the floor (`x0k-crypto::class_key::ClassKeyring`)
    /// and is exercised there and in the archiver's round-trip.
    ///
    /// Deliberately **deterministic** — no nonce — because determinism is what
    /// makes "the hash is over the ciphertext" checkable as an equality below.
    /// The real sealer draws a fresh nonce per seal, so with it the same
    /// plaintext yields a different hash each time; that is a property of the
    /// custody handle, not of this boundary.
    struct XorSealer {
        key: u8,
        class: String,
    }

    impl XorSealer {
        fn new(key: u8, class: &str) -> Arc<Self> {
            Arc::new(Self {
                key,
                class: class.to_string(),
            })
        }
    }

    impl Sealer for XorSealer {
        fn seal(&self, class_label: &str, plaintext: &[u8]) -> Result<Vec<u8>> {
            if class_label != self.class {
                anyhow::bail!("class not enabled");
            }
            let mut out = vec![b'T', class_label.len() as u8];
            out.extend_from_slice(class_label.as_bytes());
            out.extend(plaintext.iter().map(|b| b ^ self.key));
            Ok(out)
        }

        fn open(&self, sealed: &[u8]) -> Result<Vec<u8>> {
            let label_len = *sealed.get(1).ok_or_else(|| anyhow::anyhow!("malformed"))? as usize;
            let body = 2 + label_len;
            if sealed[0] != b'T' || sealed.len() < body {
                anyhow::bail!("malformed");
            }
            if &sealed[2..body] != self.class.as_bytes() {
                anyhow::bail!("unsealing failed");
            }
            let opened: Vec<u8> = sealed[body..].iter().map(|b| b ^ self.key).collect();
            // A "wrong key" must be detectable, and a real AEAD detects it by
            // its tag. XOR has no tag, so this stand-in checks for the marker
            // the plaintexts in these tests carry.
            if !opened.starts_with(b"{") {
                anyhow::bail!("unsealing failed");
            }
            Ok(opened)
        }
    }

    const TRANSCRIPT_CLASS: &str = "session-transcript";

    #[tokio::test]
    async fn a_sealing_view_seals_into_the_shared_store_and_leaves_it_no_custody() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().to_path_buf());
        let view = store.sealing_view(XorSealer::new(0x5a, TRANSCRIPT_CLASS));

        let hash = view.put_sealed(b"{\"custody\":\"stays with the view\"}", TRANSCRIPT_CLASS).await.unwrap();

        assert!(!store.has_sealer());
        assert!(store.get_sealed(&hash).await.is_err());
        assert_eq!(store.get(&hash).await.unwrap(), view.get(&hash).await.unwrap());
        assert_eq!(view.get_sealed(&hash).await.unwrap(), b"{\"custody\":\"stays with the view\"}");
    }

    #[tokio::test]
    async fn sealed_put_stores_ciphertext_and_names_it_by_the_ciphertext_hash() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().to_path_buf());
        store.set_sealer(XorSealer::new(0x5a, TRANSCRIPT_CLASS));

        let plaintext = b"{\"pasted\":\"sk-do-not-replicate\"}";
        let hash = store.put_sealed(plaintext, TRANSCRIPT_CLASS).await.unwrap();

        // Identity is the ciphertext's digest, never the plaintext's (§2).
        assert_ne!(hash, ContentHash::from_bytes(plaintext));

        // What an ordinary reader — a peer, a repair pass, a backup — sees.
        let on_disk = store.get(&hash).await.unwrap();
        assert_eq!(hash, ContentHash::from_bytes(&on_disk));
        assert!(
            !on_disk.windows(19).any(|w| w == b"sk-do-not-replicate"),
            "plaintext reached the store"
        );

        // And the authorized read gets the plaintext back.
        assert_eq!(store.get_sealed(&hash).await.unwrap(), plaintext);
    }

    /// Given a sealer whose framing is deterministic, the same plaintext under
    /// the same class yields the same name — the store contributes nothing to
    /// the digest beyond hashing what it was handed.
    #[tokio::test]
    async fn the_hash_is_a_pure_function_of_the_sealed_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().to_path_buf());
        store.set_sealer(XorSealer::new(0x5a, TRANSCRIPT_CLASS));

        let plaintext = b"{\"n\":1}";
        let first = store.put_sealed(plaintext, TRANSCRIPT_CLASS).await.unwrap();
        let second = store.put_sealed(plaintext, TRANSCRIPT_CLASS).await.unwrap();

        assert_eq!(first, second);

        // Different class label ⇒ different sealed bytes ⇒ different name,
        // even for identical plaintext.
        store.set_sealer(XorSealer::new(0x5a, "journal"));
        let other = store.put_sealed(plaintext, "journal").await.unwrap();
        assert_ne!(first, other);
    }

    #[tokio::test]
    async fn a_class_the_sealer_does_not_hold_is_refused_not_written() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().to_path_buf());
        store.set_sealer(XorSealer::new(0x5a, TRANSCRIPT_CLASS));

        assert!(store.put_sealed(b"{\"n\":1}", "journal").await.is_err());
        assert!(store.list_local_hashes().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn without_custody_the_sealed_path_refuses_rather_than_writing_plaintext() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().to_path_buf());

        assert!(!store.has_sealer());
        let err = store
            .put_sealed(b"{\"n\":1}", TRANSCRIPT_CLASS)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no sealer installed"));

        // The decisive part: nothing was written. A store with no custody has
        // no sealed path, and must not silently fall back to `put`.
        assert!(store.list_local_hashes().await.unwrap().is_empty());

        assert!(store
            .get_sealed(&ContentHash::from_bytes(b"anything"))
            .await
            .is_err());
    }

    #[tokio::test]
    async fn a_holder_without_the_key_can_keep_the_bytes_but_not_read_them() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().to_path_buf());
        store.set_sealer(XorSealer::new(0x5a, TRANSCRIPT_CLASS));
        let hash = store
            .put_sealed(b"{\"pasted\":\"secret\"}", TRANSCRIPT_CLASS)
            .await
            .unwrap();

        // The same node, now holding a different owner's custody — the shape a
        // relay peer or a restored-from-backup device is in.
        store.set_sealer(XorSealer::new(0x11, TRANSCRIPT_CLASS));

        assert!(store.get_sealed(&hash).await.is_err());
        // Holding, verifying and repairing still work: a holding is a claim
        // about bytes, not about comprehension.
        assert_eq!(
            ContentHash::from_bytes(&store.get(&hash).await.unwrap()),
            hash
        );
    }

    #[tokio::test]
    async fn clearing_custody_leaves_the_ciphertext_intact() {
        let dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(dir.path().to_path_buf());
        store.set_sealer(XorSealer::new(0x5a, TRANSCRIPT_CLASS));
        let hash = store
            .put_sealed(b"{\"n\":1}", TRANSCRIPT_CLASS)
            .await
            .unwrap();

        store.clear_sealer();

        assert!(!store.has_sealer());
        assert!(store.get_sealed(&hash).await.is_err());
        assert!(store.exists_local(&hash).await.unwrap());
    }

    /// The push sweep against an S3-compatible stub on loopback, so the
    /// requests it sends are counted on the wire.
    #[cfg(feature = "s3")]
    mod push_sweep_over_s3 {
        use super::*;
        use crate::backend::s3_stub::{S3Stub, PREFIX};

        fn key(hash: &ContentHash) -> String {
            format!("{PREFIX}/{}/{}", hash.prefix(), hash.hex())
        }

        async fn local_objects(store: &ObjectStore, count: usize) -> Vec<ContentHash> {
            let mut hashes = Vec::new();
            for at in 0..count {
                hashes.push(store.put(format!("local object {at}").as_bytes()).await.unwrap());
            }
            hashes
        }

        fn sorted(mut hashes: Vec<ContentHash>) -> Vec<ContentHash> {
            hashes.sort();
            hashes
        }

        /// N local objects, M of them already in the bucket beside keys only
        /// the bucket holds: the sweep lists the bucket once per page, asks
        /// after no single object, and PUTs exactly the N-M it lacks.
        #[tokio::test]
        async fn sweep_lists_each_page_once_and_puts_only_the_missing() {
            let stub = S3Stub::start(3).await;
            let dir = tempfile::tempdir().unwrap();
            let store = ObjectStore::with_local_path(dir.path().to_path_buf());
            let local = local_objects(&store, 10).await;
            for hash in &local[..4] {
                stub.seed(&key(hash), b"held");
            }
            for at in 0..3 {
                stub.seed(&key(&ContentHash::from_bytes(format!("bucket only {at}").as_bytes())), b"other");
            }

            let report = store.push_all_local_to(&stub.backend(), &mut |_| {}).await.unwrap();

            assert!(report.is_clean());
            assert_eq!(sorted(report.already_remote.clone()), sorted(local[..4].to_vec()));
            assert_eq!(sorted(report.pushed.clone()), sorted(local[4..].to_vec()));
            let requests = stub.requests();
            assert_eq!(requests.lists, 3, "ceil(7 bucket keys / 3 per page) listings");
            assert_eq!(requests.heads, 0, "no per-object HEAD");
            assert_eq!(requests.puts, 6, "one PUT per missing object");
            for hash in &local {
                assert!(stub.holds(&key(hash)));
            }
        }

        /// A bucket holding more keys than one page: keys on every page,
        /// the last one included, count as already there.
        #[tokio::test]
        async fn sweep_follows_the_listing_across_pages() {
            let stub = S3Stub::start(2).await;
            let dir = tempfile::tempdir().unwrap();
            let store = ObjectStore::with_local_path(dir.path().to_path_buf());
            let local = local_objects(&store, 6).await;
            for hash in &local[..5] {
                stub.seed(&key(hash), b"held");
            }

            let report = store.push_all_local_to(&stub.backend(), &mut |_| {}).await.unwrap();

            assert_eq!(sorted(report.already_remote.clone()), sorted(local[..5].to_vec()));
            assert_eq!(report.pushed, vec![local[5]]);
            let requests = stub.requests();
            assert_eq!(requests.lists, 3, "ceil(5 bucket keys / 2 per page) listings");
            assert_eq!((requests.heads, requests.puts), (0, 1));
        }

        /// An empty bucket still takes one listing, then every object goes up.
        #[tokio::test]
        async fn sweep_over_an_empty_bucket_lists_once() {
            let stub = S3Stub::start(2).await;
            let dir = tempfile::tempdir().unwrap();
            let store = ObjectStore::with_local_path(dir.path().to_path_buf());
            let local = local_objects(&store, 3).await;

            let report = store.push_all_local_to(&stub.backend(), &mut |_| {}).await.unwrap();

            assert_eq!(sorted(report.pushed.clone()), sorted(local));
            assert_eq!(stub.requests().lists, 1);
            assert_eq!(stub.requests().heads, 0);
            assert_eq!(stub.key_count(), 3);
        }

        /// A PUT the bucket keeps refusing is retried per the backend's
        /// policy, then counted as failed; one refused once goes up on its
        /// retry; neither stops the rest.
        #[tokio::test]
        async fn a_refused_put_is_retried_then_counted_failed() {
            let stub = S3Stub::start(1000).await;
            let dir = tempfile::tempdir().unwrap();
            let store = ObjectStore::with_local_path(dir.path().to_path_buf());
            let local = local_objects(&store, 3).await;
            stub.fail_puts(&key(&local[0]), usize::MAX);
            stub.fail_puts(&key(&local[1]), 1);

            let report = store.push_all_local_to(&stub.backend(), &mut |_| {}).await.unwrap();

            assert_eq!(report.failed.len(), 1);
            assert_eq!(report.failed[0].0, local[0]);
            assert_eq!(sorted(report.pushed.clone()), sorted(local[1..].to_vec()));
            assert!(report.already_remote.is_empty());
            let requests = stub.requests();
            let attempts = crate::backend::s3::ATTEMPTS as usize;
            assert_eq!(requests.puts, attempts + 2 + 1, "every attempt, two, one");
            assert_eq!(requests.heads, 0);
            assert!(!stub.holds(&key(&local[0])));
        }

        /// The sweep says how far it has got before it ends: once the
        /// bucket is listed, before any upload, and its last word matches
        /// the report.
        #[tokio::test]
        async fn sweep_reports_progress_before_its_end() {
            let stub = S3Stub::start(1000).await;
            let dir = tempfile::tempdir().unwrap();
            let store = ObjectStore::with_local_path(dir.path().to_path_buf());
            let local = local_objects(&store, 5).await;
            stub.seed(&key(&local[0]), b"held");
            let mut heard = Vec::new();

            let report = store
                .push_all_local_to(&stub.backend(), &mut |so_far| heard.push((*so_far, stub.requests().puts)))
                .await
                .unwrap();

            let (first, puts_by_then) = heard[0];
            assert_eq!(puts_by_then, 0, "the first line comes before any upload");
            assert_eq!(
                first,
                PushProgress { local: 5, listed_remote: 1, already_remote: 1, pushed: 0, failed: 0 }
            );
            assert!(first.checked() < first.local);
            assert_eq!(report.pushed.len(), 4);
        }
    }

    /// Past [`PUSH_PROGRESS_EVERY`] settled objects the sweep reports again,
    /// mid-run.
    #[tokio::test]
    async fn sweep_reports_every_so_many_objects() {
        let store_dir = tempfile::tempdir().unwrap();
        let remote_dir = tempfile::tempdir().unwrap();
        let store = ObjectStore::with_local_path(store_dir.path().to_path_buf());
        let remote = LocalBackend::new(remote_dir.path().to_path_buf());
        for at in 0..=PUSH_PROGRESS_EVERY {
            store.put(format!("object {at}").as_bytes()).await.unwrap();
        }
        let mut heard = Vec::new();

        let report = store.push_all_local_to(&remote, &mut |so_far| heard.push(*so_far)).await.unwrap();

        assert_eq!(report.pushed.len(), PUSH_PROGRESS_EVERY + 1);
        let checked: Vec<usize> = heard.iter().map(PushProgress::checked).collect();
        assert_eq!(checked, vec![0, PUSH_PROGRESS_EVERY]);
    }
}
