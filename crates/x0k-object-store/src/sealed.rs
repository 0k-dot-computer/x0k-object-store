//! The sealed write/read path — confidentiality enforced at the store
//! boundary.
//!
//! `corpora/x0k/decisions/architecture/substrate/encrypt-at-rest.md` §2 puts sealing here rather
//! than in the subsystems that own the data, and the argument is entirely
//! about which mistakes are possible. "Encrypt before you replicate" is a step
//! a future replication path can forget to call; there are already four such
//! paths through this store (eager push, blob fetch, external-disk backup,
//! controller repair) and there will be more. The store is the narrow waist
//! every byte passes through on its way to disk, and disk is upstream of all
//! of them. Seal here and no path downstream needs to know it happened.
//!
//! What that buys, concretely: [`ObjectStore::put_sealed`] returns the
//! **ciphertext's** [`ContentHash`](crate::ContentHash) (§2's identity clause), so the hash a peer
//! fetches, verifies against, advertises, and repairs against is a hash of
//! bytes nobody but the owner can read. Every content-addressed mechanism in
//! this crate keeps working unchanged, on bytes it cannot interpret.
//!
//! ## Custody
//!
//! §3 forbids the key from being a value this layer can hold, so the store
//! holds a [`Sealer`] — a handle whose only operations are seal and open. The
//! seed never appears in this crate, and neither does the key; a wrong answer
//! from the sealer is the only thing an unauthorized caller can obtain. The
//! implementation lives beneath the floor in `x0k-crypto`
//! (`class_key::ClassKeyring`), and the adapter that installs it is the
//! consumer's, so this crate depends on no cryptography at all.
//!
//! ## Where the policy surface will attach
//!
//! §1 declares confidentiality as a third statement on the storage policy
//! surface, per (owner × class), evaluated from node defaults plus profile
//! overrides — the same layering `storage-inventory` gives retention and
//! `durability-policy` gives placement. It is not built. What it will replace
//! is the `class_label` argument to [`ObjectStore::put_sealed`]: today a
//! caller names its class and thereby chooses to seal, which means "is this
//! class confidential?" is answered at each call site. With the surface in
//! place the caller still names its class, but the store asks the policy
//! whether that class is sealed for this owner and routes to `put` or
//! `put_sealed` itself — which is what makes the guarantee checkable from one
//! declaration rather than auditable only by reading every writer.
//!
//! [`ObjectStore::put_sealed`]: crate::ObjectStore::put_sealed

use anyhow::Result;

/// A handle to key custody. Seals plaintext for a class and opens what it
/// sealed; exposes nothing else, by design.
///
/// The class label rides the sealed blob, so [`Sealer::open`] takes no class
/// argument — it recovers one from the blob's authenticated header and selects
/// a key itself. That is the shape that lets a mixed store be read back
/// without the reader tracking which class each hash belonged to.
pub trait Sealer: Send + Sync + 'static {
    /// Seal `plaintext` for `class_label`. Errors if the class is not one this
    /// custody handle is enabled for.
    fn seal(&self, class_label: &str, plaintext: &[u8]) -> Result<Vec<u8>>;

    /// Open a sealed blob, or refuse. A refusal must not distinguish "wrong
    /// key" from "not yours" in anything the caller can read.
    fn open(&self, sealed: &[u8]) -> Result<Vec<u8>>;
}

/// The error a sealed operation gets when no custody handle is installed.
///
/// Distinct and loud on purpose: a store with no sealer must fail the write
/// rather than fall back to `put`, because a silent fallback is exactly the
/// "class marked confidential reaches disk unsealed" path §2 exists to make
/// impossible.
pub(crate) fn no_sealer_installed() -> anyhow::Error {
    anyhow::anyhow!(
        "no sealer installed on this object store; a sealed class cannot be written or read"
    )
}
