# Bounded streams in the object store

```turtle folio:document
implementation:object-store\/sealed-stream a x0k:Implementation ;
    x0k:status "draft" ;
    x0k:summary "Bounded chunked byte streams over content-addressed objects with explicit plaintext or sealed custody." ;
    x0k:concerns "object-store", "confidentiality", "bounded-io" ;
    x0k:cites architecture:encrypt-at-rest ;
    folio:tangleCrate "crates/x0k-object-store" ;
    folio:tangleRoot "src/sealed_stream.rs" .
```

Alice's archive can exceed her laptop's free space. We represent its byte
stream as a tree of small content-addressed objects. Sealing is an explicit
custody choice; plaintext uses the same codec and durable storage. The root
and its byte count recover the stream on a fresh store. Sealed reads require installed
custody; plaintext reads require no key. Every object, including the indexes,
passes through the existing content-addressed store. Sealed writes also use
its `Sealer` handle. Disk and peer transfers see ordinary
objects and need no archive-specific protocol.

This module owns bounded resource access and verifies the ordered stream's
integrity. The producer owns archive metadata, snapshot consistency,
exclusions, and its own successful completion. EOF alone does not prove that
an archive subprocess succeeded. Returning a root proves local publication,
not replication of its transitive children or completion of a backup.

## Contract

A root uses the existing `ObjectEntry`: its hash names stored bytes and its
size counts decoded bytes. Capture metadata records whether these bytes are
plaintext or sealed; readers never retry with weaker custody after failure.
Valid stream data blocks contain at most one MiB. Indexes have at most 64 children, in numbered order, using the existing `Manifest` codec.
The stream framing distinguishes data from indexes. Both use the same
protection choice before any store write. Empty input has an empty data block in that chosen mode.

<a name="chunk-stream-module"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#stream-module` · assembles [write-stream](#chunk-write-stream) · [read-stream](#chunk-read-stream) · [index-children](#chunk-index-children) · [walk-levels](#chunk-walk-levels) · [stream-tests](#chunk-stream-tests)</sub>

```rust {#stream-module}
//! Bounded byte streams with explicit plaintext or sealed custody; ordinary CAS objects.
use anyhow::{ensure, Context, Result};
use futures::stream::{StreamExt, TryStreamExt};
use std::future::Future;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use crate::{ContentHash, Manifest, ObjectEntry, ObjectStore, Sealer};

const HEADER: &[u8] = b"0KST\x01";
const DATA: u8 = 0;
const INDEX: u8 = 1;
const CHUNK_BYTES: usize = 1024 * 1024;
const FANOUT: usize = 64;
const MAX_DEPTH: usize = 16;
/// Children of one index read at once by the ordered walk.
const READ_AHEAD: usize = 32;
/// An attested walk reads back one data block in this many in full.
pub const SAMPLE_EVERY: usize = 64;
/// Maximum addressed block accepted by the shared capture stream codec.
pub const MAX_WIRE_BYTES: usize = 2 * CHUNK_BYTES;

<<write-stream>>
<<read-stream>>
<<index-children>>
<<walk-levels>>
<<stream-tests>>
```

## Publication

We only return the root after source EOF and successful child writes. A failed
source leaves unreferenced ciphertext, with no successful root result. The
reader uses an async source so a pipe can apply backpressure without staging
the complete archive. These functions do not retry or select sources.

The accumulator holds at most one partial page per level. A full page becomes
one sealed index and carries into the next level. Finishing folds partial
pages from the bottom up, preserving the original order:

<a name="chunk-write-stream"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#write-stream` · assembles [consume-source](#chunk-consume-source) · [finish-indexes](#chunk-finish-indexes) · [store-index](#chunk-store-index) · [carry-entry](#chunk-carry-entry) · [puts](#chunk-puts)</sub>

```rust {#write-stream}
/// Seal a byte stream, returning its ciphertext root and plaintext byte count.
pub async fn put_sealed_stream<R: AsyncRead + Unpin>(
    store: &ObjectStore, input: &mut R, class: &str,
) -> Result<ObjectEntry> {
    // Refuse before reading the source when custody is absent.
    let custody = store.sealer()?;
    let mut puts = Puts::new(store, Some((custody.as_ref(), class)), None);
    write_stream(&mut puts, input).await
}

/// Seal a byte stream as [`put_sealed_stream`] does, reusing each sealed
/// block `memo` remembers for the same plaintext when the store still holds
/// it, and remembering each block it seals.
pub async fn put_sealed_stream_remembering<R: AsyncRead + Unpin>(
    store: &ObjectStore, input: &mut R, class: &str, memo: &dyn SealMemo,
) -> Result<ObjectEntry> {
    let custody = store.sealer()?;
    let mut puts = Puts::new(store, Some((custody.as_ref(), class)), Some(memo));
    write_stream(&mut puts, input).await
}

/// Store plaintext deliberately, sharing sealed-stream framing and bounds.
pub async fn put_plain_stream<R: AsyncRead + Unpin>(store: &ObjectStore, input: &mut R) -> Result<ObjectEntry> {
    write_stream(&mut Puts::new(store, None, None), input).await
}

async fn write_stream<R: AsyncRead + Unpin>(puts: &mut Puts<'_>, input: &mut R) -> Result<ObjectEntry> {
    let mut levels: Vec<Vec<ObjectEntry>> = vec![Vec::new()];
    let mut bytes = vec![0; HEADER.len() + 1 + CHUNK_BYTES];
    bytes[..HEADER.len()].copy_from_slice(HEADER);
    bytes[HEADER.len()] = DATA;
    <<consume-source>>
    <<finish-indexes>>
}

<<store-index>>
<<carry-entry>>
<<puts>>
```

A block's address is known before it is stored: plaintext is its own
address, and a sealed block is sealed in hand before its write begins. So the
writer goes on reading while up to `PUTS_IN_FLIGHT` writes run, and a stream
held in a bucket costs one round trip per block only in throughput, never in
order. What the writer holds is those blocks in memory, never a copy on disk.
A block the store already holds is not written again, so a rerun of a plaintext
stream writes only the blocks the last run did not.

A sealed block is sealed under a fresh nonce, so a rerun's sealed block differs
from the last run's for the same plaintext, and asking the store whether it
holds it never finds it. A `SealMemo` closes that gap: it records, for a class
and a plaintext block's address, the sealed address that block was stored
under; a rerun reuses that sealed block when the store still holds it, and
seals afresh only when it does not. An index of reused children has the same
plaintext as the last run's, so it is reused too. The memo is written only
after the store has taken the block, so it never names a block that was not
stored. It holds plaintext addresses, which name nothing an attacker reading
the same disk could not read from the source itself.

<a name="chunk-puts"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#puts`</sub>

```rust {#puts}
/// Writes a stream may have in flight at once.
const PUTS_IN_FLIGHT: usize = 16;
/// Attempts at one block's write before the stream fails.
const PUT_ATTEMPTS: u32 = 8;
/// The pause after a failed write's `attempt`: doubling from 2 s to at most
/// five minutes, about a quarter of an hour in all.
fn put_pause(attempt: u32) -> std::time::Duration {
    let unit = if cfg!(test) { std::time::Duration::from_millis(1) } else { std::time::Duration::from_secs(1) };
    (unit * (2u32 << attempt.min(8))).min(unit * 300)
}

/// What a sealed stream remembers of the blocks it has sealed: for a class
/// and a plaintext block's address, the sealed address it was stored under.
pub trait SealMemo: Send + Sync {
    /// The sealed address `plaintext` was stored under for `class`, if any.
    fn sealed(&self, class: &str, plaintext: &ContentHash) -> Option<ContentHash>;
    /// Record that `plaintext` was stored for `class` as `sealed`.
    fn remember(&self, class: &str, plaintext: &ContentHash, sealed: &ContentHash) -> Result<()>;
}

type Put<'a> = std::pin::Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

/// A stream's block writes: each addressed in hand, at most
/// `PUTS_IN_FLIGHT` running, and none for a block the store already holds.
struct Puts<'a> {
    store: &'a ObjectStore,
    protection: Option<(&'a dyn Sealer, &'a str)>,
    memo: Option<&'a dyn SealMemo>,
    running: futures::stream::FuturesUnordered<Put<'a>>,
}

impl<'a> Puts<'a> {
    fn new(store: &'a ObjectStore, protection: Option<(&'a dyn Sealer, &'a str)>, memo: Option<&'a dyn SealMemo>) -> Self {
        Self { store, protection, memo, running: futures::stream::FuturesUnordered::new() }
    }

    /// Address `bytes` in this stream's protection and start storing them,
    /// waiting first while `PUTS_IN_FLIGHT` writes are running.
    async fn block(&mut self, bytes: &[u8]) -> Result<ContentHash> {
        ensure!(bytes.len() <= MAX_WIRE_BYTES, "stream block exceeds wire bound");
        let (stored, remembered) = match self.protection {
            None => (bytes.to_vec(), None),
            Some((custody, class)) => {
                let plaintext = ContentHash::from_bytes(bytes);
                if let Some(sealed) = self.memo.and_then(|memo| memo.sealed(class, &plaintext)) {
                    if self.store.exists_local(&sealed).await? { return Ok(sealed); }
                }
                let sealed = custody.seal(class, bytes)?;
                ensure!(sealed.len() <= MAX_WIRE_BYTES, "sealed object exceeds admitted byte bound");
                (sealed, self.memo.map(|memo| (memo, class, plaintext)))
            }
        };
        let hash = ContentHash::from_bytes(&stored);
        while self.running.len() >= PUTS_IN_FLIGHT {
            self.running.next().await.expect("a running write")?;
        }
        let (store, address) = (self.store, hash);
        self.running.push(Box::pin(async move {
            let mut attempt = 1;
            loop {
                let stored_now = async {
                    if !store.exists_local(&address).await? { store.put(&stored).await?; }
                    anyhow::Ok(())
                }.await;
                match stored_now {
                    Ok(()) => break,
                    Err(failed) if attempt >= PUT_ATTEMPTS => {
                        return Err(failed).with_context(|| format!("storing stream block {address} after {attempt} attempts"));
                    }
                    Err(failed) => {
                        tracing::warn!(block = %address, attempt, error = %format!("{failed:#}"), "sealed_stream.put.retry");
                        tokio::time::sleep(put_pause(attempt)).await;
                        attempt += 1;
                    }
                }
            }
            if let Some((memo, class, plaintext)) = remembered { memo.remember(class, &plaintext, &address)?; }
            Ok(())
        }));
        Ok(hash)
    }

    /// Wait for every running write, failing with the first that failed.
    async fn settled(&mut self) -> Result<()> {
        while let Some(done) = self.running.next().await { done?; }
        Ok(())
    }
}
```

Short reads are normal on a pipe. We fill one bounded block, retrying
interrupted reads, and only seal that block when it is full or reaches EOF:

<a name="chunk-consume-source"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#consume-source`</sub>

```rust {#consume-source}
loop {
    let mut filled = HEADER.len() + 1;
    while filled < bytes.len() {
        match input.read(&mut bytes[filled..]).await {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => {
                // Blocks read before the failure are stored, not cut off mid-write.
                let _ = puts.settled().await;
                return Err(e).context("sealed stream source failed");
            }
        }
    }
    let size = (filled - HEADER.len() - 1) as u64;
    if size == 0 && !levels.iter().all(Vec::is_empty) { break; }
    let hash = puts.block(&bytes[..filled]).await?;
    carry_entry(puts, &mut levels, 0, ObjectEntry { hash: hash.to_string(), size }).await?;
    if filled < bytes.len() { break; }
}
```

A complete page already occupies the next level. A partial page is appended
after it. At the top, a single child is itself the root:

<a name="chunk-finish-indexes"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#finish-indexes`</sub>

```rust {#finish-indexes}
let mut level = 0;
loop {
    let entries = std::mem::take(&mut levels[level]);
    if level + 1 == levels.len() {
        let root = if entries.len() == 1 {
            entries.into_iter().next().expect("one root")
        } else {
            ensure!(level + 1 < MAX_DEPTH, "sealed stream depth exceeded");
            store_index(puts, entries).await?
        };
        puts.settled().await?;
        return Ok(root);
    }
    if !entries.is_empty() {
        let entry = store_index(puts, entries).await?;
        carry_entry(puts, &mut levels, level + 1, entry).await?;
    }
    level += 1;
}
```

The existing manifest supplies object references and byte counts. Its keys
are positions rather than filenames; sealed mode hides both these positions and their references. Plaintext
mode deliberately leaves them readable:

<a name="chunk-store-index"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#store-index`</sub>

```rust {#store-index}
async fn store_index(puts: &mut Puts<'_>, entries: Vec<ObjectEntry>) -> Result<ObjectEntry> {
    ensure!(!entries.is_empty() && entries.len() <= FANOUT, "invalid stream index fanout");
    let mut manifest = Manifest::default();
    let mut size = 0u64;
    for (i, entry) in entries.into_iter().enumerate() {
        size = size.checked_add(entry.size).context("stream byte count overflow")?;
        manifest.objects.insert(format!("{i:02}"), entry);
    }
    let mut bytes = HEADER.to_vec();
    bytes.push(INDEX);
    bytes.extend(manifest.to_toml_bytes()?);
    let hash = puts.block(&bytes).await?;
    Ok(ObjectEntry { hash: hash.to_string(), size })
}
```

Carrying limits retained metadata to 64 references at each of at most 16
levels. Exceeding the representation's depth fails rather than publishing a
root the reader cannot accept:

<a name="chunk-carry-entry"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#carry-entry`</sub>

```rust {#carry-entry}
async fn carry_entry(
    puts: &mut Puts<'_>, levels: &mut Vec<Vec<ObjectEntry>>,
    mut level: usize, mut entry: ObjectEntry,
) -> Result<()> {
    loop {
        ensure!(level < MAX_DEPTH, "sealed stream depth exceeded");
        if level == levels.len() { levels.push(Vec::new()); }
        levels[level].push(entry);
        if levels[level].len() < FANOUT { return Ok(()); }
        entry = store_index(puts, std::mem::take(&mut levels[level])).await?;
        level += 1;
    }
}
```

## Reading

The transfer path verifies stored-object hashes and never promotes fetched
objects into the receiver's local cache. Sealed custody authenticates each envelope; plaintext mode has hash integrity
without confidentiality.
Verification and object visitation use the same traversal as restoration,
so a capture can select its transitive object set without another index
parser or copying unrelated store contents. The visitor supplies replication
or holdings policy. A visitor failure fails the invocation.

The writer is caller-owned: an error may leave a verified prefix in it, so
publication of a restored file belongs to the caller.

The chosen custody is held for this invocation. Every fetched block is checked against its size bound
before decoding, and every subtree must produce the count its parent
committed. Traversal uses a bounded stack and emits one verified data
block at a time:

<a name="chunk-read-stream"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#read-stream` · assembles [open-block](#chunk-open-block) · [read-index](#chunk-read-index)</sub>

```rust {#read-stream}
/// Restore to a caller-owned writer without promoting objects into the cache.
/// Errors can leave a verified prefix; only a successful return is complete.
pub async fn get_sealed_stream<W: AsyncWrite + Unpin>(
    store: &ObjectStore, root: &ObjectEntry, output: &mut W,
) -> Result<u64> {
    let custody = store.sealer()?;
    walk_stream(store, root, output, |_| std::future::ready(Ok(())), Some(custody.as_ref())).await
}

/// Verify the complete stream and visit each authenticated object reference.
/// The callback supplies holdings/replication policy; this traversal owns no ledger.
pub async fn visit_sealed_stream<F, Fut>(store: &ObjectStore, root: &ObjectEntry, visit: F) -> Result<u64>
where F: FnMut(ContentHash) -> Fut, Fut: Future<Output = Result<()>> {
    let custody = store.sealer()?;
    walk_stream(store, root, &mut tokio::io::sink(), visit, Some(custody.as_ref())).await
}

/// Restore explicitly plaintext pages, verifying the same hashes and sizes.
pub async fn get_plain_stream<W: AsyncWrite + Unpin>(store: &ObjectStore, root: &ObjectEntry, output: &mut W) -> Result<u64> {
    walk_stream(store, root, output, |_| std::future::ready(Ok(())), None).await
}

/// Verify and visit an explicitly plaintext capture's transitive object set.
pub async fn visit_plain_stream<F, Fut>(store: &ObjectStore, root: &ObjectEntry, visit: F) -> Result<u64>
where F: FnMut(ContentHash) -> Fut, Fut: Future<Output = Result<()>> {
    walk_stream(store, root, &mut tokio::io::sink(), visit, None).await
}

async fn walk_stream<W, F, Fut>(
    store: &ObjectStore, root: &ObjectEntry, output: &mut W, mut visit: F, custody: Option<&dyn Sealer>,
) -> Result<u64>
where W: AsyncWrite + Unpin, F: FnMut(ContentHash) -> Fut, Fut: Future<Output = Result<()>> {
    let mut pending = vec![(root.clone(), 0usize)];
    let mut ahead: std::collections::HashMap<String, Vec<u8>> = std::collections::HashMap::new();
    let mut written = 0u64;
    while let Some((entry, depth)) = pending.pop() {
        <<open-block>>
        visit(hash).await?;
        match bytes[HEADER.len()] {
            DATA => {
                let data = &bytes[HEADER.len() + 1..];
                ensure!(data.len() <= CHUNK_BYTES && data.len() as u64 == entry.size,
                    "sealed stream data size mismatch");
                output.write_all(data).await.context("sealed stream writer failed")?;
                written = written.checked_add(entry.size).context("stream byte count overflow")?;
            }
            INDEX => {
                <<read-index>>
            }
            _ => anyhow::bail!("unknown sealed stream block kind"),
        }
    }
    ensure!(written == root.size, "sealed stream root size mismatch");
    output.flush().await.context("sealed stream writer flush failed")?;
    Ok(written)
}

```

Parsing the entry's hash before tier resolution keeps malformed index
references from reaching backend path construction. The stored-object hash is
verified by the shared transfer path before the chosen decoder opens it:

<a name="chunk-open-block"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#open-block`</sub>

```rust {#open-block}
ensure!(depth < MAX_DEPTH, "sealed stream depth exceeded");
let hash = entry.content_hash()?;
let sealed = match ahead.remove(&entry.hash) {
    Some(sealed) => sealed,
    None => store.get_for_transfer(&hash).await?,
};
ensure!(sealed.len() <= MAX_WIRE_BYTES, "sealed stream object exceeds wire bound");
let bytes = match custody { Some(custody) => custody.open(&sealed)?, None => sealed };
ensure!(bytes.len() > HEADER.len() && bytes.starts_with(HEADER), "invalid sealed stream header");
ensure!(bytes.len() <= CHUNK_BYTES + HEADER.len() + 1, "sealed stream block exceeds bound");
```

Indexes reject gaps, excess children, malformed references, and dishonest
byte counts before adding work to the traversal. Reversing the children on
push yields their original order on pop:

<a name="chunk-read-index"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#read-index` · assembles [read-ahead](#chunk-read-ahead)</sub>

```rust {#read-index}
let children = index_children(&bytes, &entry)?;
<<read-ahead>>
for child in children.into_iter().rev() { pending.push((child, depth + 1)); }
```

<a name="chunk-index-children"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#index-children`</sub>

```rust {#index-children}
fn index_children(bytes: &[u8], entry: &ObjectEntry) -> Result<Vec<ObjectEntry>> {
    let manifest = Manifest::from_toml_str(std::str::from_utf8(&bytes[HEADER.len() + 1..])?)?;
    ensure!(!manifest.objects.is_empty() && manifest.objects.len() <= FANOUT, "invalid stream index fanout");
    let mut size = 0u64;
    for (i, (key, child)) in manifest.objects.iter().enumerate() {
        ensure!(key == &format!("{i:02}"), "invalid stream index order");
        child.content_hash()?;
        ensure!(child.size > 0, "empty sealed stream index child");
        size = size.checked_add(child.size).context("stream byte count overflow")?;
    }
    ensure!(size == entry.size, "sealed stream index size mismatch");
    Ok(manifest.objects.into_values().collect())
}
```
Wherever a read is a round trip (a bucket, a peer), one block at a time
leaves the link idle, so an index's children are read together, at most
`READ_AHEAD` in flight, as soon as the index is open. They are held until the
ordered walk reaches them and are verified by the same transfer read; what is
held is bounded by one index's children per tree level.

The hashes are collected and each read is a boxed future. A stream over a
borrowing iterator, or a closure returning an `async` block that borrows the
store, gives the walk a future whose `Send` the compiler cannot prove for
every lifetime, and a caller that must be `Send` (an MCP tool handler in
x0kd) then fails to compile.

<a name="chunk-read-ahead"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#read-ahead`</sub>

```rust {#read-ahead}
fn read_ahead_child(store: &ObjectStore, hash: String) -> futures::future::BoxFuture<'_, Result<(String, Vec<u8>)>> {
    Box::pin(async move {
        let sealed = store.get_for_transfer(&ContentHash::parse(&hash)?).await?;
        Ok((hash, sealed))
    })
}
let hashes: Vec<String> = children.iter().map(|child| child.hash.clone()).collect();
let fetched: Vec<(String, Vec<u8>)> = futures::stream::iter(hashes)
    .map(|hash| read_ahead_child(store, hash))
    .buffered(READ_AHEAD)
    .try_collect().await?;
ahead.extend(fetched);
```

## Walking a level at a time

The ordered walk asks for one block at a time, which is right for writing a
stream out and slow wherever a read costs a round trip: a peer across an ocean,
an object-storage bucket. Checking or copying a stream needs no order, so this
walk reads a whole tree level at once, up to a concurrency bound, through a
caller-supplied read. The caller decides where each block comes from: a
receiver reads its local source and writes what the destination lacks, a
verifier reads the destination alone. Every block gets the ordered walk's
checks (its address, size bounds, index order, and the byte count its parent
committed), and the data bytes must add up to the root's size. The result
names every block, so a caller can count or retain the closure.

A store that can vouch for a block without returning it lets the walk skip
most of the reading. An object-storage bucket answers a HEAD with the length
it holds, and it accepted each block only against the Content-MD5 and signed
body SHA-256 of the bytes whose hash is the block's address. The attested walk
still reads every index block, so the tree's shape, order and byte counts are
checked as before, and it reads the first data block of the data level and one
in 64 after it. Any other data block passes when the store attests exactly the
length its entry implies: the data size plus what the first data block showed
a block of this stream occupies beyond its data. A block attested at any other
length, or not attested, is read and checked in full, and one the store lacks
fails the walk. The weaker claim is the one a bucket can make about itself:
every block the tree names is held, at its address, at the length the bytes
that hashed to that address had. An unsampled data block corrupted inside the
store after it was accepted passes; that is the store's durability to answer
for, and a full read (`walk_stream_levels`) still finds it.

<a name="chunk-walk-levels"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#walk-levels`</sub>

```rust {#walk-levels}
/// Every block of one stream, read and verified a level at a time.
#[derive(Debug, Default)]
pub struct StreamClosure {
    pub blocks: Vec<ContentHash>,
    pub data_bytes: u64,
}
/// Read and verify every block of a stream through `read`, a tree level at a
/// time with `concurrency` reads in flight. `read` returns stored bytes.
pub async fn walk_stream_levels<F, Fut>(
    root: &ObjectEntry, custody: Option<&dyn Sealer>, concurrency: usize, read: F,
) -> Result<StreamClosure>
where F: Fn(ContentHash) -> Fut, Fut: Future<Output = Result<Vec<u8>>> {
    walk_stream_attested(root, custody, concurrency, read, |_| std::future::ready(Ok(None))).await
}
/// A block's checked contents: a data block's byte count, or an index's children.
enum Opened { Data(u64), Index(Vec<ObjectEntry>) }
/// Read one block through `read` and check it against the entry naming it;
/// answers its stored length with what it holds.
async fn read_block<F, Fut>(entry: &ObjectEntry, custody: Option<&dyn Sealer>, read: &F) -> Result<(u64, Opened)>
where F: Fn(ContentHash) -> Fut, Fut: Future<Output = Result<Vec<u8>>> {
    let hash = entry.content_hash()?;
    let stored = read(hash).await?;
    ensure!(ContentHash::from_bytes(&stored) == hash, "stream block does not match its address");
    ensure!(stored.len() <= MAX_WIRE_BYTES, "sealed stream object exceeds wire bound");
    let stored_len = stored.len() as u64;
    let bytes = match custody { Some(custody) => custody.open(&stored)?, None => stored };
    ensure!(bytes.len() > HEADER.len() && bytes.starts_with(HEADER), "invalid sealed stream header");
    ensure!(bytes.len() <= CHUNK_BYTES + HEADER.len() + 1, "sealed stream block exceeds bound");
    Ok((stored_len, match bytes[HEADER.len()] {
        DATA => {
            let len = bytes.len() - HEADER.len() - 1;
            ensure!(len as u64 == entry.size, "sealed stream data size mismatch");
            Opened::Data(entry.size)
        }
        INDEX => Opened::Index(index_children(&bytes, entry)?),
        _ => anyhow::bail!("unknown sealed stream block kind"),
    }))
}
/// [`walk_stream_levels`] where the store can vouch for a data block without
/// returning it: `attest` answers the length the store holds at an address,
/// or `None` when it cannot say. Index blocks, the first data block of the
/// data level and one in [`SAMPLE_EVERY`] after it are read and checked in
/// full; another data block is accepted when its attested length is exactly
/// the length its entry implies, and read like the rest when it is not.
pub async fn walk_stream_attested<F, Fut, A, AFut>(
    root: &ObjectEntry, custody: Option<&dyn Sealer>, concurrency: usize, read: F, attest: A,
) -> Result<StreamClosure>
where F: Fn(ContentHash) -> Fut, Fut: Future<Output = Result<Vec<u8>>>,
      A: Fn(ContentHash) -> AFut, AFut: Future<Output = Result<Option<u64>>> {
    let (read, attest) = (&read, &attest);
    let mut level = vec![root.clone()];
    let mut closure = StreamClosure::default();
    for _ in 0..MAX_DEPTH {
        let mut entries = std::mem::take(&mut level).into_iter();
        let Some(first) = entries.next() else { break };
        let (first_len, first_opened) = read_block(&first, custody, read).await?;
        // The writer builds every entry of a level to one height, so a level
        // whose first block is data holds data only: what a data block of a
        // given size occupies in the store follows from the first one.
        let overhead = match &first_opened {
            Opened::Data(size) => Some(first_len.checked_sub(*size).context("stream block shorter than its data")?),
            Opened::Index(_) => None,
        };
        let rest: Vec<(ContentHash, Opened)> = futures::stream::iter(entries.enumerate())
            .map(|(position, entry)| async move {
                let position = position + 1;
                let hash = entry.content_hash()?;
                if let Some(overhead) = overhead.filter(|_| position % SAMPLE_EVERY != 0) {
                    if attest(hash).await? == entry.size.checked_add(overhead) {
                        return Ok((hash, Opened::Data(entry.size)));
                    }
                }
                anyhow::Ok((hash, read_block(&entry, custody, read).await?.1))
            })
            .buffer_unordered(concurrency.max(1))
            .try_collect().await?;
        let mut next = Vec::new();
        for (hash, opened) in std::iter::once((first.content_hash()?, first_opened)).chain(rest) {
            closure.blocks.push(hash);
            match opened {
                Opened::Index(children) => {
                    ensure!(overhead.is_none(), "stream tree level mixes data and index blocks");
                    next.extend(children);
                }
                Opened::Data(size) => closure.data_bytes = closure.data_bytes.checked_add(size)
                    .context("stream byte count overflow")?,
            }
        }
        level = next;
    }
    ensure!(level.is_empty(), "sealed stream depth exceeded");
    ensure!(closure.data_bytes == root.size, "sealed stream root size mismatch");
    Ok(closure)
}
```

<a name="chunk-stream-tests"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#stream-tests` · assembles [test-imports](#chunk-test-imports) · [test-custody](#chunk-test-custody) · [test-fixtures](#chunk-test-fixtures) · [test-pattern](#chunk-test-pattern) · [test-bounded](#chunk-test-bounded) · [test-sink](#chunk-test-sink) · [test-recovery](#chunk-test-recovery) · [test-boundaries](#chunk-test-boundaries) · [test-source-failure-fixture](#chunk-test-source-failure-fixture) · [test-source-failure](#chunk-test-source-failure) · [test-malformed](#chunk-test-malformed) · [test-writer](#chunk-test-writer) · [test-archive](#chunk-test-archive) · [test-depth](#chunk-test-depth) · [test-plaintext](#chunk-test-plaintext) · [test-prefetch](#chunk-test-prefetch) · [test-attested](#chunk-test-attested) · [test-rerun](#chunk-test-rerun)</sub>

```rust {#stream-tests}
#[cfg(test)]
pub(crate) mod tests {
    <<test-imports>>
    <<test-custody>>
    <<test-fixtures>>
    <<test-pattern>>
    <<test-bounded>>
    <<test-sink>>
    <<test-recovery>>
    <<test-boundaries>>
    <<test-source-failure-fixture>>
    <<test-source-failure>>
    <<test-malformed>>
    <<test-writer>>
    <<test-archive>>
    <<test-depth>>
    <<test-plaintext>>
    <<test-prefetch>>
    <<test-attested>>
    <<test-rerun>>
}
```

The test fixture installs no profile or ambient identity.

<a name="chunk-test-imports"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-imports`</sub>

```rust {#test-imports}
use super::*;
use std::{pin::Pin, sync::Arc, task::{Context as TaskContext, Poll}};
use tokio::io::ReadBuf;
use crate::{backend::{local::LocalBackend, Backend}};
```

The test-only adapter joins the production keyring to the existing custody trait. Production assemblies retain their own adapter.

<a name="chunk-test-custody"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-custody`</sub>

```rust {#test-custody}
struct Custody {
    key: [u8; 32],
    nonce: std::sync::atomic::AtomicU64,
}
impl Custody {
    fn keystream(&self, nonce: u64, class: &str, len: usize) -> Vec<u8> {
        let mut h = blake3::Hasher::new_keyed(&self.key);
        h.update(b"test-custody-stream:");
        h.update(&nonce.to_le_bytes());
        h.update(class.as_bytes());
        let mut out = vec![0u8; len];
        h.finalize_xof().fill(&mut out);
        out
    }
    fn mac(&self, nonce: u64, class: &str, ciphertext: &[u8]) -> [u8; 32] {
        let mut h = blake3::Hasher::new_keyed(&self.key);
        h.update(b"test-custody-mac:");
        h.update(&nonce.to_le_bytes());
        h.update(&(class.len() as u16).to_le_bytes());
        h.update(class.as_bytes());
        h.update(ciphertext);
        *h.finalize().as_bytes()
    }
}
impl Sealer for Custody {
    fn seal(&self, class: &str, bytes: &[u8]) -> Result<Vec<u8>> {
        let nonce = self.nonce.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let stream = self.keystream(nonce, class, bytes.len());
        let ciphertext: Vec<u8> = bytes.iter().zip(stream).map(|(b, k)| b ^ k).collect();
        let mac = self.mac(nonce, class, &ciphertext);
        let mut out = Vec::with_capacity(42 + class.len() + ciphertext.len());
        out.extend_from_slice(&mac);
        out.extend_from_slice(&nonce.to_le_bytes());
        out.extend_from_slice(&(class.len() as u16).to_le_bytes());
        out.extend_from_slice(class.as_bytes());
        out.extend_from_slice(&ciphertext);
        Ok(out)
    }
    fn open(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        ensure!(bytes.len() >= 42, "sealed frame too short");
        let mac: [u8; 32] = bytes[..32].try_into().unwrap();
        let nonce = u64::from_le_bytes(bytes[32..40].try_into().unwrap());
        let class_len = u16::from_le_bytes([bytes[40], bytes[41]]) as usize;
        ensure!(bytes.len() >= 42 + class_len, "truncated sealed class");
        let class = std::str::from_utf8(&bytes[42..42 + class_len])?;
        let ciphertext = &bytes[42 + class_len..];
        ensure!(self.mac(nonce, class, ciphertext) == mac, "sealed custody authentication failed");
        let stream = self.keystream(nonce, class, ciphertext.len());
        Ok(ciphertext.iter().zip(stream).map(|(b, k)| b ^ k).collect())
    }
}
```

Scratch stores derive the same class handle independently. No real seed is read.

<a name="chunk-test-fixtures"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-fixtures`</sub>

```rust {#test-fixtures}
pub(crate) fn custody(owner: &str) -> Arc<dyn Sealer> {
    let mut h = blake3::Hasher::new();
    h.update(&[17u8; 64]);
    h.update(owner.as_bytes());
    Arc::new(Custody {
        key: *h.finalize().as_bytes(),
        nonce: std::sync::atomic::AtomicU64::new(1),
    })
}
fn scratch() -> tempfile::TempDir {
    match std::env::var_os("X0K_BACKUP_TEST_ROOT") {
        Some(root) => tempfile::tempdir_in(root).unwrap(),
        None => tempfile::tempdir().unwrap(),
    }
}
fn store(path: &std::path::Path) -> ObjectStore {
    let store = ObjectStore::with_local_path(path.to_path_buf());
    store.set_sealer(custody("scratch-alice"));
    store
}
```

A short-read producer varies bytes across block boundaries, so reordered blocks fail the sink.

<a name="chunk-test-pattern"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-pattern`</sub>

```rust {#test-pattern}
struct Pattern { remaining: u64, position: u64 }
impl AsyncRead for Pattern {
    fn poll_read(mut self: Pin<&mut Self>, _: &mut TaskContext<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let n = buf.remaining().min(self.remaining as usize).min(8191);
        let bytes: Vec<_> = (0..n).map(|i| ((self.position + i as u64) / CHUNK_BYTES as u64 % 251) as u8).collect();
        buf.put_slice(&bytes);
        self.position += n as u64;
        self.remaining -= n as u64;
        Poll::Ready(Ok(()))
    }
}
```

An input spanning two index pages must produce only bounded objects.

<a name="chunk-test-bounded"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-bounded`</sub>

```rust {#test-bounded}
#[tokio::test]
async fn sealed_stream_is_bounded_across_index_pages() {
    let dir = scratch();
    let store = store(dir.path());
    let size = (FANOUT as u64 + 1) * CHUNK_BYTES as u64 + 13;
    let root = put_sealed_stream(&store, &mut Pattern { remaining: size, position: 0 }, "backup-test").await.unwrap();
    assert_eq!(root.size, size);
    let local = LocalBackend::new(dir.path().to_path_buf());
    let hashes = local.list_hashes().await.unwrap();
    assert!(hashes.len() > FANOUT);
    for hash in hashes {
        assert!(local.get(&hash).await.unwrap().len() <= MAX_WIRE_BYTES);
    }
}
```

The sink checks order while retaining only a byte count.

<a name="chunk-test-sink"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-sink`</sub>

```rust {#test-sink}
struct Verifier { written: u64 }
impl AsyncWrite for Verifier {
    fn poll_write(mut self: Pin<&mut Self>, _: &mut TaskContext<'_>, bytes: &[u8]) -> Poll<std::io::Result<usize>> {
        for (i, byte) in bytes.iter().enumerate() {
            assert_eq!(*byte, ((self.written + i as u64) / CHUNK_BYTES as u64 % 251) as u8);
        }
        self.written += bytes.len() as u64;
        Poll::Ready(Ok(bytes.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> { Poll::Ready(Ok(())) }
    fn poll_shutdown(self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> { Poll::Ready(Ok(())) }
}
```

The recovery case copies the exact referenced set, removes the source, and fetches through the existing peer callback.

<a name="chunk-test-recovery"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-recovery`</sub>

```rust {#test-recovery}
#[tokio::test]
async fn independent_restore_uses_recovered_custody_and_no_receiver_cache() {
    use crate::{FnPeerFetch, replicate_to_disk};
    let source_dir = scratch();
    let target_dir = scratch();
    let receiver_dir = scratch();
    let source = store(source_dir.path());
    let size = (FANOUT as u64 + 1) * CHUNK_BYTES as u64 + 13;
    let root = put_sealed_stream(&source, &mut Pattern { remaining: size, position: 0 }, "backup-test").await.unwrap();
    let unrelated = source.put_sealed(b"unrelated object", "backup-test").await.unwrap();
    let mut hashes = Vec::new();
    visit_sealed_stream(&source, &root, |hash| {
        hashes.push(hash);
        std::future::ready(Ok(()))
    }).await.unwrap();
    assert!(!hashes.contains(&unrelated));
    let report = replicate_to_disk(&source, target_dir.path().to_path_buf(), &hashes).await.unwrap();
    assert!(report.fully_verified());
    // Only this test owns this source. Make it unavailable before recovery.
    source_dir.close().unwrap();
    let root: ObjectEntry = toml::from_str(&toml::to_string(&root).unwrap()).unwrap();
    let receiver = store(receiver_dir.path());
    let disk = Arc::new(LocalBackend::open_target(target_dir.path().to_path_buf()).unwrap());
    receiver.set_peer_fetcher(Arc::new(FnPeerFetch(move |hash| -> futures::future::BoxFuture<'static, Result<Vec<u8>>> {
        let disk = disk.clone();
        Box::pin(async move { disk.get(&hash).await })
    })));
    let mut sink = Verifier { written: 0 };
    assert_eq!(get_sealed_stream(&receiver, &root, &mut sink).await.unwrap(), size);
    assert_eq!(sink.written, size);
    assert!(LocalBackend::new(receiver_dir.path().to_path_buf()).list_hashes().await.unwrap().is_empty());
    receiver.set_sealer(custody("different-owner"));
    let mut sink = Verifier { written: 0 };
    assert!(get_sealed_stream(&receiver, &root, &mut sink).await.is_err());
    assert_eq!(sink.written, 0);
}
```

Empty input and block boundaries preserve their precise byte count.

<a name="chunk-test-boundaries"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-boundaries`</sub>

```rust {#test-boundaries}
#[tokio::test]
async fn empty_and_boundary_streams_restore_exactly() {
    let dir = scratch();
    let store = store(dir.path());
    for size in [0, 1, CHUNK_BYTES as u64, CHUNK_BYTES as u64 + 1] {
        let root = put_sealed_stream(&store, &mut Pattern { remaining: size, position: 0 }, "backup-test").await.unwrap();
        assert_eq!(root.size, size);
        let mut sink = Verifier { written: 0 };
        assert_eq!(get_sealed_stream(&store, &root, &mut sink).await.unwrap(), size);
    }
}
```

A failed source produces one orphan data block and then refuses further reads.

<a name="chunk-test-source-failure-fixture"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-source-failure-fixture`</sub>

```rust {#test-source-failure-fixture}
struct FailedSource { remaining: usize }
impl AsyncRead for FailedSource {
    fn poll_read(mut self: Pin<&mut Self>, _: &mut TaskContext<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        if self.remaining == 0 { return Poll::Ready(Err(std::io::Error::other("source stopped"))); }
        let n = buf.remaining().min(self.remaining);
        buf.put_slice(&vec![0x5a; n]);
        self.remaining -= n;
        Poll::Ready(Ok(()))
    }
}
```

An orphan ciphertext object is not a successful capture root. Missing custody refuses before source consumption.

<a name="chunk-test-source-failure"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-source-failure`</sub>

```rust {#test-source-failure}
#[tokio::test]
async fn source_failure_and_absent_custody_publish_no_successful_root() {
    let dir = scratch();
    let store = store(dir.path());
    let err = put_sealed_stream(&store, &mut FailedSource { remaining: CHUNK_BYTES + 3 }, "backup-test").await.unwrap_err();
    assert!(format!("{err:#}").contains("source stopped"));
    let hashes = LocalBackend::new(dir.path().to_path_buf()).list_hashes().await.unwrap();
    assert_eq!(hashes.len(), 1);
    let bytes = store.get_sealed(&hashes[0]).await.unwrap();
    assert_eq!(bytes[HEADER.len()], DATA);
    store.clear_sealer();
    let mut source = Pattern { remaining: 123, position: 0 };
    assert!(put_sealed_stream(&store, &mut source, "backup-test").await.is_err());
    assert_eq!(source.position, 0);
}
```

Corruption, absent children, path-like hashes, missing positions, and false counts fail restoration.

<a name="chunk-test-malformed"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-malformed`</sub>

```rust {#test-malformed}
#[tokio::test]
async fn corrupt_missing_and_malformed_streams_fail_honestly() {
    let dir = scratch();
    let store = store(dir.path());
    let size = 2 * CHUNK_BYTES as u64 + 1;
    let root = put_sealed_stream(&store, &mut Pattern { remaining: size, position: 0 }, "backup-test").await.unwrap();
    let root_hash = root.content_hash().unwrap();
    let index = store.get_sealed(&root_hash).await.unwrap();
    let manifest = Manifest::from_toml_str(std::str::from_utf8(&index[HEADER.len() + 1..]).unwrap()).unwrap();
    let child = manifest.objects.values().last().unwrap();
    let child_path = dir.path().join(&child.hash[..2]).join(&child.hash);
    std::fs::write(&child_path, b"corrupted ciphertext").unwrap();
    assert!(get_sealed_stream(&store, &root, &mut tokio::io::sink()).await.is_err());
    std::fs::remove_file(&child_path).unwrap();
    assert!(get_sealed_stream(&store, &root, &mut tokio::io::sink()).await.is_err());
    let mut false_root = root.clone();
    false_root.size += 1;
    let err = get_sealed_stream(&store, &false_root, &mut tokio::io::sink()).await.unwrap_err();
    assert!(err.to_string().contains("index size mismatch"));
    for (key, hash, expected) in [
        ("01", "a".repeat(64), "index order"),
        ("00", "../secret".to_string(), "not a content hash"),
    ] {
        let mut malformed = Manifest::default();
        malformed.objects.insert(key.to_string(), ObjectEntry { hash, size: 1 });
        let mut bytes = HEADER.to_vec();
        bytes.push(INDEX);
        bytes.extend(malformed.to_toml_bytes().unwrap());
        let hash = store.put_sealed(&bytes, "backup-test").await.unwrap();
        let root = ObjectEntry { hash: hash.to_string(), size: 1 };
        let err = get_sealed_stream(&store, &root, &mut tokio::io::sink()).await.unwrap_err();
        assert!(err.to_string().contains(expected), "{err:#}");
    }
}
```

A disconnected writer cannot produce a successful restore result.

<a name="chunk-test-writer"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-writer`</sub>

```rust {#test-writer}
#[tokio::test]
async fn writer_failures_are_not_successful_restores() {
    let dir = scratch();
    let store = store(dir.path());
    let root = put_sealed_stream(&store, &mut &b"payload"[..], "backup-test").await.unwrap();
    let (mut writer, reader) = tokio::io::duplex(1);
    drop(reader);
    assert!(get_sealed_stream(&store, &root, &mut writer).await.is_err());
}
```

The archive fixture supplies metadata semantics through the standard producer and extractor, without another filesystem walker. It runs the `tar` found on `PATH`, which the dev shell provides on NixOS hosts that have no `/usr/bin`.

<a name="chunk-test-archive"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-archive`</sub>

```rust {#test-archive}
#[cfg(unix)]
#[tokio::test]
async fn archive_metadata_survives_source_loss_on_a_fresh_store() {
    use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
    use std::process::Stdio;
    use tokio::process::Command;
    let input = scratch();
    let objects = scratch();
    let output = scratch();
    let source = input.path().join("private-name");
    let payload = b"private payload never stored in plaintext\n".repeat(100_000);
    std::fs::write(&source, &payload).unwrap();
    std::fs::set_permissions(&source, std::fs::Permissions::from_mode(0o640)).unwrap();
    std::fs::hard_link(&source, input.path().join("hard-link")).unwrap();
    symlink("private-name", input.path().join("symbolic-link")).unwrap();
    std::fs::create_dir(input.path().join("empty-directory")).unwrap();
    std::fs::set_permissions(input.path().join("empty-directory"), std::fs::Permissions::from_mode(0o750)).unwrap();
    std::fs::write(input.path().join("empty-file"), []).unwrap();
    let mtime = std::fs::metadata(&source).unwrap().mtime();
    let store = store(objects.path());
    let mut producer = Command::new("tar").args(["-cf", "-", "-C"]).arg(input.path()).arg(".")
        .stdout(Stdio::piped()).stderr(Stdio::null()).spawn().unwrap();
    let captured = put_sealed_stream(&store, &mut producer.stdout.take().unwrap(), "backup-test").await;
    assert!(producer.wait().await.unwrap().success());
    let root = captured.unwrap();
    input.close().unwrap();
    let local = LocalBackend::new(objects.path().to_path_buf());
    for hash in local.list_hashes().await.unwrap() {
        let bytes = local.get(&hash).await.unwrap();
        assert!(!bytes.windows(b"private-name".len()).any(|w| w == b"private-name"));
        assert!(!bytes.windows(32).any(|w| w == &payload[..32]));
    }
    let recovered = super::tests::store(objects.path());
    let mut extractor = Command::new("tar").args(["-xf", "-", "-C"]).arg(output.path())
        .stdin(Stdio::piped()).stderr(Stdio::null()).spawn().unwrap();
    let mut pipe = extractor.stdin.take().unwrap();
    get_sealed_stream(&recovered, &root, &mut pipe).await.unwrap();
    pipe.shutdown().await.unwrap();
    drop(pipe);
    assert!(extractor.wait().await.unwrap().success());
    let file = output.path().join("private-name");
    assert_eq!(std::fs::read(&file).unwrap(), payload);
    assert_eq!(std::fs::metadata(&file).unwrap().mode() & 0o777, 0o640);
    assert_eq!(std::fs::metadata(&file).unwrap().mtime(), mtime);
    assert_eq!(std::fs::metadata(&file).unwrap().ino(), std::fs::metadata(output.path().join("hard-link")).unwrap().ino());
    assert_eq!(std::fs::read_link(output.path().join("symbolic-link")).unwrap(), std::path::PathBuf::from("private-name"));
    assert_eq!(std::fs::metadata(output.path().join("empty-directory")).unwrap().mode() & 0o777, 0o750);
    assert_eq!(std::fs::metadata(output.path().join("empty-file")).unwrap().len(), 0);
}
```

Authenticated but unsupported depth and oversized custody output are refused at their admission boundaries.

<a name="chunk-test-depth"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-depth`</sub>

```rust {#test-depth}
#[tokio::test]
async fn depth_and_envelope_bounds_refuse_unsupported_streams() {
    let dir = scratch();
    let store = store(dir.path());
    let mut root = put_sealed_stream(&store, &mut &b"leaf"[..], "backup-test").await.unwrap();
    let custody = store.sealer().unwrap();
    let mut puts = Puts::new(&store, Some((custody.as_ref(), "backup-test")), None);
    for _ in 0..MAX_DEPTH {
        root = store_index(&mut puts, vec![root]).await.unwrap();
    }
    puts.settled().await.unwrap();
    let err = get_sealed_stream(&store, &root, &mut tokio::io::sink()).await.unwrap_err();
    assert!(err.to_string().contains("depth exceeded"));
    struct Oversized;
    impl Sealer for Oversized {
        fn seal(&self, _: &str, _: &[u8]) -> Result<Vec<u8>> { Ok(vec![0; MAX_WIRE_BYTES + 1]) }
        fn open(&self, _: &[u8]) -> Result<Vec<u8>> { unreachable!() }
    }
    let empty_dir = scratch();
    let store = ObjectStore::with_local_path(empty_dir.path().to_path_buf());
    store.set_sealer(Arc::new(Oversized));
    let err = put_sealed_stream(&store, &mut &b"leaf"[..], "backup-test").await.unwrap_err();
    assert!(err.to_string().contains("admitted byte bound"));
    assert!(LocalBackend::new(empty_dir.path().to_path_buf()).list_hashes().await.unwrap().is_empty());
}
```

The source buffer and index stack are bounded independently of stream length.
Backend fetchers still return a complete `Vec`; a malformed oversized local
object or a backend without a response budget can allocate before the stream
rejects it. This codec does not change that backend contract.

The stream is a storage representation, not a second holdings ledger. A
replicator still needs the full referenced set, verified durable receipts,
and a publication boundary. Resuming a capture uses its existing ciphertext;
sealing identical plaintext again creates a different generation.

Plaintext is an explicit custody choice. Its pages still use the same bounded
codec and hash verification, and fresh restoration needs no keyring. A sealed
reader must refuse a plaintext capture rather than silently bypass custody.

<a name="chunk-test-plaintext"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-plaintext`</sub>

```rust {#test-plaintext}
#[tokio::test]
async fn plaintext_stream_reopens_without_keys_and_refuses_wrong_mode() {
    let dir = scratch();
    let store = ObjectStore::with_local_path(dir.path().to_path_buf());
    let size = (FANOUT as u64 + 1) * CHUNK_BYTES as u64 + 13;
    let root = put_plain_stream(&store, &mut Pattern { remaining: size, position: 0 }).await.unwrap();
    drop(store);
    let reopened = ObjectStore::with_local_path(dir.path().to_path_buf());
    let mut output = Verifier { written: 0 };
    assert_eq!(get_plain_stream(&reopened, &root, &mut output).await.unwrap(), size);
    let seen = Arc::new(std::sync::Mutex::new(std::collections::BTreeSet::new()));
    let captured = seen.clone();
    assert_eq!(visit_plain_stream(&reopened, &root, move |hash| {
        captured.lock().unwrap().insert(hash.hex()); std::future::ready(Ok(()))
    }).await.unwrap(), size);
    let backend = LocalBackend::new(dir.path().to_path_buf());
    let listed: std::collections::BTreeSet<_> = backend.list_hashes().await.unwrap().into_iter().map(|hash| hash.hex()).collect();
    assert_eq!(*seen.lock().unwrap(), listed);
    reopened.set_sealer(custody("scratch-alice"));
    assert!(get_sealed_stream(&reopened, &root, &mut tokio::io::sink()).await.is_err());
    let sealed = put_sealed_stream(&reopened, &mut &b"protected"[..], "backup-test").await.unwrap();
    assert!(get_plain_stream(&reopened, &sealed, &mut tokio::io::sink()).await.is_err());
    std::fs::write(dir.path().join(&root.hash[..2]).join(&root.hash), b"corrupt").unwrap();
    assert!(get_plain_stream(&reopened, &root, &mut tokio::io::sink()).await.is_err());
    std::fs::remove_file(dir.path().join(&root.hash[..2]).join(&root.hash)).unwrap();
    assert!(visit_plain_stream(&reopened, &root, |_| std::future::ready(Ok(()))).await.is_err());
}
```

An explicit plaintext path removes the key prerequisite without weakening any
sealed call. Both modes retain one bounded codec and one verification walk.

Prefetching through a counting fetch-through store asks for each block of a
two-level stream exactly once, and the walk afterwards finds them all local.

<a name="chunk-test-prefetch"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-prefetch`</sub>

```rust {#test-prefetch}
#[tokio::test]
async fn level_walk_reads_each_block_once_and_verifies_like_the_ordered_walk() {
    let source_dir = scratch();
    let source = ObjectStore::with_local_path(source_dir.path().to_path_buf());
    let size = (FANOUT as u64 + 1) * CHUNK_BYTES as u64 + 13;
    let root = put_plain_stream(&source, &mut Pattern { remaining: size, position: 0 }).await.unwrap();
    let blocks = LocalBackend::new(source_dir.path().to_path_buf()).list_hashes().await.unwrap().len();
    let asked = std::sync::atomic::AtomicUsize::new(0);
    let closure = walk_stream_levels(&root, None, 8, |hash| {
        asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let source = &source;
        async move { source.get(&hash).await }
    }).await.unwrap();
    assert_eq!((closure.blocks.len(), closure.data_bytes), (blocks, size));
    assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), blocks);
    let lie = ObjectEntry { hash: root.hash.clone(), size: size + 1 };
    assert!(walk_stream_levels(&lie, None, 8, |hash| { let source = &source; async move { source.get(&hash).await } })
        .await.is_err());
}
```

An attested walk of a sealed stream of 67 data blocks, the last one short,
reads its three index blocks and two of its data blocks, the first and the
sixty-fifth, and accepts the rest on the store's word. A block whose attested
length is off is read instead, and a lost block fails the walk though no
sample falls on it.

<a name="chunk-test-attested"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-attested`</sub>

```rust {#test-attested}
async fn attested_walk(store: &ObjectStore, root: &ObjectEntry, skew: u64) -> (Result<StreamClosure>, usize) {
    let custody = store.sealer().unwrap();
    let asked = std::sync::atomic::AtomicUsize::new(0);
    let walked = walk_stream_attested(root, Some(custody.as_ref()), 8,
        |hash| { asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst); async move { store.get_local(&hash).await } },
        |hash| async move {
            if !store.exists_local(&hash).await? { return Ok(None); }
            Ok(Some(store.get_local(&hash).await?.len() as u64 + skew))
        }).await;
    (walked, asked.load(std::sync::atomic::Ordering::SeqCst))
}
#[tokio::test]
async fn an_attested_walk_reads_the_indexes_and_a_sample_of_the_data() {
    let dir = scratch();
    let store = store(dir.path());
    let size = (FANOUT as u64 + 2) * CHUNK_BYTES as u64 + 13;
    let root = put_sealed_stream(&store, &mut Pattern { remaining: size, position: 0 }, "backup-test").await.unwrap();
    let blocks = store.list_local_hashes().await.unwrap().len();
    assert_eq!(blocks, FANOUT + 3 + 3);
    let (walked, asked) = attested_walk(&store, &root, 0).await;
    let walked = walked.unwrap();
    assert_eq!((walked.blocks.len(), walked.data_bytes), (blocks, size));
    assert_eq!(asked, 3 + 2, "only the indexes and the sampled data blocks are read");
    let (walked, asked) = attested_walk(&store, &root, 1).await;
    assert_eq!(walked.unwrap().data_bytes, size);
    assert_eq!(asked, blocks, "a block attested at the wrong length is read");

    let custody = store.sealer().unwrap();
    let open = |entry: ObjectEntry| { let (store, custody) = (&store, custody.clone()); async move {
        index_children(&custody.open(&store.get_local(&entry.content_hash().unwrap()).await.unwrap()).unwrap(), &entry).unwrap()
    } };
    let first_index = open(root.clone()).await.remove(0);
    let unsampled = open(first_index).await.remove(1);
    store.delete_local(&unsampled.content_hash().unwrap()).await.unwrap();
    assert!(attested_walk(&store, &root, 0).await.0.is_err(), "a lost data block fails the walk");
}
```

A rerun writes only what its store lacks. A plaintext stream's rerun writes no
block. A sealed stream's rerun seals under fresh nonces, so without a memo it
writes the whole stream again; with the memo of the first run it writes
nothing and answers the same root, and a block the memo names but the store
has lost is sealed afresh.

<a name="chunk-test-rerun"></a><sub>[`src/sealed_stream.rs`](../../crates/x0k-object-store/src/sealed_stream.rs) · `#test-rerun`</sub>

```rust {#test-rerun}
#[derive(Default)]
struct Memo(std::sync::Mutex<std::collections::BTreeMap<(String, String), ContentHash>>);
impl SealMemo for Memo {
    fn sealed(&self, class: &str, plaintext: &ContentHash) -> Option<ContentHash> {
        self.0.lock().unwrap().get(&(class.to_string(), plaintext.hex())).cloned()
    }
    fn remember(&self, class: &str, plaintext: &ContentHash, sealed: &ContentHash) -> Result<()> {
        self.0.lock().unwrap().insert((class.to_string(), plaintext.hex()), *sealed);
        Ok(())
    }
}

#[tokio::test]
async fn a_rerun_writes_only_the_blocks_its_store_lacks() {
    let size = 3 * CHUNK_BYTES as u64 + 13;
    let dir = scratch();
    let store = store(dir.path());
    async fn held(store: &ObjectStore) -> usize { store.list_local_hashes().await.unwrap().len() }

    let plain = put_plain_stream(&store, &mut Pattern { remaining: size, position: 0 }).await.unwrap();
    let after_plain = held(&store).await;
    assert_eq!(put_plain_stream(&store, &mut Pattern { remaining: size, position: 0 }).await.unwrap().hash, plain.hash);
    assert_eq!(held(&store).await, after_plain, "a plaintext rerun writes no block");

    let unremembered = put_sealed_stream(&store, &mut Pattern { remaining: size, position: 0 }, "backup-test").await.unwrap();
    let after_sealed = held(&store).await;
    put_sealed_stream(&store, &mut Pattern { remaining: size, position: 0 }, "backup-test").await.unwrap();
    assert_eq!(held(&store).await - after_sealed, after_sealed - after_plain,
        "without a memo a sealed rerun writes every block again");
    assert_ne!(unremembered.hash, plain.hash);

    let memo = Memo::default();
    let first = put_sealed_stream_remembering(&store, &mut Pattern { remaining: size, position: 0 }, "backup-test", &memo).await.unwrap();
    let after_first = held(&store).await;
    let again = put_sealed_stream_remembering(&store, &mut Pattern { remaining: size, position: 0 }, "backup-test", &memo).await.unwrap();
    assert_eq!((again.hash, again.size), (first.hash.clone(), first.size), "a remembered rerun answers the same root");
    assert_eq!(held(&store).await, after_first, "a remembered rerun writes no block");

    std::fs::remove_file(dir.path().join(&first.hash[..2]).join(&first.hash)).unwrap();
    let healed = put_sealed_stream_remembering(&store, &mut Pattern { remaining: size, position: 0 }, "backup-test", &memo).await.unwrap();
    let mut output = Verifier { written: 0 };
    assert_eq!(get_sealed_stream(&store, &healed, &mut output).await.unwrap(), size, "a lost block is sealed afresh");
}
```
