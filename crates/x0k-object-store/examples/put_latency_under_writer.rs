//! What a durable `ObjectStore::put` costs on a real disk while one other
//! writer fills that disk: the measure behind
//! `metric:object-store-put/p99-ms-under-writer`.
//!
//! ```text
//! cargo run -p x0k-object-store --example put_latency_under_writer -- \
//!     --dir <directory on a real disk> --log <run log>
//! ```
//!
//! The example makes a fresh store under `--dir`, which must not be a tmpfs
//! or ramfs, since a RAM filesystem makes an fsync free and so measures
//! nothing. It then runs two phases, each a wave of three puts every
//! `--every-ms` (500), each put a distinct object of about 150 bytes, as a
//! device revocation writes:
//!
//! - **idle**, `--idle-s` (10) seconds with nothing else writing;
//! - **writer**, `--writer-s` (45) seconds while one thread it starts writes
//!   1 MiB of incompressible bytes at a time, buffered and never synced, as
//!   a build does, at a fixed `--writer-mib-per-s` (64): chunk n is written
//!   no earlier than n / rate seconds after the writer starts, so the load a
//!   run puts on the disk is bounded and the same whatever else is running.
//!   It writes into one file it overwrites from the start once it reaches
//!   `--writer-cap-mib` (1024). The first `--settle-s` (3) seconds
//!   of the writer's run are not measured, so its dirty pages have built up.
//!
//! The writer stops before the example ends. The store and the writer's file
//! are removed whatever the outcome. Each put's latency, in microseconds, is
//! one line of the run log (`sample <phase> <wave> <put> <us>`), with the
//! writer's byte count and both phases' summaries. The last line on stdout is
//! the result, for the caller to record:
//!
//! ```text
//! result value_ms=<p99 of the writer phase's puts, whole ms rounded up> samples=<n>
//!        window_start_ms=<epoch ms> window_end_ms=<epoch ms> idle_p99_ms=<n> max_ms=<n>
//!        writer_mib_per_s=<the writer's set rate>
//! ```
//!
//! The p99 is the nearest-rank one: the smallest latency at or above 99% of
//! the phase's puts.

use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{bail, ensure, Context, Result};
use x0k_object_store::{ObjectStore, ObjectStoreConfig};

const TMPFS_MAGIC: i64 = 0x0102_1994;
const RAMFS_MAGIC: i64 = 0x8584_58f6;
const CHUNK: usize = 1 << 20;
const PUTS_PER_WAVE: usize = 3;

struct Args {
    dir: PathBuf,
    log: PathBuf,
    every: Duration,
    idle: Duration,
    settle: Duration,
    writer: Duration,
    writer_cap_mib: u64,
    writer_mib_per_s: u64,
}

fn parse() -> Result<Args> {
    let mut dir = None;
    let mut log = None;
    let (mut every_ms, mut idle_s, mut settle_s, mut writer_s, mut cap, mut rate) =
        (500u64, 10u64, 3u64, 45u64, 1024u64, 64u64);
    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let mut value = || args.next().with_context(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--dir" => dir = Some(PathBuf::from(value()?)),
            "--log" => log = Some(PathBuf::from(value()?)),
            "--every-ms" => every_ms = value()?.parse().context("--every-ms")?,
            "--idle-s" => idle_s = value()?.parse().context("--idle-s")?,
            "--settle-s" => settle_s = value()?.parse().context("--settle-s")?,
            "--writer-s" => writer_s = value()?.parse().context("--writer-s")?,
            "--writer-cap-mib" => cap = value()?.parse().context("--writer-cap-mib")?,
            "--writer-mib-per-s" => rate = value()?.parse().context("--writer-mib-per-s")?,
            other => bail!("unknown argument {other}"),
        }
    }
    ensure!(every_ms > 0 && writer_s > 0 && cap > 0 && rate > 0,
        "--every-ms, --writer-s, --writer-cap-mib and --writer-mib-per-s must be positive");
    Ok(Args {
        dir: dir.context("--dir <directory on a real disk> is required")?,
        log: log.context("--log <run log> is required")?,
        every: Duration::from_millis(every_ms),
        idle: Duration::from_secs(idle_s),
        settle: Duration::from_secs(settle_s),
        writer: Duration::from_secs(writer_s),
        writer_cap_mib: cap,
        writer_mib_per_s: rate,
    })
}

/// Removes the scratch store and the writer's file when the run ends,
/// however it ends.
struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn refuse_ram_filesystem(dir: &Path) -> Result<String> {
    let stat = rustix::fs::statfs(dir).with_context(|| format!("statfs {}", dir.display()))?;
    #[allow(clippy::unnecessary_cast)]
    let kind = stat.f_type as i64;
    ensure!(kind != TMPFS_MAGIC && kind != RAMFS_MAGIC,
        "{} is a RAM filesystem, where an fsync costs nothing; name a directory on a real disk", dir.display());
    Ok(format!("{kind:#x}"))
}

/// One thread writing `CHUNK`s into `path`, buffered, `mib_per_s` of them a
/// second, until `stop`.
fn start_writer(path: PathBuf, cap_mib: u64, mib_per_s: u64, stop: Arc<AtomicBool>, written: Arc<AtomicU64>)
    -> std::thread::JoinHandle<Result<()>> {
    std::thread::spawn(move || {
        // xorshift bytes, so a compressing filesystem writes them in full.
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let chunk: Vec<u8> = (0..CHUNK).map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        }).collect();
        let mut file = OpenOptions::new().create(true).write(true).truncate(true).open(&path)?;
        let mut at = 0u64;
        let began = Instant::now();
        let mut chunks = 0u64;
        while !stop.load(Ordering::Relaxed) {
            let due = began + Duration::from_micros(chunks * 1_000_000 / mib_per_s);
            if let Some(ahead) = due.checked_duration_since(Instant::now()) {
                // Short sleeps, so a stop is seen within 50 ms.
                std::thread::sleep(ahead.min(Duration::from_millis(50)));
                continue;
            }
            if at >= cap_mib {
                file.seek(SeekFrom::Start(0))?;
                at = 0;
            }
            file.write_all(&chunk)?;
            at += 1;
            chunks += 1;
            written.fetch_add(CHUNK as u64, Ordering::Relaxed);
        }
        Ok(())
    })
}

fn epoch_ms() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(0)
}

/// Nearest-rank percentile of `samples` (microseconds), in whole ms rounded up.
fn percentile_ms(samples: &[u64], pct: u64) -> u64 {
    if samples.is_empty() {
        return 0;
    }
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    let rank = (sorted.len() as u64 * pct).div_ceil(100).max(1) as usize;
    sorted[rank - 1].div_ceil(1000)
}

struct Phase {
    samples: Vec<u64>,
    start_ms: u128,
    end_ms: u128,
}

async fn phase(store: &ObjectStore, name: &str, length: Duration, every: Duration, serial: &mut u64, log: &mut File)
    -> Result<Phase> {
    let start_ms = epoch_ms();
    let end = Instant::now() + length;
    let mut samples = Vec::new();
    let mut wave = 0u64;
    while Instant::now() < end {
        let next = Instant::now() + every;
        for put in 0..PUTS_PER_WAVE {
            *serial += 1;
            // About the size of a device-revocation fact, distinct each time.
            let content = format!("{{\"path\":\"/identity/device/revoked/{serial:032x}\",\"by\":\"put_latency_under_writer\",\"wave\":{wave},\"put\":{put},\"pad\":\"{:020}\"}}", 0);
            let began = Instant::now();
            store.put(content.as_bytes()).await?;
            let us = began.elapsed().as_micros() as u64;
            samples.push(us);
            writeln!(log, "sample {name} {wave} {put} {us}")?;
        }
        wave += 1;
        tokio::time::sleep_until(next.into()).await;
    }
    Ok(Phase { samples, start_ms, end_ms: epoch_ms() })
}

async fn run(args: Args) -> Result<()> {
    std::fs::create_dir_all(&args.dir).with_context(|| format!("create {}", args.dir.display()))?;
    let fs_type = refuse_ram_filesystem(&args.dir)?;
    let scratch = Scratch(args.dir.join(format!("put-latency-{}", std::process::id())));
    std::fs::create_dir(&scratch.0).with_context(|| format!("create {}", scratch.0.display()))?;
    let store = ObjectStore::open(scratch.0.join("objects"), ObjectStoreConfig::default());
    if let Some(parent) = args.log.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let mut log = File::create(&args.log).with_context(|| format!("create {}", args.log.display()))?;
    writeln!(log, "dir {} statfs_type {fs_type} every_ms {} puts_per_wave {PUTS_PER_WAVE} idle_s {} settle_s {} writer_s {} writer_cap_mib {} writer_rate_mib_per_s {}",
        scratch.0.display(), args.every.as_millis(), args.idle.as_secs(), args.settle.as_secs(), args.writer.as_secs(), args.writer_cap_mib,
        args.writer_mib_per_s)?;
    let mut serial = 0u64;

    let idle = phase(&store, "idle", args.idle, args.every, &mut serial, &mut log).await?;

    let stop = Arc::new(AtomicBool::new(false));
    let written = Arc::new(AtomicU64::new(0));
    let writer = start_writer(scratch.0.join("writer.bin"), args.writer_cap_mib, args.writer_mib_per_s, stop.clone(), written.clone());
    tokio::time::sleep(args.settle).await;
    let measured = phase(&store, "writer", args.writer, args.every, &mut serial, &mut log).await;
    stop.store(true, Ordering::Relaxed);
    let joined = writer.join();
    let measured = measured?;
    match joined {
        Ok(result) => result.context("the competing writer failed")?,
        Err(_) => bail!("the competing writer panicked"),
    }
    let bytes = written.load(Ordering::Relaxed);
    let secs = (args.settle + args.writer).as_secs().max(1);

    let value = percentile_ms(&measured.samples, 99);
    let idle_p99 = percentile_ms(&idle.samples, 99);
    let max = measured.samples.iter().copied().max().unwrap_or(0).div_ceil(1000);
    writeln!(log, "writer_bytes {bytes} writer_achieved_mib_per_s {}", bytes / secs / CHUNK as u64)?;
    writeln!(log, "summary idle samples {} p50_ms {} p99_ms {idle_p99}", idle.samples.len(), percentile_ms(&idle.samples, 50))?;
    writeln!(log, "summary writer samples {} p50_ms {} p99_ms {value} max_ms {max}", measured.samples.len(), percentile_ms(&measured.samples, 50))?;
    println!("result value_ms={value} samples={} window_start_ms={} window_end_ms={} idle_p99_ms={idle_p99} max_ms={max} writer_mib_per_s={}",
        measured.samples.len(), measured.start_ms, measured.end_ms, args.writer_mib_per_s);
    drop(scratch);
    Ok(())
}

fn main() -> Result<()> {
    let args = parse()?;
    tokio::runtime::Builder::new_current_thread().enable_all().build()?.block_on(run(args))
}
