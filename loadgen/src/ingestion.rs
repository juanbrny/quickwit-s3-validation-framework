//! The ingestion generator, calibrated to the demand profile.
//!
//! The workers are the ones of the original workload: indexers that upload on
//! a commit interval, merges that read and write, and a garbage collector that
//! deletes in bulk. Their sizes and rates now come from the profile, not from
//! the compression model of the tier file:
//!
//! * Indexer writes are single PUTs of about 24 MB, below the multipart threshold.
//! * Merge reads are full-object GETs of about 75 MB.
//! * Merge writes are multipart PUTs of about 0.8 GB.
//! * Deletes are bulk `DeleteObjects` requests of a few keys each.
//!
//! The profile gives request statistics, not a conserved flow of bytes. Indexer
//! PUTs average 24 MB and merge PUTs 0.8 GB, so merges cannot read back what the
//! engine wrote and still average 75 MB per GET. Merge inputs therefore come
//! from a read pool of 75 MB objects, written once before the measured load.
//! The pool counts against the ingestion space.
//!
//! Every object the engine writes during the load is deleted `object_ttl_s`
//! after its upload, well inside the 5-minute limit. So the live bytes stay
//! within the ingestion space. The engine refuses a write that would break the
//! limit, and counts it, so a run never silently stores more than it may.
//!
//! Indexer writes can run at the profile peak ratio. Merges stay at their
//! average rate in the peak, as in production.

use crate::profile::Profile;
use crate::results::File;
use crate::workload::Engine;
use serde_json::json;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::time::Instant;

/// A bulk delete never holds more than this many keys: the S3 limit.
const MAX_KEYS_PER_DELETE: usize = 1000;
/// A delete batch waits this long beyond the object lifetime to fill up.
const BATCH_FILL_WAIT_S: f64 = 10.0;

pub struct Options {
    pub duration_s: f64,
    /// Run the indexer writes at the profile peak ratio.
    pub peak: bool,
    /// Override the size of the read pool, in objects. Tests use a small pool.
    pub pool_objects: Option<u64>,
    pub pool_concurrency: usize,
    /// Scale the writes, for a client that cannot send them all: at 100 TB/day
    /// they need 1,310 MB/s, and one client sends 1,060. 1.0 sends them all.
    pub write_scale: f64,
}

#[derive(Default)]
pub struct Stats {
    pub indexer_scheduled: AtomicU64,
    pub indexer_skipped_space: AtomicU64,
    pub merge_scheduled: AtomicU64,
    pub merge_started: AtomicU64,
    pub merge_skipped_backlog: AtomicU64,
    pub merge_skipped_space: AtomicU64,
    pub merges_in_flight: AtomicUsize,
    pub peak_merges_in_flight: AtomicUsize,
    pub live_bytes: AtomicU64,
    pub peak_live_bytes: AtomicU64,
    pub delete_requests: AtomicU64,
    pub deleted_objects: AtomicU64,
    pub delete_failures: AtomicU64,
    pub max_delete_age_ms: AtomicU64,
}

/// What the ingestion load holds in the store right now.
pub struct State {
    pub stats: Stats,
    /// Objects waiting for their deletion, oldest first.
    expiry: Mutex<VecDeque<(Instant, String, u64)>>,
    pub pool: Vec<String>,
    /// Bytes the live ingestion objects may use: the ingestion space minus the read pool.
    pub budget_bytes: u64,
}

impl State {
    pub fn new(profile: &Profile, pool: Vec<String>) -> Self {
        let pool_bytes = pool.len() as u64 * profile.ingestion.merge_get_bytes;
        State {
            stats: Stats::default(),
            expiry: Mutex::new(VecDeque::new()),
            pool,
            budget_bytes: profile.ingestion_space.max_bytes.saturating_sub(pool_bytes),
        }
    }

    /// Claim space for an object about to be written. False if it would not fit.
    fn reserve(&self, bytes: u64) -> bool {
        let now = self.stats.live_bytes.fetch_add(bytes, Ordering::SeqCst) + bytes;
        if now > self.budget_bytes {
            self.stats.live_bytes.fetch_sub(bytes, Ordering::SeqCst);
            return false;
        }
        self.stats.peak_live_bytes.fetch_max(now, Ordering::Relaxed);
        true
    }

    fn release(&self, bytes: u64) {
        self.stats.live_bytes.fetch_sub(bytes, Ordering::SeqCst);
    }

    fn expire_later(&self, key: String, bytes: u64) {
        self.expiry.lock().unwrap().push_back((Instant::now(), key, bytes));
    }
}

/// The number of indexers needed for a PUT rate: each writes once per commit interval.
pub fn indexer_count(rate: f64, commit_timeout_s: f64) -> usize {
    ((rate * commit_timeout_s).round() as usize).max(1)
}

pub fn pool_object_count(profile: &Profile, opts: &Options) -> u64 {
    opts.pool_objects.unwrap_or(profile.ingestion_space.read_pool_bytes / profile.ingestion.merge_get_bytes).max(1)
}

/// Write the merge read pool. Its rows go to `build.jsonl`. Returns the keys
/// of the objects that were written.
pub async fn build_pool(engine: &Arc<Engine>, profile: &Profile, prefix: &str, count: u64, concurrency: usize) -> (Vec<String>, u64) {
    let keys = Arc::new(Mutex::new(Vec::with_capacity(count as usize)));
    let failed = Arc::new(AtomicU64::new(0));
    let permits = Arc::new(Semaphore::new(concurrency.max(1)));
    for n in 0..count {
        let permit = tokio::select! {
            p = permits.clone().acquire_owned() => p.expect("the semaphore is never closed"),
            _ = engine.stop.cancelled() => break,
        };
        let (e, keys, failed) = (engine.clone(), keys.clone(), failed.clone());
        let key = format!("{prefix}/ingest/pool/read-{n:05}.split");
        let size = profile.ingestion.merge_get_bytes;
        engine.tasks.spawn_on(
            async move {
                let _permit = permit;
                let (data, md5) = e.payload(size).await;
                let outcome = e.store.put_split(&key, data, md5).await;
                e.record(File::Build, "pool", &outcome);
                if outcome.ok { keys.lock().unwrap().push(key) } else { failed.fetch_add(1, Ordering::Relaxed); }
            },
            &engine.ingest_pool,
        );
    }
    let _ = permits.acquire_many(concurrency.max(1) as u32).await;
    let mut keys = keys.lock().unwrap().clone();
    keys.sort();
    (keys, failed.load(Ordering::Relaxed))
}

/// Start the indexers, the merge scheduler and the garbage collector.
pub fn start(engine: &Arc<Engine>, profile: &Arc<Profile>, state: &Arc<State>, prefix: &str, opts: &Options) {
    let demand = &profile.ingestion;
    let indexer_rate = demand.indexer_put_rate * opts.write_scale * if opts.peak { demand.peak_ratio } else { 1.0 };
    let indexers = indexer_count(indexer_rate, profile.ingestion_space.commit_timeout_s);
    for node in 0..indexers {
        let offset = profile.ingestion_space.commit_timeout_s * node as f64 / indexers as f64;
        let (e, p, s, prefix) = (engine.clone(), profile.clone(), state.clone(), prefix.to_string());
        engine.tasks.spawn_on(
            async move {
                let stop = e.stop.clone();
                tokio::select! { _ = stop.cancelled() => {} _ = indexer(e, p, s, prefix, node, offset) => {} }
            },
            &engine.ingest_pool,
        );
    }
    let (e, p, s, prefix_owned, scale) = (engine.clone(), profile.clone(), state.clone(), prefix.to_string(), opts.write_scale);
    engine.tasks.spawn_on(
        async move {
            let stop = e.stop.clone();
            tokio::select! { _ = stop.cancelled() => {} _ = merge_schedule(e, p, s, prefix_owned, scale) => {} }
        },
        &engine.ingest_pool,
    );
    let (e, p, s) = (engine.clone(), profile.clone(), state.clone());
    engine.tasks.spawn_on(
        async move {
            let stop = e.stop.clone();
            tokio::select! { _ = stop.cancelled() => {} _ = collector(e, p, s) => {} }
        },
        &engine.ingest_pool,
    );
}

async fn indexer(engine: Arc<Engine>, profile: Arc<Profile>, state: Arc<State>, prefix: String, node: usize, offset_s: f64) {
    let worker = format!("indexer-{node}");
    let interval = Duration::from_secs_f64(profile.ingestion_space.commit_timeout_s);
    let size = profile.ingestion.indexer_put_bytes;
    let mut next = Instant::now() + Duration::from_secs_f64(offset_s);
    let mut seq = 0u64;
    loop {
        tokio::time::sleep_until(next).await;
        next += interval;
        seq += 1;
        state.stats.indexer_scheduled.fetch_add(1, Ordering::Relaxed);
        if state.reserve(size) {
            let key = format!("{prefix}/ingest/node{node}/immature-{seq}-{}.split", engine.next_seq());
            let (data, md5) = engine.payload(size).await;
            let outcome = engine.store.put_split(&key, data, md5).await;
            engine.record(File::IngestMerge, &worker, &outcome);
            if outcome.ok { state.expire_later(key, size) } else { state.release(size) }
        } else {
            state.stats.indexer_skipped_space.fetch_add(1, Ordering::Relaxed);
        }
        // An upload slower than the commit interval delays the next one, as in BYOC.
        let now = Instant::now();
        if next < now {
            next = now;
        }
    }
}

/// Start merges on a fixed schedule, whether or not earlier merges have
/// finished. A merge reads `merge_get_rate / merge_put_rate` objects on
/// average, and writes one.
async fn merge_schedule(engine: Arc<Engine>, profile: Arc<Profile>, state: Arc<State>, prefix: String, write_scale: f64) {
    let demand = &profile.ingestion;
    // The merge reads stay at their rate: they use the other direction of the link.
    let put_rate = demand.merge_put_rate * write_scale;
    let interval = 1.0 / put_rate;
    let reads_per_merge = demand.merge_get_rate / put_rate;
    // A backlog of one minute of merges means the storage cannot keep up.
    let backlog_cap = ((put_rate * 60.0) as usize).max(50);
    let started = Instant::now();
    let mut carry = 0.0;
    let mut n = 0u64;
    loop {
        tokio::time::sleep_until(started + Duration::from_secs_f64(n as f64 * interval)).await;
        n += 1;
        state.stats.merge_scheduled.fetch_add(1, Ordering::Relaxed);
        carry += reads_per_merge;
        let reads = carry.floor() as usize;
        carry -= reads as f64;
        if state.stats.merges_in_flight.load(Ordering::Relaxed) >= backlog_cap {
            state.stats.merge_skipped_backlog.fetch_add(1, Ordering::Relaxed);
            continue;
        }
        state.stats.merge_started.fetch_add(1, Ordering::Relaxed);
        let now = state.stats.merges_in_flight.fetch_add(1, Ordering::Relaxed) + 1;
        state.stats.peak_merges_in_flight.fetch_max(now, Ordering::Relaxed);
        let (e, p, s, prefix) = (engine.clone(), profile.clone(), state.clone(), prefix.clone());
        engine.tasks.spawn_on(
            async move {
                let stop = e.stop.clone();
                tokio::select! { _ = stop.cancelled() => {} _ = merge(e, p, s.clone(), prefix, reads) => {} }
                s.stats.merges_in_flight.fetch_sub(1, Ordering::Relaxed);
            },
            &engine.ingest_pool,
        );
    }
}

async fn merge(engine: Arc<Engine>, profile: Arc<Profile>, state: Arc<State>, prefix: String, reads: usize) {
    for _ in 0..reads {
        let key = &state.pool[rand::random_range(0..state.pool.len())];
        let outcome = engine.store.get_full(key).await;
        engine.record(File::IngestMerge, "merger", &outcome);
    }
    let size = profile.ingestion.merge_put_bytes;
    if !state.reserve(size) {
        state.stats.merge_skipped_space.fetch_add(1, Ordering::Relaxed);
        return;
    }
    let key = format!("{prefix}/ingest/merged-{}.split", engine.next_seq());
    let (data, md5) = engine.payload(size).await;
    let outcome = engine.store.put_split(&key, data, md5).await;
    engine.record(File::IngestMerge, "merger", &outcome);
    if outcome.ok { state.expire_later(key, size) } else { state.release(size) }
}

/// The garbage collector: delete each object `object_ttl_s` after its upload,
/// in bulk requests. A batch waits a few seconds to fill. It never waits long
/// enough to break the 5-minute limit.
async fn collector(engine: Arc<Engine>, profile: Arc<Profile>, state: Arc<State>) {
    let ttl = Duration::from_secs_f64(profile.ingestion_space.object_ttl_s);
    let fill = Duration::from_secs_f64(BATCH_FILL_WAIT_S);
    let batch = profile.ingestion_space.delete_batch.min(MAX_KEYS_PER_DELETE);
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    loop {
        tick.tick().await;
        loop {
            let due: Vec<(String, u64, Duration)> = {
                let mut queue = state.expiry.lock().unwrap();
                let ready = queue.iter().take_while(|(at, _, _)| at.elapsed() >= ttl).count();
                let oldest = queue.front().map(|(at, _, _)| at.elapsed()).unwrap_or_default();
                // Wait for a full batch, unless the oldest object has waited long enough.
                if ready == 0 || (ready < batch && oldest < ttl + fill) {
                    break;
                }
                queue.drain(..ready.min(batch)).map(|(at, key, bytes)| (key, bytes, at.elapsed())).collect()
            };
            let age = due.iter().map(|d| d.2).max().unwrap_or_default();
            state.stats.max_delete_age_ms.fetch_max(age.as_millis() as u64, Ordering::Relaxed);
            let (e, s) = (engine.clone(), state.clone());
            engine.tasks.spawn_on(
                async move {
                    let keys: Vec<String> = due.iter().map(|d| d.0.clone()).collect();
                    let outcome = e.store.delete_batch(&keys).await;
                    e.record(File::IngestMerge, "gc", &outcome);
                    s.stats.delete_requests.fetch_add(1, Ordering::Relaxed);
                    if outcome.ok {
                        s.stats.deleted_objects.fetch_add(keys.len() as u64, Ordering::Relaxed);
                        due.iter().for_each(|d| s.release(d.1));
                    } else {
                        s.stats.delete_failures.fetch_add(1, Ordering::Relaxed);
                    }
                },
                &engine.ingest_pool,
            );
        }
    }
}

/// Delete everything the ingestion load still holds, and the read pool. The
/// rows go to `build.jsonl`: teardown is not part of the measured load.
pub async fn teardown(engine: &Arc<Engine>, state: &State) -> u64 {
    let mut keys: Vec<String> = state.expiry.lock().unwrap().drain(..).map(|(_, key, _)| key).collect();
    keys.extend(state.pool.iter().cloned());
    let mut deleted = 0u64;
    for chunk in keys.chunks(MAX_KEYS_PER_DELETE) {
        let outcome = engine.store.delete_batch(chunk).await;
        engine.record(File::Build, "teardown", &outcome);
        if outcome.ok {
            deleted += chunk.len() as u64;
        }
    }
    deleted
}

pub fn summary(profile: &Profile, state: &State, opts: &Options, teardown_deleted: u64) -> serde_json::Value {
    let s = &state.stats;
    let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
    let d = &profile.ingestion;
    json!({
        "peak": opts.peak,
        "indexers": indexer_count(d.indexer_put_rate * opts.write_scale * if opts.peak { d.peak_ratio } else { 1.0 }, profile.ingestion_space.commit_timeout_s),
        "write_scale": opts.write_scale,
        "pool_objects": state.pool.len(),
        "pool_bytes": state.pool.len() as u64 * d.merge_get_bytes,
        "space_budget_bytes": state.budget_bytes,
        "peak_live_bytes": load(&s.peak_live_bytes),
        "indexer_puts_scheduled": load(&s.indexer_scheduled),
        "indexer_puts_skipped_for_space": load(&s.indexer_skipped_space),
        "merges_scheduled": load(&s.merge_scheduled),
        "merges_started": load(&s.merge_started),
        "merges_skipped_backlog": load(&s.merge_skipped_backlog),
        "merges_skipped_for_space": load(&s.merge_skipped_space),
        "peak_merges_in_flight": s.peak_merges_in_flight.load(Ordering::Relaxed),
        "delete_requests": load(&s.delete_requests),
        "deleted_objects": load(&s.deleted_objects),
        "delete_failures": load(&s.delete_failures),
        "max_delete_age_s": load(&s.max_delete_age_ms) as f64 / 1000.0,
        "teardown_deleted": teardown_deleted,
        "target": {
            "indexer_put_rate": d.indexer_put_rate * opts.write_scale * if opts.peak { d.peak_ratio } else { 1.0 },
            "merge_get_rate": d.merge_get_rate,
            "merge_put_rate": d.merge_put_rate * opts.write_scale,
            "delete_objects_per_s": d.delete_objects_per_s * opts.write_scale,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profile::test_profile;

    #[test]
    fn the_indexer_count_gives_the_profile_put_rate() {
        // Each indexer writes once per 60 s commit interval.
        let p = test_profile("10TB");
        assert_eq!(indexer_count(p.ingestion.indexer_put_rate, 60.0), 78);
        let p = test_profile("100TB");
        assert_eq!(indexer_count(p.ingestion.indexer_put_rate, 60.0), 750);
        // At the peak, the indexer writes run at 3.5 times (10 TB/day) or 2 times (100 TB/day).
        assert_eq!(indexer_count(1.3 * 3.5, 60.0), 273);
        assert_eq!(indexer_count(12.5 * 2.0, 60.0), 1500);
    }

    #[test]
    fn the_read_pool_holds_75_mb_objects_and_fits_the_ingestion_space() {
        let p = test_profile("100TB");
        let opts = Options { duration_s: 1.0, peak: false, pool_objects: None, pool_concurrency: 8, write_scale: 1.0 };
        let count = pool_object_count(&p, &opts);
        assert_eq!(count, 2_000);
        let state = State::new(&p, (0..count).map(|n| n.to_string()).collect());
        assert_eq!(state.budget_bytes, 490_000_000_000 - 150_000_000_000);
    }

    #[test]
    fn a_write_that_would_break_the_ingestion_space_is_refused() {
        let p = test_profile("10TB");
        let state = State::new(&p, vec!["pool".into()]);
        let room = state.budget_bytes;
        assert!(state.reserve(room - 1));
        assert!(!state.reserve(2), "this write would pass the limit");
        assert_eq!(state.stats.live_bytes.load(Ordering::Relaxed), room - 1, "a refused write holds no space");
        state.release(room - 1);
        assert!(state.reserve(room));
        assert_eq!(state.stats.peak_live_bytes.load(Ordering::Relaxed), room);
    }

    #[test]
    fn the_live_objects_of_the_peak_fit_in_the_space_the_pool_leaves() {
        // Objects live object_ttl_s, plus a few seconds for the delete batch to fill.
        for (tier, peak) in [("10TB", 3.5), ("100TB", 2.0)] {
            let p = test_profile(tier);
            let d = &p.ingestion;
            let rate = d.indexer_mb_s * peak + d.merge_write_mb_s;
            let live = rate * 1e6 * (p.ingestion_space.object_ttl_s + BATCH_FILL_WAIT_S + 20.0);
            let room = (p.ingestion_space.max_bytes - p.ingestion_space.read_pool_bytes) as f64;
            assert!(live < room, "{tier}: {live:.0} live bytes against {room:.0}");
        }
    }

    #[test]
    fn merges_read_as_many_objects_as_the_profile_rates_say() {
        // 13.5 merge GETs per second and 1.3 merge PUTs per second: 10.38 reads per merge.
        let p = test_profile("100TB");
        let per_merge = p.ingestion.merge_get_rate / p.ingestion.merge_put_rate;
        let (mut carry, mut total) = (0.0, 0usize);
        for _ in 0..1_300 {
            carry += per_merge;
            let reads = carry.floor() as usize;
            carry -= reads as f64;
            total += reads;
        }
        assert!((total as f64 - 13_500.0).abs() <= 1.0, "1,300 merges read {total} objects");
    }
}
