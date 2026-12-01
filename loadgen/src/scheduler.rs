//! The open-loop scheduler: search steps at a fixed rate, and the path ceiling.
//!
//! A step sends the search load of one mix at a target rate for a set time. It
//! is open loop: requests start on schedule, whether or not earlier requests
//! have finished, so a slow store shows as high latency and missed keep-up,
//! never as a lower load.
//!
//! The target is a GET rate (base steps) or a bandwidth in MB/s (burst steps).
//! The scheduler keeps a running debt of reads (or bytes) that are due, and
//! starts whole queries until the debt is paid. So the average rate is exact,
//! and each query still sends all its reads at once, as a searcher does.
//!
//! After each step, the engine prints the step statistics and waits for one
//! line on standard input: `{"continue": true}` or `{"stop": true}`. Python
//! applies the pass limits and decides. The stop rules therefore have one
//! implementation only. End of input means stop.

use crate::catalogue::Layout;
use crate::monitor::{summarize, Monitor};
use crate::profile::Profile;
use crate::queries::{Mix, Query, QueryGenerator};
use crate::results::{now_epoch, File};
use crate::stats::{percentile, OpStats};
use crate::workload::Engine;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// More reads than this in flight means the store cannot keep up. New queries
/// are counted as skipped instead of piling up.
const MAX_IN_FLIGHT_READS: usize = 200_000;
const SAMPLE_RATE: f64 = 0.01;
/// How long the engine waits for the requests of a step to finish.
const DRAIN_S: u64 = 30;
/// Share of the objects, written first, that the cold probe reads.
const COLD_OBJECT_SHARE: f64 = 0.10;
/// Seconds beyond its planned time that the path ceiling waits for the store.
const CEILING_GRACE_S: f64 = 120.0;

#[derive(Debug, Clone, Deserialize)]
pub struct Pattern {
    pub on_s: f64,
    pub off_s: f64,
}

impl Pattern {
    /// Is the pattern on at `t` seconds after the step began?
    pub fn is_on(&self, t: f64) -> bool {
        t % (self.on_s + self.off_s) < self.on_s
    }

    /// The seconds the pattern was on during the first `t` seconds.
    pub fn on_time(&self, t: f64) -> f64 {
        let period = self.on_s + self.off_s;
        (t / period).floor() * self.on_s + (t % period).min(self.on_s)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct StepSpec {
    pub name: String,
    /// `base` or `burst`.
    pub mix: String,
    pub gets_per_s: Option<f64>,
    pub mb_per_s: Option<f64>,
    pub duration_s: f64,
    /// Read only ranges that nothing has read before, in the objects written first.
    #[serde(default)]
    pub cold: bool,
    /// Send the load only while the pattern is on (searcher bursts).
    pub pattern: Option<Pattern>,
    /// Mark the requests of these windows, for their own latency line. The load is not changed.
    pub burst_marks: Option<Pattern>,
    /// The tier whose fan-out shapes the queries of this step. Default: the main profile.
    pub tier: Option<String>,
}

impl StepSpec {
    pub fn mix(&self) -> Result<Mix, String> {
        match self.mix.as_str() {
            "base" => Ok(Mix::Base),
            "burst" => Ok(Mix::Burst),
            other => Err(format!("unknown mix {other:?}; expected base or burst")),
        }
    }

    pub fn check(&self) -> Result<(), String> {
        self.mix()?;
        if self.gets_per_s.is_some() == self.mb_per_s.is_some() {
            return Err(format!("step {} needs a GET rate or a bandwidth, not both", self.name));
        }
        if self.gets_per_s.or(self.mb_per_s).is_some_and(|r| r <= 0.0 || r.is_nan()) || self.duration_s <= 0.0 {
            return Err(format!("step {} needs a positive rate and duration", self.name));
        }
        for p in [&self.pattern, &self.burst_marks].into_iter().flatten() {
            if p.on_s <= 0.0 || p.off_s < 0.0 {
                return Err(format!("step {} has a pattern that is never on", self.name));
            }
        }
        Ok(())
    }
}

/// Makes every read of the cold probe go to a range that no earlier read used.
struct ColdPlanner {
    used: HashSet<(u64, u64)>,
    objects: u64,
    layout: Layout,
    repeats: u64,
}

impl ColdPlanner {
    fn new(layout: &Layout) -> Self {
        let objects = ((layout.objects as f64 * COLD_OBJECT_SHARE) as u64).max(1);
        ColdPlanner { used: HashSet::new(), objects, layout: layout.clone(), repeats: 0 }
    }

    fn adjust(&mut self, query: &mut Query) {
        let align = self.layout.alignment;
        for read in &mut query.reads {
            read.object %= self.objects;
            let slots = (self.layout.object_bytes - read.len) / align + 1;
            let mut slot = read.offset / align % slots;
            let step = read.len.div_ceil(align).max(1);
            let mut tries = 0;
            while !self.used.insert((read.object, slot)) {
                slot = (slot + step) % slots;
                tries += 1;
                if tries > 16 {
                    self.repeats += 1;
                    break;
                }
            }
            read.offset = slot * align;
        }
    }
}

/// What every task of one step shares.
struct Shared {
    engine: Arc<Engine>,
    layout: Layout,
    prefix: String,
    step: usize,
    started: Instant,
    ops: [OpStats; 3],
    in_flight: AtomicUsize,
    peak_in_flight: AtomicUsize,
    issued_reads: AtomicU64,
    issued_bytes: AtomicU64,
    marks: Option<Pattern>,
}

const OPS: [&str; 3] = ["get_range_small", "get_range_large", "query_wall_clock"];

impl Shared {
    fn op(&self, name: &str) -> &OpStats {
        &self.ops[OPS.iter().position(|o| *o == name).expect("a known operation")]
    }

    fn record(&self, op: &'static str, ok: bool, error: Option<&str>, latency_s: f64, bytes: u64) {
        let t = self.started.elapsed().as_secs_f64();
        let in_burst = self.marks.as_ref().is_some_and(|m| m.is_on(t));
        self.op(op).record(t as usize, ok, error, latency_s, bytes, in_burst);
        if rand::random_bool(SAMPLE_RATE) {
            self.engine.sink.write_raw(File::Sample, json!({
                "step": self.step, "ts": now_epoch(), "op": op, "ok": ok, "latency_s": latency_s, "bytes": bytes, "error": error,
            }).to_string());
        }
    }
}

async fn run_query(shared: Arc<Shared>, query: Query) {
    let started = Instant::now();
    let count = query.reads.len();
    let reads = query.reads.iter().map(|read| {
        let shared = &shared;
        async move {
            let key = shared.layout.key(&shared.prefix, read.object);
            let outcome = shared.engine.search_store.get_range(read.class.op(), &key, read.offset, read.offset + read.len - 1).await;
            if outcome.runner_fault {
                shared.engine.runner_fault(outcome.op);
                return false;
            }
            if outcome.ok {
                shared.engine.net.add_rx(outcome.bytes);
            }
            shared.record(read.class.op(), outcome.ok, outcome.error.as_deref(), outcome.latency_s, outcome.bytes);
            outcome.ok
        }
    });
    let all_ok = futures::future::join_all(reads).await.into_iter().all(|ok| ok);
    shared.record("query_wall_clock", all_ok, (!all_ok).then_some("one_or_more_gets_failed"), started.elapsed().as_secs_f64(), 0);
    shared.in_flight.fetch_sub(count, Ordering::Relaxed);
}

/// Run one step and return its statistics.
async fn run_step(
    engine: &Arc<Engine>,
    generator: &mut QueryGenerator,
    cold: &mut Option<ColdPlanner>,
    spec: &StepSpec,
    index: usize,
    prefix: &str,
    monitor: &Monitor,
) -> Value {
    let mix = spec.mix().expect("checked");
    let slots = spec.duration_s.ceil() as usize + DRAIN_S as usize + 2;
    let shared = Arc::new(Shared {
        engine: engine.clone(),
        layout: generator.layout().clone(),
        prefix: prefix.to_string(),
        step: index,
        started: Instant::now(),
        ops: [OpStats::new(slots), OpStats::new(slots), OpStats::new(slots)],
        in_flight: AtomicUsize::new(0),
        peak_in_flight: AtomicUsize::new(0),
        issued_reads: AtomicU64::new(0),
        issued_bytes: AtomicU64::new(0),
        marks: spec.burst_marks.clone(),
    });
    let rate = match (spec.gets_per_s, spec.mb_per_s) {
        (Some(gets), _) => gets,
        (_, Some(mb)) => mb * 1e6,
        _ => unreachable!("checked"),
    };
    let by_bytes = spec.mb_per_s.is_some();
    let started_epoch = now_epoch();
    let (mut issued_queries, mut skipped, mut issued_amount) = (0u64, 0u64, 0.0f64);
    let mut lags: Vec<f64> = Vec::new();
    let mut tick = tokio::time::interval(Duration::from_millis(20));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Burst);
    loop {
        tick.tick().await;
        let elapsed = shared.started.elapsed().as_secs_f64();
        if elapsed >= spec.duration_s || engine.stop.is_cancelled() {
            break;
        }
        let active = spec.pattern.as_ref().map_or(elapsed, |p| p.on_time(elapsed));
        let mut due = rate * active - issued_amount;
        // How late this tick is: the engine fell behind its own schedule.
        let late = shared.started.elapsed().as_secs_f64() - elapsed;
        lags.push(late);
        while due > 0.0 {
            let mut query = generator.next(mix);
            if query.reads.is_empty() {
                continue;
            }
            if let Some(planner) = cold.as_mut() {
                planner.adjust(&mut query);
            }
            let amount = if by_bytes { query.reads.iter().map(|r| r.len).sum::<u64>() as f64 } else { query.reads.len() as f64 };
            issued_amount += amount;
            due -= amount;
            let reads = query.reads.len();
            if shared.in_flight.load(Ordering::Relaxed) + reads > MAX_IN_FLIGHT_READS {
                skipped += 1;
                continue;
            }
            let now = shared.in_flight.fetch_add(reads, Ordering::Relaxed) + reads;
            shared.peak_in_flight.fetch_max(now, Ordering::Relaxed);
            shared.issued_reads.fetch_add(reads as u64, Ordering::Relaxed);
            shared.issued_bytes.fetch_add(query.reads.iter().map(|r| r.len).sum::<u64>(), Ordering::Relaxed);
            issued_queries += 1;
            let s = shared.clone();
            engine.tasks.spawn_on(run_query(s, query), &engine.search_pool);
        }
    }
    let load_seconds = shared.started.elapsed().as_secs_f64();
    // Let the requests of this step finish, so they count in this step.
    let drain = Instant::now();
    while shared.in_flight.load(Ordering::Relaxed) > 0 && drain.elapsed() < Duration::from_secs(DRAIN_S) && !engine.stop.is_cancelled() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let unfinished = shared.in_flight.load(Ordering::Relaxed);
    let used = shared.started.elapsed().as_secs() as usize + 1;
    lags.sort_by(|a, b| a.total_cmp(b));
    let ops: serde_json::Map<String, Value> = OPS.iter().map(|op| (op.to_string(), shared.op(op).to_json(used))).collect();
    // The reads that finished in each second, small and large together, for the keep-up check.
    let small = shared.op("get_range_small").completed_per_second(used);
    let large = shared.op("get_range_large").completed_per_second(used);
    let completed: Vec<u64> = small.iter().zip(&large).map(|(a, b)| a + b).collect();
    let active_seconds = spec.pattern.as_ref().map_or(load_seconds, |p| p.on_time(load_seconds));
    json!({
        "index": index,
        "name": spec.name,
        "mix": spec.mix,
        "tier": spec.tier,
        "cold": spec.cold,
        "target": {
            "gets_per_s": spec.gets_per_s,
            "mb_per_s": spec.mb_per_s,
            "duration_s": spec.duration_s,
            "pattern": spec.pattern.as_ref().map(|p| json!({"on_s": p.on_s, "off_s": p.off_s})),
        },
        "started_epoch": started_epoch,
        "load_seconds": load_seconds,
        "active_seconds": active_seconds,
        "queries_started": issued_queries,
        "queries_skipped_backlog": skipped,
        "reads_issued": shared.issued_reads.load(Ordering::Relaxed),
        "bytes_issued": shared.issued_bytes.load(Ordering::Relaxed),
        "reads_unfinished": unfinished,
        "peak_reads_in_flight": shared.peak_in_flight.load(Ordering::Relaxed),
        "schedule_lag_p99_s": percentile(&lags, 99.0),
        "schedule_lag_max_s": lags.last().copied().unwrap_or(0.0),
        "cold_repeats": cold.as_ref().map_or(0, |c| c.repeats),
        "completed_reads_per_second": completed,
        "ops": ops,
        "client": summarize(&monitor.since(started_epoch)),
        "cpu_source": monitor.cpu_source,
    })
}

/// Read one command line from standard input. `None` means the input ended.
async fn next_command() -> Option<Value> {
    tokio::task::spawn_blocking(|| {
        let mut line = String::new();
        match std::io::stdin().read_line(&mut line) {
            Ok(0) | Err(_) => None,
            Ok(_) => serde_json::from_str::<Value>(line.trim()).ok(),
        }
    })
    .await
    .ok()
    .flatten()
}

/// Run the steps one after the other. Returns how the run ended.
pub async fn run_steps(
    engine: &Arc<Engine>,
    profile: &Profile,
    tier_profiles: &std::collections::HashMap<String, Profile>,
    prefix: &str,
    seed: u64,
    steps: &[StepSpec],
    monitor: &Monitor,
) -> (&'static str, Vec<String>) {
    let layout = Layout::new(&profile.dataset);
    // One generator for each tier that a step names, so each keeps its own catalogue and seed.
    let mut generators: std::collections::HashMap<String, QueryGenerator> = std::collections::HashMap::new();
    let mut generator_for = |tier: &str| -> String {
        if !generators.contains_key(tier) {
            let source = if tier == profile.tier { profile } else { tier_profiles.get(tier).unwrap_or_else(|| crate::fail(&format!("no profile for tier {tier}"))) };
            let catalogue = crate::catalogue::Catalogue::tuned(source).unwrap_or_else(|e| crate::fail(&e));
            generators.insert(tier.to_string(), QueryGenerator::new(source, catalogue, seed));
        }
        tier.to_string()
    };
    for spec in steps {
        generator_for(spec.tier.as_deref().unwrap_or(&profile.tier));
    }
    let mut ran = Vec::new();
    for (index, spec) in steps.iter().enumerate() {
        if engine.stop.is_cancelled() {
            return ("error", ran);
        }
        let mut cold = spec.cold.then(|| ColdPlanner::new(&layout));
        println!("{}", json!({"event": "step_started", "index": index, "name": spec.name}));
        let generator = generators.get_mut(spec.tier.as_deref().unwrap_or(&profile.tier)).expect("built above");
        let result = run_step(engine, generator, &mut cold, spec, index, prefix, monitor).await;
        ran.push(spec.name.clone());
        println!("{}", json!({"event": "step_finished", "step": result}));
        if index + 1 == steps.len() {
            break;
        }
        let command = tokio::select! {
            c = next_command() => c,
            _ = tokio::signal::ctrl_c() => None,
        };
        match command {
            Some(c) if c["continue"] == true => {}
            _ => return ("stopped", ran),
        }
    }
    ("completed", ran)
}

/// Stage S0: the path ceiling. Write a few large objects, then read them back
/// with many concurrent full reads. The receive rate is the most the path to
/// the store carries. It is a lower limit, since a slow store also lowers it.
pub async fn ceiling(engine: &Arc<Engine>, layout: &Layout, prefix: &str, objects: u64, concurrency: usize, seconds: f64) -> Value {
    use crate::results::now_epoch;
    let monitor = Monitor::start(engine.net.clone(), engine.sink.clone(), engine.stop.clone());
    let keys: Vec<String> = (0..objects).map(|n| format!("{prefix}/ceiling/object-{n:03}.dat")).collect();
    let write_started = now_epoch();
    let started = Instant::now();
    let mut writes = Vec::new();
    for key in &keys {
        let (e, key, size) = (engine.clone(), key.clone(), layout.object_bytes);
        writes.push(engine.ingest_pool.spawn(async move {
            let (data, md5) = e.payload(size).await;
            let outcome = e.store.put_split(&key, data, md5).await;
            if outcome.ok {
                e.net.add_tx(outcome.bytes);
            }
            e.record(File::Build, "ceiling", &outcome);
            outcome.ok
        }));
    }
    // A store that stops answering must not hold the test for ever.
    let limit = Duration::from_secs_f64(seconds + CEILING_GRACE_S);
    let mut written = 0u64;
    let mut timed_out = false;
    for w in writes {
        match tokio::time::timeout(limit, w).await {
            Ok(done) => written += done.unwrap_or(false) as u64,
            Err(_) => timed_out = true,
        }
    }
    let write_s = started.elapsed().as_secs_f64();
    let write_samples = monitor.since(write_started);
    let read_started = now_epoch();
    let end = Instant::now() + Duration::from_secs_f64(seconds);
    let reads = Arc::new(OpStats::new(seconds.ceil() as usize + 60));
    let begin = Instant::now();
    let mut tasks = Vec::new();
    for worker in 0..concurrency {
        let (e, keys, reads) = (engine.clone(), keys.clone(), reads.clone());
        tasks.push(engine.search_pool.spawn(async move {
            let mut n = worker;
            while Instant::now() < end && !e.stop.is_cancelled() {
                let outcome = e.search_store.get_full(&keys[n % keys.len()]).await;
                n += 1;
                if outcome.runner_fault {
                    e.runner_fault(outcome.op);
                    break;
                }
                if outcome.ok {
                    e.net.add_rx(outcome.bytes);
                }
                reads.record(begin.elapsed().as_secs() as usize, outcome.ok, outcome.error.as_deref(), outcome.latency_s, outcome.bytes, false);
            }
        }));
    }
    for t in tasks {
        if tokio::time::timeout(limit, t).await.is_err() {
            timed_out = true;
        }
    }
    let read_samples = monitor.since(read_started);
    // The write rate and the read rate, over the seconds the transfer ran.
    let top = |samples: &[crate::monitor::Sample], f: fn(&crate::monitor::Sample) -> f64| {
        let mut v: Vec<f64> = samples.iter().map(f).collect();
        v.sort_by(|a, b| a.total_cmp(b));
        // The median of the upper half: a steady rate, not a ramp-up second.
        if v.is_empty() { 0.0 } else { v[v.len() * 3 / 4] }
    };
    let delete = engine.store.delete_batch(&keys).await;
    json!({
        "objects_written": written,
        "object_bytes": layout.object_bytes,
        "write_seconds": write_s,
        "write_mb_s": written as f64 * layout.object_bytes as f64 / 1e6 / write_s.max(1e-9),
        "write_mb_s_steady": top(&write_samples, |s| s.tx_mb_s),
        "read_mb_s_steady": top(&read_samples, |s| s.rx_mb_s),
        "read_mb_s_mean": read_samples.iter().map(|s| s.rx_mb_s).sum::<f64>() / read_samples.len().max(1) as f64,
        "concurrency": concurrency,
        "timed_out": timed_out,
        "reads": reads.to_json(seconds.ceil() as usize),
        "client": summarize(&read_samples),
        "cpu_source": monitor.cpu_source,
        "cleaned": delete.ok,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profile::test_profile;

    #[test]
    fn a_pattern_is_on_for_part_of_each_period() {
        let p = Pattern { on_s: 30.0, off_s: 270.0 };
        assert!(p.is_on(0.0) && p.is_on(29.9) && !p.is_on(30.0) && !p.is_on(299.0) && p.is_on(300.0));
        assert_eq!(p.on_time(10.0), 10.0);
        assert_eq!(p.on_time(100.0), 30.0);
        assert_eq!(p.on_time(610.0), 70.0, "two full periods and 10 seconds");
    }

    #[test]
    fn a_step_needs_one_target_and_a_known_mix() {
        let base = StepSpec { name: "s".into(), mix: "base".into(), gets_per_s: Some(100.0), mb_per_s: None, duration_s: 10.0, cold: false, pattern: None, burst_marks: None, tier: None };
        assert!(base.check().is_ok());
        assert!(StepSpec { mix: "heavy".into(), ..base.clone() }.check().unwrap_err().contains("unknown mix"));
        assert!(StepSpec { mb_per_s: Some(5.0), ..base.clone() }.check().unwrap_err().contains("not both"));
        assert!(StepSpec { gets_per_s: None, ..base.clone() }.check().is_err());
        assert!(StepSpec { duration_s: 0.0, ..base.clone() }.check().is_err());
        assert!(StepSpec { gets_per_s: Some(f64::NAN), ..base.clone() }.check().is_err());
        assert!(StepSpec { pattern: Some(Pattern { on_s: 0.0, off_s: 5.0 }), ..base }.check().is_err());
    }

    #[test]
    fn a_cold_read_never_repeats_a_range_and_stays_in_the_first_objects() {
        let p = test_profile("10TB");
        let catalogue = crate::catalogue::Catalogue::tuned(&p).unwrap();
        let mut generator = QueryGenerator::new(&p, catalogue, 3);
        let layout = Layout::new(&p.dataset);
        let mut planner = ColdPlanner::new(&layout);
        let mut seen = HashSet::new();
        for _ in 0..40 {
            let mut q = generator.next(Mix::Base);
            planner.adjust(&mut q);
            for r in &q.reads {
                assert!(r.object < 1_760, "only the objects written first: {}", r.object);
                assert!(r.offset + r.len <= layout.object_bytes);
                assert_eq!(r.offset % layout.alignment, 0);
                assert!(seen.insert((r.object, r.offset)), "a cold read repeated a range");
            }
        }
        assert_eq!(planner.repeats, 0);
    }
}
