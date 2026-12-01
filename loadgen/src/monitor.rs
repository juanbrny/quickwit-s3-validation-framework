//! The client machine's self-monitoring: CPU, receive rate and send rate.
//!
//! A step counts as a storage result only if the client was not the limit
//! (architecture section 6.3): CPU at or below 80%, and receive and send at or
//! below 1,060 MB/s. The monitor samples once a second and writes each sample
//! to `client.jsonl`.
//!
//! * Receive and send rates are payload bytes that the engine moved. They
//!   count what the test sends, whatever else the machine does.
//! * CPU is machine-wide on Linux (`/proc/stat`). Elsewhere it is the engine's
//!   own CPU time. The sample says which one it is.

use crate::results::{File, Sink};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::time::MissedTickBehavior;

#[derive(Default)]
pub struct NetCounters {
    /// Payload bytes received: GET bodies.
    pub rx: AtomicU64,
    /// Payload bytes sent: PUT and part bodies.
    pub tx: AtomicU64,
}

impl NetCounters {
    pub fn add_rx(&self, bytes: u64) {
        self.rx.fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn add_tx(&self, bytes: u64) {
        self.tx.fetch_add(bytes, Ordering::Relaxed);
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Sample {
    pub ts: f64,
    pub cpu_pct: f64,
    pub rx_mb_s: f64,
    pub tx_mb_s: f64,
}

/// What the client did over a time window.
pub fn summarize(samples: &[Sample]) -> Value {
    if samples.is_empty() {
        return json!({"seconds": 0});
    }
    let mean = |f: fn(&Sample) -> f64| samples.iter().map(f).sum::<f64>() / samples.len() as f64;
    let max = |f: fn(&Sample) -> f64| samples.iter().map(f).fold(0.0, f64::max);
    json!({
        "seconds": samples.len(),
        "cpu_mean_pct": mean(|s| s.cpu_pct),
        "cpu_max_pct": max(|s| s.cpu_pct),
        "rx_mean_mb_s": mean(|s| s.rx_mb_s),
        "rx_max_mb_s": max(|s| s.rx_mb_s),
        "tx_mean_mb_s": mean(|s| s.tx_mb_s),
        "tx_max_mb_s": max(|s| s.tx_mb_s),
    })
}

/// Total and idle CPU ticks of the whole machine. Linux only.
fn machine_ticks() -> Option<(u64, u64)> {
    let text = std::fs::read_to_string("/proc/stat").ok()?;
    let line = text.lines().next()?;
    let fields: Vec<u64> = line.split_whitespace().skip(1).filter_map(|f| f.parse().ok()).collect();
    if fields.len() < 5 {
        return None;
    }
    // user nice system idle iowait irq softirq steal
    let idle = fields[3] + fields.get(4).copied().unwrap_or(0);
    Some((fields.iter().take(8).sum(), idle))
}

pub struct Monitor {
    samples: Mutex<Vec<Sample>>,
    pub cpu_source: &'static str,
}

impl Monitor {
    /// Start sampling once a second. The task ends when `stop` is cancelled.
    pub fn start(counters: Arc<NetCounters>, sink: Sink, stop: tokio_util::sync::CancellationToken) -> Arc<Monitor> {
        let cpu_source = if machine_ticks().is_some() { "machine" } else { "process" };
        let monitor = Arc::new(Monitor { samples: Mutex::new(Vec::new()), cpu_source });
        let shared = monitor.clone();
        tokio::spawn(async move {
            let cores = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1) as f64;
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
            tick.tick().await;
            let (mut last_rx, mut last_tx) = (0u64, 0u64);
            let mut last_ticks = machine_ticks();
            let (mut last_process, mut last_at) = (process_cpu_s(), Instant::now());
            loop {
                tokio::select! { _ = stop.cancelled() => break, _ = tick.tick() => {} }
                let elapsed = last_at.elapsed().as_secs_f64().max(1e-3);
                last_at = Instant::now();
                let (rx, tx) = (counters.rx.load(Ordering::Relaxed), counters.tx.load(Ordering::Relaxed));
                let cpu_pct = match (last_ticks, machine_ticks()) {
                    (Some((total0, idle0)), Some((total1, idle1))) if total1 > total0 => {
                        last_ticks = Some((total1, idle1));
                        100.0 * (1.0 - (idle1 - idle0) as f64 / (total1 - total0) as f64)
                    }
                    _ => {
                        let now = process_cpu_s();
                        let pct = 100.0 * (now - last_process) / (elapsed * cores);
                        last_process = now;
                        pct
                    }
                };
                let sample = Sample {
                    ts: crate::results::now_epoch(),
                    cpu_pct: cpu_pct.clamp(0.0, 100.0),
                    rx_mb_s: (rx - last_rx) as f64 / 1e6 / elapsed,
                    tx_mb_s: (tx - last_tx) as f64 / 1e6 / elapsed,
                };
                (last_rx, last_tx) = (rx, tx);
                sink.write_raw(File::Client, json!({
                    "ts": sample.ts, "cpu_pct": sample.cpu_pct, "rx_mb_s": sample.rx_mb_s,
                    "tx_mb_s": sample.tx_mb_s, "cpu_source": cpu_source,
                }).to_string());
                shared.samples.lock().unwrap().push(sample);
            }
        });
        monitor
    }

    /// The samples taken from `from` (epoch seconds) to now.
    pub fn since(&self, from: f64) -> Vec<Sample> {
        self.samples.lock().unwrap().iter().filter(|s| s.ts >= from).copied().collect()
    }
}

fn process_cpu_s() -> f64 {
    let (user, system, _) = crate::cpu_seconds();
    user + system
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_summary_reports_the_mean_and_the_highest_second() {
        let s = |cpu, rx, tx| Sample { ts: 0.0, cpu_pct: cpu, rx_mb_s: rx, tx_mb_s: tx };
        let summary = summarize(&[s(10.0, 100.0, 0.0), s(30.0, 300.0, 50.0)]);
        assert_eq!(summary["seconds"], 2);
        assert_eq!(summary["cpu_mean_pct"], 20.0);
        assert_eq!(summary["rx_max_mb_s"], 300.0);
        assert_eq!(summary["tx_mean_mb_s"], 25.0);
        assert_eq!(summarize(&[])["seconds"], 0);
    }

    #[test]
    fn the_counters_add_up() {
        let c = NetCounters::default();
        c.add_rx(5);
        c.add_rx(7);
        c.add_tx(1);
        assert_eq!((c.rx.load(Ordering::Relaxed), c.tx.load(Ordering::Relaxed)), (12, 1));
    }

    #[tokio::test]
    async fn the_monitor_measures_the_rate_of_the_bytes_it_is_given() {
        let dir = std::env::temp_dir().join(format!("monitor-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let (sink, writer) = crate::results::open_with(&dir, &[File::Client]).unwrap();
        let counters = Arc::new(NetCounters::default());
        let stop = tokio_util::sync::CancellationToken::new();
        let monitor = Monitor::start(counters.clone(), sink, stop.clone());
        let started = crate::results::now_epoch();
        for _ in 0..4 {
            counters.add_rx(50_000_000);
            tokio::time::sleep(Duration::from_millis(1000)).await;
        }
        stop.cancel();
        let samples = monitor.since(started);
        assert!(samples.len() >= 2, "a sample every second");
        let mean = samples.iter().map(|s| s.rx_mb_s).sum::<f64>() / samples.len() as f64;
        assert!((30.0..70.0).contains(&mean), "about 50 MB/s, got {mean}");
        assert!(samples.iter().all(|s| (0.0..=100.0).contains(&s.cpu_pct)));
        drop(monitor);
        writer.finish().unwrap();
        let lines = std::fs::read_to_string(dir.join("client.jsonl")).unwrap();
        assert!(lines.lines().count() >= 2);
        std::fs::remove_dir_all(&dir).ok();
    }
}
