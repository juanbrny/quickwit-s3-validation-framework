//! Per-step statistics for the synthetic search steps.
//!
//! A step at 25,000 GETs per second for 10 minutes sends 15 million requests,
//! too many to write as rows. So the engine keeps, for each operation:
//!
//! * a latency histogram, with buckets 1.5% wide, so a percentile is exact to 1.5%;
//! * per-second totals: requests, failures, throttled requests and bytes.
//!
//! It also writes a 1% sample of the raw requests. Counters are atomic, so
//! thousands of tasks record without a lock.

use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};

const FIRST_BUCKET_S: f64 = 1e-4;
const GROWTH: f64 = 1.015;
const BUCKETS: usize = 1_200;

/// S3 codes that mean the store asks the client to slow down.
pub fn is_throttle(code: &str) -> bool {
    matches!(code, "SlowDown" | "503" | "429" | "RequestLimitExceeded" | "Throttling" | "ThrottlingException" | "TooManyRequestsException" | "TooManyRequests")
}

pub fn bucket_of(latency_s: f64) -> usize {
    if latency_s <= FIRST_BUCKET_S {
        return 0;
    }
    (((latency_s / FIRST_BUCKET_S).ln() / GROWTH.ln()) as usize + 1).min(BUCKETS - 1)
}

/// The top edge of a bucket: a percentile reports this value.
pub fn bucket_upper(index: usize) -> f64 {
    FIRST_BUCKET_S * GROWTH.powi(index as i32)
}

#[derive(Default)]
struct Second {
    count: AtomicU64,
    failed: AtomicU64,
    throttled: AtomicU64,
    bytes: AtomicU64,
}

/// What one operation did during one step.
pub struct OpStats {
    histogram: Vec<AtomicU64>,
    /// The same histogram, for requests that ran while a searcher burst was on.
    burst_histogram: Vec<AtomicU64>,
    seconds: Vec<Second>,
    count: AtomicU64,
    failed: AtomicU64,
    throttled: AtomicU64,
    bytes: AtomicU64,
}

impl OpStats {
    pub fn new(seconds: usize) -> Self {
        let histogram = || (0..BUCKETS).map(|_| AtomicU64::new(0)).collect();
        OpStats {
            histogram: histogram(),
            burst_histogram: histogram(),
            seconds: (0..seconds.max(1)).map(|_| Second::default()).collect(),
            count: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            throttled: AtomicU64::new(0),
            bytes: AtomicU64::new(0),
        }
    }

    /// Record one finished request. `second` is its completion second since the step began.
    pub fn record(&self, second: usize, ok: bool, error: Option<&str>, latency_s: f64, bytes: u64, in_burst: bool) {
        let throttled = error.is_some_and(is_throttle);
        let slot = &self.seconds[second.min(self.seconds.len() - 1)];
        slot.count.fetch_add(1, Ordering::Relaxed);
        slot.bytes.fetch_add(bytes, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
        if !ok {
            slot.failed.fetch_add(1, Ordering::Relaxed);
            self.failed.fetch_add(1, Ordering::Relaxed);
        }
        if throttled {
            slot.throttled.fetch_add(1, Ordering::Relaxed);
            self.throttled.fetch_add(1, Ordering::Relaxed);
        }
        // A failed request has no latency worth ranking. It counts as an error.
        if ok {
            let bucket = bucket_of(latency_s);
            self.histogram[bucket].fetch_add(1, Ordering::Relaxed);
            if in_burst {
                self.burst_histogram[bucket].fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn percentile_of(histogram: &[AtomicU64], pct: f64) -> Option<f64> {
        let counts: Vec<u64> = histogram.iter().map(|b| b.load(Ordering::Relaxed)).collect();
        let total: u64 = counts.iter().sum();
        if total == 0 {
            return None;
        }
        let rank = ((total as f64 * pct / 100.0).ceil() as u64).clamp(1, total);
        let mut seen = 0;
        for (i, c) in counts.iter().enumerate() {
            seen += c;
            if seen >= rank {
                return Some(bucket_upper(i));
            }
        }
        None
    }

    pub fn percentile(&self, pct: f64) -> Option<f64> {
        Self::percentile_of(&self.histogram, pct)
    }

    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    fn sparse(histogram: &[AtomicU64]) -> Vec<Value> {
        histogram
            .iter()
            .enumerate()
            .filter_map(|(i, c)| {
                let c = c.load(Ordering::Relaxed);
                (c > 0).then(|| json!([bucket_upper(i), c]))
            })
            .collect()
    }

    pub fn to_json(&self, used_seconds: usize) -> Value {
        let per_second: Vec<Value> = self
            .seconds
            .iter()
            .take(used_seconds.max(1))
            .map(|s| json!([s.count.load(Ordering::Relaxed), s.failed.load(Ordering::Relaxed), s.throttled.load(Ordering::Relaxed), s.bytes.load(Ordering::Relaxed)]))
            .collect();
        json!({
            "requests": self.count(),
            "failed": self.failed.load(Ordering::Relaxed),
            "throttled": self.throttled.load(Ordering::Relaxed),
            "bytes": self.bytes.load(Ordering::Relaxed),
            "p50_s": self.percentile(50.0),
            "p95_s": self.percentile(95.0),
            "p99_s": self.percentile(99.0),
            "burst_p99_s": Self::percentile_of(&self.burst_histogram, 99.0),
            "burst_requests": self.burst_histogram.iter().map(|b| b.load(Ordering::Relaxed)).sum::<u64>(),
            // Each entry is [requests, failed, throttled, bytes] for one second.
            "per_second": per_second,
            // Each entry is [bucket top edge in seconds, requests].
            "histogram": Self::sparse(&self.histogram),
        })
    }

    /// Requests completed in each second, for the keep-up check.
    pub fn completed_per_second(&self, used_seconds: usize) -> Vec<u64> {
        self.seconds.iter().take(used_seconds.max(1)).map(|s| s.count.load(Ordering::Relaxed) - s.failed.load(Ordering::Relaxed)).collect()
    }
}

/// The p99 of a sorted list of values, by the nearest-rank rule.
pub fn percentile(sorted: &[f64], pct: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((sorted.len() as f64 * pct / 100.0).ceil() as usize).clamp(1, sorted.len());
    sorted[rank - 1]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_percentile_is_exact_to_the_bucket_width() {
        let stats = OpStats::new(10);
        // 1 ms to 100 ms, evenly: the p50 is 50 ms, the p99 is 99 ms.
        for i in 1..=1000 {
            stats.record(0, true, None, i as f64 / 10_000.0, 100, false);
        }
        let near = |got: Option<f64>, want: f64| {
            let got = got.unwrap();
            assert!(got >= want && got <= want * 1.016, "got {got}, want {want}");
        };
        near(stats.percentile(50.0), 0.05);
        near(stats.percentile(99.0), 0.099);
        near(stats.percentile(100.0), 0.1);
    }

    #[test]
    fn failures_count_as_errors_and_have_no_latency() {
        let stats = OpStats::new(5);
        for _ in 0..99 {
            stats.record(1, true, None, 0.01, 10, false);
        }
        stats.record(1, false, Some("SlowDown"), 30.0, 0, false);
        let json = stats.to_json(5);
        assert_eq!(json["requests"], 100);
        assert_eq!(json["failed"], 1);
        assert_eq!(json["throttled"], 1);
        assert!(json["p99_s"].as_f64().unwrap() < 0.02, "a 30 s failure must not move the p99");
        assert_eq!(json["per_second"][1], json!([100, 1, 1, 990]));
    }

    #[test]
    fn only_slow_down_answers_count_as_throttling() {
        for code in ["SlowDown", "503", "429", "RequestLimitExceeded"] {
            assert!(is_throttle(code), "{code}");
        }
        for code in ["NoSuchKey", "ConnectionError", "TimeoutError", "500", "InternalError"] {
            assert!(!is_throttle(code), "{code}");
        }
    }

    #[test]
    fn requests_during_a_burst_have_their_own_histogram() {
        let stats = OpStats::new(5);
        for _ in 0..90 {
            stats.record(0, true, None, 0.01, 1, false);
        }
        for _ in 0..10 {
            stats.record(0, true, None, 0.2, 1, true);
        }
        let json = stats.to_json(5);
        assert!(json["burst_p99_s"].as_f64().unwrap() > 0.19);
        assert_eq!(json["burst_requests"], 10);
        assert!(json["p50_s"].as_f64().unwrap() < 0.011);
    }

    #[test]
    fn the_buckets_cover_a_hundred_microseconds_to_half_an_hour() {
        assert_eq!(bucket_of(0.00001), 0);
        assert!(bucket_upper(bucket_of(0.123)) >= 0.123 && bucket_upper(bucket_of(0.123)) < 0.123 * 1.016);
        assert!(bucket_upper(BUCKETS - 1) > 3600.0);
        assert_eq!(bucket_of(1e9), BUCKETS - 1, "the slowest requests land in the last bucket");
    }

    #[test]
    fn the_nearest_rank_percentile() {
        let v: Vec<f64> = (1..=100).map(f64::from).collect();
        assert_eq!(percentile(&v, 99.0), 99.0);
        assert_eq!(percentile(&v, 50.0), 50.0);
        assert_eq!(percentile(&[], 99.0), 0.0);
    }
}
