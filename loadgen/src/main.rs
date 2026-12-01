//! BYOC load engine for the synthetic test.
//!
//! `run_validation.py synthetic` starts this program, sends its settings as JSON on standard input, and reads
//! JSON lines from standard output. The settings name a mode: plan, build, ingest, steps or ceiling.
//!
//! It exists because one Python process cannot send the load of the larger tiers. Python runs its code on one core
//! at a time, so the test machine, not the store, would set the response times. This engine uses every core, and
//! the same S3 library as BYOC.

mod catalogue;
mod config;
mod dataset;
mod engine;
mod ingestion;
mod monitor;
mod profile;
mod queries;
mod results;
mod s3;
mod scheduler;
mod stats;
mod synthetic;

use serde_json::json;
use std::io::BufRead;
use std::sync::{Mutex, OnceLock};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

pub(crate) static PANICS: Mutex<Vec<String>> = Mutex::new(Vec::new());
pub(crate) static STOP: OnceLock<CancellationToken> = OnceLock::new();

/// Raise the open-file limit to the hard limit. Every request in flight holds
/// a socket, and a socket needs a file descriptor.
fn raise_file_limit() -> u64 {
    unsafe {
        let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) != 0 {
            return 0;
        }
        // macOS refuses values above OPEN_MAX even when the hard limit is
        // "unlimited", so try the hard limit first, then a safe ceiling.
        for target in [limit.rlim_max.min(1 << 20), 65_536, 24_576, 10_240] {
            if target <= limit.rlim_cur || target > limit.rlim_max {
                continue;
            }
            let wanted = libc::rlimit { rlim_cur: target, rlim_max: limit.rlim_max };
            if libc::setrlimit(libc::RLIMIT_NOFILE, &wanted) == 0 {
                return target;
            }
        }
        limit.rlim_cur
    }
}

pub(crate) fn cpu_seconds() -> (f64, f64, u64) {
    unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut usage);
        let seconds = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
        // Linux reports the peak memory in KiB, macOS in bytes.
        let peak = if cfg!(target_os = "macos") { usage.ru_maxrss as u64 } else { usage.ru_maxrss as u64 * 1024 };
        (seconds(usage.ru_utime), seconds(usage.ru_stime), peak)
    }
}

pub(crate) fn fail(message: &str) -> ! {
    println!("{}", json!({"event": "error", "message": message}));
    std::process::exit(2);
}

fn main() {
    let mut input = String::new();
    // The settings are one line. The older callers close the input after it. The
    // step scheduler keeps it open, and sends one command line after each step.
    if std::io::stdin().lock().read_line(&mut input).is_err() {
        fail("cannot read the settings from standard input");
    }
    let document: serde_json::Value = serde_json::from_str(&input).unwrap_or_else(|e| fail(&format!("invalid settings: {e}")));
    if document.get("mode").is_none() {
        fail("the settings need a mode: plan, build, ingest, steps or ceiling");
    }
    let settings: synthetic::Settings = serde_json::from_value(document).unwrap_or_else(|e| fail(&format!("invalid settings: {e}")));
    if let Err(e) = settings.check() {
        fail(&e);
    }
    let file_limit = raise_file_limit();
    // A quarter of the cores for uploads and merges, the rest for searches.
    let cores = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4);
    let pool = |name: &str, threads: usize| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads.max(2))
            .thread_name(name)
            .enable_all()
            .build()
            .unwrap_or_else(|e| fail(&format!("cannot start the {name} threads: {e}")))
    };
    let ingest = pool("ingest", cores / 4);
    let search = pool("search", cores - cores / 4);
    let summary = search.block_on(synthetic::run(settings, file_limit, ingest.handle().clone()));
    println!("{summary}");
    // Do not wait for requests that were cut off at the end of the run.
    ingest.shutdown_timeout(Duration::from_secs(1));
    search.shutdown_timeout(Duration::from_secs(1));
}
