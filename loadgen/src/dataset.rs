//! The search data set builder: stage S1 of the synthetic test.
//!
//! It writes the physical search data set once: `objects` objects of
//! `object_bytes` each, over the key prefixes of the layout. Every key lives
//! under the run prefix, so the cleanup of the run removes them. Each upload
//! is a row in `build.jsonl`, never in the measured load files, and the
//! summary reports the write throughput and the PUT latency of the build.

use crate::catalogue::Layout;
use crate::results::File;
use crate::workload::Engine;
use serde_json::json;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

/// Write `objects` objects (the first ones of the layout) with `concurrency`
/// uploads at a time. With a stride, write only every `stride`-th object, from
/// `index`: two clients each build half. Returns the summary of the build.
pub async fn build(engine: &Arc<Engine>, layout: &Layout, prefix: &str, objects: u64, concurrency: usize, stride: u64, index: u64) -> serde_json::Value {
    let started = Instant::now();
    let mine = (0..objects).filter(|o| o % stride == index).count() as u64;
    let written = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicU64::new(0));
    let permits = Arc::new(Semaphore::new(concurrency.max(1)));
    let progress = {
        let (written, failed, stop) = (written.clone(), failed.clone(), engine.stop.clone());
        let bytes_each = layout.object_bytes;
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(30));
            tick.tick().await;
            loop {
                tokio::select! {
                    _ = stop.cancelled() => break,
                    _ = tick.tick() => {
                        let done = written.load(Ordering::Relaxed);
                        let seconds = started.elapsed().as_secs_f64();
                        println!("{}", json!({
                            "event": "progress", "stage": "build", "objects": done,
                            "failed": failed.load(Ordering::Relaxed), "of": mine,
                            "mb_s": done as f64 * bytes_each as f64 / 1e6 / seconds.max(1e-9),
                        }));
                    }
                }
            }
        })
    };
    for object in (0..objects).filter(|o| o % stride == index) {
        if engine.stop.is_cancelled() {
            break;
        }
        let permit = tokio::select! {
            p = permits.clone().acquire_owned() => p.expect("the semaphore is never closed"),
            _ = engine.stop.cancelled() => break,
        };
        let (e, written, failed) = (engine.clone(), written.clone(), failed.clone());
        let key = layout.key(prefix, object);
        let size = layout.object_bytes;
        engine.tasks.spawn_on(
            async move {
                let _permit = permit;
                let stop = e.stop.clone();
                tokio::select! {
                    _ = stop.cancelled() => {}
                    _ = async {
                        let (data, md5) = e.payload(size).await;
                        let outcome = e.store.put_split(&key, data, md5).await;
                        e.record(File::Build, "build", &outcome);
                        if outcome.ok { written.fetch_add(1, Ordering::Relaxed); } else { failed.fetch_add(1, Ordering::Relaxed); }
                    } => {}
                }
            },
            &engine.ingest_pool,
        );
    }
    // Every upload holds a permit. When all permits are back, the build is done.
    let _ = permits.acquire_many(concurrency.max(1) as u32).await;
    progress.abort();
    let seconds = started.elapsed().as_secs_f64();
    let done = written.load(Ordering::Relaxed);
    json!({
        "objects_planned": mine,
        "objects_written": done,
        "objects_failed": failed.load(Ordering::Relaxed),
        "object_bytes": layout.object_bytes,
        "bytes_written": done * layout.object_bytes,
        "seconds": seconds,
        "write_mb_s": done as f64 * layout.object_bytes as f64 / 1e6 / seconds.max(1e-9),
        "prefixes": layout.prefixes,
        "concurrency": concurrency,
    })
}
