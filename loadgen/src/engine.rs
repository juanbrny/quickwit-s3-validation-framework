//! The engine that the synthetic modes share: the S3 clients, the thread pools and the result sink.
//!
//! Uploads and searches run on separate thread pools, each with its own S3 client. Before signing an upload, the S3
//! library hashes its whole body. For a 196 MB split, that holds a thread for about 120 ms. On a shared pool, that
//! delayed the search timers, and 2% of searches started late.

use crate::results::{now_epoch, File, Row, Sink};
use crate::s3::{md5_base64, Outcome, Store};
use bytes::Bytes;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

pub struct Engine {
    /// Uploads, merges and deletes.
    pub store: Store,
    /// Searches only.
    pub search_store: Store,
    pub ingest_pool: tokio::runtime::Handle,
    pub search_pool: tokio::runtime::Handle,
    pub sink: Sink,
    pub stop: CancellationToken,
    pub tasks: TaskTracker,
    pub fatal: Mutex<Option<String>>,
    pub payload: Bytes,
    pub md5_needed: bool,
    /// Payload bytes moved, for the client's self-monitoring.
    pub net: Arc<crate::monitor::NetCounters>,
    upload_seq: AtomicU64,
}

impl Engine {
    pub fn new(
        (store, ingest_pool): (Store, tokio::runtime::Handle),
        (search_store, search_pool): (Store, tokio::runtime::Handle),
        sink: Sink,
        payload: Bytes,
        md5_needed: bool,
    ) -> Self {
        Engine {
            store,
            search_store,
            ingest_pool,
            search_pool,
            sink,
            stop: CancellationToken::new(),
            tasks: TaskTracker::new(),
            fatal: Mutex::new(None),
            payload,
            md5_needed,
            net: Arc::new(crate::monitor::NetCounters::default()),
            upload_seq: AtomicU64::new(0),
        }
    }

    /// Stop the run because the test machine hit a limit.
    pub(crate) fn runner_fault(&self, op: &str) {
        let mut fatal = self.fatal.lock().unwrap();
        if fatal.is_none() {
            *fatal = Some(format!(
                "This machine ran out of open files during {op}. That is a limit of the test \
                 machine, not of the storage. Run `ulimit -n 65536` in this shell and start again."
            ));
        }
        self.stop.cancel();
    }

    pub(crate) fn record(&self, file: File, worker: &str, outcome: &Outcome) {
        if outcome.runner_fault {
            self.runner_fault(outcome.op);
            return;
        }
        if outcome.ok {
            match outcome.op {
                "put_object" | "multipart_upload" => self.net.add_tx(outcome.bytes),
                op if op.starts_with("get") => self.net.add_rx(outcome.bytes),
                _ => {}
            }
        }
        self.sink.write(
            file,
            Row {
                ts: now_epoch(),
                worker: worker.to_string(),
                op: outcome.op,
                ok: outcome.ok,
                latency_s: outcome.latency_s,
                bytes: outcome.bytes,
                error: outcome.error.clone(),
            },
        );
    }

    /// A slice of the shared random buffer, at a random offset. Every upload
    /// gets different bytes without allocating a new buffer each time.
    pub(crate) async fn payload(&self, size: u64) -> (Bytes, Option<String>) {
        let size = (size as usize).clamp(1024, self.payload.len());
        let start = rand::random_range(0..=self.payload.len() - size);
        let data = self.payload.slice(start..start + size);
        let md5 = if self.md5_needed {
            let copy = data.clone();
            tokio::task::spawn_blocking(move || md5_base64(&copy)).await.ok()
        } else {
            None
        };
        (data, md5)
    }

    pub(crate) fn next_seq(&self) -> u64 {
        self.upload_seq.fetch_add(1, Ordering::Relaxed)
    }
}
