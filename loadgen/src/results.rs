//! Result rows, written as JSON Lines in the format the report reads.
//!
//! One row per request: `ts`, `worker`, `op`, `ok`, `latency_s`, `bytes`,
//! `error`. This is the same format the Python engine writes, so the report
//! does not need to know which engine ran.
//!
//! A separate thread writes the files, so a slow disk never delays a request.
//! It flushes at least once a second, so a stopped run keeps its evidence.

use serde::Serialize;
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Debug, Serialize)]
pub struct Row {
    pub ts: f64,
    pub worker: String,
    pub op: &'static str,
    pub ok: bool,
    pub latency_s: f64,
    pub bytes: u64,
    pub error: Option<String>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum File {
    IngestMerge,
    Query,
    /// Writes that only set up a run: the search data set and the merge read
    /// pool. They are never part of the measured load.
    Build,
    /// A 1% sample of the raw requests of the synthetic search steps.
    Sample,
    /// The client machine's own CPU, receive rate and send rate, every second.
    Client,
}

impl File {
    const ALL: [File; 5] = [File::IngestMerge, File::Query, File::Build, File::Sample, File::Client];

    fn name(self) -> &'static str {
        match self {
            File::IngestMerge => "ingest_merge.jsonl",
            File::Query => "query.jsonl",
            File::Build => "build.jsonl",
            File::Sample => "sample.jsonl",
            File::Client => "client.jsonl",
        }
    }
}

pub fn now_epoch() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

enum Message {
    Row(File, Row),
    Raw(File, String),
}

#[derive(Clone)]
pub struct Sink {
    tx: Sender<Message>,
}

impl Sink {
    pub fn write(&self, file: File, row: Row) {
        // The writer only stops after every sender is gone, so this cannot
        // fail while the workload runs.
        let _ = self.tx.send(Message::Row(file, row));
    }

    /// Write one line that is already JSON.
    pub fn write_raw(&self, file: File, line: String) {
        let _ = self.tx.send(Message::Raw(file, line));
    }
}

pub struct Writer {
    handle: JoinHandle<std::io::Result<u64>>,
    closing: Arc<AtomicBool>,
}

impl Writer {
    /// Wait until every row is on disk. Returns the number of rows written.
    /// A request cut off at the end of the run may still hold a sender, so
    /// the writer also stops once it is told to and the queue is empty.
    pub fn finish(self) -> std::io::Result<u64> {
        self.closing.store(true, Ordering::Release);
        self.handle.join().unwrap_or_else(|_| Err(std::io::Error::other("writer thread panicked")))
    }
}

/// Create both result files. Refuses to overwrite: a run directory is write-once.
pub fn open(dir: &Path) -> std::io::Result<(Sink, Writer)> {
    open_with(dir, &[])
}

/// Create the two result files, and the extra files a mode needs.
pub fn open_with(dir: &Path, extra: &[File]) -> std::io::Result<(Sink, Writer)> {
    let mut files: Vec<Option<BufWriter<std::fs::File>>> = Vec::new();
    for file in File::ALL {
        let wanted = matches!(file, File::IngestMerge | File::Query) || extra.contains(&file);
        files.push(if wanted {
            Some(BufWriter::with_capacity(1 << 20, OpenOptions::new().write(true).create_new(true).open(dir.join(file.name()))?))
        } else {
            None
        });
    }
    let (tx, rx) = mpsc::channel::<Message>();
    let closing = Arc::new(AtomicBool::new(false));
    let told = closing.clone();
    let handle = std::thread::spawn(move || -> std::io::Result<u64> {
        let mut written = 0u64;
        let mut flushed = Instant::now();
        let flush_all = |files: &mut Vec<Option<BufWriter<std::fs::File>>>| -> std::io::Result<()> {
            for f in files.iter_mut().flatten() {
                f.flush()?;
            }
            Ok(())
        };
        loop {
            match rx.recv_timeout(Duration::from_millis(250)) {
                Ok(message) => {
                    // A row for a file that was not opened goes to the load rows, so no evidence is lost.
                    let (file, row, raw) = match message {
                        Message::Row(file, row) => (file, Some(row), None),
                        Message::Raw(file, line) => (file, None, Some(line)),
                    };
                    let index = if files[file as usize].is_some() { file as usize } else { File::IngestMerge as usize };
                    let out = files[index].as_mut().expect("the load file is always open");
                    match (row, raw) {
                        (Some(row), _) => serde_json::to_writer(&mut *out, &row)?,
                        (_, Some(line)) => out.write_all(line.as_bytes())?,
                        _ => {}
                    }
                    out.write_all(b"\n")?;
                    written += 1;
                }
                Err(RecvTimeoutError::Timeout) if told.load(Ordering::Acquire) => break,
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }
            if flushed.elapsed() >= Duration::from_secs(1) {
                flush_all(&mut files)?;
                flushed = Instant::now();
            }
        }
        flush_all(&mut files)?;
        Ok(written)
    });
    Ok((Sink { tx }, Writer { handle, closing }))
}
