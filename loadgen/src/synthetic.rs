//! The modes of the synthetic test: `plan`, `build` and `ingest`.
//!
//! The settings carry a `mode`. The older workload has none, and `main`
//! still runs it. All three modes read the demand profile that
//! `src/search_profile.py` sends.
//!
//! * `plan` sends no request. It builds the catalogue, generates queries of
//!   both mixes, and compares them with the profile. This is the calibration.
//! * `build` writes the search data set (stage S1).
//! * `ingest` runs the ingestion load: indexer writes, merge reads, merge
//!   writes and bulk deletes, at the rates of the profile.
//! * `steps` runs open-loop search steps, one after the other, with the
//!   ingestion load in the background if asked. Python decides after each step.
//! * `ceiling` measures the path to the store with large reads (stage S0).
//!
//! The stage runner in Python chains these modes into stages S0 to S7.

use crate::catalogue::{Catalogue, Layout};
use crate::config::{Connection, StorageSettings};
use crate::profile::Profile;
use crate::queries::{measure_mix, Mix, MixStats, QueryGenerator};
use crate::scheduler::{self, StepSpec};
use crate::results::{self, now_epoch};
use crate::workload::Engine;
use crate::{dataset, ingestion, s3};
use bytes::Bytes;
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Deserialize)]
pub struct Settings {
    pub mode: String,
    pub profile: Profile,
    pub seed: u64,
    pub out_dir: String,
    pub connection: Option<Connection>,
    pub storage: Option<StorageSettings>,
    #[serde(default)]
    pub options: Options,
    /// `steps`: the search steps to run, in order.
    #[serde(default)]
    pub steps: Vec<StepSpec>,
    /// `steps` and `ingest`: the profile that sets the ingestion load, when it
    /// is not the profile of the search. Stage S3 sends the search of one tier
    /// with the ingestion of the 10 TB/day tier.
    pub ingestion_profile: Option<Profile>,
    /// `steps`: profiles of the other tiers, for steps that name a tier.
    #[serde(default)]
    pub tier_profiles: std::collections::HashMap<String, Profile>,
}

/// The ingestion load that runs in the background of `steps`.
#[derive(Debug, Deserialize)]
pub struct BackgroundIngestion {
    #[serde(default)]
    pub peak: bool,
    pub pool_objects: Option<u64>,
    pub write_scale: Option<f64>,
}

#[derive(Debug, Default, Deserialize)]
pub struct Options {
    /// `plan`: queries to generate for each mix. Default 2,000.
    pub queries: Option<usize>,
    /// `build`: write only the first objects of the layout. Tests use a few.
    pub objects: Option<u64>,
    /// `build`: uploads at a time. Default 32.
    pub build_concurrency: Option<usize>,
    /// `build`: write only the objects whose number gives `build_index` when divided by
    /// `build_stride`. Two clients each build half of the data set.
    pub build_stride: Option<u64>,
    pub build_index: Option<u64>,
    /// `ingest`: seconds of measured load.
    pub duration_s: Option<f64>,
    /// `ingest`: run the indexer writes at the profile peak ratio.
    #[serde(default)]
    pub peak: bool,
    /// `ingest`: size of the merge read pool, in objects.
    pub pool_objects: Option<u64>,
    /// `ingest`: uploads at a time while the pool is written. Default 16.
    pub pool_concurrency: Option<usize>,
    /// `ingest`: scale the writes, for a client that cannot send them all.
    pub write_scale: Option<f64>,
    /// `steps`: run the ingestion load in the background.
    pub background_ingestion: Option<BackgroundIngestion>,
    /// `ceiling`: objects to write and read back (default 8), uploads and reads at a
    /// time (default 32), and seconds of reads (default 60).
    pub ceiling_objects: Option<u64>,
    pub ceiling_concurrency: Option<usize>,
    pub ceiling_seconds: Option<f64>,
}

impl Settings {
    pub fn check(&self) -> Result<(), String> {
        self.profile.check()?;
        match self.mode.as_str() {
            "plan" => {}
            "build" | "ingest" | "steps" | "ceiling" => {
                let connection = self.connection.as_ref().ok_or("this mode needs connection settings")?;
                if self.storage.is_none() {
                    return Err("this mode needs storage settings".into());
                }
                if connection.prefix.is_empty() || connection.prefix.ends_with('/') {
                    return Err("the object prefix must not be empty or end with /".into());
                }
                if self.mode == "ingest" && !self.options.duration_s.is_some_and(|d| d > 0.0) {
                    return Err("ingest needs a positive duration".into());
                }
                if self.mode == "steps" {
                    if self.steps.is_empty() {
                        return Err("steps needs at least one step".into());
                    }
                    for step in &self.steps {
                        step.check()?;
                    }
                }
                if let Some(other) = &self.ingestion_profile {
                    other.check()?;
                }
                for other in self.tier_profiles.values() {
                    other.check()?;
                }
                for step in &self.steps {
                    if let Some(tier) = &step.tier {
                        if *tier != self.profile.tier && !self.tier_profiles.contains_key(tier) {
                            return Err(format!("step {} names tier {tier}, which has no profile", step.name));
                        }
                    }
                }
                if self.options.write_scale.or(self.options.background_ingestion.as_ref().and_then(|b| b.write_scale)).is_some_and(|w| !(0.0 < w && w <= 1.0)) {
                    return Err("the write scale must be above 0 and at most 1".into());
                }
            }
            other => return Err(format!("unknown mode {other:?}; expected plan, build, ingest, steps or ceiling")),
        }
        Ok(())
    }
}

/// One value of the generated mix against the profile.
fn compare(name: &str, measured: f64, wanted: f64, tolerance: f64) -> Value {
    let difference = if wanted == 0.0 { 0.0 } else { (measured - wanted) / wanted };
    json!({"name": name, "measured": measured, "profile": wanted, "difference": difference, "within_tolerance": difference.abs() <= tolerance})
}

/// The calibration: generate queries of both mixes, and compare their
/// request mix with the profile. Decision 10 of the specification sets the
/// tolerance at 20%.
pub fn plan(profile: &Profile, seed: u64, queries: usize) -> Result<Value, String> {
    let catalogue = Catalogue::tuned(profile)?;
    let mut generator = QueryGenerator::new(profile, catalogue.clone(), seed);
    let base = measure_mix(&mut generator, Mix::Base, queries);
    let burst = measure_mix(&mut generator, Mix::Burst, queries);
    let r = &profile.reads;
    let tolerance = profile.calibration_tolerance;
    let mean_bytes = |share: f64| (1.0 - share) * r.small_bytes as f64 + share * r.large_bytes as f64;
    let mut checks = vec![
        compare("fan_out_per_query", (base.fan_out() + burst.fan_out()) / 2.0, profile.fan_out_target, tolerance),
        compare("searched_share", (base.searched_share() + burst.searched_share()) / 2.0, r.searched_share, tolerance),
        compare("gets_per_searched_split", (base.gets_per_searched_split() + burst.gets_per_searched_split()) / 2.0, r.gets_per_searched_split as f64, tolerance),
    ];
    let mixes: [(&str, &MixStats, f64); 2] = [("base", &base, r.base_large_share), ("burst", &burst, r.burst_large_share)];
    for (name, stats, share) in mixes {
        checks.push(compare(&format!("{name}_large_read_share"), stats.large_share(), share, tolerance));
        checks.push(compare(&format!("{name}_bytes_per_get"), stats.bytes_per_get(), mean_bytes(share), tolerance));
    }
    let demand = &profile.ingestion;
    let peak_rate = demand.indexer_put_rate * demand.peak_ratio;
    let commit = profile.ingestion_space.commit_timeout_s;
    let layout = Layout::new(&profile.dataset);
    Ok(json!({
        "profile": profile.name,
        "tier": profile.tier,
        "seed": seed,
        "queries_per_mix": queries,
        "catalogue": {
            "splits": catalogue.splits,
            "split_bytes": catalogue.split_bytes,
            "logical_bytes": catalogue.splits * catalogue.split_bytes,
            "spacing_s": catalogue.spacing_s,
            "span_s": catalogue.span_s,
            "retention_s": catalogue.retention_s,
        },
        "search_dataset": {
            "objects": layout.objects,
            "object_bytes": layout.object_bytes,
            "bytes": layout.objects * layout.object_bytes,
            "prefixes": layout.prefixes,
        },
        "mixes": {"base": base.to_json(), "burst": burst.to_json()},
        "ingestion": {
            "indexers": ingestion::indexer_count(demand.indexer_put_rate, commit),
            "indexers_at_peak": ingestion::indexer_count(peak_rate, commit),
            "merge_reads_per_merge": demand.merge_get_rate / demand.merge_put_rate,
            "pool_objects": profile.ingestion_space.read_pool_bytes / demand.merge_get_bytes,
        },
        "tolerance": tolerance,
        "checks": checks,
        "calibrated": checks.iter().all(|c| c["within_tolerance"] == true),
    }))
}

pub async fn run(settings: Settings, file_limit: u64, ingest_pool: tokio::runtime::Handle) -> Value {
    let Settings { mode, profile, seed, out_dir, connection, storage, options, steps, ingestion_profile, tier_profiles } = settings;
    if mode == "plan" {
        let queries = options.queries.unwrap_or(2_000);
        let started_epoch = now_epoch();
        let plan = plan(&profile, seed, queries).unwrap_or_else(|e| crate::fail(&e));
        return json!({"event": "finished", "engine": "rust", "engine_version": env!("CARGO_PKG_VERSION"),
                      "mode": "plan", "started_epoch": started_epoch, "plan": plan, "worker_errors": []});
    }
    let (connection, storage) = (connection.expect("checked"), storage.expect("checked"));
    let client = || s3::build_client(&connection, &storage).unwrap_or_else(|e| crate::fail(&e));
    let md5_needed = storage.checksum_algorithm == "md5";
    let search_store = s3::Store::new(client(), connection.bucket.clone(), storage.clone());
    let store = s3::Store::new(client(), connection.bucket.clone(), storage);
    let extra = [results::File::Build, results::File::Sample, results::File::Client];
    let (sink, writer) = results::open_with(Path::new(&out_dir), &extra).unwrap_or_else(|e| crate::fail(&format!("cannot create the result files: {e}")));

    // One random buffer for every upload, as in the original workload.
    let ingestion_source = ingestion_profile.as_ref().unwrap_or(&profile);
    let d = &ingestion_source.ingestion;
    let largest = match mode.as_str() {
        "build" | "ceiling" => profile.dataset.object_bytes,
        "steps" if options.background_ingestion.is_none() => 1 << 20,
        _ => d.merge_put_bytes.max(d.merge_get_bytes).max(d.indexer_put_bytes),
    } as usize;
    let mut buffer = vec![0u8; largest + 64 * 1024 * 1024];
    rand::fill(&mut buffer[..]);
    let engine = Arc::new(Engine::new(
        (store, ingest_pool),
        (search_store, tokio::runtime::Handle::current()),
        sink,
        Bytes::from(buffer),
        md5_needed,
    ));
    let _ = crate::STOP.set(engine.stop.clone());
    std::panic::set_hook(Box::new(|info| {
        crate::PANICS.lock().unwrap().push(info.to_string());
        if let Some(stop) = crate::STOP.get() {
            stop.cancel();
        }
    }));

    let started = Instant::now();
    let started_epoch = now_epoch();
    let prefix = connection.prefix.clone();
    let mut stopped_by = "completed";
    let section: (&str, Value);
    match mode.as_str() {
        "build" => {
            println!("{}", json!({"event": "started", "epoch": started_epoch, "file_limit": file_limit, "stage": "build"}));
            let layout = Layout::new(&profile.dataset);
            let objects = options.objects.unwrap_or(layout.objects).min(layout.objects);
            let summary = dataset::build(&engine, &layout, &prefix, objects, options.build_concurrency.unwrap_or(32), options.build_stride.unwrap_or(1).max(1), options.build_index.unwrap_or(0)).await;
            section = ("build", summary);
        }
        "ceiling" => {
            println!("{}", json!({"event": "started", "epoch": started_epoch, "file_limit": file_limit, "stage": "ceiling"}));
            let layout = Layout::new(&profile.dataset);
            let summary = scheduler::ceiling(
                &engine,
                &layout,
                &prefix,
                options.ceiling_objects.unwrap_or(8),
                options.ceiling_concurrency.unwrap_or(32),
                options.ceiling_seconds.unwrap_or(60.0),
            )
            .await;
            section = ("ceiling", summary);
        }
        "steps" => {
            let ingestion_profile = Arc::new(ingestion_profile.unwrap_or_else(|| profile.clone()));
            let monitor = crate::monitor::Monitor::start(engine.net.clone(), engine.sink.clone(), engine.stop.clone());
            let mut background = None;
            if let Some(b) = &options.background_ingestion {
                let opts = ingestion::Options {
                    duration_s: f64::MAX,
                    peak: b.peak,
                    pool_objects: b.pool_objects,
                    pool_concurrency: options.pool_concurrency.unwrap_or(16),
                    write_scale: b.write_scale.unwrap_or(1.0),
                };
                let wanted = ingestion::pool_object_count(&ingestion_profile, &opts);
                println!("{}", json!({"event": "building_pool", "objects": wanted}));
                let (pool, failed) = ingestion::build_pool(&engine, &ingestion_profile, &prefix, wanted, opts.pool_concurrency).await;
                if failed > 0 || engine.stop.is_cancelled() {
                    crate::fail(&format!("the merge read pool is incomplete: {} of {wanted} objects written", pool.len()));
                }
                let state = Arc::new(ingestion::State::new(&ingestion_profile, pool));
                ingestion::start(&engine, &ingestion_profile, &state, &prefix, &opts);
                background = Some((state, opts));
            }
            println!("{}", json!({"event": "started", "epoch": now_epoch(), "file_limit": file_limit, "stage": "steps"}));
            let (how, ran) = scheduler::run_steps(&engine, &profile, &tier_profiles, &prefix, seed, &steps, &monitor).await;
            stopped_by = how;
            let mut summary = json!({"steps_run": ran, "steps_planned": steps.len()});
            if let Some((state, opts)) = background {
                engine.stop.cancel();
                engine.tasks.close();
                let _ = tokio::time::timeout(Duration::from_secs(30), engine.tasks.wait()).await;
                let deleted = ingestion::teardown(&engine, &state).await;
                summary["ingestion"] = ingestion::summary(&ingestion_profile, &state, &opts, deleted);
            }
            section = ("steps", summary);
        }
        _ => {
            let profile = Arc::new(ingestion_profile.unwrap_or_else(|| profile.clone()));
            let opts = ingestion::Options {
                duration_s: options.duration_s.expect("checked"),
                peak: options.peak,
                pool_objects: options.pool_objects,
                pool_concurrency: options.pool_concurrency.unwrap_or(16),
                write_scale: options.write_scale.unwrap_or(1.0),
            };
            let wanted = ingestion::pool_object_count(&profile, &opts);
            println!("{}", json!({"event": "building_pool", "objects": wanted}));
            let (pool, failed) = ingestion::build_pool(&engine, &profile, &prefix, wanted, opts.pool_concurrency).await;
            if failed > 0 || engine.stop.is_cancelled() {
                crate::fail(&format!("the merge read pool is incomplete: {} of {wanted} objects written", pool.len()));
            }
            let state = Arc::new(ingestion::State::new(&profile, pool));
            let measured_from = Instant::now();
            println!("{}", json!({"event": "started", "epoch": now_epoch(), "file_limit": file_limit, "stage": "ingest"}));
            ingestion::start(&engine, &profile, &state, &prefix, &opts);
            let monitor = crate::monitor::Monitor::start(engine.net.clone(), engine.sink.clone(), engine.stop.clone());
            let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
            stopped_by = tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs_f64(opts.duration_s)) => "duration",
                _ = engine.stop.cancelled() => "error",
                _ = tokio::signal::ctrl_c() => "interrupted",
                _ = async { match terminate.as_mut() { Some(s) => { s.recv().await; } None => std::future::pending::<()>().await } } => "interrupted",
            };
            let measured = measured_from.elapsed().as_secs_f64();
            engine.stop.cancel();
            engine.tasks.close();
            let _ = tokio::time::timeout(Duration::from_secs(30), engine.tasks.wait()).await;
            let deleted = ingestion::teardown(&engine, &state).await;
            let mut summary = ingestion::summary(&profile, &state, &opts, deleted);
            summary["measurement_duration_s"] = json!(measured.min(opts.duration_s));
            summary["client"] = crate::monitor::summarize(&monitor.since(started_epoch));
            section = ("ingestion", summary);
        }
    }
    engine.stop.cancel();
    let (user, system, peak_memory) = crate::cpu_seconds();
    let elapsed = started.elapsed().as_secs_f64();
    let mut worker_errors: Vec<Value> = Vec::new();
    if let Some(message) = engine.fatal.lock().unwrap().clone() {
        worker_errors.push(json!({"worker": "engine", "type": "RunnerLimitError", "message": message}));
    }
    for message in crate::PANICS.lock().unwrap().iter() {
        worker_errors.push(json!({"worker": "engine", "type": "panic", "message": message}));
    }
    drop(engine);
    let rows = writer.finish().unwrap_or_else(|e| crate::fail(&format!("cannot write the result files: {e}")));
    let cores = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1);
    let mut summary = json!({
        "event": "finished",
        "engine": "rust",
        "engine_version": env!("CARGO_PKG_VERSION"),
        "mode": mode,
        "started_epoch": started_epoch,
        "elapsed_s": elapsed,
        "stopped_by": stopped_by,
        "rows_written": rows,
        "machine": {
            "cores": cores,
            "cpu_user_s": user,
            "cpu_system_s": system,
            "average_cores_used": (user + system) / elapsed.max(1e-9),
            "peak_memory_bytes": peak_memory,
            "file_limit": file_limit,
        },
        "worker_errors": worker_errors,
    });
    summary[section.0] = section.1;
    summary
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profile::test_profile;

    #[test]
    fn the_plan_of_each_tier_is_calibrated() {
        for tier in ["10TB", "100TB"] {
            let result = plan(&test_profile(tier), 1, if tier == "10TB" { 2_000 } else { 300 }).unwrap();
            assert_eq!(result["calibrated"], true, "{tier}: {}", serde_json::to_string_pretty(&result["checks"]).unwrap());
        }
    }

    #[test]
    fn the_plan_reports_the_data_set_and_the_ingestion_shape() {
        let result = plan(&test_profile("10TB"), 1, 200).unwrap();
        assert_eq!(result["search_dataset"]["objects"], 17_600);
        assert_eq!(result["search_dataset"]["prefixes"], 64);
        assert_eq!(result["catalogue"]["splits"], 1_562);
        assert_eq!(result["ingestion"]["indexers"], 78);
        assert_eq!(result["ingestion"]["indexers_at_peak"], 273);
        assert_eq!(result["ingestion"]["pool_objects"], 2_000);
    }

    #[test]
    fn a_profile_that_breaks_the_rules_is_refused() {
        let mut p = test_profile("10TB");
        p.ingestion_space.object_ttl_s = 400.0;
        assert!(p.check().unwrap_err().contains("deleted within the maximum wait"));
        let mut p = test_profile("10TB");
        p.ingestion_space.read_pool_bytes = p.ingestion_space.max_bytes;
        assert!(p.check().unwrap_err().contains("read pool"));
        assert!(test_profile("10TB").check().is_ok());
        assert!(test_profile("100TB").check().is_ok());
    }

    #[test]
    fn a_mode_that_writes_needs_a_connection_and_a_safe_prefix() {
        let settings = |mode: &str, prefix: Option<&str>| Settings {
            mode: mode.into(),
            profile: test_profile("10TB"),
            seed: 1,
            out_dir: "/tmp/x".into(),
            connection: prefix.map(|p| Connection {
                endpoint: None,
                region: "us-east-1".into(),
                access_key: "a".into(),
                secret_key: "b".into(),
                session_token: None,
                bucket: "b".into(),
                prefix: p.into(),
                ca_bundle: None,
                node_addresses: Vec::new(),
            }),
            storage: prefix.map(|_| StorageSettings {
                force_path_style: false,
                disable_multi_object_delete: false,
                disable_multipart_upload: false,
                checksum_algorithm: "crc32c".into(),
                multipart_threshold_bytes: 134_217_728,
                multipart_part_bytes: 5 << 30,
                multipart_concurrency: 10,
                max_concurrency: 100,
            }),
            options: Options { duration_s: Some(1.0), ..Options::default() },
            steps: Vec::new(),
            ingestion_profile: None,
            tier_profiles: Default::default(),
        };
        assert!(settings("plan", None).check().is_ok());
        assert!(settings("build", None).check().unwrap_err().contains("connection"));
        assert!(settings("build", Some("")).check().unwrap_err().contains("prefix"));
        assert!(settings("build", Some("qwcert/x/")).check().unwrap_err().contains("prefix"));
        assert!(settings("build", Some("qwcert/x")).check().is_ok());
        assert!(settings("ingest", Some("qwcert/x")).check().is_ok());
        assert!(settings("rebuild", None).check().unwrap_err().contains("unknown mode"));
        assert!(settings("steps", Some("qwcert/x")).check().unwrap_err().contains("at least one step"));
        assert!(settings("ceiling", Some("qwcert/x")).check().is_ok());
    }
}
