//! The synthetic request generator: queries, with the base mix and the burst mix.
//!
//! A query has a time window. The window selects logical splits from the
//! catalogue (the fan-out). About 60% of the targeted splits are searched,
//! and each searched split gets about 9 range reads. Every read is small
//! (about 28 KB) or large (about 1 MB). The mix sets how often a read is
//! large: 1% in the base mix, 50% in the burst mix.
//!
//! Aggregation queries create most of the large reads. The other families
//! take the rest, so the mix as a whole keeps its large-read share.
//!
//! The generator is seeded. The same seed gives the same queries, so a run
//! can be repeated. It only builds queries. The scheduler decides when they
//! start, and `execute` sends the reads of one query.

use crate::catalogue::{sample_window, Catalogue, Layout};
use crate::profile::Profile;
use crate::results::{now_epoch, File, Row};
use crate::workload::Engine;
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use serde_json::json;
use std::time::Instant;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mix {
    Base,
    Burst,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Small,
    Large,
}

impl Class {
    /// The operation name in the result rows.
    #[allow(dead_code)] // used by `execute`, which the open-loop scheduler calls
    pub fn op(self) -> &'static str {
        match self {
            Class::Small => "get_range_small",
            Class::Large => "get_range_large",
        }
    }
}

#[derive(Debug, Clone)]
pub struct Read {
    #[allow(dead_code)] // the logical split of the read, for per-split reports
    pub split: u64,
    pub class: Class,
    pub object: u64,
    pub offset: u64,
    pub len: u64,
}

#[derive(Debug, Clone)]
pub struct Query {
    #[allow(dead_code)] // the scheduler reports latency by family
    pub family: usize,
    pub aggregation: bool,
    #[allow(dead_code)] // long windows get their own latency line in the report
    pub window: (f64, f64),
    pub targeted: usize,
    pub searched: usize,
    pub reads: Vec<Read>,
}

pub struct QueryGenerator {
    profile: Profile,
    catalogue: Catalogue,
    layout: Layout,
    rng: StdRng,
    family_weight_total: f64,
}

impl QueryGenerator {
    pub fn new(profile: &Profile, catalogue: Catalogue, seed: u64) -> Self {
        QueryGenerator {
            family_weight_total: profile.families.iter().map(|f| f.weight).sum(),
            layout: Layout::new(&profile.dataset),
            profile: profile.clone(),
            catalogue,
            rng: StdRng::seed_from_u64(seed),
        }
    }

    #[allow(dead_code)] // the scheduler needs the layout to execute queries
    pub fn layout(&self) -> &Layout {
        &self.layout
    }

    /// The share of large reads of each family, for one mix. The aggregation
    /// family reads large ranges more often, up to every read. The others take
    /// the rest, so the weighted share equals the mix share.
    pub fn large_shares(&self, mix: Mix) -> Vec<f64> {
        let reads = &self.profile.reads;
        let share = match mix {
            Mix::Base => reads.base_large_share,
            Mix::Burst => reads.burst_large_share,
        };
        let aggregation_weight: f64 =
            self.profile.families.iter().filter(|f| f.aggregation).map(|f| f.weight).sum::<f64>() / self.family_weight_total;
        let aggregation = (reads.aggregation_large_read_weight * share).min(1.0);
        let others = if aggregation_weight < 1.0 { ((share - aggregation * aggregation_weight) / (1.0 - aggregation_weight)).max(0.0) } else { share };
        self.profile.families.iter().map(|f| if f.aggregation { aggregation } else { others }).collect()
    }

    fn pick_family(&mut self) -> usize {
        let mut point = self.rng.random_range(0.0..self.family_weight_total);
        for (i, f) in self.profile.families.iter().enumerate() {
            if point < f.weight {
                return i;
            }
            point -= f.weight;
        }
        self.profile.families.len() - 1
    }

    fn read_len(&mut self, class: Class) -> u64 {
        let reads = &self.profile.reads;
        let nominal = match class {
            Class::Small => reads.small_bytes,
            Class::Large => reads.large_bytes,
        } as f64;
        let jitter = reads.size_jitter * self.rng.random_range(-1.0..=1.0);
        ((nominal * (1.0 + jitter)) as u64).max(1)
    }

    pub fn next(&mut self, mix: Mix) -> Query {
        let shares = self.large_shares(mix);
        let family = self.pick_family();
        let window = sample_window(&mut self.rng, &self.profile.windows, self.profile.retention_s);
        let range = self.catalogue.targeted(window.0, window.1);
        let targeted = (range.end - range.start) as usize;
        let reads = &self.profile.reads;
        let searched = if targeted == 0 { 0 } else { ((targeted as f64 * reads.searched_share).round() as usize).clamp(1, targeted) };
        let chosen = rand::seq::index::sample(&mut self.rng, targeted, searched);
        let (typical, spread) = (reads.gets_per_searched_split, reads.gets_per_searched_split_spread);
        let slots = self.catalogue.split_bytes / self.layout.alignment;
        let mut out = Vec::with_capacity(searched * typical as usize);
        for index in chosen {
            let split = range.start + index as u64;
            for _ in 0..self.rng.random_range(typical - spread..=typical + spread) {
                let class = if self.rng.random_bool(shares[family]) { Class::Large } else { Class::Small };
                let len = self.read_len(class);
                let logical_offset = self.rng.random_range(0..slots) * self.layout.alignment;
                let (object, offset) = self.layout.locate(split, logical_offset, len);
                out.push(Read { split, class, object, offset, len });
            }
        }
        Query { family, aggregation: self.profile.families[family].aggregation, window, targeted, searched, reads: out }
    }
}

#[allow(dead_code)] // the open-loop scheduler calls it
/// Send the reads of one query at once, as a searcher does, and record each
/// read when it ends. A final row holds the wall clock of the whole query.
pub async fn execute(engine: &Engine, layout: &Layout, prefix: &str, query: &Query) -> bool {
    let started = Instant::now();
    let reads = query.reads.iter().map(|read| async move {
        let key = layout.key(prefix, read.object);
        let outcome = engine.search_store.get_range(read.class.op(), &key, read.offset, read.offset + read.len - 1).await;
        engine.record(File::Query, "searcher", &outcome);
        outcome.ok
    });
    let all_ok = futures::future::join_all(reads).await.into_iter().all(|ok| ok);
    engine.sink.write(
        File::Query,
        Row {
            ts: now_epoch(),
            worker: "searcher".into(),
            op: "query_wall_clock",
            ok: all_ok,
            latency_s: started.elapsed().as_secs_f64(),
            bytes: 0,
            error: if all_ok { None } else { Some("one_or_more_gets_failed".into()) },
        },
    );
    all_ok
}

/// What a batch of generated queries looks like. Calibration compares these
/// values with the profile.
#[derive(Debug, Default, Clone)]
pub struct MixStats {
    pub queries: u64,
    pub targeted: u64,
    pub searched: u64,
    pub reads: u64,
    pub large_reads: u64,
    pub bytes: u64,
    pub aggregation_reads: u64,
    pub aggregation_large_reads: u64,
}

impl MixStats {
    pub fn add(&mut self, q: &Query) {
        self.queries += 1;
        self.targeted += q.targeted as u64;
        self.searched += q.searched as u64;
        for r in &q.reads {
            self.reads += 1;
            self.bytes += r.len;
            let large = r.class == Class::Large;
            self.large_reads += large as u64;
            if q.aggregation {
                self.aggregation_reads += 1;
                self.aggregation_large_reads += large as u64;
            }
        }
    }

    pub fn fan_out(&self) -> f64 {
        self.targeted as f64 / self.queries.max(1) as f64
    }

    pub fn searched_share(&self) -> f64 {
        self.searched as f64 / self.targeted.max(1) as f64
    }

    pub fn gets_per_searched_split(&self) -> f64 {
        self.reads as f64 / self.searched.max(1) as f64
    }

    pub fn large_share(&self) -> f64 {
        self.large_reads as f64 / self.reads.max(1) as f64
    }

    pub fn bytes_per_get(&self) -> f64 {
        self.bytes as f64 / self.reads.max(1) as f64
    }

    /// Of all large reads, the share that aggregation queries made.
    pub fn aggregation_share_of_large(&self) -> f64 {
        self.aggregation_large_reads as f64 / self.large_reads.max(1) as f64
    }

    pub fn to_json(&self) -> serde_json::Value {
        json!({
            "queries": self.queries,
            "fan_out": self.fan_out(),
            "searched_share": self.searched_share(),
            "gets_per_searched_split": self.gets_per_searched_split(),
            "large_read_share": self.large_share(),
            "bytes_per_get": self.bytes_per_get(),
            "aggregation_share_of_large_reads": self.aggregation_share_of_large(),
        })
    }
}

/// Generate `queries` queries of one mix, and summarize them.
pub fn measure_mix(generator: &mut QueryGenerator, mix: Mix, queries: usize) -> MixStats {
    let mut stats = MixStats::default();
    for _ in 0..queries {
        stats.add(&generator.next(mix));
    }
    stats
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profile::test_profile;

    fn generator(tier: &str, seed: u64) -> (Profile, QueryGenerator) {
        let profile = test_profile(tier);
        let catalogue = Catalogue::tuned(&profile).unwrap();
        let generator = QueryGenerator::new(&profile, catalogue, seed);
        (profile, generator)
    }

    fn within(label: &str, got: f64, want: f64, tolerance: f64) {
        assert!((got - want).abs() <= want * tolerance, "{label}: got {got:.4}, profile says {want:.4}, tolerance {tolerance}");
    }

    #[test]
    fn the_request_mix_matches_the_profile_within_the_calibration_tolerance() {
        for tier in ["10TB", "100TB"] {
            let (p, mut g) = generator(tier, 1);
            let n = if tier == "10TB" { 3_000 } else { 400 };
            let tolerance = p.calibration_tolerance;
            let base = measure_mix(&mut g, Mix::Base, n);
            let burst = measure_mix(&mut g, Mix::Burst, n);
            let r = &p.reads;
            for (name, stats, share) in [("base", &base, r.base_large_share), ("burst", &burst, r.burst_large_share)] {
                within(&format!("{tier} {name} fan-out"), stats.fan_out(), p.fan_out_target, tolerance);
                within(&format!("{tier} {name} searched share"), stats.searched_share(), r.searched_share, tolerance);
                within(&format!("{tier} {name} GETs per searched split"), stats.gets_per_searched_split(), r.gets_per_searched_split as f64, tolerance);
                within(&format!("{tier} {name} large share"), stats.large_share(), share, tolerance);
                let kb = (1.0 - share) * r.small_bytes as f64 + share * r.large_bytes as f64;
                within(&format!("{tier} {name} bytes per GET"), stats.bytes_per_get(), kb, tolerance);
            }
        }
    }

    #[test]
    fn the_base_mix_reads_about_38_kb_and_the_burst_mix_about_half_a_megabyte() {
        let (_, mut g) = generator("10TB", 2);
        within("base bytes per GET", measure_mix(&mut g, Mix::Base, 3_000).bytes_per_get(), 38_000.0, 0.10);
        within("burst bytes per GET", measure_mix(&mut g, Mix::Burst, 3_000).bytes_per_get(), 520_000.0, 0.10);
    }

    #[test]
    fn the_average_query_rate_gives_the_average_get_rate_of_the_tier() {
        // About 8 queries per second x fan-out x searched share x GETs per split.
        for tier in ["10TB", "100TB"] {
            let (p, mut g) = generator(tier, 3);
            let stats = measure_mix(&mut g, Mix::Base, if tier == "10TB" { 3_000 } else { 400 });
            let gets_per_query = stats.reads as f64 / stats.queries as f64;
            within(&format!("{tier} GETs per second"), p.query_qps * gets_per_query, p.search.average_get_rate, 0.20);
        }
    }

    #[test]
    fn aggregation_queries_create_most_large_reads() {
        let (_, mut g) = generator("10TB", 4);
        let stats = measure_mix(&mut g, Mix::Base, 6_000);
        assert!(stats.aggregation_share_of_large() > 0.6, "aggregation made {:.0}% of the large reads", stats.aggregation_share_of_large() * 100.0);
        // The other families still read some large ranges, so the mix keeps its share.
        assert!(stats.aggregation_share_of_large() < 1.0);
    }

    #[test]
    fn the_burst_mix_caps_the_aggregation_share_at_every_read() {
        let (_, g) = generator("10TB", 5);
        let shares = g.large_shares(Mix::Burst);
        assert_eq!(shares, vec![shares[0], shares[0], 1.0], "aggregation reads large ranges every time, the others take the rest");
        let weighted = 0.5 * shares[0] + 0.3 * shares[1] + 0.2 * shares[2];
        assert!((weighted - 0.5).abs() < 1e-9, "the weighted share is the mix share, not {weighted}");
    }

    #[test]
    fn the_same_seed_gives_the_same_queries() {
        let (_, mut a) = generator("10TB", 99);
        let (_, mut b) = generator("10TB", 99);
        let (_, mut c) = generator("10TB", 100);
        let (qa, qb, qc) = (a.next(Mix::Base), b.next(Mix::Base), c.next(Mix::Base));
        let shape = |q: &Query| q.reads.iter().map(|r| (r.split, r.object, r.offset, r.len)).collect::<Vec<_>>();
        assert_eq!(shape(&qa), shape(&qb));
        assert_ne!(shape(&qa), shape(&qc));
    }

    #[test]
    fn every_read_stays_inside_its_object_and_every_split_is_a_targeted_one() {
        let (p, mut g) = generator("10TB", 6);
        for _ in 0..200 {
            let q = g.next(Mix::Burst);
            assert!(q.searched <= q.targeted);
            for r in &q.reads {
                assert!(r.object < p.dataset.objects);
                assert!(r.offset + r.len <= p.dataset.object_bytes);
                assert_eq!(r.offset % p.dataset.read_alignment_bytes, 0);
            }
            let splits: std::collections::HashSet<u64> = q.reads.iter().map(|r| r.split).collect();
            assert_eq!(splits.len(), q.searched, "each searched split gets reads");
        }
    }

    #[test]
    fn queries_differ_from_each_other() {
        let (_, mut g) = generator("10TB", 7);
        let windows: std::collections::HashSet<u64> = (0..200).map(|_| g.next(Mix::Base).window.0.to_bits()).collect();
        assert!(windows.len() > 190, "windows repeat: {} different in 200", windows.len());
    }
}
