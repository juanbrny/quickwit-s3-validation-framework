//! The search data set layout, the logical catalogue and the hash mapping.
//!
//! The test stores about 4.5 TB, but a tier would store 6 TB or 63 TB. So a
//! search reads a *logical* data set, which exists only as a catalogue of
//! splits with time ranges. A hash maps each logical read to a physical
//! object and offset. The same logical range always maps to the same
//! physical range, so reads spread over the whole data set the way the real
//! reads would.
//!
//! Fan-out always comes from the catalogue, never from the physical objects.
//! The split time ranges are tuned, once, so that the mean fan-out of the
//! window mix equals the fan-out target of the tier.

use crate::profile::{DatasetLayout, Profile, Windows};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::ops::Range;

/// The seed of the tuning run. Fixed, so the catalogue is the same every time.
const TUNING_SEED: u64 = 0x5EA2_C4F1;
const TUNING_WINDOWS: usize = 20_000;

/// A strong 64-bit mixer (the finalizer of splitmix64). It is stable across
/// versions and platforms, unlike the hashers of the standard library.
pub fn mix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// The physical search data set: `objects` objects over `prefixes` key prefixes.
#[derive(Debug, Clone)]
pub struct Layout {
    pub objects: u64,
    pub object_bytes: u64,
    pub prefixes: u64,
    pub alignment: u64,
}

impl Layout {
    pub fn new(d: &DatasetLayout) -> Self {
        Layout { objects: d.objects, object_bytes: d.object_bytes, prefixes: d.prefixes, alignment: d.read_alignment_bytes }
    }

    /// The key of one object. It always lives under the run prefix.
    pub fn key(&self, run_prefix: &str, object: u64) -> String {
        format!("{run_prefix}/search/p{:02}/o{object:05}.dat", object % self.prefixes)
    }

    /// Map a logical read to a physical object and offset. The offset is
    /// aligned to the read alignment (4 KB), and the read fits in the object.
    pub fn locate(&self, split: u64, logical_offset: u64, len: u64) -> (u64, u64) {
        debug_assert!(len <= self.object_bytes);
        let h = mix64(split.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ mix64(logical_offset));
        let object = h % self.objects;
        let slots = (self.object_bytes - len) / self.alignment + 1;
        let offset = (mix64(h ^ 0xD1B5_4A32_D192_ED03) % slots) * self.alignment;
        (object, offset)
    }
}

/// The logical data set: `splits` splits spread over the retention period.
/// Split `i` starts at `i x spacing` and covers `span` seconds.
#[derive(Debug, Clone)]
pub struct Catalogue {
    pub splits: u64,
    pub retention_s: f64,
    pub spacing_s: f64,
    pub span_s: f64,
    pub split_bytes: u64,
}

impl Catalogue {
    pub fn new(splits: u64, retention_s: f64, split_bytes: u64, span_s: f64) -> Self {
        Catalogue { splits, retention_s, spacing_s: retention_s / splits as f64, span_s, split_bytes }
    }

    /// The splits whose time range overlaps the window `[start, end)`.
    pub fn targeted(&self, start: f64, end: f64) -> Range<u64> {
        let first = ((start - self.span_s) / self.spacing_s).floor() + 1.0;
        let first = if first < 0.0 { 0 } else { first as u64 };
        let last = ((end / self.spacing_s).ceil().max(0.0) as u64).min(self.splits);
        if first >= last { 0..0 } else { first..last }
    }

    /// Tune the span of the splits so that the mean fan-out of the window mix
    /// equals the fan-out target of the profile.
    pub fn tuned(profile: &Profile) -> Result<Catalogue, String> {
        let base = Catalogue::new(profile.logical_splits, profile.retention_s, profile.logical_split_bytes, 0.0);
        let mut rng = StdRng::seed_from_u64(TUNING_SEED);
        let windows: Vec<(f64, f64)> =
            (0..TUNING_WINDOWS).map(|_| sample_window(&mut rng, &profile.windows, profile.retention_s)).collect();
        let mean = |span_s: f64| {
            let c = Catalogue { span_s, ..base.clone() };
            windows.iter().map(|&(a, b)| c.targeted(a, b).count() as f64).sum::<f64>() / windows.len() as f64
        };
        let target = profile.fan_out_target;
        let (mut low, mut high) = (0.0, profile.retention_s);
        if mean(low) > target {
            return Err(format!("the window mix already reaches a fan-out of {:.0}, above the target of {target}", mean(low)));
        }
        if mean(high) < target {
            return Err(format!("no split span reaches the fan-out target of {target}; the most is {:.0}", mean(high)));
        }
        for _ in 0..60 {
            let middle = (low + high) / 2.0;
            if mean(middle) < target { low = middle } else { high = middle }
        }
        Ok(Catalogue { span_s: (low + high) / 2.0, ..base })
    }
}

/// Draw one query window `(start, end)`, in seconds from the start of the
/// retention period. The newest data sits at `retention_s`.
pub fn sample_window(rng: &mut StdRng, windows: &Windows, retention_s: f64) -> (f64, f64) {
    let total: f64 = windows.buckets.iter().map(|b| b.weight).sum();
    let mut point = rng.random_range(0.0..total);
    let mut bucket = &windows.buckets[windows.buckets.len() - 1];
    for b in &windows.buckets {
        if point < b.weight {
            bucket = b;
            break;
        }
        point -= b.weight;
    }
    // Log-uniform inside the bucket.
    let length = (bucket.min_s.ln() + rng.random_range(0.0..1.0) * (bucket.max_s.ln() - bucket.min_s.ln())).exp();
    let end = if rng.random_bool(windows.recent_share) {
        retention_s - rng.random_range(0.0..windows.recent_window_s)
    } else {
        rng.random_range(0.0..retention_s)
    };
    let end = end.max(length);
    ((end - length).max(0.0), end)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profile::test_profile;
    use std::collections::{HashMap, HashSet};

    #[test]
    fn a_logical_read_always_maps_to_the_same_physical_read() {
        let layout = Layout::new(&test_profile("10TB").dataset);
        assert_eq!(layout.locate(7, 4096 * 99, 28_000), layout.locate(7, 4096 * 99, 28_000));
        assert_ne!(layout.locate(7, 4096 * 99, 28_000), layout.locate(8, 4096 * 99, 28_000));
    }

    #[test]
    fn a_physical_read_is_aligned_and_inside_its_object() {
        let layout = Layout::new(&test_profile("10TB").dataset);
        for split in 0..2_000u64 {
            for len in [28_000u64, 1_500_000] {
                let (object, offset) = layout.locate(split, split * 4096, len);
                assert!(object < layout.objects);
                assert_eq!(offset % layout.alignment, 0);
                assert!(offset + len <= layout.object_bytes, "read of {len} at {offset} leaves the object");
            }
        }
    }

    #[test]
    fn reads_spread_over_every_object_and_the_whole_object() {
        let layout = Layout::new(&test_profile("10TB").dataset);
        let mut per_object: HashMap<u64, u32> = HashMap::new();
        let mut highest = 0u64;
        for n in 0..1_000_000u64 {
            let (object, offset) = layout.locate(n % 1562, (n / 1562) * 4096, 28_000);
            *per_object.entry(object).or_default() += 1;
            highest = highest.max(offset);
        }
        assert_eq!(per_object.len() as u64, layout.objects, "every object is read");
        let mean = 1_000_000.0 / layout.objects as f64;
        // Reads per object follow a Poisson spread: a standard deviation of sqrt(mean).
        // Among 17,600 objects, the extremes sit about 4 deviations out. 6 would mean a bad hash.
        let spread = 6.0 * mean.sqrt();
        let worst = *per_object.values().max().unwrap() as f64;
        let least = *per_object.values().min().unwrap() as f64;
        assert!(worst < mean + spread, "the busiest object takes {worst} reads, the mean is {mean:.1}");
        assert!(least > mean - spread, "the quietest object takes {least} reads, the mean is {mean:.1}");
        assert!(highest > layout.object_bytes * 99 / 100, "reads reach the end of the objects");
    }

    #[test]
    fn the_data_set_spreads_over_the_prefixes_and_stays_under_the_run_prefix() {
        let layout = Layout::new(&test_profile("10TB").dataset);
        let run = "qwcert/0123456789abcdef0123456789abcdef";
        let mut per_prefix: HashMap<String, u32> = HashMap::new();
        let mut keys = HashSet::new();
        for o in 0..layout.objects {
            let key = layout.key(run, o);
            assert!(key.starts_with(&format!("{run}/search/p")));
            let folder = key.rsplit_once('/').unwrap().0.to_string();
            *per_prefix.entry(folder).or_default() += 1;
            assert!(keys.insert(key), "keys are unique");
        }
        assert_eq!(per_prefix.len(), 64);
        assert!(per_prefix.values().all(|&n| n == 275), "17,600 objects over 64 prefixes is 275 each");
    }

    #[test]
    fn the_data_set_is_about_4_5_tb_and_the_whole_test_stays_under_5_tb() {
        let p = test_profile("10TB");
        let search = p.dataset.objects * p.dataset.object_bytes;
        assert!((4.4e12..4.6e12).contains(&(search as f64)), "search data set is {search} bytes");
        assert!(search + p.ingestion_space.max_bytes <= 5_000_000_000_000);
    }

    #[test]
    fn targeted_splits_are_the_ones_whose_time_range_overlaps_the_window() {
        // 10 splits, one per 100 s, each covering 250 s.
        let c = Catalogue::new(10, 1000.0, 1, 250.0);
        // Split i covers [100 i, 100 i + 250).
        assert_eq!(c.targeted(500.0, 600.0), 3..6, "splits 3 (ends 550), 4 and 5 overlap; 6 starts at 600");
        assert_eq!(c.targeted(0.0, 50.0), 0..1);
        assert_eq!(c.targeted(990.0, 1000.0), 8..10, "the newest splits");
        assert!(c.targeted(2000.0, 2100.0).is_empty(), "a window after the data targets nothing");
    }

    #[test]
    fn the_catalogue_reproduces_the_fan_out_target_of_each_tier() {
        for tier in ["10TB", "100TB"] {
            let p = test_profile(tier);
            let c = Catalogue::tuned(&p).expect("tuning works");
            // Measure with another seed than the tuning run.
            let mut rng = StdRng::seed_from_u64(42);
            let n = 50_000;
            let mean = (0..n)
                .map(|_| {
                    let (a, b) = sample_window(&mut rng, &p.windows, p.retention_s);
                    c.targeted(a, b).count() as f64
                })
                .sum::<f64>()
                / n as f64;
            assert!((mean - p.fan_out_target).abs() / p.fan_out_target < 0.05, "{tier}: fan-out {mean:.1}, target {}", p.fan_out_target);
        }
    }

    #[test]
    fn the_logical_data_set_has_the_size_of_the_tier() {
        let c = Catalogue::tuned(&test_profile("100TB")).unwrap();
        let logical = c.splits * c.split_bytes;
        assert!((62.0e12..64.0e12).contains(&(logical as f64)), "100 TB/day keeps about 63 TB, not {logical}");
    }

    #[test]
    fn a_target_that_no_span_reaches_is_refused() {
        let mut p = test_profile("10TB");
        p.fan_out_target = 1_000_000.0;
        assert!(Catalogue::tuned(&p).unwrap_err().contains("no split span"));
        p.fan_out_target = 0.0001;
        assert!(Catalogue::tuned(&p).unwrap_err().contains("already reaches"));
    }
}
