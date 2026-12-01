//! The demand profile, as the engine reads it.
//!
//! `src/search_profile.py` loads `config/search_profiles/search-profile-v1.yaml`,
//! checks it, and sends this section on standard input. The engine never
//! reads the file, so the profile has one reader.

// The profile holds more values than the engine uses today. The projection and
// the report read the rest, and the validation keeps the whole section in step.
#![allow(dead_code)]

use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
pub struct Profile {
    pub name: String,
    pub tier: String,
    pub retention_s: f64,
    pub logical_split_bytes: u64,
    pub logical_splits: u64,
    pub multipart_threshold_bytes: u64,
    pub calibration_tolerance: f64,
    pub dataset: DatasetLayout,
    pub ingestion_space: IngestionSpace,
    pub reads: Reads,
    pub families: Vec<Family>,
    pub windows: Windows,
    pub fan_out_target: f64,
    pub query_qps: f64,
    pub search: SearchDemand,
    pub ingestion: IngestionDemand,
}

#[derive(Debug, Clone, Deserialize)]
pub struct DatasetLayout {
    pub objects: u64,
    pub object_bytes: u64,
    pub prefixes: u64,
    pub read_alignment_bytes: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct IngestionSpace {
    pub max_bytes: u64,
    pub read_pool_bytes: u64,
    pub object_ttl_s: f64,
    pub max_delete_wait_s: f64,
    pub commit_timeout_s: f64,
    pub delete_batch: usize,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Reads {
    pub small_bytes: u64,
    pub large_bytes: u64,
    pub size_jitter: f64,
    pub base_large_share: f64,
    pub burst_large_share: f64,
    pub overall_large_share: f64,
    pub searched_share: f64,
    pub gets_per_searched_split: u64,
    pub gets_per_searched_split_spread: u64,
    pub aggregation_large_read_weight: f64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Family {
    pub name: String,
    pub weight: f64,
    pub aggregation: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Windows {
    pub recent_share: f64,
    pub recent_window_s: f64,
    pub buckets: Vec<WindowBucket>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct WindowBucket {
    pub weight: f64,
    pub min_s: f64,
    pub max_s: f64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct SearchDemand {
    pub base_get_rate: f64,
    pub base_read_mb_s: f64,
    pub average_get_rate: f64,
    pub average_read_mb_s: f64,
    pub burst_read_mb_s: f64,
    pub peak_get_rate: f64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct IngestionDemand {
    pub indexer_put_rate: f64,
    pub indexer_put_bytes: u64,
    pub indexer_mb_s: f64,
    pub merge_get_rate: f64,
    pub merge_get_bytes: u64,
    pub merge_read_mb_s: f64,
    pub merge_put_rate: f64,
    pub merge_put_bytes: u64,
    pub merge_write_mb_s: f64,
    pub total_write_mb_s: f64,
    pub delete_objects_per_s: f64,
    pub peak_ratio: f64,
    pub peak_minutes: f64,
}

impl Profile {
    pub fn check(&self) -> Result<(), String> {
        let positive = |x: f64| x > 0.0;
        let d = &self.dataset;
        if d.objects == 0 || d.prefixes == 0 || d.read_alignment_bytes == 0 || d.object_bytes <= self.reads.large_bytes * 2 {
            return Err("the data set needs objects, prefixes and objects larger than two large reads".into());
        }
        if self.logical_splits == 0 || self.logical_split_bytes == 0 || !positive(self.retention_s) {
            return Err("the catalogue needs splits, a split size and a retention period".into());
        }
        if self.families.is_empty() || self.families.iter().any(|f| !positive(f.weight)) {
            return Err("every query family needs a positive weight".into());
        }
        if self.windows.buckets.is_empty()
            || self.windows.buckets.iter().any(|b| !positive(b.weight) || !positive(b.min_s) || b.max_s <= b.min_s || b.max_s > self.retention_s)
        {
            return Err("every window bucket needs a positive weight and a range inside the retention period".into());
        }
        let r = &self.reads;
        if r.small_bytes == 0 || r.large_bytes <= r.small_bytes || !(0.0..=1.0).contains(&r.size_jitter) {
            return Err("read sizes must be positive, and the jitter between 0 and 1".into());
        }
        if !(0.0..=1.0).contains(&r.base_large_share) || !(0.0..=1.0).contains(&r.burst_large_share) {
            return Err("large-read shares must be between 0 and 1".into());
        }
        if !positive(r.searched_share) || r.searched_share > 1.0 || r.gets_per_searched_split <= r.gets_per_searched_split_spread {
            return Err("the searched share and the GETs per split must be positive".into());
        }
        let i = &self.ingestion;
        if !positive(i.indexer_put_rate) || !positive(i.merge_put_rate) || !positive(i.merge_get_rate) || i.peak_ratio < 1.0 {
            return Err("ingestion rates must be positive, and the peak ratio at least 1".into());
        }
        if i.indexer_put_bytes == 0 || i.merge_get_bytes == 0 || i.merge_put_bytes == 0 {
            return Err("ingestion object sizes must be positive".into());
        }
        let s = &self.ingestion_space;
        if s.read_pool_bytes < i.merge_get_bytes || s.read_pool_bytes >= s.max_bytes || s.delete_batch == 0 {
            return Err("the read pool must hold at least one object and fit in the ingestion space".into());
        }
        if !positive(s.object_ttl_s) || s.object_ttl_s > s.max_delete_wait_s || !positive(s.commit_timeout_s) {
            return Err("ingestion objects must be deleted within the maximum wait".into());
        }
        Ok(())
    }
}

/// The minimal profile the unit tests use: the 10 TB/day tier of profile v1.
#[cfg(test)]
pub fn test_profile(tier: &str) -> Profile {
    let (fan_out, splits, search, ingestion) = match tier {
        "10TB" => (70.0, 1562u64, (2600.0, 100.0, 2900.0, 220.0, 3180.0, 9000.0), (1.3, 30.0, 1.3, 100.0, 0.13, 100.0, 130.0, 1.4, 3.5)),
        _ => (650.0, 15625u64, (25000.0, 950.0, 28000.0, 2700.0, 7420.0, 40000.0), (12.5, 300.0, 13.5, 1010.0, 1.3, 1010.0, 1310.0, 14.0, 2.0)),
    };
    Profile {
        name: "search-profile-v1".into(),
        tier: tier.into(),
        retention_s: 3.0 * 86400.0,
        logical_split_bytes: 4_000_000_000,
        logical_splits: splits,
        multipart_threshold_bytes: 134_217_728,
        calibration_tolerance: 0.20,
        dataset: DatasetLayout { objects: 17_600, object_bytes: 256_000_000, prefixes: 64, read_alignment_bytes: 4096 },
        ingestion_space: IngestionSpace {
            max_bytes: 490_000_000_000,
            read_pool_bytes: 150_000_000_000,
            object_ttl_s: 60.0,
            max_delete_wait_s: 300.0,
            commit_timeout_s: 60.0,
            delete_batch: 10,
        },
        reads: Reads {
            small_bytes: 28_000,
            large_bytes: 1_000_000,
            size_jitter: 0.5,
            base_large_share: 0.01,
            burst_large_share: 0.50,
            overall_large_share: 0.07,
            searched_share: 0.60,
            gets_per_searched_split: 9,
            gets_per_searched_split_spread: 2,
            aggregation_large_read_weight: 4.0,
        },
        families: vec![
            Family { name: "single_term_lookup".into(), weight: 0.5, aggregation: false },
            Family { name: "multi_term_phrase".into(), weight: 0.3, aggregation: false },
            Family { name: "timestamp_range_aggregation".into(), weight: 0.2, aggregation: true },
        ],
        windows: Windows {
            recent_share: 0.8,
            recent_window_s: 3600.0,
            buckets: vec![
                WindowBucket { weight: 0.50, min_s: 60.0, max_s: 900.0 },
                WindowBucket { weight: 0.30, min_s: 900.0, max_s: 3600.0 },
                WindowBucket { weight: 0.15, min_s: 3600.0, max_s: 21600.0 },
                WindowBucket { weight: 0.05, min_s: 21600.0, max_s: 86400.0 },
            ],
        },
        fan_out_target: fan_out,
        query_qps: 8.0,
        search: SearchDemand {
            base_get_rate: search.0,
            base_read_mb_s: search.1,
            average_get_rate: search.2,
            average_read_mb_s: search.3,
            burst_read_mb_s: search.4,
            peak_get_rate: search.5,
        },
        ingestion: IngestionDemand {
            indexer_put_rate: ingestion.0,
            indexer_put_bytes: 24_000_000,
            indexer_mb_s: ingestion.1,
            merge_get_rate: ingestion.2,
            merge_get_bytes: 75_000_000,
            merge_read_mb_s: ingestion.3,
            merge_put_rate: ingestion.4,
            merge_put_bytes: 800_000_000,
            merge_write_mb_s: ingestion.5,
            total_write_mb_s: ingestion.6,
            delete_objects_per_s: ingestion.7,
            peak_ratio: ingestion.8,
            peak_minutes: 15.0,
        },
    }
}
