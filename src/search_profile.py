"""The demand profile of the synthetic test: `search-profile-v1`.

The profile file in `config/search_profiles/` is the only source of the search
and ingestion demand. This module loads it, checks that its numbers agree with
each other, and builds the section that the load engine reads. The engine never
reads the file itself, so the profile has one reader only, as the tier model has.

A change to a value needs a new profile version, and a note on why it changed.
"""
from __future__ import annotations

import copy
import dataclasses
from pathlib import Path

import yaml

PROFILE_DIR = Path(__file__).resolve().parent.parent / "config" / "search_profiles"
DEFAULT_PROFILE = "search-profile-v1"

# The two tiers of the synthetic test.
TIERS = ("10TB", "100TB")

# Stated rate x size may differ from the stated bandwidth by this much. The
# profile rounds its rates and sizes, for example 1.3 PUTs/s x 24 MB = 31 MB/s,
# stated as 30 MB/s.
ARITHMETIC_TOLERANCE = 0.05


class ProfileError(ValueError):
    """The profile file is missing, or its numbers disagree."""


@dataclasses.dataclass(frozen=True)
class SearchProfile:
    name: str
    data: dict

    @property
    def constants(self) -> dict:
        return self.data["constants"]

    @property
    def tolerance(self) -> float:
        return self.constants["calibration_tolerance"]

    def tier(self, tier: str) -> dict:
        try:
            return self.data["tiers"][tier]
        except KeyError:
            raise ProfileError(
                f"The profile {self.name} has no tier {tier!r}. Known tiers: {', '.join(self.data['tiers'])}."
            ) from None

    # ---- sizes ----------------------------------------------------------

    @property
    def search_dataset_bytes(self) -> int:
        layout = self.data["search_dataset"]
        return layout["objects"] * layout["object_bytes"]

    @property
    def ingestion_space_bytes(self) -> int:
        return self.data["ingestion_space"]["max_bytes"]

    @property
    def storage_bytes(self) -> int:
        """The most the test stores at any time."""
        return self.search_dataset_bytes + self.ingestion_space_bytes

    def logical_bytes(self, tier: str) -> int:
        """What the tier would store in BYOC: raw volume / compression x retention."""
        c = self.constants
        raw = self.tier(tier)["raw_bytes_per_day"]
        return round(raw / c["compression"] * c["retention_days"])

    def logical_splits(self, tier: str) -> int:
        return round(self.logical_bytes(tier) / self.constants["logical_split_bytes"])

    # ---- the engine section ----------------------------------------------

    def engine_profile(self, tier: str) -> dict:
        """The profile section the load engine reads: common values plus one tier."""
        t = self.tier(tier)
        c = self.constants
        data = self.data
        return copy.deepcopy({
            "name": self.name,
            "tier": tier,
            "retention_s": c["retention_days"] * 86400,
            "logical_split_bytes": c["logical_split_bytes"],
            "logical_splits": self.logical_splits(tier),
            "multipart_threshold_bytes": c["multipart_threshold_bytes"],
            "calibration_tolerance": c["calibration_tolerance"],
            "dataset": data["search_dataset"],
            "ingestion_space": data["ingestion_space"],
            "reads": data["reads"],
            "families": data["families"],
            "windows": data["windows"],
            "fan_out_target": t["fan_out_target"],
            "searchers": t["searchers"],
            "query_qps": t["query_qps"],
            "search": t["search"],
            "ingestion": t["ingestion"],
        })


def load_profile(name: str = DEFAULT_PROFILE, directory: Path | None = None) -> SearchProfile:
    """Load a profile and check it. Raises ProfileError.

    `name` is a profile name in `config/search_profiles/`, or the path of a profile file.
    A profile file keeps its own `profile:` name, so a baseline measured with it cannot
    be used with another profile.
    """
    if name.endswith((".yaml", ".yml")) or "/" in name:
        path = Path(name)
    else:
        path = (directory or PROFILE_DIR) / f"{name}.yaml"
    if not path.is_file():
        raise ProfileError(f"The profile {name!r} does not exist. Expected the file {path}.")
    with open(path) as f:
        data = yaml.safe_load(f)
    profile = SearchProfile(name=data.get("profile", name), data=data)
    problems = check_profile(profile)
    if problems:
        raise ProfileError(
            f"The profile {name} disagrees with itself:\n  - " + "\n  - ".join(problems)
        )
    return profile


def _close(stated: float, computed: float, tolerance: float = ARITHMETIC_TOLERANCE) -> bool:
    return abs(computed - stated) <= tolerance * stated


def mean_read_bytes(reads: dict, large_share: float) -> float:
    """Average bytes per GET for a mix with this share of large reads."""
    return (1 - large_share) * reads["small_bytes"] + large_share * reads["large_bytes"]


def check_profile(profile: SearchProfile) -> list[str]:
    """Return what is wrong with the profile. An empty list means it is sound."""
    problems: list[str] = []
    data = profile.data
    c = profile.constants
    reads = data["reads"]

    # The test never stores more than the boundary.
    if profile.storage_bytes > c["max_storage_bytes"]:
        problems.append(
            f"The search data set and the ingestion space hold {profile.storage_bytes:,} bytes,"
            f" above the limit of {c['max_storage_bytes']:,}."
        )
    space = data["ingestion_space"]
    if space["read_pool_bytes"] >= space["max_bytes"]:
        problems.append("The merge read pool must be smaller than the ingestion space.")
    if space["object_ttl_s"] > space["max_delete_wait_s"]:
        problems.append("Ingestion objects must be deleted within max_delete_wait_s.")

    # The multipart rule: indexer PUTs are single PUTs, merge PUTs are multipart.
    threshold = c["multipart_threshold_bytes"]
    if data["search_dataset"]["object_bytes"] < threshold:
        problems.append("Search data set objects must reach the multipart threshold.")

    # Read mixes, against the production averages.
    overall = mean_read_bytes(reads, reads["overall_large_share"])
    if not 90_000 <= overall <= 110_000:
        problems.append(f"The overall mix reads {overall:,.0f} bytes per GET. Production is about 100 KB.")
    if not 0 < reads["base_large_share"] < reads["burst_large_share"] <= 1:
        problems.append("Large-read shares must grow from base to burst, and stay at or below 1.")

    families = data["families"]
    if not _close(1.0, sum(f["weight"] for f in families), 1e-9):
        problems.append("Query family weights must add up to 1.")
    if sum(1 for f in families if f["aggregation"]) != 1:
        problems.append("Exactly one query family must be the aggregation family.")
    buckets = data["windows"]["buckets"]
    if not _close(1.0, sum(b["weight"] for b in buckets), 1e-9):
        problems.append("Window bucket weights must add up to 1.")
    for b in buckets:
        if not 0 < b["min_s"] < b["max_s"] <= c["retention_days"] * 86400:
            problems.append(f"Window bucket {b} must fit inside the retention period.")

    for name in data["tiers"]:
        problems.extend(_check_tier(profile, name))
    return problems


def _check_tier(profile: SearchProfile, name: str) -> list[str]:
    problems: list[str] = []
    t = profile.tier(name)
    c = profile.constants
    reads = profile.data["reads"]
    s, i = t["search"], t["ingestion"]
    link = c["link_payload_mb_s"]

    def check(label, stated, computed):
        if not _close(stated, computed):
            problems.append(f"{name}: {label} is stated as {stated:g} but computes to {computed:,.1f}.")

    # Search: rate x mean read size = bandwidth. Bursts are capped by the searchers' network.
    check("base read bandwidth, MB/s", s["base_read_mb_s"],
          s["base_get_rate"] * mean_read_bytes(reads, reads["base_large_share"]) / 1e6)
    check("burst read bandwidth, MB/s", s["burst_read_mb_s"], t["searchers"]["count"] * link)
    if not s["base_get_rate"] <= s["average_get_rate"] <= s["peak_get_rate"]:
        problems.append(f"{name}: GET rates must grow from base to average to peak.")

    # Fan-out creates the search load, not the query rate.
    equivalent = (t["query_qps"] * t["fan_out_target"] * reads["searched_share"]
                  * reads["gets_per_searched_split"])
    check("average GET rate (qps x fan-out x searched share x GETs per split)",
          s["average_get_rate"], equivalent)

    # Ingestion: rate x size = bandwidth, and the writes add up.
    check("indexer write bandwidth, MB/s", i["indexer_mb_s"], i["indexer_put_rate"] * i["indexer_put_bytes"] / 1e6)
    check("merge read bandwidth, MB/s", i["merge_read_mb_s"], i["merge_get_rate"] * i["merge_get_bytes"] / 1e6)
    check("merge write bandwidth, MB/s", i["merge_write_mb_s"], i["merge_put_rate"] * i["merge_put_bytes"] / 1e6)
    check("total write bandwidth, MB/s", i["total_write_mb_s"], i["indexer_mb_s"] + i["merge_write_mb_s"])
    # Every object the engine writes is deleted again.
    check("deleted objects per second", i["delete_objects_per_s"], i["indexer_put_rate"] + i["merge_put_rate"])
    if i["indexer_put_bytes"] >= c["multipart_threshold_bytes"]:
        problems.append(f"{name}: indexer PUTs must stay below the multipart threshold.")
    if i["merge_put_bytes"] < c["multipart_threshold_bytes"]:
        problems.append(f"{name}: merge PUTs must reach the multipart threshold.")

    # Ingestion objects live ttl seconds, so the live bytes must fit in the space left by the read pool.
    # At the ingestion peak, only the indexer writes grow. Merges stay at their average rate.
    space = profile.data["ingestion_space"]
    peak_write_mb_s = i["indexer_mb_s"] * i["peak_ratio"] + i["merge_write_mb_s"]
    live = peak_write_mb_s * 1e6 * space["object_ttl_s"]
    room = space["max_bytes"] - space["read_pool_bytes"]
    if live > room:
        problems.append(
            f"{name}: objects written in {space['object_ttl_s']} s at the ingestion peak need {live:,.0f} bytes,"
            f" but the read pool leaves {room:,} bytes."
        )
    return problems
