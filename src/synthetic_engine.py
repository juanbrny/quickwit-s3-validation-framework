"""Run the synthetic test modes of the Rust load engine: `plan`, `build` and `ingest`.

The profile in `config/search_profiles/` holds the demand (`src/search_profile.py`).
This module turns it into engine settings, starts the engine, and returns the
engine summary. The stage runner, which chains the modes into stages S0 to S7,
uses these functions.

* `plan` sends no request. It calibrates the request generator against the profile.
* `build` writes the search data set (stage S1).
* `ingest` runs the ingestion load for a duration, at the average rate or the peak rate.
* `steps` runs open-loop search steps, with the ingestion load in the background if asked.
* `ceiling` measures the path to the store with large reads (stage S0).
"""
from __future__ import annotations

import dataclasses
import threading

from src.cleanup import run_prefix
from src.load_engine import EngineError, connection_settings, run_engine, storage_settings
from src.search_profile import SearchProfile

MODES = ("plan", "build", "ingest", "steps", "ceiling")

# BYOC splits a multipart upload into parts of 5 GiB. A merge output of 0.8 GB is
# one part, so the multipart path (create, one part, complete) still runs.
DEFAULT_PART_BYTES = 5 * 1024**3


def check_prefix(prefix: str) -> str:
    """Accept only `qwcert/<run id>` or a folder below it, as the cleanup requires."""
    parts = prefix.split("/")
    if len(parts) < 2 or parts[0] != "qwcert" or "" in parts or ".." in parts:
        raise ValueError(f"Refusing to write under {prefix!r}. Test objects live under qwcert/<run id>/.")
    run_prefix(parts[1])  # raises unless the second part is a run id
    return prefix


# The synthetic steps send thousands of requests at once. The flavor's own limit of
# concurrent requests (50 by default) would make the engine queue them.
SYNTHETIC_MAX_CONCURRENCY = 10_000

# One BYOC searcher sends at most this many S3 requests at once: `QW_S3_MAX_CONCURRENCY` in
# BYOC (`s3_max_concurrency_per_node` in the BYOC configuration). A cluster of N searchers sends
# N times as many. The engine caps its requests the same way, so it never holds more open
# connections than the real searchers would.
SEARCHER_CONCURRENCY = 10_000


def synthetic_settings(mode, profile: SearchProfile, tier, *, seed, out_dir, cfg=None, bucket=None,
                       prefix=None, part_bytes=DEFAULT_PART_BYTES, options=None,
                       engine_profile=None, steps=None, ingestion_profile=None, tier_profiles=None,
                       node_addresses=None, max_concurrency=None) -> dict:
    """The JSON document the engine reads on standard input.

    `engine_profile` replaces the profile section. Tests use it to shrink the object sizes.
    `steps`, `ingestion_profile` and `tier_profiles` are for the `steps` mode.
    `node_addresses` send every connection to those front-end nodes, keeping the host name.
    `max_concurrency` caps the requests in flight. The default suits the stages that are not searches.
    """
    if mode not in MODES:
        raise ValueError(f"Unknown mode {mode!r}. Expected one of {', '.join(MODES)}.")
    settings = {
        "mode": mode,
        "profile": engine_profile if engine_profile is not None else profile.engine_profile(tier),
        "seed": int(seed),
        "out_dir": str(out_dir),
        "options": dict(options or {}),
    }
    if steps:
        settings["steps"] = steps
    if ingestion_profile:
        settings["ingestion_profile"] = ingestion_profile
    if tier_profiles:
        settings["tier_profiles"] = tier_profiles
    if mode != "plan":
        if cfg is None or bucket is None or prefix is None:
            raise ValueError(f"The {mode} mode needs connection settings, a bucket and a prefix.")
        settings["connection"] = connection_settings(cfg, bucket, check_prefix(prefix))
        if node_addresses:
            settings["connection"]["node_addresses"] = list(node_addresses)
        wide = dataclasses.replace(cfg, max_concurrency=max_concurrency or max(cfg.max_concurrency, SYNTHETIC_MAX_CONCURRENCY))
        settings["storage"] = storage_settings(
            wide, settings["profile"]["multipart_threshold_bytes"], part_bytes
        )
    return settings


def run_synthetic(binary, settings, stop_event=None, on_started=None, keep=None) -> dict:
    """Run one mode to the end and return the engine summary."""
    return run_engine(binary, settings, stop_event or threading.Event(), on_started=on_started, keep=keep)


def run_plan(binary, profile: SearchProfile, tier, seed=1, queries=2000) -> dict:
    """Calibrate the request generator. Returns the plan: catalogue, mixes and checks."""
    settings = synthetic_settings("plan", profile, tier, seed=seed, out_dir="", options={"queries": queries})
    return run_synthetic(binary, settings)["plan"]


__all__ = ["EngineError", "MODES", "check_prefix", "run_plan", "run_synthetic", "synthetic_settings"]
