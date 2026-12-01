"""Hyperscaler baselines for the synthetic test: AWS S3 and Google Cloud Storage.

A baseline is the same stages and steps, run against a hyperscaler from a client
in the same region as the storage, without the node probe (S5). Its p99 latency
at each step sets the limit of the vendor at that step: 1.10 times the worst
hyperscaler p99. The limits use only the steps that every baseline ran.

A baseline file holds the p99 of each operation at each step, the run ID, the
date, the region and the machine size. It holds no object names and no keys.
Baselines are measured again every six months, or when a provider changes its
service.

Google Cloud Storage uses its S3-compatible XML (Extensible Markup Language) API
with HMAC keys. If it does not support an S3 operation, the framework uses its
existing fallback. For example, it sends single deletes instead of bulk deletes.
"""
from __future__ import annotations

import datetime
import json
from pathlib import Path

PROVIDERS = {
    "aws": {"flavor": "aws", "endpoint": "https://s3.{region}.amazonaws.com", "name": "AWS S3"},
    "gcs": {"flavor": "gcs", "endpoint": "https://storage.googleapis.com", "name": "Google Cloud Storage"},
}
SCHEMA = 1
REVIEW_DAYS = 183  # about six months


class BaselineError(ValueError):
    pass


def provider_endpoint(provider: str, region: str) -> str:
    return PROVIDERS[provider]["endpoint"].format(region=region)


def p99_by_step(results: dict) -> dict[str, dict[str, float]]:
    """The p99 of each operation at each step, from the results of one client."""
    out: dict[str, dict[str, float]] = {}
    stages = results.get("stages", {})

    def add_search(entry):
        step = entry["step"]
        out[step["name"]] = {op: step["ops"][op]["p99_s"] for op in ("get_range_small", "get_range_large")
                             if step["ops"][op]["p99_s"] is not None and step["ops"][op]["requests"] >= 100}

    for stage in ("s3", "s4"):  # S5 is never run on a baseline
        for entry in stages.get(stage, {}).get("steps", []):
            add_search(entry)
    for part in stages.get("s6", {}).get("parts", []):
        if part.get("search"):
            add_search(part["search"])
        if part.get("ingestion"):
            out[part["name"]] = {op: v["p99_s"] for op, v in part["ingestion"]["ops"].items() if v["p99_s"] is not None and v["requests"] >= 10}
    s7 = stages.get("s7")
    if s7:
        add_search(s7["search"])
        out[f"s7-{s7['tier']}"] = {op: v["p99_s"] for op, v in s7["ingestion"]["ops"].items() if v["p99_s"] is not None and v["requests"] >= 10}
    return {step: ops for step, ops in out.items() if ops}


def make_baseline(results: dict, *, provider: str, region: str, run_id: str, machine: str, profile: str,
                  date: str | None = None) -> dict:
    """Build the baseline file from the results of a run against a hyperscaler."""
    if provider not in PROVIDERS:
        raise BaselineError(f"The provider {provider!r} must be one of: {', '.join(PROVIDERS)}.")
    if results.get("stopped_at"):
        raise BaselineError(f"The baseline run stopped at {results['stopped_at'].upper()}, so it measured nothing.")
    if "s5" in results.get("stages", {}) and "skipped" not in results["stages"]["s5"]:
        raise BaselineError("A baseline runs without the node probe (S5).")
    steps = p99_by_step(results)
    if not steps:
        raise BaselineError("The run holds no step with enough requests for a p99.")
    return {"schema": SCHEMA, "provider": provider, "name": PROVIDERS[provider]["name"], "region": region, "run_id": run_id,
            "machine": machine, "profile": profile, "clients": results.get("clients", 1),
            "date": date or datetime.date.today().isoformat(), "p99_s": steps}


def save_baseline(baseline: dict, path) -> Path:
    path = Path(path)
    path.write_text(json.dumps(baseline, indent=2))
    return path


def check_baseline(baseline: dict, profile: str | None = None, today: datetime.date | None = None) -> list[str]:
    """What is wrong with a baseline file. An empty list means it can set limits."""
    problems = []
    for key in ("provider", "region", "run_id", "date", "machine", "p99_s"):
        if not baseline.get(key):
            problems.append(f"The baseline has no {key}.")
    if baseline.get("provider") not in PROVIDERS:
        problems.append(f"The provider {baseline.get('provider')!r} is not AWS S3 or Google Cloud Storage.")
    if profile and baseline.get("profile") not in (None, profile):
        problems.append(f"The baseline was measured with {baseline.get('profile')}, not {profile}.")
    for step, ops in (baseline.get("p99_s") or {}).items():
        if any(not isinstance(v, (int, float)) or v <= 0 for v in ops.values()):
            problems.append(f"The step {step} holds a p99 that is not a positive number.")
    try:
        age = ((today or datetime.date.today()) - datetime.date.fromisoformat(str(baseline.get("date")))).days
        if age > REVIEW_DAYS:
            problems.append(f"The baseline is {age} days old. Measure it again every six months.")
    except ValueError:
        problems.append("The baseline date is not a date like 2026-11-25.")
    return problems


def load_baselines(paths, profile: str | None = None, strict_age: bool = False) -> list[dict]:
    """Read baseline files. A file that cannot set limits is an error, except for its age."""
    out = []
    for path in paths:
        baseline = json.loads(Path(path).read_text())
        problems = check_baseline(baseline, profile)
        hard = [p for p in problems if "days old" not in p or strict_age]
        if hard:
            raise BaselineError(f"{path}: " + " ".join(hard))
        baseline["warnings"] = [p for p in problems if "days old" in p]
        out.append(baseline)
    return out
