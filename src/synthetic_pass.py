"""The pass limits of the synthetic test, as pure functions of what the engine measured.

One rule applies to every operation (architecture section 6.4):

* **Latency:** at each step, the p99 is at most 1.10 times the worst hyperscaler p99 at that step.
* **Errors:** at most 0.1% after retries.
* **Throttling:** at most 1% sustained.
* **Keep-up:** at least 95% of the target in every complete 60-second window.
* **Consistency:** every read, list and delete after write appears within 30 seconds.

A step counts as a storage result only if the client was not the limit
(section 6.3). The stage runner calls `evaluate_search_step` after each step to
decide whether to go on. The report calls the same functions, so the stop rule
and the result cannot disagree.
"""
from __future__ import annotations

import json
import math
from pathlib import Path

LATENCY_FACTOR = 1.10
MAX_ERROR_RATE = 0.001
MAX_THROTTLE_RATE = 0.01
MIN_KEEP_UP = 0.95
WINDOW_S = 60
MIN_SAMPLES = 100  # fewer requests give no p99 worth grading
# A slow operation, such as a merge write at 0.13 per second, completes about 8 times in 60 seconds.
# Counts that small swing by 12% between windows, even for a perfect store. So a window holds at
# least this many expected operations: 60 seconds for fast operations, longer for slow ones.
MIN_EXPECTED_PER_WINDOW = 40
# Objects are deleted this long after their write: their lifetime, plus the seconds a batch waits.
DELETE_LAG_S = 75

CLIENT_CPU_MAX_PCT = 80.0
LINK_PAYLOAD_MB_S = 1060.0
LINK_TOLERANCE = 1.02  # the engine counts payload bytes, and rounds the seconds
SCHEDULE_LAG_MAX_S = 0.25  # the engine started its queries this late: it fell behind

SEARCH_OPS = ("get_range_small", "get_range_large")
# Ingestion is graded by what an operation does, not by how the flavor sends it. A flavor with no
# multipart upload sends a merge write as one PUT of 0.8 GB, and a flavor with no bulk delete sends
# one request for each key. Grading by request type would mix those PUTs with the 24 MB indexer
# PUTs, and would compare a merge write with nothing.
INGESTION_ROLES = ("indexer_put", "merge_put", "merge_get", "delete")


def role_of(row: dict) -> str | None:
    """The role of one result row of the ingestion load, from the worker that sent it."""
    worker, op = row.get("worker", ""), row.get("op")
    if worker.startswith("indexer"):
        return "indexer_put"
    if worker == "merger":
        return "merge_get" if op == "get_object_full" else "merge_put"
    if worker == "gc":
        return "delete"
    return None


def limit_for(baselines: list[dict], key: str, op: str) -> float | None:
    """The latency limit of one operation at one step: 1.10 x the worst hyperscaler p99.

    `key` names the step or the soak. A step that a baseline did not run gives
    no limit: the pass limits use only the common steps.
    """
    values = [b["p99_s"][key][op] for b in baselines if op in b.get("p99_s", {}).get(key, {})]
    return LATENCY_FACTOR * max(values) if values else None


def windows(series: list[float], size: int = WINDOW_S) -> list[list[float]]:
    """The complete windows of a per-second series. A series shorter than one window is one window."""
    if len(series) < size:
        return [list(series)] if series else []
    return [series[i:i + size] for i in range(0, len(series) - size + 1, size)]


def _column(per_second: list[list[int]], index: int, seconds: int) -> list[int]:
    return [row[index] for row in per_second[:seconds]]


def client_limited(step: dict) -> list[str]:
    """Why the client, not the store, may have set the result of a step. Empty if it did not."""
    client = step.get("client", {})
    reasons = []
    if client.get("cpu_mean_pct", 0) > CLIENT_CPU_MAX_PCT:
        reasons.append(f"client CPU averaged {client['cpu_mean_pct']:.0f}%, above {CLIENT_CPU_MAX_PCT:.0f}%")
    for key, label in (("rx_mean_mb_s", "receive"), ("tx_mean_mb_s", "send")):
        if client.get(key, 0) > LINK_PAYLOAD_MB_S * LINK_TOLERANCE:
            reasons.append(f"client {label} averaged {client[key]:.0f} MB/s, above {LINK_PAYLOAD_MB_S:.0f}")
    if step.get("schedule_lag_p99_s", 0) > SCHEDULE_LAG_MAX_S:
        reasons.append(f"the engine started queries {step['schedule_lag_p99_s']:.2f} s late")
    return reasons


def load_seconds(step: dict) -> int:
    """The whole seconds in which the step sent load. The partial second at the end is left out."""
    return max(1, int(step["load_seconds"]))


def _keep_up(step: dict) -> dict:
    """The lowest share of the target that any complete 60-second window reached."""
    target = step["target"]
    ops = step["ops"]
    seconds = load_seconds(step)
    by_bytes = target.get("mb_per_s") is not None
    if by_bytes:
        rate = target["mb_per_s"] * 1e6
        series = [a + b for a, b in zip(_column(ops["get_range_small"]["per_second"], 3, seconds),
                                          _column(ops["get_range_large"]["per_second"], 3, seconds))]
    else:
        rate = target["gets_per_s"]
        series = step["completed_reads_per_second"][:seconds]
    if target.get("pattern"):
        # A pattern is on for part of the time. Compare the whole step with the time it was on.
        active = max(step["active_seconds"], 1e-9)
        return {"lowest": sum(series) / (rate * active), "windows": 1}
    shares = [sum(w) / (rate * len(w)) for w in windows(series)]
    return {"lowest": min(shares) if shares else 0.0, "windows": len(shares)}


def _sustained_throttle(op: dict, seconds: int) -> float:
    per_second = op["per_second"][:seconds]
    shares = []
    for w in windows(per_second):
        requests = sum(row[0] for row in w)
        shares.append(sum(row[2] for row in w) / requests if requests else 0.0)
    return max(shares) if shares else 0.0


def evaluate_search_step(step: dict, limits: dict[str, float | None] | None = None) -> dict:
    """Grade one search step. `limits` maps an operation to its p99 limit in seconds.

    Returns the grade. `passed` is None when the client was the limit: the step is not a
    storage result. `stop` holds the reason to stop the steps, or None.
    """
    limits = limits or {}
    seconds = load_seconds(step)
    failures: list[str] = []
    ops = {}
    for name in SEARCH_OPS:
        op = step["ops"][name]
        requests, failed = op["requests"], op["failed"]
        error_rate = failed / requests if requests else 0.0
        throttle = _sustained_throttle(op, seconds)
        p99, limit = op["p99_s"], limits.get(name)
        if limit is None or p99 is None or requests < MIN_SAMPLES:
            latency = "unverified"
        else:
            latency = "pass" if p99 <= limit else "fail"
        ops[name] = {"requests": requests, "error_rate": error_rate, "sustained_throttle": throttle,
                     "p99_s": p99, "limit_s": limit, "latency": latency}
        if error_rate > MAX_ERROR_RATE:
            failures.append(f"{name}: {error_rate:.2%} of requests failed, above {MAX_ERROR_RATE:.1%}")
        if throttle > MAX_THROTTLE_RATE:
            failures.append(f"{name}: {throttle:.1%} of requests were throttled, above {MAX_THROTTLE_RATE:.0%}")
        if latency == "fail":
            failures.append(f"{name}: p99 {p99 * 1000:.0f} ms, above the limit of {limit * 1000:.0f} ms")
    keep_up = _keep_up(step)
    if keep_up["lowest"] < MIN_KEEP_UP:
        failures.append(f"keep-up: the store served {keep_up['lowest']:.0%} of the target in the weakest window, below {MIN_KEEP_UP:.0%}")
    if step.get("queries_skipped_backlog"):
        failures.append(f"{step['queries_skipped_backlog']} queries were skipped because too many reads were waiting")
    limited = client_limited(step)
    stop = None
    passed: bool | None
    if limited:
        passed, stop = None, "the client became the limit: " + "; ".join(limited)
    elif failures:
        passed, stop = False, "a pass limit broke: " + failures[0]
    else:
        passed = True
    return {"name": step["name"], "passed": passed, "failures": failures, "client_limited": limited,
            "keep_up": keep_up, "ops": ops, "stop": stop,
            "unverified_latency": any(o["latency"] == "unverified" for o in ops.values())}


# ---- ingestion: graded from the result rows -----------------------------------

def read_rows(path: Path) -> list[dict]:
    path = Path(path)
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text().splitlines() if line.strip()]


def percentile(values: list[float], pct: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    rank = max(1, min(len(ordered), -(-len(ordered) * pct // 100)))
    return ordered[int(rank) - 1]


def _is_throttle(code) -> bool:
    return code in {"SlowDown", "503", "429", "RequestLimitExceeded", "Throttling", "ThrottlingException"}


def ingestion_ops(rows: list[dict]) -> dict[str, dict]:
    """Requests, failures, throttles and the p50, p95 and p99 of each ingestion operation."""
    out: dict[str, dict] = {}
    for op in INGESTION_ROLES:
        mine = [r for r in rows if role_of(r) == op]
        if not mine:
            continue
        good = [r["latency_s"] for r in mine if r["ok"]]
        out[op] = {
            "requests": len(mine),
            "failed": sum(1 for r in mine if not r["ok"]),
            "throttled": sum(1 for r in mine if _is_throttle(r.get("error"))),
            "bytes": sum(r["bytes"] for r in mine if r["ok"]),
            "p50_s": percentile(good, 50), "p95_s": percentile(good, 95), "p99_s": percentile(good, 99),
        }
    return out


def window_for(rate: float) -> int:
    """Seconds of a keep-up window for an operation at this rate: 60, or longer for a slow operation."""
    return max(WINDOW_S, math.ceil(MIN_EXPECTED_PER_WINDOW / rate)) if rate > 0 else WINDOW_S


def _rate_windows(rows: list[dict], role: str, start: float, seconds: float, window: int = WINDOW_S) -> list[int]:
    """Completed requests of one role in each complete window."""
    count = int(seconds // window)
    if count == 0:
        return [sum(1 for r in rows if role_of(r) == role and r["ok"])]
    buckets = [0] * count
    for r in rows:
        if role_of(r) == role and r["ok"]:
            index = int((r["ts"] - start) // window)
            if 0 <= index < count:
                buckets[index] += 1
    return buckets


def evaluate_ingestion(rows: list[dict], summary: dict, start_epoch: float, limits: dict[str, float | None] | None = None) -> dict:
    """Grade the ingestion load of one soak: errors, throttling, keep-up and latency of each operation.

    `summary` is the engine's ingestion summary. Its `target` holds the rates the engine aimed at.
    """
    limits = limits or {}
    seconds = summary.get("measurement_duration_s", 0.0)
    target = summary["target"]
    ops = ingestion_ops(rows)
    failures: list[str] = []
    for name, op in ops.items():
        rate = op["failed"] / op["requests"] if op["requests"] else 0.0
        throttle = op["throttled"] / op["requests"] if op["requests"] else 0.0
        limit = limits.get(name)
        op["error_rate"], op["throttle_rate"], op["limit_s"] = rate, throttle, limit
        if limit is None or op["p99_s"] is None or op["requests"] < 10:
            op["latency"] = "unverified"
        else:
            op["latency"] = "pass" if op["p99_s"] <= limit else "fail"
        if rate > MAX_ERROR_RATE:
            failures.append(f"{name}: {rate:.2%} of requests failed, above {MAX_ERROR_RATE:.1%}")
        if throttle > MAX_THROTTLE_RATE:
            failures.append(f"{name}: {throttle:.1%} of requests were throttled, above {MAX_THROTTLE_RATE:.0%}")
        if op["latency"] == "fail":
            failures.append(f"{name}: p99 {op['p99_s'] * 1000:.0f} ms, above the limit of {limit * 1000:.0f} ms")
    # Keep-up: writes, merge reads and deletes, against the rates the engine aimed at.
    wanted = {"indexer_put": target["indexer_put_rate"], "merge_put": target["merge_put_rate"],
              "merge_get": target["merge_get_rate"]}
    # The reads of a merge come as a group of about 10. A 60-second window holds 7 or 8 merges, so its
    # count swings by 13% for a perfect store. The reads are counted over the same window as the merges.
    cadence = {"merge_get": target["merge_put_rate"]}
    keep_up = {}
    for op, rate in wanted.items():
        window = window_for(cadence.get(op, rate))
        shares = [n / (rate * min(window, seconds or window)) for n in _rate_windows(rows, op, start_epoch, seconds, window)]
        keep_up[op] = min(shares) if shares else 0.0
        if keep_up[op] < MIN_KEEP_UP:
            failures.append(f"keep-up: {op} reached {keep_up[op]:.0%} of its target in the weakest window, below {MIN_KEEP_UP:.0%}")
    deleted = summary.get("deleted_objects", 0)
    # An object is deleted DELETE_LAG_S after its write, so the last 75 seconds are still waiting.
    expected_deleted = target["delete_objects_per_s"] * max(0.0, seconds - DELETE_LAG_S)
    delete_share = deleted / expected_deleted if expected_deleted else 1.0
    if seconds > 3 * 60 and delete_share < MIN_KEEP_UP * 0.9:
        failures.append(f"keep-up: only {delete_share:.0%} of the objects were deleted")
    for key, label in (("indexer_puts_skipped_for_space", "indexer writes"), ("merges_skipped_for_space", "merge writes")):
        if summary.get(key):
            failures.append(f"{label} were skipped because the ingestion space was full ({summary[key]} times)")
    if summary.get("merges_skipped_backlog"):
        failures.append(f"{summary['merges_skipped_backlog']} merges were skipped because too many were waiting")
    if summary.get("delete_failures"):
        failures.append(f"{summary['delete_failures']} bulk delete requests failed")
    return {"passed": not failures, "failures": failures, "ops": ops, "keep_up": keep_up,
            "delete_share": delete_share, "max_delete_age_s": summary.get("max_delete_age_s"),
            "peak_live_bytes": summary.get("peak_live_bytes"), "space_budget_bytes": summary.get("space_budget_bytes")}


def evaluate_consistency(rows: list[dict]) -> dict:
    """Read, list and delete after write: every probe must succeed within the deadline."""
    probes = {}
    for r in rows:
        kind = probes.setdefault(r["probe"], {"probes": 0, "failed": 0})
        kind["probes"] += 1
        kind["failed"] += 0 if r.get("success") else 1
    total = sum(p["probes"] for p in probes.values())
    failed = sum(p["failed"] for p in probes.values())
    return {"passed": bool(total) and failed == 0, "probes": total, "failed": failed, "by_kind": probes}
