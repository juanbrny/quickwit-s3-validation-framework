"""The report of the synthetic test: demand, measured values, projection, result and flags.

Every value in the report has one label: **measured**, **projected** or **not verified**
(architecture rule 4). The test measures what fits in two 10 GbE clients and 5 TB. It
projects the rest with a fixed formula (section 7), and it prints the assumptions.

The result of a tier is one of:

* **FIT:** every measured check passes, and every projected check fits.
* **NO FIT:** a measured check fails, or a projected check does not fit. The report names the check and the nodes needed.
* **NOT VERIFIED:** the measured checks pass, but evidence is missing, for example the node probe or a hyperscaler baseline.

The flags are always shown. They never change the result.
"""
from __future__ import annotations

import copy
import datetime
import html
import json
import math
from pathlib import Path

import yaml

from src import synthetic_pass as passing
from src.search_profile import SearchProfile
from src.synthetic_stages import TIERS

SCHEMA = 1

MEASURED, PROJECTED, NOT_VERIFIED = "measured", "projected", "not verified"
PASS, FAIL, FIT, NO_FIT, UNVERIFIED = "pass", "fail", "fit", "no fit", "not verified"
FIT_RESULT, NO_FIT_RESULT, NOT_VERIFIED_RESULT = "FIT", "NO FIT", "NOT VERIFIED"

USABLE_SHARE = 0.85  # the payload share of a link, and the most of a node line rate that counts
DRIVE_MB_S = {"HDD": 60.0, "SSD": 300.0, "NVMe": 1000.0}  # large random reads per drive
SOAK_MINUTES = 60
CACHE_RAM_SHARE = 1 / 3

ASSUMPTIONS = [
    "Front-end nodes scale linearly: each node serves the throughput that the node probe measured.",
    "The load balancer spreads the load evenly.",
    "The drive values are conservative averages for large random reads: 60 MB/s for an HDD (hard disk drive), "
    "300 MB/s for an SSD (solid-state drive), 1,000 MB/s for an NVMe (Non-Volatile Memory Express) SSD.",
    "One node is added to the nodes needed, for a node failure. Writes use the other direction of the node links.",
    "A soak at a tier also covers every lower tier: its load includes theirs.",
    "A searcher burst lasts 30 seconds, every 5 minutes. The profile sources hold no burst length.",
]


# Why the burst check is information only. It is shown in the Projection section of every report.
BURST_NOTE = ("The burst check is information only. It does not change the result. A burst needs the network of every searcher at once. "
              "Its limit is the network bandwidth and the number of servers. Drive type, RAM and CPU speed matter much less, "
              "because the network is the limit. One 10 GbE client cannot send a burst, so the report projects it from the node probe "
              "and from the values that the vendor declares. A projection depends on those values, so it cannot decide the result.")


def status_text(check: dict) -> str:
    """The result of a check as a reader sees it."""
    return f"information only: {check['status']}" if check.get("information_only") else check["status"]


class DeclaredError(ValueError):
    pass


def load_declared(path) -> dict:
    """Read the values the vendor declares before the run (architecture section 8.2)."""
    with open(path) as f:
        declared = yaml.safe_load(f) or {}
    return check_declared(declared)


def check_declared(declared: dict) -> dict:
    drives = declared.get("drives") or {}
    if drives:
        kind = str(drives.get("class", "")).upper().replace(" SSD", "").replace("NVME", "NVMe")
        kind = {"HDD": "HDD", "SSD": "SSD", "NVMe": "NVMe"}.get(kind, drives.get("class"))
        if kind not in DRIVE_MB_S:
            raise DeclaredError(f"The drive class {drives.get('class')!r} must be HDD, SSD or NVMe.")
        declared = {**declared, "drives": {**drives, "class": kind}}
    for key in ("nodes", "node_line_rate_gbit"):
        value = declared.get(key)
        if value is not None and (not isinstance(value, (int, float)) or value <= 0):
            raise DeclaredError(f"The declared value {key} must be a positive number.")
    lb = declared.get("load_balancer")
    if lb not in (None, "none") and not (isinstance(lb, dict) and isinstance(lb.get("capacity_mb_s"), (int, float))):
        raise DeclaredError("The declared load_balancer must be 'none', or hold a capacity_mb_s.")
    return declared


# ---- the projection (section 7) -------------------------------------------------

def node_limit(declared: dict, s5: dict | None) -> tuple[float | None, str]:
    """The throughput of one node: the lower of the measured throughput and 85% of the line rate."""
    line = declared.get("node_line_rate_gbit")
    measured = (s5 or {}).get("node_throughput_mb_s")
    if line is None or measured is None:
        missing = [name for name, value in (("the node line rate", line), ("the node probe (S5)", measured)) if value is None]
        return None, "missing: " + " and ".join(missing)
    cap = USABLE_SHARE * line * 1000 / 8
    return min(measured, cap), ("measured by the node probe" if measured <= cap else "85% of the declared line rate")


def node_limit_upper(declared: dict, s5: dict | None) -> float | None:
    """The most one node can serve, when the node probe only found a floor.

    The probe sends through one client. If that client reached its own link rate, the node was not at its limit.
    The node limit is then somewhere between the measured throughput and 85% of the declared line rate.
    """
    line = declared.get("node_line_rate_gbit")
    measured = (s5 or {}).get("node_throughput_mb_s")
    if not (s5 or {}).get("lower_limit") or line is None or measured is None:
        return None
    cap = USABLE_SHARE * line * 1000 / 8
    return cap if cap > measured else None


def nodes_needed(demand_mb_s: float, limit_mb_s: float) -> int:
    """Demand / node limit, rounded up, plus one node for a node failure."""
    return math.ceil(demand_mb_s / limit_mb_s) + 1


def project_demand(label: str, demand_mb_s: float, declared: dict, limit: float | None, limit_note: str,
                   limit_upper: float | None = None) -> dict:
    """One projected check: does the store have the nodes, and the load balancer, that this demand needs?"""
    out = {"label": PROJECTED, "demand_mb_s": demand_mb_s, "node_limit_mb_s": limit, "what": label}
    nodes = declared.get("nodes")
    if limit is None or nodes is None:
        out.update(status=UNVERIFIED, detail="Not verified: " + (limit_note if limit is None else "the number of front-end nodes is not declared") + ".")
        return out
    needed = nodes_needed(demand_mb_s, limit)
    lb = declared.get("load_balancer")
    lb_capacity = lb["capacity_mb_s"] if isinstance(lb, dict) else None
    lb_ok = lb_capacity is None or lb_capacity >= demand_mb_s
    if limit_upper is not None and lb_ok and nodes < needed:
        # The probe reached the limit of the client, not of the node. At the floor the store has too few nodes. At the
        # top of the range it may have enough. Only the second case can decide, and it is a NO FIT if it fails too.
        needed_top = nodes_needed(demand_mb_s, limit_upper)
        if nodes >= needed_top:
            out.update(status=UNVERIFIED, nodes_needed=needed, nodes_needed_at_top=needed_top, nodes_declared=nodes,
                       node_limit_range_mb_s=[limit, limit_upper],
                       detail=(f"Not verified: the node probe reached {limit:,.0f} MB/s, the limit of the client, so the limit of a node is between "
                               f"{limit:,.0f} and {limit_upper:,.0f} MB/s. {demand_mb_s:,.0f} MB/s needs {needed_top} nodes at the higher value"
                               f" and {needed} at the lower value. The store has {nodes}."))
            return out
    fits = nodes >= needed and lb_ok
    out.update(status=FIT if fits else NO_FIT, nodes_needed=needed, nodes_declared=nodes)
    if fits:
        out["detail"] = f"{demand_mb_s:,.0f} MB/s needs {needed} nodes of {limit:,.0f} MB/s. The store has {nodes}."
    elif nodes < needed:
        out["detail"] = f"{demand_mb_s:,.0f} MB/s needs {needed} nodes of {limit:,.0f} MB/s. The store has {nodes}."
    else:
        out["detail"] = f"The load balancer carries {lb_capacity:,.0f} MB/s, below the demand of {demand_mb_s:,.0f} MB/s."
    return out


def backend_estimate(declared: dict) -> float | None:
    drives = declared.get("drives")
    if not drives or not drives.get("count"):
        return None
    return drives["count"] * DRIVE_MB_S[drives["class"]]


# ---- a second run that replaces some stages ------------------------------------------

def merge_results(base: dict, other: dict, stages: list[str]) -> dict:
    """The results of a run, with some stages taken from a second run of the same profile.

    A store may break a limit in one stage, and the operator may repeat only that stage later,
    for example after a change on the store. The merged results hold the new stage. The old one
    stays in `earlier_attempts`, and the report shows both, so nothing is hidden.
    """
    if base.get("profile") != other.get("profile"):
        raise ValueError(f"The second run used {other.get('profile')}, and the first used {base.get('profile')}. "
                         "Stages from different profiles cannot be merged.")
    missing = [s for s in stages if s not in other.get("stages", {})]
    if missing:
        raise ValueError(f"The second run holds no stage {', '.join(missing)}.")
    merged = copy.deepcopy(base)
    earlier = merged.setdefault("earlier_attempts", {})
    for stage in stages:
        if stage in merged["stages"]:
            earlier.setdefault(stage, []).append(merged["stages"][stage])
        merged["stages"][stage] = copy.deepcopy(other["stages"][stage])
    return merged


def comparison_rows(rows: list[dict], baselines: list[dict]) -> list[dict]:
    """For each step that a baseline ran: the p99 of the store, of each provider, and the limit, per read size.

    A provider with several baseline files gives its worst p99 at the step, as the limit does.
    """
    out = []
    for row in rows:
        for size, op in (("small", "get_range_small"), ("large", "get_range_large")):
            ours = row.get(f"p99_{size}_ms")
            by_provider = {}
            for b in baselines:
                value = b.get("p99_s", {}).get(row["name"], {}).get(op)
                if value is not None:
                    by_provider[b["provider"]] = max(by_provider.get(b["provider"], 0), value * 1000)
            if ours is None or not by_provider:
                continue
            limit = passing.limit_for(baselines, row["name"], op)
            out.append({"step": row["name"], "stage": row["stage"], "size": size, "store_ms": ours,
                        "aws_ms": by_provider.get("aws"), "gcs_ms": by_provider.get("gcs"),
                        "limit_ms": limit * 1000 if limit else None})
    return out


def earlier_attempt_rows(first: dict, baselines: list[dict]) -> list[dict]:
    """The steps of stages that a later run replaced, graded with the same baselines."""
    out = []
    for stage, attempts in first.get("earlier_attempts", {}).items():
        for number, attempt in enumerate(attempts, 1):
            graded = regrade({"stages": {stage: attempt}}, baselines)["stages"][stage]
            entries = graded.get("steps") or ([graded] if "step" in graded else [])
            out.append({"stage": stage, "attempt": number, "rows": [_step_row(stage, e) for e in entries]})
    return out


# ---- grading against the baselines of the report -----------------------------------

def _search_limits(baselines, key):
    return {op: passing.limit_for(baselines, key, op) for op in passing.SEARCH_OPS}


def regrade_ingestion(grade: dict, key: str, baselines: list[dict], run_dir=None, start_hint=None) -> dict:
    """Grade the ingestion of one soak part again, with these baselines.

    If the result rows are in the run directory, grade everything again from them: the rules may
    have changed since the run, and the limits come from the baselines. Otherwise, grade only the
    latency of the operations that the run recorded.
    """
    rows_path = Path(run_dir) / "synthetic" / key / "ingest_merge.jsonl" if run_dir else None
    if rows_path and rows_path.exists():
        start = grade.get("start_epoch") or start_hint
        summary = grade.get("summary") or {}
        if start and summary.get("target"):
            limits = {op: passing.limit_for(baselines, key, op) for op in passing.INGESTION_ROLES}
            fresh = passing.evaluate_ingestion(passing.read_rows(rows_path), summary, start, limits)
            fresh["summary"], fresh["start_epoch"], fresh["regraded_from_rows"] = summary, start, True
            return fresh
    grade = copy.deepcopy(grade)
    failures = [f for f in grade["failures"] if ": p99 " not in f]
    for name, op in grade["ops"].items():
        limit = passing.limit_for(baselines, key, name)
        op["limit_s"] = limit
        if limit is None or op["p99_s"] is None or op["requests"] < 10:
            op["latency"] = "unverified"
        else:
            op["latency"] = "pass" if op["p99_s"] <= limit else "fail"
        if op["latency"] == "fail":
            failures.append(f"{name}: p99 {op['p99_s'] * 1000:.0f} ms, above the limit of {limit * 1000:.0f} ms")
    grade["failures"], grade["passed"] = failures, not failures
    return grade


def regrade(results: dict, baselines: list[dict], run_dir=None) -> dict:
    """The results of a run, graded again with the baselines of the report.

    The stop rule graded each step during the run, with the baselines the runner had then.
    The report grades the recorded p99 values with the baselines it is given, so a baseline
    that arrives later still counts, and a report without baselines cannot say FIT.
    """
    results = copy.deepcopy(results)
    stages = results.get("stages", {})

    def search(entry):
        entry["evaluation"] = passing.evaluate_search_step(entry["step"], _search_limits(baselines, entry["step"]["name"]))

    for stage in ("s3", "s4", "s5"):
        for entry in stages.get(stage, {}).get("steps", []):
            search(entry)
    for part in stages.get("s6", {}).get("parts", []):
        if part.get("search"):
            search(part["search"])
        if part.get("ingestion"):
            hint = part["search"]["step"].get("started_epoch") if part.get("search") else None
            part["ingestion"] = regrade_ingestion(part["ingestion"], part["name"], baselines, run_dir, hint)
    s7 = stages.get("s7")
    if s7:
        search(s7["search"])
        s7["ingestion"] = regrade_ingestion(s7["ingestion"], f"s7-{s7['tier']}", baselines, run_dir,
                                            s7["search"]["step"].get("started_epoch"))
    return results


# ---- the checks ------------------------------------------------------------------

def _check(key, title, label, status, detail, source):
    return {"key": key, "title": title, "label": label, "status": status, "detail": detail, "source": source}


def _steps(results, stage):
    return results.get("stages", {}).get(stage, {}).get("steps", [])


def _soak_parts(results_list, stage="s6"):
    parts = []
    for results in results_list:
        parts.extend(results.get("stages", {}).get(stage, {}).get("parts", []))
    return parts


def existing_stages(run_dir) -> dict:
    """Compatibility and the two concurrency sweeps, from the files of the existing stages."""
    run_dir = Path(run_dir)

    def read(name):
        path = run_dir / name
        return json.loads(path.read_text()) if path.exists() else None

    compat, fanout, put = read("compat.json"), read("fanout.json"), read("put-fanout.json")
    if compat is None and fanout is None and put is None:
        return {"status": UNVERIFIED, "detail": "The compatibility and concurrency stages did not run in this run directory."}
    flavor = (compat or {}).get("recommended_flavor")
    attempt = ((compat or {}).get("attempts") or {}).get(flavor, {}) if flavor else {}
    problems = []
    if not flavor or not attempt.get("all_passed"):
        problems.append("compatibility: no flavor passed every check")
    for name, sweep in (("read concurrency", fanout), ("write concurrency", put)):
        if sweep is None:
            problems.append(f"{name}: the sweep did not run")
            continue
        for level in sweep.get("levels", []):
            if level.get("error_count") or level.get("throttle_count"):
                problems.append(f"{name}: errors or throttling at concurrency {level.get('concurrency')}")
                break
            speedup = level.get("speedup")
            if level.get("concurrency", 1) > 1 and isinstance(speedup, (int, float)) and speedup < 2.0:
                problems.append(f"{name}: the store served requests one at a time at concurrency {level['concurrency']}")
                break
    if problems and any("did not run" in p for p in problems) and not any("did not run" not in p for p in problems):
        return {"status": UNVERIFIED, "detail": "; ".join(problems) + "."}
    return {"status": FAIL if problems else PASS,
            "detail": ("; ".join(problems) + ".") if problems else f"Flavor {flavor} passed every compatibility check, and the sweeps stayed concurrent."}


def _latency_state(evaluations):
    states = {o["latency"] for e in evaluations for o in e["ops"].values()}
    if "fail" in states:
        return FAIL
    if "unverified" in states or not states:
        return UNVERIFIED
    return PASS


def tier_checks(profile: SearchProfile, tier: str, results_list: list[dict], declared: dict, existing: dict,
                limit: float | None, limit_note: str, soak_tier: str | None, limit_upper: float | None = None) -> tuple[list, dict]:
    """The checks of one tier, with their labels (architecture section 7.3)."""
    t = profile.tier(tier)
    first = results_list[0]
    s3, s4, s7 = first["stages"].get("s3", {}), first["stages"].get("s4", {}), first["stages"].get("s7", {})
    checks = []

    # Base search request rate: measured in S3. The first step at or above the base rate decides. Steps
    # above it show how far the store goes, but a failure at the base rate is a failure of the check.
    base_rate = t["search"]["base_get_rate"]
    at_or_above = sorted((s for s in s3.get("steps", []) if s["rate"] >= base_rate), key=lambda s: s["rate"])
    deciding = at_or_above[0] if at_or_above else None
    if not s3:
        status, detail = UNVERIFIED, "Stage S3 did not run."
    elif deciding and deciding["evaluation"]["passed"]:
        highest = max(s["rate"] for s in at_or_above if s["evaluation"]["passed"])
        status, detail = PASS, f"The store served {deciding['rate']:,} GETs per second within the pass limits. The tier needs {base_rate:,}." \
            + (f" The highest passing step was {highest:,}." if highest != deciding["rate"] else "")
    elif deciding and deciding["evaluation"]["passed"] is False:
        status, detail = FAIL, f"At {deciding['rate']:,} GETs per second: {deciding['evaluation']['failures'][0]}."
    elif deciding:
        status, detail = UNVERIFIED, f"At {deciding['rate']:,} GETs per second, " + (deciding["evaluation"]["stop"] or "the client became the limit") + "."
    else:
        last = s3["steps"][-1]["evaluation"] if s3.get("steps") else {}
        passed_below = max((s["rate"] for s in s3.get("steps", []) if s["evaluation"]["passed"]), default=None)
        if last.get("passed") is False:
            status, detail = FAIL, f"The store failed at {s3['steps'][-1]['rate']:,} GETs per second, below the {base_rate:,} that the tier needs: {last['failures'][0]}."
        else:
            status = UNVERIFIED
            detail = (f"The steps stopped at {passed_below:,} GETs per second because " if passed_below else "The steps stopped because ") \
                + (last.get("stop") or "no step passed") + f". The tier needs {base_rate:,}."
    checks.append(_check("base_rate", "Base search request rate", MEASURED, status, detail, "S3"))

    # Soak checks: the soak must have run at this tier or above.
    covered = soak_tier is not None and TIERS.index(soak_tier) >= TIERS.index(tier)
    parts = _soak_parts(results_list)
    soak_seconds = sum(p["seconds"] for p in _soak_parts([first])) if parts else 0
    searches = [p["search"]["evaluation"] for p in parts if p.get("search")]
    ingestions = [p["ingestion"] for p in parts if p.get("ingestion")]
    if not covered:
        for key, title in (("stability", "Stability over 60 minutes"), ("ingestion_keep_up", "Ingestion keep-up: writes, merge reads, deletes"),
                           ("consistency", "Consistency after write")):
            checks.append(_check(key, title, MEASURED, FAIL if s3 else UNVERIFIED,
                                 "The soak did not run at this tier, because its base search rate did not pass stage S3.", "S6"))
    else:
        # Stability: every search part of the soak passed, and the soak lasted an hour.
        if any(e["passed"] is False for e in searches) or any(not i["passed"] for i in ingestions):
            bad = next((e["failures"][0] for e in searches if e["passed"] is False), None) or next(i["failures"][0] for i in ingestions if not i["passed"])
            stability = (FAIL, f"The soak broke a pass limit: {bad}.")
        elif any(e["passed"] is None for e in searches):
            stability = (UNVERIFIED, "The client became the limit during the soak.")
        elif soak_seconds < SOAK_MINUTES * 60 * 0.99:
            stability = (UNVERIFIED, f"The soak lasted {soak_seconds / 60:.0f} minutes. The check needs {SOAK_MINUTES}.")
        else:
            stability = (PASS, f"The soak ran {soak_seconds / 60:.0f} minutes at the {soak_tier} rate within the pass limits.")
        checks.append(_check("stability", "Stability over 60 minutes", MEASURED, *stability, "S6"))

        if not ingestions:
            ingest = (UNVERIFIED, "The soak held no ingestion part.")
        elif all(i["passed"] for i in ingestions):
            ingest = (PASS, "Indexer writes, merge reads and deletes kept up at the tier rates.")
        else:
            ingest = (FAIL, next(i["failures"][0] for i in ingestions if not i["passed"]) + ".")
        checks.append(_check("ingestion_keep_up", "Ingestion keep-up: writes, merge reads, deletes", MEASURED, *ingest, "S6"))

        consistency = [p["consistency"] for p in parts]
        if all(c["passed"] for c in consistency) and consistency:
            cons = (PASS, f"{sum(c['probes'] for c in consistency)} probes of read, list and delete after write all succeeded.")
        elif any(c["failed"] for c in consistency):
            cons = (FAIL, f"{sum(c['failed'] for c in consistency)} probes failed.")
        else:
            cons = (UNVERIFIED, "No consistency probe ran.")
        checks.append(_check("consistency", "Consistency after write", MEASURED, *cons, "S6"))

    # Latency of every operation: S3 and S6.
    evaluations = [s["evaluation"] for s in s3.get("steps", []) if s["rate"] <= base_rate] + searches
    ingestion_latency = {o["latency"] for i in ingestions for o in i["ops"].values()}
    state = _latency_state(evaluations) if evaluations else UNVERIFIED
    if "fail" in ingestion_latency:
        state = FAIL
    elif "unverified" in ingestion_latency and state == PASS:
        state = UNVERIFIED
    detail = {PASS: "Every operation stayed within 1.10 times the worst hyperscaler p99.",
              FAIL: "An operation went above 1.10 times the worst hyperscaler p99.",
              UNVERIFIED: "Not verified: a hyperscaler baseline is missing for a step, or a step had too few requests."}[state]
    checks.append(_check("latency", "Latency of every operation", MEASURED, state, detail, "S3 and S6"))

    checks.append(_check("existing", "Compatibility and concurrency", MEASURED, existing["status"], existing["detail"], "compat, read and write concurrency"))

    # One searcher at line rate: S4.
    line = [s for s in _steps(first, "s4") if s["rate"] >= passing.LINK_PAYLOAD_MB_S * 0.99]
    if not s4:
        checks.append(_check("searcher", "One searcher at line rate", MEASURED, UNVERIFIED, "Stage S4 did not run.", "S4"))
    elif line and line[-1]["evaluation"]["passed"]:
        checks.append(_check("searcher", "One searcher at line rate", MEASURED, PASS,
                             f"The store served one client at {passing.LINK_PAYLOAD_MB_S:,.0f} MB/s within the pass limits.", "S4"))
    elif line and line[-1]["evaluation"]["passed"] is False:
        checks.append(_check("searcher", "One searcher at line rate", MEASURED, FAIL, line[-1]["evaluation"]["failures"][0] + ".", "S4"))
    else:
        last = s4["steps"][-1]["evaluation"] if s4.get("steps") else {}
        checks.append(_check("searcher", "One searcher at line rate", MEASURED, FAIL if last.get("passed") is False else UNVERIFIED,
                             (last.get("failures") or [last.get("stop") or "The steps stopped before the line rate."])[0] + ".", "S4"))

    # Projected checks, and the checks that are measured at 10 TB/day only.
    ingestion = t["ingestion"]
    merge_reads = ingestion["merge_read_mb_s"]
    if tier == "10TB":
        average = t["search"]["average_read_mb_s"]
        # The first step at or above the average decides, as for the base rate.
        reaching = sorted((s for s in _steps(first, "s4") if s["rate"] >= average), key=lambda s: s["rate"])
        deciding = reaching[0] if reaching else None
        if deciding and deciding["evaluation"]["passed"]:
            status, detail = PASS, f"The store served {deciding['rate']:,} MB/s, above the average of {average:,.0f} MB/s."
        elif deciding and deciding["evaluation"]["passed"] is False:
            status, detail = FAIL, f"Failed at {deciding['rate']:,} MB/s: {deciding['evaluation']['failures'][0]}."
        elif deciding:
            status, detail = UNVERIFIED, f"At {deciding['rate']:,} MB/s, {deciding['evaluation']['stop'] or 'the client became the limit'}."
        else:
            status, detail = UNVERIFIED, "No S4 step reached the average read bandwidth."
        checks.append(_check("average_bandwidth", "Average search read bandwidth", MEASURED, status, detail, "S4"))
        if s7:
            e7 = s7["ingestion"]
            peak_state = PASS if e7["passed"] and s7["search"]["evaluation"]["passed"] else FAIL if (e7["passed"] is False or s7["search"]["evaluation"]["passed"] is False) else UNVERIFIED
            detail = ("Indexer writes at the peak ratio, with merges at their average rate, kept up." if peak_state == PASS
                      else (e7["failures"] or s7["search"]["evaluation"]["failures"] or ["The client became the limit."])[0] + ".")
        else:
            peak_state, detail = UNVERIFIED, "Stage S7 did not run."
        checks.append(_check("ingestion_peak", "Ingestion peak", MEASURED, peak_state, detail, "S7"))
    else:
        for key, title, demand, what in (
            ("average_bandwidth", "Average search read bandwidth", t["search"]["average_read_mb_s"] + merge_reads,
             "average search reads plus merge reads"),
            ("ingestion_peak", "Ingestion peak", ingestion["indexer_mb_s"] * ingestion["peak_ratio"] + ingestion["merge_write_mb_s"],
             "writes at the ingestion peak"),
        ):
            p = project_demand(what, demand, declared, limit, limit_note, limit_upper)
            checks.append(_check(key, title, PROJECTED, p["status"], p["detail"], "projection") | {"projection": p})
        # Writes above what one client can send are projected.
        if ingestion["total_write_mb_s"] > passing.LINK_PAYLOAD_MB_S:
            p = project_demand("all writes, above the 1,060 MB/s of one client", ingestion["total_write_mb_s"], declared, limit, limit_note, limit_upper)
            checks.append(_check("writes_above_client", "Ingestion writes above one client", PROJECTED, p["status"], p["detail"], "projection") | {"projection": p})
    burst = t["search"]["burst_read_mb_s"] + merge_reads
    p = project_demand("search bursts plus merge reads", burst, declared, limit, limit_note, limit_upper)
    checks.append(_check("burst_bandwidth", "Burst search read bandwidth", PROJECTED, p["status"], p["detail"], "projection")
                  | {"projection": p, "information_only": True})
    return checks, {"burst_demand_mb_s": burst, "nodes_needed": p.get("nodes_needed")}


def tier_result(checks: list[dict]) -> tuple[str, list[str]]:
    """FIT, NO FIT or NOT VERIFIED, and the reasons."""
    checks = [c for c in checks if not c.get("information_only")]
    failed = [c for c in checks if c["status"] in (FAIL, NO_FIT)]
    if failed:
        return NO_FIT_RESULT, [f"{c['title']}: {c['detail']}" for c in failed]
    open_items = [c for c in checks if c["status"] == UNVERIFIED]
    if open_items:
        return NOT_VERIFIED_RESULT, [f"{c['title']}: {c['detail']}" for c in open_items]
    return FIT_RESULT, []


def flags(profile: SearchProfile, declared: dict, results_list: list[dict], backend: float | None, burst_demand: float) -> list[dict]:
    """The flags. They are always shown, and they never change the result."""
    out = []
    dataset = profile.search_dataset_bytes
    ram, ssd = declared.get("ram_cache_gb"), declared.get("ssd_cache_gb")
    if (ram is not None and ram * 1e9 > dataset * CACHE_RAM_SHARE) or (ssd is not None and ssd * 1e9 >= dataset):
        out.append({"key": "cache_assisted", "title": "Cache-assisted",
                    "detail": "The declared cache can hold a large part of the search data set, so reads may come from the cache more often than in production."})
    drives = declared.get("drives") or {}
    raw = drives.get("raw_capacity_tb")
    if drives.get("class") == "HDD" and raw and dataset < 0.10 * raw * 1e12:
        out.append({"key": "short_stroke", "title": "Short-stroke",
                    "detail": f"The search data set is {dataset / (raw * 1e12):.1%} of the raw HDD capacity. The request-rate result is optimistic, because the disk heads move less."})
    limited = []
    for results in results_list:
        for stage in ("s3", "s4", "s5"):
            limited += [f"{stage.upper()} {s['step']['name']}" for s in _steps(results, stage) if s["evaluation"]["client_limited"]]
        for part in _soak_parts([results]):
            if part.get("search") and part["search"]["evaluation"]["client_limited"]:
                limited.append(part["name"])
    if limited:
        out.append({"key": "client_limited", "title": "Client-limited",
                    "detail": "The client, not the store, was the limit in: " + ", ".join(limited) + ". These steps are not storage results."})
    if backend is not None and backend < burst_demand:
        out.append({"key": "backend_risk", "title": "Backend-risk",
                    "detail": f"The drives give about {backend:,.0f} MB/s of large random reads. The read demand is {burst_demand:,.0f} MB/s."})
    return out


def _step_row(stage, entry):
    step, evaluation = entry["step"], entry["evaluation"]
    ops = step["ops"]
    return {"stage": stage, "name": step["name"], "rate": entry.get("rate"), "passed": evaluation["passed"],
            "p99_small_ms": _ms(ops["get_range_small"]["p99_s"]), "p99_large_ms": _ms(ops["get_range_large"]["p99_s"]),
            "keep_up": evaluation["keep_up"]["lowest"], "client_cpu_pct": step["client"].get("cpu_mean_pct"),
            "rx_mb_s": step["client"].get("rx_mean_mb_s"), "note": evaluation["stop"] or ""}


def _ms(seconds):
    return None if seconds is None else round(seconds * 1000, 1)


def build_report(profile: SearchProfile, results_list: list[dict], declared: dict | None = None, baselines: list[dict] | None = None,
                 existing: dict | None = None, manifest: dict | None = None, run_dirs: list | None = None) -> dict:
    """Assemble the report. `results_list` holds `synthetic.json` of client 1, and of client 2 if there was one."""
    declared = declared or {}
    baselines = baselines or []
    run_dirs = run_dirs or [None] * len(results_list)
    results_list = [regrade(r, baselines, d) for r, d in zip(results_list, run_dirs)]
    first = results_list[0]
    existing = existing or {"status": UNVERIFIED, "detail": "The compatibility and concurrency stages did not run in this run directory."}
    s5 = first["stages"].get("s5")
    s5_used = s5 if s5 and "skipped" not in s5 else None
    limit, note = node_limit(declared, s5_used)
    limit_upper = node_limit_upper(declared, s5_used)
    if limit_upper is not None:
        note = f"measured by the node probe, which the client limited: a lower limit. The node limit is at most {limit_upper:,.0f} MB/s"
    soak_tier = first.get("soak_tier")
    backend = backend_estimate(declared)
    tiers = {}
    burst_demand = 0.0
    # A run limited to a lower tier reports that tier alone: the higher tiers were never tested.
    max_tier = first.get("max_tier", TIERS[-1])
    for tier in TIERS[: TIERS.index(max_tier) + 1]:
        checks, extra = tier_checks(profile, tier, results_list, declared, existing, limit, note, soak_tier, limit_upper)
        result, reasons = tier_result(checks)
        t = profile.tier(tier)
        burst_demand = max(burst_demand, extra["burst_demand_mb_s"])
        tiers[tier] = {
            "demand": {"search": t["search"], "ingestion": t["ingestion"], "fan_out_target": t["fan_out_target"],
                       "searchers": t["searchers"], "query_qps": t["query_qps"]},
            "checks": checks, "verdict": result, "result": result, "reasons": reasons,
        }
    tier_flags = flags(profile, declared, results_list, backend, burst_demand)
    for tier_name, t in tiers.items():
        for c in t["checks"]:
            if c["key"] == "burst_bandwidth" and c["status"] == NO_FIT:
                tier_flags.append({"key": "burst_risk", "title": f"Burst-risk ({tier_name})",
                                   "detail": c["detail"] + " This is information only. A burst is limited by the network bandwidth and the number of servers."})
    s0 = first["stages"].get("s0", {})
    s2, s3 = first["stages"].get("s2"), first["stages"].get("s3", {})
    cold_gap = None
    if s2 and s3.get("steps"):
        cold, warm = s2["step"]["ops"]["get_range_small"]["p99_s"], s3["steps"][0]["step"]["ops"]["get_range_small"]["p99_s"]
        if cold and warm:
            cold_gap = {"cold_p99_ms": _ms(cold), "load_p99_ms": _ms(warm), "ratio": cold / warm}
    burst_latency = None
    for part in _soak_parts(results_list):
        search = part.get("search")
        if search and search["step"]["ops"]["get_range_small"].get("burst_requests", 0) > 0:
            burst_latency = {"p99_ms": _ms(search["step"]["ops"]["get_range_small"]["burst_p99_s"]),
                             "all_p99_ms": _ms(search["step"]["ops"]["get_range_small"]["p99_s"])}
    rows = []
    for results in results_list:
        for stage in ("s3", "s4", "s5"):
            rows += [_step_row(stage, e) for e in _steps(results, stage)]
        if results["stages"].get("s2"):
            rows.append(_step_row("s2", results["stages"]["s2"]))
        for part in _soak_parts([results]):
            if part.get("search"):
                rows.append(_step_row("s6", part["search"]))
        if results["stages"].get("s7"):
            rows.append(_step_row("s7", results["stages"]["s7"]["search"]))
    return {
        "schema": SCHEMA,
        "generated": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "profile": profile.name,
        "clients": first.get("clients", 1),
        "soak_tier": soak_tier,
        "max_tier": max_tier,
        "declared": declared,
        "baselines": [{k: b.get(k) for k in ("provider", "region", "run_id", "date")} for b in baselines],
        "projection": {"node_limit_mb_s": limit, "node_limit_source": note, "assumptions": ASSUMPTIONS, "burst_note": BURST_NOTE,
                       "backend_estimate_mb_s": backend},
        "tiers": tiers,
        "flags": tier_flags,
        "pre_flight": {"nic_mbit": s0.get("nic_mbit"), "path_ceiling_mb_s": s0.get("path_ceiling_mb_s"), "warning": s0.get("warning"),
                       "stop": s0.get("stop")},
        "cold_probe": cold_gap,
        "burst_latency": burst_latency,
        "steps": rows,
        "comparison": comparison_rows(rows, baselines),
        "earlier_attempts": earlier_attempt_rows(first, baselines),
        "stopped_at": first.get("stopped_at"),
        "manifest": manifest or {},
    }


# ---- output ----------------------------------------------------------------------

def _fmt(value, spec="", none="–"):
    return none if value is None else format(value, spec)


def render_markdown(report: dict) -> str:
    out = ["# Synthetic test report", "",
           f"Profile {report['profile']}. {report['clients']} client machine(s). Generated {report['generated']}.", "",
           "This report covers Datadog BYOC Logs (BYOC). Every value has a label: **measured**, **projected** or **not verified**.", ""]
    if report["stopped_at"]:
        out += [f"**The test stopped at {report['stopped_at'].upper()}.** {report['pre_flight']['stop'] or ''}", ""]
    out += ["## Result", "", "| Tier | Result |", "|---|---|"]
    out += [f"| {tier} per day | **{t['result']}** |" for tier, t in report["tiers"].items()]
    out.append("")
    for tier, t in report["tiers"].items():
        out += [f"## {tier} per day: {t['result']}", ""]
        if t["reasons"]:
            out += ["Why:", ""] + [f"- {r}" for r in t["reasons"]] + [""]
        d = t["demand"]
        out += ["Demand (with the 1.25 margin; bursts take no margin):", "",
                f"- Search: base {d['search']['base_get_rate']:,} GETs/s, average {d['search']['average_read_mb_s']:,} MB/s, burst {d['search']['burst_read_mb_s']:,} MB/s, "
                f"fan-out {d['fan_out_target']} splits per query, {d['searchers']['count']} searchers.",
                f"- Ingestion: writes {d['ingestion']['total_write_mb_s']:,} MB/s, merge reads {d['ingestion']['merge_read_mb_s']:,} MB/s, "
                f"peak ratio {d['ingestion']['peak_ratio']}.", "",
                "| Check | Label | Result | Detail |", "|---|---|---|---|"]
        out += [f"| {c['title']} | {c['label']} ({c['source']}) | {status_text(c)} | {c['detail']} |" for c in t["checks"]]
        out.append("")
    out += ["## Flags", ""]
    out += [f"- **{f['title']}:** {f['detail']}" for f in report["flags"]] or ["No flags."]
    p = report["projection"]
    out += ["", "## Projection", "",
            f"- Node limit: {_fmt(p['node_limit_mb_s'], ',.0f')} MB/s ({p['node_limit_source']}).",
            f"- Backend estimate: {_fmt(p['backend_estimate_mb_s'], ',.0f')} MB/s.", "", p["burst_note"], "", "Assumptions:", ""]
    out += [f"- {a}" for a in p["assumptions"]]
    out += ["", "## Steps", "", "| Stage | Step | Result | p99 small read (ms) | p99 large read (ms) | Keep-up | Client CPU | Note |", "|---|---|---|---|---|---|---|---|"]
    for r in report["steps"]:
        state = {True: "pass", False: "fail", None: "client-limited"}[r["passed"]]
        out.append(f"| {r['stage'].upper()} | {r['name']} | {state} | {_fmt(r['p99_small_ms'])} | {_fmt(r['p99_large_ms'])} | "
                   f"{_fmt(r['keep_up'], '.0%')} | {_fmt(r['client_cpu_pct'], '.0f')}% | {r['note']} |")
    if report.get("comparison"):
        out += ["", "## Comparison with the baselines", "",
                "The p99 of the store against the p99 of each hyperscaler at the same step. The limit is 1.10 times the worst of them.", "",
                "| Step | Reads | Store (ms) | AWS S3 (ms) | Google Cloud (ms) | Limit (ms) | Store / worst baseline |", "|---|---|---|---|---|---|---|"]
        for c in report["comparison"]:
            worst = max(v for v in (c["aws_ms"], c["gcs_ms"]) if v is not None)
            out.append(f"| {c['step']} | {c['size']} | {_fmt(c['store_ms'], '.0f')} | {_fmt(c['aws_ms'], '.0f')} | {_fmt(c['gcs_ms'], '.0f')} | "
                       f"{_fmt(c['limit_ms'], '.0f')} | {c['store_ms'] / worst:.2f} |")
    if report.get("earlier_attempts"):
        out += ["", "## Earlier attempts of repeated stages", "",
                "A later run replaced these stages. The report above uses the new ones. These are the earlier steps, graded the same way.", "",
                "| Stage | Attempt | Step | Result | p99 small read (ms) | p99 large read (ms) | Keep-up | Note |", "|---|---|---|---|---|---|---|---|"]
        for attempt in report["earlier_attempts"]:
            for r in attempt["rows"]:
                state = {True: "pass", False: "fail", None: "client-limited"}[r["passed"]]
                out.append(f"| {attempt['stage'].upper()} | {attempt['attempt']} | {r['name']} | {state} | {_fmt(r['p99_small_ms'])} | "
                           f"{_fmt(r['p99_large_ms'])} | {_fmt(r['keep_up'], '.0%')} | {r['note']} |")
    pre = report["pre_flight"]
    out += ["", "## Pre-flight and probes", "",
            f"- Network card: {_fmt(pre['nic_mbit'])} Mbit/s. Path ceiling: {_fmt(pre['path_ceiling_mb_s'], ',.0f')} MB/s (a lower limit)."]
    if pre["warning"]:
        out.append(f"- {pre['warning']}")
    if report["cold_probe"]:
        c = report["cold_probe"]
        out.append(f"- Cold probe: p99 {c['cold_p99_ms']} ms against {c['load_p99_ms']} ms in the first load step ({c['ratio']:.1f} times). Information only.")
    if report["burst_latency"]:
        b = report["burst_latency"]
        out.append(f"- Search latency during a searcher burst: p99 {b['p99_ms']} ms, against {b['all_p99_ms']} ms over the whole soak. Measured at 10 TB/day.")
    out += ["", "## Baselines", ""]
    out += [f"- {b['provider']}, {b['region']}, run {b['run_id']}, {b['date']}" for b in report["baselines"]] or \
           ["No hyperscaler baseline was given. Latency is not verified, and no tier can be FIT."]
    return "\n".join(out) + "\n"


BRAND = "#632ca6"
STATUS_COLOURS = {"FIT": "#1a7f37", "NO FIT": "#b42318", "NOT VERIFIED": "#8a5a00"}


def _step_label(name: str) -> str:
    """A reader's name for a step: s4-burst-795 -> 'S4 burst, 795 MB/s'."""
    parts = name.split("-")
    stage = parts[0].upper()
    if parts[0] == "s3" and parts[-1].isdigit():
        return f"{stage} {int(parts[-1]):,} GETs/s"
    if parts[0] in ("s4", "s5") and parts[-1].isdigit():
        return f"{stage} burst, {int(parts[-1]):,} MB/s"
    if parts[0] == "s6":
        return f"{stage} soak, with search"
    if parts[0] == "s7":
        return f"{stage} ingestion peak"
    return name


# Chart colours. The store is the measured series, in Datadog purple. The two baselines are references, in neutral greys
# that differ in lightness. Checked with the dataviz validator: contrast 3:1 or more on white, 18.1 normal-vision
# separation. The chroma-floor check does not apply to references. Red marks a bar above the limit, as the old report did.
STORE_COLOUR, AWS_COLOUR, GCS_COLOUR, OVER_COLOUR = BRAND, "#55534f", "#8a877f", "#b42318"


def _bar(x0: float, y: float, w: float, h: float, colour: str, tip: str) -> str:
    """A bar that grows from the baseline at x0, with a 4 px rounded data end."""
    r = min(4.0, h / 2, w)
    if w <= r:
        return f"<rect x='{x0:.1f}' y='{y:.1f}' width='{max(w, 1):.1f}' height='{h:.1f}' fill='{colour}'><title>{html.escape(tip)}</title></rect>"
    return (f"<path d='M{x0:.1f},{y:.1f}h{w - r:.1f}a{r},{r} 0 0 1 {r},{r}v{h - 2 * r:.1f}a{r},{r} 0 0 1 -{r},{r}h-{w - r:.1f}z' fill='{colour}'>"
            f"<title>{html.escape(tip)}</title></path>")


def comparison_chart(rows: list[dict], size: str) -> str:
    """Horizontal bars, one row per step. Every bar is the p99 as a share of the worst baseline at the same step.

    So all steps share one axis, whatever their latency. 100% is the worst baseline. The limit is one line at 110%.
    The values in milliseconds stand in a column at the right, level with their bars.
    """
    rows = [r for r in rows if r["size"] == size]
    if not rows:
        return ""
    series = (("store_ms", "This store", STORE_COLOUR), ("aws_ms", "AWS S3", AWS_COLOUR), ("gcs_ms", "Google Cloud", GCS_COLOUR))
    factor = passing.LATENCY_FACTOR
    shares = []
    for r in rows:
        worst = max(v for v in (r["aws_ms"], r["gcs_ms"]) if v is not None)
        shares.append({key: (r[key] / worst if r[key] is not None else None) for key, _, _ in series})
    axis_max = max(1.25, max(sh["store_ms"] for sh in shares) * 1.08)
    width, label_w, value_w, pad = 980, 190, 78, 12
    x0, x1 = label_w + pad, width - value_w - pad
    x = lambda share: x0 + (x1 - x0) * share / axis_max
    bar_h, bar_gap, row_gap, stage_gap, top = 11, 2, 16, 12, 44
    ys, y = [], top
    for i, r in enumerate(rows):
        if i and r["stage"] != rows[i - 1]["stage"]:
            y += stage_gap
        ys.append(y)
        y += 3 * bar_h + 2 * bar_gap + row_gap
    plot_bottom = y - row_gap + 8
    height = plot_bottom + 44
    svg = [f"<svg viewBox='0 0 {width} {height:.0f}' role='img' aria-label='p99 of {size} reads as a share of the worst baseline'>"]
    # Legend, in the order of the bars inside every row.
    lx = x0
    for _, label, colour in series:
        svg.append(f"<rect x='{lx}' y='4' width='14' height='10' rx='2' fill='{colour}'/><text x='{lx + 20}' y='13' font-size='12'>{label}</text>")
        lx += 20 + 7 * len(label) + 26
    svg.append(f"<rect x='{lx}' y='4' width='14' height='10' rx='2' fill='{OVER_COLOUR}'/><text x='{lx + 20}' y='13' font-size='12'>Store above the limit</text>")
    svg.append(f"<text x='{width - pad}' y='13' font-size='11' text-anchor='end' fill='#5f5a6b'>p99 (ms)</text>")
    # Grid: hairlines at round shares, then the one limit line.
    ticks = [t for t in (0, 0.25, 0.5, 0.75, 1.0, 1.25, 1.5, 2.0, 3.0) if t <= axis_max]
    for t in ticks:
        svg.append(f"<line x1='{x(t):.1f}' x2='{x(t):.1f}' y1='{top - 6}' y2='{plot_bottom}' stroke='#e4e0ec' stroke-width='1'/>"
                   f"<text x='{x(t):.1f}' y='{plot_bottom + 15}' font-size='11' text-anchor='middle' fill='#5f5a6b'>{t:.0%}</text>")
    svg.append(f"<line x1='{x(factor):.1f}' x2='{x(factor):.1f}' y1='{top - 10}' y2='{plot_bottom}' stroke='#1f1a29' stroke-width='1.5' stroke-dasharray='5 3'/>"
               f"<text x='{x(factor) + 5:.1f}' y='{top - 14}' font-size='11' font-weight='600'>Limit: 110%</text>")
    svg.append(f"<text x='{x(1.0) - 5:.1f}' y='{top - 14}' font-size='11' text-anchor='end' fill='#5f5a6b'>Worst baseline: 100%</text>")
    svg.append(f"<text x='{(x0 + x1) / 2:.0f}' y='{plot_bottom + 34}' font-size='11' text-anchor='middle' fill='#5f5a6b'>"
               f"p99 as a share of the worst baseline at the same step. Lower is better.</text>")
    for r, sh, y0 in zip(rows, shares, ys):
        svg.append(f"<text x='{label_w}' y='{y0 + 1.5 * (bar_h + bar_gap) + 4:.1f}' font-size='12' text-anchor='end'>{html.escape(_step_label(r['step']))}</text>")
        for k, (key, label, colour) in enumerate(series):
            share, value = sh[key], r[key]
            if share is None:
                continue
            if key == "store_ms" and share > factor:
                colour = OVER_COLOUR
            by = y0 + k * (bar_h + bar_gap)
            svg.append(_bar(x0, by, x(share) - x0, bar_h, colour, f"{label}, {_step_label(r['step'])}: {value:,.0f} ms ({share:.0%} of the worst baseline)"))
            weight = "700" if key == "store_ms" else "400"
            fill = "#1f1a29" if key == "store_ms" else "#5f5a6b"
            svg.append(f"<text x='{width - pad}' y='{by + bar_h - 2}' font-size='11' font-weight='{weight}' text-anchor='end' fill='{fill}'>{value:,.0f}</text>")
    svg.append("</svg>")
    return "".join(svg)


def comparison_table(rows: list[dict]) -> str:
    """The same numbers as a table, for readers who want the values, and for screen readers."""
    head = ["Step", "Reads", "Store (ms)", "AWS S3 (ms)", "Google Cloud (ms)", "Limit (ms)", "Store / worst baseline"]
    body = []
    for c in rows:
        worst = max(v for v in (c["aws_ms"], c["gcs_ms"]) if v is not None)
        body.append([_step_label(c["step"]), c["size"], _fmt(c["store_ms"], ",.0f"), _fmt(c["aws_ms"], ",.0f"), _fmt(c["gcs_ms"], ",.0f"),
                     _fmt(c["limit_ms"], ",.0f"), f"{c['store_ms'] / worst:.2f}"])
    return ("<table><thead><tr>" + "".join(f"<th>{h}</th>" for h in head) + "</tr></thead><tbody>"
            + "".join("<tr>" + "".join(f"<td>{html.escape(str(v))}</td>" for v in row) + "</tr>" for row in body) + "</tbody></table>")


def render_html(report: dict) -> str:
    """The same report as one HTML page. Datadog purple for the brand, status colours for results only."""
    def table(headers, rows):
        head = "".join(f"<th>{html.escape(h)}</th>" for h in headers)
        body = "".join("<tr>" + "".join(f"<td>{html.escape(str(c))}</td>" for c in row) + "</tr>" for row in rows)
        return f"<table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>"

    parts = [f"<!doctype html><html lang='en'><head><meta charset='utf-8'><title>Synthetic test report</title><style>"
             f":root{{--brand:{BRAND};--brand-dark:#2b124c}}body{{font-family:system-ui,sans-serif;max-width:1000px;margin:2rem auto;color:#1f1f1f}}"
             "h1,h2{color:var(--brand-dark)}h1{border-bottom:4px solid var(--brand)}table{border-collapse:collapse;width:100%;margin:1rem 0}svg{width:100%;height:auto}svg text{font:12px system-ui,sans-serif;fill:#1f1a29}"
             "th,td{border:1px solid #ccc;padding:.4rem .6rem;text-align:left;font-size:.9rem}th{background:#f3eefa}"
             ".result{font-weight:700}</style></head><body>",
             "<h1>Synthetic test report</h1>",
             f"<p>Profile {html.escape(report['profile'])}. {report['clients']} client machine(s). Generated {html.escape(report['generated'])}.</p>"]
    for tier, t in report["tiers"].items():
        colour = STATUS_COLOURS[t["result"]]
        parts.append(f"<h2>{html.escape(tier)} per day: <span class='result' style='color:{colour}'>{html.escape(t['result'])}</span></h2>")
        if t["reasons"]:
            parts.append("<ul>" + "".join(f"<li>{html.escape(r)}</li>" for r in t["reasons"]) + "</ul>")
        parts.append(table(["Check", "Label", "Result", "Detail"],
                           [(c["title"], f"{c['label']} ({c['source']})", status_text(c), c["detail"]) for c in t["checks"]]))
    parts.append("<h2>Flags</h2>")
    parts.append("<ul>" + "".join(f"<li><b>{html.escape(f['title'])}:</b> {html.escape(f['detail'])}</li>" for f in report["flags"]) + "</ul>"
                 if report["flags"] else "<p>No flags.</p>")
    p = report["projection"]
    parts.append("<h2>Projection</h2><p>Node limit: " + html.escape(_fmt(p["node_limit_mb_s"], ",.0f")) + f" MB/s ({html.escape(p['node_limit_source'])}).</p>")
    parts.append(f"<p>{html.escape(p['burst_note'])}</p>")
    parts.append("<ul>" + "".join(f"<li>{html.escape(a)}</li>" for a in p["assumptions"]) + "</ul>")
    if report.get("comparison"):
        parts.append("<h2>Comparison with the baselines</h2><p>The 99th percentile (p99) latency of the store against AWS S3 and Google Cloud Storage at the same step. "
                     "Each bar is a share of the worst baseline at that step. A bar that passes the dashed line breaks the pass limit.</p>")
        parts += [f"<h3>{size.capitalize()} reads</h3>" + comparison_chart(report["comparison"], size) for size in ("small", "large")]
        parts.append("<details><summary>Show the values as a table</summary>" + comparison_table(report["comparison"]) + "</details>")
    parts.append("<h2>Steps</h2>" + table(
        ["Stage", "Step", "Result", "p99 small (ms)", "p99 large (ms)", "Keep-up", "Client CPU", "Note"],
        [(r["stage"].upper(), r["name"], {True: "pass", False: "fail", None: "client-limited"}[r["passed"]], _fmt(r["p99_small_ms"]),
          _fmt(r["p99_large_ms"]), _fmt(r["keep_up"], ".0%"), _fmt(r["client_cpu_pct"], ".0f") + "%", r["note"]) for r in report["steps"]]))
    if report.get("earlier_attempts"):
        parts.append("<h2>Earlier attempts of repeated stages</h2><p>A later run replaced these stages. The report above uses the new ones.</p>")
        for attempt in report["earlier_attempts"]:
            parts.append(f"<h3>{html.escape(attempt['stage'].upper())}, attempt {attempt['attempt']}</h3>" + table(
                ["Step", "Result", "p99 small (ms)", "p99 large (ms)", "Keep-up", "Note"],
                [(r["name"], {True: "pass", False: "fail", None: "client-limited"}[r["passed"]], _fmt(r["p99_small_ms"]), _fmt(r["p99_large_ms"]),
                  _fmt(r["keep_up"], ".0%"), r["note"]) for r in attempt["rows"]]))
    parts.append("</body></html>")
    return "".join(parts)


def write_report(report: dict, out_dir) -> dict[str, Path]:
    out_dir = Path(out_dir)
    paths = {"json": out_dir / "synthetic-report.json", "md": out_dir / "synthetic-report.md", "html": out_dir / "synthetic-report.html"}
    paths["json"].write_text(json.dumps(report, indent=2, default=str))
    paths["md"].write_text(render_markdown(report))
    paths["html"].write_text(render_html(report))
    return paths
