"""
The report of the synthetic test: labels, projection, result and flags.

The tests build the results of a run by hand, so each rule is checked alone:
the projection formula (architecture section 7.2), the labels of section 7.3,
the three results of section 7.4, and the four flags.
"""
import copy
import datetime
import json

import pytest

from src import synthetic_baseline as baseline_module
from src import synthetic_pass as passing
from src import synthetic_report as report_module
from src.search_profile import load_profile
from src.synthetic_report import (DeclaredError, build_report, check_declared, existing_stages, load_declared, node_limit,
                                  node_limit_upper, nodes_needed, project_demand, render_html, render_markdown, write_report)
from test_synthetic_pass import op, step

LIMIT = 0.0275  # 1.10 x a baseline p99 of 25 ms
FORBIDDEN = ("verdict", "gate", "criterion", "criteria", "diagnostic", "certified", "quickwit")


@pytest.fixture(scope="module")
def profile():
    return load_profile()


ALL_STEPS = ["s3-2600", "s3-6250", "s3-12500", "s3-18750", "s3-25000", "s4-265", "s4-530", "s4-795", "s4-1060",
             "s6-100TB-search", "s6-100TB-ingestion", "s6-10TB-soak", "s6-10TB-soak-search", "s7-10TB", "s7-10TB-search",
             "s2-cold"]


def baseline(provider="aws", names=None):
    p99 = {}
    names = ALL_STEPS if names is None else names
    for name in names:
        p99[name] = {"get_range_small": 0.025, "get_range_large": 0.025, "indexer_put": 0.05, "merge_put": 0.5,
                     "merge_get": 0.2, "delete": 0.1}
    return {"provider": provider, "region": "us-east-1", "run_id": "a" * 32, "date": "2026-11-20", "machine": "m5a.8xlarge", "p99_s": p99}


def graded(name, rate=None, gets=None, mb=None, seconds=120, p99=0.02, client=None, **kw):
    s = step(gets=gets or 100, seconds=seconds, small=op(requests=(gets or 100) * seconds * 99 // 100, p99=p99, seconds=seconds),
             client=client)
    s["name"] = name
    if mb is not None:
        s["target"] = {"gets_per_s": None, "mb_per_s": 0.001, "duration_s": seconds, "pattern": None}
    limits = {"get_range_small": LIMIT, "get_range_large": LIMIT}
    evaluation = passing.evaluate_search_step(s, limits)
    return {"rate": rate, "step": s, "evaluation": evaluation}


def ingestion_grade(passed=True, latency="pass"):
    ops = {o: {"requests": 500, "failed": 0, "throttled": 0, "p99_s": 0.05, "latency": latency, "limit_s": 0.1, "bytes": 1}
           for o in ("indexer_put", "merge_put", "merge_get", "delete")}
    return {"passed": passed, "failures": [] if passed else ["put_object reached 80% of its target in the weakest window, below 95%"],
            "ops": ops, "keep_up": {}, "summary": {"peak": False}}


CONSISTENT = {"passed": True, "probes": 36, "failed": 0, "by_kind": {}}


def results(s3_rates=(2600, 6250, 12500, 18750, 25000), s3_fail_at=None, soak_tier="100TB", s5=900.0, soak_seconds=3600,
            client_limited_at=None, clients=1):
    s3_steps = []
    for rate in s3_rates:
        client = {"cpu_mean_pct": 90, "rx_mean_mb_s": 100, "tx_mean_mb_s": 1} if rate == client_limited_at else None
        entry = graded(f"s3-{rate}", rate=rate, gets=100, client=client)
        if rate == s3_fail_at:
            entry = graded(f"s3-{rate}", rate=rate, gets=100, p99=0.5)
        s3_steps.append(entry)
        if entry["evaluation"]["passed"] is not True:
            break
    stages = {
        "s0": {"nic_mbit": 10000, "path_ceiling_mb_s": 1055.0, "stop": None},
        "s2": graded("s2-cold", gets=100, p99=0.04),
        "s3": {"steps": s3_steps},
        "s4": {"steps": [graded(f"s4-{mb}", rate=mb, gets=100) for mb in (265, 530, 795, 1060)]},
    }
    if s5 is not None:
        stages["s5"] = {"steps": [], "node_address": "10.0.0.1", "node_throughput_mb_s": s5, "lower_limit": False}
    else:
        stages["s5"] = {"skipped": "no direct access to one front-end node was given"}
    if soak_tier:
        if soak_tier == "100TB":
            parts = [{"name": "s6-100TB-search", "tier": "100TB", "part": "search", "seconds": soak_seconds / 2,
                      "search": graded("s6-100TB-search", gets=100), "consistency": CONSISTENT},
                     {"name": "s6-100TB-ingestion", "tier": "100TB", "part": "ingestion", "seconds": soak_seconds / 2,
                      "ingestion": ingestion_grade(), "consistency": CONSISTENT}]
        else:
            parts = [{"name": "s6-10TB-soak", "tier": "10TB", "part": "soak", "seconds": soak_seconds,
                      "search": graded("s6-10TB-soak-search", gets=100), "ingestion": ingestion_grade(), "consistency": CONSISTENT}]
        stages["s6"] = {"tier": soak_tier, "parts": parts, "late_start_s": 0}
        stages["s7"] = {"tier": "10TB", "search": graded("s7-10TB-search", gets=100), "ingestion": ingestion_grade()}
    return {"schema": 1, "profile": "search-profile-v1", "clients": clients, "client_index": 0, "stages": stages,
            "soak_tier": soak_tier}


GOOD_DECLARED = {"nodes": 9, "node_line_rate_gbit": 10, "load_balancer": "none",
                 "drives": {"count": 400, "class": "HDD", "raw_capacity_tb": 400}, "ram_cache_gb": 64, "ssd_cache_gb": 0}
OK_EXISTING = {"status": "pass", "detail": "Flavor none passed every compatibility check, and the sweeps stayed concurrent."}


def make(profile, res=None, declared=None, baselines=True, existing=OK_EXISTING, **kw):
    res = res or results(**kw)
    bases = [baseline("aws"), baseline("gcs")] if baselines is True else (baselines or [])
    return build_report(profile, [res], GOOD_DECLARED if declared is None else declared, bases, existing)


def check_of(report, tier, key):
    return next(c for c in report["tiers"][tier]["checks"] if c["key"] == key)


# ---- the projection formula (architecture section 7.2) ----------------------------

def test_the_node_limit_is_the_lower_of_the_measured_throughput_and_85_percent_of_the_line_rate():
    assert node_limit({"node_line_rate_gbit": 10}, {"node_throughput_mb_s": 900.0})[0] == 900.0
    assert node_limit({"node_line_rate_gbit": 10}, {"node_throughput_mb_s": 1200.0})[0] == pytest.approx(1062.5)
    assert node_limit({"node_line_rate_gbit": 25}, {"node_throughput_mb_s": 1200.0})[0] == 1200.0
    limit, note = node_limit({"node_line_rate_gbit": 10}, None)
    assert limit is None and "node probe" in note
    assert node_limit({}, {"node_throughput_mb_s": 900.0})[0] is None


def test_the_nodes_needed_are_the_demand_over_the_node_limit_plus_one():
    # The deployment table of the architecture: at least 5 nodes at 10 TB/day and 9 at 100 TB/day, on 10 GbE.
    assert nodes_needed(3180 + 100, 1060) == 5
    assert nodes_needed(7420 + 1010, 1060) == 9
    assert nodes_needed(1060, 1060) == 2, "exactly one node of demand still needs the spare node"
    assert nodes_needed(1060.1, 1060) == 3


def test_a_store_with_enough_nodes_fits_the_burst_demand(profile):
    report = make(profile, results(s5=1060.0))
    burst = check_of(report, "100TB", "burst_bandwidth")
    assert burst["label"] == "projected" and burst["status"] == "fit"
    assert burst["projection"]["nodes_needed"] == 9 and burst["projection"]["nodes_declared"] == 9
    assert "8,430 MB/s needs 9 nodes of 1,060 MB/s" in burst["detail"]


def test_a_store_with_too_few_nodes_does_not_fit_and_the_report_names_the_nodes_needed(profile):
    report = make(profile, results(s5=1060.0), declared={**GOOD_DECLARED, "nodes": 6})
    burst = check_of(report, "100TB", "burst_bandwidth")
    assert burst["status"] == "no fit" and burst["projection"]["nodes_needed"] == 9
    assert burst["information_only"] is True, "the burst check never decides"
    assert report["tiers"]["100TB"]["result"] == "FIT", "every measured check passed"
    assert not any("Burst" in r for r in report["tiers"]["100TB"]["reasons"])
    warning = [f for f in report["flags"] if f["key"] == "burst_risk"]
    assert warning and "needs 9 nodes" in warning[0]["detail"] and "network bandwidth and the number of servers" in warning[0]["detail"]
    assert check_of(report, "10TB", "burst_bandwidth")["status"] == "fit", "6 nodes are enough for 5 needed at 10 TB/day"
    assert report["tiers"]["10TB"]["result"] == "FIT"


def test_a_load_balancer_below_the_read_demand_does_not_fit(profile):
    declared = {**GOOD_DECLARED, "load_balancer": {"model": "x", "capacity_mb_s": 5000}}
    burst = check_of(make(profile, results(s5=1060.0), declared=declared), "100TB", "burst_bandwidth")
    assert burst["status"] == "no fit" and "load balancer carries 5,000 MB/s" in burst["detail"]


def test_without_the_node_probe_the_projection_is_not_verified(profile):
    report = make(profile, results(s5=None))
    burst = check_of(report, "100TB", "burst_bandwidth")
    assert burst["status"] == "not verified" and burst["information_only"] is True
    assert "node probe" in burst["detail"]
    reasons = " ".join(report["tiers"]["100TB"]["reasons"])
    assert "Burst" not in reasons, "a projection that is only information cannot hold the result back"
    assert "Average search read bandwidth" in reasons, "the other 100 TB/day projections still decide"
    assert not [f for f in report["flags"] if f["key"] == "burst_risk"], "not verified is not a warning"


def test_a_slower_node_needs_more_nodes(profile):
    fast = check_of(make(profile, results(s5=1060.0)), "10TB", "burst_bandwidth")["projection"]["nodes_needed"]
    slow = check_of(make(profile, results(s5=500.0)), "10TB", "burst_bandwidth")["projection"]["nodes_needed"]
    assert (fast, slow) == (5, 8), "3,280 MB/s over 500 MB/s is 7 nodes, plus the spare"


# ---- the labels (architecture section 7.3) ----------------------------------------

def test_each_check_has_the_label_of_the_architecture(profile):
    report = make(profile)
    labels = {tier: {c["key"]: c["label"] for c in report["tiers"][tier]["checks"]} for tier in report["tiers"]}
    measured_both = ["base_rate", "stability", "ingestion_keep_up", "consistency", "latency", "existing", "searcher"]
    for tier in labels:
        assert all(labels[tier][k] == "measured" for k in measured_both), tier
        assert labels[tier]["burst_bandwidth"] == "projected"
    assert labels["10TB"]["average_bandwidth"] == "measured" and labels["100TB"]["average_bandwidth"] == "projected"
    assert labels["10TB"]["ingestion_peak"] == "measured" and labels["100TB"]["ingestion_peak"] == "projected"
    assert "writes_above_client" in labels["100TB"] and "writes_above_client" not in labels["10TB"]
    for tier in report["tiers"].values():
        assert {c["label"] for c in tier["checks"]} <= {"measured", "projected", "not verified"}


# ---- the result of a tier (architecture section 7.4) ------------------------------

def test_a_run_that_passes_everything_with_baselines_is_fit(profile):
    report = make(profile, results(s5=1060.0))
    assert {t["result"] for t in report["tiers"].values()} == {"FIT"}
    assert all(c["status"] in ("pass", "fit") for t in report["tiers"].values() for c in t["checks"])
    assert report["flags"] == [] or all(f["key"] != "client_limited" for f in report["flags"])


def test_without_a_baseline_no_tier_can_be_fit(profile):
    report = make(profile, results(s5=1060.0), baselines=False)
    for tier in report["tiers"].values():
        assert tier["result"] == "NOT VERIFIED"
        assert "hyperscaler baseline" in " ".join(tier["reasons"])


def test_a_failed_measured_check_is_no_fit_and_beats_a_missing_input(profile):
    # The base rate failed at 25,000, and the node probe is missing: the failure decides.
    report = make(profile, results(s3_fail_at=25000, soak_tier="10TB", s5=None))
    tier = report["tiers"]["100TB"]
    assert tier["result"] == "NO FIT"
    assert check_of(report, "100TB", "base_rate")["status"] == "fail"
    assert "25,000" in check_of(report, "100TB", "base_rate")["detail"]
    assert report["tiers"]["10TB"]["result"] == "FIT", "10 TB/day passed what it needs, and the missing node probe only affects information"


def test_the_soak_at_a_higher_tier_covers_the_lower_tier(profile):
    report = make(profile, results(s5=1060.0))
    for tier in ("10TB", "100TB"):
        assert check_of(report, tier, "stability")["status"] == "pass"
    report = make(profile, results(s3_fail_at=6250, soak_tier="10TB", s5=1060.0))
    assert check_of(report, "10TB", "stability")["status"] == "pass"
    assert check_of(report, "100TB", "stability")["status"] == "fail", "no soak ran at 100 TB/day"
    assert "did not run at this tier" in check_of(report, "100TB", "stability")["detail"]


def test_no_passing_base_rate_means_no_soak_and_both_tiers_fail(profile):
    res = results(s3_fail_at=2600, soak_tier=None, s5=1060.0)
    report = make(profile, res)
    assert {t["result"] for t in report["tiers"].values()} == {"NO FIT"}


def test_a_soak_shorter_than_an_hour_is_not_verified(profile):
    report = make(profile, results(s5=1060.0, soak_seconds=600))
    assert check_of(report, "100TB", "stability")["status"] == "not verified"
    assert "10 minutes" in check_of(report, "100TB", "stability")["detail"]


def test_a_failed_ingestion_part_fails_the_soak_checks(profile):
    res = results(s5=1060.0)
    res["stages"]["s6"]["parts"][1]["ingestion"] = ingestion_grade(passed=False)
    report = make(profile, res)
    assert check_of(report, "100TB", "ingestion_keep_up")["status"] == "fail"
    assert check_of(report, "100TB", "stability")["status"] == "fail"


def test_a_failed_consistency_probe_fails_the_check(profile):
    res = results(s5=1060.0)
    res["stages"]["s6"]["parts"][0]["consistency"] = {"passed": False, "probes": 36, "failed": 2, "by_kind": {}}
    assert check_of(make(profile, res), "100TB", "consistency")["status"] == "fail"


def test_a_latency_above_the_limit_fails_and_a_missing_limit_is_not_verified(profile):
    res = results(s5=1060.0)
    res["stages"]["s6"]["parts"][1]["ingestion"]["ops"]["merge_get"]["p99_s"] = 0.5  # the limit is 0.22 s
    report = make(profile, res)
    assert check_of(report, "100TB", "latency")["status"] == "fail"
    assert check_of(report, "100TB", "ingestion_keep_up")["status"] == "fail", "the latency failure is in the soak"
    assert "merge_get: p99 500 ms" in " ".join(report["tiers"]["100TB"]["reasons"])
    # A baseline with no ingestion latencies leaves those operations not verified.
    thin = baseline("aws", ["s3-2600", "s3-6250", "s3-12500", "s3-18750", "s3-25000", "s4-265", "s4-530", "s4-795", "s4-1060",
                            "s6-100TB-search", "s6-10TB-soak-search", "s7-10TB-search"])
    assert check_of(make(profile, results(s5=1060.0), baselines=[thin]), "100TB", "latency")["status"] == "not verified"


def test_a_baseline_that_arrives_later_grades_the_recorded_run(profile):
    """The run was graded with no limits. The report grades again with the baselines it is given."""
    res = results(s5=1060.0)
    for entry in res["stages"]["s3"]["steps"]:
        entry["evaluation"] = passing.evaluate_search_step(entry["step"], None)
        assert entry["evaluation"]["unverified_latency"]
    assert check_of(make(profile, res, baselines=False), "100TB", "latency")["status"] == "not verified"
    assert check_of(make(profile, res), "100TB", "latency")["status"] == "pass"
    slow = {**baseline("aws", ALL_STEPS)}
    slow["p99_s"] = {k: {op: 0.001 for op in v} for k, v in slow["p99_s"].items()}
    report = make(profile, res, baselines=[slow])
    assert check_of(report, "10TB", "base_rate")["status"] == "fail", "a recorded p99 of 20 ms against a limit of 1.1 ms"


def test_the_peak_is_measured_at_10_tb_and_projected_at_100_tb(profile):
    report = make(profile, results(s5=1060.0))
    peak10, peak100 = check_of(report, "10TB", "ingestion_peak"), check_of(report, "100TB", "ingestion_peak")
    assert peak10["label"] == "measured" and peak10["source"] == "S7"
    assert peak100["label"] == "projected"
    assert peak100["projection"]["demand_mb_s"] == 300 * 2 + 1010, "indexer writes at 2 times, merges at their average"
    res = results(s5=1060.0)
    res["stages"]["s7"]["ingestion"] = ingestion_grade(passed=False)
    assert check_of(make(profile, res), "10TB", "ingestion_peak")["status"] == "fail"


def test_a_step_that_stopped_because_of_the_client_leaves_the_base_rate_not_verified(profile):
    report = make(profile, results(s3_rates=(2600, 6250, 12500), client_limited_at=12500, s5=1060.0, soak_tier="10TB"))
    base = check_of(report, "100TB", "base_rate")
    assert base["status"] == "not verified" and "client became the limit" in base["detail"]
    assert check_of(report, "10TB", "base_rate")["status"] == "pass"
    assert any(f["key"] == "client_limited" for f in report["flags"])


def test_the_searcher_check_needs_a_step_at_the_line_rate(profile):
    res = results(s5=1060.0)
    res["stages"]["s4"]["steps"] = res["stages"]["s4"]["steps"][:3]
    assert check_of(make(profile, res), "10TB", "searcher")["status"] == "not verified"
    res = results(s5=1060.0)
    res["stages"]["s4"]["steps"][-1] = graded("s4-1060", rate=1060, gets=100, p99=0.5)
    assert check_of(make(profile, res), "10TB", "searcher")["status"] == "fail"


def test_compatibility_and_concurrency_come_from_the_existing_stages(profile, tmp_path):
    assert existing_stages(tmp_path)["status"] == "not verified"
    (tmp_path / "compat.json").write_text(json.dumps({"recommended_flavor": "none", "attempts": {"none": {"all_passed": True}}}))
    level = lambda c, s: {"concurrency": c, "speedup": s, "error_count": 0, "throttle_count": 0}
    (tmp_path / "fanout.json").write_text(json.dumps({"levels": [level(1, 1.0), level(8, 6.0)]}))
    (tmp_path / "put-fanout.json").write_text(json.dumps({"levels": [level(1, 1.0), level(8, 5.0)]}))
    assert existing_stages(tmp_path)["status"] == "pass"
    (tmp_path / "fanout.json").write_text(json.dumps({"levels": [level(1, 1.0), level(8, 1.2)]}))
    out = existing_stages(tmp_path)
    assert out["status"] == "fail" and "one at a time" in out["detail"]
    (tmp_path / "compat.json").write_text(json.dumps({"recommended_flavor": None, "attempts": {}}))
    assert existing_stages(tmp_path)["status"] == "fail"


# ---- the flags (architecture section 7.4) -----------------------------------------

def flag_keys(report):
    return {f["key"] for f in report["flags"]}


def test_a_ram_cache_above_a_third_of_the_data_set_is_cache_assisted(profile):
    # The search data set is 4.5 TB: a third is 1.5 TB.
    assert "cache_assisted" not in flag_keys(make(profile, declared={**GOOD_DECLARED, "ram_cache_gb": 1400}))
    assert "cache_assisted" in flag_keys(make(profile, declared={**GOOD_DECLARED, "ram_cache_gb": 1600}))
    assert "cache_assisted" in flag_keys(make(profile, declared={**GOOD_DECLARED, "ssd_cache_gb": 4600}))
    assert "cache_assisted" not in flag_keys(make(profile, declared={**GOOD_DECLARED, "ssd_cache_gb": 4000}))


def test_an_hdd_store_that_holds_a_small_data_set_is_short_stroke(profile):
    big = {**GOOD_DECLARED, "drives": {"count": 400, "class": "HDD", "raw_capacity_tb": 100}}
    assert "short_stroke" in flag_keys(make(profile, declared=big))
    full = {**GOOD_DECLARED, "drives": {"count": 400, "class": "HDD", "raw_capacity_tb": 40}}
    assert "short_stroke" not in flag_keys(make(profile, declared=full))
    ssd = {**GOOD_DECLARED, "drives": {"count": 400, "class": "SSD", "raw_capacity_tb": 100}}
    assert "short_stroke" not in flag_keys(make(profile, declared=ssd))


def test_drives_that_cannot_feed_the_read_demand_raise_backend_risk(profile):
    few = {**GOOD_DECLARED, "drives": {"count": 60, "class": "HDD", "raw_capacity_tb": 400}}
    report = make(profile, results(s5=1060.0), declared=few)
    assert "backend_risk" in flag_keys(report)
    assert report["projection"]["backend_estimate_mb_s"] == 3600
    assert "backend_risk" not in flag_keys(make(profile, results(s5=1060.0)))
    assert report["tiers"]["100TB"]["result"] == "FIT", "a flag never changes the result"


def test_flags_never_change_the_result(profile):
    plain = make(profile, results(s5=1060.0))
    flagged = make(profile, results(s5=1060.0), declared={**GOOD_DECLARED, "ram_cache_gb": 5000,
                                                         "drives": {"count": 1, "class": "HDD", "raw_capacity_tb": 1000}})
    assert {"cache_assisted", "short_stroke", "backend_risk"} <= flag_keys(flagged)
    assert {t: r["result"] for t, r in plain["tiers"].items()} == {t: r["result"] for t, r in flagged["tiers"].items()}


def test_the_drive_classes_are_checked_and_named_the_same_way():
    assert check_declared({"drives": {"class": "NVMe SSD", "count": 4}})["drives"]["class"] == "NVMe"
    assert check_declared({"drives": {"class": "nvme", "count": 4}})["drives"]["class"] == "NVMe"
    with pytest.raises(DeclaredError, match="HDD, SSD or NVMe"):
        check_declared({"drives": {"class": "tape", "count": 4}})
    with pytest.raises(DeclaredError, match="positive number"):
        check_declared({"nodes": 0})
    with pytest.raises(DeclaredError, match="load_balancer"):
        check_declared({"load_balancer": "big"})


def test_the_declared_values_load_from_a_file(tmp_path):
    path = tmp_path / "declared.yaml"
    path.write_text("nodes: 6\nnode_line_rate_gbit: 10\nload_balancer: none\ndrives: {count: 72, class: HDD, raw_capacity_tb: 800}\n"
                    "ram_cache_gb: 0\nssd_cache_gb: 0\nsoftware_version: '1.2'\n")
    declared = load_declared(path)
    assert declared["nodes"] == 6 and declared["drives"]["class"] == "HDD" and declared["load_balancer"] == "none"


# ---- the two clients ---------------------------------------------------------------

def test_the_soak_parts_of_both_clients_are_read_for_the_100_tb_checks(profile):
    first = results(s5=1060.0)
    ingestion_part = first["stages"]["s6"]["parts"].pop(1)
    second = {"schema": 1, "profile": "search-profile-v1", "clients": 2, "client_index": 1,
              "stages": {"s6": {"tier": "100TB", "parts": [ingestion_part]}}}
    first["clients"] = 2
    report = build_report(profile, [first, second], GOOD_DECLARED, [baseline()], OK_EXISTING)
    assert check_of(report, "100TB", "ingestion_keep_up")["status"] == "pass"
    assert report["clients"] == 2
    second["stages"]["s6"]["parts"][0]["ingestion"] = ingestion_grade(passed=False)
    report = build_report(profile, [first, second], GOOD_DECLARED, [baseline()], OK_EXISTING)
    assert check_of(report, "100TB", "ingestion_keep_up")["status"] == "fail"


# ---- the output ---------------------------------------------------------------------

def test_the_report_is_written_as_markdown_html_and_json(profile, tmp_path):
    report = make(profile, results(s5=1060.0))
    paths = write_report(report, tmp_path)
    assert set(paths) == {"json", "md", "html"} and all(p.exists() for p in paths.values())
    saved = json.loads(paths["json"].read_text())
    assert saved["tiers"]["100TB"]["verdict"] == "FIT" and saved["schema"] == 1
    md = paths["md"].read_text()
    assert "## 10TB per day: FIT" in md and "## Flags" in md and "## Projection" in md and "Assumptions:" in md
    assert "Front-end nodes scale linearly" in md
    assert "| Base search request rate | measured (S3) | pass |" in md


def test_the_reader_text_avoids_the_words_the_repository_forbids(profile):
    report = make(profile, results(s5=1060.0))
    text = (render_markdown(report) + render_html(report)).lower()
    for word in FORBIDDEN:
        assert word not in text, word
    assert "datadog byoc logs (byoc)" in text


def test_the_report_without_baselines_says_so(profile):
    md = render_markdown(make(profile, results(s5=1060.0), baselines=False))
    assert "No hyperscaler baseline was given" in md


def test_a_stop_at_s0_is_named_at_the_top(profile):
    res = {"schema": 1, "profile": "search-profile-v1", "clients": 1, "stopped_at": "s0",
           "stages": {"s0": {"nic_mbit": 1000, "stop": "The network card runs at 1000 Mbit/s. The test needs 10 GbE."}}}
    report = build_report(profile, [res], {}, [], None)
    md = render_markdown(report)
    assert "The test stopped at S0" in md and "10 GbE" in md
    assert {t["result"] for t in report["tiers"].values()} == {"NO FIT"} or {t["result"] for t in report["tiers"].values()} == {"NOT VERIFIED"}


def test_the_html_escapes_what_it_shows(profile):
    report = make(profile, results(s5=1060.0))
    report["tiers"]["10TB"]["reasons"] = ["<script>alert(1)</script>"]
    assert "<script>" not in render_html(report)


# ---- the baselines (step 9) ---------------------------------------------------------

def test_a_baseline_holds_the_p99_of_each_step_and_never_a_node_probe(profile):
    res = results(s5=None)
    made = baseline_module.make_baseline(res, provider="aws", region="us-east-1", run_id="b" * 32, machine="m5a.8xlarge",
                                         profile="search-profile-v1", date="2026-11-25")
    assert made["provider"] == "aws" and made["region"] == "us-east-1" and made["machine"] == "m5a.8xlarge"
    assert "s3-25000" in made["p99_s"] and "s4-1060" in made["p99_s"]
    assert made["p99_s"]["s3-2600"]["get_range_small"] == pytest.approx(0.02)
    assert "s6-100TB-ingestion" in made["p99_s"] and "indexer_put" in made["p99_s"]["s6-100TB-ingestion"]
    assert not any(name.startswith("s5") for name in made["p99_s"])
    assert baseline_module.check_baseline(made, "search-profile-v1", datetime.date(2026, 12, 1)) == []


def test_a_baseline_run_that_used_the_node_probe_is_refused():
    with pytest.raises(baseline_module.BaselineError, match="without the node probe"):
        baseline_module.make_baseline(results(s5=900.0), provider="aws", region="r", run_id="c" * 32, machine="m", profile="p")


def test_a_baseline_run_that_stopped_early_is_refused():
    res = results(s5=None)
    res["stopped_at"] = "s0"
    with pytest.raises(baseline_module.BaselineError, match="stopped at S0"):
        baseline_module.make_baseline(res, provider="aws", region="r", run_id="c" * 32, machine="m", profile="p")
    with pytest.raises(baseline_module.BaselineError, match="must be one of"):
        baseline_module.make_baseline(results(s5=None), provider="azure", region="r", run_id="c" * 32, machine="m", profile="p")


def test_steps_with_too_few_requests_give_no_baseline_p99():
    res = results(s5=None)
    res["stages"]["s3"]["steps"][0]["step"]["ops"]["get_range_large"]["requests"] = 20
    made = baseline_module.make_baseline(res, provider="gcs", region="us-central1", run_id="d" * 32, machine="n2-standard-16", profile="p")
    assert "get_range_large" not in made["p99_s"]["s3-2600"] and "get_range_small" in made["p99_s"]["s3-2600"]


def test_the_limit_uses_the_worst_baseline_and_only_the_common_steps():
    aws, gcs = baseline("aws", ["s3-2600"]), baseline("gcs", ["s3-2600", "s3-6250"])
    gcs["p99_s"]["s3-2600"]["get_range_small"] = 0.040
    assert passing.limit_for([aws, gcs], "s3-2600", "get_range_small") == pytest.approx(0.044)
    assert passing.limit_for([aws, gcs], "s3-6250", "get_range_small") == pytest.approx(0.0275), "only GCS ran this step"
    assert passing.limit_for([aws, gcs], "s3-12500", "get_range_small") is None


def test_a_baseline_file_must_say_where_and_when_it_was_measured(tmp_path):
    good = baseline("aws", ["s3-2600"])
    for key in ("provider", "region", "run_id", "date", "machine", "p99_s"):
        broken = {k: v for k, v in good.items() if k != key}
        assert any(key in p for p in baseline_module.check_baseline(broken, None, datetime.date(2026, 11, 25))), key
    assert any("not AWS S3 or Google" in p for p in baseline_module.check_baseline({**good, "provider": "azure"}))
    assert any("not a date" in p for p in baseline_module.check_baseline({**good, "date": "yesterday"}))
    assert any("not search-profile-v1" in p for p in baseline_module.check_baseline({**good, "profile": "search-profile-v0"}, "search-profile-v1"))


def test_an_old_baseline_warns_and_does_not_stop_the_run(tmp_path):
    old = {**baseline("aws", ["s3-2600"]), "date": "2025-01-01"}
    path = tmp_path / "old.json"
    path.write_text(json.dumps(old))
    loaded = baseline_module.load_baselines([path], None)
    assert "Measure it again every six months" in loaded[0]["warnings"][0]
    with pytest.raises(baseline_module.BaselineError, match="days old"):
        baseline_module.load_baselines([path], None, strict_age=True)
    broken = tmp_path / "broken.json"
    broken.write_text(json.dumps({"provider": "aws"}))
    with pytest.raises(baseline_module.BaselineError, match="no region"):
        baseline_module.load_baselines([broken], None)


def test_the_endpoints_of_the_hyperscalers():
    assert baseline_module.provider_endpoint("aws", "eu-west-1") == "https://s3.eu-west-1.amazonaws.com"
    assert baseline_module.provider_endpoint("gcs", "us-central1") == "https://storage.googleapis.com"
    assert baseline_module.PROVIDERS["gcs"]["flavor"] == "gcs"


def test_two_baseline_files_of_one_provider_add_their_steps():
    """The 100 TB/day soak of a hyperscaler may come from a second run. Each file holds its own steps."""
    first = baseline("aws", ["s3-2600", "s4-265"])
    second = baseline("aws", ["s6-100TB-search", "s6-100TB-ingestion"])
    both = [first, second]
    assert passing.limit_for(both, "s3-2600", "get_range_small") == pytest.approx(0.0275)
    assert passing.limit_for(both, "s6-100TB-search", "get_range_small") == pytest.approx(0.0275)
    assert passing.limit_for(both, "s6-100TB-ingestion", "merge_get") == pytest.approx(0.22)
    assert passing.limit_for([first], "s6-100TB-search", "get_range_small") is None, "one file alone has no 100 TB/day soak"


def test_a_run_limited_to_10_tb_reports_that_tier_alone(profile):
    res = results(s5=1060.0, soak_tier="10TB")
    res["max_tier"] = "10TB"
    report = make(profile, res)
    assert list(report["tiers"]) == ["10TB"] and report["max_tier"] == "10TB"
    md = render_markdown(report)
    assert "## 10TB per day" in md and "100TB" not in md
    assert "100TB" not in render_html(report)
    assert make(profile, results(s5=1060.0)).get("max_tier") == "100TB", "no limit: both tiers"
    assert list(make(profile, results(s5=1060.0))["tiers"]) == ["10TB", "100TB"]


def test_the_report_grades_the_ingestion_again_from_the_saved_rows(profile, tmp_path):
    """A run graded with an older rule keeps its result rows. The report grades them with the current rule."""
    from test_synthetic_pass import merge_rows, rows as ingestion_rows

    res = results(s5=1060.0, soak_tier="10TB")
    part = res["stages"]["s6"]["parts"][0]
    target = {"indexer_put_rate": 3.0, "merge_put_rate": 0.13, "merge_get_rate": 1.3, "delete_objects_per_s": 3.4}
    summary = {"measurement_duration_s": 1800.0, "target": target, "deleted_objects": 5800, "max_delete_age_s": 70.0}
    part["ingestion"] = {**ingestion_grade(passed=False), "summary": summary, "start_epoch": 1000.0,
                         "failures": ["keep-up: merge_get reached 90% of its target in the weakest window, below 95%"]}
    folder = tmp_path / "synthetic" / part["name"]
    folder.mkdir(parents=True)
    rows_ = merge_rows() + ingestion_rows("put_object", 5400, seconds=1800)
    (folder / "ingest_merge.jsonl").write_text("\n".join(json.dumps(r) for r in rows_))
    # No baseline here: this test is about the keep-up rule, not about latency.
    stored = build_report(profile, [res], GOOD_DECLARED, [], OK_EXISTING)
    assert check_of(stored, "10TB", "ingestion_keep_up")["status"] == "fail", "without the rows, the stored grade stands"
    again = build_report(profile, [res], GOOD_DECLARED, [], OK_EXISTING, run_dirs=[tmp_path])
    assert check_of(again, "10TB", "ingestion_keep_up")["status"] == "pass", "the saved rows give the current result"


# ---- the first step at or above the demand decides ---------------------------------------------

def test_a_failure_at_the_base_rate_fails_the_check_even_if_a_higher_step_passed(profile):
    """With --run-all-steps, a step above the base rate can pass after the step at the base rate failed."""
    res = results(s5=1060.0, soak_tier="10TB")
    steps = res["stages"]["s3"]["steps"]
    steps[0] = graded("s3-2600", rate=2600, gets=100, p99=0.5)
    assert steps[0]["evaluation"]["passed"] is False and steps[1]["evaluation"]["passed"] is True
    base = check_of(make(profile, res), "10TB", "base_rate")
    assert base["status"] == "fail" and "2,600" in base["detail"]


def test_the_passing_check_names_the_highest_passing_step_too(profile):
    base = check_of(make(profile, results(s5=1060.0)), "10TB", "base_rate")
    assert base["status"] == "pass" and "The highest passing step was 25,000" in base["detail"]


def test_the_average_bandwidth_is_decided_by_the_first_step_at_or_above_it(profile):
    res = results(s5=1060.0, soak_tier="10TB")
    res["stages"]["s4"]["steps"][0] = graded("s4-265", rate=265, gets=100, p99=0.5)  # the first step above 220 MB/s fails
    avg = check_of(make(profile, res), "10TB", "average_bandwidth")
    assert avg["status"] == "fail" and "265" in avg["detail"], "the steps above it pass, and still do not hide that"


# ---- a second run that replaces some stages ------------------------------------------------------

def test_the_stages_of_a_second_run_replace_the_old_ones_and_the_old_ones_stay_visible(profile):
    from src.synthetic_report import merge_results

    first = results(s5=1060.0, soak_tier="10TB")
    first["stages"]["s4"]["steps"][2] = graded("s4-795", rate=795, gets=100, p99=0.5)
    second = results(s5=1060.0, soak_tier="10TB")
    merged = merge_results(first, second, ["s4"])
    assert merged["stages"]["s4"] == second["stages"]["s4"]
    assert merged["earlier_attempts"]["s4"] == [first["stages"]["s4"]], "the old stage is kept, not lost"
    assert merged["stages"]["s3"] == first["stages"]["s3"], "the stages that were not named stay"
    report = build_report(profile, [merged], GOOD_DECLARED, [baseline()], OK_EXISTING)
    assert check_of(report, "10TB", "searcher")["status"] == "pass", "the new S4 decides"
    assert [(a["stage"], a["attempt"]) for a in report["earlier_attempts"]] == [("s4", 1)]
    assert any(r["name"] == "s4-795" and r["passed"] is False for r in report["earlier_attempts"][0]["rows"])
    md = render_markdown(report)
    assert "## Earlier attempts of repeated stages" in md and "s4-795" in md
    assert "Earlier attempts" in render_html(report)


def test_a_second_run_of_another_profile_or_without_the_stage_is_refused(profile):
    from src.synthetic_report import merge_results

    first = results(s5=1060.0)
    other = results(s5=1060.0)
    other["profile"] = "search-profile-v9"
    with pytest.raises(ValueError, match="different profiles"):
        merge_results(first, other, ["s4"])
    partial = {"profile": first["profile"], "stages": {"s3": first["stages"]["s3"]}}
    with pytest.raises(ValueError, match="holds no stage s4"):
        merge_results(first, partial, ["s4"])


def test_a_report_without_replaced_stages_has_no_earlier_attempts(profile):
    report = make(profile, results(s5=1060.0))
    assert report["earlier_attempts"] == []
    assert "Earlier attempts" not in render_markdown(report)


def test_the_replace_options_go_together(tmp_path):
    from test_synthetic_report import results as make_results

    (tmp_path / "synthetic.json").write_text(json.dumps(make_results(s5=1060.0)))
    from run_validation import main
    with pytest.raises(SystemExit):
        main(["synthetic-report", "--run-dir", str(tmp_path), "--replace-from", str(tmp_path)])


def test_the_replace_options_build_the_merged_report(tmp_path, capsys):
    from run_validation import main

    first = results(s5=1060.0, soak_tier="10TB")
    first["stages"]["s4"]["steps"][2] = graded("s4-795", rate=795, gets=100, p99=0.5)
    (tmp_path / "first").mkdir(), (tmp_path / "second").mkdir()
    (tmp_path / "first" / "synthetic.json").write_text(json.dumps(first))
    (tmp_path / "second" / "synthetic.json").write_text(json.dumps(results(s5=1060.0, soak_tier="10TB")))
    base = tmp_path / "base.json"
    base.write_text(json.dumps(baseline("aws")))
    assert main(["synthetic-report", "--run-dir", str(tmp_path / "first"), "--replace-from", str(tmp_path / "second"),
                 "--replace-stages", "s4", "--baseline", str(base), "--out", str(tmp_path / "out")]) == 0
    report = json.loads((tmp_path / "out" / "synthetic-report.json").read_text())
    assert report["earlier_attempts"] and report["earlier_attempts"][0]["stage"] == "s4"


# ---- the comparison with the baselines -------------------------------------------------

def test_the_comparison_holds_the_store_and_each_provider_at_each_step(profile):
    report = make(profile, results(s5=1060.0))
    rows = {(c["step"], c["size"]): c for c in report["comparison"]}
    small = rows[("s3-2600", "small")]
    assert small["store_ms"] == pytest.approx(20) and small["aws_ms"] == pytest.approx(25) and small["gcs_ms"] == pytest.approx(25)
    assert small["limit_ms"] == pytest.approx(25 * 1.1)
    assert {"small", "large"} == {c["size"] for c in report["comparison"] if c["step"] == "s4-265"}


def test_a_step_that_no_baseline_ran_is_left_out_of_the_comparison(profile):
    thin = baseline("aws", ["s3-2600"])
    report = make(profile, results(s5=1060.0), baselines=[thin])
    assert {c["step"] for c in report["comparison"]} == {"s3-2600"}
    assert make(profile, results(s5=1060.0), baselines=False)["comparison"] == []


def test_the_html_charts_show_both_baselines_one_limit_and_the_values(profile):
    report = make(profile, results(s5=1060.0))
    page = render_html(report)
    assert "Comparison with the baselines" in page and page.count("<svg") == 2, "one chart for small reads, one for large reads"
    for label in ("This store", "AWS S3", "Google Cloud", "Limit: 110%", "Worst baseline: 100%", "S4 burst, 265 MB/s", "S3 2,600 GETs/s"):
        assert label in page
    assert "Show the values as a table" in page
    over = sum(1 for c in report["comparison"] if c["store_ms"] > c["limit_ms"])
    assert page.count(f"fill='{report_module.OVER_COLOUR}'><title>This store") == over, "only a store bar above its limit is red"


def test_a_store_bar_above_the_limit_is_red_and_the_axis_grows_to_hold_it(profile):
    res = results(s5=1060.0)
    fast = {**baseline("aws", ALL_STEPS)}
    fast["p99_s"] = {k: {op_: 0.001 for op_ in v} for k, v in fast["p99_s"].items()}
    page = render_html(make(profile, res, baselines=[fast]))
    assert f"fill='{report_module.OVER_COLOUR}'><title>This store" in page
    assert "2,000%" not in page and "100%" in page


def test_the_markdown_comparison_table_shows_the_ratio_to_the_worst_baseline(profile):
    md = render_markdown(make(profile, results(s5=1060.0)))
    assert "## Comparison with the baselines" in md
    assert "| s3-2600 | small | 20 | 25 | 25 | 28 | 0.80 |" in md


# ---- a node probe that only found a floor -----------------------------------------------

def test_the_node_limit_has_an_upper_bound_only_when_the_client_limited_the_probe():
    declared = {"node_line_rate_gbit": 25}
    assert node_limit_upper(declared, {"node_throughput_mb_s": 1060.0, "lower_limit": True}) == pytest.approx(2656.25)
    assert node_limit_upper(declared, {"node_throughput_mb_s": 1060.0, "lower_limit": False}) is None
    assert node_limit_upper({}, {"node_throughput_mb_s": 1060.0, "lower_limit": True}) is None
    assert node_limit_upper({"node_line_rate_gbit": 10}, {"node_throughput_mb_s": 1062.5, "lower_limit": True}) is None, "the floor is already at the cap"


def test_a_floor_that_is_enough_is_a_fit_a_range_that_may_be_enough_is_not_verified_and_a_range_that_is_not_is_a_no_fit():
    declared = {"nodes": 3}
    assert project_demand("x", 1500, declared, 1060, "m", 2656)["status"] == "fit", "2 + 1 nodes at the floor"
    unsure = project_demand("x", 3280, declared, 1060, "m", 2656)
    assert unsure["status"] == "not verified" and unsure["nodes_needed"] == 5 and unsure["nodes_needed_at_top"] == 3
    assert "between 1,060 and 2,656 MB/s" in unsure["detail"]
    assert project_demand("x", 3280, declared, 1060, "m", None)["status"] == "no fit", "a real limit, not a floor"
    assert project_demand("x", 9000, declared, 1060, "m", 2656)["status"] == "no fit", "even the top of the range is too low"


def test_the_burst_check_is_information_only_and_the_report_says_why(profile):
    report = make(profile, results(s5=1060.0))
    md, page = render_markdown(report), render_html(report)
    assert "| Burst search read bandwidth | projected (projection) | information only: " in md
    for text in (md, page):
        assert "The burst check is information only" in text
        assert "network bandwidth and the number of servers" in text and "Drive type, RAM and CPU speed matter much less" in text
    assert report["projection"]["burst_note"] in md
    other = [c for c in report["tiers"]["10TB"]["checks"] if c["key"] != "burst_bandwidth"]
    assert not any(c.get("information_only") for c in other), "only the burst check is information only"


def test_a_floor_node_probe_that_cannot_prove_the_burst_does_not_stop_a_fit(profile):
    """The single-client case: one client reached 1,060 MB/s, the limit of the client, and the node limit lies above it."""
    res = results(s5=1060.0)
    res["stages"]["s5"]["lower_limit"] = True
    report = make(profile, res, declared={**GOOD_DECLARED, "nodes": 3, "node_line_rate_gbit": 25})
    burst = check_of(report, "10TB", "burst_bandwidth")
    assert burst["status"] in ("not verified", "fit") and burst["information_only"] is True
    assert report["tiers"]["10TB"]["result"] == "FIT"
