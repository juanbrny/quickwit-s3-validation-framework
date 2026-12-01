"""
The stage runner of the synthetic test: stages S0 to S7, against `moto`.

The run uses a profile shrunk to kilobytes and durations of a few seconds. The
rules are the real ones: the order of the stages, the roles of the clients, the
stop rule, the soak tier and the files each stage keeps. They run only when the
engine is built, with `cargo build --release --manifest-path loadgen/Cargo.toml`.
"""
import json
import time

import boto3
import pytest

from src import load_engine, synthetic_stages
from src.qw_s3_client import QwS3Config
from src.search_profile import load_profile
from src.synthetic_stages import Plan, StageRunner, highest_passing_tier, roles, write_scale

RUN_ID = "0123456789abcdef0123456789abcdef"
built = pytest.mark.skipif(load_engine.find_engine() is None, reason="the Rust load engine is not built")


@pytest.fixture(scope="module")
def profile():
    return load_profile()


def tiny_profiles(profile, base_rates=(30, 60)):
    """Both tiers, with every object a few thousand times smaller and every rate low."""
    out = {}
    for tier, base in zip(("10TB", "100TB"), base_rates):
        p = profile.engine_profile(tier)
        p["dataset"].update(objects=12, object_bytes=3_000_000, prefixes=4)
        p["reads"].update(small_bytes=2_000, large_bytes=100_000)
        p["multipart_threshold_bytes"] = 1_000_000
        p["logical_splits"], p["fan_out_target"] = 100, 5
        p["search"]["base_get_rate"] = base
        p["ingestion_space"].update(max_bytes=300_000_000, read_pool_bytes=1_000_000, object_ttl_s=2,
                                    commit_timeout_s=1, delete_batch=3)
        p["ingestion"].update(indexer_put_rate=3, indexer_put_bytes=100_000, indexer_mb_s=0.3, merge_get_rate=3,
                              merge_get_bytes=300_000, merge_read_mb_s=0.9, merge_put_rate=1, merge_put_bytes=1_500_000,
                              merge_write_mb_s=1.5, total_write_mb_s=1.8, delete_objects_per_s=4, peak_ratio=2)
        out[tier] = p
    return out


def tiny_plan(**overrides):
    plan = Plan(step_s=4, burst_step_s=4, cold_s=3, soak_s=8, peak_s=5, ceiling_s=2, s3_rates=(30, 60), s4_rates=(1, 2), s5_rates=(1, 2),
                cold_rate=40, ceiling_objects=2, ceiling_concurrency=2, build_concurrency=4, pool_concurrency=2, pool_objects=3, build_objects=12)
    for key, value in overrides.items():
        setattr(plan, key, value)
    return plan


def make_runner(profile, endpoint, bucket, run_dir, plan=None, baselines=None, profiles=None, announce=lambda *_: None):
    s3 = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id="testing", aws_secret_access_key="testing",
                      region_name="us-east-1")
    try:
        s3.create_bucket(Bucket=bucket)
    except s3.exceptions.BucketAlreadyOwnedByYou:
        pass
    cfg = QwS3Config.from_flavor("none", endpoint, "testing", "testing")
    cfg.force_path_style = True
    runner = StageRunner(load_engine.find_engine(), profile, cfg, bucket, run_dir, RUN_ID, plan or tiny_plan(),
                         baselines=baselines, announce=announce,
                         engine_profiles=profiles or tiny_profiles(profile))
    return runner, s3


# ---- the roles of the clients (architecture section 4) -------------------------

def test_one_client_runs_search_and_ingestion_together_at_10_tb():
    assert roles("10TB", 1, 0)["parts"] == [{"name": "soak", "search": "base", "ingestion": "average"}]


def test_one_client_runs_two_soak_parts_at_100_tb():
    parts = roles("100TB", 1, 0)["parts"]
    assert [(p["search"], p["ingestion"]) for p in parts] == [("base", None), (None, "average")]


def test_two_clients_split_the_load_at_each_tier():
    ten = [roles("10TB", 2, i)["parts"][0] for i in (0, 1)]
    assert (ten[0]["search"], ten[0]["ingestion"]) == ("base", "average")
    assert (ten[1]["search"], ten[1]["ingestion"]) == ("bursts", None), "client 2 sends the searcher bursts"
    hundred = [roles("100TB", 2, i)["parts"][0] for i in (0, 1)]
    assert (hundred[0]["search"], hundred[0]["ingestion"]) == ("base", None), "client 1 runs the search base"
    assert (hundred[1]["search"], hundred[1]["ingestion"]) == (None, "average"), "client 2 runs the ingestion"


def test_the_test_never_uses_more_than_two_clients():
    for clients, index in ((3, 0), (0, 0), (2, 2), (1, 1)):
        with pytest.raises(ValueError, match="one or two clients"):
            roles("10TB", clients, index)


def test_the_soak_runs_at_the_highest_tier_whose_base_rate_passed(profile):
    rates = {"10TB": 2600, "100TB": 25000}
    step = lambda rate, passed: {"rate": rate, "evaluation": {"passed": passed}}
    assert highest_passing_tier({"steps": [step(2600, True), step(6250, True), step(25000, True)]}, rates) == "100TB"
    assert highest_passing_tier({"steps": [step(2600, True), step(6250, False)]}, rates) == "10TB"
    assert highest_passing_tier({"steps": [step(2600, False)]}, rates) is None
    assert highest_passing_tier({"steps": [step(2600, None)]}, rates) is None, "a client-limited step is no result"
    assert highest_passing_tier({"steps": []}, rates) is None


def test_writes_above_one_client_are_scaled_to_the_link(profile):
    assert write_scale(profile.tier("10TB"), 1060) == 1.0
    assert write_scale(profile.tier("100TB"), 1060) == pytest.approx(1060 / 1310)


def test_the_default_s3_steps_follow_the_architecture():
    rates = Plan().s3_plan()
    assert rates[:5] == [2600, 6250, 12500, 18750, 25000]
    assert rates[5] == 31250 and rates[-1] <= synthetic_stages.S3_LAST_RATE
    assert synthetic_stages.S4_RATES == (265, 530, 795, 1060) and synthetic_stages.S5_RATES == (795, 1060)
    assert (Plan().step_s, Plan().cold_s, Plan().soak_s, Plan().peak_s) == (600, 300, 3600, 900)


def test_the_s4_and_s5_steps_are_bursts_not_ten_minute_loads():
    # The longest searcher burst seen in BYOC run 5 was 44 seconds.
    assert Plan().burst_step_s == 60 and Plan().burst_step_s > 44


# ---- the whole run -------------------------------------------------------------

@built
def test_a_run_goes_through_every_stage(profile, moto_server_endpoint, tmp_path):
    log = []
    runner, s3 = make_runner(profile, moto_server_endpoint, "stages-all", tmp_path,
                             plan=tiny_plan(node_address="127.0.0.1"), announce=log.append)
    results = runner.run()
    stages = results["stages"]
    assert list(stages) == ["s0", "s1", "s2", "s3", "s4", "s5", "s6", "s7"]
    assert not results.get("stopped_at")
    # S0: the path ceiling, and no stop.
    assert stages["s0"]["stop"] is None and stages["s0"]["path_ceiling_mb_s"] > 0
    # S1: the data set, 12 objects, under the run folder.
    assert stages["s1"]["objects_written"] == 12 and stages["s1"]["objects_failed"] == 0
    # S2: a cold probe that read ranges once.
    assert stages["s2"]["step"]["cold"] is True and stages["s2"]["step"]["cold_repeats"] == 0
    # S3: both rates ran, the highest tier is the one of the 60 GETs per second.
    s3_steps = stages["s3"]["steps"]
    assert [s["rate"] for s in s3_steps] == [30, 60] and all(s["evaluation"]["passed"] for s in s3_steps), \
        [s["evaluation"]["failures"] for s in s3_steps]
    assert stages["s3"]["ingestion"]["indexer_puts_scheduled"] > 0, "the ingestion ran in the background"
    assert results["soak_tier"] == "100TB"
    # S4 and S5: throughput steps, and the same steps through one node.
    assert [s["rate"] for s in stages["s4"]["steps"]] == [1, 2]
    assert [s["rate"] for s in stages["s5"]["steps"]] == [1, 2] and stages["s5"]["node_throughput_mb_s"] > 0
    # S6: two soak parts at 100 TB/day with one client, search first, then ingestion.
    parts = stages["s6"]["parts"]
    assert [p["part"] for p in parts] == ["search", "ingestion"]
    assert parts[0]["search"]["evaluation"]["passed"] and parts[1]["ingestion"]["passed"], parts[1]["ingestion"]["failures"]
    assert all(p["consistency"]["passed"] and p["consistency"]["probes"] >= 3 for p in parts)
    # S7: 10 TB/day only, the ingestion peak with the search base.
    assert stages["s7"]["tier"] == "10TB" and stages["s7"]["ingestion"]["summary"]["peak"] is True
    assert any("S7" in line for line in log)
    # Nothing outside the run folder.
    keys = [o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket="stages-all") for o in page.get("Contents", [])]
    assert keys and all(k.startswith(f"qwcert/{RUN_ID}/synthetic/") for k in keys)


@built
def test_each_stage_keeps_the_files_the_report_needs(profile, moto_server_endpoint, tmp_path):
    runner, _ = make_runner(profile, moto_server_endpoint, "stages-files", tmp_path, plan=tiny_plan(node_address="127.0.0.1"))
    runner.run()
    base = tmp_path / "synthetic"
    for stage in ("s2", "s3", "s4", "s5"):
        folder = base / ("s2" if stage == "s2" else stage)
        for name in ("steps.jsonl", "seconds.jsonl", "histograms.jsonl", "client.jsonl", "sample.jsonl"):
            assert (folder / name).exists(), f"{stage}/{name}"
    steps = [json.loads(line) for line in (base / "s3" / "steps.jsonl").read_text().splitlines()]
    assert [s["name"] for s in steps] == ["s3-30", "s3-60"]
    assert "per_second" not in steps[0]["ops"]["get_range_small"], "per-second totals live in seconds.jsonl"
    seconds = [json.loads(line) for line in (base / "s3" / "seconds.jsonl").read_text().splitlines()]
    assert {r["op"] for r in seconds} == {"get_range_small", "get_range_large", "query_wall_clock"}
    histograms = [json.loads(line) for line in (base / "s3" / "histograms.jsonl").read_text().splitlines()]
    assert histograms and all(b[1] > 0 for h in histograms for b in h["buckets"])
    sample = [json.loads(line) for line in (base / "s3" / "sample.jsonl").read_text().splitlines()]
    total = sum(r["requests"] for r in seconds if r["op"] != "query_wall_clock")
    # A random 1% sample of a few hundred requests may hold none, so only the upper bound is fixed.
    assert len(sample) <= total * 0.05, "a 1% sample of the raw requests, never more"
    assert all({"step", "ts", "op", "ok", "latency_s", "bytes"} <= set(r) for r in sample)
    assert (base / "s1" / "build.jsonl").exists() and (base / "s6-100TB-ingestion" / "ingest_merge.jsonl").exists()
    saved = json.loads((tmp_path / "synthetic.json").read_text())
    assert saved["schema"] == 1 and saved["profile"] == "search-profile-v1"


@built
def test_the_steps_stop_when_a_pass_limit_breaks(profile, moto_server_endpoint, tmp_path):
    """A baseline that is far faster than the store makes the first step fail. The later steps must not run."""
    baseline = {"provider": "aws", "p99_s": {"s3-30": {"get_range_small": 1e-6, "get_range_large": 1e-6}}}
    runner, _ = make_runner(profile, moto_server_endpoint, "stages-stop", tmp_path, baselines=[baseline],
                            plan=tiny_plan(s3_rates=(30, 60, 90)))
    runner.s0(), runner.s1()
    out = runner.s3()
    assert [s["step"]["name"] for s in out["steps"]] == ["s3-30"], "the engine stopped after the first step"
    assert out["steps"][0]["evaluation"]["passed"] is False
    assert "pass limit broke" in out["stopped"] and "p99" in out["stopped"]
    assert highest_passing_tier(out, {"10TB": 30, "100TB": 60}) is None
    # No soak without a passing base rate.


@built
def test_the_run_stops_at_s0_when_the_card_is_below_10_gbe(profile, moto_server_endpoint, tmp_path, monkeypatch):
    monkeypatch.setattr(synthetic_stages, "nic_speed_mbit", lambda: 1000)
    runner, _ = make_runner(profile, moto_server_endpoint, "stages-nic", tmp_path)
    results = runner.run()
    assert results["stopped_at"] == "s0" and list(results["stages"]) == ["s0"]
    assert "10 GbE" in results["stages"]["s0"]["stop"]


@built
def test_the_second_client_runs_only_its_part_of_the_soak(profile, moto_server_endpoint, tmp_path):
    # A start time 30 seconds in the past: the client is late, and by how much is known.
    plan = tiny_plan(clients=2, client_index=1, tier="10TB", soak_start_at=time.time() - 30, build_objects=12, burst_mb_s=2)
    runner, _ = make_runner(profile, moto_server_endpoint, "stages-two", tmp_path, plan=plan)
    results = runner.run()
    assert list(results["stages"]) == ["s0", "s1", "s6"], "no S2 to S5, and no S7"
    assert results["stages"]["s1"]["objects_planned"] == 6, "each client builds half of the data set"
    part = results["stages"]["s6"]["parts"][0]
    assert part["part"] == "bursts" and part["search"]["step"]["target"]["pattern"] == {"on_s": 30, "off_s": 270}
    assert part["search"]["step"]["active_seconds"] <= 8.5
    assert 30 <= results["stages"]["s6"]["late_start_s"] < 120, "the report names a late start"


@built
def test_two_clients_build_different_halves_of_the_data_set(profile, moto_server_endpoint, tmp_path):
    first, s3 = make_runner(profile, moto_server_endpoint, "stages-halves", tmp_path / "a", plan=tiny_plan(clients=2, client_index=0))
    second, _ = make_runner(profile, moto_server_endpoint, "stages-halves", tmp_path / "b", plan=tiny_plan(clients=2, client_index=1))
    first.s1()
    listing = lambda: {o["Key"] for o in s3.list_objects_v2(Bucket="stages-halves", Prefix=f"qwcert/{RUN_ID}/synthetic/search")["Contents"]}
    keys_a = listing()
    second.s1()
    keys_b = listing() - keys_a
    number = lambda k: int(k.rsplit("/o", 1)[1][:5])
    assert len(keys_a) == 6 and all(number(k) % 2 == 0 for k in keys_a), "client 1 writes the even objects"
    assert len(keys_b) == 6 and all(number(k) % 2 == 1 for k in keys_b), "client 2 writes the odd objects"


# ---- the requests in flight follow the searchers (BYOC: 10,000 for each node) ---------

def real_runner(profile, tmp_path):
    cfg = QwS3Config.from_flavor("none", "https://s3.example.test", "AK", "SECRET")
    return StageRunner("/nonexistent", profile, cfg, "bucket", tmp_path, RUN_ID, Plan())


def test_a_cluster_sends_10000_requests_for_each_searcher(profile, tmp_path):
    runner = real_runner(profile, tmp_path)
    assert runner.cluster_concurrency("10TB") == 3 * 10_000, "3 searchers at 10 TB/day"
    assert runner.cluster_concurrency("100TB") == 7 * 10_000, "7 searchers at 100 TB/day"


def test_each_stage_caps_its_requests_like_the_searchers_it_plays(profile, tmp_path):
    runner = real_runner(profile, tmp_path)
    settings = runner.settings("steps", "s3", "10TB", max_concurrency=runner.cluster_concurrency("100TB"))
    assert settings["storage"]["max_concurrency"] == 70_000
    one_searcher = runner.settings("steps", "s4", "10TB", max_concurrency=synthetic_stages.SEARCHER_CONCURRENCY)
    assert one_searcher["storage"]["max_concurrency"] == 10_000, "one client plays one searcher"
    assert runner.settings("ingest", "other", "10TB")["storage"]["max_concurrency"] >= 10_000


def test_a_soak_in_two_parts_takes_90_minutes_and_a_soak_in_one_part_takes_60(profile, tmp_path):
    runner = real_runner(profile, tmp_path)
    one_part = roles("10TB", 1, 0)
    two_parts = roles("100TB", 1, 0)
    assert runner.part_seconds("10TB", one_part) == 3600
    assert runner.part_seconds("100TB", two_parts) == 2700, "two parts of 45 minutes, 90 in all"
    assert runner.part_seconds("100TB", roles("100TB", 2, 0)) == 3600, "with two clients the parts run side by side"


# ---- a baseline pass that adds the 100 TB/day soak ---------------------------------------

@built
def test_a_run_limited_to_some_stages_forces_the_soak_to_a_tier(profile, moto_server_endpoint, tmp_path):
    """A hyperscaler may not reach the 100 TB/day base rate from one client. Its baseline still needs
    the 100 TB/day soak, so the run names the stages and the tier."""
    plan = tiny_plan(only=("s0", "s1", "s6"), tier="100TB")
    runner, _ = make_runner(profile, moto_server_endpoint, "stages-only", tmp_path, plan=plan)
    results = runner.run()
    assert list(results["stages"]) == ["s0", "s1", "s6"], "no S2 to S5 and no S7"
    assert results["soak_tier"] == "100TB"
    parts = results["stages"]["s6"]["parts"]
    assert [p["part"] for p in parts] == ["search", "ingestion"], "100 TB/day with one client: two parts"
    assert all(p["tier"] == "100TB" for p in parts)
    assert parts[0]["seconds"] == 6, "two parts of 45 minutes: 0.75 of the soak time (8 s here)"
    assert parts[0]["search"]["step"]["name"] == "s6-100TB-search-search"


@built
def test_a_forced_tier_wins_over_what_s3_showed(profile, moto_server_endpoint, tmp_path):
    """S3 ran at rates the tiny store passes for 10 TB/day only. The forced tier still sets the soak."""
    plan = tiny_plan(only=("s0", "s1", "s3", "s6"), tier="100TB", s3_rates=(30,))
    runner, _ = make_runner(profile, moto_server_endpoint, "stages-forced", tmp_path, plan=plan,
                            profiles=tiny_profiles(profile, base_rates=(30, 60)))
    results = runner.run()
    assert list(results["stages"]) == ["s0", "s1", "s3", "s6"]
    assert results["soak_tier"] == "100TB", "S3 reached 30 GETs/s: enough for 10 TB/day, not for 100 TB/day"


def test_the_stages_to_run_are_named_in_order_and_checked():
    from run_validation import parse_stages
    import argparse
    assert parse_stages("s6,s0,S1,s1") == ("s0", "s1", "s6")
    for bad in ("s8", "s0,x", "", "soak"):
        with pytest.raises(argparse.ArgumentTypeError):
            parse_stages(bad)


def test_a_run_with_no_limit_runs_every_stage():
    assert Plan().only is None
    runner = StageRunner.__new__(StageRunner)
    runner.plan = Plan()
    assert all(runner.wants(s) for s in ("s0", "s3", "s7"))
    runner.plan = Plan(only=("s6",))
    assert runner.wants("s6") and not runner.wants("s3")


# ---- a store built for 10 TB/day is tested at 10 TB/day only -------------------------------

def test_a_10_tb_run_stops_s3_at_the_peak_of_the_tier():
    # The base rate of 10 TB/day is 2,600 GETs/s and its peak is 9,000. Nothing above the peak runs.
    assert Plan(max_tier="10TB").s3_plan(peak=9000) == [2600, 6250, 9000]
    assert max(Plan(max_tier="10TB").s3_plan(peak=9000)) == 9000
    # Without the limit, the steps go on up to what one client can receive.
    assert Plan().s3_plan(peak=9000)[:5] == [2600, 6250, 12500, 18750, 25000]
    assert Plan().max_tier == "100TB"


def test_explicit_s3_rates_win_over_the_tier_limit():
    assert Plan(max_tier="10TB", s3_rates=(2600, 6250, 9000, 10800)).s3_plan(peak=9000) == [2600, 6250, 9000, 10800]


def test_the_s3_rates_option_is_checked():
    from run_validation import parse_rates
    import argparse
    assert parse_rates("2600, 6250,9000") == [2600, 6250, 9000]
    assert parse_rates("1500.5") == [1500.5]
    for bad in ("", "a,b", "0", "-5,10"):
        with pytest.raises(argparse.ArgumentTypeError):
            parse_rates(bad)


@built
def test_a_run_limited_to_10_tb_never_soaks_above_it(profile, moto_server_endpoint, tmp_path):
    """S3 passes the 100 TB/day base rate on this tiny store. The soak still runs at 10 TB/day."""
    plan = tiny_plan(only=("s0", "s1", "s3", "s6"), max_tier="10TB", s3_rates=(30, 60))
    runner, _ = make_runner(profile, moto_server_endpoint, "stages-max10", tmp_path, plan=plan)
    results = runner.run()
    assert results["max_tier"] == "10TB"
    assert [e["rate"] for e in results["stages"]["s3"]["steps"]] == [30, 60], "both steps passed: 100 TB/day would qualify"
    assert results["soak_tier"] == "10TB", "capped at the highest tier to test"
    assert [p["tier"] for p in results["stages"]["s6"]["parts"]] == ["10TB"]


# ---- run all steps -------------------------------------------------------------------------------

@built
def test_the_steps_go_on_after_a_failure_when_asked_to_run_all_of_them(profile, moto_server_endpoint, tmp_path):
    """The first step breaks its limit. Without the option, the steps stop there. With it, they all run."""
    baseline = {"provider": "aws", "p99_s": {"s3-30": {"get_range_small": 1e-6, "get_range_large": 1e-6}}}
    runner, _ = make_runner(profile, moto_server_endpoint, "stages-all-steps", tmp_path, baselines=[baseline],
                            plan=tiny_plan(s3_rates=(30, 60, 90), run_all_steps=True))
    runner.s0(), runner.s1()
    out = runner.s3()
    assert [s["step"]["name"] for s in out["steps"]] == ["s3-30", "s3-60", "s3-90"], "every step ran"
    assert [s["evaluation"]["passed"] for s in out["steps"]][0] is False
    assert out["steps"][1]["evaluation"]["passed"] is True, "a later step is graded on its own"


def test_run_all_steps_is_off_unless_asked():
    assert Plan().run_all_steps is False
    assert Plan(run_all_steps=True).run_all_steps is True
