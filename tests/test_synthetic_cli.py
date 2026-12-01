"""
The `synthetic` and `synthetic-report` commands, through `main()`.

The end-to-end runs use `moto`, a profile shrunk to kilobytes and durations of
a few seconds. The command line, the run store, the engine, the report and the
cleanup are the real ones.
"""
import json
import time

import boto3
import pytest

import run_validation
from run_validation import main
from src import load_engine, synthetic_stages
from src.synthetic_stages import Plan, StageRunner
from test_synthetic_stages import tiny_profiles
from src.search_profile import load_profile

KEYS = ["--access-key", "testing", "--secret-key", "testing"]
built = pytest.mark.skipif(load_engine.find_engine() is None, reason="the Rust load engine is not built")
SHORT = ["--step-minutes", "0.06", "--burst-step-seconds", "3.6", "--cold-minutes", "0.05", "--soak-minutes", "0.13", "--peak-minutes", "0.08",
         "--levels", "1,2", "--repeats", "1"]


@pytest.fixture
def tiny(monkeypatch):
    """Shrink the run: tiny objects, low rates, a fast card. The rules stay the real ones."""
    profiles = tiny_profiles(load_profile())
    monkeypatch.setattr(StageRunner, "engine_profile", lambda self, tier: profiles[tier])
    # A dataclass bakes its defaults into __init__, so patching the class does nothing. The command
    # imports Plan when it runs, so replace the name with a constructor that adds the small values.
    small = dict(s3_rates=(30, 60), s4_rates=(1, 2), s5_rates=(1, 2), cold_rate=40, ceiling_objects=2, ceiling_s=1,
                 ceiling_concurrency=2, pool_objects=3, build_concurrency=4, pool_concurrency=2, burst_mb_s=2)
    monkeypatch.setattr(synthetic_stages, "Plan", lambda **given: Plan(**{**small, **given}))
    monkeypatch.setattr(synthetic_stages, "nic_speed_mbit", lambda: 10000)
    return profiles


def keys_in(endpoint, bucket):
    s3 = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id="testing", aws_secret_access_key="testing", region_name="us-east-1")
    return [o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket) for o in page.get("Contents", [])]


# ---- the command line --------------------------------------------------------------

def test_the_second_client_must_name_the_soak_tier(capsys, tmp_path):
    with pytest.raises(SystemExit):
        main(["synthetic", "--endpoint", "http://127.0.0.1:9", "--bucket", "b", *KEYS, "--clients", "2", "--client-index", "1",
              "--soak-start-at", str(time.time() + 60), "--run-dir", str(tmp_path / "r")])
    assert "--soak-tier" in capsys.readouterr().err


def test_two_clients_must_share_a_start_time(capsys, tmp_path):
    with pytest.raises(SystemExit):
        main(["synthetic", "--endpoint", "http://127.0.0.1:9", "--bucket", "b", *KEYS, "--clients", "2",
              "--run-dir", str(tmp_path / "r")])
    assert "--soak-start-at" in capsys.readouterr().err


def test_a_third_client_is_not_an_option(capsys):
    with pytest.raises(SystemExit):
        main(["synthetic", "--clients", "3"])
    assert "--clients" in capsys.readouterr().err


def test_the_test_needs_the_engine_and_says_how_to_build_it(monkeypatch, capsys, tmp_path):
    monkeypatch.setattr(load_engine, "find_engine", lambda: None)
    with pytest.raises(SystemExit):
        main(["synthetic", "--endpoint", "http://127.0.0.1:9", "--bucket", "b", *KEYS, "--run-dir", str(tmp_path / "r")])
    assert "cargo build --release" in capsys.readouterr().err


def test_the_engine_never_skips_certificate_checks(capsys, tmp_path):
    with pytest.raises(SystemExit):
        main(["synthetic", "--endpoint", "http://127.0.0.1:9", "--bucket", "b", *KEYS, "--insecure-skip-tls-verify",
              "--run-dir", str(tmp_path / "r")])
    assert "--ca-bundle" in capsys.readouterr().err


def test_a_missing_baseline_file_is_named_before_any_request(capsys, tmp_path):
    with pytest.raises(SystemExit):
        main(["synthetic", "--endpoint", "http://127.0.0.1:9", "--bucket", "b", *KEYS, "--baseline", str(tmp_path / "nope.json"),
              "--run-dir", str(tmp_path / "r")])
    assert "nope.json" in capsys.readouterr().err


# ---- the report command --------------------------------------------------------------

def test_the_report_command_reads_a_finished_run_without_credentials(tmp_path, capsys):
    from test_synthetic_report import GOOD_DECLARED, baseline, results

    (tmp_path / "synthetic.json").write_text(json.dumps(results(s5=1060.0)))
    declared = tmp_path / "declared.yaml"
    declared.write_text("nodes: 9\nnode_line_rate_gbit: 10\nload_balancer: none\n")
    base = tmp_path / "baseline-aws.json"
    base.write_text(json.dumps(baseline("aws")))
    out = tmp_path / "out"
    assert main(["synthetic-report", "--run-dir", str(tmp_path), "--declared", str(declared), "--baseline", str(base),
                 "--out", str(out)]) == 0
    shown = capsys.readouterr().out
    assert "10TB: " in shown and "100TB: " in shown
    assert {p.name for p in out.iterdir()} == {"synthetic-report.json", "synthetic-report.md", "synthetic-report.html"}
    report = json.loads((out / "synthetic-report.json").read_text())
    assert report["baselines"][0]["provider"] == "aws"
    assert report["tiers"]["100TB"]["result"] == "NOT VERIFIED", "the compatibility and concurrency stages are not in this folder"


def test_the_report_command_says_when_there_is_no_baseline(tmp_path, capsys):
    from test_synthetic_report import results

    (tmp_path / "synthetic.json").write_text(json.dumps(results(s5=1060.0)))
    main(["synthetic-report", "--run-dir", str(tmp_path)])
    assert "No hyperscaler baseline was given" in capsys.readouterr().out


# ---- the whole command ---------------------------------------------------------------

@built
def test_the_synthetic_command_runs_every_stage_and_writes_the_report(moto_server_endpoint, tmp_path, tiny, capsys):
    run_dir = tmp_path / "vendor"
    declared = tmp_path / "declared.yaml"
    declared.write_text("nodes: 9\nnode_line_rate_gbit: 10\nload_balancer: none\n")
    code = main(["synthetic", "--endpoint", moto_server_endpoint, "--bucket", "cli-vendor", *KEYS, "--run-dir", str(run_dir),
                 "--declared", str(declared), "--node-address", "127.0.0.1", "--runner-location", "test", *SHORT])
    shown = capsys.readouterr().out
    assert code == 0, shown
    manifest = json.loads((run_dir / "manifest.json").read_text())
    assert {"machine", "compat", "fanout", "put-fanout", "synthetic"} <= set(manifest["stages"])
    assert manifest["stages"]["synthetic"]["status"] == "COMPLETED"
    assert manifest["stages"]["synthetic"]["artifacts"]["synthetic.json"], "the stage keeps a digest of its results"
    saved = json.loads((run_dir / "synthetic.json").read_text())
    assert list(saved["stages"]) == ["s0", "s1", "s2", "s3", "s4", "s5", "s6", "s7"]
    for name in ("synthetic-report.json", "synthetic-report.md", "synthetic-report.html"):
        assert (run_dir / name).exists(), name
    report = json.loads((run_dir / "synthetic-report.json").read_text())
    assert set(report["tiers"]) == {"10TB", "100TB"}
    # The report holds the real demand. The run reached 30 and 60 GETs per second, so the base rate fails.
    checks = {c["key"]: c for c in report["tiers"]["10TB"]["checks"]}
    assert report["tiers"]["10TB"]["result"] == "NO FIT"
    assert checks["base_rate"]["status"] == "fail" or checks["base_rate"]["status"] == "not verified"
    # The existing stages ran. Moto serves requests one at a time, and the report says so.
    assert checks["existing"]["status"] == "fail" and "one at a time" in checks["existing"]["detail"]
    assert checks["consistency"]["status"] in ("pass", "fail"), "the soak ran at the tier of S3"
    assert checks["latency"]["status"] == "not verified", "no baseline was given"
    assert report["baselines"] == []
    assert "No hyperscaler baseline was given" in shown
    # The command cleans up after the report: nothing is left in the bucket.
    assert (run_dir / "cleanup.json").exists()
    assert keys_in(moto_server_endpoint, "cli-vendor") == []


@built
def test_a_baseline_run_writes_its_baseline_file_and_skips_the_node_probe(moto_server_endpoint, tmp_path, tiny, capsys):
    run_dir = tmp_path / "baseline"
    code = main(["synthetic", "--endpoint", moto_server_endpoint, "--bucket", "cli-baseline", *KEYS, "--run-dir", str(run_dir),
                 "--baseline-provider", "aws", "--region", "us-east-1", "--runner-location", "m5a.8xlarge",
                 "--node-address", "127.0.0.1", *SHORT])
    assert code == 0, capsys.readouterr().out
    saved = json.loads((run_dir / "synthetic.json").read_text())
    assert "skipped" in saved["stages"]["s5"], "a baseline never runs the node probe, even with an address"
    baseline = json.loads((run_dir / "baseline-aws.json").read_text())
    assert baseline["provider"] == "aws" and baseline["region"] == "us-east-1" and baseline["machine"] == "m5a.8xlarge"
    assert baseline["run_id"] == json.loads((run_dir / "manifest.json").read_text())["run_id"]
    assert "s3-30" in baseline["p99_s"] and baseline["p99_s"]["s3-30"]["get_range_small"] > 0
    assert not (run_dir / "synthetic-report.json").exists(), "a baseline run has no report"
    assert not (run_dir / "compat.json").exists(), "a baseline run skips the existing checks"
    assert keys_in(moto_server_endpoint, "cli-baseline") == []
    # The file is a valid baseline for a vendor run.
    from src.synthetic_baseline import load_baselines
    assert load_baselines([run_dir / "baseline-aws.json"], "search-profile-v1")[0]["provider"] == "aws"
