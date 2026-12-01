"""
The synthetic test modes of the Rust load engine: plan, build and ingest.

`plan` calibrates the request generator against the profile. `build` writes
the search data set. `ingest` sends the ingestion load. The integration tests
run the engine against `moto` with a profile shrunk to kilobytes: the rates
and the rules are the real ones, but moto keeps every object in memory. They
run only when the engine is built, with
`cargo build --release --manifest-path loadgen/Cargo.toml`.
"""
import collections
import json
import stat
import sys
import threading

import boto3
import pytest

from src import load_engine, synthetic_engine
from src.qw_s3_client import QwS3Config
from src.search_profile import load_profile

RUN_ID = "0123456789abcdef0123456789abcdef"
PREFIX = f"qwcert/{RUN_ID}"
built = pytest.mark.skipif(load_engine.find_engine() is None, reason="the Rust load engine is not built")


@pytest.fixture(scope="module")
def profile():
    return load_profile()


def _cfg(endpoint, **overrides):
    cfg = QwS3Config.from_flavor("none", endpoint, "testing", "testing")
    cfg.force_path_style = True
    for name, value in overrides.items():
        setattr(cfg, name, value)
    return cfg


def _tiny(profile, tier="10TB"):
    """The real profile, with every object a few thousand times smaller and every rate faster."""
    p = profile.engine_profile(tier)
    p["dataset"].update(objects=12, object_bytes=3_000_000, prefixes=4)
    p["reads"].update(small_bytes=2_000, large_bytes=100_000)
    p["multipart_threshold_bytes"] = 1_000_000
    p["ingestion_space"].update(
        max_bytes=200_000_000, read_pool_bytes=1_000_000, object_ttl_s=2, commit_timeout_s=1, delete_batch=3,
    )
    p["ingestion"].update(
        indexer_put_rate=4, indexer_put_bytes=200_000, merge_get_rate=3, merge_get_bytes=300_000,
        merge_put_rate=1, merge_put_bytes=1_500_000, peak_ratio=3,
    )
    return p


def _s3(endpoint, bucket):
    s3 = boto3.client("s3", endpoint_url=endpoint, aws_access_key_id="testing",
                      aws_secret_access_key="testing", region_name="us-east-1")
    s3.create_bucket(Bucket=bucket)
    return s3


def _keys(s3, bucket):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket)
    return {o["Key"]: o["Size"] for page in pages for o in page.get("Contents", [])}


def _rows(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def _run(mode, profile, endpoint, bucket, out_dir, options, engine_profile=None):
    settings = synthetic_engine.synthetic_settings(
        mode, profile, "10TB", seed=7, out_dir=out_dir, cfg=_cfg(endpoint), bucket=bucket,
        prefix=PREFIX, options=options, engine_profile=engine_profile,
    )
    return synthetic_engine.run_synthetic(load_engine.find_engine(), settings)


# ---- the settings ------------------------------------------------------------

def test_a_plan_needs_no_connection(profile):
    settings = synthetic_engine.synthetic_settings("plan", profile, "100TB", seed=3, out_dir="")
    assert "connection" not in settings and settings["profile"]["tier"] == "100TB"
    assert settings["seed"] == 3


def test_a_mode_that_writes_needs_a_connection_and_a_run_folder(profile):
    with pytest.raises(ValueError, match="needs connection settings"):
        synthetic_engine.synthetic_settings("build", profile, "10TB", seed=1, out_dir="/tmp/x")
    cfg = _cfg("https://s3.example.test")
    for prefix in ("", "qwcert", "qwcert/", "other/" + RUN_ID, "qwcert/short", f"qwcert/{RUN_ID}/",
                   f"qwcert/{RUN_ID}/../x", f"qwcert//{RUN_ID}"):
        with pytest.raises(ValueError, match="Refusing"):
            synthetic_engine.synthetic_settings("build", profile, "10TB", seed=1, out_dir="/tmp/x",
                                                cfg=cfg, bucket="b", prefix=prefix)
    ok = synthetic_engine.synthetic_settings("ingest", profile, "10TB", seed=1, out_dir="/tmp/x",
                                             cfg=cfg, bucket="b", prefix=f"{PREFIX}/10TB")
    assert ok["connection"]["prefix"] == f"{PREFIX}/10TB"
    assert ok["storage"]["multipart_threshold_bytes"] == 128 * 1024**2
    assert ok["storage"]["multipart_part_bytes"] == 5 * 1024**3


def test_an_unknown_mode_is_refused(profile):
    with pytest.raises(ValueError, match="Unknown mode"):
        synthetic_engine.synthetic_settings("rebuild", profile, "10TB", seed=1, out_dir="")


def test_the_engine_never_skips_certificate_checks_in_the_new_modes(profile):
    cfg = _cfg("https://s3.example.test", verify_tls=False)
    with pytest.raises(ValueError, match="always verifies"):
        synthetic_engine.synthetic_settings("build", profile, "10TB", seed=1, out_dir="/tmp/x",
                                            cfg=cfg, bucket="b", prefix=PREFIX)


def test_the_original_settings_keep_their_shape(profile):
    """The shared builders must not change what the original workload sends."""
    cfg = _cfg("https://s3.example.test", checksum_algorithm="md5")
    assert load_engine.storage_settings(cfg, 100, 200) == {
        "force_path_style": True, "disable_multi_object_delete": False, "disable_multipart_upload": False,
        "checksum_algorithm": "md5", "multipart_threshold_bytes": 100, "multipart_part_bytes": 200,
        "multipart_concurrency": 10, "max_concurrency": 50,
    }


# ---- plan: the calibration ---------------------------------------------------

@built
@pytest.mark.parametrize("tier", ["10TB", "100TB"])
def test_the_generated_request_mix_matches_the_profile(profile, tier):
    plan = synthetic_engine.run_plan(load_engine.find_engine(), profile, tier, seed=11,
                                     queries=2000 if tier == "10TB" else 300)
    failing = [c for c in plan["checks"] if not c["within_tolerance"]]
    assert plan["calibrated"] and not failing, failing
    names = {c["name"] for c in plan["checks"]}
    assert {"fan_out_per_query", "searched_share", "gets_per_searched_split", "base_large_read_share",
            "burst_bytes_per_get"} <= names
    assert plan["search_dataset"]["objects"] == 17_600 and plan["search_dataset"]["prefixes"] == 64
    assert plan["catalogue"]["splits"] == profile.logical_splits(tier)


@built
def test_the_same_seed_gives_the_same_plan(profile):
    binary = load_engine.find_engine()
    first = synthetic_engine.run_plan(binary, profile, "10TB", seed=5, queries=300)
    again = synthetic_engine.run_plan(binary, profile, "10TB", seed=5, queries=300)
    other = synthetic_engine.run_plan(binary, profile, "10TB", seed=6, queries=300)
    assert first == again
    assert first["mixes"] != other["mixes"]


@built
def test_a_profile_that_breaks_the_rules_stops_the_engine(profile):
    bad = profile.engine_profile("10TB")
    bad["ingestion_space"]["object_ttl_s"] = 400
    settings = synthetic_engine.synthetic_settings("plan", profile, "10TB", seed=1, out_dir="", engine_profile=bad)
    with pytest.raises(synthetic_engine.EngineError, match="deleted within the maximum wait"):
        synthetic_engine.run_synthetic(load_engine.find_engine(), settings)


# ---- build: stage S1 ---------------------------------------------------------

@built
def test_the_build_writes_the_data_set_under_the_run_folder(profile, moto_server_endpoint, tmp_path):
    s3 = _s3(moto_server_endpoint, "build-bucket")
    summary = _run("build", profile, moto_server_endpoint, "build-bucket", tmp_path, {"build_concurrency": 3},
                   _tiny(profile))
    keys = _keys(s3, "build-bucket")
    assert len(keys) == 12 and summary["build"]["objects_written"] == 12 and summary["build"]["objects_failed"] == 0
    assert all(k.startswith(f"{PREFIX}/search/p") for k in keys), "every object lives under the run folder"
    assert set(keys.values()) == {3_000_000}
    folders = collections.Counter(k.rsplit("/", 1)[0] for k in keys)
    assert len(folders) == 4 and set(folders.values()) == {3}, "12 objects over 4 prefixes"
    assert summary["build"]["write_mb_s"] > 0 and summary["build"]["bytes_written"] == 36_000_000


@built
def test_the_build_records_its_writes_apart_from_the_measured_load(profile, moto_server_endpoint, tmp_path):
    _s3(moto_server_endpoint, "build-rows")
    _run("build", profile, moto_server_endpoint, "build-rows", tmp_path, {"objects": 5}, _tiny(profile))
    build = _rows(tmp_path / "build.jsonl")
    assert len(build) == 5 and {r["op"] for r in build} == {"multipart_upload"}, "256 MB objects use multipart"
    assert all(r["ok"] and r["latency_s"] > 0 and r["bytes"] == 3_000_000 for r in build)
    assert (tmp_path / "ingest_merge.jsonl").read_text() == ""
    assert (tmp_path / "query.jsonl").read_text() == ""


@built
def test_the_build_stops_at_the_data_set_size(profile, moto_server_endpoint, tmp_path):
    s3 = _s3(moto_server_endpoint, "build-cap")
    _run("build", profile, moto_server_endpoint, "build-cap", tmp_path, {"objects": 1_000_000}, _tiny(profile))
    assert len(_keys(s3, "build-cap")) == 12, "the layout, not the option, sets the size"


# ---- ingest: the ingestion generator -----------------------------------------

def _ingest(profile, endpoint, bucket, tmp_path, peak=False, seconds=7):
    s3 = _s3(endpoint, bucket)
    options = {"duration_s": seconds, "peak": peak, "pool_objects": 3, "pool_concurrency": 2}
    summary = _run("ingest", profile, endpoint, bucket, tmp_path, options, _tiny(profile))
    return s3, summary, _rows(tmp_path / "ingest_merge.jsonl")


@built
def test_the_ingestion_load_sends_the_sizes_of_the_profile(profile, moto_server_endpoint, tmp_path):
    _, summary, rows = _ingest(profile, moto_server_endpoint, "ingest-sizes", tmp_path)
    by_op = collections.defaultdict(list)
    for r in rows:
        by_op[r["op"]].append(r)
    assert {r["bytes"] for r in by_op["put_object"]} == {200_000}, "indexer writes are single PUTs"
    assert {r["bytes"] for r in by_op["get_object_full"]} == {300_000}, "merge reads are full GETs of pool objects"
    assert {r["bytes"] for r in by_op["multipart_upload"]} == {1_500_000}, "merge writes are multipart"
    assert by_op["delete_objects_bulk"], "deletes are bulk requests"
    assert not [r for r in rows if not r["ok"]], [r for r in rows if not r["ok"]][:3]
    assert summary["ingestion"]["delete_failures"] == 0


@built
def test_the_ingestion_load_runs_at_the_profile_rates(profile, moto_server_endpoint, tmp_path):
    _, summary, rows = _ingest(profile, moto_server_endpoint, "ingest-rates", tmp_path, seconds=9)
    seconds = summary["ingestion"]["measurement_duration_s"]
    count = collections.Counter(r["op"] for r in rows)
    # 4 indexer PUTs per second, 1 merge per second reading 3 objects, in the tiny profile.
    assert count["put_object"] / seconds == pytest.approx(4, rel=0.3)
    assert count["multipart_upload"] / seconds == pytest.approx(1, rel=0.4)
    assert count["get_object_full"] / seconds == pytest.approx(3, rel=0.4)
    assert summary["ingestion"]["indexers"] == 4
    assert summary["ingestion"]["merges_skipped_backlog"] == 0


@built
def test_the_peak_raises_the_indexer_writes_and_leaves_the_merges(profile, moto_server_endpoint, tmp_path):
    _, summary, rows = _ingest(profile, moto_server_endpoint, "ingest-peak", tmp_path, peak=True, seconds=9)
    seconds = summary["ingestion"]["measurement_duration_s"]
    count = collections.Counter(r["op"] for r in rows)
    assert summary["ingestion"]["indexers"] == 12, "4 PUTs per second x peak ratio 3"
    assert count["put_object"] / seconds == pytest.approx(12, rel=0.35)
    assert count["multipart_upload"] / seconds == pytest.approx(1, rel=0.4), "merges stay at their average rate"


@built
def test_the_pool_and_the_teardown_stay_out_of_the_measured_rows(profile, moto_server_endpoint, tmp_path):
    s3, summary, rows = _ingest(profile, moto_server_endpoint, "ingest-pool", tmp_path)
    build = _rows(tmp_path / "build.jsonl")
    pool = [r for r in build if r["worker"] == "pool"]
    assert len(pool) == 3 and {r["bytes"] for r in pool} == {300_000}
    assert all(r["worker"] != "pool" for r in rows)
    teardown = [r for r in build if r["worker"] == "teardown"]
    assert teardown and all(r["op"] == "delete_objects_bulk" for r in teardown)
    assert summary["ingestion"]["pool_objects"] == 3
    assert not any("/pool/" in k for k in _keys(s3, "ingest-pool")), "the teardown removes the read pool"


@built
def test_every_ingestion_object_is_deleted_soon_and_the_space_limit_holds(profile, moto_server_endpoint, tmp_path):
    s3, summary, _ = _ingest(profile, moto_server_endpoint, "ingest-space", tmp_path, seconds=9)
    ingestion = summary["ingestion"]
    assert ingestion["deleted_objects"] > 10, "objects are deleted during the run, not only at the end"
    assert ingestion["max_delete_age_s"] < 300, "deleted at most 5 minutes after the write"
    assert ingestion["max_delete_age_s"] < 15, "a batch waits at most a few seconds beyond the lifetime"
    assert ingestion["peak_live_bytes"] <= ingestion["space_budget_bytes"]
    assert ingestion["indexer_puts_skipped_for_space"] == 0 and ingestion["merges_skipped_for_space"] == 0
    left = _keys(s3, "ingest-space")
    assert all(k.startswith(f"{PREFIX}/ingest/") for k in left), "nothing outside the run folder"
    # Objects cut off in flight at the end of the run may remain. The run cleanup removes them.
    assert len(left) <= 6, left


@built
def test_a_write_that_would_pass_the_ingestion_space_is_refused_and_counted(profile, moto_server_endpoint, tmp_path):
    _s3(moto_server_endpoint, "ingest-limit")
    tiny = _tiny(profile)
    # Room for the pool plus three live objects only.
    tiny["ingestion_space"]["max_bytes"] = 1_000_000 + 700_000
    options = {"duration_s": 5, "pool_objects": 3, "pool_concurrency": 2}
    summary = _run("ingest", profile, moto_server_endpoint, "ingest-limit", tmp_path, options, tiny)
    ingestion = summary["ingestion"]
    assert ingestion["indexer_puts_skipped_for_space"] > 0 or ingestion["merges_skipped_for_space"] > 0
    assert ingestion["peak_live_bytes"] <= ingestion["space_budget_bytes"]


@built
def test_an_ingestion_run_needs_a_duration(profile, moto_server_endpoint, tmp_path):
    _s3(moto_server_endpoint, "ingest-nodur")
    with pytest.raises(synthetic_engine.EngineError, match="positive duration"):
        _run("ingest", profile, moto_server_endpoint, "ingest-nodur", tmp_path, {}, _tiny(profile))


def _fake_engine(tmp_path, body):
    script = tmp_path / "fake-engine"
    script.write_text(f"#!{sys.executable}\n{body}")
    script.chmod(script.stat().st_mode | stat.S_IEXEC)
    return script


def test_credentials_reach_the_engine_on_standard_input_only(tmp_path):
    """The command line is visible to every user of the machine."""
    seen = tmp_path / "seen.json"
    script = _fake_engine(tmp_path, f"""
import json, sys
settings = json.load(sys.stdin)
json.dump({{"argv": sys.argv, "secret": settings["connection"]["secret_key"]}},
          open({str(seen)!r}, "w"))
print(json.dumps({{"event": "started", "epoch": 1.0}}))
print(json.dumps({{"event": "finished", "measurement_duration_s": 1.0}}))
""")
    started = []
    settings = {"mode": "plan", "connection": {"secret_key": "SECRET"}}
    summary = load_engine.run_engine(script, settings, threading.Event(), started.append)
    assert summary["measurement_duration_s"] == 1.0
    assert started == [{"event": "started", "epoch": 1.0}]
    record = json.loads(seen.read_text())
    assert record["secret"] == "SECRET"
    assert not any("SECRET" in arg for arg in record["argv"])


def test_an_engine_error_stops_the_run_with_its_message(tmp_path):
    script = _fake_engine(tmp_path, """
import json
print(json.dumps({"event": "error", "message": "cannot read the CA bundle /x"}))
raise SystemExit(2)
""")
    with pytest.raises(load_engine.EngineError, match="cannot read the CA bundle"):
        load_engine.run_engine(script, {"mode": "plan", "connection": {"secret_key": "SECRET"}}, threading.Event())


# ---- the node probe (stage S5) --------------------------------------------------

@built
def test_the_node_probe_sends_connections_to_the_node_and_keeps_the_host_name(profile, moto_server_endpoint, tmp_path):
    """The host name does not exist. Only the node address makes the request reach the store."""
    s3 = _s3(moto_server_endpoint, "node-probe")
    port = moto_server_endpoint.rsplit(":", 1)[1]
    # One label: moto reads a host with more labels as a virtual-hosted bucket name.
    cfg = _cfg(f"http://storenode:{port}")
    base = dict(seed=1, cfg=cfg, bucket="node-probe", prefix=PREFIX, options={"objects": 2},
                engine_profile=_tiny(profile))

    blind = synthetic_engine.synthetic_settings("build", profile, "10TB", out_dir=tmp_path / "blind", **base)
    (tmp_path / "blind").mkdir()
    summary = synthetic_engine.run_synthetic(load_engine.find_engine(), blind)
    assert summary["build"]["objects_written"] == 0 and summary["build"]["objects_failed"] == 2, "no node address, no route"

    probe = synthetic_engine.synthetic_settings("build", profile, "10TB", out_dir=tmp_path / "probe",
                                                node_addresses=["127.0.0.1"], **base)
    (tmp_path / "probe").mkdir()
    summary = synthetic_engine.run_synthetic(load_engine.find_engine(), probe)
    assert summary["build"]["objects_written"] == 2 and summary["build"]["objects_failed"] == 0
    assert len(_keys(s3, "node-probe")) == 2


def test_node_addresses_must_be_addresses(profile):
    settings = synthetic_engine.synthetic_settings("build", profile, "10TB", seed=1, out_dir="/tmp/x",
                                                   cfg=_cfg("https://s3.example.test"), bucket="b", prefix=PREFIX,
                                                   node_addresses=["10.0.0.1", "10.0.0.2"])
    assert settings["connection"]["node_addresses"] == ["10.0.0.1", "10.0.0.2"]
    assert settings["storage"]["max_concurrency"] >= 10_000, "the synthetic steps need far more than 50 requests at once"
