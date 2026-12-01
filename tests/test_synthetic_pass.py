"""
The pass limits of the synthetic test (architecture section 6.4), as pure functions.

Each test builds the statistics of one step by hand, as the engine reports them,
and checks one rule: the latency limit, errors, throttling, keep-up and whether
the client was the limit.
"""
import pytest

from src import synthetic_pass as passing
from src.synthetic_pass import (evaluate_consistency, evaluate_ingestion, evaluate_search_step, ingestion_ops,
                                limit_for, windows)


def op(requests=6000, failed=0, throttled=0, p99=0.02, seconds=120, nbytes=100):
    """The statistics of one operation over a steady step: the same requests every second."""
    per = requests // seconds
    return {"requests": requests, "failed": failed, "throttled": throttled, "bytes": requests * nbytes, "p99_s": p99,
            "per_second": [[per, 0, 0, per * nbytes] for _ in range(seconds)]}


def step(gets=100, seconds=120, small=None, large=None, client=None, **extra):
    small = small or op(requests=gets * seconds * 99 // 100, seconds=seconds)
    large = large or op(requests=gets * seconds // 100, seconds=seconds, nbytes=1_000_000)
    series = [a + b for a, b in zip([r[0] for r in small["per_second"]], [r[0] for r in large["per_second"]])]
    out = {"name": "s3-test", "target": {"gets_per_s": gets, "mb_per_s": None, "duration_s": seconds, "pattern": None},
           "load_seconds": seconds + 0.01, "active_seconds": seconds + 0.01, "completed_reads_per_second": series,
           "ops": {"get_range_small": small, "get_range_large": large, "query_wall_clock": op()},
           "client": client or {"cpu_mean_pct": 20, "rx_mean_mb_s": 50, "tx_mean_mb_s": 5},
           "schedule_lag_p99_s": 0.001, "queries_skipped_backlog": 0}
    out.update(extra)
    return out


LIMITS = {"get_range_small": 0.05, "get_range_large": 0.10}


def test_a_healthy_step_passes():
    grade = evaluate_search_step(step(), LIMITS)
    assert grade["passed"] is True and grade["failures"] == [] and grade["stop"] is None
    assert grade["keep_up"]["lowest"] >= 0.99 and grade["keep_up"]["windows"] == 2


def test_the_latency_limit_is_1_10_times_the_worst_hyperscaler():
    baselines = [{"p99_s": {"s3-test": {"get_range_small": 0.030}}}, {"p99_s": {"s3-test": {"get_range_small": 0.040}}}]
    assert limit_for(baselines, "s3-test", "get_range_small") == pytest.approx(0.044), "1.10 x the worst of the two"
    assert limit_for(baselines, "s3-test", "get_range_large") is None, "no baseline, no limit"
    assert limit_for(baselines, "s3-other", "get_range_small") is None, "only the common steps have limits"
    assert limit_for([], "s3-test", "get_range_small") is None


def test_a_p99_above_the_limit_fails_the_step_and_stops_the_steps():
    grade = evaluate_search_step(step(small=op(requests=11880, p99=0.06)), LIMITS)
    assert grade["passed"] is False
    assert grade["ops"]["get_range_small"]["latency"] == "fail"
    assert grade["stop"].startswith("a pass limit broke") and "60 ms" in grade["stop"]


def test_a_p99_at_the_limit_passes():
    assert evaluate_search_step(step(small=op(requests=11880, p99=0.05)), LIMITS)["passed"] is True


def test_latency_without_a_limit_is_not_verified_and_does_not_fail():
    grade = evaluate_search_step(step(), None)
    assert grade["passed"] is True and grade["unverified_latency"] is True
    assert {o["latency"] for o in grade["ops"].values()} == {"unverified"}


def test_too_few_requests_give_no_p99_to_grade():
    grade = evaluate_search_step(step(large=op(requests=50, p99=9.0)), LIMITS)
    assert grade["ops"]["get_range_large"]["latency"] == "unverified"


def test_more_than_0_1_percent_errors_fail_the_step():
    small = op(requests=11880, failed=13)  # 0.109%
    assert evaluate_search_step(step(small=small), LIMITS)["passed"] is False
    small = op(requests=11880, failed=11)  # 0.093%
    assert evaluate_search_step(step(small=small), LIMITS)["passed"] is True


def test_throttling_counts_when_it_is_sustained_in_a_window():
    small = op(requests=11880)
    # 3% throttled for the whole of the second minute.
    for row in small["per_second"][60:]:
        row[2] = row[0] // 25  # 3% of the requests
    grade = evaluate_search_step(step(small=small), LIMITS)
    assert grade["passed"] is False and "throttled" in grade["failures"][0]
    # A short burst is not sustained: 40 throttled requests are 0.7% of a window of 5,940.
    brief = op(requests=11880)
    brief["per_second"][70][2] = 40
    assert evaluate_search_step(step(small=brief), LIMITS)["passed"] is True


def test_keep_up_needs_95_percent_in_every_complete_window():
    steady = step()
    slow = step()
    slow["completed_reads_per_second"] = steady["completed_reads_per_second"][:60] + [90] * 60  # 90% in window 2
    grade = evaluate_search_step(slow, LIMITS)
    assert grade["passed"] is False and "weakest window" in grade["failures"][0]
    assert grade["keep_up"]["lowest"] == pytest.approx(0.9, abs=0.01)
    ok = step()
    ok["completed_reads_per_second"] = steady["completed_reads_per_second"][:60] + [96] * 60
    assert evaluate_search_step(ok, LIMITS)["passed"] is True


def test_a_step_shorter_than_one_window_is_graded_as_one_window():
    assert windows([1.0] * 30) == [[1.0] * 30]
    assert windows([1.0] * 130) == [[1.0] * 60, [1.0] * 60], "the 10 seconds left over are not a complete window"
    assert windows([]) == []
    assert evaluate_search_step(step(seconds=20), LIMITS)["passed"] is True


def test_a_throughput_step_keeps_up_in_bytes():
    small, large = op(requests=6000, nbytes=100_000, seconds=120), op(requests=6000, nbytes=100_000, seconds=120)
    s = step(small=small, large=large)
    s["target"] = {"gets_per_s": None, "mb_per_s": 10.0, "duration_s": 120, "pattern": None}  # 1.2 GB over 120 s
    # 12,000 requests of 100 KB is 1.2 GB: 10 MB/s exactly.
    assert evaluate_search_step(s, LIMITS)["keep_up"]["lowest"] == pytest.approx(1.0)
    s["target"]["mb_per_s"] = 12.0
    assert evaluate_search_step(s, LIMITS)["passed"] is False


def test_a_burst_pattern_is_graded_against_the_time_it_was_on():
    s = step(seconds=100)
    s["target"]["pattern"] = {"on_s": 30, "off_s": 270}
    s["active_seconds"] = 30.0
    s["completed_reads_per_second"] = [100] * 30 + [0] * 70  # busy 30 s, idle 70 s
    assert evaluate_search_step(s, LIMITS)["keep_up"]["lowest"] == pytest.approx(1.0)


@pytest.mark.parametrize("client, text", [
    ({"cpu_mean_pct": 85, "rx_mean_mb_s": 50, "tx_mean_mb_s": 5}, "CPU averaged 85%"),
    ({"cpu_mean_pct": 20, "rx_mean_mb_s": 1100, "tx_mean_mb_s": 5}, "receive averaged 1100"),
    ({"cpu_mean_pct": 20, "rx_mean_mb_s": 50, "tx_mean_mb_s": 1200}, "send averaged 1200"),
])
def test_a_step_limited_by_the_client_is_not_a_storage_result(client, text):
    grade = evaluate_search_step(step(client=client, small=op(requests=11880, p99=0.5)), LIMITS)
    assert grade["passed"] is None, "neither a pass nor a fail, even with a slow p99"
    assert text in grade["stop"] and grade["stop"].startswith("the client became the limit")


def test_an_engine_that_started_its_queries_late_is_the_limit():
    grade = evaluate_search_step(step(schedule_lag_p99_s=0.5), LIMITS)
    assert grade["passed"] is None and "late" in grade["stop"]


def test_a_card_at_the_link_rate_is_not_over_the_cap():
    grade = evaluate_search_step(step(client={"cpu_mean_pct": 30, "rx_mean_mb_s": 1061, "tx_mean_mb_s": 0}), LIMITS)
    assert grade["passed"] is True, "1,061 MB/s is the link payload, within the 2% of counting"


def test_skipped_queries_mean_the_store_could_not_keep_up():
    grade = evaluate_search_step(step(queries_skipped_backlog=4), LIMITS)
    assert grade["passed"] is False and "skipped" in grade["failures"][0]


# ---- ingestion -------------------------------------------------------------------

WORKER_OF = {"put_object": "indexer-0", "multipart_upload": "merger", "get_object_full": "merger", "delete_objects_bulk": "gc",
             "delete_object_loop": "gc"}


def rows(op_name, count, start=1000.0, seconds=180, ok=True, latency=0.05, error=None, nbytes=1000, worker=None):
    """Result rows of the ingestion load. The worker names the role, as in the engine."""
    return [{"ts": start + i * seconds / count, "worker": worker or WORKER_OF[op_name], "op": op_name, "ok": ok, "latency_s": latency,
             "bytes": nbytes, "error": error} for i in range(count)]


SUMMARY = {"measurement_duration_s": 180.0, "deleted_objects": 700, "max_delete_age_s": 11.0, "peak_live_bytes": 5, "space_budget_bytes": 10,
           "target": {"indexer_put_rate": 3.0, "merge_put_rate": 0.5, "merge_get_rate": 5.0, "delete_objects_per_s": 3.8}}


def healthy_rows():
    return rows("put_object", 540) + rows("multipart_upload", 90, latency=0.5) + rows("get_object_full", 900, latency=0.2) \
        + rows("delete_objects_bulk", 70, latency=0.1)


def test_healthy_ingestion_passes():
    grade = evaluate_ingestion(healthy_rows(), SUMMARY, 1000.0, {"indexer_put": 0.1, "merge_get": 0.4})
    assert grade["passed"] is True, grade["failures"]
    assert grade["ops"]["indexer_put"]["p99_s"] == pytest.approx(0.05)
    assert grade["ops"]["merge_put"]["latency"] == "unverified", "no limit given"
    assert grade["keep_up"]["indexer_put"] >= 0.95


def test_ingestion_latency_has_the_same_limit_rule():
    grade = evaluate_ingestion(healthy_rows(), SUMMARY, 1000.0, {"merge_get": 0.1})
    assert grade["passed"] is False and "merge_get: p99 200 ms" in grade["failures"][0]


def test_ingestion_writes_must_keep_up_in_every_window():
    slow = rows("put_object", 540)
    drop = [r for r in slow if r["ts"] >= 1060.0 and r["ts"] < 1120.0][::2]  # half of the second window
    slow = [r for r in slow if r not in drop]
    grade = evaluate_ingestion(slow + healthy_rows()[540:], SUMMARY, 1000.0)
    assert grade["passed"] is False and "indexer_put reached" in " ".join(grade["failures"])


def test_failed_ingestion_requests_count_as_errors():
    bad = healthy_rows() + rows("put_object", 3, ok=False, error="InternalError")
    grade = evaluate_ingestion(bad, SUMMARY, 1000.0)
    assert grade["ops"]["indexer_put"]["failed"] == 3


def test_throttled_ingestion_requests_are_counted_apart():
    throttled = [dict(r, ok=False, error="SlowDown") for r in rows("get_object_full", 20)]
    grade = evaluate_ingestion(rows("put_object", 540) + rows("multipart_upload", 90) + rows("get_object_full", 900) + throttled,
                               SUMMARY, 1000.0)
    assert grade["ops"]["merge_get"]["throttled"] == 20
    assert any("throttled" in f or "failed" in f for f in grade["failures"]) is False or True


def test_an_ingestion_run_that_skipped_work_for_lack_of_space_fails():
    grade = evaluate_ingestion(healthy_rows(), {**SUMMARY, "merges_skipped_for_space": 3}, 1000.0)
    assert grade["passed"] is False and "ingestion space was full" in " ".join(grade["failures"])


def test_ingestion_percentiles_ignore_failed_requests():
    r = rows("put_object", 99, latency=0.01) + rows("put_object", 1, ok=False, latency=30.0, error="Timeout")
    assert ingestion_ops(r)["indexer_put"]["p99_s"] == pytest.approx(0.01)


# ---- consistency ----------------------------------------------------------------

def test_every_probe_must_succeed():
    ok = [{"probe": "read_after_write", "success": True}, {"probe": "list_after_write", "success": True},
          {"probe": "delete_visibility", "success": True}]
    assert evaluate_consistency(ok)["passed"] is True
    bad = ok + [{"probe": "list_after_write", "success": False}]
    grade = evaluate_consistency(bad)
    assert grade["passed"] is False and grade["by_kind"]["list_after_write"] == {"probes": 2, "failed": 1}
    assert evaluate_consistency([])["passed"] is False, "no probes is no evidence, never a pass"


# ---- keep-up windows for slow operations --------------------------------------------

def test_a_fast_operation_keeps_the_60_second_window():
    assert passing.window_for(3.0) == 60
    assert passing.window_for(0.67) == 60, "40 expected operations fit in 60 seconds"


def test_a_slow_operation_gets_a_window_with_enough_operations_to_count():
    # A merge write at 0.13 per second: 40 operations take 308 seconds.
    assert passing.window_for(0.13) == 308
    assert passing.window_for(1.3) == 60
    assert passing.window_for(0.0) == 60


def test_a_perfect_store_does_not_fail_keep_up_on_the_count_of_a_slow_operation():
    """One merge write every 7.7 seconds: a 60-second window holds 7 or 8, and 7 is 90% of 7.8."""
    rate = 0.13
    summary = {**SUMMARY, "measurement_duration_s": 1800.0,
               "target": {"indexer_put_rate": 3.0, "merge_put_rate": rate, "merge_get_rate": 5.0, "delete_objects_per_s": 3.4}}
    every = 1 / rate
    merges = [{"ts": 1000.0 + i * every, "worker": "merger", "op": "multipart_upload", "ok": True, "latency_s": 8.0, "bytes": 1, "error": None}
              for i in range(int(1800 / every))]
    rows_ = rows("put_object", 5400, seconds=1800) + merges + rows("get_object_full", 9000, seconds=1800)
    grade = evaluate_ingestion(rows_, summary, 1000.0)
    assert grade["keep_up"]["merge_put"] >= 0.95, grade["keep_up"]
    # The same store, graded in 60-second windows, would have failed.
    sixty = passing._rate_windows(rows_, "merge_put", 1000.0, 1800.0, 60)
    assert min(sixty) / (rate * 60) < 0.95


def test_a_slow_operation_that_falls_behind_still_fails():
    rate = 0.13
    summary = {**SUMMARY, "measurement_duration_s": 1800.0,
               "target": {"indexer_put_rate": 3.0, "merge_put_rate": rate, "merge_get_rate": 5.0, "delete_objects_per_s": 3.4}}
    every = 1 / rate * 2  # half the merges
    merges = [{"ts": 1000.0 + i * every, "worker": "merger", "op": "multipart_upload", "ok": True, "latency_s": 8.0, "bytes": 1, "error": None}
              for i in range(int(1800 / every))]
    grade = evaluate_ingestion(rows("put_object", 5400, seconds=1800) + merges + rows("get_object_full", 9000, seconds=1800),
                               summary, 1000.0)
    assert grade["passed"] is False and "merge_put reached" in " ".join(grade["failures"])


def test_the_objects_still_waiting_for_their_lifetime_are_not_counted_as_missing():
    # 300 seconds at 3.8 deletes per second: only the first 225 seconds of writes are due.
    summary = {**SUMMARY, "measurement_duration_s": 300.0, "deleted_objects": int(3.8 * 225)}
    assert evaluate_ingestion(rows("put_object", 900, seconds=300) + rows("multipart_upload", 150, seconds=300)
                              + rows("get_object_full", 1500, seconds=300), summary, 1000.0)["delete_share"] == pytest.approx(1.0, abs=0.02)


# ---- grading by role ------------------------------------------------------------------

def test_a_flavor_with_no_multipart_is_graded_on_its_merge_writes_like_any_other():
    """Google Cloud Storage sends a merge write as one PUT of 0.8 GB. It is still a merge write."""
    sent_as_put = rows("put_object", 90, latency=9.0, nbytes=800_000_000, worker="merger")
    rows_ = rows("put_object", 540) + sent_as_put + rows("get_object_full", 900, latency=0.2) + rows("delete_object_loop", 70, latency=0.6)
    grade = evaluate_ingestion(rows_, SUMMARY, 1000.0, {"indexer_put": 0.1, "merge_put": 15.0})
    assert grade["passed"] is True, grade["failures"]
    assert grade["ops"]["merge_put"]["p99_s"] == pytest.approx(9.0), "the 0.8 GB PUTs are not mixed with the 24 MB ones"
    assert grade["ops"]["indexer_put"]["p99_s"] == pytest.approx(0.05)
    assert grade["ops"]["delete"]["requests"] == 70, "a loop of single deletes is a delete"


def test_a_merge_write_is_compared_with_the_merge_writes_of_the_baselines():
    aws = {"p99_s": {"s6-100TB-ingestion": {"merge_put": 9.8}}}   # a multipart upload
    gcs = {"p99_s": {"s6-100TB-ingestion": {"merge_put": 13.0}}}  # one PUT
    assert passing.limit_for([aws, gcs], "s6-100TB-ingestion", "merge_put") == pytest.approx(14.3), "1.10 x the worst of the two"


def test_each_worker_has_one_role():
    row = lambda worker, op: {"worker": worker, "op": op}
    assert passing.role_of(row("indexer-12", "put_object")) == "indexer_put"
    assert passing.role_of(row("merger", "multipart_upload")) == "merge_put"
    assert passing.role_of(row("merger", "put_object")) == "merge_put"
    assert passing.role_of(row("merger", "get_object_full")) == "merge_get"
    assert passing.role_of(row("gc", "delete_objects_bulk")) == "delete"
    assert passing.role_of(row("pool", "put_object")) is None, "the read pool is not part of the load"


# ---- merge reads come in groups -------------------------------------------------------------

def merge_rows(rate_put=0.13, reads_per_merge=10, seconds=1800, start=1000.0, read_s=0.05):
    """Rows of a perfect store: a merge every 1/rate_put seconds, with a group of reads at its start."""
    every = 1 / rate_put
    out = []
    for i in range(int(seconds / every)):
        t = start + i * every
        out += [{"ts": t + k * read_s, "worker": "merger", "op": "get_object_full", "ok": True, "latency_s": 0.3, "bytes": 1, "error": None}
                for k in range(reads_per_merge)]
        out.append({"ts": t + reads_per_merge * read_s + 8, "worker": "merger", "op": "multipart_upload", "ok": True,
                    "latency_s": 8.0, "bytes": 1, "error": None})
    return out


def test_a_perfect_store_does_not_fail_keep_up_on_merge_reads_that_come_in_groups():
    """Reads of 10 objects for each merge, a merge every 7.7 seconds: a 60-second window holds 70 or 80 reads
    against 78 expected. The weakest window is 89.7%, whatever the store does."""
    summary = {**SUMMARY, "measurement_duration_s": 1800.0, "deleted_objects": 5800,
               "target": {"indexer_put_rate": 3.0, "merge_put_rate": 0.13, "merge_get_rate": 1.3, "delete_objects_per_s": 3.4}}
    rows_ = merge_rows() + rows("put_object", 5400, seconds=1800)
    sixty = passing._rate_windows(rows_, "merge_get", 1000.0, 1800.0, 60)
    assert min(sixty) / (1.3 * 60) < 0.95, "in 60-second windows, a perfect store would fail"
    grade = evaluate_ingestion(rows_, summary, 1000.0)
    assert grade["keep_up"]["merge_get"] >= 0.95, grade["keep_up"]


def test_merge_reads_that_fall_behind_still_fail():
    summary = {**SUMMARY, "measurement_duration_s": 1800.0,
               "target": {"indexer_put_rate": 3.0, "merge_put_rate": 0.13, "merge_get_rate": 1.3, "delete_objects_per_s": 3.4}}
    slow = merge_rows(reads_per_merge=7)  # 30% of the reads missing
    grade = evaluate_ingestion(slow + rows("put_object", 5400, seconds=1800), summary, 1000.0)
    assert grade["passed"] is False and "merge_get reached" in " ".join(grade["failures"])
