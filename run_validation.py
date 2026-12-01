#!/usr/bin/env python3
"""Validate an S3-compatible storage system for Datadog BYOC Logs, then report.

The short path is one command:

    python run_validation.py validate --tier 1TB --duration-min 30

`validate` runs every stage in order, uses the flavor the compatibility probe
recommends, and writes the report. Add --with-aws-baseline to measure AWS S3
from the same machine, which is what makes the latency comparison valid.

Run the stages one by one when you need to control each step. Each stage writes
into one --run-dir and can run once. Repeat an experiment in a new directory.
See docs/run_a_validation.md.
"""

from __future__ import annotations

import argparse
import dataclasses
import math
import os
import sys
import threading
import time
from pathlib import Path

from src.run_store import RunSession, default_run_dir, public_config, write_json
from src.workload_model import compute_op_mix, load_config


def cmd_machine(args, run):
    """Measure this machine and its distance to the storage. It never stops a run."""
    from src.machine_check import measure, problems, summary_lines

    config = run.config
    op_mix = compute_op_mix(args.tier, config)
    needed = max(load_file_descriptors(config), engine_file_descriptors(config, op_mix))
    facts = measure(args.endpoint, run.path, needed)
    run.record["machine"] = facts
    run.save()
    for line in summary_lines(facts, config, args.tier):
        print("  " + line)
    found = problems(facts, config, args.tier)
    for _, message in found:
        print("  Warning: " + message)
    kinds = {kind for kind, _ in found}
    if "size" in kinds:
        print(
            "  This machine may become the limit. Then response times and rates"
            " describe the machine, not the storage."
        )
    if "distance" in kinds:
        print(
            "  Every request waits for the network at least once, so every"
            " response time includes this round trip. AWS figures come from a"
            " machine about 1 ms from AWS S3."
        )
    if found:
        print("  These are warnings only. A run continues, and its report shows them at the top.")


def cmd_compat(args, run):
    from src.compat_checks import probe_flavor, CHECKS
    from src.qw_s3_client import flavor_note
    from src.report import render_compat_markdown

    result = probe_flavor(
        args.endpoint,
        args.access_key,
        args.secret_key,
        args.bucket,
        args.region,
        verify_tls=tls_setting(args),
        session_token=session_token(args),
        include=getattr(args, "chosen_flavor", None),
        # Inside this run's own folder, like every other object the run
        # writes, so `cleanup` can remove all of them and nothing else.
        prefix=f"qwcert/{run.manifest['run_id']}/compat",
    )
    write_json(run.path / "compat.json", result)
    render_compat_markdown(result, run.path / "compat.md")
    run.record["recommended_flavor"] = result["recommended_flavor"]
    run.record["required_checks"] = [name for name, _ in CHECKS]
    from src.qw_s3_client import flavor_label

    print(f"Recommended flavor: {flavor_label(result['recommended_flavor'])}")
    same = result.get("equivalent_flavors")
    if same:
        print("The same settings are also named: " + ", ".join(same))
    note = flavor_note(result["recommended_flavor"])
    if note:
        print(note)


def session_token(args):
    return getattr(args, "session_token", None)


def tls_setting(args):
    """What to verify the endpoint certificate against."""
    if getattr(args, "insecure_skip_tls_verify", False):
        return False
    return getattr(args, "ca_bundle", None) or True


def client_config(args, run, concurrency=50):
    from src.qw_s3_client import QwS3Config

    cfg = QwS3Config.from_flavor(
        args.flavor,
        args.endpoint,
        args.access_key,
        args.secret_key,
        args.region,
        max_concurrency=concurrency,
        verify_tls=tls_setting(args),
        session_token=session_token(args),
    )
    run.record["effective_config"] = public_config(cfg)
    run.save()
    return cfg


def cmd_sweep(args, run):
    from src.qw_s3_client import QwS3Client, ensure_file_descriptors
    from src.concurrency_fanout import (
        prepare_fanout_object,
        run_fanout_sweep,
        summarize_fanout,
    )
    from src.put_fanout import run_put_fanout_sweep

    key = "put_fanout" if args.cmd == "put-fanout" else "fanout"
    bands = run.config["pass_fail_bands"]
    levels = args.levels or bands[key + "_concurrency_levels"]
    if (
        not levels
        or any(type(k) is not int or k < 1 for k in levels)
        or len(set(levels)) != len(levels)
    ):
        raise ValueError("Concurrency levels must be unique positive integers.")
    # One socket per concurrent request, plus headroom for the connection pool
    # and for dual-stack connection attempts. Check before uploading anything,
    # so the run stops in a second rather than part way through a sweep.
    pool = max(max(levels) * 2, 20)
    run.record["file_descriptor_limit"] = ensure_file_descriptors(pool + 64)
    cfg = client_config(args, run)
    client = QwS3Client(cfg)
    client.ensure_bucket(args.bucket)
    run.record["tested_levels"] = levels
    run.record["connection_pool_size"] = pool
    run.save()
    prefix = f"qwcert/{run.manifest['run_id']}/{args.cmd}"
    print(f"Sweeping concurrency levels {levels}, {args.repeats} trials per level.")
    if args.cmd == "fanout":
        size = prepare_fanout_object(
            client, args.bucket, prefix + ".split", args.object_size_mb
        )
        results = run_fanout_sweep(
            cfg, args.bucket, prefix + ".split", size, levels, args.repeats
        )
    else:
        results = run_put_fanout_sweep(
            cfg,
            args.bucket,
            prefix,
            concurrency_levels=levels,
            object_size_kb=args.object_size_kb,
            repeats=args.repeats,
        )
    write_json(
        run.path / (args.cmd + ".json"),
        summarize_fanout(
            results,
            bands[key + "_efficiency_min"],
            bands[key + "_serialization_min_speedup"],
        ),
    )


def redact(failure, args):
    """Remove this run's credentials from an error before it is shown or saved.

    Error text can echo request details. The run knows its own secrets
    exactly, so it removes those values wherever they appear.
    """
    message = failure.get("message", "")
    for secret in (
        getattr(args, "secret_key", None),
        getattr(args, "session_token", None),
        getattr(args, "access_key", None),
    ):
        if secret:
            message = message.replace(secret, "[redacted]")
    return {**failure, "message": message[:2000]}


def load_file_descriptors(config, search_workers=4):
    """Open files the workload can need at its busiest moment.

    Each search sends up to its largest fan-out at once, and every read holds
    a socket. macOS gives a program 256 open files by default, and four search
    workers can need 620 sockets for searches alone. A 30-minute run against
    StorageGRID stopped at 18 minutes when connections crossed that limit.
    The headroom covers uploads, merges, the visibility checks and log files.
    """
    largest = max(
        5 * (p["num_search_fields"] * p["num_terms"] * 3 + p["fieldnorm_fields"] + 1)
        + p.get("docs_returned", 0)
        for p in config["query_profiles"]
    )
    return 2 * search_workers * largest + 256


def engine_file_descriptors(config, op_mix, seconds=2.0):
    """Open files the load engine can need at the larger tiers.

    The engine starts searches on a schedule, whether or not earlier ones
    have finished. If the storage slows to `seconds` per search, that many
    seconds of searches hold their sockets at once. At 100 TB per day that
    is about 16,000 sockets.
    """
    profiles = config["query_profiles"]
    total = sum(p["weight"] for p in profiles)
    reads = sum(
        p["weight"] / total
        * (3 * (p["num_search_fields"] * p["num_terms"] * 3 + p["fieldnorm_fields"] + 1)
           + p.get("docs_returned", 0))
        for p in profiles
    )
    return int(op_mix.query_qps * reads * seconds) + 4 * op_mix.num_indexer_nodes + 256


def cmd_load(args, run):
    from src.qw_s3_client import QwS3Client, ensure_file_descriptors
    from src.load_engine import choose_engine

    engine, binary = choose_engine(getattr(args, "engine", "auto"), args.tier)
    constants = run.config["model_constants"]
    op_mix = compute_op_mix(args.tier, run.config)
    # Check before any request, so the run stops in a second instead of
    # failing part way through a long soak.
    needed = load_file_descriptors(run.config)
    if engine == "rust":
        needed = max(needed, engine_file_descriptors(run.config, op_mix))
    run.record["file_descriptor_limit"] = ensure_file_descriptors(
        needed, " or test a smaller tier"
    )
    cfg = client_config(args, run, constants["s3_max_concurrency_per_node"])
    client = QwS3Client(cfg)
    client.ensure_bucket(args.bucket)
    run.record["op_mix"] = dataclasses.asdict(op_mix)
    run.record["engine"] = {"name": engine}
    stop = threading.Event()
    watch = PauseWatch(stop)
    watch.start()
    prefix = f"qwcert/{run.manifest['run_id']}/{args.tier}"
    probe_errors = []
    start = time.time()
    run.record["measurement_started_epoch"] = start
    run.save()
    print(
        f"Running {args.tier} for {args.duration_min:g} minutes, flavor {args.flavor},"
        f" {engine} load engine."
    )

    def probes():
        from src.consistency_probes import run_consistency_probes

        try:
            run_consistency_probes(
                client,
                args.bucket,
                prefix,
                args.duration_min,
                interval_s=5,
                deadline_s=run.config["pass_fail_bands"]["consistency_probe_deadline_s"],
                out_path=run.path / "consistency.jsonl",
                stop_event=stop,
            )
        except Exception as error:
            probe_errors.append(
                {"worker": "probes", "type": type(error).__name__, "message": str(error)}
            )
            stop.set()

    prober = threading.Thread(target=probes, daemon=True)
    try:
        if engine == "rust":
            failures = run_rust_load(args, run, cfg, op_mix, constants, prefix, binary,
                                     stop, prober, probe_errors)
        else:
            failures = run_python_load(args, run, client, op_mix, constants, prefix,
                                       stop, prober, probe_errors)
        if failures:
            failures = [redact(f, args) for f in failures]
            run.record["worker_errors"] = failures
            run.save()
            first = failures[0]
            raise RuntimeError(
                f"The {first['worker']} worker stopped: {first['type']}: "
                f"{first['message'][:300]}. The run is incomplete; its"
                " measurements so far are kept, and the cause is saved in"
                " manifest.json under worker_errors."
            )
    finally:
        stop.set()
        if prober.ident:  # it starts only once the workload has started
            prober.join(timeout=60)
        start = run.record.get("measurement_started_epoch", start)
        run.record.setdefault(
            "measurement_duration_s", min(time.time() - start, args.duration_min * 60)
        )
        run.record["pauses"] = watch.pauses
        run.save()
        if watch.pauses:
            total = sum(p["seconds"] for p in watch.pauses)
            print(
                f"Warning: this machine stopped running for {total:g} seconds"
                " during the workload. The report leaves that time out.",
                file=sys.stderr,
            )


def run_rust_load(args, run, cfg, op_mix, constants, prefix, binary, stop, prober,
                  probe_errors):
    """Send the workload with the Rust engine. The visibility checks stay in
    Python: they send one request every few seconds."""
    from src.ingest_merge_sim import MERGED_SPLIT_CAP_MIB
    from src.load_engine import engine_digest, engine_settings, run_engine
    from src.qw_s3_client import MULTIPART_THRESHOLD_BYTES

    settings = engine_settings(
        cfg, args.bucket, prefix, op_mix, constants, run.config["query_profiles"],
        args.duration_min * 60, run.path, MERGED_SPLIT_CAP_MIB * 1024 * 1024,
        MULTIPART_THRESHOLD_BYTES, int(constants["multipart_part_gb"] * 1024**3),
    )
    run.record["engine"].update(binary_sha256=engine_digest(binary))

    def started(event):
        # The engine's own start time, so the measured windows line up with
        # its first request.
        run.record["measurement_started_epoch"] = event["epoch"]
        run.save()
        prober.start()

    keep = {}
    try:
        summary = run_engine(binary, settings, stop, on_started=started, keep=keep)
    finally:
        summary = keep.get("summary")
        if summary:
            run.record["measurement_duration_s"] = summary["measurement_duration_s"]
            run.record["live_splits_at_end"] = summary["live_splits_at_end"]
            run.record["engine"].update(
                version=summary.get("engine_version"),
                searches=summary.get("searches"),
                machine=summary.get("machine"),
                stopped_by=summary.get("stopped_by"),
            )
            run.save()
    if prober.ident:
        prober.join(timeout=60)
    return probe_errors + summary.get("worker_errors", [])


def run_python_load(args, run, client, op_mix, constants, prefix, stop, prober,
                    probe_errors):
    """Send the workload from this Python process. Enough for 100GB only."""
    from src.ingest_merge_sim import run_ingest_merge_sim, SplitKeyRegistry
    from src.query_sim import run_query_sim

    registry = SplitKeyRegistry()
    threads, sinks = [], []
    try:
        workers, sink = run_ingest_merge_sim(
            client,
            args.bucket,
            prefix,
            op_mix,
            args.duration_min,
            run.path / "ingest_merge.jsonl",
            registry,
            merge_factor=constants["merge_factor"],
            commit_timeout_s=constants["commit_timeout_s"],
            gc_grace_s=constants["gc_grace_period_s"],
            stop_event=stop,
            block=False,
        )
        threads.extend(workers)
        sinks.append(sink)
        workers, sink = run_query_sim(
            client,
            args.bucket,
            registry.snapshot,
            run.config["query_profiles"],
            op_mix.query_qps,
            args.duration_min,
            run.path / "query.jsonl",
            stop_event=stop,
            block=False,
        )
        threads.extend(workers)
        sinks.append(sink)
        prober.start()
        for worker in threads:
            worker.join()
        prober.join()
        return probe_errors + [e for sink in sinks for e in sink.errors]
    finally:
        stop.set()
        # Let in-flight writes finish before closing their sinks, including on Ctrl-C.
        for worker in threads:
            worker.join()
        for sink in sinks:
            sink.close()
        run.record["measurement_duration_s"] = min(
            time.time() - run.record["measurement_started_epoch"], args.duration_min * 60
        )
        run.record["live_splits_at_end"] = len(registry.snapshot())
        run.save()


def keep_awake():
    """Stop this machine from sleeping until the run ends.

    A MacBook went to idle sleep 16 minutes into a 30-minute run. For 99
    seconds nothing ran; afterwards the connections were dead. The report then
    blamed the storage for the gap. `caffeinate -w` holds the machine awake
    for as long as this process lives, and exits by itself when the run ends.
    """
    import shutil
    import subprocess

    tool = shutil.which("caffeinate")  # macOS only; servers do not idle-sleep
    if not tool:
        return None
    try:
        return subprocess.Popen(
            [tool, "-i", "-s", "-w", str(os.getpid())],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
    except OSError:
        return None


class PauseWatch(threading.Thread):
    """Notice when this machine stops running, and for how long.

    The process clock stops while the machine sleeps or the process is
    suspended; the wall clock does not. Checking both every second shows each
    pause, with its start and its length, so the report can leave those
    moments out instead of blaming the storage for them.
    """

    def __init__(self, stop_event, threshold_s=5.0):
        super().__init__(daemon=True)
        self.stop_event, self.threshold_s, self.pauses = stop_event, threshold_s, []

    def run(self):
        wall, mono = time.time(), time.monotonic()
        while not self.stop_event.wait(1.0):
            now_wall, now_mono = time.time(), time.monotonic()
            lost = (now_wall - wall) - (now_mono - mono)
            if lost > self.threshold_s:
                self.pauses.append({"started_epoch": wall + (now_mono - mono),
                                     "seconds": round(lost, 1)})
            wall, mono = now_wall, now_mono


def cleanup_run(run_dir, access_key, secret_key, session=None, verify_tls=True):
    """Delete every object one run wrote. Returns the summary, also saved.

    The endpoint, bucket and region come from the run's manifest, not from
    the command line. Cleanup can therefore only reach the place the run
    itself wrote to.
    """
    from src.cleanup import clean_run, describe
    from src.qw_s3_client import QwS3Client, QwS3Config
    from src.run_store import read_json, utc_now

    path = Path(run_dir)
    if (path / ".running").exists():
        raise ValueError(
            f"{run_dir}: a step is still running there, or stopped without"
            " finishing. Wait for it, or remove the .running file if it crashed."
        )
    manifest = read_json(path / "manifest.json")
    identity = manifest["identity"]
    # Use the settings the run used, so bulk delete and addressing behave the
    # same way they did during the run.
    flavor = next(
        (
            record["options"]["flavor"]
            for name, record in manifest["stages"].items()
            if name != "compat" and record.get("options", {}).get("flavor") not in (None, "auto")
        ),
        "none",
    )
    cfg = QwS3Config.from_flavor(
        flavor, identity["endpoint"], access_key, secret_key, identity["region"],
        verify_tls=verify_tls, session_token=session,
    )
    summary = clean_run(QwS3Client(cfg), identity["bucket"], manifest["run_id"])
    summary["finished_at"] = utc_now()
    write_json(path / "cleanup.json", summary)
    print(describe(summary))
    return summary


def cmd_profile(args, parser):
    """Write the bundled AWS reference profile from a measured AWS run."""
    import yaml

    from src.reference_profile import (
        DEFAULT_PROFILE, PROFILE_DIR, derive_profile, load_profile, render_profile,
    )

    values, errors, warnings = derive_profile(args.run_dir)
    for warning in warnings:
        print(f"Warning: {warning}", file=sys.stderr)
    if errors:
        parser.error(
            "This run cannot give honest reference numbers: " + " ".join(errors)
        )
    if not args.out and os.environ.get("BYOC_CONTAINER"):
        # The bundled profile is inside the image, and would disappear with
        # the container. Write to a file in the repository instead.
        raise ValueError(
            "In the container, pass --out with the profile file to write, for"
            " example --out config/reference_profiles/" + DEFAULT_PROFILE + ".yaml"
            " from the repository folder."
        )
    out = Path(args.out or PROFILE_DIR / (DEFAULT_PROFILE + ".yaml"))
    old = yaml.safe_load(out.read_text()) if out.exists() else {}
    version = int(old.get("version", 0)) + 1
    text = render_profile(values, old.get("id", DEFAULT_PROFILE), version)
    out.write_text(text)
    load_profile(str(out))  # refuse to leave a profile behind that will not load

    def before(section, field):
        return old.get(section, {}).get(field, "-")

    print(f"Wrote {out}, version {version}, from run {values['run_id']}.")
    print(f"  {'value':<24}{'before':>10}{'now':>10}")
    for section, field in (
        ("latency", "first_byte_p99_s"), ("latency", "fanout_tail_factor"),
        ("latency", "footer_p99_s"), ("latency", "delete_p99_s"),
        ("throughput", "per_stream_mb_s"), ("throughput", "upload_per_stream_mb_s"),
    ):
        print(f"  {field:<24}{before(section, field)!s:>10}{values[field]!s:>10}")
    print("Review the change with `git diff`, then commit it.")
    return 0


def cmd_cleanup(args, parser):
    if not args.access_key or not args.secret_key:
        parser.error(
            "Cleanup needs the same keys the run used: --access-key and"
            " --secret-key, or $QW_S3_ACCESS_KEY and $QW_S3_SECRET_KEY."
        )
    complete = True
    for run_dir in args.run_dir:
        summary = cleanup_run(
            run_dir, args.access_key, args.secret_key,
            session_token(args), tls_setting(args),
        )
        complete = complete and summary["complete"]
    if args.old_compat_objects:
        from src.cleanup import clean_old_compat_objects
        from src.qw_s3_client import QwS3Client, QwS3Config
        from src.run_store import read_json

        # Once per bucket the runs used, never a bucket you did not name.
        targets = {}
        for run_dir in args.run_dir:
            identity = read_json(Path(run_dir) / "manifest.json")["identity"]
            targets[(identity["endpoint"], identity["bucket"])] = identity["region"]
        for (endpoint, bucket), region in targets.items():
            client = QwS3Client(QwS3Config.from_flavor(
                "none", endpoint, args.access_key, args.secret_key, region,
                verify_tls=tls_setting(args), session_token=session_token(args),
            ))
            result = clean_old_compat_objects(client, bucket)
            print(
                f"Deleted {result['old_compat_objects_deleted']} compatibility"
                f" objects left by older versions in {bucket}."
            )
            complete = complete and not result["errors"]
    return 0 if complete else 1


def run_stage(args, config, announce=True):
    """Open a write-once stage in the bundle and execute it."""
    with RunSession(args, config) as run:
        if announce:
            print(f"Run directory: {run.path}")
        args.func(args, run)
    return run.path


# CLI name -> stage name stored in the manifest. The clear names are the ones
# users type; the original names stay as aliases so existing scripts work.
STAGE_ALIASES = {
    "check-machine": "machine",
    "read-concurrency": "fanout",
    "write-concurrency": "put-fanout",
}
# This is a validation, not a formal certification. `certify` was the
# command's first name, and still works.
COMMAND_ALIASES = {"certify": "validate"}

STAGES = {
    "check-machine": (
        "Check this machine and its distance to the storage",
        "Measures the cores, memory, free disk and open-file limit of this"
        " machine, and the network round trip to the storage. It compares them"
        " with what the tier needs. It warns, and never stops a run. validate"
        " runs it first.",
    ),
    "compat": (
        "Check S3 behavior and recommend a flavor",
        "Tries each storage flavor against the endpoint and reports the first one"
        " that passes every compatibility check. Run this first.",
    ),
    "read-concurrency": (
        "Measure whether concurrent reads stay concurrent",
        "Fires a growing number of concurrent range reads at one object. A backend"
        " that serializes them makes BYOC searches slow.",
    ),
    "write-concurrency": (
        "Measure whether concurrent writes stay concurrent",
        "The same sweep for uploads, which is how the indexer writes splits.",
    ),
    "load": (
        "Run the workload-shaped soak at one throughput tier",
        "Generates the indexer, merger, searcher and janitor operation mix for the"
        " chosen tier, then records every request.",
    ),
}

# Connection settings, and the environment variables that can supply them.
ENV_DEFAULTS = {
    "endpoint": ("QW_S3_ENDPOINT",),
    "bucket": ("QW_S3_BUCKET",),
    "access_key": ("QW_S3_ACCESS_KEY", "AWS_ACCESS_KEY_ID"),
    "secret_key": ("QW_S3_SECRET_KEY", "AWS_SECRET_ACCESS_KEY"),
    "region": ("QW_S3_REGION", "AWS_REGION", "AWS_DEFAULT_REGION"),
    "session_token": ("QW_S3_SESSION_TOKEN", "AWS_SESSION_TOKEN"),
}
AWS_ENV_DEFAULTS = {
    "aws_endpoint": ("QW_AWS_ENDPOINT",),
    "aws_bucket": ("QW_AWS_BUCKET",),
    "aws_access_key": ("QW_AWS_ACCESS_KEY", "AWS_ACCESS_KEY_ID"),
    "aws_secret_key": ("QW_AWS_SECRET_KEY", "AWS_SECRET_ACCESS_KEY"),
    "aws_region": ("QW_AWS_REGION",),
    "aws_session_token": ("QW_AWS_SESSION_TOKEN", "AWS_SESSION_TOKEN"),
}


def env_default(names):
    for name in names:
        value = os.environ.get(name)
        if value:
            return value
    return None


def add_connection_options(parser, prefix="", defaults=ENV_DEFAULTS):
    """Add endpoint, bucket, credential and region options.

    Every one of them can come from an environment variable instead, so the
    usual command is short. Put the exports in a file and source it.
    """
    for option in ("endpoint", "bucket", "access-key", "secret-key"):
        key = prefix + option.replace("-", "_")
        names = defaults[key]
        parser.add_argument(
            "--" + prefix.replace("_", "-") + option,
            default=env_default(names),
            help="Defaults to $" + ", $".join(names),
        )
    names = defaults[prefix + "region"]
    parser.add_argument(
        "--" + prefix.replace("_", "-") + "region",
        default=env_default(names) or "us-east-1",
        help="Defaults to $" + ", $".join(names) + ", then us-east-1",
    )
    names = defaults[prefix + "session_token"]
    parser.add_argument(
        "--" + prefix.replace("_", "-") + "session-token",
        default=env_default(names),
        help="Needed for temporary keys, which start with ASIA. Defaults to $"
        + ", $".join(names),
    )
    if prefix:
        return
    # On-premises appliances usually present a certificate from a private
    # certificate authority (CA). Without one of these, the run can only use
    # plain HTTP, which is not how the endpoint runs in production.
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--ca-bundle",
        default=env_default(("QW_S3_CA_BUNDLE", "AWS_CA_BUNDLE")),
        help="Certificate authority bundle used to verify the endpoint."
        " Defaults to $QW_S3_CA_BUNDLE, $AWS_CA_BUNDLE.",
    )
    group.add_argument(
        "--insecure-skip-tls-verify",
        action="store_true",
        help="Do not verify the endpoint certificate. The report records this.",
    )


def describe_credentials(args, argv, prefix="", label="Endpoint under test"):
    """Say which source supplied the keys. Never print a secret.

    The access key ID is not a secret, and its first four letters tell
    long-term keys (AKIA) from temporary ones (ASIA). That one fact explains
    most signature errors, so it is worth showing.
    """
    defaults = AWS_ENV_DEFAULTS if prefix else ENV_DEFAULTS
    flag = "--" + (prefix + "access_key").replace("_", "-")
    if any(a == flag or a.startswith(flag + "=") for a in argv):
        source = "the command line"
    else:
        source = next(
            ("$" + n for n in defaults[prefix + "access_key"] if os.environ.get(n)),
            "nowhere",
        )
    key = getattr(args, prefix + "access_key", None) or ""
    token = getattr(args, prefix + "session_token", None)
    line = f"{label}: keys from {source}, access key {key[:4]}…"
    if key.startswith("ASIA"):
        line += " (temporary, " + ("with" if token else "WITHOUT") + " a session token)"
    print(line)
    if key.startswith("ASIA") and not token:
        print(
            "  Temporary keys need their session token. Set $AWS_SESSION_TOKEN"
            " or pass --session-token, or every request will be rejected."
        )


def require_connection(parser, args, prefix="", label="the endpoint under test"):
    """Fail early, naming the flag and the environment variable for each gap.

    An empty value is reported separately. A shell variable that is unset
    expands to an empty argument, so the flag looks present on the command
    line while carrying nothing.
    """
    defaults = AWS_ENV_DEFAULTS if prefix else ENV_DEFAULTS
    missing = []
    for option in ("endpoint", "bucket", "access_key", "secret_key"):
        value = getattr(args, prefix + option, None)
        if value:
            continue
        flag = "--" + (prefix + option).replace("_", "-")
        if value == "":
            missing.append(f"{flag} is empty; check the shell variable you passed to it")
        else:
            missing.append(f"{flag}, or ${defaults[prefix + option][0]}")
    if missing:
        parser.error(f"Missing connection settings for {label}: " + "; ".join(missing))


def stage_namespace(args, cmd, flavor, **extra):
    """Build the arguments one stage needs, from the validate arguments."""
    return argparse.Namespace(
        cmd=cmd,
        endpoint=args.endpoint,
        bucket=args.bucket,
        access_key=args.access_key,
        secret_key=args.secret_key,
        region=args.region,
        run_dir=args.run_dir,
        runner_location=args.runner_location,
        flavor=flavor,
        ca_bundle=args.ca_bundle,
        insecure_skip_tls_verify=args.insecure_skip_tls_verify,
        session_token=args.session_token,
        **extra,
    )


def cmd_validate(args, config, parser):
    """Run every stage in order, then write the report.

    This exists because the stage-by-stage flow has two manual steps that are
    easy to get wrong: copying the recommended flavor out of the compatibility
    output, and reusing the same run directory. Both are automatic here.
    """
    # Check the reference credentials before the soak, not after it. Finding
    # them missing at the end would waste the whole run.
    if args.with_aws_baseline:
        if not args.aws_endpoint:
            args.aws_endpoint = f"https://s3.{args.aws_region}.amazonaws.com"
        require_connection(parser, args, "aws_", "the AWS S3 baseline")
    from src.load_engine import choose_engine

    try:
        engine, _ = choose_engine(args.engine, args.tier)
    except ValueError as error:
        parser.error(str(error))
    if engine == "rust" and args.insecure_skip_tls_verify:
        parser.error(
            "The Rust load engine always verifies the endpoint certificate."
            " Pass --ca-bundle instead of --insecure-skip-tls-verify."
        )
    if args.run_dir is None:
        args.run_dir = str(default_run_dir())
    steps = 6 + bool(args.with_aws_baseline) + (not args.keep_objects)
    print(f"Run directory: {args.run_dir}")

    print(f"\nStep 1 of {steps}: test machine")
    machine = stage_namespace(args, "machine", None, tier=args.tier)
    machine.func = cmd_machine
    run_stage(machine, config, announce=False)

    print(f"\nStep 2 of {steps}: compatibility")
    compat = stage_namespace(args, "compat", "auto")
    compat.chosen_flavor = None if args.flavor == "auto" else args.flavor
    compat.func = cmd_compat
    run_stage(compat, config, announce=False)
    from src.run_store import read_json

    from src.compat_checks import setup_failure
    from src.qw_s3_client import flavor_label

    result = read_json(Path(args.run_dir) / "compat.json")
    flavor = result["recommended_flavor"]
    if args.flavor != "auto":
        chosen = result["attempts"].get(args.flavor, {})
        if not chosen.get("all_passed"):
            failed = [
                name
                for name, check in chosen.get("results", {}).items()
                if not check.get("passed")
            ]
            parser.error(
                f"The settings you chose, {flavor_label(args.flavor)}, did not pass"
                " every compatibility check"
                + (": " + ", ".join(failed) if failed else "")
                + ". Measuring performance with them would test settings that"
                " do not work. Read compat.md in the run directory."
            )
        flavor = args.flavor
    if not flavor:
        failure = setup_failure(result)
        if failure:
            # Nothing was tested. Saying "no flavor passed" here sends people
            # looking for a compatibility problem that does not exist.
            parser.error(
                "Could not connect to the endpoint, so no check ran.\n  "
                + failure["error"][:300]
                + ("\n  Likely cause: " + failure["hint"] if failure["hint"] else "")
            )
        parser.error(
            "No flavor passed every compatibility check, so the performance stages"
            " would measure a configuration that does not work. Read compat.md in"
            " the run directory, then fix the endpoint or supply a custom"
            " configuration."
        )
    how = "you chose" if args.flavor != "auto" else "the compatibility check picked"
    print(f"Using {flavor_label(flavor)} for the remaining steps, as {how}.")

    print(f"\nStep 3 of {steps}: read concurrency")
    sweep = stage_namespace(
        args, "fanout", flavor, levels=args.levels, repeats=args.repeats,
        object_size_mb=8.0,
    )
    sweep.func = cmd_sweep
    run_stage(sweep, config, announce=False)

    print(f"\nStep 4 of {steps}: write concurrency")
    sweep = stage_namespace(
        args, "put-fanout", flavor, levels=args.levels, repeats=args.repeats,
        object_size_kb=512.0,
    )
    sweep.func = cmd_sweep
    run_stage(sweep, config, announce=False)

    print(f"\nStep 5 of {steps}: workload soak, {args.tier}")
    load = stage_namespace(
        args, "load", flavor, tier=args.tier, duration_min=args.duration_min,
        engine=args.engine,
    )
    load.func = cmd_load
    failure = None
    try:
        run_stage(load, config, announce=False)
    except RuntimeError as error:
        # The report reads partial evidence, so write it anyway. It shows
        # which steps finished, and everything measured before the stop.
        failure = str(error)
        print(f"\nThe workload step stopped early. {failure}", file=sys.stderr)

    baseline = None
    if args.with_aws_baseline and failure is None:
        print(f"\nStep 6 of {steps}: the same workload against AWS S3")
        baseline = args.baseline_run_dir or str(default_run_dir())
        reference = argparse.Namespace(
            cmd="load",
            endpoint=args.aws_endpoint,
            bucket=args.aws_bucket,
            access_key=args.aws_access_key,
            secret_key=args.aws_secret_key,
            session_token=args.aws_session_token,
            region=args.aws_region,
            run_dir=baseline,
            # The baseline must match the vendor run on these three, or the
            # report cannot compare them. Running both legs here guarantees it.
            runner_location=args.runner_location,
            flavor="aws",
            tier=args.tier,
            duration_min=args.duration_min,
            engine=args.engine,
            func=cmd_load,
        )
        print(f"Reference directory: {baseline}")
        run_stage(reference, config, announce=False)

    report_step = steps - (not args.keep_objects)
    print(f"\nStep {report_step} of {steps}: report")
    code = cmd_report(
        argparse.Namespace(
            run_dir=args.run_dir,
            baseline=baseline,
            compliance=args.compliance,
            previous=args.previous,
            reference=args.reference,
            out=args.out,
            strict=args.strict,
        )
    )
    if not args.keep_objects:
        # After the report, so a cleanup problem can never cost the report.
        # Also after a failed workload: the objects were written all the same.
        print(f"\nStep {steps} of {steps}: cleanup")
        cleanup_run(
            args.run_dir, args.access_key, args.secret_key,
            args.session_token, tls_setting(args),
        )
        if baseline:
            cleanup_run(
                baseline, args.aws_access_key, args.aws_secret_key,
                args.aws_session_token,
            )
    return 1 if failure else code



def cmd_synthetic_stage(args, run):
    """Run stages of the synthetic test for this client, inside one write-once stage."""
    from src.load_engine import find_engine
    from src.machine_check import measure
    from src.qw_s3_client import QwS3Client
    from src.search_profile import load_profile
    from src.synthetic_baseline import load_baselines
    from src.synthetic_stages import Plan, StageRunner

    profile = load_profile(args.profile)
    cfg = client_config(args, run, 10_000)
    QwS3Client(cfg).ensure_bucket(args.bucket)
    baselines = load_baselines(args.baseline or [], profile.name)
    # The machine check ran before this stage. Its facts go into S0.
    machine = run.manifest["stages"].get("machine", {}).get("machine")
    plan = Plan(
        step_s=args.step_minutes * 60, burst_step_s=args.burst_step_seconds, cold_s=args.cold_minutes * 60, soak_s=args.soak_minutes * 60,
        peak_s=args.peak_minutes * 60, clients=args.clients, client_index=args.client_index, seed=args.seed,
        soak_start_at=args.soak_start_at, tier=args.soak_tier, only=args.only, max_tier=args.max_tier,
        run_all_steps=args.run_all_steps,
        **({"s3_rates": tuple(args.s3_rates)} if args.s3_rates else {}),
        **({"s4_rates": tuple(args.s4_rates)} if args.s4_rates else {}),
        node_address=None if args.baseline_provider else args.node_address,
        node_addresses=tuple(args.node_addresses or ()),
    )
    runner = StageRunner(find_engine(), profile, cfg, args.bucket, run.path, run.manifest["run_id"], plan,
                         baselines=baselines, announce=print, machine_facts=machine)
    run.record["engine"] = {"name": "rust"}
    run.save()
    results = runner.run(args.phase)
    run.record["soak_tier"] = results.get("soak_tier")
    run.record["stopped_at"] = results.get("stopped_at")
    if args.baseline_provider and not results.get("stopped_at") and args.phase != "build":
        from src.synthetic_baseline import make_baseline, save_baseline

        baseline = make_baseline(results, provider=args.baseline_provider, region=args.region,
                                 run_id=run.manifest["run_id"], machine=args.runner_location, profile=profile.name)
        path = save_baseline(baseline, run.path / f"baseline-{args.baseline_provider}.json")
        print(f"Baseline written: {path}")


def cmd_synthetic(args, config, parser):
    """Run the synthetic test: stages S0 to S7, then the report.

    The test sends the S3 requests of BYOC at two tiers, for search and ingestion
    together. It never sends more than two 10 GbE clients can carry, and it never
    stores more than 5 TB. It projects the rest. Every value in the report is
    measured, projected or not verified.
    """
    from src.load_engine import BUILD_COMMAND, find_engine
    from src.qw_s3_client import FLAVOR_PRESETS
    from src.search_profile import ProfileError, load_profile
    from src.synthetic_baseline import PROVIDERS, BaselineError, load_baselines, provider_endpoint

    if find_engine() is None:
        parser.error(f"The synthetic test needs the Rust load engine, and it is not built. Build it once with `{BUILD_COMMAND}`.")
    if args.insecure_skip_tls_verify:
        parser.error("The Rust load engine always verifies the endpoint certificate. Pass --ca-bundle instead of --insecure-skip-tls-verify.")
    if not 0 <= args.client_index < args.clients:
        parser.error("--client-index must be 0 for the first client, and 1 for the second.")
    if args.clients == 2 and args.phase != "build" and args.soak_start_at is None:
        parser.error("With two clients, give both the same --soak-start-at, so their soaks start together.")
    if args.client_index == 1 and not args.soak_tier:
        parser.error("The second client needs --soak-tier, the tier that the first client's soak runs at.")
    try:
        profile = load_profile(args.profile)
        load_baselines(args.baseline or [], profile.name)
    except (ProfileError, BaselineError, OSError, ValueError) as error:
        parser.error(str(error))
    if args.baseline_provider:
        if args.baseline_provider not in PROVIDERS:
            parser.error("--baseline-provider must be aws or gcs.")
        args.flavor = PROVIDERS[args.baseline_provider]["flavor"]
        args.endpoint = args.endpoint or provider_endpoint(args.baseline_provider, args.region)
        require_connection(parser, args, "", f"{PROVIDERS[args.baseline_provider]['name']} (the baseline)")
    if args.run_dir is None:
        args.run_dir = str(default_run_dir())
    first_client = args.client_index == 0
    existing = first_client and args.phase != "measure" and not args.baseline_provider
    print(f"Run directory: {args.run_dir}")

    if args.phase != "measure":
        print("\nTest machine")
        machine = stage_namespace(args, "machine", None, tier="100TB")
        machine.func = cmd_machine
        run_stage(machine, config, announce=False)
    flavor = args.flavor if args.flavor != "auto" else "none"
    if existing:
        print("\nCompatibility")
        compat = stage_namespace(args, "compat", "auto")
        compat.chosen_flavor = None if args.flavor == "auto" else args.flavor
        compat.func = cmd_compat
        run_stage(compat, config, announce=False)
        from src.compat_checks import setup_failure
        from src.run_store import read_json

        result = read_json(Path(args.run_dir) / "compat.json")
        flavor = args.flavor if args.flavor != "auto" else result["recommended_flavor"]
        if not flavor:
            failure = setup_failure(result)
            parser.error("Could not connect to the endpoint, so no check ran.\n  " + failure["error"][:300] if failure
                         else "No flavor passed every compatibility check. Read compat.md in the run directory.")
        for stage, key, extra in (("fanout", "read concurrency", {"object_size_mb": 8.0}), ("put-fanout", "write concurrency", {"object_size_kb": 512.0})):
            print(f"\n{key.capitalize()}")
            sweep = stage_namespace(args, stage, flavor, levels=args.levels, repeats=args.repeats, **extra)
            sweep.func = cmd_sweep
            run_stage(sweep, config, announce=False)
    elif args.phase == "measure" and first_client:
        # The build ran in an earlier command. Its manifest names the flavor.
        from src.run_store import read_json

        manifest = read_json(Path(args.run_dir) / "manifest.json")
        flavor = manifest["stages"].get("compat", {}).get("recommended_flavor") or flavor
    stage = {"all": "synthetic", "build": "synthetic-build", "measure": "synthetic-measure"}[args.phase]
    print(f"\nSynthetic test, client {args.client_index + 1} of {args.clients}, phase {args.phase}")
    run = stage_namespace(args, stage, flavor)
    for name in ("profile", "baseline", "baseline_provider", "node_address", "node_addresses", "clients", "client_index",
                 "phase", "soak_start_at", "soak_tier", "only", "max_tier", "s3_rates", "s4_rates", "run_all_steps", "seed", "step_minutes", "burst_step_seconds", "cold_minutes", "soak_minutes", "peak_minutes"):
        setattr(run, name, getattr(args, name))
    run.func = cmd_synthetic_stage
    failure = None
    try:
        run_stage(run, config, announce=False)
    except RuntimeError as error:
        failure = str(error)
        print(f"\nThe synthetic test stopped early. {failure}", file=sys.stderr)
    code = 0
    if first_client and args.phase != "build" and not args.baseline_provider:
        print("\nReport")
        code = cmd_synthetic_report(argparse.Namespace(
            run_dir=args.run_dir, second_run_dir=args.second_run_dir, declared=args.declared,
            baseline=args.baseline, profile=args.profile, out=args.out, replace_from=None, replace_stages=None))
    if not args.keep_objects and args.phase != "build":
        print("\nCleanup")
        cleanup_run(args.run_dir, args.access_key, args.secret_key, args.session_token, tls_setting(args))
    return 1 if failure else code


def cmd_synthetic_report(args):
    """Build the synthetic test report from finished runs. It needs no credentials."""
    import json

    from src.search_profile import load_profile
    from src.synthetic_baseline import load_baselines
    from src.synthetic_report import build_report, existing_stages, load_declared, write_report

    profile = load_profile(args.profile)
    results = [json.loads((Path(args.run_dir) / "synthetic.json").read_text())]
    if bool(args.replace_from) != bool(args.replace_stages):
        raise ValueError("--replace-from and --replace-stages go together.")
    if args.replace_from:
        from src.synthetic_report import merge_results

        other = json.loads((Path(args.replace_from) / "synthetic.json").read_text())
        results[0] = merge_results(results[0], other, list(args.replace_stages))
    if args.second_run_dir:
        results.append(json.loads((Path(args.second_run_dir) / "synthetic.json").read_text()))
    declared = load_declared(args.declared) if args.declared else {}
    baselines = load_baselines(args.baseline or [], profile.name)
    run_dirs = [args.run_dir] + ([args.second_run_dir] if args.second_run_dir else [])
    report = build_report(profile, results, declared, baselines, existing_stages(args.run_dir), run_dirs=run_dirs)
    out = Path(args.out) if args.out else Path(args.run_dir)
    out.mkdir(parents=True, exist_ok=True)
    for kind, path in write_report(report, out).items():
        print(f"Report written: {path}")
    for tier, t in report["tiers"].items():
        print(f"{tier}: {t['result']}")
    if not baselines:
        print("No hyperscaler baseline was given, so latency is not verified.")
    return 0


def cmd_report(args):
    from src.report_model import build_report
    from src.report_render import write_reports

    report = build_report(
        args.run_dir, args.baseline, args.compliance, args.previous, args.reference
    )
    out = args.out or str(Path(args.run_dir) / "report.html")
    for file in write_reports(report, out, args.run_dir):
        print(f"Report written: {file}")
    print(f"Overall: {report['verdict']}")
    print(f"Latency graded against: {report['reference']['basis']}")
    if args.strict and report["verdict"] != "PASS":
        return 1
    return 0


def positive(value):
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError("Must be finite and greater than zero.")
    return number


def positive_int(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("Must be greater than zero.")
    return number


def parse_rates(value):
    """A list of GET rates, like 2600,6250,9000."""
    try:
        rates = [float(v) for v in value.split(",") if v.strip()]
    except ValueError:
        rates = []
    if not rates or any(r <= 0 for r in rates):
        raise argparse.ArgumentTypeError(f"rates are positive numbers, comma separated; got {value!r}")
    return [int(r) if r == int(r) else r for r in rates]


def parse_stages(value):
    """A list of stages like s0,s1,s6, in the order they run."""
    order = ["s0", "s1", "s2", "s3", "s4", "s5", "s6", "s7"]
    names = [v.strip().lower() for v in value.split(",") if v.strip()]
    unknown = [n for n in names if n not in order]
    if unknown or not names:
        raise argparse.ArgumentTypeError(f"stages are s0 to s7, comma separated; got {value!r}")
    return tuple(sorted(set(names), key=order.index))


def parse_levels(value):
    try:
        values = [int(v) for v in value.split(",")]
    except ValueError:
        raise argparse.ArgumentTypeError(
            "Use comma-separated positive integers."
        ) from None
    if not values or min(values) < 1 or len(values) != len(set(values)):
        raise argparse.ArgumentTypeError("Use unique positive concurrency levels.")
    return values


def add_report_options(parser):
    from src.reference_profile import DEFAULT_PROFILE, NO_PROFILE, available_profiles

    parser.add_argument(
        "--reference",
        default=DEFAULT_PROFILE,
        help="Bundled latency reference used when no --baseline is supplied."
        f" One of: {', '.join(available_profiles())}, a path to a profile file,"
        f" or {NO_PROFILE} to leave latency criteria inconclusive."
        f" Default: {DEFAULT_PROFILE}.",
    )
    parser.add_argument(
        "--compliance",
        help="External s3-tests or mint evidence; see docs/measurement_policy.md.",
    )
    parser.add_argument(
        "--previous", help="Prior report.json, for an informational comparison."
    )
    parser.add_argument(
        "--out",
        help="Output path ending in .html, .md or .json; all three are written.",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Exit 1 when the result is not PASS, after saving the report.",
    )


ENGINE_HELP = (
    "Which load engine sends the workload. rust uses every core and the same"
    " S3 library as BYOC; build it once with `cargo build --release"
    " --manifest-path loadgen/Cargo.toml`. python needs no build, but one"
    " process can only send the 100GB tier. auto (default) uses rust when it"
    " is built, and python for 100GB otherwise."
)


def build_parser():
    # Imported here, not at module level, so the flavor list has one source
    # of truth while the other commands keep loading boto3 only when needed.
    from src.qw_s3_client import FLAVOR_PRESETS

    container = bool(os.environ.get("BYOC_CONTAINER"))
    parser = argparse.ArgumentParser(
        prog="byoc-s3" if container else None,
        description=__doc__.replace("python run_validation.py", "byoc-s3")
        if container else __doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    sub = parser.add_subparsers(dest="cmd", required=True, metavar="COMMAND")

    one_shot = sub.add_parser(
        "validate",
        aliases=list(COMMAND_ALIASES),
        help="Run every stage in order, then write the report (start here)",
        description=cmd_validate.__doc__,
    )
    add_connection_options(one_shot)
    one_shot.add_argument(
        "--tier",
        required=True,
        choices=["100GB", "1TB", "10TB", "100TB", "1PB", "10PB"],
        help="Daily log ingestion volume to simulate.",
    )
    one_shot.add_argument(
        "--duration-min",
        type=positive,
        default=30.0,
        help="Soak length in minutes. Use 1 for a first smoke run.",
    )
    one_shot.add_argument(
        "--flavor",
        default="auto",
        choices=["auto", *FLAVOR_PRESETS],
        help="Settings to test with. By default (auto), the compatibility check"
        " picks the mildest settings that work. Choose one to test the settings"
        " you will deploy. It must still pass the compatibility checks.",
    )
    one_shot.add_argument(
        "--levels",
        type=parse_levels,
        help="Concurrency levels for both sweeps, comma separated. Keep this"
        " small on a smoke run.",
    )
    one_shot.add_argument("--repeats", type=positive_int, default=3)
    one_shot.add_argument(
        "--run-dir", help="Bundle directory. A new timestamped one is made by default."
    )
    one_shot.add_argument(
        "--runner-location",
        default="unspecified",
        help="Label for where this machine runs, such as ec2-us-east-1a-runner-01.",
    )
    one_shot.add_argument(
        "--with-aws-baseline",
        action="store_true",
        help="Also run the same workload against AWS S3 from this machine, and"
        " compare. Latency criteria stay inconclusive without it.",
    )
    add_connection_options(one_shot, "aws_", AWS_ENV_DEFAULTS)
    one_shot.add_argument(
        "--baseline-run-dir", help="Where to write the AWS baseline bundle."
    )
    one_shot.add_argument("--confirm-extreme-cost", action="store_true")
    one_shot.add_argument(
        "--engine", default="auto", choices=["auto", "rust", "python"], help=ENGINE_HELP
    )
    one_shot.add_argument(
        "--keep-objects",
        action="store_true",
        help="Leave the test objects in the bucket. By default, the last step"
        " deletes every object this run wrote, and nothing else.",
    )
    add_report_options(one_shot)
    one_shot.set_defaults(func=None)

    for name, (summary, description) in STAGES.items():
        stage = STAGE_ALIASES.get(name, name)
        p = sub.add_parser(
            name,
            # check-machine is new, so it has no older name to keep.
            aliases=[stage] if stage != name and name != "check-machine" else [],
            help=summary,
            description=description,
        )
        add_connection_options(p)
        p.add_argument(
            "--run-dir",
            help="Bundle directory. Reuse it across stages, never for a repeated stage.",
        )
        p.add_argument(
            "--runner-location",
            default="unspecified",
            help="Label for where this machine runs; the baseline must match it.",
        )
        if name == "compat":
            p.add_argument(
                "--flavor",
                default="auto",
                choices=["auto"],
                help="This stage always probes every flavor.",
            )
            p.set_defaults(func=cmd_compat)
        elif name == "check-machine":
            p.add_argument(
                "--tier",
                required=True,
                choices=["100GB", "1TB", "10TB", "100TB", "1PB", "10PB"],
                help="Daily log ingestion volume the machine must send.",
            )
            p.set_defaults(func=cmd_machine)
        else:
            p.add_argument(
                "--flavor",
                default="none",
                choices=list(FLAVOR_PRESETS),
                help="Storage flavor to test with. Use the one compat recommends,"
                " or aws for AWS S3 itself.",
            )
        if name in ("read-concurrency", "write-concurrency"):
            p.add_argument(
                "--levels", type=parse_levels, help="Concurrency levels, comma separated."
            )
            p.add_argument("--repeats", type=positive_int, default=3)
            if name == "read-concurrency":
                p.add_argument("--object-size-mb", type=positive, default=8.0)
            else:
                p.add_argument("--object-size-kb", type=positive, default=512.0)
            p.set_defaults(func=cmd_sweep)
        if name == "load":
            p.add_argument(
                "--tier",
                required=True,
                choices=["100GB", "1TB", "10TB", "100TB", "1PB", "10PB"],
                help="Daily log ingestion volume to simulate.",
            )
            p.add_argument(
                "--duration-min",
                type=positive,
                default=30.0,
                help="Soak length in minutes. Use 1 for a first smoke run.",
            )
            p.add_argument("--confirm-extreme-cost", action="store_true")
            p.add_argument(
                "--engine", default="auto", choices=["auto", "rust", "python"],
                help=ENGINE_HELP,
            )
            p.set_defaults(func=cmd_load)

    p = sub.add_parser(
        "cleanup",
        help="Delete every object one run wrote to the bucket",
        description="Deletes only inside the run's own folder, qwcert/<run id>/,"
        " in the bucket its manifest names. It never deletes the bucket, and"
        " never touches other data in it. Safe to repeat.",
    )
    p.add_argument(
        "--run-dir", required=True, action="append",
        help="A run directory. Repeat the option to clean several runs.",
    )
    for option, names in (
        ("access-key", ENV_DEFAULTS["access_key"]),
        ("secret-key", ENV_DEFAULTS["secret_key"]),
        ("session-token", ENV_DEFAULTS["session_token"]),
        ("ca-bundle", ("QW_S3_CA_BUNDLE", "AWS_CA_BUNDLE")),
    ):
        p.add_argument(
            "--" + option, default=env_default(names), help="Defaults to $" + ", $".join(names)
        )
    p.add_argument("--insecure-skip-tls-verify", action="store_true")
    p.add_argument(
        "--old-compat-objects",
        action="store_true",
        help="Also delete compatibility objects that versions before this one"
        " left in the shared compat/ folder. Only names the tool generated are"
        " removed.",
    )
    p.set_defaults(func=cmd_cleanup)

    p = sub.add_parser(
        "profile",
        help="Write the bundled AWS reference profile from a measured AWS run",
        description="Reads a finished run against AWS S3, recorded from an EC2"
        " instance in the bucket's region, and writes the reference profile"
        " the report grades against. It refuses runs that cannot give honest"
        " numbers.",
    )
    p.add_argument("--run-dir", required=True, help="A finished `validate` run against AWS S3.")
    p.add_argument("--out", help="Profile file to write. Default: the bundled profile.")
    p.set_defaults(func=cmd_profile)

    p = sub.add_parser(
        "report",
        help="Build the HTML, JSON and Markdown report from a finished bundle",
        description="Reads only the recorded evidence. It needs no credentials and"
        " makes no S3 requests.",
    )
    p.add_argument("--run-dir", required=True)
    p.add_argument(
        "--baseline", help="AWS baseline run directory, for the latency comparison."
    )
    add_report_options(p)
    p.set_defaults(func=cmd_report)

    p = sub.add_parser(
        "synthetic",
        help="Run the synthetic test of search and ingestion at two tiers",
        description=cmd_synthetic.__doc__,
    )
    add_connection_options(p)
    p.add_argument("--profile", default="search-profile-v1", help="The demand profile: a name in config/search_profiles/, or the path of a profile file.")
    p.add_argument("--declared", help="A YAML file with the values the vendor declares: nodes, line rate, load balancer, drives, caches.")
    p.add_argument("--baseline", action="append", help="A hyperscaler baseline file. Repeat for AWS S3 and Google Cloud Storage.")
    p.add_argument("--baseline-provider", choices=["aws", "gcs"], help="Run as a baseline against this provider, and write its baseline file.")
    p.add_argument("--node-address", help="The IP address of one front-end node, for the node probe (S5).")
    p.add_argument("--node-addresses", type=lambda v: [a.strip() for a in v.split(",") if a.strip()],
                   help="Comma-separated IP addresses of every front-end node, for a store with no load balancer.")
    p.add_argument("--clients", type=int, choices=[1, 2], default=1, help="Client machines in the test: 1, or 2.")
    p.add_argument("--client-index", type=int, choices=[0, 1], default=0, help="0 for the first client, 1 for the second.")
    p.add_argument("--phase", choices=["all", "build", "measure"], default="all",
                   help="build runs S0 and S1. measure runs S2 to S7. With two clients, build on both, then measure on both.")
    p.add_argument("--soak-start-at", type=float, help="Unix time at which the soak starts. Give the same value to both clients.")
    p.add_argument("--soak-tier", choices=["10TB", "100TB"],
                   help="The tier of the soak. The second client needs it. For the first client, it forces the soak to this tier,"
                   " whatever stage S3 showed.")
    p.add_argument("--max-tier", choices=["10TB", "100TB"], default="100TB",
                   help="The highest tier to test. Use 10TB for a store built for 10 TB/day: stage S3 stops at the peak of that tier"
                   " (9,000 GETs per second), the soak runs at 10 TB/day, and the report shows that tier alone.")
    p.add_argument("--s3-rates", type=parse_rates,
                   help="GETs per second for each step of stage S3, comma separated, for example 2600,6250,9000,10800."
                   " It replaces the default steps.")
    p.add_argument("--s4-rates", type=parse_rates,
                   help="MB/s for each step of stage S4, comma separated, for example 265,530. It replaces the default steps.")
    p.add_argument("--run-all-steps", action="store_true",
                   help="After a step breaks a pass limit, go on with the next steps, to measure the whole curve. A step that the"
                   " client limited still stops them.")
    p.add_argument("--only", type=parse_stages,
                   help="Run only these stages, comma separated, for example s0,s1,s6. A baseline of a hyperscaler uses"
                   " --only s0,s1,s6 --soak-tier 100TB to add the 100 TB/day soak.")
    p.add_argument("--second-run-dir", help="The run directory of the second client, for the report.")
    p.add_argument("--seed", type=int, default=1, help="Random seed for every choice of the load.")
    p.add_argument("--step-minutes", type=positive, default=10.0, help="Length of each step of S3.")
    p.add_argument("--burst-step-seconds", type=positive, default=60.0, help="Length of each step of S4 and S5. A searcher burst in BYOC lasts at most 44 seconds.")
    p.add_argument("--cold-minutes", type=positive, default=5.0, help="Length of the cold probe, S2.")
    p.add_argument("--soak-minutes", type=positive, default=60.0, help="Length of the soak, S6. 100 TB/day with one client runs two parts of this length.")
    p.add_argument("--peak-minutes", type=positive, default=15.0, help="Length of the ingestion peak, S7.")
    p.add_argument("--flavor", default="auto", choices=["auto", *FLAVOR_PRESETS],
                   help="Settings to test with. By default (auto), the compatibility check picks them.")
    p.add_argument("--levels", type=parse_levels, help="Concurrency levels for both sweeps, comma separated.")
    p.add_argument("--repeats", type=positive_int, default=3)
    p.add_argument("--run-dir", help="Run directory. A new timestamped one is made by default.")
    p.add_argument("--runner-location", default="unspecified", help="Label for where this machine runs.")
    p.add_argument("--keep-objects", action="store_true", help="Leave the test objects in the bucket.")
    p.add_argument("--out", help="Folder for the report. Default: the run directory.")
    p.set_defaults(func=None)

    p = sub.add_parser(
        "synthetic-report",
        help="Build the synthetic test report from finished runs",
        description=cmd_synthetic_report.__doc__,
    )
    p.add_argument("--run-dir", required=True, help="The run directory of the first client.")
    p.add_argument("--second-run-dir", help="The run directory of the second client.")
    p.add_argument("--replace-from", help="A second run of the same profile. Its stages named in --replace-stages replace the same stages of"
                   " --run-dir. The report keeps the replaced ones as earlier attempts.")
    p.add_argument("--replace-stages", type=parse_stages, help="The stages to take from --replace-from, for example s4,s5.")
    p.add_argument("--profile", default="search-profile-v1")
    p.add_argument("--declared", help="A YAML file with the values the vendor declares.")
    p.add_argument("--baseline", action="append", help="A hyperscaler baseline file. Repeat for each provider.")
    p.add_argument("--out", help="Folder for the report. Default: the run directory.")
    p.set_defaults(func=cmd_synthetic_report)
    return parser


def main(argv=None):
    parser = build_parser()
    argv = sys.argv[1:] if argv is None else argv
    args = parser.parse_args(argv)
    args.cmd = COMMAND_ALIASES.get(args.cmd, STAGE_ALIASES.get(args.cmd, args.cmd))
    try:
        if args.cmd == "report":
            return cmd_report(args)
        if args.cmd == "cleanup":
            return cmd_cleanup(args, parser)
        if args.cmd == "profile":
            return cmd_profile(args, parser)
        if args.cmd == "synthetic-report":
            return cmd_synthetic_report(args)
        if args.cmd == "synthetic" and args.baseline_provider and not args.endpoint:
            from src.synthetic_baseline import provider_endpoint
            args.endpoint = provider_endpoint(args.baseline_provider, args.region)
        require_connection(parser, args)
        keep_awake()
        describe_credentials(args, argv)
        if getattr(args, "with_aws_baseline", False):
            describe_credentials(args, argv, "aws_", "AWS baseline")
        config = load_config()
        # The machine check writes nothing to the storage, so it costs nothing.
        if (
            args.cmd != "machine"
            and getattr(args, "tier", None) in config.get("extreme_tiers", {})
            and not getattr(args, "confirm_extreme_cost", False)
        ):
            parser.error(
                "Extreme tiers require --confirm-extreme-cost because they can incur substantial storage and transfer costs."
            )
        if args.cmd == "validate":
            return cmd_validate(args, config, parser)
        if args.cmd == "synthetic":
            return cmd_synthetic(args, config, parser)
        path = run_stage(args, config)
        tool = "byoc-s3" if os.environ.get("BYOC_CONTAINER") else "python run_validation.py"
        print(f"\nGenerate the report: {tool} report --run-dir {path}")
        return 0
    except (ValueError, OSError, KeyError) as error:
        parser.error(str(error))
    except RuntimeError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print(
            "Interrupted. Partial evidence and execution status were preserved.",
            file=sys.stderr,
        )
        return 130


if __name__ == "__main__":
    sys.exit(main())
