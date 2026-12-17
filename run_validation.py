#!/usr/bin/env python3
"""Test an S3-compatible storage system for Datadog BYOC Logs with the synthetic test.

The short path is one command:

    python run_validation.py synthetic --max-tier 10TB --run-dir reports/synthetic

`synthetic` checks the machine, runs the compatibility and concurrency checks, then the stages S0 to S7,
writes the report and cleans up. The commands check-machine, compat, read-concurrency and write-concurrency
run one check on its own. See docs/run_a_validation.md.
"""

from __future__ import annotations

import argparse
import math
import os
import sys
import threading
import time
from pathlib import Path

from src.run_store import RunSession, default_run_dir, public_config, write_json
from src.limits import load_config


# A stalled store can hold 100,000 requests in flight, and the store does not use HTTP/2, so each request holds
# one connection. The engine raises its own limit to the hard limit of the machine.
SYNTHETIC_OPEN_FILES = 150_000


def cmd_machine(args, run):
    """Measure this machine and its distance to the storage. It never stops a run."""
    from src.machine_check import measure, problems, summary_lines

    config = run.config
    facts = measure(args.endpoint, run.path, SYNTHETIC_OPEN_FILES)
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
    from src.compat_checks import CHECKS, probe_flavor, render_compat_markdown
    from src.qw_s3_client import flavor_note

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


def cleanup_flavor(manifest):
    """The flavor cleanup uses: the one the run used, so bulk delete and addressing behave the same way.

    A stage after compat records the flavor it ran with. A run with only the
    compatibility check has no such stage, so cleanup takes the flavor that
    the check recommended. Without it, cleanup used the `none` flavor, with
    virtual-hosted addresses. On a store that needs path-style addresses,
    such as Oracle Cloud Infrastructure (OCI) Object Storage, every delete
    then failed with a TLS (Transport Layer Security) error, and the test
    objects stayed in the bucket.
    """
    stages = manifest.get("stages", {})
    for name, record in stages.items():
        flavor = record.get("options", {}).get("flavor")
        if name != "compat" and flavor not in (None, "auto"):
            return flavor
    compat = stages.get("compat", {})
    for flavor in (compat.get("recommended_flavor"), compat.get("options", {}).get("flavor")):
        if flavor not in (None, "auto"):
            return flavor
    return "none"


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
    flavor = cleanup_flavor(manifest)
    cfg = QwS3Config.from_flavor(
        flavor, identity["endpoint"], access_key, secret_key, identity["region"],
        verify_tls=verify_tls, session_token=session,
    )
    summary = clean_run(QwS3Client(cfg), identity["bucket"], manifest["run_id"])
    summary["finished_at"] = utc_now()
    write_json(path / "cleanup.json", summary)
    print(describe(summary))
    return summary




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

STAGES = {
    "check-machine": (
        "Check this machine and its distance to the storage",
        "Measures the cores, memory, free disk and open-file limit of this"
        " machine, and the network round trip to the storage. It compares them"
        " with what the tier needs. It warns, and never stops a run.",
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

def env_default(names):
    for name in names:
        value = os.environ.get(name)
        if value:
            return value
    return None


def add_connection_options(parser, defaults=ENV_DEFAULTS):
    """Add endpoint, bucket, credential and region options.

    Every one of them can come from an environment variable instead, so the
    usual command is short. Put the exports in a file and source it.
    """
    for option in ("endpoint", "bucket", "access-key", "secret-key"):
        names = defaults[option.replace("-", "_")]
        parser.add_argument(
            "--" + option,
            default=env_default(names),
            help="Defaults to $" + ", $".join(names),
        )
    names = defaults["region"]
    parser.add_argument(
        "--region",
        default=env_default(names) or "us-east-1",
        help="Defaults to $" + ", $".join(names) + ", then us-east-1",
    )
    names = defaults["session_token"]
    parser.add_argument(
        "--session-token",
        default=env_default(names),
        help="Needed for temporary keys, which start with ASIA. Defaults to $"
        + ", $".join(names),
    )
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


def describe_credentials(args, argv, label="Endpoint under test"):
    """Say which source supplied the keys. Never print a secret.

    The access key ID is not a secret, and its first four letters tell
    long-term keys (AKIA) from temporary ones (ASIA). That one fact explains
    most signature errors, so it is worth showing.
    """
    flag = "--access-key"
    if any(a == flag or a.startswith(flag + "=") for a in argv):
        source = "the command line"
    else:
        source = next(
            ("$" + n for n in ENV_DEFAULTS["access_key"] if os.environ.get(n)),
            "nowhere",
        )
    key = getattr(args, "access_key", None) or ""
    token = getattr(args, "session_token", None)
    line = f"{label}: keys from {source}, access key {key[:4]}…"
    if key.startswith("ASIA"):
        line += " (temporary, " + ("with" if token else "WITHOUT") + " a session token)"
    print(line)
    if key.startswith("ASIA") and not token:
        print(
            "  Temporary keys need their session token. Set $AWS_SESSION_TOKEN"
            " or pass --session-token, or every request will be rejected."
        )


def require_connection(parser, args, label="the endpoint under test"):
    """Fail early, naming the flag and the environment variable for each gap.

    An empty value is reported separately. A shell variable that is unset
    expands to an empty argument, so the flag looks present on the command
    line while carrying nothing.
    """
    missing = []
    for option in ("endpoint", "bucket", "access_key", "secret_key"):
        value = getattr(args, option, None)
        if value:
            continue
        flag = "--" + option.replace("_", "-")
        if value == "":
            missing.append(f"{flag} is empty; check the shell variable you passed to it")
        else:
            missing.append(f"{flag}, or ${ENV_DEFAULTS[option][0]}")
    if missing:
        parser.error(f"Missing connection settings for {label}: " + "; ".join(missing))


def stage_namespace(args, cmd, flavor, **extra):
    """Build the arguments one stage needs, from the synthetic arguments."""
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





def cmd_synthetic_stage(args, run):
    """Run stages of the synthetic test for this client, inside one write-once stage."""
    from src.load_engine import find_engine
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
        require_connection(parser, args, f"{PROVIDERS[args.baseline_provider]['name']} (the baseline)")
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

    for name, (summary, description) in STAGES.items():
        stage = STAGE_ALIASES.get(name, name)
        p = sub.add_parser(
            name,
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
                choices=["10TB", "100TB"],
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
    p.set_defaults(func=cmd_cleanup)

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
    args.cmd = STAGE_ALIASES.get(args.cmd, args.cmd)
    try:
        if args.cmd == "cleanup":
            return cmd_cleanup(args, parser)
        if args.cmd == "synthetic-report":
            return cmd_synthetic_report(args)
        if args.cmd == "synthetic" and args.baseline_provider and not args.endpoint:
            from src.synthetic_baseline import provider_endpoint
            args.endpoint = provider_endpoint(args.baseline_provider, args.region)
        require_connection(parser, args)
        keep_awake()
        describe_credentials(args, argv)
        config = load_config()
        if args.cmd == "synthetic":
            return cmd_synthetic(args, config, parser)
        run_stage(args, config)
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
