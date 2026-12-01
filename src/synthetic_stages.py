"""The stage runner of the synthetic test: stages S0 to S7.

It chains the engine modes into the stages of the architecture (section 6.2):

| Stage | What it does |
|---|---|
| S0 | Checks the round trip, the card speed and the CPU. Measures the path ceiling. |
| S1 | Writes the search data set. |
| S2 | Cold probe: the base mix, only to ranges that nothing has read. |
| S3 | Request-rate steps: the base mix, with the 10 TB/day ingestion in the background. |
| S4 | Throughput steps: the burst mix, per client. |
| S5 | Node probe: the top steps of S4 through one front-end node. |
| S6 | Tier soak: search, ingestion, merges, deletes and consistency probes at the tier rate. |
| S7 | Ingestion peak, 10 TB/day only. |

After each step of S3 and S4 the runner grades the step (`synthetic_pass`) and
stops the steps when a pass limit breaks, or when the client becomes the limit.
A second client follows the same start time and takes the role of section 4:
it runs S0, its half of S1, and its part of the soak.
"""
from __future__ import annotations

import dataclasses
import json
import os
import signal
import subprocess
import threading
import time
from pathlib import Path

from src import synthetic_pass as passing
from src.cleanup import run_prefix
from src.load_engine import EngineError
from src.search_profile import SearchProfile
from src.synthetic_engine import SEARCHER_CONCURRENCY, synthetic_settings

SCHEMA = 1
TIERS = ("10TB", "100TB")  # lowest first

# Stage S3: GETs per second, then 6,250 more per step until a stop rule.
S3_RATES = (2600, 6250, 12500, 18750, 25000)
S3_EXTENSION = 6250
S3_LAST_RATE = 62500
# Stage S4 and S5: MB/s per client.
S4_RATES = (265, 530, 795, 1060)
S5_RATES = (795, 1060)
COLD_RATE = 1000
# The search base mix at the 10 TB/day tier is about 8 queries per second. Above this GET rate,
# the 100 TB/day fan-out shapes the queries.
SMALL_TIER_LAST_RATE = 2900
# The searcher bursts of the second client at 10 TB/day. ASSUMED: the profile sources hold no
# burst length, so a burst lasts 30 seconds, every 5 minutes.
BURST_ON_S = 30
BURST_OFF_S = 270
# S4 and S5 steps. The longest burst seen in BYOC run 5 was 44 seconds, so a step lasts 60.
BURST_STEP_S = 60

MIN_NIC_MBIT = 10_000


@dataclasses.dataclass
class Plan:
    """The durations and rates of a run. The defaults are the ones of the architecture."""
    step_s: float = 600
    # S4 and S5 hold each rate for this long. BYOC searcher bursts last 4 s at the median and 44 s at the longest.
    burst_step_s: float = BURST_STEP_S
    cold_s: float = 300
    soak_s: float = 3600
    peak_s: float = 900
    ceiling_s: float = 60
    s3_rates: tuple = S3_RATES
    s4_rates: tuple = S4_RATES
    s5_rates: tuple = S5_RATES
    cold_rate: float = COLD_RATE
    # Share of the 10 TB/day base rate that the 100 TB/day tier passes: used to pick the soak rate.
    clients: int = 1
    client_index: int = 0
    seed: int = 1
    ceiling_objects: int = 8
    ceiling_concurrency: int = 32
    build_concurrency: int = 32
    pool_concurrency: int = 16
    pool_objects: int | None = None
    write_cap_mb_s: float = passing.LINK_PAYLOAD_MB_S
    burst_mb_s: float = passing.LINK_PAYLOAD_MB_S  # one searcher at line rate
    burst_on_s: float = BURST_ON_S
    burst_off_s: float = BURST_OFF_S
    soak_start_at: float | None = None
    build_objects: int | None = None
    node_address: str | None = None
    node_addresses: tuple = ()
    # The tier of the soak. Set for the second client, which never runs S3. For the first client,
    # it forces the soak to this tier, whatever S3 showed: a baseline of a hyperscaler needs the
    # 100 TB/day soak even when one client cannot reach the 100 TB/day base rate.
    tier: str | None = None
    # Run only these stages, for example ("s0", "s1", "s6"). None runs them all.
    only: tuple | None = None
    # Go on with the next step after a step breaks a pass limit, to measure the whole curve. A step
    # that the client limited still stops the steps: a higher rate would be limited by the client too.
    run_all_steps: bool = False
    # The highest tier to test. A store built for 10 TB/day is tested at 10 TB/day only: S3 stops at
    # the peak of that tier, the soak never runs above it, and the report shows that tier alone.
    max_tier: str = "100TB"

    def s3_plan(self, peak: float | None = None) -> list:
        """The GET rates of S3.

        An explicit list wins. Otherwise the list ends where one client can no longer receive more.
        With `max_tier` 10TB, it ends at the peak of that tier (`peak`), and never goes above it.
        """
        if tuple(self.s3_rates) != S3_RATES:
            return list(self.s3_rates)
        if self.max_tier == "10TB" and peak:
            return [r for r in S3_RATES if r < peak] + [int(peak)]
        rates = list(S3_RATES)
        while rates[-1] + S3_EXTENSION <= S3_LAST_RATE:
            rates.append(rates[-1] + S3_EXTENSION)
        return rates


def nic_speed_mbit() -> int | None:
    """The fastest link speed of the network cards that are up. None if the system does not say."""
    speeds = []
    base = Path("/sys/class/net")
    if not base.is_dir():
        return None
    for card in base.iterdir():
        try:
            if (card / "operstate").read_text().strip() != "up":
                continue
            speed = int((card / "speed").read_text().strip())
        except (OSError, ValueError):
            continue
        if speed > 0:
            speeds.append(speed)
    return max(speeds) if speeds else None


def roles(tier: str, clients: int, client_index: int) -> dict:
    """The role of one client in the tier soak (architecture section 4)."""
    if clients not in (1, 2) or not 0 <= client_index < clients:
        raise ValueError("The test uses one or two clients, numbered from 0.")
    if clients == 1:
        if tier == "10TB":
            return {"parts": [{"name": "soak", "search": "base", "ingestion": "average"}]}
        return {"parts": [{"name": "search", "search": "base", "ingestion": None},
                          {"name": "ingestion", "search": None, "ingestion": "average"}]}
    if tier == "10TB":
        if client_index == 0:
            return {"parts": [{"name": "soak", "search": "base", "ingestion": "average", "mark_bursts": True}]}
        return {"parts": [{"name": "bursts", "search": "bursts", "ingestion": None}]}
    if client_index == 0:
        return {"parts": [{"name": "search", "search": "base", "ingestion": None}]}
    return {"parts": [{"name": "ingestion", "search": None, "ingestion": "average"}]}


def highest_passing_tier(s3: dict, base_rates: dict) -> str | None:
    """The highest tier whose base GET rate passed stage S3. `base_rates` maps a tier to its base rate."""
    passed = [e["rate"] for e in s3.get("steps", []) if e["evaluation"]["passed"]]
    best = None
    for tier in TIERS:
        if any(rate >= base_rates[tier] for rate in passed):
            best = tier
    return best


def write_scale(profile_tier: dict, cap_mb_s: float) -> float:
    """Scale the writes of a tier to what one client sends. 1.0 if they fit."""
    total = profile_tier["ingestion"]["total_write_mb_s"]
    return min(1.0, cap_mb_s / total)


# ---- driving the engine --------------------------------------------------------

def run_steps_engine(binary, settings, decide, stop_event=None, on_started=None):
    """Run the `steps` mode. After each step, `decide(step)` says whether to go on.

    Returns (summary, steps). The engine waits for the answer, so the stop rule
    is applied between two steps, and never inside one. `on_started` receives the
    engine's start event, when the steps begin.
    """
    stop_event = stop_event or threading.Event()
    process = subprocess.Popen([str(binary)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    process.stdin.write(json.dumps(settings) + "\n")
    process.stdin.flush()

    def watch():
        stop_event.wait()
        if process.poll() is None:
            process.terminate()

    threading.Thread(target=watch, daemon=True).start()
    summary, error, steps = None, None, []
    try:
        for line in process.stdout:
            try:
                event = json.loads(line)
            except ValueError:
                continue
            kind = event.get("event")
            if kind == "started" and on_started:
                on_started(event)
            elif kind == "step_finished":
                steps.append(event["step"])
                go = bool(decide(event["step"]))
                try:
                    process.stdin.write(json.dumps({"continue": go, "stop": not go}) + "\n")
                    process.stdin.flush()
                except (BrokenPipeError, ValueError):
                    pass  # the last step: the engine does not wait for an answer
            elif kind == "finished":
                summary = event
            elif kind == "error":
                error = event.get("message", "unknown error")
    except KeyboardInterrupt:
        if process.poll() is None:
            process.send_signal(signal.SIGINT)
        raise
    finally:
        try:
            process.stdin.close()
        except (BrokenPipeError, ValueError):
            pass
        code = process.wait()
        stop_event.set()
    if error or summary is None:
        raise EngineError(f"The load engine stopped: {error or f'exit code {code}, no summary'}.")
    return summary, steps


def write_step_files(out_dir: Path, steps: list) -> None:
    """Keep the per-second totals and the latency histograms of each step, as the report needs them."""
    with open(out_dir / "steps.jsonl", "w") as steps_file, \
            open(out_dir / "seconds.jsonl", "w") as seconds_file, \
            open(out_dir / "histograms.jsonl", "w") as histograms_file:
        for step in steps:
            slim = {k: v for k, v in step.items() if k != "ops"}
            slim["ops"] = {name: {k: v for k, v in op.items() if k not in ("per_second", "histogram")}
                           for name, op in step["ops"].items()}
            steps_file.write(json.dumps(slim) + "\n")
            for name, op in step["ops"].items():
                for second, (requests, failed, throttled, nbytes) in enumerate(op["per_second"]):
                    seconds_file.write(json.dumps({"step": step["name"], "op": name, "second": second,
                                                   "requests": requests, "failed": failed,
                                                   "throttled": throttled, "bytes": nbytes}) + "\n")
                histograms_file.write(json.dumps({"step": step["name"], "op": name, "buckets": op["histogram"]}) + "\n")


# ---- the runner ----------------------------------------------------------------

class StageRunner:
    """Runs the stages of one client. Each stage writes into its own folder under `run_dir/synthetic/`."""

    def __init__(self, binary, profile: SearchProfile, cfg, bucket, run_dir, run_id, plan: Plan,
                 baselines=None, announce=print, engine_profiles=None, machine_facts=None, stop_event=None):
        self.binary, self.profile, self.cfg, self.bucket = binary, profile, cfg, bucket
        self.run_dir, self.run_id, self.plan = Path(run_dir), run_id, plan
        self.baselines = baselines or []
        self.announce = announce
        self.engine_profiles = engine_profiles or {}
        self.machine_facts = machine_facts
        self.stop_event = stop_event or threading.Event()
        self.prefix = f"{run_prefix(run_id).rstrip('/')}/synthetic"
        self.results: dict = {"schema": SCHEMA, "profile": profile.name, "clients": plan.clients,
                              "client_index": plan.client_index, "stages": {}}
        # The build and the measurement can run as two commands, with a pause between them.
        # The second one keeps what the first one recorded.
        saved = self.run_dir / "synthetic.json"
        if saved.exists():
            earlier = json.loads(saved.read_text())
            if earlier.get("schema") == SCHEMA and earlier.get("profile") == profile.name:
                self.results["stages"].update(earlier.get("stages", {}))
                for key in ("started_epoch", "stopped_at"):
                    if key in earlier:
                        self.results[key] = earlier[key]

    # -- helpers --

    def engine_profile(self, tier):
        return self.engine_profiles.get(tier) or self.profile.engine_profile(tier)

    def stage_dir(self, name) -> Path:
        path = self.run_dir / "synthetic" / name
        path.mkdir(parents=True)
        return path

    def cluster_concurrency(self, tier):
        """The requests in flight that the searchers of a tier send at most: 10,000 for each."""
        return self.engine_profile(tier).get("searchers", {"count": 1})["count"] * SEARCHER_CONCURRENCY

    def settings(self, mode, name, tier, **kw):
        return synthetic_settings(
            mode, self.profile, tier, seed=self.plan.seed + self.plan.client_index, out_dir=self.stage_dir(name),
            cfg=self.cfg, bucket=self.bucket, prefix=self.prefix, engine_profile=self.engine_profile(tier), **kw,
        )

    def run_event(self):
        """A stop event for one engine run. The drivers set their event when the engine ends, so a
        shared event would stop every later run. This one follows the stop of the whole run only."""
        event = threading.Event()

        def follow():
            while not event.is_set():
                if self.stop_event.wait(0.2):
                    event.set()

        threading.Thread(target=follow, daemon=True).start()
        return event

    def run_engine(self, settings, **kw):
        from src.load_engine import run_engine
        return run_engine(self.binary, settings, self.run_event(), **kw)

    def limits(self, key):
        return {op: passing.limit_for(self.baselines, key, op) for op in passing.SEARCH_OPS}

    def step_spec(self, name, mix, *, gets=None, mb=None, seconds, tier=None, cold=False, pattern=None, marks=None):
        return {"name": name, "mix": mix, "gets_per_s": gets, "mb_per_s": mb, "duration_s": seconds, "cold": cold,
                "pattern": pattern, "burst_marks": marks, "tier": tier}

    def graded_steps(self, name, specs, *, tier, background=None, node_addresses=None, ingestion_tier=None,
                     max_concurrency=None):
        """Run steps with the stop rule. Returns the graded steps and the engine summary."""
        graded: list[dict] = []

        def decide(step):
            evaluation = passing.evaluate_search_step(step, self.limits(step["name"]))
            graded.append({"step": step, "evaluation": evaluation})
            self.announce(f"  {step['name']}: " + ("passed" if evaluation["passed"] else evaluation["stop"] or "failed"))
            if evaluation["stop"] is None:
                return True
            return self.plan.run_all_steps and not evaluation["client_limited"]

        options = {"pool_concurrency": self.plan.pool_concurrency}
        if background:
            options["background_ingestion"] = background
        tier_profiles = {t: self.engine_profile(t) for t in TIERS if t != tier}
        settings = self.settings(
            "steps", name, tier, steps=specs, options=options, tier_profiles=tier_profiles,
            ingestion_profile=self.engine_profile(ingestion_tier) if ingestion_tier else None,
            node_addresses=node_addresses, max_concurrency=max_concurrency,
        )
        summary, steps = run_steps_engine(self.binary, settings, decide, self.run_event())
        out_dir = Path(settings["out_dir"])
        write_step_files(out_dir, steps)
        return graded, summary

    def record(self, stage, value):
        self.results["stages"][stage] = value
        (self.run_dir / "synthetic.json").write_text(json.dumps(self.results, indent=2, default=str))

    # -- stages --

    def s0(self):
        """Pre-flight: round trip, card speed, CPU, and the path ceiling."""
        self.announce("S0 pre-flight")
        facts = dict(self.machine_facts or {})
        nic = nic_speed_mbit()
        out = {"nic_mbit": nic, "machine": facts, "stop": None}
        if nic is not None and nic < MIN_NIC_MBIT:
            out["stop"] = (f"The network card runs at {nic} Mbit/s. The test needs 10 GbE. "
                           "This environment is below the boundaries of the test.")
        else:
            settings = self.settings("ceiling", "s0", "10TB", options={
                "ceiling_objects": self.plan.ceiling_objects, "ceiling_concurrency": self.plan.ceiling_concurrency,
                "ceiling_seconds": self.plan.ceiling_s})
            summary = self.run_engine(settings)
            out["ceiling"] = summary["ceiling"]
            out["path_ceiling_mb_s"] = summary["ceiling"]["read_mb_s_steady"]
            if summary["ceiling"]["timed_out"] or summary["ceiling"]["objects_written"] < self.plan.ceiling_objects:
                out["stop"] = ("The storage did not take or serve the pre-flight objects in time. "
                               "The test cannot continue until it does.")
            if out["path_ceiling_mb_s"] < 0.9 * passing.LINK_PAYLOAD_MB_S:
                out["warning"] = ("The path to the store carried less than 90% of a 10 GbE link. "
                                  "Steps near the link rate may be limited by the path, not by the store.")
        self.record("s0", out)
        return out

    def s1(self):
        """Build: write the search data set. With two clients, each writes half."""
        self.announce("S1 build")
        stride = self.plan.clients
        options = {"build_concurrency": self.plan.build_concurrency, "build_stride": stride,
                   "build_index": self.plan.client_index}
        if self.plan.build_objects is not None:
            options["objects"] = self.plan.build_objects
        summary = self.run_engine(self.settings("build", "s1", "10TB", options=options, max_concurrency=2_000))
        self.record("s1", summary["build"] | {"rows": summary["rows_written"]})
        return summary["build"]

    def s2(self):
        """Cold probe: the base mix at 1,000 GETs per second, to ranges that nothing has read."""
        self.announce("S2 cold probe")
        spec = self.step_spec("s2-cold", "base", gets=self.plan.cold_rate, seconds=self.plan.cold_s, tier="10TB", cold=True)
        graded, _ = self.graded_steps("s2", [spec], tier="10TB", max_concurrency=self.cluster_concurrency("10TB"))
        out = {"step": graded[0]["step"], "evaluation": graded[0]["evaluation"]}
        self.record("s2", out)
        return out

    def s3(self):
        """Request-rate steps: the base mix, with the 10 TB/day ingestion in the background."""
        self.announce("S3 request-rate steps")
        rates = self.plan.s3_plan(peak=self.engine_profile("10TB")["search"]["peak_get_rate"])
        specs = [self.step_spec(f"s3-{rate}", "base", gets=rate, seconds=self.plan.step_s,
                                tier="10TB" if rate <= SMALL_TIER_LAST_RATE else "100TB")
                 for rate in rates]
        background = {"pool_objects": self.plan.pool_objects} if self.plan.pool_objects else {}
        # The search base of a whole cluster, from one client: the larger tier sets the cap.
        graded, summary = self.graded_steps("s3", specs, tier="10TB", background=background, ingestion_tier="10TB",
                                            max_concurrency=self.cluster_concurrency("100TB"))
        rates = {s["name"]: r for s, r in zip(specs, rates)}
        steps = [{"rate": rates[g["step"]["name"]], **g} for g in graded]
        out = {"steps": steps, "ingestion": summary["steps"].get("ingestion"),
               "stopped": next((g["evaluation"]["stop"] for g in graded if g["evaluation"]["stop"]), None)}
        self.record("s3", out)
        return out

    def s4(self):
        """Throughput steps: the burst mix, in MB/s per client, with latency."""
        self.announce("S4 throughput steps")
        specs = [self.step_spec(f"s4-burst-{mb}", "burst", mb=mb, seconds=self.plan.burst_step_s, tier="10TB") for mb in self.plan.s4_rates]
        # One client plays one searcher at line rate.
        graded, _ = self.graded_steps("s4", specs, tier="10TB", max_concurrency=SEARCHER_CONCURRENCY)
        out = {"steps": [{"rate": r, **g} for r, g in zip(self.plan.s4_rates, graded)],
               "stopped": next((g["evaluation"]["stop"] for g in graded if g["evaluation"]["stop"]), None)}
        self.record("s4", out)
        return out

    def s5(self):
        """Node probe: the top steps of S4, through one front-end node only."""
        if not self.plan.node_address:
            out = {"skipped": "no direct access to one front-end node was given"}
            self.record("s5", out)
            return out
        self.announce("S5 node probe")
        specs = [self.step_spec(f"s5-burst-{mb}", "burst", mb=mb, seconds=self.plan.burst_step_s, tier="10TB") for mb in self.plan.s5_rates]
        graded, _ = self.graded_steps("s5", specs, tier="10TB", node_addresses=[self.plan.node_address],
                                      max_concurrency=SEARCHER_CONCURRENCY)
        steps = [{"rate": r, **g} for r, g in zip(self.plan.s5_rates, graded)]
        usable = [s for s in steps if s["evaluation"]["passed"] is not False]
        best = max(usable, key=lambda s: s["step"]["client"].get("rx_mean_mb_s", 0), default=None)
        out = {"steps": steps, "node_address": self.plan.node_address,
               "node_throughput_mb_s": best["step"]["client"]["rx_mean_mb_s"] if best else None,
               "lower_limit": bool(best and best["evaluation"]["client_limited"]) or bool(best and best["rate"] >= passing.LINK_PAYLOAD_MB_S * 0.99)}
        self.record("s5", out)
        return out

    def _probes(self, name, seconds):
        """Consistency probes, in a thread, while the engine runs."""
        from src.consistency_probes import run_consistency_probes
        from src.qw_s3_client import QwS3Client

        stop = threading.Event()
        errors = []
        out_path = self.run_dir / "synthetic" / name / "consistency.jsonl"

        def probe():
            try:
                run_consistency_probes(QwS3Client(self.cfg), self.bucket, f"{self.prefix}/probe-{name}", seconds / 60,
                                       interval_s=5, deadline_s=passing_deadline(self.profile), out_path=out_path,
                                       stop_event=stop)
            except Exception as error:  # a probe that crashes is a result, not a reason to lose the soak
                errors.append(f"{type(error).__name__}: {error}")

        thread = threading.Thread(target=probe, daemon=True)
        return thread, stop, errors, out_path

    def part_seconds(self, tier, role) -> float:
        """The length of each part of the soak. 100 TB/day with one client runs two parts in 90 minutes
        (two parts of 45), because one client cannot send the search base and the ingestion together."""
        return self.plan.soak_s * 0.75 if len(role["parts"]) == 2 else self.plan.soak_s

    def soak_part(self, tier, stage, part, seconds=None):
        """One engine run of the soak: search, ingestion, bursts, with the consistency probes."""
        seconds = seconds or self.plan.soak_s
        name = f"{stage}-{tier}-{part['name']}"
        profile_tier = self.engine_profile(tier)
        thread, probe_stop, probe_errors, probe_path = self._probes(name, seconds)
        started = {}

        def on_started(event):
            started["epoch"] = event["epoch"]
            thread.start()

        out: dict = {"name": name, "tier": tier, "part": part["name"], "seconds": seconds}
        try:
            if part["search"] == "bursts":
                # The second client at 10 TB/day: one searcher at line rate, in bursts.
                spec = self.step_spec(f"{name}-search", "burst", mb=self.plan.burst_mb_s, seconds=seconds, tier=tier,
                                      pattern={"on_s": self.plan.burst_on_s, "off_s": self.plan.burst_off_s})
                graded, summary = self._soak_steps(name, [spec], tier, None, on_started, SEARCHER_CONCURRENCY)
                out["search"] = graded[0]
            elif part["search"] and not part["ingestion"]:
                spec = self.step_spec(f"{name}-search", "base", gets=profile_tier["search"]["base_get_rate"], seconds=seconds, tier=tier)
                graded, summary = self._soak_steps(name, [spec], tier, None, on_started, self.cluster_concurrency(tier))
                out["search"] = graded[0]
            elif part["search"]:
                # The search base with the ingestion in the background. If a second client sends
                # searcher bursts, mark those seconds, so their latency has its own line.
                marks = {"on_s": self.plan.burst_on_s, "off_s": self.plan.burst_off_s} if part.get("mark_bursts") else None
                spec = self.step_spec(f"{name}-search", "base", gets=profile_tier["search"]["base_get_rate"], seconds=seconds, tier=tier, marks=marks)
                background = {"write_scale": write_scale(profile_tier, self.plan.write_cap_mb_s)}
                if self.plan.pool_objects:
                    background["pool_objects"] = self.plan.pool_objects
                graded, summary = self._soak_steps(name, [spec], tier, background, on_started, self.cluster_concurrency(tier))
                out["search"] = graded[0]
                out["ingestion"] = self._grade_ingestion(name, summary["steps"]["ingestion"], started.get("epoch"))
            else:
                scale = write_scale(profile_tier, self.plan.write_cap_mb_s)
                options = {"duration_s": seconds, "write_scale": scale, "pool_concurrency": self.plan.pool_concurrency}
                if self.plan.pool_objects:
                    options["pool_objects"] = self.plan.pool_objects
                summary = self.run_engine(self.settings("ingest", name, tier, options=options), on_started=on_started)
                out["ingestion"] = self._grade_ingestion(name, summary["ingestion"], started.get("epoch"))
                out["write_scale"] = scale
        finally:
            probe_stop.set()
            if thread.ident:
                thread.join(timeout=60)
        out["consistency"] = passing.evaluate_consistency(passing.read_rows(probe_path))
        if probe_errors:
            out["consistency"]["errors"] = probe_errors
        out["client"] = summary.get("machine")
        return out

    def _soak_steps(self, name, specs, tier, background, on_started, max_concurrency=None):
        graded = []

        def decide(step):
            evaluation = passing.evaluate_search_step(step, self.limits(step["name"]))
            graded.append({"step": step, "evaluation": evaluation})
            return False

        settings = self.settings("steps", name, tier, steps=specs, options={"pool_concurrency": self.plan.pool_concurrency} | (
            {"background_ingestion": background} if background is not None else {}), max_concurrency=max_concurrency)
        summary, steps = run_steps_engine(self.binary, settings, decide, self.run_event(), on_started=on_started)
        write_step_files(Path(settings["out_dir"]), steps)
        return graded, summary

    def _grade_ingestion(self, name, ingestion_summary, start_epoch, seconds=None):
        """Grade the ingestion rows of one engine run. `start_epoch` is the engine's `started` event,
        which comes after it wrote the read pool. `seconds` is how long the load ran."""
        rows = passing.read_rows(self.run_dir / "synthetic" / name / "ingest_merge.jsonl")
        start = start_epoch or min((r["ts"] for r in rows), default=0)
        ingestion_summary = dict(ingestion_summary)
        ingestion_summary.setdefault("measurement_duration_s", seconds or self.plan.soak_s)
        limits = {op: passing.limit_for(self.baselines, f"{name}", op) for op in passing.INGESTION_ROLES}
        graded = passing.evaluate_ingestion(rows, ingestion_summary, start, limits)
        graded["summary"] = ingestion_summary
        # The report grades the rows again with the baselines it is given. It needs the start time.
        graded["start_epoch"] = start
        graded["rows_file"] = str(Path("synthetic") / name / "ingest_merge.jsonl")
        return graded

    def s6(self, tier):
        self.announce(f"S6 {tier} soak")
        role = roles(tier, self.plan.clients, self.plan.client_index)
        if self.plan.soak_start_at:
            wait = self.plan.soak_start_at - time.time()
            if wait > 0:
                self.announce(f"  waiting {wait:.0f} s for the common start time")
                self.stop_event.wait(wait)
        # How late this client starts against the common start time. The report names a late start.
        late = max(0.0, time.time() - self.plan.soak_start_at) if self.plan.soak_start_at else 0.0
        seconds = self.part_seconds(tier, role)
        parts = [self.soak_part(tier, "s6", part, seconds) for part in role["parts"]]
        out = {"tier": tier, "role": role, "parts": parts, "late_start_s": late}
        self.record("s6", out)
        return out

    def s7(self):
        """Ingestion peak: indexer writes at the peak ratio, merges at their average, with the search base."""
        tier = "10TB"
        self.announce("S7 ingestion peak")
        name = f"s7-{tier}"
        profile_tier = self.engine_profile(tier)
        spec = self.step_spec(f"{name}-search", "base", gets=profile_tier["search"]["base_get_rate"], seconds=self.plan.peak_s, tier=tier)
        background = {"peak": True}
        if self.plan.pool_objects:
            background["pool_objects"] = self.plan.pool_objects
        started = {}
        graded, summary = self._soak_steps(name, [spec], tier, background, lambda event: started.update(epoch=event["epoch"]),
                                           self.cluster_concurrency(tier))
        out = {"tier": tier, "search": graded[0],
               "ingestion": self._grade_ingestion(name, summary["steps"]["ingestion"], started.get("epoch"), self.plan.peak_s)}
        self.record("s7", out)
        return out

    # -- the whole run --

    def wants(self, stage):
        return self.plan.only is None or stage in self.plan.only

    def run(self, phase="all"):
        """Run the stages of this client. Returns the results.

        `phase` is `build` (S0 and S1), `measure` (S2 to S7) or `all`. With two clients, run
        `build` on both, then `measure` on both with the same `soak_start_at`.
        `plan.only` limits the run to some stages. S6 needs the data set from S1, so a run that
        names S6 without S1 must follow an earlier build.
        """
        self.results.setdefault("started_epoch", time.time())
        self.results["max_tier"] = self.plan.max_tier
        second = self.plan.client_index > 0
        if phase in ("all", "build"):
            if self.wants("s0") and self.s0()["stop"]:
                self.results["stopped_at"] = "s0"
                return self.finish()
            if self.wants("s1"):
                self.s1()
        if phase in ("all", "measure"):
            tier = self.plan.tier
            if not second:
                if self.wants("s2"):
                    self.s2()
                s3 = self.s3() if self.wants("s3") else {}
                if self.wants("s4"):
                    self.s4()
                if self.wants("s5"):
                    self.s5()
                # A forced tier wins. Otherwise the soak runs at the highest tier that passed S3.
                tier = tier or highest_passing_tier(s3, {t: self.engine_profile(t)["search"]["base_get_rate"] for t in TIERS})
                # Never above the highest tier to test.
                if tier and TIERS.index(tier) > TIERS.index(self.plan.max_tier):
                    tier = self.plan.max_tier
            else:
                tier = self.plan_tier_for_second_client()
            self.results["soak_tier"] = tier
            if tier:
                if self.wants("s6"):
                    self.s6(tier)
                if not second and self.wants("s7") and "10TB" in TIERS[:TIERS.index(tier) + 1]:
                    self.s7()
        return self.finish()

    def plan_tier_for_second_client(self):
        """The second client takes the tier from its command line: it never runs S3."""
        return self.plan.tier or "10TB"

    def finish(self):
        self.results["finished_epoch"] = time.time()
        self.record_final()
        return self.results

    def record_final(self):
        (self.run_dir / "synthetic.json").write_text(json.dumps(self.results, indent=2, default=str))


def passing_deadline(profile: SearchProfile) -> float:
    return profile.constants["consistency_deadline_s"]


__all__ = ["Plan", "StageRunner", "roles", "run_steps_engine", "highest_passing_tier", "write_scale", "nic_speed_mbit"]
