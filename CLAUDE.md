# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

This is the synthetic test of version 2: a test of S3-compatible storage systems for Datadog BYOC Logs (BYOC). It is not a formal certification. BYOC is built on Quickwit, so the test applies to Quickwit too. The test sends the S3 requests of BYOC, for search and ingestion together, at two tiers (10 TB/day and 100 TB/day). It never sends more load than two 10 GbE clients carry, and it never stores more than 5 TB. It measures what fits, projects the rest, and labels every value measured, projected or not verified.

The original suite of version 1 (the `validate` command and the tiers 100GB to 10PB) is gone from this branch. It is the tag `v1.0.0`.

The design is in `docs/background/05_synthetic_test_architecture.md`. The ideal clients and store are in `docs/synthetic_test_environment.md`.

## Documentation rules

Name the product **Datadog BYOC Logs**, spelled out as "Datadog BYOC Logs (BYOC)" at its first use in each document, then "BYOC". BYOC is built on Quickwit, its open-source upstream project. Say "Quickwit" only when citing Quickwit's own documentation, source code, benchmarks or configuration format, as the background notes do. Never write "Quickwit" in report text or command help. The `storage.s3` and `flavor` settings come from Quickwit's configuration format; the report presents them as BYOC settings.

Do not hard-wrap Markdown. Write each paragraph and each list item on one line, and let the editor wrap it.

The report uses Datadog purple (`--brand: #632ca6`, `--brand-dark: #2b124c`) for brand elements and for the measured series in charts. Reference lines (targets, minimums, limits) are dashed neutral grey, never a second hue. Status colours (PASS green, FAIL red, INCONCLUSIVE amber, NOT RUN grey) are reserved for status and are never brand colours. Chart colours were checked with the dataviz validator, and text pairs for 4.5:1 contrast; re-check any change.

`docs/what_this_measures.md` is the definition the code must match: the checks and their labels, the stages, the results and the flags. If the code and that page disagree, the page wins. Change the page first, with the user's agreement, then the code.

Each document has one job. Do not repeat content across them:

- `README.md` — entry point. One starter command, and a map of the documents.
- `docs/what_this_measures.md` — the questions, the stages, the checks, and what is tested at a later stage.
- `docs/synthetic_test_environment.md` — the ideal test machines and storage, with diagrams.
- `docs/run_a_validation.md` — every command, and the only place with commands.
- `docs/read_the_report.md` — what the report shows, section by section.
- `docs/measurement_policy.md` — exact rules and numbers, for reviewers.
- `docs/background/` — design notes. Not needed to run the tool.

`tests/test_docs.py` parses every documented command and fails if a flag is wrong, a required option is missing, or another document shows a command that is not in `run_a_validation.md`. Keep it passing.

Write in simple English for non-native readers: one idea per sentence, short sentences, no jargon. Use the words in the glossary of `docs/what_this_measures.md`: check, result, rule, information only. Do not use gate, criterion, criteria, verdict or diagnostic in anything a reader sees. Code identifiers such as `verdict` in `report.json` keep their names.

Use one word per concept: `flavor`, never "preset". `FLAVOR_PRESETS` keeps its name because it holds the preset values of a flavor.

## Commands

```bash
# Container (what users run)
docker run --rm ghcr.io/juanbrny/byoc-s3-validation print-wrapper > ~/.local/bin/byoc-s3 && chmod +x ~/.local/bin/byoc-s3
docker build -t ghcr.io/juanbrny/byoc-s3-validation .                 # local build, under the published name
byoc-s3 compat --run-dir reports/compat-check                         # a quick check of the connection

# Setup from source
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt          # runtime deps (boto3, botocore, aioboto3, PyYAML)
pip install -r requirements-dev.txt      # + pytest, moto[s3,server] for the framework's own tests
cargo build --release --manifest-path loadgen/Cargo.toml   # the Rust load engine

# The framework's own tests (moto-mocked S3, no real endpoint needed)
pytest tests/ -v
cargo test --release --manifest-path loadgen/Cargo.toml

# The test itself. QW_S3_ENDPOINT, QW_S3_BUCKET, QW_S3_ACCESS_KEY and QW_S3_SECRET_KEY replace the connection flags.
python run_validation.py synthetic --max-tier 10TB --declared declared.yaml --node-address <node> \
  --baseline baselines/aws-full-*-baseline-aws.json --baseline baselines/gcp-full-*-baseline-gcs.json --run-dir reports/synthetic-10tb
```

This framework requires `moto[s3]>=5.0`'s unified `mock_aws` API. If tests fail with import or decorator errors, check the installed moto version first. Do not assume a real bug.

## Architecture

**Entry point.** `run_validation.py` is the only entry point. The commands are `synthetic`, `synthetic-report`, `check-machine`, `compat`, `read-concurrency`, `write-concurrency` and `cleanup`. `synthetic` chains the machine check, compat, the two concurrency sweeps, the stages S0 to S7, the report and cleanup into one `--run-dir`, and carries the recommended flavor forward. The other commands run one check on their own.

**The synthetic test.** The demand lives in `config/search_profiles/search-profile-v1.yaml`, checked by `src/search_profile.py`; never hard-code a demand number elsewhere. The engine modes `plan`, `build`, `ingest`, `steps` and `ceiling` (`loadgen/src/synthetic.rs`, with `catalogue.rs`, `queries.rs`, `ingestion.rs`, `scheduler.rs`, `stats.rs`, `monitor.rs`) are selected by a `mode` in the settings. Python owns every pass decision: `src/synthetic_pass.py` grades steps, the stage runner (`src/synthetic_stages.py`) applies the stop rule between two steps through the engine's step protocol (one JSON line on standard input), and `src/synthetic_report.py` grades the recorded p99 values again with the baselines it is given. Never grade in the engine. Every value in the report is labelled measured, projected or not verified, and missing evidence is NOT VERIFIED, never FIT. A check on a rate uses the first step at or above the demand, never any later step.

**Options worth knowing.** `--max-tier 10TB` limits a run to the 10 TB/day tier (S3 stops at the peak, the soak never goes above it, the report shows that tier alone); use it for any store built for 10 TB/day. `--only` runs chosen stages, `--soak-tier` forces the soak tier, `--run-all-steps` keeps stepping after a failure (a client-limited step still stops), `--s4-rates` and `--burst-step-seconds` shape S4 and S5. `synthetic-report --replace-from DIR --replace-stages s4,s5` swaps stages in from a second run and keeps the old ones as earlier attempts.

**Burst steps.** S4 and S5 use bursts of 60 seconds, named `s4-burst-265` and so on. BYOC searcher bursts last 4 seconds at the median and 44 seconds at the longest. A baseline with other step names gives no limit for them.

**The burst bandwidth check is information only.** It depends on the network bandwidth and the number of servers, and one 10 GbE client cannot send a burst, so the report projects it. It never decides a result. A node probe that only reached the limit of the client gives a range, and the check is NOT VERIFIED unless even the top of the range does not fit.

**Missing evidence.** Missing evidence is NOT VERIFIED, never FIT. A clean run must be able to reach FIT. Never make a deciding check of something this tool cannot measure: it would block every result. List it in the "Tested at a later stage" section of `docs/what_this_measures.md` instead.

**Baselines.** `baselines/` holds the hyperscaler baselines, and `infra/baseline-cloud/` the code that measured them. The pass limits are 1.10 times the worst p99 of the baselines at the same step. Changing a limit needs the owner's approval. The `s4burst` run mode of the infrastructure code measures only the burst steps.

- **`src/qw_s3_client.py`** — a boto3 wrapper around Quickwit's `storage.s3.*` settings (`force_path_style`, `disable_multi_object_delete`, `disable_multipart_upload`, `checksum_algorithm`, region override). `FLAVOR_PRESETS` transcribes the upstream flavors (minio, garage, digital_ocean, gcs) from Quickwit's `storage-config.md`. It adds local flavors Quickwit does not cover (seaweedfs, scality, storagegrid) and `aws`. `UPSTREAM_FLAVORS`, `DEFAULT_FLAVORS` and `flavor_note()` keep those groups apart: a local flavor's report tells the user to ship the explicit `storage.s3.*` block, since Quickwit will not accept the flavor name.
- **`src/compat_checks.py`** — `probe_flavor()` tries each flavor in `AUTO_PROBE_ORDER` against the endpoint, then recommends one. All checks must go through the flavor-aware `QwS3Client`. Never call raw boto3 directly.
- **`src/concurrency_fanout.py`, `src/put_fanout.py`** — the read and write concurrency sweeps. They decide on serialization, not on latency spread: `FanoutLevelResult.speedup` = concurrency x median latency / batch wall clock, floor 2.0 from `config/limits.yaml`. The older `efficiency` ratio is information only; it falls with concurrency for every backend and once failed AWS S3 itself at 0.09. Never decide on it.
- **`src/consistency_probes.py`** — read-after-write, list-after-write and delete-visibility probes, run in the soak.
- **`src/machine_check.py`** — records cores and memory as the container sees them, free disk, the open-file limit, and the network round trip: the fastest of 20 new TCP connections to the endpoint. It compares them with `test_machine` in `config/limits.yaml` and only warns. Never subtract the round trip from a latency.
- **`src/load_engine.py`** — builds the connection and storage settings, passes them and the credentials on standard input (never the command line), and runs the Rust engine in `loadgen/`. Build with `cargo build --release --manifest-path loadgen/Cargo.toml`; test with `cargo test --release --manifest-path loadgen/Cargo.toml`. `cargo run --release --example null_s3` starts a server that stores nothing, to measure the engine's own cost.
- **`src/synthetic_baseline.py`** — makes and checks baseline files, and chooses the endpoint of a hyperscaler. Google Cloud Storage uses its plain HTTP endpoint, because HTTP/2 over HTTPS caps one connection at about 850 GETs per second.

Connection settings fall back to environment variables (`QW_S3_*`, then `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`), and `--session-token` falls back to `AWS_SESSION_TOKEN`. Every run prints which source supplied the keys, with only the first four letters of the key ID. Never print a secret. When every flavor fails before a check runs, `setup_failure()` reports a connection problem, not an incompatibility. `src/run_store.py` owns write-once metadata, `src/report_model.py` evaluates required evidence, and `src/report_render.py` renders HTML/JSON/Markdown.

A pause of the test machine is never the storage's fault. `keep_awake()` runs `caffeinate` on macOS, the report leaves paused time out of every rate and latency. A worker crash keeps its message in `worker_errors`, with credentials removed by `redact()`. Running out of open files raises `RunnerLimitError`, never a failed request against the storage.

Bucket addressing must match BYOC's S3 library: `addressing_style()` in `src/qw_s3_client.py` uses virtual-hosted style unless `force_path_style` is set or the endpoint is an IP address. boto3's "auto" style used paths for every custom endpoint, so the compatibility check once passed BYOC defaults on an endpoint where the Rust engine, like BYOC, failed every request.

Every object a run writes must live under `qwcert/<run id>/`. That rule is what makes `src/cleanup.py` safe in a shared bucket: it deletes only that prefix, never the bucket. `run_prefix()` refuses anything that is not a 32-character run id, so the prefix can never widen. Never write test objects anywhere else. `validate` cleans up after the report unless `--keep-objects`.

Do not edit the code while the user has a run going. Commands import `src/` modules lazily, so a long run picks up half-edited files, and its traceback shows the new lines next to the old line numbers.

## Releases and images

The tool ships as a container image, published as `ghcr.io/juanbrny/byoc-s3-validation`. Each release has a tag such as `v2.0.0`. Every image and artifact uses the release tag of the commit it is built from: `:latest`, `:v2.0.0` and the commit tag, for linux/amd64 and linux/arm64. In zsh, write `${IMG}:latest`, because `$IMG:l` lowercases the variable. Users type `byoc-s3 ...`, not `python run_validation.py ...`; every documented command uses `byoc-s3`, and `tests/test_docs.py` parses both forms. The wrapper mounts the current folder at the same path, passes connection variables by name only (never values on a command line), mounts an outside `--ca-bundle`, runs as the caller's user, uses `--network host` on Linux and `caffeinate` on macOS. `tests/test_docs.py::test_the_wrapper_passes_every_connection_setting` fails if a new connection variable is not passed. Inside the image, `BYOC_CONTAINER=1`, `BYOC_LOADGEN` points at the engine, `BYOC_REPORTS_DIR` (set by the wrapper) replaces the default `reports/` folder, and `BYOC_SOURCE_COMMIT` replaces git in the run record. The engine stage cross-compiles on `$BUILDPLATFORM`: rustc crashes under QEMU emulation, so never build it emulated. The build needs a Docker VM with at least 8 GB of memory, because compiling the S3 library of the engine fails in less.
