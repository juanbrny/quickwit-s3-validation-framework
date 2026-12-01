# Hyperscaler baselines

These files are the hyperscaler baselines of the synthetic test, measured on 2026-11-25 and 2026-11-26. A report reads them with `--baseline`. Each file holds the p99 latency of each operation at each step. The limit of a store at a step is 1.10 times the worst p99 of the providers at that step.

Pass all files of both providers to one report. A provider with several files gives its worst p99 at a step. A step that a provider did not run gives no limit.

| File | Provider | What it holds |
|---|---|---|
| `aws-full-…-baseline-aws.json` | AWS S3, us-east-1, `m5a.8xlarge` | The full run: S3 steps, S4 with 10-minute steps (`s4-265` …), the 10 TB/day soak and S7 |
| `aws-pass100-…-baseline-aws.json` | AWS S3 | The 100 TB/day soak |
| `aws-s4burst-…-baseline-aws.json` | AWS S3 | S4 with burst steps of 60 seconds (`s4-burst-265` …) |
| `gcp-full-…-baseline-gcs.json` | Google Cloud Storage, us-central1, `n2-standard-16` | The full run, as for AWS |
| `gcp-pass100-…-baseline-gcs.json` | Google Cloud Storage | The 100 TB/day soak |
| `gcp-s4burst-…-baseline-gcs.json` | Google Cloud Storage | S4 with burst steps of 60 seconds |

- **Burst steps:** the current S4 and S5 use burst steps. Their names are `s4-burst-…`. A baseline with only the old `s4-265` steps gives no limit for them.
- **Older S4 steps:** the files `…-full-…` keep the 10-minute S4 results. They stay valid for a report that uses 10-minute steps.
- **Age:** measure the baselines again every six months, or when a provider changes its service. A report warns when a file is older than 183 days.
- **Content:** a file holds the run ID, the date, the region and the machine type. It holds no object name and no key.
- **How they were made:** `infra/baseline-cloud/README.md`.
