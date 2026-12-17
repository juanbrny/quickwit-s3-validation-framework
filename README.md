# Datadog BYOC Logs S3 Storage Provider Validation Framework

This tool tests whether a storage system works well for [Datadog BYOC Logs](https://docs.datadoghq.com/byoc-logs/) (BYOC). BYOC is built on [Quickwit](https://github.com/quickwit-oss/quickwit), its open-source upstream project, so the test also applies to Quickwit.

BYOC keeps its data in object storage such as S3, the Simple Storage Service interface from Amazon Web Services (AWS). Many storage systems offer the same interface: SeaweedFS, NetApp StorageGRID, Ceph, MinIO, Scality, and others. They do not all behave the same way under the traffic of BYOC.

This is a synthetic test, not a formal certification. It runs the S3 requests of BYOC, for search and ingestion together, at two tiers: 10 TB/day and 100 TB/day. It never sends more load than two 10 GbE client machines carry, and it never stores more than 5 TB. It measures what fits in that limit, and it projects the rest with a fixed formula. Every value in the report says if it is measured, projected or not verified.

It is a storage-only test. It does not test search results, data durability or cost.

## Quick start

The tool runs in a container. You need Docker or Podman, and no Python or Rust. Install `byoc-s3`, the script that runs the published image:

```bash
mkdir -p ~/.local/bin
docker run --rm ghcr.io/juanbrny/byoc-s3-validation:kit-v2.0 print-wrapper > ~/.local/bin/byoc-s3
chmod +x ~/.local/bin/byoc-s3
```

Then check that the connection works:

```bash
export QW_S3_ENDPOINT=https://s3.example.com
export QW_S3_BUCKET=my-test-bucket
export QW_S3_ACCESS_KEY=...
export QW_S3_SECRET_KEY=...

byoc-s3 compat --run-dir reports/compat-check
```

This short check proves the connection works. **It is not a result.** The real test takes most of a working day. [Run the synthetic test](docs/run_a_validation.md) explains it step by step, and [The test environment](docs/synthetic_test_environment.md) lists what the test machines and the storage need.

You do not need an AWS account. The release holds the baselines of AWS S3 and Google Cloud Storage in `baselines/`, and the test compares your storage with them.

## Documents

Each document has one job. Read them in this order.

| Document | Read it to |
| --- | --- |
| [What this tool measures](docs/what_this_measures.md) | Understand the questions, the stages and the checks. Start here. |
| [The test environment](docs/synthetic_test_environment.md) | Prepare the test machines and the storage. |
| [Run the synthetic test](docs/run_a_validation.md) | Run the tool. Every command is on this page. |
| [Read the report](docs/read_the_report.md) | Understand the result, and what to do next. |
| [Measurement policy](docs/measurement_policy.md) | See the exact rules and numbers. For reviewers. |

The [background notes](docs/background/) explain how the tool was designed. You do not need them to run it. The folders `baselines/` and `infra/baseline-cloud/` hold the hyperscaler baselines and the code that measured them.

## Comparable results: use the kit image

Results are comparable only when they come from the same test code. So every published result names a **benchmark kit** version, and each kit has one fixed image.

| Kit | Image | Test code | Baselines |
|---|---|---|---|
| v2.0 | `ghcr.io/juanbrny/byoc-s3-validation:kit-v2.0` (amd64) | Tag `v2.0.0` | `baselines/` of tag `v2.0.0` |

- Run the test with the kit image. Do not build the tool from this branch, and do not use `:latest`.
- Later tags can change the test code. A tag gives comparable results only when the table above lists it as a kit.
- Each run records the kit in the `commit` field of its manifest, for example `kit-v2.0/b39c29bb…`. Send the whole run folder with your results.

## Versions

This is version 2, the synthetic test. Version 1, the original suite with the tiers 100GB to 10PB, is the tag `v1.0.0`.
