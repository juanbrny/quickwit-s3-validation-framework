# Baseline infrastructure

This folder holds the code that made the hyperscaler baselines of the synthetic test (`../../baselines/`). It builds one bucket and one VM at AWS and at Google Cloud. The VM runs the test, uploads the results, and shuts down. `tofu destroy` removes everything.

The code uses OpenTofu (or Terraform). It replaces no private value: you give the owner, the team and the project as variables.

## Folders

| Folder | What it builds |
|---|---|
| `aws/` | The bucket, a small IAM user, a security group and the VM at AWS. A lifecycle rule deletes every object after 3 days. |
| `gcp/` | The same at Google Cloud: bucket, service account, HMAC (hash-based message authentication code) key and VM. |
| `aws-pass100/`, `gcp-pass100/` | A second VM for the same bucket. It has its own state. Destroy it before the folder it depends on. |
| `bootstrap.sh`, `user_data.sh.tftpl` | What the VM runs at boot: build the engine, run the test, upload the results, shut down. |
| `search-profile-v1-smoke.yaml` | A tiny profile for a short check of the whole chain. |

## Before you start

1. Log in: `aws sso login`, or `gcloud auth login`. For Google Cloud, give OpenTofu a token: `export GOOGLE_OAUTH_ACCESS_TOKEN="$(gcloud auth print-access-token)"`.
2. Copy `example.tfvars` to `local.tfvars`, and fill in `owner`, `team` and, for Google Cloud, `project`. Git ignores `*.tfvars`.
3. Pack the code: `tar czf code.tgz --exclude=venv --exclude=target --exclude=tests --exclude=reports --exclude=__pycache__ --exclude=.git -C ../../.. quickwit-s3-validation-framework`. The VM downloads it from `artifacts/code.tgz` in the bucket.

## Run order

1. In `aws/` or `gcp/`, run `tofu apply -var-file=../local.tfvars` with `run_mode=none`. This builds the bucket and the keys, and starts no test.
2. Upload `code.tgz` to `artifacts/code.tgz` in the bucket.
3. Run `tofu apply` again with `-var run_mode=full` (or `smoke` for a short check). The VM starts, runs the test and uploads `results/<cloud>-<mode>-<time>.tgz` and the baseline file to `artifacts/results/` in the bucket.
4. For a second run, use `aws-pass100/` or `gcp-pass100/`. Set `second_run_mode` to `pass100` for the 100 TB/day soak, which waits for the first run, or to `s4burst` for the burst steps of S4 only.
5. Download the results and the baseline files before you destroy anything. The bucket and its data go with `tofu destroy`.

## Notes from the real runs

- **S1 builds the 4.5 TB data set:** it took 1.0 hour at AWS and 1.6 hours at Google Cloud. Each run deletes its own data at the end.
- **Google Cloud uses plain HTTP:** over HTTPS, HTTP/2 puts every request on one connection and limits the run to about 850 GETs per second.
- **Machines:** `m5a.8xlarge` at AWS, `n2-standard-16` at Google Cloud. CPU stayed below 20% at 1,060 MB/s.
- **The VM shuts itself down:** a timer in `bootstrap.sh` does it even if the run hangs. At AWS the VM terminates, so the state file shows a VM that no longer exists. `tofu apply` creates a new one.
- **A VM that boots again:** Google Cloud runs the startup script at every boot. To run again, replace the VM with `tofu apply -replace=google_compute_instance.vm`.

## Destroy order

1. `aws-pass100/` and `gcp-pass100/`.
2. `aws/` and `gcp/`.

Then check that no bucket, VM, IAM user or service account with the test name is left.

## Keys and state

State files and the files `*.tfvars` hold the test keys. Never commit them. The `.gitignore` in this folder blocks them.
