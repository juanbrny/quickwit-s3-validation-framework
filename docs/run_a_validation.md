# Run the synthetic test

Every command for running the tool is on this page, and only here. To understand the output, read [Read the report](read_the_report.md). To see what the test measures, read [What this tool measures](what_this_measures.md).

The synthetic test checks whether a storage system can serve the S3 requests of Datadog BYOC Logs (BYOC) at two tiers, 10 TB/day and 100 TB/day, for search and ingestion together. It never sends more load than two 10 GbE client machines can carry. It never stores more than 5 TB. It finishes in one working day.

The test measures what fits in that limit. It projects the rest with a fixed formula, and it labels every value in the report as measured, projected or not verified.

## What you need

- Docker or Podman, on Linux or macOS. The tool runs in a container, for `linux/amd64` and `linux/arm64`. You do not need Python or Rust. To run without a container, see [Run from source](#run-from-source).
- One test machine, and two are better. See [Choose the test machines](#choose-the-test-machines).
- A bucket on the storage system you want to test, with 5 TB free. The run writes and deletes objects under the `qwcert/` prefix.
- An access key and a secret key that can read, write and delete in that bucket. See [Permissions](#permissions) for the exact list.
- The values that your storage declares: nodes, network speed, drives. See [Declare your storage](#declare-your-storage).
- The baselines of AWS S3 and Google Cloud Storage. The release holds them in `baselines/`. See [Measure AWS S3 and Google Cloud Storage first](#measure-aws-s3-and-google-cloud-storage-first).

You do not need an Amazon Web Services (AWS) account if you use the baselines of the release.

## Install

You need two things: the container image, and `byoc-s3`, a small script that runs it. Use the image of the current benchmark kit: `ghcr.io/juanbrny/byoc-s3-validation:kit-v2.0`, for `linux/amd64`. Only results from the same kit image are comparable (see the README, "Comparable results"). These commands download the image, then write the script into a folder on your `PATH`:

```bash
mkdir -p ~/.local/bin
docker run --rm ghcr.io/juanbrny/byoc-s3-validation:kit-v2.0 print-wrapper > ~/.local/bin/byoc-s3
chmod +x ~/.local/bin/byoc-s3
```

Do not update the image during a test campaign. A new kit version gets a new image tag. To run another image, for example one you built yourself, set `BYOC_S3_IMAGE`. To use Podman when both are installed, set `BYOC_S3_RUNTIME=podman`.

Every command on this page starts with `byoc-s3`. The script passes its arguments to the tool unchanged. It also sets up the container:

- **Results.** It mounts the current folder, so results go to `reports/` in the folder where you run the command. Run it in the same folder every time.
- **Keys.** It passes the connection settings of [Step 1](#step-1-set-the-connection) from your environment, by name. Their values never appear on a command line.
- **Certificates.** It mounts a `--ca-bundle` file, even outside the current folder.
- **Owner.** The container runs as your user, so you own the results.
- **Network.** On Linux, the container uses the host network. At high request rates, the container network would cost processor time.
- **Sleep.** On macOS, it keeps the Mac awake for as long as the run lasts.

Inside the container, `localhost` is the container itself. On Linux this does not matter, because of the host network. On macOS, use `host.docker.internal` to reach a storage system that runs on the Mac.

## Choose the test machines

The test machine must send the whole load without becoming the limit itself. Otherwise the report measures the machine, not the storage. Each machine needs:

| Item | Requirement |
|---|---|
| Count | 1 required. 2 recommended, on different hosts and different uplinks. Never more than 2. |
| CPU | 16 vCPUs (virtual CPUs), x86-64 with AES-NI or ARM64 with cryptography extensions |
| Memory | 32 GB |
| Network | 10 GbE, used only by the test |
| Disk | 100 GB free |
| Operating system | 64-bit Linux, or macOS with a container VM of the same size |
| Distance to the storage | Same site, a round trip of 10 ms or less. 1 ms or less is better. |
| Path to the storage | No proxy, no NAT gateway, no TLS inspection |

[The test environment](synthetic_test_environment.md) explains each requirement, the limits of the machine (open files, connections, ports), the ideal storage side, and the diagrams of both tiers.

### Check the test machine

The machine must also be close to the storage. Every request waits for the network at least once, and a new HTTPS connection waits two or three times. The AWS figures come from a machine about 1 ms from AWS S3. The synthetic test checks the machine first, in a few seconds. To check a machine before you start, use the same connection settings:

```bash
byoc-s3 check-machine --tier 10TB --run-dir reports/machine-check
```

It prints what it found, and what the tier needs:

```text
Cores: 32 (the 10TB tier needs 16)
Memory: 124.4 GB (the 10TB tier needs 32 GB)
Free disk: 61.2 GB (the 10TB tier needs 100 GB)
Open files: 524,288 (the run needs about 150,000)
Network round trip to s3.example.com: 0.6 ms at best, 0.9 ms median (limit 10 ms)
```

- **Cores and memory** are the ones the container may use, not only the host's. On macOS, these are the values of the Docker Desktop or Rancher Desktop virtual machine.
- **The network round trip** is the time to open a new TCP connection to the storage. The storage software takes no part in it, so it shows the network's share of every request. The check opens 20 connections and keeps the fastest.
- **Network bandwidth** is not checked here. Stage S0 of the test measures the path ceiling, and stops the test if the network card is slower than 10 GbE.

The check only warns. The test continues on any machine, and the report shows each warning at the top.

## Permissions

The keys need these S3 permissions. Object permissions can be limited to the `qwcert/` folder, where every test object lives. On AWS, this is the IAM policy:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:ListBucketMultipartUploads",
        "s3:ListBucketVersions",
        "s3:GetBucketVersioning"
      ],
      "Resource": "arn:aws:s3:::your-test-bucket"
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:DeleteObjectVersion",
        "s3:AbortMultipartUpload"
      ],
      "Resource": "arn:aws:s3:::your-test-bucket/qwcert/*"
    }
  ]
}
```

Without `s3:ListBucketMultipartUploads`, the test still runs, and cleanup still deletes every object. Cleanup only cannot check for unfinished multipart uploads, and says so. Add `s3:CreateBucket` only if the bucket does not exist yet.

Most S3-compatible storage systems use the same permission names in their own access policies.

## Set the connection

Put these lines in a file, for example `vendor.env`:

```bash
export QW_S3_ENDPOINT=https://s3.example.com
export QW_S3_BUCKET=my-test-bucket
export QW_S3_ACCESS_KEY=...
export QW_S3_SECRET_KEY=...
export QW_S3_REGION=us-east-1
```

Then load it in your shell:

```bash
source vendor.env
```

### Where the keys come from

The tool looks for keys in this order, and uses the first it finds:

1. The `--access-key` and `--secret-key` flags.
2. `$QW_S3_ACCESS_KEY` and `$QW_S3_SECRET_KEY`.
3. `$AWS_ACCESS_KEY_ID` and `$AWS_SECRET_ACCESS_KEY`.

If your shell already has AWS keys from another tool, the run can use them by mistake. Every run therefore prints where its keys came from, before it sends any request:

```text
Endpoint under test: keys from $AWS_ACCESS_KEY_ID, access key AKIA…
```

If that line names the wrong source, set `QW_S3_ACCESS_KEY` and `QW_S3_SECRET_KEY`. They win over the AWS variables.

Temporary keys start with `ASIA`. They only work together with a session token. Set `$AWS_SESSION_TOKEN`, or pass `--session-token`.

### Use a private certificate authority

On-premises storage often uses a certificate from a private certificate authority (CA). The tool then needs a file with that authority's certificate, in PEM format. Give it in one of two ways:

- the `--ca-bundle` option, for example `--ca-bundle /home/me/certs/ca-bundle.pem`;
- or a line in your connection file: `export QW_S3_CA_BUNDLE=/home/me/certs/ca-bundle.pem`. The tool also reads `$AWS_CA_BUNDLE` when `$QW_S3_CA_BUNDLE` is not set.

The tool runs in a container, so the path must be one the container can see:

- **A full path**, starting with `/`, works anywhere. `byoc-s3` mounts the file into the container, read-only.
- **A relative path** works only inside the current folder, for example `certs/ca-bundle.pem`. `byoc-s3` mounts the current folder.
- **A path out of the current folder**, such as `../ca-bundle.pem`, does not work. Use the full path instead.

The file replaces the authorities the tool trusts by default. It does not add to them. A file with only your private authority is enough for your storage. Include the whole chain: the root authority and every intermediate authority between it and the storage certificate.

The certificate must name the address in `QW_S3_ENDPOINT`. If you connect by host name, that name must be in the certificate. If you connect by IP address, the certificate needs that address as a subject alternative name (SAN).

Check the certificate before a run. It takes a few seconds:

```bash
curl --cacert /home/me/certs/ca-bundle.pem https://s3.example.com/
```

- An XML answer, such as `AccessDenied`, means the certificate is trusted. The tool will connect.
- A certificate error means the file lacks an authority of the chain, or the certificate does not name the address. Fix it before you start a run.

The test always checks the certificate. Use `--ca-bundle`. The option `--insecure-skip-tls-verify` is refused, because the load engine always verifies the certificate.

## Check the connection

Run this first, every time. It proves the keys, the bucket and the address work, before you start a long test. It runs the compatibility check, which writes a few small objects, and then you delete them:

```bash
byoc-s3 compat --run-dir reports/compat-check
byoc-s3 cleanup --run-dir reports/compat-check
```

The first command prints the storage settings that work for your store, and writes `compat.md` in the run directory. This is not a result of the test. The synthetic test runs the same check by itself, at its start.

## Keep the machine awake

A long run stops being a test of the storage if the test machine sleeps. On a Mac, `byoc-s3` keeps the machine awake by itself while a run is going. Keep the lid open, though: closing it can still put a MacBook to sleep. On other systems, make sure the machine cannot sleep or suspend during the run.

If the machine does stop, the report says so at the top, and leaves that time out of the results.

## Measure AWS S3 and Google Cloud Storage first

The pass limits compare your storage with the two hyperscalers. A limit is 1.10 times the worst p99 latency of the two at the same step.

The release holds baselines that were measured on 2026-11-25 and 2026-11-26. They are in `baselines/`, and `baselines/README.md` says what each file holds. Pass every file with `--baseline`. You can use them as they are.

To measure them again, run the same stages against each hyperscaler, from a machine in the same region as the storage. Set the connection variables to the bucket and the keys of that provider. Google Cloud Storage uses its S3-compatible API with HMAC keys. Use its plain HTTP endpoint for the baseline: over HTTPS, Google negotiates HTTP/2, which puts every request on one connection, and the run then measures that connection (about 850 GETs per second), not the storage. Each run writes a baseline file in its run directory. `infra/baseline-cloud/README.md` explains how the release baselines were made, with the code that builds the machines. Measure them again every six months.

```bash
byoc-s3 synthetic --baseline-provider aws --region us-east-1 --runner-location m5a.8xlarge --run-dir reports/aws-baseline
byoc-s3 synthetic --baseline-provider gcs --endpoint http://storage.googleapis.com --region us-central1 --runner-location n2-standard-16 --run-dir reports/gcs-baseline
```

## Declare your storage

Before the run, write what you know about the storage system in a file. The projection uses these values. A value you leave out makes its result not verified.

```yaml
nodes: 6                       # front-end (S3) nodes
node_line_rate_gbit: 10        # network speed of one node
load_balancer: none            # or {model: "...", capacity_mb_s: 12000}
drives: {count: 72, class: HDD, raw_capacity_tb: 800}   # class: HDD, SSD or NVMe
protection: "erasure coding 8+3"
ram_cache_gb: 0
ssd_cache_gb: 0
software_version: "1.2.3"
```

## Run the test

### With one client

```bash
byoc-s3 synthetic --declared declared.yaml --node-address 10.0.0.11 --baseline reports/aws-baseline/baseline-aws.json --baseline reports/gcs-baseline/baseline-gcs.json --run-dir reports/synthetic
```

`--node-address` is the address of one front-end node. Stage S5 sends its requests to that node only, and keeps the normal host name. Without it, the projection is not verified. If the storage has no load balancer, add `--node-addresses` with the address of every node, so the test spreads its connections over all of them.

The command checks the machine, runs the compatibility and concurrency checks, then stages S0 to S7, then writes the report. It deletes every object it wrote, unless you add `--keep-objects`.

### For a store built for 10 TB/day

Some stores are built for 10 TB/day only. Do not test them above that. Add `--max-tier 10TB`: stage S3 stops at the peak of the tier (9,000 GETs per second), the soak runs at 10 TB/day, and the report shows that tier alone.

```bash
byoc-s3 synthetic --max-tier 10TB --declared declared.yaml --node-address 10.0.0.11 --baseline reports/aws-baseline/baseline-aws.json --baseline reports/gcs-baseline/baseline-gcs.json --run-dir reports/synthetic-10tb
```

The default steps of S3 are then 2,600, 6,250 and 9,000 GETs per second. To measure the margin above the peak, give your own steps, for example `--s3-rates 2600,6250,9000,10800`. Each step takes 10 minutes.

### Repeat only some stages

A store may break a limit in one stage. You can repeat only that stage, and keep the rest of the first run. The stages need the data set, so a repeat always includes S0 and S1. The objects of the first run were deleted at its end, so S1 builds the data set again, which takes about an hour.

Wait a few hours after a large delete before you repeat. A store may run background cleanup for hours, and a run that starts right after a delete can be slow. A quick check of the store is a run with a smaller data set, for example the profile of the infrastructure folder with 880 objects and `--s4-rates 265,530`.

Run the stages you need. Add `--run-all-steps`, so the steps go on after a failure and show the whole curve. A step that the client limited still stops them.

```bash
byoc-s3 synthetic --max-tier 10TB --only s0,s1,s4,s5 --run-all-steps --node-address 10.0.0.11 --run-dir reports/synthetic-10tb-s4
```

Then build the report from the first run, with the new stages in place of the old ones:

```bash
byoc-s3 synthetic-report --run-dir reports/synthetic-10tb --replace-from reports/synthetic-10tb-s4 --replace-stages s4,s5 --baseline reports/aws-baseline/baseline-aws.json --baseline reports/gcs-baseline/baseline-gcs.json
```

The report uses the new stages. It keeps the old ones in a section named "Earlier attempts of repeated stages", graded the same way, so nothing is hidden. Both runs must use the same profile.

Do not run a repeat while another test loads the same store. Both would change each other's latencies.

### With two clients

Both clients use the same bucket. Build the data set first. Each client writes half of it:

```bash
byoc-s3 synthetic --phase build --clients 2 --client-index 0 --run-dir reports/synthetic
byoc-s3 synthetic --phase build --clients 2 --client-index 1 --run-dir reports/synthetic-2 --keep-objects
```

Then choose one Unix time a few minutes ahead. Start the measurement on both clients with the same `--soak-start-at`. The second client needs `--soak-tier`, the tier of the soak:

```bash
byoc-s3 synthetic --phase measure --clients 2 --client-index 0 --soak-start-at 1795700000 --second-run-dir reports/synthetic-2 --declared declared.yaml --node-address 10.0.0.11 --baseline reports/aws-baseline/baseline-aws.json --baseline reports/gcs-baseline/baseline-gcs.json --run-dir reports/synthetic
byoc-s3 synthetic --phase measure --clients 2 --client-index 1 --soak-start-at 1795700000 --soak-tier 100TB --run-dir reports/synthetic-2
```

### The stages

| Stage | What it does | Time |
|---|---|---|
| S0 pre-flight | Checks the round trip, the network card and the CPU. Measures the path ceiling with large reads. It stops the test if the card is slower than 10 GbE. | 10 min |
| S1 build | Writes the search data set: 17,600 objects of 256 MB. | 1.2 to 3 hours |
| S2 cold probe | Reads ranges that no read used before, at 1,000 GETs per second. Information only. | 5 min |
| S3 request-rate steps | Search reads at 2,600, 6,250, 12,500, 18,750 and 25,000 GETs per second, then 6,250 more per step. The 10 TB/day ingestion runs in the background. | 60 to 80 min |
| S4 throughput steps | Large reads at 265, 530, 795 and 1,060 MB/s for one client. Each step is a burst of 60 seconds. | 4 min |
| S5 node probe | The two top steps of S4 through one node. | 2 min |
| S6 tier soak | Search, ingestion, merges, deletes and consistency probes at the rate of the highest tier that passed S3. | 60 min, or 90 min for 100 TB/day with one client |
| S7 ingestion peak | Indexer writes at the peak ratio, with the search base. 10 TB/day only. | 15 min |

After each step of S3 and S4, the test checks the pass limits. It stops the steps when a limit breaks, or when the client becomes the limit. A step where the client was the limit is not a storage result.

The steps of S4 and S5 are bursts, not long loads. A searcher burst in BYOC lasts 4 seconds at the median and 44 seconds at the longest, so each step lasts 60 seconds. Change this with `--burst-step-seconds`. To run only some rates, use `--s4-rates`, for example `--s4-rates 265,530`. The steps are named `s4-burst-265` and so on. A baseline with older step names gives no limit for them.

### What cleanup deletes

Every object a run writes goes into the run's own folder in the bucket: `qwcert/<run id>/`. Cleanup deletes only that folder. It never deletes the bucket, and it never touches other data in it, so you can test in a bucket that also holds other data.

Cleanup removes the objects and any unfinished multipart uploads, and old versions if the bucket keeps versions. It runs after the report, and also when the test stopped early. It saves what it did in `cleanup.json`. To delete the objects of an earlier run, give its directory to `cleanup`:

```bash
byoc-s3 cleanup --run-dir reports/synthetic
```

To keep the objects, for example to inspect them, add `--keep-objects`.

## Read the report

Open `synthetic-report.html` in the run directory. The same report is in Markdown and JSON. [Read the report](read_the_report.md) explains each section.

To build the report again, for example after you add a baseline or a declared file, run:

```bash
byoc-s3 synthetic-report --run-dir reports/synthetic --declared declared.yaml --baseline reports/aws-baseline/baseline-aws.json --baseline reports/gcs-baseline/baseline-gcs.json
```

## What lands in the run directory

```text
manifest.json              what ran, when, with which settings, and the machine check
compat.json, .md           the settings tried, and the ones picked
fanout.json                read concurrency measurements
put-fanout.json            write concurrency measurements
synthetic.json             the results of every stage
synthetic/                 the result rows of each stage
synthetic-report.html, .json, .md   the report
cleanup.json               what cleanup deleted, and anything it could not
```

## When something goes wrong

| Message | What to do |
|---|---|
| `Missing connection settings` | Load your environment file, or pass the flags. The message names each missing variable. |
| `--access-key is empty` | The shell variable you passed is not set. Check it with `echo`. |
| `Could not connect to the endpoint, so no check ran` | Nothing was tested. Read the "Likely cause" line under the message. |
| `SignatureDoesNotMatch` | The secret key does not belong to the access key. Check the "keys from" line at the start of the run. |
| `InvalidToken` or `ExpiredToken` | Temporary keys need a valid session token. See [Where the keys come from](#where-the-keys-come-from). |
| `SSLError` or `CERTIFICATE_VERIFY_FAILED` | Pass `--ca-bundle` with the full path of your authority's certificate. See [Use a private certificate authority](#use-a-private-certificate-authority). |
| `No flavor passed every compatibility check` | The tool connected, but no known settings work. Open `compat.md` in the run directory to see which check failed. |
| `The synthetic test needs the Rust load engine` | Only when you run from source. Build the engine. See [Run from source](#run-from-source). |
| `Name or service not known`, or no connection to `localhost` | On macOS, use `host.docker.internal` instead of `localhost`. If the storage system has no host name for each bucket, the compatibility step picks settings with path-style addresses. |
| `The test machine is N ms from the storage` (in the report) | The machine is far from the storage, so response times include network time. Run from a machine in the same data center or region. |
| `The test machine is smaller than recommended` (in the report) | Use a bigger machine. See [Choose the test machines](#choose-the-test-machines). |
| `Too many open files`, or `This machine ran out of open files` | A limit of your machine, not of the storage. The engine raises it by itself where it can. If it cannot, run the `ulimit -n` command the message shows, and start again. |
| Many errors such as `throughput of 0 B/s` at a high rate | The store stopped answering and requests piled up. Check that nothing else loads the store, and that a large delete did not just finish. Wait, and repeat the stage. |
| `Stage ... already exists` | Each step runs once per directory. Use a new `--run-dir`. |
| `This run is active or was interrupted` | A previous run stopped early. Start a new directory. |

## Run from source

Use this to change the tool, or where you cannot run containers. You need Python 3.9 or later, and Rust from [rustup.rs](https://rustup.rs) for the load engine.

```bash
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt
cargo build --release --manifest-path loadgen/Cargo.toml
```

Then type `python run_validation.py` wherever this page says `byoc-s3`, for example:

```bash
python run_validation.py compat --run-dir reports/compat-check
```

The load engine in `loadgen/` sends the load. One Python process cannot: it runs on one core at a time, and it slows every request it sends. The test does not run without the engine. Build it again after you update the tool.

## Build the image

The image holds Python, its packages, the tool and the load engine. To build it for this machine only, under the published name, so that `byoc-s3` runs your build:

```bash
docker build -t ghcr.io/juanbrny/byoc-s3-validation .
```

To publish a new version for both `linux/amd64` and `linux/arm64`, log in to the GitHub container registry with a token that has the `write:packages` scope, then build with `buildx` and push. `SOURCE_COMMIT` goes into every run record, because the image has no git. Each version gets two tags: `latest`, which `byoc-s3` runs, and its commit, which never changes:

```bash
docker login ghcr.io -u <github-user>
docker buildx build --platform linux/amd64,linux/arm64 --build-arg SOURCE_COMMIT=$(git rev-parse HEAD) -t ghcr.io/juanbrny/byoc-s3-validation:latest -t ghcr.io/juanbrny/byoc-s3-validation:$(git describe --tags --exact-match) -t ghcr.io/juanbrny/byoc-s3-validation:$(git rev-parse --short HEAD) --push .
```

Publish only from a commit that is pushed and that carries a release tag, such as `v2.0.0`. Every image and every other artifact uses that tag, so a run record points to one version of the tool. `git describe --tags --exact-match` fails on a commit without a tag, which stops a build by mistake.

The load engine compiles on the build machine's own architecture for each target, so the build takes a few minutes for each platform.
