# Measurement policy

This page holds the exact rules and numbers of the synthetic test, for reviewers. [What this tool measures](what_this_measures.md) explains the test in plain words. A change to a rule or a number needs the approval of the owner and a new version of the profile or of this page.

## What decides a result

This is a synthetic test, not a formal certification. The checks that decide the result of a tier are listed in [What this tool measures](what_this_measures.md#the-checks). The burst check is information only. Python grades every step and every check. The load engine measures and never grades.

Missing evidence is NOT VERIFIED, never FIT. A check that the tool cannot measure is never a deciding check. It is listed as tested at a later stage.

## The demand profile

The file `config/search_profiles/search-profile-v1.yaml` holds the demand of both tiers. `src/search_profile.py` checks that its numbers agree with each other. The test code never holds a demand number of its own. A change to a value needs a new profile version. A baseline measured with one profile version cannot be used with another.

| Rule | Value |
|---|---|
| Safety margin | 1.25 on request, average and ingestion values. Burst values take no margin. |
| Burst bandwidth | The number of searchers times 1,060 MB/s, the payload of one 10 GbE link (85% of line rate). |
| Search data set | 17,600 objects of 256 MB over 64 key prefixes, about 4.5 TB |
| Ingestion space | At most 0.5 TB. Objects live 60 seconds, and are deleted at most 5 minutes after last use. |
| Total storage | At most 5 TB at any time |
| Base read mix | 1% large reads (about 1 MB), about 38 KB per GET |
| Burst read mix | 50% large reads, about 0.5 MB per GET |
| Indexer PUT | About 24 MB, one PUT, below the multipart threshold of 128 MiB |
| Merge PUT | About 0.8 GB, multipart |
| Merge GET | About 75 MB, full object |
| Burst step | 60 seconds (S4 and S5). BYOC bursts last 4 seconds at the median and 44 seconds at the longest. |

## Pass limits

One rule applies to every operation: small and large range reads, full reads of merges, PUTs, multipart PUTs and deletes.

| Rule | Limit |
|---|---|
| Latency | At each step, the p99 is at most 1.10 times the worst p99 of AWS S3 and Google Cloud Storage at that step |
| Errors | At most 0.1% of requests fail after retries |
| Throttling | At most 1% of requests throttled, sustained |
| Keep-up | At least 95% of the target rate in every complete window of 60 seconds, for search GETs, ingestion writes and merge reads |
| Consistency | Every read, list and delete after a write appears within 30 seconds |

- **Retries and throttling:** each request gets at most 3 attempts, as in BYOC. A throttled answer is `503 SlowDown` (AWS S3) or `429 TooManyRequests` (for example Oracle Cloud Infrastructure (OCI) Object Storage). The test retries both, as BYOC does from version 0.1.38, and counts both as throttling. It also sends a GET again when its body fails partway, as BYOC does from the same version.
- **Windows:** a window holds at least 40 expected operations. A slow operation, such as a merge write, uses a longer window.
- **Samples:** a step with fewer than 100 requests of an operation gives no p99 for that operation. Its latency is not verified.
- **Missing baseline:** a step that a provider did not run gives no limit. The latency of that step is not verified. The limits use only the steps that a baseline ran.
- **Roles:** the report grades ingestion by what an operation does: indexer PUT, merge PUT, merge GET and delete. A store without multipart upload or bulk delete is graded the same way.
- **The first step at or above the demand decides a rate check.** A later step never replaces it.
- **Hyperscalers:** the limit uses the worst p99 of each provider. A provider with several baseline files gives its worst value at a step.

## Validity rules

A step is a storage result only if all of these hold:

- Client CPU stays at or below 80%.
- Client receive and client send stay at or below 1,060 MB/s (2% tolerance).
- The engine starts its requests on schedule: the p99 start delay is at most 0.25 seconds.

Otherwise the step is client-limited. It is not a storage result, and it stops the steps of its stage, because a higher rate would be limited by the client too. If a client card is slower than 10 GbE, the test stops at S0.

A pause of the test machine is never the fault of the storage. The report leaves paused time out of every rate and latency.

## The stages and their stop rules

The stages S0 to S7 are listed in [What this tool measures](what_this_measures.md#what-the-test-does). The stop rule of S3 and S4: stop the steps when a pass limit breaks, or when the client becomes the limit. `--run-all-steps` keeps stepping after a failure, to show the whole curve.

- **S3:** the steps are 2,600, 6,250, 12,500, 18,750 and 25,000 GETs per second, then 6,250 more per step. With `--max-tier 10TB`, they end at the peak of the tier, 9,000.
- **S4:** the steps are 265, 530, 795 and 1,060 MB/s, each a burst of 60 seconds.
- **S6:** the soak runs at the highest tier whose base rate passed S3. A soak at a tier also covers every lower tier. 60 minutes, or two parts of 45 minutes at 100 TB/day with one client.
- **S7:** 10 TB/day only. Indexer writes at 3.5 times the average, merges at their average rate, with the search base, for 15 minutes.

## Projection

| Input | Source |
|---|---|
| Throughput of one node | Measured in S5. It is a lower limit if the client was the limit. |
| Number of nodes, node line rate, load balancer | Declared by the vendor |
| Drives: count and class | Declared by the vendor |

| Constant | Value |
|---|---|
| Usable payload of a link | 85% of line rate |
| Large random reads per drive | HDD 60 MB/s, SSD 300 MB/s, NVMe 1,000 MB/s |

- **Node limit** = the lower of the throughput of one node and 85% of the declared line rate.
- **Read demand** = search burst bandwidth plus merge reads.
- **Nodes needed** = read demand divided by the node limit, rounded up, plus one node for a node failure.
- **Projected fit:** the store has at least the nodes needed, and the load balancer carries at least the read demand.
- **A floor from S5:** if the client was the limit in S5, the node limit is a range, from the measured value up to 85% of the declared line rate. A check that fits at the floor is a fit. A check that does not fit even at the top is a NO FIT. Otherwise it is NOT VERIFIED.
- **Backend estimate** = drive count times the value per drive. If it is below the read demand, the report shows a Backend-risk flag.

## Baselines

A baseline is the same test run against a hyperscaler, from a client in the same region as the storage, without the node probe. It holds the p99 of each operation at each step. The release baselines are in `baselines/`. Measure them again every six months, or when a provider changes its service. The report warns when a baseline file is older than 183 days.

Google Cloud Storage uses its S3-compatible API with HMAC keys, and its plain HTTP endpoint, flavor `gcs`: no multipart upload and no bulk delete.

## Objects and cleanup

Every object that a run writes lives under `qwcert/<run id>/`. Cleanup lists that prefix and deletes what it finds: unfinished multipart uploads, the objects, and old versions. It never deletes the bucket, and never touches a key outside the prefix of the run. The prefix is checked twice: by the listing, and again before each delete.

## Compatibility and concurrency

The compatibility check tries each flavor in order and picks the first one that passes every S3 check. The concurrency sweeps decide on serialization, not on latency spread. The metric is the speedup: concurrency times median latency divided by the wall clock of the batch. It must stay at or above 2.0. The older efficiency ratio is information only: it falls with concurrency for every backend, and AWS S3 itself once scored 0.09.

## Words

The report uses these words: check, result, rule, information only.
