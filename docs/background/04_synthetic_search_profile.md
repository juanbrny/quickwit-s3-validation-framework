# Synthetic test: the demand profile and the request generators

The synthetic test checks whether an object store can serve the S3 request pattern of Datadog BYOC Logs (BYOC) at a tier. It never sends more load than two 10 GbE (Gigabit Ethernet) clients can carry. It measures what fits, and it projects the rest.

This note explains how the test is built: the profile, the data set builder, the request and ingestion generators, the scheduler, the stage runner, the node probe, the projection and report, and the baselines. The commands are in [Run a validation](../run_a_validation.md).

## The profile

`config/search_profiles/search-profile-v1.yaml` holds the demand of the 10 TB/day and 100 TB/day tiers. It is the only source of these numbers. `src/search_profile.py` loads it and checks that its numbers agree with each other. For example, 1.3 PUTs per second of 24 MB must give about 30 MB/s.

The profile holds aggregated numbers only. A change to a value needs a new profile version, and a note on why it changed.

- Request, average and ingestion values include the 1.25 safety margin.
- Burst values equal the searcher count × 1,060 MB/s. They take no margin.
- MB and TB are decimal. Sizes in the file are in bytes.

The engine never reads the file. Python sends the section of one tier on standard input, in `mode: plan`, `build` or `ingest`.

## The data sets

The test stores 5 TB at most.

- **Search data set:** 17,600 objects of 256 MB, about 4.5 TB, over 64 key prefixes. The build writes it once.
- **Ingestion space:** at most 0.49 TB, so the total stays under 5 TB.
- **Logical catalogue:** the data set that the tier would store. It is 1,562 splits of 4 GB at 10 TB/day, and 15,625 at 100 TB/day. It exists only as split sizes and time ranges.

A query window selects the logical splits that overlap it. This is the fan-out. The time range of each split is tuned once, so that the mean fan-out equals the target of the tier: 70 or 650 splits per query. The tuning uses a fixed seed.

A hash maps each logical read (split, offset) to a physical object and offset, aligned to 4 KB. The same logical read always gives the same physical read.

## The request generator

A query has a family, a window, a set of targeted splits and a set of searched splits.

- About 60% of the targeted splits are searched.
- Each searched split gets 9 ± 2 range reads.
- A read is small (about 28 KB) or large (about 1 MB). The base mix has 1% large reads. The burst mix has 50%.
- Aggregation queries create most of the large reads. The other families take the rest, so each mix keeps its share.

The generator uses a seed. The same seed gives the same queries. The `plan` mode generates queries and compares the mix with the profile. The tolerance is 20%.

## The ingestion generator

The workers are the indexers, the merges and the garbage collector of the original workload. Their sizes and rates now come from the profile.

- Indexer writes are single PUTs of about 24 MB.
- Merge reads are full GETs of about 75 MB.
- Merge writes are multipart PUTs of about 0.8 GB.
- Deletes are bulk `DeleteObjects` requests. The engine deletes each object 60 seconds after it writes it. The limit is 5 minutes.

The profile gives request statistics, not a conserved flow of bytes. Indexer PUTs average 24 MB and merge PUTs average 0.8 GB. So merges cannot read back what the engine wrote and still average 75 MB per GET.

The engine therefore writes a read pool of 75 MB objects once, before the measured load. Merge reads pick objects from the pool. The pool counts against the ingestion space, and its writes go to `build.jsonl`, not to the measured rows.

The engine refuses a write that would pass the ingestion space, and it counts the refusal in the summary.

BYOC splits a multipart upload into parts of 5 GiB. A merge output of 0.8 GB is therefore one part, and the multipart path (create, one part, complete) still runs.

## The scheduler

A step sends the search load of one mix at a target rate. It is open loop: requests start on schedule, whether or not earlier requests have finished. A slow store then shows as high latency and missed keep-up, never as a lower load.

- The target is a GET rate (base steps) or a bandwidth in MB/s (burst steps).
- The scheduler keeps a running count of reads that are due. It starts whole queries until the count is paid, so the average rate is exact and each query still sends all its reads at once.
- The engine keeps per-second totals, latency histograms with buckets 1.5% wide, and a 1% sample of the raw requests. It does not write one row per request, because a step can send 15 million.
- A monitor records the CPU, the receive rate and the send rate of the client every second.

After each step, the engine prints the step statistics and waits for one line on standard input. Python applies the pass limits and answers continue or stop. The pass rules therefore have one implementation, in `src/synthetic_pass.py`. The report uses the same functions.

## The stages

`src/synthetic_stages.py` chains the engine modes into stages S0 to S7. Each stage writes its own folder under `synthetic/` in the run directory, and `synthetic.json` holds the results.

- **S3 steps use two fan-outs.** A rate up to 2,900 GETs per second uses the 10 TB/day fan-out, about 8 queries per second. A higher rate uses the 100 TB/day fan-out.
- **The soak tier** is the highest tier whose base rate passed S3. A soak at a tier also covers every lower tier.
- **Two clients** follow the roles of the architecture. The second client runs S0, its half of S1, and its part of the soak. Both start the soak at the same Unix time.
- **At 100 TB/day**, the writes need 1,310 MB/s and one client sends 1,060. The engine scales the writes to what the client sends, and the report projects the rest.
- **S4 and S5 steps are bursts.** Each step lasts 60 seconds, not 10 minutes, as the first version of the test had it. In a BYOC lab run, searcher bursts lasted 4 seconds at the median and 44 seconds at the longest. A 10-minute step at 795 MB/s never happens in production. The first clean run on a vendor lab used 10-minute steps and failed S4. The burst steps have their own names (`s4-burst-265`), so a baseline measured with the old steps gives no limit for them until it is measured again.
- **The burst check is information only.** It needs the network of every searcher at once, so its limit is the network bandwidth and the number of servers. One 10 GbE client cannot send a burst, so the report projects it. A projection that depends on declared values never decides the result. If the node probe only reached the limit of the client, the node limit is a range, and the check is NOT VERIFIED unless the top of the range is also too low. [The test environment](../synthetic_test_environment.md) describes the ideal clients and store.
- **The node probe** sends every connection to one node address and keeps the host name, so the certificate and the signature stay valid. With several addresses, it takes them in turn.

## The pass limits

One rule applies to every operation.

- **Latency:** the p99 at each step is at most 1.10 times the worst hyperscaler p99 at that step.
- **Errors:** at most 0.1% after retries.
- **Throttling:** at most 1% in a 60-second window.
- **Keep-up:** at least 95% of the target in every complete 60-second window.
- **Consistency:** every read, list and delete after write appears within 30 seconds.

A step counts as a storage result only if the client CPU stays at or below 80%, and the receive and send rates stay at or below 1,060 MB/s. Otherwise the step is client-limited, and it is neither a pass nor a fail.

The runner grades each step with the baselines it has, to decide whether to continue. The report grades the recorded p99 values again with the baselines it is given. A baseline that arrives later still counts, and a report without baselines cannot say FIT.

## The projection and the report

The node limit is the lower of the throughput of one node (stage S5) and 85% of its line rate. The nodes needed are the demand divided by the node limit, rounded up, plus one node for a node failure. The read demand is the search burst plus the merge reads. The report prints its assumptions with every projection.

Each tier gets one result: FIT, NO FIT or NOT VERIFIED. The report also shows five flags: cache-assisted, short-stroke, client-limited, backend-risk and burst-risk. Flags never change the result. The code is in `src/synthetic_report.py`.

## The baselines

A baseline is the same stages run against AWS S3 or Google Cloud Storage, without the node probe. Its file holds the p99 of each operation at each step. The vendor limits use only the steps that every baseline ran. Google Cloud Storage uses its S3-compatible API, and the framework falls back to single deletes if it lacks bulk deletes. The code is in `src/synthetic_baseline.py`.

## What the first runs on real storage showed

The test ran on AWS S3 and Google Cloud Storage before any vendor ran it. Mock storage hid six problems. Each has a fix and a test.

- **Checksum header.** With the `crc32c` flavor, a single PUT carried the algorithm name without the checksum value. AWS S3 refused it. The engine now has the SDK compute the checksum for that flavor.
- **Open connections.** The engine held up to 200,000 requests open at once. A BYOC searcher sends at most 10,000 requests at once (`QW_S3_MAX_CONCURRENCY`). The engine now caps its requests at 10,000 for each searcher: 30,000 at 10 TB/day, 70,000 at 100 TB/day, and 10,000 for one client playing one searcher.
- **DNS lookups.** At 18,000 requests per second, each new connection needs a lookup, and the resolver of a cloud network refuses lookups above about 1,000 per second. A BYOC node in Kubernetes uses a caching DNS service. The engine now keeps each answer for 30 seconds.
- **HTTP/2 on Google Cloud.** Over HTTPS, Google negotiates HTTP/2. All requests then share one connection with about 100 streams, and the run capped at about 850 GETs per second, whatever the store could serve. Google also closed connections for too many stream resets. The baseline uses the plain HTTP endpoint, with one connection for each request, as AWS S3 and most on-premises stores do.
- **Slow operations and the 60-second window.** A merge write runs 0.13 times per second, so a 60-second window holds 7 or 8 of them. A window with 7 is 90% of the target, so even a perfect store failed the 95% rule. A window now holds at least 40 expected operations: 60 seconds for fast operations, about 5 minutes for merge writes. This changes the architecture text, which says every 60-second window. The owner must approve it.
- **Flavors with no multipart upload.** The Google Cloud flavor sends a merge write as one PUT of 0.8 GB. Grading by request type compared nothing with it, and mixed it with the 24 MB indexer PUTs. Ingestion is now graded by role: indexer write, merge write, merge read and delete.

Two facts about the baseline machines:

- **A merge write is one stream.** BYOC splits an upload into parts of 5 GiB, so a merge output of 0.8 GB is one part. Its p99 on AWS S3 is about 10 seconds, from the speed of one stream.
- **The machines are faster than 10 GbE.** The AWS and Google Cloud machines read more than 1,060 MB/s. The steps never ask for more than the 10 GbE payload, and a step that receives more is marked client-limited.

## Assumptions to confirm

- **Query windows:** the sources hold no production window data. The window mix in the profile is an assumption. The split time ranges are tuned to the fan-out target, so the mix decides only how fan-out varies between queries.
- **Aggregation weight:** the profile says aggregation queries create most large reads, but gives no number. The weight of 4 is an assumption. It gives about 80% of the large reads in the base mix.
- **Read pool:** the merge input rule above is a choice. The specification says merges read recently written objects. A fresh object for each read would add up to 1,000 MB/s of writes at 100 TB/day, above what one client sends.
- **Searcher bursts:** the second client sends bursts of 30 seconds every 5 minutes. The sources hold no burst length.
- **Soak coverage:** a soak at a tier also covers every lower tier.
- **Hyperscaler runs:** the baseline runs use one client. The architecture allows more clients to extend the curve, but the pass limits use only the common steps.
