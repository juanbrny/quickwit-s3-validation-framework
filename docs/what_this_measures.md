# What this tool measures

## Introduction

The tool copies how Datadog BYOC Logs (BYOC) uses storage. It runs that traffic against your storage system. Then it tells you if BYOC would work well on it.

This is a synthetic test, not a formal certification. It tests everything it can with two client machines, and it projects the rest. Every value in the report has one label: **measured**, **projected** or **not verified**.

## Glossary

| Term | Meaning |
| --- | --- |
| BYOC | Datadog BYOC Logs: Datadog's log management that keeps your data in your own cloud account. It is built on the open-source Quickwit project, so these tests apply to Quickwit too. |
| S3 | Simple Storage Service. The storage interface BYOC uses. |
| Tier | The size of a BYOC deployment, in log volume per day. The test has two tiers: 10 TB/day and 100 TB/day. |
| Check | One question with a clear answer: pass, fail, not verified, or information only. |
| Result | The answer for one tier: FIT, NO FIT or NOT VERIFIED. |
| Rule | A number that a check must meet, for example "at most 0.1% errors". |
| Information only | A value that the report shows and explains, but that never changes the result. |
| p99 | The 99th percentile latency: 99 of 100 requests were faster. |
| Baseline | The p99 of AWS S3 and Google Cloud Storage at each step, measured with the same test. |
| Client | The test machine that sends the requests. |
| Node | A front-end server of the storage that answers S3 requests. |

## The questions

1. Does the storage serve the same kinds of S3 requests as BYOC: read sizes, key spread, indexer writes, merges and deletes?
2. Does it sustain the base search request rate of the tier, with acceptable latency?
3. Does it keep up with the ingestion of the tier, at the same time as search?
4. Can it feed one searcher at the full speed of a 10 GbE (gigabit Ethernet) link with large reads?
5. How many front-end nodes does it need for the full bandwidth of the tier?

The test does not answer how the BYOC software behaves, whether merges keep up over days, how the storage behaves with searchers faster than 10 GbE, how it behaves when almost full, or what full-scale throughput it reaches. The BYOC performance tests on real BYOC hardware cover those.

## The tiers

| | 10 TB/day | 100 TB/day |
|---|---|---|
| Base search rate | 2,600 GETs per second | 25,000 GETs per second |
| Average and burst read bandwidth | 220 and 3,180 MB/s | 2,700 and 7,420 MB/s |
| Ingestion writes | 130 MB/s | 1,310 MB/s |
| Merge reads | 100 MB/s | 1,010 MB/s |

The limits of the test are fixed: at most 2 clients at 10 GbE, at most 5 TB stored, one working day. A store is tested only at its own tier. A store built for 10 TB/day runs with `--max-tier 10TB`. The demand of each tier comes from production BYOC clusters. [The measurement policy](measurement_policy.md) lists the numbers.

## What the test does

The test runs these steps in order:

1. **Machine check.** Cores, memory, free disk, open files and the round trip to the storage. It warns, and never stops the test.
2. **Compatibility.** Tries known sets of storage settings, and picks the first one that passes every S3 check.
3. **Concurrency.** Sends growing groups of reads, and then of writes, at the same time. A store that serves them one at a time makes BYOC slow.
4. **Stages S0 to S7.**

| Stage | What it does |
|---|---|
| S0 pre-flight | Checks the network card and measures the path ceiling. |
| S1 build | Writes the search data set: 17,600 objects of 256 MB, about 4.5 TB. |
| S2 cold probe | Reads ranges that no read used before. Information only. |
| S3 request-rate steps | Search reads at growing GET rates, with the 10 TB/day ingestion in the background. |
| S4 throughput steps | Large reads in bursts of 60 seconds, at 265, 530, 795 and 1,060 MB/s. |
| S5 node probe | The two top steps of S4 through one node only. |
| S6 tier soak | Search, ingestion, merges, deletes and consistency probes for 60 minutes. |
| S7 ingestion peak | Indexer writes at the peak rate, with the search base. 10 TB/day only. |

5. **Report and cleanup.** The test writes the report, then deletes every object it wrote.

## The checks

| Check | Label | What it asks |
| --- | --- | --- |
| Base search request rate | Measured (S3) | Does the store serve the base GET rate within the pass limits? |
| Stability over 60 minutes | Measured (S6) | Does the soak stay within the pass limits? |
| Ingestion keep-up | Measured (S6) | Do indexer writes, merge reads and deletes keep up? |
| Latency of every operation | Measured (S3 and S6) | Is every p99 within 1.10 times the worst hyperscaler? |
| Consistency after write | Measured (S6) | Does every object appear within 30 seconds? |
| Compatibility and concurrency | Measured | Do the S3 checks pass, and do the sweeps stay concurrent? |
| One searcher at line rate | Measured (S4) | Does one client receive 1,060 MB/s within the pass limits? |
| Average search read bandwidth | Measured at 10 TB/day (S4). Projected at 100 TB/day. | Does the store serve the average bandwidth? |
| Ingestion peak | Measured at 10 TB/day (S7). Projected at 100 TB/day. | Do indexer writes keep up at the peak? |
| Burst search read bandwidth | Projected. **Information only.** | How many nodes does the full burst need? |

**Why the burst check is information only.** A burst needs the network of every searcher at once. Its limit is the network bandwidth and the number of servers. Drive type, RAM and CPU speed matter much less, because the network is the limit. One 10 GbE client cannot send a burst, so the report projects it from the node probe and from the values that the vendor declares. A projection that depends on declared values cannot decide a result. If the burst does not fit even at the top of the node limit range, the report shows a Burst-risk flag.

## The results

Each tier gets one result:

- **FIT:** every deciding check passes.
- **NO FIT:** a measured check fails, or a projected check that decides does not fit. The report names the check.
- **NOT VERIFIED:** the measured checks pass, but a deciding check lacks evidence. For example, the vendor gave no baseline.

Missing evidence is never FIT. A result is a synthetic result: it shows whether the tested storage can serve the traffic of BYOC, and it does not replace the BYOC performance tests.

## Flags

A flag is always shown, and it never changes the result. It tells you how to read it.

- **Cache-assisted:** the declared RAM cache is more than one third of the data set, or the SSD cache holds all of it. Reads may come from the cache more often than in production.
- **Short-stroke:** hard disk storage, with the data set below 10% of the raw capacity. The request-rate result is optimistic.
- **Client-limited:** a step was limited by the client, not by the store. It is not a storage result.
- **Backend-risk:** the drives give less read speed than the read demand.
- **Burst-risk:** the burst projection does not fit, even at the top of the node limit range.

## Tested at a later stage

The test does not decide these items, because it cannot measure them. The BYOC performance tests cover them.

- Merge backlog and full-size merges.
- The behavior of a searcher faster than 10 GbE.
- Full-scale throughput at 100 TB/day.
- Behavior of the store when almost full.
