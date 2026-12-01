# Synthetic test: architecture and fixed boundaries

Status: released with version 2.0.0. Owner: Juan Herrera. Approver: Juan Herrera.

Version 2 adds ingestion. Version 1 covered only search. Section 13 lists the confirmed decisions.

This document fixes the architecture of the synthetic test in the quickwit-s3-validation-framework. It covers search and ingestion together. It sets the hardware limits and the rules that keep the scope stable. The code and the other documents follow this note.

## 1. Decision in short

- Keep the work done on 2026-11-23 and 2026-11-24. It gives the model of the S3 (Amazon Simple Storage Service) calls that BYOC (Bring Your Own Cloud) search makes. That model was the original goal.
- Keep the ingestion test of the original framework. Its checks stay. Its traffic model is recalibrated with production data, in the same way as search.
- Drop full-scale execution. The test never sends more load than two 10 GbE (Gigabit Ethernet) clients can carry.
- The test measures what fits in that limit. It projects the rest with a fixed formula, and it labels every projected value.
- The synthetic test certifies the 10 TB/day tier only. At 100 TB/day, its result is an input to a detailed vendor reference architecture, not a certification.

Everybody understands that a 10 GbE card cannot carry more than 10 Gbit/s. So bandwidth above the client links is always a projection, never a measurement.

## 2. Objective

Show whether an object store can serve the S3 request pattern of BYOC at a tier, for search and ingestion together. Use at most two 10 GbE clients and 5 TB of storage. Then project what the store needs at full scale.

The test answers these questions:

1. Does the store serve the same kinds of S3 calls as BYOC: read sizes, key spread, indexer writes, merges and deletes?
2. Does the store sustain the base search request rate of the tier, with acceptable latency?
3. Does the store keep up with the ingestion of the tier, at the same time as search?
4. Can the store feed one 10 GbE searcher at full line rate with large reads?
5. How many front-end nodes does the store need for the full tier bandwidth?

The test does not answer these questions:

- How BYOC software behaves: indexing, the merge scheduler and searcher caches.
- Whether merges keep up over days. That needs the BYOC merge scheduler.
- How the store behaves with searchers faster than 10 GbE.
- How the store behaves when it is almost full.
- Full-scale throughput. The BYOC confirmation test, on real BYOC hardware, covers it.

## 3. Fixed boundaries

These limits do not change. A requirement that breaks them does not belong to the synthetic test.

| Boundary | Value |
|---|---|
| Client machines | 1 required, 2 recommended, never more than 2 |
| Client network | 10 GbE per client. Faster cards are allowed, but the engine caps each client at the 10 GbE payload. |
| Usable payload of one 10 GbE link | 1,060 MB/s (85% of line rate) in each direction |
| Storage used by the test | 5 TB at most, at any time |
| Location | One site. RTT (round-trip time) to the store of 10 ms or less. |
| Duration | One working day, including build and cleanup |
| Software | No BYOC or Quickwit software |

## 4. Architecture

The test has three parts. Only part 2 needs hardware.

```
Production telemetry  -> 1. Demand model -> what each tier asks from S3
Storage under test    -> 2. Measurement  -> what the store serves (1 or 2 clients, 5 TB)
Demand + measurement  -> 3. Projection   -> verdict per tier, and the nodes needed
```

A 10 GbE client can play three roles:

- **Search base load:** many small reads. The 100 TB/day search base fits in the receive direction of one client.
- **Ingestion:** indexer writes, merge reads and merge writes. The 100 TB/day ingestion fills one client in both directions.
- **One searcher at full line rate:** large reads at 1,060 MB/s.

| Setup | 10 TB/day | 100 TB/day |
|---|---|---|
| 1 client | Search base and ingestion together. The searcher role runs in its own stage. | Search base and ingestion run in two separate soak parts. |
| 2 clients | Client 1: search base and ingestion. Client 2: searcher bursts during the soak. | Client 1: search base. Client 2: ingestion. |

## 5. Part 1: demand model

The demand comes from production BYOC clusters (fleet dashboard, 2026-11-24) and from the BYOC sizing page. A versioned profile file (`search-profile-v1`) holds the values.

- **Margin:** request, average and ingestion values include the 1.25 safety margin.
- **Bursts:** burst values equal the searcher count multiplied by the 10 GbE payload. The searchers cannot receive more, so bursts do not take the margin.
- **Burst timing (from lab run 5):** bursts start at random times, on average about every 5 minutes. Each burst lasts 5 seconds (50% of bursts), 15 seconds (40%) or 45 seconds (10%). So bursts take about 4% of the time. Lab run 5 measured burst durations with a median of 4 to 6 seconds. The p90 was 10 to 20 seconds, and the maximum 44 seconds. The production data has 1-minute points, so it cannot show bursts this short.

### 5.1 Search demand

| Value | 10 TB/day | 100 TB/day |
|---|---|---|
| Logical data set (3 days, compression 4.8) | About 6 TB | About 63 TB |
| Fan-out target (production): average, median, p95 | About 70, 62 and 118 splits per query | About 650, 580 and 1,100 splits per query |
| Searchers (BYOC sizing page) | 3 × 16 vCPUs (virtual central processing units) | 7 × 64 vCPUs |
| Equivalent query rate | About 8 qps (queries per second) | About 8 qps |
| Base GET rate | 2,600 per second | 25,000 per second |
| Base read bandwidth | About 100 MB/s | About 950 MB/s |
| Average GET rate | 2,900 per second | 28,000 per second |
| Average read bandwidth | 220 MB/s | 2,700 MB/s |
| Burst read bandwidth (searchers × 1,060 MB/s) | 3,180 MB/s | 7,420 MB/s |
| Peak GET rate (base plus burst reads) | About 9,000 per second | About 40,000 per second |

Read mix in profile v1:

- **Small reads:** about 28 KB each. They read term dictionaries, posting lists and the document store.
- **Large reads:** about 1 MB each. They read split footers and fast field ranges after a searcher cache miss.
- **Base mix:** 1% large reads, about 38 KB per GET on average.
- **Burst mix:** 50% large reads, about 0.5 MB per GET on average.
- **Overall:** about 7% large reads, about 100 KB per GET on average, as in production.

The engine groups GETs into synthetic queries. Each query selects logical splits, and each searched split gets about 9 GETs. This keeps the access locality of BYOC. The report shows the equivalent query rate.

Fan-out distribution (profile v1). Production queries have similar fan-out: the p95 query targets only 1.6 to 3.1 times the splits of the median query. The engine draws the fan-out of each query from these classes, relative to the median:

| Fan-out class | Share of queries | Query family |
|---|---|---|
| 0.6 × median | 15% | Term or phrase |
| 1.0 × median | 50% | Term or phrase |
| 1.4 × median | 27% | Term or phrase |
| 1.9 × median | 8% | Aggregation (heavy queries) |

- **Shape:** average ÷ median = 1.12 and p95 ÷ median = 1.9. Production: 1.07 to 1.39, and 1.6 to 3.1.
- **Median:** the tier average ÷ 1.12. That gives about 62 splits per query at 10 TB/day (p95 about 118), and about 580 at 100 TB/day (p95 about 1,100).
- **Windows:** the engine converts each fan-out into a time window on the logical catalogue. Window lengths are an output, not an input.
- **Query families:** term 57%, phrase 35% and aggregation 8%. Term and phrase queries use the base mix. Aggregation queries use the 1.9 × class and the burst mix. They then make about 13% of the GETs, and the overall share of large reads is about 7%, as in production.

### 5.2 Ingestion demand

Source: 7-day averages of S3 traffic per component (indexer, compactor) on four production clusters of 20 to 262 TB/day, from 2026-11-17 to 2026-11-24. A one-hour snapshot gave the same ratios.

| Ratio | Production range (7 days) | Profile v1 |
|---|---|---|
| Compression: raw ingest ÷ indexer writes | 4.7 to 5.3 | 4.8 |
| Indexer PUTs per 100 TB/day | 7 to 13 per second | 10 per second |
| Indexer PUT size | 18 to 30 MB, below the 128 MiB multipart threshold | 24 MB, single PUT |
| Merge writes ÷ raw ingest | 0.53 to 0.80 | 0.7 |
| Merge PUT size (multipart) | 0.6 to 1.2 GB | 0.8 GB |
| Merge reads ÷ raw ingest | 0.54 to 0.81 | 0.7 |
| Merge GET size (full object) | 56 to 101 MB | 75 MB |
| Total writes ÷ indexer writes | 3.8 to 4.8 | 4.4 |
| Ingestion peak: highest 15 minutes ÷ 7-day average | 1.7 to 2.1 on clusters of 150 to 262 TB/day, and 3.5 on the 20 TB/day cluster | 3.5 at 10 TB/day, 2 at 100 TB/day |

Tier demand, with the 1.25 margin:

| Value | 10 TB/day | 100 TB/day |
|---|---|---|
| Indexer writes | 1.3 PUTs/s of about 24 MB (30 MB/s) | 12.5 PUTs/s of about 24 MB (300 MB/s) |
| Merge reads (full-object GETs) | 1.3 GETs/s of about 75 MB (100 MB/s) | 13.5 GETs/s of about 75 MB (1,010 MB/s) |
| Merge writes (multipart PUTs) | 0.13 PUTs/s of about 0.8 GB (100 MB/s) | 1.3 PUTs/s of about 0.8 GB (1,010 MB/s) |
| Total writes | 130 MB/s | 1,310 MB/s |
| Deletes (bulk DeleteObjects) | About 1.4 objects per second | About 14 objects per second |
| Ingestion peak (15 minutes) | Indexer writes at 3.5 times the average (105 MB/s). Merges stay at their average rate. | Indexer writes at 2 times the average (600 MB/s). Merges stay at their average rate. |

Why the original model needs recalibration, at 10 TB/day:

| Value | Original framework (run of 2026-11-23) | Profile v1, without margin |
|---|---|---|
| Compression | 2.75 | 4.8 |
| Indexer writes | 0.23 multipart PUTs/s of 198 MB | About 1 single PUT/s of 24 MB |
| Merge reads | 0.23 full GETs/s of 198 MB (46 MB/s) | About 1.1 full GETs/s of 75 MB (81 MB/s) |
| Merge writes | About 0.02 PUTs/s, merged files capped at 160 MB | About 0.1 PUTs/s of 0.8 GB (81 MB/s) |
| Total writes | 50 MB/s | About 105 MB/s |

The original model has the right operations, but about half the bytes, and the wrong request sizes and counts.

## 6. Part 2: measurement

### 6.1 Data set

- **Search data set:** about 17,600 objects of 256 MB (about 4.5 TB), spread over 64 key prefixes. The engine writes it once, in S1.
- **Logical catalogue:** a catalogue at the tier size drives the search reads. Its split time ranges are tuned to the fan-out targets in section 5.1. A hash maps each logical read to a physical object and offset.
- **Ingestion space:** at most 0.5 TB. The engine writes indexer objects, reads them back for merges, writes merged objects, and deletes everything at most 5 minutes after its last use.
- **Total storage:** the search data set plus the ingestion space never exceed 5 TB.

### 6.2 Stages

| Stage | What it does | Duration | Output |
|---|---|---|---|
| S0 Pre-flight | Checks RTT, client card speed and client CPU. Measures the path ceiling with large reads. | 10 min | Path ceiling per client |
| S1 Build | Writes the search data set | 1.2 to 3 hours | Write throughput and PUT latency |
| S2 Cold probe | Search base mix at 1,000 GETs per second, only to ranges not read before, in the objects written first | 5 min | Cold latency |
| S3 Request-rate steps | Search base mix, open loop. Ingestion at the 10 TB/day rate runs in the background. Steps of 10 minutes at 2,600, 6,250, 12,500, 18,750 and 25,000 GETs per second, then 6,250 more per step until a stop rule. | 60 to 80 min | Highest GET rate within the pass limits |
| S4 Throughput steps | Burst mix, open loop. Bursts of 60 seconds at 265, 530, 795 and 1,060 MB/s per client. A BYOC searcher burst lasts 4 seconds at the median and 44 seconds at the longest. | 4 min | Throughput of one client, with latency |
| S5 Node probe | The 795 and 1,060 MB/s steps of S4, through one front-end node only | 2 min | Throughput of one node, for the projection |
| S6 Tier soak | The highest tier whose base rate passed S3. Search base, ingestion, merges and deletes at the tier rate, with the consistency probes. Section 4 sets the client roles. | 60 min. 90 min for 100 TB/day with 1 client (two parts of 45 minutes). | Stability, ingestion keep-up and latency of every operation |
| S7 Ingestion peak | 10 TB/day only. Indexer writes at the profile peak ratio (3.5 times), merges at their average rate, with the search base. | 15 min | Ingestion keep-up at peak |

- **Stop rule for S3 and S4:** stop when a pass limit is broken, or when the client becomes the limit.
- **Existing stages:** the compatibility check (`compat`) and the read and write concurrency sweeps stay unchanged.
- **Cleanup:** the engine deletes every object it wrote and records the result, as today.

### 6.3 Validity rules

- A step counts as a storage result only if client CPU stays at or below 80%. Client receive and client send must also stay at or below 1,060 MB/s. Otherwise, the step is client-limited.
- If a client card is slower than 10 GbE, the test stops at S0. The environment is below the boundaries.
- If the store has no load balancer, the engine spreads connections over all front-end node addresses.

### 6.4 Pass limits

One rule applies to every operation: range GET (small and large reads), full GET (merge reads), PUT, multipart PUT and bulk delete.

- **Latency:** at each step, the p99 (99th percentile) latency is at most 1.10 times the worst hyperscaler p99 at that step. The hyperscalers are AWS (Amazon Web Services) S3 and Google Cloud Storage.
- **Errors:** at most 0.1% after retries.
- **Throttling:** at most 1% sustained.
- **Keep-up:** at least 95% of the target rate in every 60-second window, for search GETs, ingestion writes and merge reads.
- **Consistency:** every read, list and delete after write appears within 30 seconds, as in the original framework.

The original framework allowed 2 times the AWS S3 p99, and 3 times for bulk deletes. This document replaces those limits with the single rule above.

## 7. Part 3: projection

### 7.1 Inputs and constants

| Input | Source |
|---|---|
| Throughput of one node | Measured in S5. It is a lower limit if the client was the limit. |
| Number of front-end nodes | Declared by the vendor |
| Line rate of one node network card | Declared by the vendor |
| Load balancer capacity | Declared by the vendor. "None" if clients connect to all nodes. |
| Drives: count and class | Declared by the vendor |

| Constant | Value |
|---|---|
| Usable payload of a link | 85% of line rate |
| Large random reads per drive | HDD (hard disk drive) 60 MB/s, SSD (solid-state drive) 300 MB/s, NVMe (Non-Volatile Memory Express) SSD 1,000 MB/s |

### 7.2 Formula

- **Node limit** = the lower of (throughput of one node) and (85% of node line rate).
- **Read demand** = search burst read bandwidth plus merge reads.
- **Nodes needed** = read demand ÷ node limit, rounded up, plus one node for a node failure. Writes use the other direction of the node links.
- **Projected fit** = the store has at least the nodes needed, and the load balancer capacity is at least the read demand.
- **Backend estimate** = drive count × per-drive value. If it is below the read demand, the report shows a backend-risk flag.

### 7.3 Checks and labels

| Check | Label |
|---|---|
| Base search request rate | Measured (S3) |
| Stability over 60 minutes | Measured (S6) |
| Ingestion keep-up: writes, merge reads, deletes | Measured (S6). At 100 TB/day, writes above 1,060 MB/s per client are projected. |
| Latency of every operation | Measured (S3 and S6) |
| Consistency after write | Measured (S6) |
| Compatibility and concurrency | Measured (existing stages) |
| One searcher at line rate | Measured (S4) |
| Ingestion peak | Measured at 10 TB/day (S7). Projected at 100 TB/day. |
| Average search read bandwidth | Measured at 10 TB/day (S4). Projected at 100 TB/day. |
| Burst search read bandwidth | Projected. Information only: it never changes the verdict (see 7.4). |

### 7.4 Tier verdict

- **FIT:** every measured check passes, and every projected check fits.
- **NO FIT:** a measured check fails, or a projected check does not fit. The report names the check and the nodes needed.
- **NOT VERIFIED:** the measured checks pass, but a projected check lacks an input. For example, the vendor gave no access to one node for S5.

**The burst check is information only (decided 2026-11-27).** The report shows it with its projection, but it does not change the verdict. A burst needs the network of every searcher at once. Its limit is the network bandwidth and the number of servers. Drive type, RAM and CPU speed matter much less, because the network is the limit. One 10 GbE client cannot send a burst, so the report projects it from the node probe and from the declared values, and a projection that depends on declared values cannot decide a verdict. If the node probe only reached the limit of the client, the node limit is a range: from the measured value up to 85% of the declared line rate. The check is then NOT VERIFIED, and it is a NO FIT only if even the top of the range is too low. The "One searcher at line rate" check stays measured and keeps deciding. [The test environment](../synthetic_test_environment.md) explains the architecture that measures the burst without a projection.

These flags are always shown. They do not change the verdict:

- **Cache-assisted:** the declared RAM (random-access memory) cache is more than one third of the search data set. The flag also applies if the declared SSD cache is at least the search data set.
- **Short-stroke:** HDD storage, with the data set below 10% of raw capacity. The request-rate result is then optimistic, because the disk heads move less.
- **Client-limited:** a step used for the verdict was limited by the client.
- **Backend-risk:** the backend estimate is below the read demand.
- **Burst-risk:** the burst projection does not fit, even at the top of the node limit range. It is information only.

Every projection prints its assumptions: front-end nodes scale linearly, the load balancer spreads load evenly, and the drive values are conservative averages.

## 8. Hardware requirements for the test

[The test environment](../synthetic_test_environment.md) gives the ideal architecture of the clients and of the store, with the reasons.

### 8.1 Client machines

| Item | Requirement |
|---|---|
| Count | 1 required. 2 recommended, on different hosts and uplinks. Never more than 2. |
| CPU | 16 vCPUs, x86-64 with AES-NI (Advanced Encryption Standard New Instructions) or ARM64 with cryptography extensions |
| Memory | 32 GB |
| Network | 10 GbE, used only by the test during the run |
| Disk | 100 GB local |
| Operating system | 64-bit Linux |
| Placement | Same site as the store. RTT of 10 ms or less, 1 ms or less preferred. For a virtual machine, the host uplink is 10 GbE or faster and carries no other heavy traffic. |
| Clock | NTP (Network Time Protocol) synchronised |
| Path to the store | No proxy, no NAT (network address translation) gateway, and no TLS (Transport Layer Security) inspection |

Why 16 vCPUs: 25,000 GETs per second with TLS and HTTP (Hypertext Transfer Protocol) parsing needs about 4 to 6 cores. TLS at 1,060 MB/s in each direction needs about 2 cores. The rest keeps CPU below the 80% validity limit.

### 8.2 Storage system under test

| Item | Requirement |
|---|---|
| Capacity | 5 TB free in one bucket |
| S3 operations | GET with byte ranges, full GET, PUT, multipart upload, DELETE, DeleteObjects (bulk), HEAD and ListObjectsV2 |
| Path to the clients | At least 10 Gbit/s per client, in each direction |
| Access | Credentials for one bucket, with versioning and object lock off |
| Isolation | No other heavy workload during the run, or the vendor declares it |
| Node access | Optional: direct S3 access to one front-end node. S5 needs it, and the projected verdicts need S5. |

The vendor declares these values before the run:

- Number of front-end (S3) nodes, and the network line rate of each node.
- Load balancer model and capacity, or "none".
- Drives: count, class (HDD, SSD or NVMe SSD) and raw capacity.
- Data protection: erasure coding layout or number of replicas.
- RAM cache and SSD cache sizes.
- Software version.

### 8.3 Network

- **Per client:** a 10 GbE path to the store, end to end. The switch ports for the test are non-blocking.
- **Capacity:** each client receives up to 1,060 MB/s and sends up to 1,060 MB/s at the same time, because the link is full duplex.
- **10 TB/day:** search base, ingestion and merges use about 200 MB/s received and 130 MB/s sent. One client carries all of it.
- **100 TB/day:** the search base uses about 950 MB/s received. Ingestion uses about 1,010 MB/s received and 1,310 MB/s sent. Each needs its own client, and the writes are capped at 1,060 MB/s (81%).
- **1 GbE environments:** they are below the boundaries. The test stops at S0.

## 9. What one or two clients can show

| Check | 1 client | 2 clients |
|---|---|---|
| Base search request rate, both tiers | Measured, with headroom up to about 28,000 GETs per second | Measured, with headroom up to about 56,000 GETs per second |
| 10 TB/day ingestion, together with the search base | Measured | Measured |
| 100 TB/day ingestion | Measured in its own soak part. Writes capped at 81%. | Measured together with the search base. Writes capped at 81%. |
| Ingestion peak | Measured at 10 TB/day. Projected at 100 TB/day. | Same |
| One searcher at line rate (1,060 MB/s) | Measured | Measured |
| Search latency during a searcher burst | Not measured | Measured at 10 TB/day (S6) |
| 100 TB/day average and burst search bandwidth | Projected | Projected |

## 10. Deployment requirements

The demand model also gives the storage requirements for a real BYOC deployment on 10 GbE. Customers and vendors can use this table before any test.

| Requirement | 10 TB/day | 100 TB/day |
|---|---|---|
| Searchers (BYOC sizing page) | 3 × 16 vCPUs, 10 GbE each | 7 × 64 vCPUs, 10 GbE each |
| Storage capacity per retention day | About 2.1 TB | About 21 TB |
| Search GET rate, base and peak | 2,600 and about 9,000 per second | 25,000 and about 40,000 per second |
| Search read bandwidth, average and burst | 220 and 3,180 MB/s | 2,700 and 7,420 MB/s |
| Ingestion writes (indexers and merges) | 130 MB/s | 1,310 MB/s |
| Merge reads | 100 MB/s | 1,010 MB/s |
| PUTs and deletes | About 1.4 per second each | About 14 per second each |
| Storage front end | At least 5 × 10 GbE nodes | At least 9 × 10 GbE nodes |
| Drives for reads, HDD only, no cache | About 55 | About 167 |
| Drives for reads, SSD | About 11 | About 28 |
| Drives for reads, NVMe SSD | About 4 | About 9 |

How to read this table:

- **Front end:** (search burst + merge reads) ÷ 1,060 MB/s per node, rounded up, plus one node for a node failure.
- **Capacity:** it uses the production compression of 4.8. Our lab data compresses only 2.9, which gives about 3.5 and 35 TB per day.
- **Drives:** a rule of thumb for reads only. It assumes 150 random small reads per second and 60 MB/s of large reads per HDD, and no storage cache. Writes add load on the same drives.
- **HDD stores:** at 100 TB/day, an HDD store sized only for capacity has too few drives for search. It needs more drives or an SSD cache.

## 11. Rules

1. The objective in section 2 does not change.
2. The boundaries in section 3 do not change. No requirement may need more than 2 clients, 10 GbE per client, 5 TB, or one working day.
3. Demand is computed. It is never executed beyond the boundaries.
4. Every value in the report has one label: measured, projected or not verified.
5. The search and ingestion mix comes only from the versioned profile. A new profile version needs the production data that justifies it.
6. The projection formula and its constants are fixed in section 7. A change needs a new version of this document.
7. The pass limits are fixed in section 6.4.
8. A client-limited step is not a storage result.
9. Hyperscaler baselines (AWS S3 and Google Cloud Storage) run the same stages and steps, without S5. They may use more clients to extend the curve, but the pass limits use only the common steps.
10. Each new idea must name its part: demand model, measurement or projection. If it needs more hardware than section 3 allows, it belongs to the BYOC confirmation test.
11. Juan Herrera approves every change to this document.

Definition of done:

- The engine runs stages S0 to S7 with one client within one working day.
- The report shows, for each tier: the demand, the measured results, the projection inputs, the verdict and the flags.
- Baselines exist for AWS S3 and Google Cloud Storage.

## 12. Open data items

These items refine profile v1. They do not change the architecture.

1. Closed on 2026-11-24: the 7-day averages confirm the ingestion ratios in section 5.2.
2. Closed on 2026-11-24: the ingestion peak ratio is measured (section 5.2). It replaces the original assumption of 3 times the average.
3. Dropped on 2026-11-25: S3 access logs from production are not available. The two read classes stay fitted to production averages.

## 13. Decisions

1. **Storage used by the test:** 5 TB at most (decided on 2026-11-24).
2. **Option A load shape:** base load with short bursts. It stays as demand. The test executes it as base steps, plus bursts from the second client at 10 TB/day (decided on 2026-11-24).
3. **Pass limits:** one rule applies to every search and ingestion operation. The p99 is at most 1.10 times the worst hyperscaler p99 at the same step (decided on 2026-11-24).
4. **Second client at 100 TB/day:** it runs the ingestion load. The first client runs the search base (decided on 2026-11-24).
5. **Baselines:** AWS S3 and Google Cloud Storage only. Azure Blob Storage is dropped (decided on 2026-11-25).
6. **No S3 access logs:** the read mix stays fitted to production averages (decided on 2026-11-25).
7. **Certification scope:** the synthetic test certifies 10 TB/day. A 100 TB/day deployment needs a detailed reference architecture built with the vendor. The 100 TB/day demand values stay as they are, because production serves higher rates today (decided on 2026-11-25).
8. **Fan-out and query mix:** the fan-out distribution and the query family mix come from production (section 5.1). They replace the estimated window weights and the 50/30/20 mix of the old synthetic test (decided on 2026-11-25).
9. **Burst timing:** short bursts of 5, 15 or 45 seconds, about every 5 minutes, from lab run 5 (decided on 2026-11-26).
10. **BYOC comparison values:** Quickwit cannot resolve S3 GET latency below 100 ms. A comparison with BYOC uses the average S3 GET latency and the share of GETs above 100 ms. It does not use the S3 GET p99 (decided on 2026-11-26).
