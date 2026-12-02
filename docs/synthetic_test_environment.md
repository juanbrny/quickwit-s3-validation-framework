# The test environment: clients and storage

This page describes the test clients and the storage system that give a result you can trust, and why each requirement exists. The design of the test is in [the architecture note](background/05_synthetic_test_architecture.md).

A result is reliable when three things are true:

- The test clients never set the limit. Only the store does.
- Nothing else loads the store or the clients during the run.
- Two runs of the same test on the same store give the same answer.

The first two Scality runs did not meet these rules. The lessons are in section 6.

## 1. The short version

| Item | Ideal |
|---|---|
| Test clients | 2, on different hosts and different uplinks. Never more than 2 (fixed boundary of the architecture). |
| Client size | 16 vCPUs (virtual CPUs), 32 GB RAM (random-access memory), 100 GB disk, 10 GbE (gigabit Ethernet) used only by the test |
| Client placement | Same site and same network segment as the store. Round-trip time (RTT) of 1 ms or less. |
| Store front end | Enough nodes that the load still fits when one node is down. Formula in section 4.1. |
| Store network | At least 25 GbE per front-end node, and a back-end network that is separate from the client network |
| Load balancing | Either none, with the client spreading over all node addresses, or a balancer that carries the full burst in both directions |
| Drives | Any drive type: NVMe, SSD, SAS or HDD. The total read speed of the data drives must reach the burst demand. Slower drives mean more drives, and often more nodes. |
| Isolation | No other workload on the store or the clients. Wait after large deletes. |

### 1.1 Summary diagrams

**10 TB/day.** One client carries the whole load. A second client adds the searcher bursts and makes the result safer.

```
   TEST CLIENTS  (different hosts, different uplinks, idle neighbours)
 +---------------------------+     +---------------------------+
 | Client 1                  |     | Client 2 (ideal)          |
 | search base + ingestion   |     | searcher bursts           |
 | 16 vCPU, 32 GB, 100 GB    |     | 16 vCPU, 32 GB, 100 GB    |
 +------------+--------------+     +-------------+-------------+
              | 10 GbE                           | 10 GbE
 +------------+----------------------------------+-------------+
 | Client network: non-blocking, RTT <= 1 ms, no proxy,        |
 | no NAT, no TLS inspection                                   |
 +------+------------------------+------------------------+-----+
        |                        |                        |
 +------+-------+        +-------+------+        +--------+-----+
 | S3 node 1    |        | S3 node 2    |        | S3 node 3    |
 | 25 GbE       |        | 25 GbE       |        | 25 GbE       |
 +------+-------+        +-------+------+        +--------+-----+
        |   Back-end network (separate ports, not the client network)
 +------+------------------------+------------------------+-----+
 | Data: any drive type, >= 3,300 MB/s read speed in total      |
 |   (about 4 NVMe, 11 SSD or 55 HDD drives, more is safer)     |
 | Metadata: flash is best.  Protection as in production.       |
 +---------------------------------------------------------------+
 Load balancer: none (DNS round robin over all nodes), or one that
 carries >= 3,180 MB/s in each direction.
 Store: 3 nodes of 25 GbE, or 5 nodes of 10 GbE (the formula adds one spare node).
```

| 10 TB/day demand | Value |
|---|---|
| Search requests | 2,600 per second (base), about 9,000 per second (peak) |
| Search reads | 220 MB/s (average), 3,180 MB/s (burst, 3 searchers) |
| Ingestion | 130 MB/s of writes, 100 MB/s of merge reads |
| Burst with merge reads, for the node count | 3,280 MB/s |

**10 TB/day with hard disks.** The same tier works with slower disks and more nodes. Here each node holds 24 hard disks (HDD). The network needs only 3 nodes of 25 GbE, but 120 drives are needed for twice the burst demand, so the store has 5 nodes.

```
   TEST CLIENTS  (as above: 1 required, 2 ideal, 10 GbE each)
        |  |
 +-------------------------------------------------------------+
 | Client network: non-blocking, RTT <= 1 ms, no proxy,        |
 | no NAT, no TLS inspection                                   |
 +--+--------+--------+--------+--------+----------------------+
    |        |        |        |        |
 +------+ +------+ +------+ +------+ +------+
 | N1   | | N2   | | N3   | | N4   | | N5   |   25 GbE each
 | 24   | | 24   | | 24   | | 24   | | 24   |   24 HDD each
 | HDD  | | HDD  | | HDD  | | HDD  | | HDD  |   = 120 HDD
 +------+ +------+ +------+ +------+ +------+   about 7,200 MB/s
 Metadata: flash is best.  Protection as in production.
 Load balancer: none (DNS round robin), or >= 3,180 MB/s.
 The network alone needs 3 nodes. The drives need 5.
 The store must meet both numbers.
```

**100 TB/day.** Two clients are required. Each carries one part of the load, and the writes are capped at 1,060 MB/s on one client.

```
   TEST CLIENTS  (required: 2, different hosts and uplinks)
 +---------------------------+     +---------------------------+
 | Client 1                  |     | Client 2                  |
 | search base               |     | ingestion + merges        |
 | about 950 MB/s received   |     | 1,010 MB/s in, 1,060 out  |
 | 16 vCPU, 32 GB, 100 GB    |     | 16 vCPU, 32 GB, 100 GB    |
 +------------+--------------+     +-------------+-------------+
              | 10 GbE                           | 10 GbE
 +------------+----------------------------------+-------------+
 | Client network: non-blocking, RTT <= 1 ms, no proxy,        |
 | no NAT, no TLS inspection                                   |
 +--+--------+--------+--------+--------+-----------------------+
    |        |        |        |        |
 +------+ +------+ +------+ +------+ +------+
 | S3 1 | | S3 2 | | S3 3 | | S3 4 | | S3 5 |   25 GbE each, or
 +------+ +------+ +------+ +------+ +------+   9 nodes of 10 GbE
    |        |        |        |        |
    |   Back-end network (separate ports, not the client network)
 +--+--------+--------+--------+--------+-----------------------+
 | Data: any drive type, >= 8,500 MB/s read speed in total      |
 |   (about 9 NVMe, 29 SSD or 141 HDD drives, more is safer)    |
 | Metadata: flash is best.  Protection as in production.       |
 +--------------------------------------------------------------+
 Load balancer: none (DNS round robin), or one that carries
 >= 7,420 MB/s in each direction.
```

| 100 TB/day demand | Value |
|---|---|
| Search requests | 25,000 per second (base), about 40,000 per second (peak) |
| Search reads | 2,700 MB/s (average), 7,420 MB/s (burst, 7 searchers) |
| Ingestion | 1,310 MB/s of writes, 1,010 MB/s of merge reads |
| Burst with merge reads, for the node count | 8,430 MB/s |

Both diagrams show the ideal. The test sends at most 2,120 MB/s from two clients, so it projects the burst. The report shows that projection as information only.

## 2. Test clients

### 2.1 How many

- **One client** is the minimum. It measures everything the architecture lists as measured, but it cannot send more than about 1,060 MB/s.
- **Two clients** are ideal. They double the request rate that the test can reach. They also measure search latency during a searcher burst, because the second client plays the searchers.
- **Never more than two.** This is a fixed boundary: the test must stay small enough for any vendor to set up.
- Put the two clients on **different hosts**. If they share one host uplink, the uplink becomes the limit. In the Scality lab, the client `byoc-fd-a` shared one 25 GbE uplink with `byoc-fd-b`. That was safe only because `byoc-fd-b` was idle.

### 2.2 What each client needs

| Item | Requirement | Why |
|---|---|---|
| CPU | 16 vCPUs, x86-64 with AES-NI (Advanced Encryption Standard New Instructions) or ARM64 with cryptography extensions | TLS (Transport Layer Security) at 1,060 MB/s needs about 2 cores. In the baseline runs, CPU stayed at 4% to 18%. The validity limit is 80%. |
| Memory | 32 GB | The engine keeps request counters and one sample of 1% of the results. |
| Network | 10 GbE, full duplex, used only by the test | One client receives up to 1,060 MB/s and sends up to 1,060 MB/s. |
| Disk | 100 GB local | Results and logs. |
| Operating system | 64-bit Linux | The engine and the tools are built for it. |
| Open files | Hard limit of 524,288 or more | A stalled store can hold 100,000 requests in flight. The engine raises its limit to the hard limit. |
| Connection tracking | A large `nf_conntrack_max` (1,507,328 in the Scality lab), or no connection tracking | The store does not use HTTP/2, so each request opens its own connection. |
| Ports | A wide ephemeral port range (28,232 ports in the Scality lab, which was enough in healthy runs) | One port for each open connection to one address. |
| Clock | NTP (Network Time Protocol) synchronised to 1 ms | Both clients start the soak at the same Unix time. |
| Path to the store | No proxy, no NAT (network address translation) gateway, no TLS inspection | They add delay and a limit that is not the store. |

### 2.3 Check before you trust the clients

- **Real link speed.** A virtual card can show 10,000 Mb/s, while the real uplink is 25 GbE. The path ceiling in stage S0 shows what the client can really receive. In the Scality lab it was 3,328 MB/s, more than 10 GbE.
- **Client-limited steps.** The test marks a step when CPU is above 80%, the link is above 1,060 MB/s, or the request schedule runs late. Such a step is not a storage result.
- **Idle neighbours.** Other VMs on the same host and uplink must be idle.

### 2.4 Where the cloud baselines run

A baseline client runs in the same region and zone as the bucket. Use a machine with at least 16 vCPUs and a network card of 10 Gbit/s or more. Use plain HTTP for Google Cloud Storage, because HTTP/2 over HTTPS limits one connection to about 850 requests per second.

## 3. What the test cannot measure with two 10 GbE clients

Two clients receive at most 2,120 MB/s together. A searcher burst of three searchers needs 3,180 MB/s at 10 TB/day and 7,420 MB/s at 100 TB/day. So the test cannot send a full burst. It projects the burst, and the report shows the projection as information only.

This is why the burst projection depends on the network and the number of servers, and not on drives, RAM or CPU:

- A burst reads large ranges from many objects at once.
- Every byte leaves the store through the network cards of the front-end nodes.
- The total rate is the number of nodes times the speed of one node link.

To measure the node limit instead of projecting it:

- Send the load of both clients to one node at the same time.
- The two clients reach up to 2,120 MB/s on that node.
- This is enough to prove a node limit up to about 17 Gbit/s. A faster node stays a lower limit.
- Today the node probe (S5) runs from one client. The two-client probe needs a small code change that is not built yet.

## 4. Storage system: generic recommendation

Every store is different. These recommendations name what matters and why. They do not name a product.

### 4.1 Number of nodes

The burst check uses this formula:

> nodes needed = round up (burst demand / (0.85 × node line rate)) + 1

The 0.85 is the usable share of a link. The extra node covers one node failure.

| Tier | Burst demand (with merge reads) | 10 GbE nodes | 25 GbE nodes |
|---|---|---|---|
| 10 TB/day | 3,280 MB/s | 5 | 3 |
| 100 TB/day | 8,430 MB/s | 9 | 5 |

- A converged store, where the same servers answer S3 requests and keep the data, still needs these counts. The nodes also carry internal traffic.
- Give the store at least the number in the table. More nodes make the result safer.
- The formula counts nodes by network speed only. Drives are checked separately (section 4.4). A store with slower drives may need more nodes than the table, because each node holds a limited number of drives. The store must meet both numbers.

### 4.2 Network cards

- **Speed:** 25 GbE or faster per front-end node. 10 GbE needs 5 nodes at 10 TB/day.
- **Direction:** the link must carry reads out and writes in at the same time.
- **Separate back-end network:** where the store moves data between nodes, for example for erasure coding or rebuilds, use ports that clients do not use. Otherwise internal traffic competes with the test.
- **More than one port:** use two or more ports per node, bonded, or one port per network. A node with one port in use and three idle ports has spare capacity that the test never sees.
- **Frame size:** use the same MTU (maximum transmission unit) on clients, switches and nodes. 1,500 and 9,000 both work if every device agrees.
- **Switches:** non-blocking, and no oversubscribed uplink between the clients and the nodes.

### 4.3 Load balancing

- **No balancer:** acceptable if DNS (Domain Name System) round robin gives every node address and the clients use all of them. In the Scality lab, three nodes received 33%, 35% and 32% of the requests.
- **With a balancer:** it must carry the full burst, at least 3,180 MB/s at 10 TB/day, in each direction. It must not end TLS again with a small capacity, and it must not limit the number of connections. Declare its capacity.
- **Declare it:** the report needs either `none` or a capacity in MB/s.

### 4.4 Drives

The test does not ask for a drive type. It asks for a result: the data drives must read fast enough, in total, and the p99 latency must stay within the limits. A store with SAS or HDD (hard disk drive) drives can pass, as AWS S3 and Google Cloud Storage do. They reach their speed with a very large number of disks, not with fast disks. A store with slower drives can do the same with more drives, and that often means more nodes.

- **Data drives:** the total read speed of the data drives should be at least the burst demand. The report estimates it as 60 MB/s for each HDD, 300 MB/s for each SSD (solid-state drive) and 1,000 MB/s for each NVMe drive. SAS drives count as the class they match: HDD for spinning disks, SSD for flash. A lower total raises the Backend-risk flag.
- **How many drives:** the table shows the least number of drives for the burst demand, and the number for twice the demand, which is the recommendation.

| Tier | Burst demand | HDD | SSD | NVMe |
|---|---|---|---|---|
| 10 TB/day | 3,280 MB/s | 55 (110 for twice) | 11 (22) | 4 (7) |
| 100 TB/day | 8,430 MB/s | 141 (281) | 29 (57) | 9 (17) |

- **Recommendation:** aim for twice the burst demand. A rebuild, a repair or a cleanup then does not slow the reads.
- **Nodes for the drives:** divide the number of drives by the number of drives that one node holds. If the result is more than the nodes of section 4.1, the store needs more nodes. Slower drives therefore cost more nodes, and the diagram shows the same store with more nodes and slower disks.
- **Small reads:** a hard disk serves only a limited number of random reads per second, typically 100 to 200. The report does not estimate this. At the peak of 10 TB/day, the search sends about 9,000 GETs per second. Many drives, or a cache, are needed for it, and the p99 of small reads shows if it is enough.
- **Metadata:** flash is best, because metadata sets the latency of small reads. A store with metadata on hard disks can still pass, and its small reads are slower.
- **HDD stores:** the 4.5 TB data set is small. If it is below 10% of the raw capacity, the disk heads move less and the result is optimistic. The report raises the Short-stroke flag.
- **Not the limiting factor in the Scality lab:** with NVMe drives, the drives were never the limit. The network was.

### 4.5 CPU and RAM of the nodes

- They matter much less than the network, as long as they are not the limit.
- Check during the run that node CPU stays below 70%. The nodes end TLS and run erasure coding.
- Declare the RAM cache and any SSD cache. A cache that holds a large part of the 4.5 TB data set raises the Cache-assisted flag.

### 4.6 Data protection

- Test with the layout that production uses, for example erasure coding 7+5 or three replicas.
- Declare it. Erasure coding raises internal traffic and the number of drives touched by each read.

### 4.7 Access, capacity and isolation

- **Capacity:** 5 TB free in one bucket. Versioning and object lock off.
- **Access:** credentials for that bucket, and direct S3 access to one front-end node for the node probe. Access to every node is better.
- **Isolation:** no other heavy workload during the run. If the store serves other tenants, the vendor declares their load.
- **After large deletes:** the store may run background cleanup for hours. In the Scality lab, a run that began 5 minutes after a 4.5 TB delete was slow, and a run 3.5 hours later passed. The cause is not proven. Wait at least 4 hours after a large delete, or run the quick probe first (section 5).

### 4.8 Observability

- Export node network throughput, CPU, disk input and output, queue depth, and the backlog of deletes during the run.
- Turn on access logs for the bucket. The Scality logs (151 million requests) show how the requests split across nodes.
- Record the software version and every setting that differs from the default.

## 5. Before the run: checklist

1. Both clients are idle, on different hosts, with 10 GbE and no neighbour load.
2. S0 shows a path ceiling at or above 1,060 MB/s, and RTT of 1 ms or less.
3. The vendor has filled in the declared values.
4. Nobody deleted a large data set from the store in the last 4 hours.
5. A quick probe is healthy: 880 objects (225 GB), steps of 265 and 530 MB/s. Small-read p99 within the limit of the baselines, and zero errors.
6. Only the 10 TB/day tier runs on a store built for 10 TB/day.
7. The run keeps all data under one prefix, and cleanup runs after the report is written.

## 6. Lessons from this project

| What happened | What it means for the architecture |
|---|---|
| One client reached 1,060 MB/s, the limit of the client, and the node limit stayed unknown. | Add a second client for the node probe, or declare the node limit. |
| The clean run failed S4, an interrupted run passed it, and a third run failed it again. | Wait after large deletes, and run the quick probe. Repeat a failing stage on a settled store. |
| The first S4 shape held each rate for 10 minutes. Production bursts last 4 to 44 seconds. | S4 uses bursts of 60 seconds. |
| The first projection gave NO FIT from the limit of the client. | The projection treats a limited probe as a range. The burst check is information only. |
| The virtual card showed 10,000 Mb/s, but the path ceiling was 3,328 MB/s. | Read the real link speed from S0, not from the card. |
| The 100 TB/day tier is above what a 10 TB/day lab can carry. | A store is tested only at its own tier. |

## 7. Open items

- Build the two-client node probe, so the report can measure a node limit up to about 2,100 MB/s.
- Measure the baselines again every six months, or when a provider changes its service.
- Confirm with each vendor that a quick probe on their store is safe.
