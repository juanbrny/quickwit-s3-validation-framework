# Read the report

The test writes `synthetic-report.html` in the run directory. It also writes the same report as Markdown and JSON. The HTML page works offline. This page explains each section, from the top.

This is a synthetic test of the storage that Datadog BYOC Logs (BYOC) would use, not a formal certification.

## The result

The top of the report shows one result for each tier:

- **FIT:** every deciding check passes.
- **NO FIT:** a measured check fails, or a projected check that decides does not fit. The report names the check, and the number of nodes needed if it is a projection.
- **NOT VERIFIED:** the measured checks pass, but a deciding check lacks evidence. For example, you gave no baseline.

A tier with the result NOT VERIFIED is not a failure. It says what the report needs: a baseline, a declared value, or a node probe.

## The checks

The table lists each check with its label and its detail. The label says how the value was found:

- **Measured:** the test measured it. The stage is in brackets.
- **Projected:** the report calculated it from a measurement and from the values that the vendor declared.
- **Not verified:** the evidence is missing.

A check that shows **information only** never changes the result. The burst bandwidth check is one. It depends on the network bandwidth and on the number of servers, and one 10 GbE client cannot send a burst, so the report projects it.

## Flags

A flag always shows, and it never changes the result. It tells you how to read it:

- **Cache-assisted:** the declared cache can hold a large part of the data set. Reads may come from the cache more often than in production.
- **Short-stroke:** hard disks with a data set below 10% of the raw capacity. The request-rate result is optimistic.
- **Client-limited:** the test machine, not the store, was the limit in the steps it names. They are not storage results.
- **Backend-risk:** the drives give less read speed than the read demand.
- **Burst-risk:** the burst does not fit, even at the top of the node limit range. It is information only.

## Comparison with the baselines

Two charts, one for small reads and one for large reads. Each row is one step. The purple bar is the store. The dark grey bar is AWS S3, and the light grey bar is Google Cloud Storage. Every bar is a share of the worst baseline at that step, so all steps use one axis. The dashed line is the limit, 110%. A bar that passes it is red and breaks the pass limit. The numbers at the right are the p99 in milliseconds. A table with the same values is under the charts.

## Projection

The projection shows the node limit that the report used, where it came from, and the backend estimate. It lists its assumptions: nodes scale linearly, the load balancer spreads the load evenly, and the drive values are conservative averages. The note under it explains why the burst check is information only.

If the node limit says "a lower limit", the node probe reached the limit of the client and not of the node. The node limit is then a range.

## Steps

One row for each step: the stage, the result, the p99 of small and large reads, the keep-up, and the CPU of the client. A step that broke a limit shows the reason. A step marked client-limited is not a storage result.

## Earlier attempts of repeated stages

If you repeated a stage with `--replace-from`, the report uses the new steps. It keeps the old steps here, graded the same way, so nothing is hidden.

## Pre-flight and probes

The network card, the path ceiling (a lower limit), the cold probe and the latency during searcher bursts. They are information only.

## Baselines

The baseline files that the report used: provider, region, run ID and date.

## What to do next

| Result | What to do |
|---|---|
| FIT | Keep the report. For a deployment at full scale, the BYOC performance tests confirm what the projection cannot. |
| NO FIT, a measured check | Read the reason and the step table. Fix the cause, then repeat only that stage. See [Repeat only some stages](run_a_validation.md#repeat-only-some-stages). |
| NO FIT, a projected check | The store needs more nodes or more network bandwidth for that tier. The report names the number. |
| NOT VERIFIED | Add what the report names, then build the report again with `synthetic-report`. |
| Slow steps after a large delete | The store may still run background cleanup. Wait a few hours and repeat. |
