# StarRocks for usage-based billing

How should a SaaS product serve hourly usage charts, daily statements and monthly totals while events keep arriving? This proof of concept uses synthetic API requests, storage consumption and data transfer. The same approach can apply to ad tech analytics, energy metering and other time-based measurements.

**Start with the meaning of each write.** If the producer publishes a running total that can be corrected, use versioned Primary Key upserts. If it publishes independent contributions that can be applied exactly once, a synchronous rollup is a strong single-write option.

[Detailed report (PDF)](../reports/starrocks-2026-12-14/output/pdf/starrocks-review.pdf) · [Interactive report (download and open locally)](../reports/starrocks-2026-12-14/index.html) · [Grafana metrics (ZIP)](../reports/starrocks-2026-12-14/grafana-metrics.zip)

## Two designs worth testing

| Decision | C · Synchronous rollup | D · Two direct writes |
|---|---|---|
| What the producer sends | One hourly contribution per changed key | One hourly total and one daily total per changed key |
| Hourly storage | Aggregate Key table, partitioned by week | Primary Key table, partitioned by week |
| Daily storage | StarRocks maintains a daily index in the same weekly partitions | The producer updates a separate Primary Key table, partitioned by month |
| Monthly reads | Group daily results by calendar month | Group daily rows by calendar month |
| Main operational risk | Replaying a contribution can overcount usage | One write can succeed before the other, so both destinations need reconciliation |

These are recommendations for two different write contracts. The six-layout experiment first compared **increments** across all layouts. A separate experiment then tested **cumulative upserts** on D.

**A partition describes storage. A bucket timestamp describes what a row measures.** In D, a monthly partition contains individual daily totals. A query for a year can still return one row per day. Neither design needs a separate monthly table.

For either design, identify usage by company, organization, user, meter and UTC bucket start. Keep the meter in every grouping. Adding API requests to bytes transferred would produce a meaningless total.

### Why the distinction matters

Suppose one user's API counter reports 100 calls at 14:10 and 250 at 14:20 for the same hour. The correct total is 250.

| Producer contract | First write | Second write | How StarRocks gets 250 |
|---|---:|---:|---|
| Independent contributions | 100 | 150 | Add the two contributions |
| Running totals | 100, version 1 | 250, version 2 | Replace the older value for the same key |

Sending both running totals to a `SUM` column gives 350. Using `MAX` would also fail if a later correction lowered the total. In a StarRocks 4.1.4 compatibility check, an Aggregate Key column using `REPLACE` accepted the hourly overwrite, but StarRocks rejected a synchronous daily rollup that omitted the hour key.

StarRocks documents [synchronous rollups](https://docs.starrocks.io/docs/using_starrocks/Materialized_view-single_table/) for Aggregate Key and Duplicate Key tables. With either model, the producer must prevent duplicate contributions. For Primary Key tables, the [Stream Load merge condition](https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/STREAM_LOAD/) accepts an equal or higher version. Use a durable version sequence per key and require identical contents for retries of the same version.

## What ran

The [streaming pilot](../benchmarks/starrocks/README.md) exercised Kafka, Flink and StarRocks together. The [development Flink job](../jobs/flink/usage-aggregation-java/README.md) emits hourly increments every ten seconds by default, with an optional daily branch.

The [direct benchmark](../benchmarks/starrocks_only/README.md) isolated StarRocks. Java generated deterministic history and sent batches over HTTP Stream Load. Python scheduled queries, checked the physical scan paths and compared settled results with independently computed totals. Grafana captured server metrics.

| Annual workload | Setting |
|---|---|
| Database | StarRocks 4.1.4, one frontend and one backend sharing four CPU cores and 8 GiB in Docker |
| Population | 10,000 users across two companies and ten organizations |
| History | 365 UTC days, 262,770,000 hourly rows and 10,950,000 daily keys. The last hour was reserved for live activity. |
| Measures | 102 sums and three maxima, plus immutable signup attributes |
| Live input | 5,000 logical observations/s, published every ten seconds unless varied |
| Read scope | One company, organization, user and meter per request, with six relevant measures |

These are local measurements on synthetic data. The design supports grouping by other entities when attribution is well defined. The benchmark did not establish performance for organization-wide scans, production traffic or a distributed cluster.

## What changed read performance

The matched layout comparison offered eight queries per second during live ingestion. Each configuration ran two consecutive 90-second windows. All 8,640 requests completed. The table shows **client p95 latency in milliseconds**, pooled by query type across both windows.

| Layout | How daily totals are produced | Hourly partitions | Daily partitions | 7 days of hourly rows | 365 days of daily rows | 12 monthly totals |
|---|---|---|---|---:|---:|---:|
| A | Synchronous rollup | Daily | Daily | 44.2 | 203.7 | 204.5 |
| B | Two direct writes | Daily | Monthly | 31.2 | 30.1 | 26.0 |
| C | Synchronous rollup | Weekly | Weekly | 27.5 | 73.0 | 64.3 |
| D | Two direct writes | Weekly | Monthly | 29.3 | 32.7 | 27.9 |
| E | Two direct writes | Weekly | Weekly | 30.0 | 74.1 | 63.5 |
| F | Group hourly rows at query time | Weekly | No daily table | 33.1 | 172.8 | 164.1 |

Three comparisons explain the recommendation.

- **C versus E isolates the write method.** With weekly partitions on both sides, annual daily reads took 73.0 and 74.1 ms. The synchronous rollup was competitive with a separate daily table.
- **E versus D isolates daily partitioning.** Changing only the daily table from weekly to monthly partitions reduced the number of tablets touched by sampled annual queries from 53 to 13. P95 fell from 74.1 to 32.7 ms.
- **B versus D tests the hourly partition interval.** B was slightly faster for annual daily reads. D used 17.17 GiB overall versus 20.95 GiB for B, with similar short-range performance. Test retention and repair costs before choosing between them.

The earlier four-way pilot also tested a materialized view refreshed every 30 seconds. At two annual queries/s its daily visibility p95 was 36.9 seconds, versus about 10.5 seconds for the other methods. That lag matters when a customer expects recent usage to appear quickly.

## What changed when we published running totals

The separate D comparison covered 12 simulated minutes, 3.6 million new observations per method and a ten-minute boundary. Both methods reconciled to **529,140,000 observations** across the seed and live data.

| Metric | Aggregate Key increments | Versioned Primary Key upserts |
|---|---:|---:|
| Median time until both writes were acknowledged | 337 ms | 411 ms |
| Daily visibility p95, including batching | 10.45 s | 10.51 s |
| Annual daily query p95 | 34.3 ms | 38.7 ms |
| Mean share of the four-core CPU budget | 9.53% | 9.85% |

Upserts took about 22% longer per batch at the median. They also let the writer safely resend the latest snapshot and reject a stale one in this test. A separate check lowered a total from 250 to 180 and a peak from 150 to 90.

### Keeping ten-minute bookkeeping separate

The [snapshot simulator](../benchmarks/starrocks_only/ten_minute.py) retained an active ten-minute map and persisted successive versions of changed keys to local files. A separate step reconstructed the hourly and daily rows before the timed writes. A ten-minute bucket could be published every ten seconds while it was still open.

For a production design, keep the latest version of each ten-minute bucket in durable storage. Combine up to six buckets into an hourly total and up to 24 UTC hours into a daily total. Sum additive measures and take the maximum of recorded peaks. A correction to an older bucket must recompute the affected hour and day, including any peak that may decrease.

### Proposed deployment

Start with one StarRocks shared-data cluster. Use a Primary Key table for the ten-minute bookkeeping records and S3 for durable storage. Let compute nodes cache frequently read data on local NVMe. Choose one serving path based on the producer contract.

- **C, finalized contributions.** Flink assigns each completed interval to its hour and publishes its contribution once. The hourly Aggregate Key table combines the contributions. StarRocks maintains the daily rollup. Define a separate repair procedure for corrected intervals.
- **D, replaceable totals.** A worker reads the stored intervals and publishes versioned hourly and daily totals to two Primary Key tables. Track the last successful publication for each destination so a retry can repair a partial write.

Flink can discard a closed bucket only when it can recover that bucket elsewhere. Checkpoints, deduplication and late events still need recovery policies. If C publishes only when a ten-minute interval closes, customers may wait ten minutes plus any lateness allowance. The roughly ten-second freshness figures above came from ten-second releases. The direct test excluded production recovery costs and did not make the two writes atomic.

## Capacity and the next benchmark

- **Read pressure.** On the original daily partitions, dual writes and rollup both passed twice at 12 annual queries/s. At 25 offered queries/s they completed 18.23 and 16.11 within the window, respectively, and each used over 98% of the CPU cap. The asynchronous view completed 11.56. The weekly and monthly layouts and versioned upserts need their own capacity sweeps.
- **Write pressure.** At 80,000 logical observations/s, the generator emitted about 3,001 hourly rows/s. Most keys were already active at 20,000 observations/s. Increase distinct active keys or shorten the flush interval to measure the database's physical ingestion limit.
- **Storage.** Test cold and warm reads against a local-storage backend under matched resource limits. Measure remote bytes, requests, cache hits, compaction and cost per successful read. StarRocks documents [shared-data caching](https://docs.starrocks.io/docs/deployment/deploy_shared_data_manually/), [Primary Key index storage](https://docs.starrocks.io/docs/table_design/table_types/primary_key_table/) and [synchronous materialized views in shared-data clusters](https://docs.starrocks.io/docs/sql-reference/sql-statements/materialized_view/CREATE_MATERIALIZED_VIEW/). This repository has no measured cloud cost or latency result.

Before using either design for billing, test delayed delivery, replay after a restart, partial success across tables and downward corrections. Require correct totals after recovery. Repeat the finalists in alternating order under the intended latency and freshness budgets.

## Reproduce the comparison

From the repository root, with Bazelisk and Docker available, preview the annual configuration and run the small correctness check first.

```bash
cfg=benchmarks/starrocks_only/experiments/annual-10k.yaml
./scripts/usage-starrocks plan "$cfg"
./scripts/usage-starrocks upsert --check --study snapshot-check-01
```

The [direct benchmark runbook](../benchmarks/starrocks_only/README.md) covers the six-layout `matrix`, versioned `upsert` comparison, verification and offline reports. Use a fresh study ID for each independent run. The annual inputs and Docker images were retired after verification. Rebuilding them can take hours and substantial disk space.

To review the recorded measurements without running services, download the [Grafana export](../reports/starrocks-2026-12-14/grafana-metrics.zip). In `panel-samples.csv`, filter to study `weekly-six`, trial `D/1/window-1` and phase `measure`. The dashboard samples and the underlying source counters describe overlapping activity. Keep them separate.
