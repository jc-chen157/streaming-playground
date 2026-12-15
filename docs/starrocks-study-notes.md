# StarRocks study notes

## Foundations · Start here

[How StarRocks fits together](./starrocks-foundations.html) follows one coffee sale into a table and a city revenue query back out.

**My map of the system**

- What the front end knows and what workers do —
- How a catalog differs from a storage location —
- Why a new version can change a sale while the old file stays intact —
- What the optimizer can skip with a partition, an index or a materialized view —

**First discussion** · A dashboard answers in 40 ms but misses the latest sale. Where would I look first, and what evidence would change my mind?

**What we concluded** —

## Streaming workshop · After the foundations

**Starting question** · How much usage should we aggregate before someone opens the dashboard?

We’re using the [proposed usage benchmark](../.agent/plans/starrocks-usage-benchmark/architecture-plan.md) as a case study. The [order pipeline](../README.md) already exists. The StarRocks examples below are design exercises. No benchmark results or deployment choices are settled.

## Discussion log

### 1. What does one message mean? · Slides 3–5

At 09:03 a user reports 3 units. At 09:08 the same user reports 5 units for the same meter. A third Kafka record repeats the second event ID and value.

- **My prediction for increments** —
- **My prediction for running totals** —
- **Where I would detect a repeated event** —
- **What changes if the older record arrives last** —
- **What we concluded** —

### Questions to revisit

| Slides | Question | My notes |
| --- | --- | --- |
| 6–8 | Which question would an hourly summary make impossible? | |
| 9–10 | What would prove a query spends most of its time moving data? | |
| 11–12 | How stale may a dashboard be after a late event? | |
| 13–15 | How much history needs fast access when the local cache is full? | |

## Working reference

StarRocks is a distributed analytical SQL database. Its [columnar engine](https://docs.starrocks.io/docs/introduction/Features) can read selected columns and process batches of values across workers. That matters when the usage event has 200 features but a chart needs only five.

### Getting data in

- **Direct from Kafka.** [Routine Load](https://docs.starrocks.io/docs/integrations/streaming/kafka/RoutineLoad/) tracks Kafka progress as it loads batches. Two distinct offsets can legitimately contain the same business event. Check the Avro framing, Apicurio endpoint and UTC conversion with a fixture before assuming compatibility.
- **Through Flink.** The [existing job](../jobs/flink/order-analytics-java/src/main/java/dev/streamingplayground/ecommerce/OrderAnalyticsJob.java) groups orders by category and currency in one-minute event-time windows. Each [output](../contracts/ecommerce/order-analytics-v1.avsc) is a final window total. A target key for those totals needs the window start, category **and currency**. In contrast, the proposed metering job would emit additive partials. Verify [sink compatibility and checkpoint semantics](https://docs.starrocks.io/docs/loading/Flink-connector-starrocks) for a direct Flink sink.
- **From an application.** [Stream Load](https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/STREAM_LOAD/) accepts HTTP batches. Inspect the response body and filtered row count. If publication times out, check visibility before resending. Retain the original label for retries of the same batch.

### Three behaviors, four table models

Assume three successive full writes of 3, 5 and 5 to a single key, with no version guard. The [table model](https://docs.starrocks.io/docs/table_design/table_types/) decides what a query can see.

| Behavior | Table model | Visible result | What to watch |
| --- | --- | --- | --- |
| Preserve | Duplicate Key | Three rows | Repeats survive. Keep event IDs to investigate them. |
| Combine | Aggregate Key with SUM | 13 | Each accepted increment contributes again. |
| Replace | Primary Key | 5 | The index locates the old row during the write. Guard against older snapshots. |
| Replace | Unique Key | 5 | The engine reconciles versions at read time. |

**Key choice matters.** If a producer repeats a stable event ID, a Primary Key table keyed by that ID can hold one immutable event per ID, followed by a SQL sum. Keying by user and hour instead would overwrite different increments in that hour. Once an additive table has discarded event IDs, it cannot tell a duplicate from another genuine increment of the same size.

[Aggregate tables](https://docs.starrocks.io/docs/table_design/table_types/aggregate_table/) combine matching rows within a batch, during background compaction and at query time. A single row in the result doesn’t reveal how much work happened at ingestion.

## Small SQL lab · Slides 6–12

The syntax follows the StarRocks 4.1 docs. The example totals were checked independently. The commands have not been run on StarRocks. Use a fresh local database and run each insert once. Repeating an insert is an extra contribution.

### Start an isolated lab

This example adapts the [Docker quickstart](https://docs.starrocks.io/docs/quick_start/shared-nothing/) for loopback access. The default image tag can change. Record the actual version and pin a release before comparing deployments. Once the server is ready, connect with a MySQL client.

```sh
docker run -d --name starrocks-study \
  -p 127.0.0.1:9030:9030 -p 127.0.0.1:8030:8030 -p 127.0.0.1:8040:8040 \
  starrocks/allin1-ubuntu
mysql -h 127.0.0.1 -P 9030 -u root
```

```sql
SHOW FRONTENDS;
SHOW BACKENDS;
CREATE DATABASE sr_usage_study;
USE sr_usage_study;
SET time_zone = '+00:00';
```

Check that the FE and BE report alive. The single replica below is for the one-BE exercise. Stop the container afterward with `docker stop starrocks-study`.

### Store increments and read the organization total

The loader has already rounded event times down to the UTC hour. The [daily partition](https://docs.starrocks.io/docs/table_design/data_distribution/expression_partitioning/) controls which days a query can skip. The [bucket key](https://docs.starrocks.io/docs/best_practices/bucketing/) spreads users across tablets. The aggregate key defines when two rows combine. Its leading columns also support company and meter filters.

```sql
CREATE TABLE usage_hourly (
    company_id BIGINT NOT NULL,
    meter_id INT NOT NULL,
    hour_utc DATETIME NOT NULL,
    org_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    units BIGINT SUM DEFAULT "0"
)
AGGREGATE KEY (company_id, meter_id, hour_utc, org_id, user_id)
PARTITION BY date_trunc('day', hour_utc)
DISTRIBUTED BY HASH(user_id) BUCKETS 2
PROPERTIES ("replication_num" = "1");

INSERT INTO usage_hourly VALUES
    (7, 1, '2026-12-01 09:00:00', 70, 701, 3),
    (7, 1, '2026-12-01 09:00:00', 70, 701, 5),
    (7, 1, '2026-12-01 09:00:00', 70, 702, 4),
    (7, 2, '2026-12-01 09:00:00', 70, 701, 90),
    (7, 1, '2026-12-02 00:00:00', 70, 701, 40);

SELECT org_id, SUM(units) AS total_units
FROM usage_hourly
WHERE company_id = 7 AND meter_id = 1
  AND hour_utc >= '2026-12-01 00:00:00'
  AND hour_utc <  '2026-12-02 00:00:00'
GROUP BY org_id;
```

**Expected result** · Organization 70 has **12 units**. User 701 contributes 8 and user 702 contributes 4. Meter 2 and midnight the next day both fall outside the query.

### Add an organization summary and a late event

This [asynchronous MV](https://docs.starrocks.io/docs/sql-reference/sql-statements/materialized_view/CREATE_MATERIALIZED_VIEW/) uses manual refresh so we can observe stale data. [WITH SYNC MODE](https://docs.starrocks.io/docs/sql-reference/sql-statements/materialized_view/REFRESH_MATERIALIZED_VIEW/) makes the client wait for this particular refresh. The view still uses manual refresh afterward.

```sql
CREATE MATERIALIZED VIEW org_hourly
DISTRIBUTED BY HASH(org_id) BUCKETS 2
REFRESH DEFERRED MANUAL
PROPERTIES ("replication_num" = "1")
AS SELECT company_id, meter_id, hour_utc, org_id, SUM(units) AS total_units
FROM usage_hourly
GROUP BY company_id, meter_id, hour_utc, org_id;

REFRESH MATERIALIZED VIEW org_hourly WITH SYNC MODE;
SHOW MATERIALIZED VIEWS;

INSERT INTO usage_hourly VALUES
    (7, 1, '2026-12-01 09:00:00', 70, 702, 2);

SELECT total_units FROM org_hourly
WHERE company_id = 7 AND meter_id = 1 AND org_id = 70
  AND hour_utc = '2026-12-01 09:00:00';
```

1. Compare the direct view read (**12**) with the original base query (**14** under default consistency). The late event belongs to the previous hour.
2. Repeat the refresh statement and direct view read. Both should now give **14**.
3. Prefix the original base query with `EXPLAIN`. Look for the selected scan table. A successful refresh alone does not prove [query rewrite](https://docs.starrocks.io/docs/using_starrocks/async_mv/use_cases/query_rewrite_with_materialized_views/). The optimizer may prefer the tiny base table.
4. Try [EXPLAIN ANALYZE](https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_text_based_analysis/). Compare scan bytes, input and output rows at aggregation, and exchange bytes in the [profile](https://docs.starrocks.io/docs/best_practices/query_tuning/query_profile_operator_metrics/). A single worker may have little network traffic.

**Alternative to test** · A [synchronous rollup](https://docs.starrocks.io/docs/using_starrocks/Materialized_view-single_table/) keeps eligible single-table summaries current during loading. Check [base-table support](https://docs.starrocks.io/docs/table_design/table_types/table_capabilities/) and measure the write cost. A summary grouped by organization can’t answer a filter on an individual user.

## Deployment and experiment notes · Slides 13–15

The [front end](https://docs.starrocks.io/docs/introduction/Architecture/) owns metadata and plans queries. For high availability, use [three voting FEs](https://docs.starrocks.io/docs/deployment/deploy_manually/) including the leader. The worker and storage choices are separate from the table model.

| Data location | What to provision | What to measure |
| --- | --- | --- |
| Shared-nothing | Backend nodes with local replicated storage | Disk use, replica balance, data movement when adding nodes |
| Shared-data | Compute nodes, shared object storage or HDFS, local cache | Cold and warm latency, cache hits, remote bytes |
| Existing lake tables | An [external catalog](https://docs.starrocks.io/docs/data_source/catalog/iceberg/) on either cluster | File pruning and remote reads, separately from native ingestion |

### Decisions still open

- Finest time interval and retention horizon —
- Acceptable delay from producer to visible row —
- Query p95 target and concurrent readers —
- Duplicate policy and late corrections —
- Next experiment and what would change my mind —

For each trial, compare identical source offsets at the same offered rate. Check exact totals first. Track Kafka lag and compaction backlog while queries run. Record query latency separately from data freshness.
