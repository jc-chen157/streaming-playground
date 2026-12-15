---
template: sheet
theme: blueprint
title: StarRocks usage playground
subtitle: Two ways to process one stream of metered activity
---
The first experiment asks how much read time an hourly rollup saves and what it costs at ingestion. The setup checks establish correctness. Performance results will come from separate studies.

## Follow one event {span=3}
```flow LR
Java simulator -> Kafka: Avro
Kafka -> StarRocks: direct
Kafka -> Flink: alternative
Flink -> Kafka deltas: on flush
Kafka deltas -> StarRocks: committed
StarRocks -> Python: SQL
```

Local development runs both paths on the same input. Experiments run one path at a time with fresh destinations. Apicurio serves the writer schema. StarRocks Routine Load reads Kafka in both paths. The Python client compares the result with an independent calculation over the input.

## What we store {span=2}
| Stage | Contents |
|---|---|
| Raw event | 12 shared fields plus 50 fields per meter, 162 in total |
| API | Successful calls in one batch |
| Storage | Object size in bytes multiplied by seconds held |
| Data transfer | Outbound payload bytes, excluding retries |
| User per hour | Company, organization, user, meter and UTC hour |
| 102 sums | Event count, units, 50 flag counts and 50 increments |
| User peaks | Largest single increment, round-trip time and queue depth |
| Fixed per user | Creation time, signup region and signup channel |
| Raw only | 48 details about the calls, storage sample or transfer |

One event carries one meter. Unrelated fields stay at their defaults. The catalog has 12 layouts. Each of user, organization and company has ten-minute, hourly, daily and lifetime versions. Organization reads use organization tables. A batch of eight cached calls contributes one event and eight requests.

## Late usage {span=1}
```timeline v
09:03 | A user makes 10 API calls
Flush | Flink emits an increment of 10
Late | The 09:01 event adds 2 units
Result | The 09:00 bucket holds 12 calls with a peak batch of 10
```

Flink clears emitted increments. Flink commits Kafka transactions after a successful checkpoint. The isolated recovery check restarts a worker before a checkpoint and verifies the final total.

## Start locally {span=3}
Run `make up` once from the checkout root. The stack starts in the background. Open the [generator](http://127.0.0.1:8090/) and start a run. Follow the [Kafka topics](http://127.0.0.1:8089/), [Flink job](http://127.0.0.1:8081/) and [Grafana metrics](http://127.0.0.1:3000/d/starrocks-usage/starrocks-usage-experiments?var-workspace=dev).

Use `make sql` to inspect the results after both paths drain. Compare each meter separately.

```sql
SELECT 'direct' AS path, meter_id, SUM(event_count) AS events, SUM(usage_units) AS units
FROM usage_direct.usage_user_hourly GROUP BY meter_id
UNION ALL
SELECT 'flink', meter_id, SUM(event_count), SUM(usage_units)
FROM usage_flink.usage_user_hourly GROUP BY meter_id
ORDER BY meter_id, path;
```

Run `make smoke` to check readiness. `make down` takes a Flink savepoint and leaves Kafka and Apicurio running. Use `make down-all` to stop all development services and preserve data. Development and experiment workspaces have separate brokers, databases and metrics stores.

## What the checks prove {span=2}
| Local check | Evidence |
|---|---|
| Kafka and Apicurio | The consumer matched archived Avro bytes after replay |
| StarRocks 4.1.4 | All 12 layouts matched the reference sums |
| Flink 2.2.1 | Recovery preserved late increments and excluded aborted transactions |
| Runner | Direct and Flink fixtures each observed six probes |
| Spring Boot generator | Live acknowledgements match Kafka partition offsets |

## Storage boundary {span=1}
**Local** runs the front end and backend together for correctness checks.

**NVMe** stores data on backend disks.

**Hybrid** uses compute nodes with an NVMe cache and remote object storage.

Dedicated hosts need separate qualification. No hardware comparison has run.

## After review {span=3}
Start with raw events versus user-hourly rollups. The example fixes the input seed, rate, meter mix and query. It reverses the order in the second block. Use a new study ID for each independent run.

```bash
spec=benchmarks/starrocks/experiments/user-hourly.yaml
./scripts/usage run "$spec" --study hourly-01
./scripts/usage verify hourly-01
./scripts/usage report hourly-01
```

Open `.usage-runs/hourly-01/reports/` to compare paired results. Check input hashes, failed attempts, freshness, lag and empty reads before interpreting latency. Use `./scripts/usage repeat hourly-01 --study hourly-02` for a new study. Use `./scripts/usage resume hourly-01 --failed-only` for a failed attempt.

The checkout contains the [setup instructions](../README.md), [field mapping](../schemas/usage/usage-schemas.yaml), [experiment runbook](../benchmarks/starrocks/README.md) and [storage setup](../infra/starrocks/profiles/README.md).
