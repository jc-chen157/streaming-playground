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

Run one path at a time with fresh destinations. Apicurio serves the writer schema. StarRocks Routine Load reads Kafka in both paths. The Python client compares the result with an independent calculation over the input.

## What we store {span=2}
| Stage | Contents |
|---|---|
| Raw event | 9 core fields, 100 flags and 100 numbers |
| User per hour | Company, organization, user, meter and UTC hour |
| 102 sums | Event count, units, 50 flag counts and 50 increments |
| Raw only | 50 diagnostic flags and 50 snapshots |

The catalog has 12 layouts. Each of user, organization and company has ten-minute, hourly, daily and lifetime versions. Organization reads use organization tables. A flag count answers how many events used a feature. It cannot recover the units associated with those events.

## Late usage {span=1}
```timeline v
09:03 | A user consumes 10 units
Flush | Flink emits an increment of 10
Late | The 09:01 event adds 2 units
Result | The 09:00 bucket holds 12 units
```

Flink clears emitted increments. Flink commits Kafka transactions after a successful checkpoint. The smoke check restarts a worker before a checkpoint and verifies the final total.

## Start locally {span=3}
Use Docker Compose and Bazelisk. Bazel builds the Java 21 simulator, Flink job and Python 3.12 client. Run from the checkout root. The first command only validates the four planned trials. Each check creates an isolated workspace and removes its containers afterward.

```bash
./scripts/usage plan benchmarks/starrocks/experiments/user-hourly.yaml
./scripts/usage check --case direct --profile local
./scripts/usage check --case runner --profile local
./scripts/usage check --case end-to-end --profile local-flink
```

For a live dashboard, run `USAGE_GRAFANA=1 ./scripts/usage up --workspace demo --profile local`. Open the printed Grafana port on 127.0.0.1. Run `./scripts/usage check --case query --workspace demo`, then `./scripts/usage down --workspace demo`.

## What the checks prove {span=2}
| Local check | Evidence |
|---|---|
| Kafka and Apicurio | The consumer matched archived Avro bytes after replay |
| StarRocks 4.1.4 | All 12 layouts matched the reference sums |
| Flink 2.2.1 | Recovery preserved late increments and excluded aborted transactions |
| Runner | Direct and Flink fixtures each observed six probes |
| Regression | The existing order job passed its own smoke test |

## Storage boundary {span=1}
**Local** runs the front end and backend together for correctness checks.

**NVMe** stores data on backend disks.

**Hybrid** uses compute nodes with an NVMe cache and remote object storage.

Dedicated hosts need separate qualification. No hardware comparison has run.

## After review {span=3}
Start with raw events versus user-hourly rollups. The example fixes the input seed, rate, meter and query. It reverses the order in the second block. Use a new study ID for each independent run.

```bash
spec=benchmarks/starrocks/experiments/user-hourly.yaml
./scripts/usage run "$spec" --study hourly-01
./scripts/usage verify hourly-01
./scripts/usage report hourly-01
```

Open `.usage-runs/hourly-01/reports/` to compare paired results. Check input hashes, failed attempts, freshness, lag and empty reads before interpreting latency. Use `./scripts/usage repeat hourly-01 --study hourly-02` for a new study. Use `./scripts/usage resume hourly-01 --failed-only` for a failed attempt.

The checkout contains the [setup instructions](../README.md), [field mapping](../contracts/usage/usage-schemas.yaml), [experiment runbook](../benchmarks/starrocks/README.md) and [storage setup](../infra/starrocks/profiles/README.md).
