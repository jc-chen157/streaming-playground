# Streaming Playground

A local, observable playground for learning modern streaming systems. The usage benchmark compares direct StarRocks ingestion with a Java 21 Flink job.

**[StarRocks benchmark findings and recommendations](docs/starrocks-usage-findings.md)** — A SaaS usage-based billing example with 10,000 users and a year of history. Compare synchronous rollups, separate daily tables and versioned upserts, with [the full report](reports/starrocks-2026-12-14/output/pdf/starrocks-review.pdf) and [Grafana measurements](reports/starrocks-2026-12-14/grafana-metrics.zip).

## Shared local development

Start Docker Desktop or Docker Engine, install a recent Compose v2 with `!override` support and make Bazelisk available as `bazel` or `bazelisk`. Run from the repository root.

```bash
make up
```

Open the [Spring Boot generator](http://127.0.0.1:8090/) and click **Start generation**. The command builds the Java 21 applications, starts one private Compose network, registers the schemas, submits `usage-aggregation-dev` and waits for 14 Routine Load jobs. Services run in the background. Startup generates no events. Both `make demo` and `./scripts/usage ui` use the same stack.

| Service | Default address |
|---|---|
| Usage generator | [127.0.0.1:8090](http://127.0.0.1:8090/) |
| Kafka and Kafka UI | `localhost:9092` · [127.0.0.1:8089](http://127.0.0.1:8089/) |
| Apicurio | [Registered subjects](http://127.0.0.1:8085/apis/ccompat/v7/subjects) |
| Flink | [127.0.0.1:8081](http://127.0.0.1:8081/) |
| StarRocks | SQL on `127.0.0.1:9030` · [FE](http://127.0.0.1:8030/) · [BE](http://127.0.0.1:8040/) |
| Development Grafana | [Usage dashboard](http://127.0.0.1:3000/d/starrocks-usage/starrocks-usage-experiments?var-workspace=dev) |

Use StarRocks user `root` with a blank password on this loopback-only playground. `make up` ends with the service URLs and client addresses, including port overrides from [the environment settings](.env.example). Run `make urls` to print them again without restarting services.

### Compare the same events

Run `make sql` for the bundled MySQL client. StarRocks consumes `usage.events.v1` into `usage_direct.raw` and all twelve user, organization and company rollups. Flink consumes that same topic and emits one delta per active user, meter and UTC hour at each 10-second processing-time boundary. It checkpoints every five seconds. StarRocks reads committed records from `usage.user-hourly-deltas.v1` into `usage_flink.usage_user_hourly`.

```sql
SELECT 'direct' AS path, meter_id, SUM(event_count) AS events, SUM(usage_units) AS units
FROM usage_direct.usage_user_hourly GROUP BY meter_id
UNION ALL
SELECT 'flink', meter_id, SUM(event_count), SUM(usage_units)
FROM usage_flink.usage_user_hourly GROUP BY meter_id
ORDER BY meter_id, path;
```

Allow both pipelines to drain after stopping generation. Compare the two rows for each meter. Adding the two paths together would count the same events twice. For diagnostics run `SHOW ROUTINE LOAD FROM usage_direct` or `SHOW ROUTINE LOAD FROM usage_flink`.

### Lifecycle

- `make up` starts the whole stack on first use. When Kafka and Apicurio are healthy, their Compose configurations match and topic setup succeeded, it skips the broker, registry and topic initializer. It reuses live jobs and existing tables.
- `make down` stops the generator, saves Flink state and stops Flink, StarRocks, Kafka UI and monitoring. Kafka and Apicurio keep running on ports 9092 and 8085 by default. Run `make up` to resume with the latest build.
- `make down-all` also stops Kafka and Apicurio and removes the development containers. Named volumes preserve Kafka, registry data, StarRocks, checkpoints and Grafana.
- Use `make smoke` for a read-only readiness check and `make ps` or `make logs` for container diagnostics.
- `make clear-check` checks readiness without deleting data. Stop generation and any external Kafka writers first.
- **`make clear` permanently empties the 14 managed StarRocks usage tables** in `usage_direct` and `usage_flink`. It waits for Kafka offsets and Flink totals to catch up, briefly pauses the generator during truncation, and preserves tables, Routine Load jobs, Kafka data and offsets, Flink state, Grafana and experiments. Keep writers idle until it finishes. If interrupted, retry before sending new events because each table clears separately.
- `make reset` deletes the development volumes, including all usage data and checkpoints. Use it only when intentionally starting over. The launcher refuses to replay into populated tables if their loaders are missing.
- `make test` runs the Java and Python tests without launching a cluster.

The development project is `streaming-playground-dev`. The commands below use separate Compose projects, brokers, tables and checkpoints. Development services and experiments still compete for host resources. Run `make down-all` before collecting comparative performance results.

## StarRocks usage benchmark

[Experiment 01 · Daily usage](benchmarks/starrocks/README.md#experiment-01--daily-usage) compares Flink, a synchronous StarRocks rollup, an asynchronous MV and aggregation at query time. The [settings file](benchmarks/starrocks/experiments/user-daily-strategy.yaml) controls the workload and resource limits. Each run produces a comparison and one offline HTML report per configuration.

[Experiment 02 · StarRocks only](benchmarks/starrocks_only/README.md) loads synthetic history directly into StarRocks, then runs concurrent reads and writes. Its separate runner compares partition layouts, query rates and update semantics without starting Kafka or Flink.

The [architecture and setup guide](docs/usage-benchmark.html) covers the usage benchmark. Open it locally in a browser. It uses Bazel 8.4.2, Java 21, Python 3.12, Kafka 4.3.1, Apicurio 3.3.0, StarRocks 4.1.4 and optionally Flink 2.2.1.

Install Bazelisk as `bazel` or `bazelisk` and start Docker with Compose v2 or newer. The usage launcher also accepts an absolute `BAZEL` path or an untracked `bin/bazel` in this checkout. Bazel fetches pinned tools and dependencies on the first build. This checkout disables convenience symlinks. Use `bazel info bazel-bin` to locate build outputs. The ARM64 local checks used Docker Desktop with about 16 GiB assigned. The local all-in-one FE and BE demonstrate correctness only.

```bash
# Preview only. No containers or benchmark runs.
./scripts/usage plan benchmarks/starrocks/experiments/user-hourly.yaml

# Each of these creates a disposable isolated project and retains local evidence.
./scripts/usage check --case replay --profile kafka
./scripts/usage check --case direct --profile local
./scripts/usage check --case query --profile local
./scripts/usage check --case layouts --profile local
./scripts/usage check --case runner --profile local
./scripts/usage check --case end-to-end --profile local-flink
```

### Monitor an experiment in Grafana

Local experiments and checks start Grafana by default. Set `USAGE_GRAFANA=0` to opt out. Run either short fixture to start the shared [usage dashboard](http://127.0.0.1:13030/d/starrocks-usage/starrocks-usage-experiments) and generate traffic.

```bash
./scripts/usage check --case runner --profile local
./scripts/usage check --case runner --profile local-flink
```

Open the final printed link for the exact workspace and time range. The runner removes its temporary services and leaves Grafana and Prometheus running. See the [monitoring guide](benchmarks/starrocks/README.md#monitor-in-grafana) for longer experiments, CPU interpretation and shutdown.

For an interactive session run `./scripts/usage up --workspace demo --profile local`. Follow the printed link, run `./scripts/usage check --case query --workspace demo` and finish with `./scripts/usage down --workspace demo`. Each check creates temporary tables and removes them on completion. Flink recovery requires a completely fresh topic pair.

```bash
bazel test //:python_deps_test //schemas/usage/... //producers/usage-generator-java/... \
  //jobs/flink/usage-aggregation-java/... //benchmarks/starrocks/...
```

See [usage schemas](schemas/usage/README.md), [generator](producers/usage-generator-java/README.md), [Flink recovery](jobs/flink/usage-aggregation-java/README.md), [storage qualification](infra/starrocks/profiles/README.md) and the [experiment runbook](benchmarks/starrocks/README.md).
