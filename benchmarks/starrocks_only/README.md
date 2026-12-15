# Experiment 02 · Daily usage with preloaded StarRocks history

This benchmark measures the cost of maintaining daily usage while a common hourly table receives increments. A standalone Java 21 generator creates deterministic wide rows. A Java HTTP writer sends the frozen files straight to StarRocks with Stream Load. Python drives the schedule, queries, independent checks and offline reporting.

Every attempt owns a fresh StarRocks 4.1.4 FE and BE, in one local container with loopback-only ports. The default cap is 4 CPUs and 8 GiB for the pair, including a 2 GiB FE heap and 4 GiB BE budget. Grafana and Prometheus use a separate persistent project. No existing playground services, databases, jobs, topics or checkpoints are required. The runner never invokes the playground Makefile.

## Start here

Run from the repository root with Docker Desktop or Docker Engine, Compose v2 and Bazelisk available as `bazel`, `bazelisk`, `./bin/bazel` or `$BAZEL`. Leave room beyond the database cap for monitoring and client processes. Use a quiet host and record other workloads when interpreting results. Docker is required by `check`, `calibrate`, `run`, `resume` and `prepare --snapshot`.

```bash
cfg=benchmarks/starrocks_only/experiments/daily-history.yaml
./scripts/usage-starrocks plan "$cfg" --blocks 1
./scripts/usage-starrocks check --case daily-history
./scripts/usage-starrocks prepare "$cfg" --blocks 1
./scripts/usage-starrocks calibrate "$cfg" --study history-a-calibration
./scripts/usage-starrocks run "$cfg" --blocks 1 --study history-a-pilot
```

- **Plan** prints the resolved sizes, SQL, DDL and order. It creates no study.
- **Check** runs a small, unranked qualification with a two-day seed, duplicate label replay, a prior-day correction and all four read paths. It uses separate workspaces and a shortened MV schedule.
- **Prepare** creates or verifies the shared history and live traces. It estimates host and Docker space from a reusable slice before generating the rest. A run prepares missing files automatically.
- **Calibrate** restores the selected history in one fresh hourly-only database. It offers the requested rate and client count for a short interval. Check scheduling misses, achieved throughput and actual concurrent requests before choosing a fixed rate for all variants. The defaults offer 100 queries/s across eight connections. Capacity at this rate depends on your machine.
- **Run** executes one attempt at a time. A one-block pilot has four trials with **36 minutes of timed work** plus setup, history restoration, stabilization, verification and drain. For a four-block balanced run omit `--blocks 1` and choose a fresh study ID. The timed floor is then 144 minutes. A single pass is exploratory.

Run the following in a second terminal for live progress. The runner also logs phase transitions and 30-second heartbeats on stderr. The first trial estimates the fixed schedule. Subsequent estimates include the median elapsed time of completed attempts.

```bash
./scripts/usage-starrocks progress history-a-pilot --watch
```

## Reuse a verified hourly database

Use `--snapshot` to avoid loading and comparing the entire hourly history for each strategy. The [annual pilot](experiments/annual-10k.yaml) has 10,000 active users, 262,770,000 hourly rows, 10,950,000 daily keys, 5,000 live observations/s and two annual reads/s. Check local capacity before running this size. The annual configuration sets `mv_refresh_partitions: 7` to limit each initial MV refresh task to seven days under the same BE memory cap. The general default of zero keeps the original unbounded refresh. Both use the same scheduled cadence and require the full daily count before measurement.

```bash
cfg=benchmarks/starrocks_only/experiments/annual-10k.yaml
./scripts/usage-starrocks run "$cfg" --snapshot --study annual-10k-01
```

A first run builds the snapshot automatically. To pay the cost before a campaign, run `./scripts/usage-starrocks prepare "$cfg" --snapshot` beforehand. `calibrate` and the small `check` also accept `--snapshot`. Use it consistently across comparisons. Omit it to measure loading from an empty database.

1. A disposable builder loads the hourly table, checks the load receipts and compares every hourly row and daily result against the frozen files. It waits for stability, stops StarRocks, verifies clean shutdown without mounts, and captures a local Docker image. Allow extra Docker space for the retained image and a private writable layer. The image contains synthetic data, metadata and logs. Keep it local.
2. A cache key covers the history content, schema, verification code, Docker base image and resource settings. Changing QPS, projection or live traffic can reuse the same base. Each trial starts a separate container and verifies the pinned image ID, partition IDs, visible versions and counts. Dual writes still load the daily table. The rollup and MV still build from the hourly table. Every new daily result is compared with the reference.
3. After live traffic, the runner rechecks changed partitions at both grains, checks totals and validates every settled response. The study stores its own proof for offline verification. The comparison reports snapshot preparation, container startup, additional loads and initialization separately. Cache warmth and physical layout can differ from a fresh bulk load.

The builder retains evidence in `.usage-runs/.history/snapshots/<key>/` and its Docker image under `sr02-seed:<key>-<builder-id>`. Resume requires the original image ID. If Docker storage has been cleared, move the corresponding cache directory aside and start a new study. To retire a snapshot after all dependent trials finish, remove only its exact local image tag and matching cache directory. Archived reports and offline verification remain usable.

## Find the query rate each daily strategy can sustain

Run the sweep separately from the matched latency pilot. Use a new study ID and a quiet host. It builds or reuses the same verified snapshot automatically.

```bash
./scripts/usage-starrocks sweep benchmarks/starrocks_only/experiments/annual-10k.yaml --study annual-capacity-01
```

The runner starts a private container per strategy and keeps it warm as rates change. The common schedule is 2, 3, 5, 8, 13, 21 and 25 QPS. A strategy that keeps up at 25 advances to 34, 55, 89, 144 and at most 233. After overload it bisects the observed range to integer precision and repeats the highest passing rate, stepping down on a failed confirmation. Each strategy has a 16-step budget. A high CPU or memory reading triggers an extra stabilization wait. At 95% of the memory limit in combined process RSS, the runner stops increasing load and reconciles. To rerun a subset, repeat `--strategy explicit_daily`, `--strategy sync_rollup` or `--strategy async_mv` as needed under a new ID.

For a narrower follow-up, append `--confirm 9 10 11 12` to the sweep command with a fresh study ID. This replaces the adaptive progression with the specified rates followed by their reverse, using new live observations for each step. Provide one to eight distinct integer rates from 1 through 233.

Each step runs 20 seconds of warmup, 10 of ingestion and 90 of annual queries with ongoing writes, followed by a natural drain. All steps use distinct portions of one frozen live trace. A step passes if every scheduled query succeeds and at least 98% return within the measurement window. Successful-query percentiles include late completions and exclude skipped slots. The timed window uses fixed-rate arrivals across the configured clients. A limit is specific to this client, query mix, warm cache and duration. Compare the full throughput curves when an isolated slow request causes a missed slot.

Follow stderr or open `.usage-runs/starrocks-only/<study>/sweep.html`. The runner saves per-step summaries, CSV, Grafana samples, scan profiles, resource coverage, query logs and write receipts. It checks response shape and physical scans during each step, then verifies changed partitions against all live observations at the end of the strategy. There is no per-step settled replay. Interpret results only after reconciliation. The matched pilot's `verify`, `progress` and `resume` commands apply to the original study format.

## Compare daily layouts and scale ingestion

Run the paired comparison using the annual seed. The follow-up labels 03 and 01 refer to physical layout and ingestion scalability respectively. The original streaming study is separate. See the [benchmark findings and recommendations](../../docs/starrocks-usage-findings.md) for the results and their limits.

```bash
./scripts/usage-starrocks compare benchmarks/starrocks_only/experiments/annual-10k.yaml --study daily-layout-load
./scripts/usage-starrocks verify daily-layout-load
./scripts/usage-starrocks report daily-layout-load
```

Use a new ID to repeat the comparison. After an interruption add `--resume` to the first command to reuse completed, checksummed trials. The runner logs progress to stderr. The offline report opens at `.usage-runs/starrocks-only/<study>/report/index.html`, with window metrics, Grafana time series and per-arm evidence alongside it.

The command fixes 8 QPS, 10-second batches, two 90-second mixed windows per arm, and four hourly buckets. The first pair at 5,000 observations/s belongs to both experiments. The layout comparison varies calendar partitions, bucket count, hash columns and aggregate key order. The ingestion ladder uses the original daily partitions, alternating the first strategy through 10,000, 20,000, 40,000 and 80,000/s. It stops when one metric exceeds the predeclared gap in both windows in the same direction. The daily read result and physical partition size are independent. Daily hashes are verified before and after live writes regardless of calendar granularity.

## Compare hourly, daily and monthly reads across six layouts

Use the annual workload with four buckets, six additive measures per meter and the same active users. This command creates or reuses two verified seed images, one with daily and one with Monday-aligned weekly range partitions. Allow Docker space for both images. Their hourly and daily row digests must match for every day.

```bash
cfg=benchmarks/starrocks_only/experiments/annual-10k.yaml
./scripts/usage-starrocks matrix "$cfg" --prepare
./scripts/usage-starrocks matrix "$cfg" --study weekly-six
./scripts/usage-starrocks verify weekly-six
./scripts/usage-starrocks report weekly-six
```

Preparation is optional. The study command runs it if needed. Reuse the exact study ID and configuration to resume a stopped matrix. Completed trials are checked and skipped. Choose a new ID for a fresh run. Look for `report/index.html`, `queries.csv`, `windows.csv` and `grafana.csv` under the study directory. The report can be regenerated offline.

| ID | Daily query method | Hourly partitions | Daily partitions |
|---|---|---|---|
| A | Sync rollup | Daily | Daily |
| B | Explicit | Daily | Monthly |
| C | Sync rollup | Weekly | Weekly |
| D | Explicit | Weekly | Monthly |
| E | Explicit | Weekly | Weekly |
| F | Group at query time | Weekly | None |

The schedule mixes 40% hourly (24 hours or 7 days), 40% daily (30 or 365 days) and 20% monthly reads (3 or 12 calendar months). Half of each group uses each horizon. The two windows use distinct deterministic mixes at 8 requests/s with 16 clients. The hourly lookups stop just before the sparse live hour. Daily and monthly lookups include that hour, so the last month is partial. Only explicit layouts write a second stream. The runner checks response shape and actual scan profiles, then reconciles touched partitions against the frozen raw input and refolds one key per query family and meter after drain. Percentiles in the review pool successful requests from both windows. Keep misses and queueing in view. Each layout runs once, so the results support screening rather than a capacity guarantee.

## Test versioned hourly and daily upserts

The `upsert` command compares layout D (weekly hourly partitions, monthly daily partitions) using Aggregate Key increments and Primary Key absolute values. It runs six mixed windows per mode. Both methods publish changed keys every ten seconds during twelve simulated minutes, crossing one ten-minute boundary in the reserved hour.

```bash
./scripts/usage-starrocks upsert --check --study pk-check
./scripts/usage-starrocks upsert --prepare --study pk-seed
./scripts/usage-starrocks upsert --study pk-annual
./scripts/usage-starrocks verify pk-annual
./scripts/usage-starrocks report pk-annual
```

Choose new study names for a fresh run. Preparation is optional and requires room in Docker for the verified seed images and writable layers. The tiny check runs separately and verifies exact replay, stale values and downward corrections to both totals and maxima. To continue an interrupted timed run with the same code and inputs, use `upsert --resume --study pk-annual`. Evidence lives under `.usage-runs/starrocks-only/<study>/`, including the HTML report, CSVs, Grafana exports, query profiles and a record of the replay checks.

The Java generator supplies frozen increments. In the offline preparation step, `ten_minute.store_buckets` retains one active ten-minute map and stores successive versions of its changed keys. A separate reader in `ten_minute.freeze` combines the latest value of each closed bucket with the active bucket. The daily row also includes the previous 23 hours in the seed. When reading the version log, use the latest entry per key per bucket before summing. Use MAX for peaks. No Flink or cloud service is involved in this simulation.

The primary key contains the scoped user, meter and bucket timestamp with the partition date for hourly records. User attributes and measures are replaceable values. The initial rows use version zero. The live writer uses the [Stream Load merge condition](https://docs.starrocks.io/docs/sql-reference/sql-statements/loading_unloading/STREAM_LOAD/) on `snapshot_version`. Version numbers increase within the frozen trace. A retry at an equal version must carry identical data. Production would need a durable version source that survives restarts, a correction path for closed buckets, and independent recovery for the two HTTP destinations. This comparison does not make them atomic.

## Configure a study

The [example YAML](experiments/daily-history.yaml) supplies the defaults. A personal YAML file may contain only the settings you want to override. Unknown or duplicate keys are rejected. Keep the history seed, active users, observation rate, query trace and hardware fixed within a comparison. Use a new study ID for a different configuration.

| Study | YAML overrides from A | Preloaded hourly rows | Daily keys | Read span |
|---|---|---:|---:|---:|
| A | Defaults | 2,157,000 | 90,000 | 30 days |
| B | `history: {users_per_organization: 1000}` | 21,570,000 | 900,000 | 30 days |
| C | `history: {days: 365}` | 26,277,000 | 1,095,000 | 30 days |
| D | C plus `reads: {days: 365}` | Same as C | 1,095,000 | 365 days |

Only the first 100 users per organization are active in A–D. The population study adds dormant history. The active cohort, meters and deterministic request distribution remain the same. Every fourth read targets the first API key. Each request returns one row per populated UTC day for one scoped user and one meter. `reads.projection: narrow` selects six measures for that meter. `full` includes all measures and static attributes. Annual full-width replay can use substantial Python memory. Measure smaller configurations before scaling up.

### Data and correctness

The exclusive end is 31 January 2026 00:00 UTC. History spans all preceding hours except the last. It includes 23 hours on 30 January. With two synthetic observations per user, meter and completed hour, A starts at 4,314,000 observations. The deterministic generator emits hourly and daily gzip CSVs once in 100-user slices. It keys them by full tenant, time bounds and builder settings. Growing the dataset reuses overlapping slices. Repeated runs verify compressed checksums and the writer verifies decompressed content. Do not edit published manifests or shards.

The writer groups hourly slices within a day and small daily slices across at most seven days, with a 128 MiB uncompressed body limit per HTTP request. It connects directly to the trial BE's loopback port. Historical and live load labels include the private database, phase, grain, sequence and payload digest. Unknown outcomes never cause a retry under a different label. An unresolved or rejected transaction invalidates that attempt.

A sends 36 batches over six minutes. Each batch represents 10,000 logical observations collapsed to one row per key. The writer paces batch releases using a monotonic clock. Every batch includes probes scheduled at one-second intervals. We report visibility from scheduled observation time and from batch release. Both include HTTP queueing, database work and the 250 ms polling resolution. The live horizon is the beginning of the final simulated hour.

| Strategy | Data under test |
|---|---|
| `query_time` | Group hourly rows at read time |
| `explicit_daily` | Restore a separate daily table and send both increments on independent ordered HTTP queues. Count the physical work of both writes and each logical observation once |
| `sync_rollup` | Add and qualify a synchronous daily rollup after preload. Run the same SQL as the baseline and check the actual index |
| `async_mv` | Initialize a partitioned MV, require its first full refresh, then read it directly on a 30-second schedule. Sub-minute schedules lower the refresh minimum only on the disposable FE |

Every arm gets 60 seconds of warm-up, 120 seconds of ingestion with probes and 180 seconds of mixed traffic. At the default rate each trial schedules 18,000 mixed reads. The runner drains the actual loads and waits for a natural refresh in the MV arm. It verifies 4,674,000 logical observations at each grain, checks all 102 sums and three peaks, then issues the same 18,000 reads after writes stop. Frozen responses are checked against the independent fold. Startup, stabilization and verification are separate phases.

## Evidence and retries

The final stdout line links to `comparison.html`. A report revision contains an HTML page per strategy, including exclusions, phase tables, time series, scan evidence and Grafana measurements. CSVs retain individual attempts, paired changes, blocks, per-phase metrics, load receipts, coverage and Grafana series. Keep the folder hierarchy intact for links to raw files. The archive lives in `.usage-runs/starrocks-only/<study>/`. Shared input files live under `.usage-runs/.history/`. Set `USAGE_RESULTS_DIR` to relocate both before running any commands and use it consistently.

```bash
./scripts/usage-starrocks verify history-a-pilot
./scripts/usage-starrocks report history-a-pilot
./scripts/usage-starrocks resume history-a-pilot --failed-only
```

Verification and reporting work offline. A failed trial stops the study and retains its files. Resume checks the source, config, inputs and previous evidence, then uses fresh resources for incomplete trials. A changed image or limit across arms, changed trace, unresolved load, missing scan, missed slot, failed answer, wrong totals or poor metric coverage prevents a scored comparison. A changed experiment requires a new study. A warm cache and a fixed offered rate cannot by themselves establish saturation.

Grafana is on by default at [the Experiment 02 dashboard](http://127.0.0.1:13031/d/starrocks-history/daily-history). Follow each printed workspace link. To change the port set `SR02_GRAFANA_PORT`. Set `USAGE_GRAFANA=0` to skip the monitoring project while retaining the local recorder. Trial cleanup removes only the trial project and its volumes. Stop the dedicated monitoring backend after your last trial with the following command. The next monitored run starts it again.

```bash
docker compose -p sr02-monitor -f benchmarks/starrocks_only/monitor.yaml stop
```

Run unit tests with `./bin/bazel test //benchmarks/starrocks_only/...` or the Bazelisk command on your PATH.
