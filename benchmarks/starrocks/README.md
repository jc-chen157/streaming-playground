# Running a StarRocks usage experiment

Run commands from the repository root. Use the [setup instructions](../../README.md) for Bazel, Docker, Java 21 and the usage fixtures. The experiment CLI uses its own disposable workspaces. A preview and offline reports need no running services.

## Experiment 01 · Daily usage

The [Python definition](experiments/user_daily_strategy.py) controls a local comparison of daily user usage over 30 UTC days. The [YAML settings](experiments/user-daily-strategy.yaml) can override its defaults without a rebuild of the Java code. Copy the YAML outside the checkout for personal configurations. Existing YAML studies still work.

### Launch one block

Run from the repository root with Docker Desktop running. Stop the shared development stack with `make down-all` first to avoid CPU and disk contention. This preserves its named volumes. The benchmark uses disposable Compose projects and does not stop other stacks. Leave memory for Kafka, Flink, the registry and the host in addition to the StarRocks allowance. The recorder uses Linux cgroup v2 inside containers. Use a recent Compose v2 supporting `build --provenance=false`.

```bash
cfg=benchmarks/starrocks/experiments/user-daily-strategy.yaml
./scripts/usage plan user-daily-strategy --config "$cfg" --blocks 1
./scripts/usage run user-daily-strategy --config "$cfg" --blocks 1 --study daily-pilot
```

The preview resolves settings, trial order, DDL, loader definitions and queries without starting services. The first run automatically checks dual-output recovery if the proof is missing or stale. The check uses a separate workspace and two synthetic events. To run just this check use `./scripts/usage check --case daily --profile local-flink`. An optional `./scripts/usage check --case daily-smoke --profile local-flink` verifies 184 events through a short scheduled MV refresh, visibility probes and settled replay without a ranked comparison.

A pilot block has four sequential trials with 360,000 source events each. Allow **at least 36 minutes** for the 6-minute live stream and 3-minute settled replay in each, plus qualification, startup, drain and verification. The runner estimates 11.24 GiB of study files for a block. Allow extra space for profiles, container data and retries. For all four rotated blocks omit `--blocks 1` and use a new study ID. That schedules 16 trials, at least 144 minutes and approximately 45 GiB before extra space. Use `USAGE_RESULTS_DIR` consistently to change the archive root.

### What changes between configurations

All arms read the same seeded event sequence from Kafka, maintain hourly usage through Flink and issue the same fixed-rate query trace. The runner archives one Flink JAR per study. It checks job vertices, query plans and sampled runtime indexes. All table reads use UTC event time. Both Flink branches flush increments in aligned processing-time windows.

| Configuration | Daily read source | Extra work |
|---|---|---|
| `query_time` | Group hourly rows at read time | Baseline with no additional object |
| `flink_daily` | Daily aggregate table | Parallel branch from raw events, separate transaction prefix, topic and loader |
| `sync_rollup` | Same query as baseline, verified daily index | Synchronous StarRocks rollup on the hourly table |
| `async_mv` | Direct daily MV reads | Scheduled refresh every 30 seconds by default. For intervals below 60 seconds only the disposable trial FE has its minimum adjusted |

The default 4 CPUs and 8 GiB apply to the whole StarRocks container. The FE heap gets one quarter of the memory limit, the BE gets half and the rest is headroom. Both limits are checked against Docker before timing. Flink has two available slots. Choose `parallelism` of 1 or 2. Adjust `clients` and aggregate `qps` independently. Use `projection: full` for all user measures and signup dimensions. `strategies` may select a subset including `query_time` and at least one other arm.

A minimal personal file can contain only overrides when passed via `--config`. For example, save this as `/tmp/daily.yaml` and run `./scripts/usage run user-daily-strategy --config /tmp/daily.yaml --study daily-wide`.

```yaml
blocks: 1
strategies: [query_time, flink_daily, sync_rollup, async_mv]
rate_eps: 500
projection: full
clients: 2
qps: 4
cpus: 4
memory_gib: 8
```

### Watch an active study

New runs log the trial number, block, strategy and phase on stderr. A heartbeat prints every 30 seconds. Fixed phases count down to the scheduled transition. Setup, drain and verification show elapsed time. Before the first completed trial, the study estimate only counts remaining timed work. Later estimates include the median duration and overhead observed in completed trials. Refresh scheduling, host load, recovery and retries can extend the ETA.

Use another terminal to check or follow an existing study without launching Bazel or touching its services. The watcher reads local phase and outcome files. Stopping it with Ctrl+C leaves the study alone.

```bash
./scripts/usage progress daily-pilot
./scripts/usage progress daily-pilot --watch --interval 15
```

By default for daily runs, the runner exports the dashboard's Prometheus series after each eligible trial. A separate, checksummed `grafana/` folder in the study holds the queries, workspace, phase boundaries and returned values. The HTML reports and `grafana.csv` show phase-specific CPU, scan, memory, checkpoint and scrape metrics. The dashboard uses process CPU, while the original scorecard measures container CPU. Scans include monitoring SQL. Missing series remain unavailable. An export failure leaves the benchmark outcome unchanged.

To backfill a monitored study while Grafana still retains the underlying series, run the commands below. The first command uses the recorded local Grafana port unless you pass `--port`. Add `--refresh` to save a new revision of an existing snapshot. The report command itself remains offline.

```bash
./scripts/usage grafana daily-pilot
./scripts/usage report daily-pilot
```

### Read the report

The runner prints the absolute path of `comparison.html` after run, repeat or resume, including a failed attempt. Open it locally. Each strategy has a linked `config-<strategy>.html` page with resolved settings and SQL, attempt history, phase timing, sampled scan evidence, CPU, memory and backlog charts, refreshes, storage and collection coverage. Every report revision is under `.usage-runs/<study>/reports/<UTC revision>/`. Keep the directory together for navigation. CSV exports include per-phase metrics and coverage. For a new offline report or a retry use the same archive root.

```bash
./scripts/usage status daily-pilot
./scripts/usage verify daily-pilot
./scripts/usage report daily-pilot
# After diagnosing an interruption or a failed attempt
./scripts/usage resume daily-pilot --failed-only
# Independent repetition of the frozen settings and trace
./scripts/usage repeat daily-pilot --study daily-repeat
./scripts/usage compare daily-pilot daily-repeat
```

Interpret client p95 during concurrent writes alongside the settled p95, hourly and daily probe visibility, original event throughput, lag and combined CPU. One probe per second is part of the offered rate. Each probe tracks both paths through drain at a nominal 250 ms poll interval. The workload scatters updates across the entire 30-day history, which can cost an MV more than current-day traffic. StarRocks storage counters are asynchronous. A dash can mean pending storage statistics. This fixed-rate study cannot determine maximum throughput.

The recorder saves full FE, BE, JobManager, TaskManager, Kafka exporter and container snapshots under each attempt's `metrics/raw/`. The normalized series, checkpoint events, phase markers, source events, producer acknowledgements and counters, profiles and comparison checks survive teardown. Set `USAGE_GRAFANA=0` to skip the live dashboard and Grafana export. Local recording and HTML reports still work.

An eligible block requires matching business inputs, trace, images and resource limits across all strategies. Failed reads, missed slots, wrong scans, missing probe pairs, bad totals, source overruns above 5%, new checkpoint failures, or missing required telemetry exclude attempts. Periodic coverage requires 95% and gaps no longer than two intervals with phase boundaries present. A failed run stops for diagnosis. Resume uses new isolated resources and retains failed evidence. Code or configuration changes require a fresh study ID.

## Start with one question

```bash
spec=benchmarks/starrocks/experiments/user-hourly.yaml
./scripts/usage plan "$spec"
```

The preview resolves defaults, validates table and query compatibility, and shows the SQL templates, order, input count, approximate storage and required environment qualifications. The [starter](experiments/user-hourly.yaml) fixes a 24-hour UTC window, input rate and mix of API requests, storage and transfer events. Each query selects one meter. Narrow queries read six relevant metrics, while full queries exercise the wide table. It compares raw reads with a user-hourly table. Each trial schedules 9,000 events across 30 seconds of warm-up and 60 seconds of measurement. The second block reverses the first block's order.

After checking space and the direct fixture, try one block on a local machine.

```bash
./scripts/usage check --case direct --profile local
./scripts/usage run "$spec" --study pilot --blocks 1
./scripts/usage status pilot
./scripts/usage verify pilot
./scripts/usage report pilot
```

Use a fresh study ID for the full two-block run. To rerun the saved definition after that study, use `repeat`. It preserves the block override, if any.

```bash
./scripts/usage run "$spec" --study hourly-01
./scripts/usage repeat hourly-01 --study hourly-02
./scripts/usage compare hourly-01 hourly-02
```

A failed attempt stops the run. Read its reason and logs before resuming. `resume` preserves each healthy attempt, allocates fresh resources for failed or missing trials and refuses drift in code, workload or inputs. Explicit cleanup is useful after interruption. It requires ownership evidence and keeps the run archive.

```bash
./scripts/usage status hourly-01
./scripts/usage cleanup hourly-01 --resources-only
./scripts/usage resume hourly-01 --failed-only
./scripts/usage verify hourly-01
./scripts/usage report hourly-01
```

## Define a variation

Copy a matching YAML file, change its ID and question, and declare one factor. Keep a common input and query definition. The [spec schema](experiments/schema.json) lists the allowed fields. Variant names must be distinct and each arm overrides only the chosen factor. For the existing single-factor studies, replace the layout comparison in a copy of the starter with this batch comparison.

```yaml
layout: usage_user_hourly
factor: batch_s
baseline: five
variants:
  five: {batch_s: 5}
  ten: {batch_s: 10}
```

| Spec in [experiments](experiments/) | Changed factor | Measurement and condition |
|---|---|---|
| [User hourly](experiments/user-hourly.yaml) | Raw or hourly | User query p95 under writes |
| [Organization day](experiments/organization-day.yaml) | Organization hourly or daily | Daily results from organization tables only |
| [Company history](experiments/company-history.yaml) | Company daily or lifetime | Total over the full retained input |
| [Flink path](experiments/flink-path.yaml) | Direct or Flink | Live visibility p95 at the same hourly grain |
| [Flush](experiments/flush.yaml) | Flink timers of 1, 10 or 60 seconds | Visibility at a fixed checkpoint interval |
| [Storage](experiments/storage.yaml) | NVMe or hybrid | Warm reads with matched workers and verified cache use |

Previewing a spec never certifies a deployment. Running the Flink or storage comparisons requires successful fixtures for the respective profiles. Qualify only configured environments. A missing or stale qualification blocks that study.

```bash
./scripts/usage check --case flink-recovery --profile local-flink
./scripts/usage check --case storage --profile nvme
./scripts/usage check --case storage --profile hybrid
```

Choose `live` for fresh timestamps and probes. The business digest excludes the send clock. Choose `frozen` for a bounded framed replay or `history` for reads over a fixed population. Keep the epoch at UTC midnight. `input.history_days` controls the event-time range. A live `probe_every` defaults to one probe per second with a minimum interval of two events. Historic timestamps cannot establish visibility delay.

## Monitor in Grafana

The `local` and `local-flink` profiles enable Grafana by default for runs, checks and interactive workspaces. The launcher starts or reuses a dedicated Grafana and Prometheus backend on [127.0.0.1:13030](http://127.0.0.1:13030/d/starrocks-usage/starrocks-usage-experiments). Set `USAGE_GRAFANA_PORT` consistently if that port is taken. The `make up` development stack has a separate metrics store. The default `./scripts/usage ui` command starts the shared development stack. Trial resources are always allocated separately.

```bash
./scripts/usage run benchmarks/starrocks/experiments/user-hourly.yaml --study hourly-cpu
# After qualifying local-flink, compare direct and Flink paths at the same hourly grain.
./scripts/usage run benchmarks/starrocks/experiments/flink-path.yaml --study flink-cpu
```

Each attempt prints a live link, then a link covering the workload through drain and verification. The latter is also saved as `dashboard` in `profiles/environment.json`. Open links side by side. When browsing manually, choose the time range first, then the workspace. The workspace selector lists workspaces active in that range.

- **CPU by engine** shows a rolling 20-second average in cores. The top tiles estimate CPU-seconds over the selected range. StarRocks combines frontend Java and backend process CPU. Flink combines JobManager and TaskManager JVM CPU. Kafka, the producer and monitoring are excluded. The collector can see the StarRocks container's processes only.
- **StarRocks** shows cluster-wide SQL activity, including probes, plus Routine Load, memory, network traffic, compaction and storage. Scanned bytes measure query work. Flush and compaction bytes show different kinds of writes. These panels cannot attribute CPU to an individual query.
- **Flink** requires `local-flink`. Task and checkpoint series appear while a job runs. **Experiment runner** panels require runner traffic. Missing series are unavailable, never zero. Use **Scrape health** to diagnose missing samples.
- **Comparisons** need matching inputs, cache state and completed query counts. Closed-loop clients can issue more queries against a faster layout. Check QPS, visibility and lag alongside CPU. Use the 60-event fixtures to test wiring only. With five-second scrapes, prefer a sustained interval well beyond 20 seconds and exclude startup and verification when comparing steady state.

Workspace cleanup keeps the shared backend and its named volume. Stop it after monitored workspaces finish. The next monitored run starts it again. To browse history without creating a workload, use the second command.

```bash
docker compose -p usage-grafana -f compose.grafana.yaml stop
docker compose -p usage-grafana -f compose.grafana.yaml up -d --wait
```

Prometheus retention limits dashboard history. Preserve the run archive separately.

## Interpret a run

- Run `./scripts/usage check --case runner --profile local` or use profile `local-flink` to test one short-lived, 60-event fixture with six visibility probes. These checks keep evidence in `.usage-runs/.fixtures/` outside named studies. Scrapes in `profiles/*.prom.gz` survive teardown.
- The requested rate controls live pacing. In frozen and history mode it sets the size together with the timing fields. The generator publishes those records without throttling. Timed reads begin after drain. In live mode the send clock starts warm-up, SQL runs during ingestion and a producer overrun of more than 5% invalidates the trial. A probe uses its own meter and counts toward the event total. It measures send to first SQL observation at 250 ms polling intervals.
- In the original closed-loop studies the client records the first query of each phase and every hundredth request from client zero with profiling enabled. Server timing comes from the profile summary when available. Report it separately from client time through the last row. Check empty results and lag before interpreting latency. A trial with only empty reads cannot win a query comparison.
- Use `cache: warm` for the default repeated reads. On qualified hybrid history only, `cold` issues one first read per block with one client and zero warm-up. It cannot produce QPS. `mixed` alternates recent and historical ranges and requires at least two non-overlapping windows. Both require observed [remote bytes](https://docs.starrocks.io/docs/using_starrocks/caching/block_cache/) in measured query profiles. A first read can still be partially cached. Keep cache states in separate studies.
- Use fresh hardware inventory before external qualification. A host, volume or inventory change requires requalification. Dedicated profiles require externally provisioned resources. The local Flink comparison never submits jobs to external clusters.

## Read and retain the evidence

Set `USAGE_RESULTS_DIR` before the first command to use a durable directory. The default is `.usage-runs` under the checkout. Keep the same location for qualifications and trials. Local files survive Compose teardown. Back up the whole study directory separately. Use synthetic inputs and credential aliases because the archive includes source and event data.

- `<study>/spec.yaml`, `resolved.json` and `source.tar.gz` retain the original question, overrides, schedule, software fingerprints and relevant source files.
- `inputs/` holds shared replay material. Per-attempt inputs and runtime observations live under `attempts/<block>/<variant>/<attempt>/`.
- Each attempt has `manifest.json`, `definitions/`, `queries.jsonl`, `samples.jsonl`, `profiles/`, verification evidence and checksums as available. Only a sealed [terminal outcome](results/schema.json) with successful checks can enter a pair.
- Each `report` creates a new `reports/<UTC revision>/` containing `summary.csv`, `pairs.csv`, `selection.json` and `comparison.md`. Check exclusions before interpreting the median. The sign is variant minus baseline, so negative latency differences favor the variant.

Query times include fetching all rows. The summary uses nearest-rank percentiles per trial, excludes warm-up and keeps failed requests and timeouts visible. A missing value indicates unavailable evidence. Sparse p99 estimates need longer runs. Loader rates use changes between measured samples. A Flink loader receives delta rows, so compare original event throughput using the producer count and elapsed time. Report growing lag as overload. Local smoke runs do not establish sustainable throughput, hardware rankings or production latency budgets.

## Offline tests

```bash
bazel test //benchmarks/starrocks:resolve_test //benchmarks/starrocks:trial_test \
  //benchmarks/starrocks:report_test //benchmarks/starrocks:capabilities_test
```

These tests exercise validation, interrupted trials, checksums, repeated comparisons and qualification failures with temporary paths and a test runtime.
