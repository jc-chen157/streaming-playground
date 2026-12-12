# Running a StarRocks usage experiment

Run commands from the repository root. Use the [setup instructions](../../README.md) for Bazel, Docker, Java 21 and the usage fixtures. The experiment CLI uses its own disposable workspaces. Leave the order demo and its data alone. A preview and offline reports need no running services.

## Start with one question

```bash
spec=benchmarks/starrocks/experiments/user-hourly.yaml
./scripts/usage plan "$spec"
```

The preview resolves defaults, validates table and query compatibility, and shows the SQL templates, order, input count, approximate storage and required environment qualifications. The [starter](experiments/user-hourly.yaml) fixes a 24-hour UTC window, raw input rate and meter. It compares raw reads with a user-hourly table. Each trial schedules 9,000 events across 30 seconds of warm-up and 60 seconds of measurement. The second block reverses the first block's order.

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

Copy a matching YAML file, change its ID and question, and declare one factor. Keep a common input and query definition. The [spec schema](experiments/schema.json) lists the allowed fields. Variant names must be distinct and each arm overrides only the chosen factor. For example, replace the layout comparison in a copy of the starter with this batch comparison.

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

## Interpret a run

- Run `./scripts/usage check --case runner --profile local` or use profile `local-flink` to test one short-lived, 60-event fixture with six visibility probes. These checks keep evidence in `.usage-runs/.fixtures/` outside named studies. Set `USAGE_GRAFANA=1` for an optional local dashboard. Scrapes in `profiles/*.prom.gz` survive teardown.
- The requested rate controls live pacing. In frozen and history mode it sets the size together with the timing fields. The generator publishes those records without throttling. Timed reads begin after drain. In live mode the send clock starts warm-up, SQL runs during ingestion and a producer overrun of more than 5% invalidates the trial. A probe uses its own meter and counts toward the event total. It measures send to first SQL observation at 250 ms polling intervals.
- The client records the first query of each phase and every hundredth request from client zero with profiling enabled. Server timing comes from the profile summary when available. Report it separately from client time through the last row. Check empty results and lag before interpreting latency. A trial with only empty reads cannot win a query comparison.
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
