# Usage simulator

## Interactive server

From the repository root, run `make up` and open [the generator](http://127.0.0.1:8090/). The [shared stack](../../README.md#shared-local-development) runs Spring Boot, Kafka, Apicurio, Flink, StarRocks and monitoring together. `./scripts/usage ui` is an alias. Click **Start generation** to send events. Run `make down` to save Flink state and stop everything except Kafka and Apicurio. Use `make down-all` to stop the entire development stack.

For a separate disposable producer sandbox, explicitly name a workspace. Ctrl+C stops only its foreground UI. Keep interactive traffic out of benchmark workspaces.

```bash
./scripts/usage up --workspace interactive --profile kafka
./scripts/usage ui --workspace interactive --port 8091
# After stopping the UI
./scripts/usage down --workspace interactive
```

The UI writes to `usage.events.v1`. Sending the same seed twice repeats event IDs. The signup timestamp, region and channel are derived from the company, organization and user IDs. They stay fixed even when the meter or seed changes. Interactive runs use the previous UTC calendar day for event time and the current send time for `publishedAt`.

### Reading the monitor

- Select API requests, storage, outbound data transfer, or **All three meters**. Mixed mode chooses one meter per event. In the JSON API use `api_requests`, `storage_byte_seconds`, `egress_bytes` or `mixed` as the `meter`. The [meter definitions](../../schemas/usage/README.md) explain billable quantities and units.
- Each run has a finite count and target rate. The controls allow up to 10 million events per run and 10,000 events per second. Hot company directs half the draws to company 1 and distributes the remainder uniformly. Optional feature density influences the frequency of options such as caching, replication and compression. Each meter always supplies its core quantity and breakdown.
- Kafka acknowledgements drive the progress bar, partition counts and recent events. The server keeps the last 60 one-second buckets and 12 acknowledged events in memory. The throughput label uses the preceding second while running and the run average afterward.
- **Stop generation** drains accepted sends. **Reset** restores form defaults. Refreshing the page keeps an active run visible. **Inspect latest event** shows the populated fields from a frozen JSON snapshot. Select **Show all fields** for all 162 Avro fields, including unused meters. Timestamps are in UTC epoch milliseconds. Acknowledged events may still be waiting for downstream processing.
- The UI and HTTP API bind to loopback by default. Broker, registry, topic and partition settings come from the workspace. Never expose this unauthenticated development server on a public interface.

### HTTP API

| Method | Path | Behavior |
|---|---|---|
| GET | `/api/generator` | Return a snapshot of the current or last run |
| POST | `/api/generator/runs` | Accept a [GenerationRequest](GenerationRequest.java) or return 400 for invalid settings and 409 for an overlapping run |
| POST | `/api/generator/stop` | Send JSON `{}` to stop scheduling |
| GET | `/api/generator/latest` | Return the latest acknowledgement's event or 404 if none exists |

[UsageGenerator](UsageGenerator.java) creates the same `ProducerRecord<String, UsageEventV1>` for both paths. [GenerationService](GenerationService.java) publishes through the Spring-managed `KafkaTemplate<String, UsageEventV1>`. [UsageEventSerializer](UsageEventSerializer.java) encodes the registered Avro wire format. [ArchiveCommand](ArchiveCommand.java) retains byte-level control for byte-exact capture, replay and malformed fixtures. Use the CLI for repeatable benchmark evidence.

## Archive CLI

Invoke through `./scripts/usage` from the repository root or build the standalone Java 21 binary with `bazel build //producers/usage-generator-java:generator`. Run unit tests with `bazel test //producers/usage-generator-java/...`.

```bash
bazel run //producers/usage-generator-java:generator -- \
  --bootstrap localhost:19092 --topic usage.events.v1 \
  --registry http://localhost:18085/apis/ccompat/v7 \
  --input /tmp/input.json --output /tmp/usage-first
```

Use the broker and registry addresses of your running workspace. The topic must exist. Supply an experiment input object with `count` such as

```json
{"count":100,"seed":366,"mode":"live","epoch_utc":"2026-01-01T00:00:00Z","partitions":3,"rate_eps":10,"probe_every":20}
```

The generator draws a deterministic population and event times over one UTC day by default. Set `history_days` for a longer range. IDs start at one and repeat under each parent. The first generated event hits the first key at the epoch. Uniform draws follow. With `distribution=hot` half the draws target the first company directly. `feature_density` controls the probability of an active feature. `late_every` forces each nth event back to the epoch and `probe_every` reserves each nth event for meter `probe_<zero-based sequence>` with one unit. Both default to zero (disabled).

Each partition receives a stable hash of the company, organization, user and meter key. The manifest reports acknowledged offsets as half-open ranges. Empty partitions use -1 bounds. For each partition and globally, SHA-256 covers length-prefixed key and value bytes for wire identity, and length-prefixed ordered JSON rows without `publishedAt` for business identity. `events.jsonl` reflects submissions. Only a successful exit and full manifest confirm delivery.

Append `--restore /tmp/usage-first/records.jsonl` to replay into a new output directory with identical partitioning, original timestamps, bytes and schema ID. Restore rejects unknown IDs, unexpected headers, bad frames and count mismatch. Keep the source archive immutable and verify the resulting manifest before using the replay. Topic and registry state must be isolated.

Use `fixture=wide` only to stress all columns together with values above 32-bit range, `direct` for hand-checked boundaries or `flink` for increments of 10 and 2. Use `start_index` for separately timed sends. Negative fixtures `invalid` (malformed bytes) and `duplicate` (repeated event identity) need their own topics or workspaces.
