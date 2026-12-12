# Usage simulator

Invoke through `./scripts/usage` from the repository root or build the standalone Java 21 binary with `bazel build //producers/usage-generator-java:generator`. Run unit tests with `bazel test //producers/usage-generator-java/...`.

```bash
bazel-bin/producers/usage-generator-java/generator \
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

Use `fixture=wide` for values above 32-bit range, `direct` for hand-checked boundaries or `flink` for increments of 10 and 2. Use `start_index` for separately timed sends. Negative fixtures `invalid` (malformed bytes) and `duplicate` (repeated event identity) need their own topics or workspaces.
