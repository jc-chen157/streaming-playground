# Usage schemas

One event reports one meter for a single user. The [raw Avro record](usage-event-v1.avsc) keeps the benchmark wide with 162 flat columns. Twelve are shared, and each meter owns 50. Only the selected meter has activity. Other meter fields remain false or zero.

| Meter | One event represents | Example `usageUnits` |
|---|---|---|
| `api_requests` | A batch of successful API calls of one operation | 8 reads → 8 requests |
| `storage_byte_seconds` | One object held for one minute, starting on a UTC minute boundary | 1,024 bytes × 60 seconds → 61,440 byte-seconds |
| `egress_bytes` | One outbound payload after compression, excluding retransmission | 4,096 delivered bytes → 4,096 bytes |

Always group by meter. Sum `usageUnits` to obtain the quantity for that meter. Count events separately. For example, one batch of eight cached reads contributes 1 to `event_count`, 1 to `api_cached_events`, and 8 to both `usage_units` and `api_cached_requests`. Included and overage quantities partition the same usage. Dimensions such as cache and network path can overlap, so adding every breakdown would overcount.

For a storage total in GiB-hours, divide summed byte-seconds by `1,073,741,824 × 3,600`. Adding instantaneous object sizes across samples would give the wrong unit.

[The YAML mapping](usage-schemas.yaml) defines 102 SUM measures for every aggregate table. The four user layouts also retain the following six columns. Full user queries include all six. Narrow reads select six measures specific to the requested meter.

| Raw field | StarRocks column | Rule |
|---|---|---|
| `usageUnits` | `max_usage_units` | Largest individual increment for this meter, alongside `SUM(usageUnits)` |
| `roundTripMs` | `max_round_trip_ms` | Highest observed round-trip time in milliseconds |
| `queueDepth` | `max_queue_depth` | Largest queue depth observed by an event |
| `userCreatedAt` | `user_created_at` | Original creation instant in UTC epoch milliseconds |
| `signupRegion` | `signup_region` | Region at signup |
| `signupChannel` | `signup_channel` | Acquisition channel at signup |

The same company, organization and user IDs always produce the same signup profile across meters, seeds, and time ranges. The simulator samples signup dates in 2018 for its modern usage fixtures. Profile fields participate in the physical aggregate key so later writes cannot overwrite a profile. Conflicting inputs can produce distinct physical rows. Flink rejects conflicts within a pending delta and the independent verifier rejects multiple profiles per user across the entire raw or user-level run.

The [hourly delta](usage-user-hourly-delta-v1.avsc) and [daily delta](usage-user-daily-delta-v1.avsc) have distinct Avro record names and identical column order. Each contains 5 grouping fields, 3 immutable attributes, 102 sums and 3 peaks. The daily bucket starts at UTC midnight. Use MAX when merging each peak across flushes or time buckets. Round-trip time and queue depth describe API activity. Zero means no observed value for an inactive field.

The SaaS revision replaces the former infrastructure diagnostics. New feature columns have Avro defaults and the raw and delta writer IDs change. Use fresh topics and tables with the new writer schemas. Byte-exact replay checks the original schema ID, so keep existing archives with their matching writer and registry.

Run from the repository root with Bazelisk exposed as `bazel`.

```bash
bazel test //schemas/usage/... //:python_deps_test
```

Bazel pins Java 21 for compilation, code generation and execution, and Python 3.12 for benchmark tools. The first build downloads toolchains, rules and dependencies. After intentionally editing the Maven coordinates in `MODULE.bazel`, repin with `REPIN=1 bazel run @maven//:pin` and review the lockfile diff.
