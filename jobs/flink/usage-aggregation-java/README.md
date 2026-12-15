# Usage aggregation comparison

Build the deployable JAR from the repository root. The local-flink check copies it to a Java 21 JobManager and uses the cluster's Flink runtime.

```bash
bazel test //jobs/flink/usage-aggregation-java/...
bazel build //jobs/flink/usage-aggregation-java:job_deploy.jar
./scripts/usage check --profile local-flink --case end-to-end
```

Each trial needs fresh input and output topics. The job consumes from the earliest event in the raw topic. The JobManager registers the input schema and each requested output schema. [UsageEventDeserializer](UsageEventDeserializer.java) checks the writer ID and returns a typed `UsageEventV1`. Flink uses its Avro serializer to shuffle the raw events by [UserHourKey](UserHourKey.java), which includes company, organization, user, meter and UTC event hour.

## Optional daily branch

The default graph and shared development stack publish hourly deltas only. Passing `--daily-output-topic usage.user-daily-deltas.v1` adds a parallel branch from the same raw Kafka source. The runner must provision the topic first and point a second committed-only Routine Load at `usage_user_daily`. The optional `--parallelism` argument sets the job's parallelism for both branches.

[UserDayKey](UserDayKey.java) groups each user and meter at UTC midnight. [UserDailyUsage](UserDailyUsage.java) reuses the immutable hourly column layout with that midnight timestamp and accumulates raw observations directly. Both branches use the same aligned processing-time windows. A late event contributes to its original UTC day. The daily writer has its own [Avro schema](../../../schemas/usage/usage-user-daily-delta-v1.avsc), operator UIDs and transaction prefix. The two outputs share checkpoint scheduling and can become visible in StarRocks at different times. Verify each independently against the same raw events.

## Replacing keyed state

[UserHourlyUsage](UserHourlyUsage.java) is a flat immutable record matching the five grouping fields, three signup attributes, 102 SUM measures and three MAX measures of [usage_user_hourly](../../../schemas/usage/usage-schemas.yaml). The pure `process` function computes a new record from the previous value and one raw event. [DeltaEmitter](DeltaEmitter.java) owns the timer and writes the result into Flink state.

Flink groups updates into aligned 10-second processing-time windows by default. For example, updates for the same key at 12:00:02 and 12:00:09 produce one delta at 12:00:10. An update at exactly 12:00:10 belongs to the next window. Empty windows emit nothing. Event time still selects the UTC hour, so a late event can add to a previous hour. Experiments can change the window size with `--flush-ms`.

The first update for a key schedules the next boundary. Flink stores the deadline in `window-end-ms` alongside the pending increment. If the timer runs late, the first event in the next window closes the previous window before starting a new delta. A timer from the previous window cannot flush the new one.

An absent value starts a fresh delta. Each event contributes one to the count and its units, flag hits and counters to their respective sums. A mismatched key, conflicting signup profile, negative increment or overflow fails before state replacement. [UsageProjection](UsageProjection.java) converts the immutable value into a new `UsageUserHourlyDeltaV1` at flush time. Flink then clears the pending state. If 10 units have already flushed, a late increment of 2 emits only 2. StarRocks sums the two deltas to 12 and keeps the larger per-event increment of 10 as the peak. Queue depth and round-trip time use independent maxima.

The v5 operator uses `usage-hourly-deltas-v5` and `increments-v5`. Start a fresh workspace with an empty destination, new checkpoint and matching Avro writer schemas when switching from the pre-SaaS layout. Replaying the raw topic into an existing SUM table would double count prior increments.

## Checkpoint recovery

The flush interval and checkpoint interval are independent. A committed reader sees flushed records only after Kafka transactions commit. The job uses one concurrent checkpoint with a 60-second timeout and a 900-second transaction timeout. The broker timeout must accommodate this setting. Restore attempts retain the same job identity and checkpoint path. Start each independent run with new identities.

The recovery check restarts only its own TaskManager between an observed uncommitted emission and the next checkpoint. It requires the previous checkpoint ID on restore. The test compares the signup profile, 102 sums and three peaks to independently loaded raw events and separately checks open and aborted transactions in a fresh loader. Artifacts under the workspace survive Compose teardown. The end-to-end check also injects a malformed record after cancelling Flink.
