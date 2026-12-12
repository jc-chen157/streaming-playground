# Usage aggregation comparison

Build the deployable JAR from the repository root. The local-flink check copies it to a Java 21 JobManager and uses the cluster's Flink runtime.

```bash
bazel test //jobs/flink/usage-aggregation-java/...
bazel build //jobs/flink/usage-aggregation-java:job_deploy.jar
./scripts/usage check --profile local-flink --case end-to-end
```

Each trial needs a fresh topic pair. The job consumes from the earliest event in the raw topic. The JobManager registers both schemas. The mapper checks the writer ID, projects 102 increments and groups by the event's UTC hour, company, organization, user and meter. The first increment starts a processing-time timer per active key. Emitting clears the key's pending increments. A late input reopens its original hour.

The flush interval and checkpoint interval are independent. A committed reader sees flushed records only after Kafka transactions commit. The job uses one concurrent checkpoint with a 60-second timeout and a 900-second transaction timeout. The broker timeout must accommodate this setting. Restore attempts retain the same job identity and checkpoint path. Start each independent run with new identities.

The recovery check restarts only its own TaskManager between an observed uncommitted emission and the next checkpoint. It requires the previous checkpoint ID on restore. The test compares all 102 sums to independently loaded raw events and separately checks open and aborted transactions in a fresh loader. Artifacts under the workspace survive Compose teardown. The end-to-end check also injects a malformed record after cancelling Flink.
