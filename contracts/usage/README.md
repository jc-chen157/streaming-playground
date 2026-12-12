# Usage contracts

`usage-event-v1.avsc` defines the Kafka input. Keep all 200 features flat. Use the generated builder to populate the required fields, leaving inactive features at their defaults. Epoch milliseconds on the wire become `Instant` in Java. Choose one meter and one incremental quantity per event.

`usage-schemas.yaml` selects retained fields. `usage-user-hourly-delta-v1.avsc` mirrors the five hourly keys and the 102 SUM measures in declaration order. A delta contains only increments since the previous flush, including the number of input events represented.

Run from the repository root with Bazelisk exposed as `bazel`.

```bash
bazel test //contracts/usage/... //:python_deps_test
```

Bazel pins Java 21 for compilation, code generation and execution, and Python 3.12 for benchmark tools. The first build downloads toolchains, rules and dependencies. After intentionally editing the Maven coordinates in `MODULE.bazel`, repin with `REPIN=1 bazel run @maven//:pin` and review the lockfile diff.
