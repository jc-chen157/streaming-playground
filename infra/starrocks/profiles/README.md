# Dedicated StarRocks storage profiles

Provision two separate StarRocks 4.1.4 deployments before running the [usage experiments](../../../benchmarks/starrocks/README.md). The runner checks the existing hosts. It never registers nodes, configures storage, or shuts down the cluster.

## Cluster setup

Use a trusted, isolated test network. This version uses an internal Kafka listener with topic administration enabled and a reachable Apicurio compatibility API. Restrict these services to benchmark clients. Provide a SQL user that can create and drop its own benchmark databases, manage Routine Load jobs, and inspect topology, worker configuration and the hybrid volume. Supply its password through the environment variable named in the JSON. Keep object credentials in the deployment's identity configuration.

Match FE sizes, worker count, CPU, memory, NVMe devices, and network placement. Use one dedicated NVMe filesystem and one absolute `storage_root_path` per Linux worker. Start with a single FE and one worker per profile. For more workers the inventory must cover all of them. Record which node each metrics endpoint observes. A single endpoint cannot establish fleet-wide resource usage unless it aggregates worker metrics.

- **NVMe.** Use shared-nothing mode. Set `storage_root_path` in `be.conf` to the mounted NVMe data path. Register the BE on this FE with `ALTER SYSTEM ADD BACKEND "be-host:9050"` and check `SHOW BACKENDS`. The profile's `replicas` sets physical table replication.
- **Hybrid.** Follow the [shared-data deployment guide](https://docs.starrocks.io/docs/deployment/deploy_shared_data_manually/). Configure the FE with `run_mode = shared_data`, set the CN's `storage_root_path` to its NVMe path and give `datacache_disk_size` a positive disk budget. Register the CN on this FE with `ALTER SYSTEM ADD COMPUTE NODE "cn-host:9050"`. Check the disk limit in `SHOW COMPUTE NODES` and follow the [Data Cache guide](https://docs.starrocks.io/docs/using_starrocks/caching/block_cache). Hybrid ignores the BE replication setting.

On the dedicated hybrid cluster only, create an enabled S3 storage volume backed by an independent bucket and make it the default. This example uses an instance role restricted to the benchmark prefix. Supply the actual region and endpoint.

```sql
CREATE STORAGE VOLUME usage_s3
TYPE = S3
LOCATIONS = ("s3://example-benchmark/usage/")
PROPERTIES (
  "aws.s3.region" = "us-west-2",
  "aws.s3.endpoint" = "https://s3.us-west-2.amazonaws.com",
  "aws.s3.use_instance_profile" = "true"
);
SET usage_s3 AS DEFAULT STORAGE VOLUME;
```

Cluster setup is a one-time operator action. Keep `DESC STORAGE VOLUME` output out of evidence because it contains credential parameters. The preflight retains only the volume name and status.

## Qualification

1. On each worker, run `python3 inventory.py /data/starrocks eth0 > worker.json` with the configured storage path and interface. This reads Linux mount and disk information, RAM, CPU and link speed. Use a physical interface reporting positive speed. Collect the files on the benchmark client, grouping each deployment's samples into an array with `jq -s . worker*.json > workers.json`. Recollect after host changes or 24 hours. The inventory is operator-provided evidence. The client checks worker identity and paths against live SQL.
2. Copy [nvme.example.json](nvme.example.json) and [hybrid.example.json](hybrid.example.json) outside Git. Replace example endpoints and inventory paths with actual values. Use `producer_brokers` and `producer_registry` only if the generator requires different advertised addresses for the same services. The `be` metrics key names the worker endpoint in both profiles.
3. From the repository root, with both SQL password variables provided by the environment, execute the qualification checks.

```bash
export USAGE_NVME_CONFIG=/absolute/path/to/nvme.json
export USAGE_HYBRID_CONFIG=/absolute/path/to/hybrid.json
./scripts/usage check --case storage --profile nvme
./scripts/usage check --case storage --profile hybrid
./scripts/usage plan benchmarks/starrocks/experiments/storage.yaml
```

Each check creates a unique topic and schema subject, runs the raw and user-hourly checks and removes the owned objects. Cleanup verifies the exact project-derived topic name and configured endpoints. Keep the original descriptor and environment available until teardown. Cleanup leaves the hosts, volume and bucket under operator control.

A successful check demonstrates compatibility. To draw performance conclusions, retain timestamped remote bytes and object request counts from the store, representative SQL profiles, cache counter changes for first and repeated reads, and evidence that history exceeds the cache when testing eviction. Missing counters or a positive configured capacity alone cannot prove cache reuse. Repeat qualification whenever a deployment changes.
