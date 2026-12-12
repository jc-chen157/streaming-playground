"""Admission checks and strictly scoped topic lifecycle for dedicated external hosts."""

import json
import math
import os
from pathlib import Path
import re
import time
import urllib.request

import pymysql

from benchmarks.starrocks import database, stack
from benchmarks.starrocks.layouts.project import identifier


def _topic(project):
    if not re.fullmatch("usage-[0-9a-f]{16}", project):
        raise ValueError("Invalid external workspace project")
    return project + ".events.v1"


def _config(profile):
    if profile not in ("nvme", "hybrid"):
        raise ValueError("External profiles are nvme and hybrid")
    variable = f"USAGE_{profile.upper()}_CONFIG"
    path = Path(os.environ.get(variable, ""))
    if not path.is_absolute():
        raise ValueError(f"Set {variable} to an absolute JSON path")
    config = json.loads(path.read_text())
    required = {"sql_host", "sql_port", "user", "password_env", "brokers", "registry",
                "replicas", "kafka_replicas", "metric_urls", "inventory"}
    if profile == "hybrid":
        required.add("volume")
    if not required <= config.keys() or config.keys() - required - {"producer_brokers", "producer_registry"}:
        raise ValueError(f"Unexpected environment fields. Required keys: {sorted(required)}")
    if not re.fullmatch("[A-Za-z_][A-Za-z0-9_]*", config["password_env"]) or config["password_env"] not in os.environ:
        raise ValueError("Provide SQL credentials via the configured environment variable")
    for key in ("sql_port", "replicas", "kafka_replicas"):
        if type(config[key]) is not int or config[key] < 1:
            raise ValueError(f"Invalid {key}")
    if not re.fullmatch(r"[a-zA-Z0-9._-]+", config["sql_host"]) or not re.fullmatch(r"[a-zA-Z0-9._-]+", config["user"]):
        raise ValueError("Use separate SQL user and host names without credentials")
    if not Path(config["inventory"]).is_absolute():
        raise ValueError("Provide an absolute worker inventory path")
    if set(config["metric_urls"]) != {"fe", "be"}:
        raise ValueError("Provide FE and worker metrics endpoints")
    for value in config["metric_urls"].values():
        if not re.fullmatch(r"https?://[a-zA-Z0-9._:-]+/metrics", value):
            raise ValueError("Expected a credential-free metrics endpoint")
    for key in ("registry", "producer_registry"):
        if key in config and not re.fullmatch(r"https?://[a-zA-Z0-9._:-]+/apis/ccompat/v7", config[key]):
            raise ValueError("Expected the registry compatibility API without credentials")
    for key in ("brokers", "producer_brokers"):
        if key in config and not re.fullmatch(r"[a-zA-Z0-9._:-]+(,[a-zA-Z0-9._:-]+)*", config[key]):
            raise ValueError("Expected a list of Kafka brokers")
    if profile == "hybrid":
        identifier(config["volume"])
    return config


def prepare(profile, project, partitions):
    """Validate topology before creating a unique topic. Never join a pre-existing subject."""
    from kafka.admin import KafkaAdminClient, NewTopic

    state = _config(profile)
    topic = _topic(project)
    state.update(profile=profile, topic=topic, ports={"sql": state.pop("sql_port")})
    state["hardware"] = inspect(state)
    if topic + "-value" in stack.http(stack.registry(state) + "/subjects"):
        raise ValueError("Subject already exists")
    admin = KafkaAdminClient(bootstrap_servers=stack.broker(state), request_timeout_ms=30000)
    try:
        if topic in admin.list_topics():
            raise ValueError("Topic already exists")
        admin.create_topics([NewTopic(topic, partitions, state["kafka_replicas"])])
        state["owned_topic"] = topic
    finally:
        admin.close()
    return state


def cleanup(state):
    if "owned_topic" not in state:
        return
    from kafka.admin import KafkaAdminClient

    topic = _topic(state["project"])
    if state["owned_topic"] != topic or state["topic"] != topic:
        raise ValueError("Refusing cleanup outside this workspace")
    config = _config(state["profile"])
    if stack.broker(state) != stack.broker(config) or stack.registry(state) != stack.registry(config):
        raise ValueError("External endpoints have changed. Restore the workspace configuration")
    admin = KafkaAdminClient(bootstrap_servers=stack.broker(state), request_timeout_ms=30000)
    try:
        if topic in admin.list_topics():
            admin.delete_topics([topic])
    finally:
        admin.close()
    registry = stack.registry(state)
    subject = topic + "-value"
    if subject in stack.http(registry + "/subjects"):
        request = urllib.request.Request(f"{registry}/subjects/{subject}", method="DELETE")
        with urllib.request.urlopen(request, timeout=10):
            pass


def _cache_limit(metrics):
    match = re.search(r"DiskUsage:\s*[^,/]+/([0-9.]+)\s*([KMGT]?)B", metrics)
    if "Status: Normal" not in metrics or not match:
        raise ValueError("A normal DataCacheMetrics disk limit is required")
    power = {"": 0, "K": 1, "M": 2, "G": 3, "T": 4}[match[2]]
    size = int(float(match[1]) * 1024 ** power)
    if size <= 0:
        raise ValueError("Cacheless object storage is out of scope")
    return size


def _inventory(nodes, roots, records, role):
    workers = []
    for node in nodes:
        host = node["IP"]
        node_id = int(node["BackendId" if role == "BE" else "ComputeNodeId"])
        path = roots[node_id].split(",")[0].rstrip("/")
        matches = [r for r in records if host in r["hosts"] and r["path"] == path]
        if len(matches) != 1 or ";" in roots[node_id]:
            raise ValueError(f"Need a single matching storage_root_path inventory for {host}")
        sample = matches[0]
        if not 0 <= time.time() - sample["captured_at"] < 86400:
            raise ValueError(f"Worker inventory expired for {host}")
        if not sample["disks"] or any(d["tran"] != "nvme" or not d["model"] or int(d["size"]) <= 0
                                      for d in sample["disks"]):
            raise ValueError(f"Unverified NVMe data path for {host}")
        if not sample["mount"] or min(sample[k] for k in ("memory_bytes", "network_mbps", "cpu_cores")) <= 0:
            raise ValueError(f"Missing hardware information for {host}")
        cache = _cache_limit(node.get("DataCacheMetrics", "")) if role == "CN" else 0
        workers.append(dict(host=host, version=node["Version"], hardware=sample, cache_bytes=cache))
    return workers


def _metrics(url):
    # Preserve raw counters. Missing metrics do not constitute proof of a cache hit.
    counters = {}
    with urllib.request.urlopen(url, timeout=5) as stream:
        for line in stream:
            metric = line.decode().strip()
            if metric and not metric.startswith("#") and re.search("cache|remote|s3_|object_storage", metric):
                name, _, value = metric.rpartition(" ")
                try:
                    number = float(value)
                    if math.isfinite(number):
                        counters[name] = number
                except ValueError:
                    continue
    return counters


def inspect(state):
    """Check the actual FE, worker role, storage path, cache and default volume."""
    role = {"nvme": "BE", "hybrid": "CN"}[state["profile"]]
    with database.connect(state) as conn, conn.cursor(pymysql.cursors.DictCursor) as cur:
        def fetch(sql):
            cur.execute(sql)
            return cur.fetchall()

        frontends = fetch("SHOW FRONTENDS")
        backends = fetch("SHOW BACKENDS")
        compute = fetch("SHOW COMPUTE NODES")
        workers, wrong = (backends, compute) if role == "BE" else (compute, backends)
        if not frontends or wrong or not workers:
            raise ValueError(f"Expected FE and dedicated {role} nodes")
        for node in [*frontends, *workers]:
            if (str(node["Alive"]).lower() != "true" or node["Version"].split("-")[0] != "4.1.4"
                    or str(node.get("SystemDecommissioned", False)).lower() == "true"):
                raise ValueError("Require healthy StarRocks 4.1.4 nodes")
        if role == "BE" and state["replicas"] > len(workers):
            raise ValueError("Insufficient BEs for this replica count")
        observed = fetch("SELECT BE_ID, VALUE FROM information_schema.be_configs WHERE NAME='storage_root_path'")
        roots = {int(r["BE_ID"]): r["VALUE"] for r in observed}
        records = json.loads(Path(state["inventory"]).read_text())
        hardware = _inventory(workers, roots, records, role)
        if role == "CN":
            volume, = fetch("DESC STORAGE VOLUME " + identifier(state["volume"]))
            if volume["Type"].upper() != "S3" or any(
                str(volume[k]).lower() != "true" for k in ("Enabled", "IsDefault")
            ):
                raise ValueError("Expected an enabled default S3 volume")
            # DESC contains credentials. Keep only the requested volume name in evidence.
    return {"role": role, "version": frontends[0]["Version"], "nvme": True,
            "workers": hardware, "replicas": state["replicas"] if role == "BE" else None,
            "volume_active": role == "CN", "volume": state.get("volume"),
            "cache_bytes": sum(w["cache_bytes"] for w in hardware),
            "counters": {key: _metrics(url) for key, url in state["metric_urls"].items()}}
