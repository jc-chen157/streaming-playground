"""Native Routine Load lifecycle. Each run owns a fresh database."""

import hashlib
import json
import re
import time

from pymysql.cursors import DictCursor

from benchmarks.starrocks.layouts.project import ddl, identifier, projection, table_name


class LoadError(RuntimeError):
    pass


def job_name(database, layout):
    table_name(database, layout)
    suffix = hashlib.sha256(f"{database}.{layout}".encode()).hexdigest()[:20]
    return f"load_{layout}_{suffix}"


def _label(database, layout):
    return f"{identifier(database)}.{identifier(job_name(database, layout))}"


def _properties(items):
    # Values are non-secret internal service addresses, topic IDs and generated JSON.
    return ",\n  ".join(f'"{key}" = \'{value}\'' for key, value in items.items())


def routine_load(database, layout, topic, brokers, registry, starts, *, delta=False, batch_s=5,
                 concurrency=None, include_day=False):
    job = job_name(database, layout)
    if (not re.fullmatch(r"[a-zA-Z0-9._-]+", topic)
            or not re.fullmatch(r"[a-zA-Z0-9.,:_\[\]-]+", brokers)
            or not re.fullmatch(r"https?://[a-zA-Z0-9.:_\[\]/-]+", registry)):
        raise ValueError("Expected Kafka topic, broker list and credential-free registry URL")
    if not isinstance(batch_s, int) or not 5 <= batch_s <= 60:
        raise ValueError("Routine Load max_batch_interval must be 5–60 seconds")
    if not starts or any(type(v) is not int or v < 0 for pair in starts.items() for v in pair):
        raise ValueError("Provide explicit nonnegative integer partition starts")

    names, columns = projection(layout, delta=delta, include_day=include_day)
    load = {
        "format": "avro",
        "jsonpaths": json.dumps(["$." + k for k in names], separators=(",", ":")),
        "timezone": "+00:00",
        "max_error_number": 0,
        "strict_mode": "true",
        "max_batch_interval": batch_s,
    }
    if concurrency is not None:
        if type(concurrency) is not int or concurrency < 1:
            raise ValueError("Routine Load concurrency must be positive")
        load["desired_concurrent_number"] = concurrency
    partitions = sorted(starts)
    kafka = {
        "kafka_broker_list": brokers,
        "kafka_topic": topic,
        "confluent.schema.registry.url": registry.rstrip("/"),
        "property.group.id": job,
        "property.isolation.level": "read_committed",
        "kafka_partitions": ",".join(map(str, partitions)),
        "kafka_offsets": ",".join(str(starts[p]) for p in partitions),
    }
    return (f"CREATE ROUTINE LOAD {_label(database, layout)} ON {identifier(layout)}\n"
            "COLUMNS (\n  " + ",\n  ".join(columns) + "\n)\n"
            f"PROPERTIES (\n  {_properties(load)}\n)\n"
            f"FROM KAFKA (\n  {_properties(kafka)}\n)")


def start(conn, database, layout, topic, brokers, registry, starts, *,
          delta=False, batch_s=5, replicas=1, shared=False):
    table = ddl(database, layout, replicas=replicas, shared=shared)
    job = routine_load(database, layout, topic, brokers, registry, starts,
                       delta=delta, batch_s=batch_s)
    with conn.cursor() as cur:
        cur.execute("SET time_zone = '+00:00'")
        cur.execute(table)
        cur.execute("SHOW CREATE TABLE " + table_name(database, layout))
        physical = cur.fetchone()[1]
        cur.execute(job)
    return {"ddl": table, "actual_ddl": physical, "routine_load": job}


def status(conn, database, layout):
    with conn.cursor(DictCursor) as cur:
        cur.execute("SHOW ROUTINE LOAD FOR " + _label(database, layout))
        row = cur.fetchone()
    if not row:
        raise LoadError(f"Missing loader for {database}.{layout}")
    stats = json.loads(row["Statistic"])
    progress = json.loads(row["Progress"])
    return {
        "state": row["State"],
        "progress": {int(p): int(off) for p, off in progress.items()
                     if str(off).lstrip("-").isdigit()},
        "loaded_rows": int(stats["loadedRows"]),
        "error_rows": int(stats["errorRows"]),
        "unselected_rows": int(stats["unselectedRows"]),
        "received_bytes": int(stats["receivedBytes"]),
        "statistic": stats,
        "reason": row.get("ReasonOfStateChanged") or row.get("OtherMsg") or "",
    }


def check(snapshot):
    if snapshot["state"] in ("PAUSED", "CANCELLED", "STOPPED"):
        raise LoadError(f"Loader stopped: {snapshot}")
    if snapshot["error_rows"] or snapshot["unselected_rows"]:
        raise LoadError(f"Rejected input: {snapshot}")


def wait(conn, database, layout, event_count, timeout_s=120, *, last_offsets=None):
    """Wait for actual SQL visibility. Pass inclusive last data offsets, not control records."""
    end = time.monotonic() + timeout_s
    count = "COUNT(*)" if layout == "raw" else "COALESCE(SUM(event_count), 0)"
    query = f"SELECT {count} FROM {table_name(database, layout)}"
    while True:
        snapshot = status(conn, database, layout)
        check(snapshot)
        with conn.cursor() as cur:
            cur.execute(query)
            visible = int(cur.fetchone()[0])
        if visible > event_count:
            raise LoadError(f"Duplicate input: {visible} visible, expected {event_count}")
        if visible == event_count and all(snapshot["progress"].get(p, -1) >= offset
                                          for p, offset in (last_offsets or {}).items()):
            return snapshot
        if time.monotonic() >= end:
            raise TimeoutError(f"Drain timed out: {visible}/{event_count} visible, {snapshot}")
        time.sleep(0.5)


def stop(conn, database, layout):
    with conn.cursor() as cur:
        cur.execute("STOP ROUTINE LOAD FOR " + _label(database, layout))
