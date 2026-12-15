"""Render StarRocks SQL from the reviewed schemas, without connecting to a cluster."""

import json
import re
from pathlib import Path

import yaml


SCHEMA_DIR = Path(__file__).absolute().parents[3] / "schemas" / "usage"
SCHEMA = yaml.safe_load((SCHEMA_DIR / "usage-schemas.yaml").read_text())
USER_DIMENSIONS = SCHEMA["pre_aggregates"]["user_dimensions"]
KEYS = SCHEMA["pre_aggregates"]["key_columns"] | USER_DIMENSIONS
USER_PEAKS = SCHEMA["user_peaks"]["fields"]
TABLES = SCHEMA["pre_aggregates"]["tables"]
MEASURES = SCHEMA["measures"]
FLAGS = MEASURES["flag_counts"]
SOURCES = MEASURES["base"] | FLAGS | MEASURES["counters"]
RAW_FIELDS = json.loads((SCHEMA_DIR / "usage-event-v1.avsc").read_text())["fields"]
RAW_NAMES = [f["name"] for f in RAW_FIELDS]
DELTA_NAMES = [f["name"] for f in
               json.loads((SCHEMA_DIR / "usage-user-hourly-delta-v1.avsc").read_text())["fields"]]
DAILY_NAMES = [f["name"] for f in
               json.loads((SCHEMA_DIR / "usage-user-daily-delta-v1.avsc").read_text())["fields"]]
SECONDS = {"10m": 600, "hourly": 3600, "daily": 86400}


def peaks(layout):
    return USER_PEAKS if "user_id" in TABLES[layout]["key"] else {}


def identifier(name):
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]{0,63}", name):
        raise ValueError(f"Invalid SQL identifier {name!r}")
    return f"`{name}`"


def table_name(database, layout):
    if layout != "raw" and layout not in TABLES:
        raise ValueError(f"Unknown layout {layout}")
    return f"{identifier(database)}.{identifier(layout)}"


def _raw_type(field):
    wire = field["type"]
    kind = wire["type"] if isinstance(wire, dict) else wire
    return {"boolean": "BOOLEAN", "int": "INT", "long": "BIGINT", "string": "VARCHAR(64)"}[kind]


def ddl(database, layout, *, replicas=1, shared=False, include_day=False, buckets=None):
    target = table_name(database, layout)
    if not isinstance(replicas, int) or replicas < 1:
        raise ValueError("A positive replica count is required")
    if include_day and layout != "usage_user_hourly":
        raise ValueError("The extra day key requires hourly user increments")
    if buckets is not None and (type(buckets) is not int or buckets <= 0):
        raise ValueError("A positive bucket count is required")
    if layout == "raw":
        keys = ["companyId", "organizationId", "userId", "meterId", "occurredAt"]
        types = {f["name"]: _raw_type(f) for f in RAW_FIELDS}
        columns = [f"{identifier(k)} {types[k]} NOT NULL" for k in keys]
        columns += [f"{identifier(k)} {t} NOT NULL" for k, t in types.items() if k not in keys]
        model = "DUPLICATE"
    else:
        keys = list(TABLES[layout]["key"])
        if include_day:
            keys.insert(keys.index("bucket_start"), "usage_day")
        types = KEYS | {"usage_day": KEYS["bucket_start"]}
        columns = [f"{identifier(k)} {types[k]['type']} NOT NULL" for k in keys]
        columns += [f"{identifier(k)} BIGINT SUM NOT NULL" for k in SOURCES]
        columns += [f"{identifier(k)} BIGINT MAX NOT NULL" for k in peaks(layout)]
        model = "AGGREGATE"
    # Expression partitioning materializes historical dates from event time on load.
    date_key = "usage_day" if include_day else "bucket_start"
    partition = f"PARTITION BY date_trunc('day', {date_key})\n" if date_key in keys else ""
    properties = "" if shared else f'\nPROPERTIES ("replication_num" = "{replicas}")'
    return (
        f"CREATE TABLE {target} (\n  " + ",\n  ".join(columns) + "\n) ENGINE=OLAP\n"
        f"{model} KEY (" + ", ".join(map(identifier, keys)) + ")\n"
        + partition + f"DISTRIBUTED BY HASH ({identifier(keys[0])}, {identifier(keys[1])})"
        + (f" BUCKETS {buckets}" if buckets else "") + properties
    )


def bucket(epoch_ms, grain):
    """Floor positive epoch milliseconds by integer division in the UTC load session."""
    seconds = SECONDS[grain]
    return (f"CAST(FROM_UNIXTIME((CAST({epoch_ms} AS BIGINT) DIV {seconds * 1000})"
            f" * {seconds}) AS DATETIME)")


def measure(name, source):
    if name in FLAGS:
        return f"CAST(CAST({source} AS BOOLEAN) AS BIGINT)"
    return source


def projection(layout, *, delta=False, include_day=False):
    """Return ordered Avro paths and matching input slots followed by transformations."""
    if include_day and layout != "usage_user_hourly":
        raise ValueError("The extra day key requires hourly user increments")
    if delta and layout not in ("usage_user_hourly", "usage_user_daily"):
        raise ValueError("Deltas require hourly or daily user tables")
    if layout == "raw":
        return RAW_NAMES, [identifier(name) for name in RAW_NAMES]
    table = TABLES[layout]
    slots = {}
    assignments = []

    def slot(field):
        # usageUnits contributes to both SUM and MAX. Read the raw Avro field only once.
        return slots.setdefault(field, f"src_{len(slots) + 1}")

    for key in table["key"]:
        value = slot(key if delta else KEYS[key]["source"])
        if key == "bucket_start":
            if include_day:
                assignments.append(f"`usage_day` = {bucket(value, 'daily')}")
            value = bucket(value, table["grain"])
        assignments.append(f"{identifier(key)} = {value}")
    for name, field in (SOURCES | peaks(layout)).items():
        if delta:
            value = slot(name)
        elif field == 1:
            value = "1"
        else:
            value = measure(name, slot(field))
        assignments.append(f"{identifier(name)} = {value}")

    names = list(slots)
    wire_fields = DAILY_NAMES if layout == "usage_user_daily" else DELTA_NAMES
    expected = wire_fields if delta else RAW_NAMES
    if len(set(names)) != len(names) or not set(names) <= set(expected) or (delta and names != expected):
        raise ValueError("Unexpected Avro to layout mapping")
    return names, list(slots.values()) + assignments
