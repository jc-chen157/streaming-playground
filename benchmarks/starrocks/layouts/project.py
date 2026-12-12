"""Render StarRocks SQL from the reviewed contracts, without connecting to a cluster."""

import json
import re
from pathlib import Path

import yaml


CONTRACTS = Path(__file__).absolute().parents[3] / "contracts" / "usage"
SCHEMA = yaml.safe_load((CONTRACTS / "usage-schemas.yaml").read_text())
KEYS = SCHEMA["pre_aggregates"]["key_columns"]
TABLES = SCHEMA["pre_aggregates"]["tables"]
MEASURES = SCHEMA["measures"]
FLAGS = MEASURES["flag_counts"]
SOURCES = MEASURES["base"] | FLAGS | MEASURES["counters"]
RAW_FIELDS = json.loads((CONTRACTS / "usage-event-v1.avsc").read_text())["fields"]
RAW_NAMES = [f["name"] for f in RAW_FIELDS]
DELTA_NAMES = [f["name"] for f in
               json.loads((CONTRACTS / "usage-user-hourly-delta-v1.avsc").read_text())["fields"]]
SECONDS = {"10m": 600, "hourly": 3600, "daily": 86400}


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


def ddl(database, layout, *, replicas=1, shared=False):
    target = table_name(database, layout)
    if not isinstance(replicas, int) or replicas < 1:
        raise ValueError("A positive replica count is required")
    if layout == "raw":
        keys = ["companyId", "organizationId", "userId", "meterId", "occurredAt"]
        types = {f["name"]: _raw_type(f) for f in RAW_FIELDS}
        columns = [f"{identifier(k)} {types[k]} NOT NULL" for k in keys]
        columns += [f"{identifier(k)} {t} NOT NULL" for k, t in types.items() if k not in keys]
        model = "DUPLICATE"
    else:
        keys = TABLES[layout]["key"]
        columns = [f"{identifier(k)} {KEYS[k]['type']} NOT NULL" for k in keys]
        columns += [f"{identifier(k)} BIGINT SUM NOT NULL" for k in SOURCES]
        model = "AGGREGATE"
    # Expression partitioning materializes historical dates from event time on load.
    partition = "PARTITION BY date_trunc('day', bucket_start)\n" if "bucket_start" in keys else ""
    properties = "" if shared else f'\nPROPERTIES ("replication_num" = "{replicas}")'
    return (
        f"CREATE TABLE {target} (\n  " + ",\n  ".join(columns) + "\n) ENGINE=OLAP\n"
        f"{model} KEY (" + ", ".join(map(identifier, keys)) + ")\n"
        + partition + f"DISTRIBUTED BY HASH ({identifier(keys[0])}, {identifier(keys[1])})"
        + properties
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


def projection(layout, *, delta=False):
    """Return ordered Avro paths and matching input slots followed by transformations."""
    if delta and layout != "usage_user_hourly":
        raise ValueError("Deltas only support usage_user_hourly")
    if layout == "raw":
        return RAW_NAMES, [identifier(name) for name in RAW_NAMES]
    table = TABLES[layout]
    names = []
    assignments = []

    def slot(field):
        names.append(field)
        return f"src_{len(names)}"

    for key in table["key"]:
        value = slot(key if delta else KEYS[key]["source"])
        if key == "bucket_start":
            value = bucket(value, table["grain"])
        assignments.append(f"{identifier(key)} = {value}")
    for name, field in SOURCES.items():
        if delta:
            value = slot(name)
        elif field == 1:
            value = "1"
        else:
            value = measure(name, slot(field))
        assignments.append(f"{identifier(name)} = {value}")

    expected = DELTA_NAMES if delta else RAW_NAMES
    if len(set(names)) != len(names) or not set(names) <= set(expected) or (delta and names != expected):
        raise ValueError("Unexpected Avro to layout mapping")
    slots = [f"src_{i+1}" for i in range(len(names))]
    return names, slots + assignments
