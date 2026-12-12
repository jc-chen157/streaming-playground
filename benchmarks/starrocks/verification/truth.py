"""Independent oracle over decoded raw events. Keep large runs off the Python heap."""

import hashlib
import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from itertools import zip_longest

from pymysql.cursors import SSCursor

from benchmarks.starrocks.layouts.project import RAW_NAMES, SOURCES, TABLES, identifier, table_name
from benchmarks.starrocks.workloads.resolve import CATALOG, QUERIES, columns, validate_params


class Mismatch(AssertionError):
    def __init__(self, result):
        self.result = result
        super().__init__(f"StarRocks result mismatch: {result}")


def _camel(snake):
    first, *rest = snake.split("_")
    return first + "".join(part.title() for part in rest)


def _input(name):
    # Independent of the loader's source mapping. E.g. used_gpu_events -> usedGpu.
    if name == "event_count":
        return None
    return _camel(name.removesuffix("_events"))


def _values(event, names):
    return tuple(1 if name is None else int(event[name]) for name in names)


def _millis(value):
    if isinstance(value, datetime):
        instant = value if value.tzinfo else value.replace(tzinfo=UTC)
        return round(instant.timestamp() * 1000)
    return int(value)


def _bucket(ts, grain):
    instant = datetime.fromtimestamp(_millis(ts) // 1000, UTC).replace(tzinfo=None, second=0)
    if grain == "daily":
        return instant.replace(hour=0, minute=0)
    if grain == "hourly":
        return instant.replace(minute=0)
    if grain == "10m":
        return instant.replace(minute=instant.minute - instant.minute % 10)
    raise ValueError(f"Unsupported bucket {grain}")


def expected_query(events, workload, projection, params):
    """Calculate one query independently, at the drained cutoff."""
    validate_params(workload, params)
    query = QUERIES[workload]
    keys = CATALOG["keys"][query["entity"]]
    names = [_input(c) for c in columns(workload, projection) if c != "bucket_start"]
    groups = {}
    for event in events:
        if any(event[_camel(k)] != params[k] for k in keys):
            continue
        key = ()
        if query["grain"] != "lifetime":
            ts = _millis(event["occurredAt"])
            if not params["start_ms"] <= ts < params["end_ms"]:
                continue
            key = (_bucket(ts, query["grain"]),)
        totals = groups.setdefault(key, [0] * len(names))
        for i, value in enumerate(_values(event, names)):
            totals[i] += value
    return tuple(key + tuple(groups[key]) for key in sorted(groups))


def verify_query(rows, events, workload, projection, params):
    expected = expected_query(events, workload, projection, params)
    actual = tuple(tuple(row) for row in rows)
    if actual != expected:
        raise Mismatch({"ok": False, "query": workload, "expected": expected[:1], "actual": actual[:1]})
    return {"ok": True, "rows": len(expected)}


def _raw(event):
    values = []
    for name in RAW_NAMES:
        value = event[name]
        if name in ("occurredAt", "publishedAt"):
            value = _millis(value)
        elif isinstance(value, bool):
            value = int(value)
        values.append(value)
    return tuple(values)


def _fold(db, events, layout):
    if layout == "raw":
        db.execute("CREATE TABLE truth (id TEXT PRIMARY KEY, payload TEXT NOT NULL)")
        db.executemany("INSERT INTO truth VALUES (?, ?)",
                       ((e["eventId"], json.dumps(_raw(e))) for e in events))
        return (tuple(json.loads(payload)) for payload, in db.execute("SELECT payload FROM truth ORDER BY id"))

    table = TABLES[layout]
    keys = table["key"]
    values = [_input(name) for name in SOURCES]
    names = list(keys) + list(SOURCES)
    fields = ", ".join(f"{k} {'TEXT' if k in ('meter_id', 'bucket_start') else 'INTEGER'} NOT NULL"
                       for k in names)
    db.execute(f"CREATE TABLE truth ({fields}, PRIMARY KEY ({', '.join(keys)})) WITHOUT ROWID")
    updates = ", ".join(f"{k} = {k} + excluded.{k}" for k in SOURCES)
    sql = f"INSERT INTO truth VALUES ({', '.join('?' for _ in names)}) ON CONFLICT DO UPDATE SET {updates}"
    for event in events:
        key = tuple(str(_bucket(event["occurredAt"], table["grain"])) if k == "bucket_start"
                    else event[_camel(k)] for k in keys)
        db.execute(sql, key + _values(event, values))
    return db.execute("SELECT * FROM truth ORDER BY " + ", ".join(keys))


def _normalize(row):
    return tuple(str(v) if isinstance(v, (str, datetime)) else int(v) for v in row)


def verify(conn, database, layout, events):
    """Compare all physical raw fields or all logical keys and sums, including extra rows."""
    target = table_name(database, layout)
    raw = layout == "raw"
    keys = ["eventId"] if raw else TABLES[layout]["key"]
    names = RAW_NAMES if raw else keys + list(SOURCES)
    sql = (f"SELECT {', '.join(map(identifier, names))} FROM {target} "
           f"ORDER BY {', '.join(map(identifier, keys))}")
    expected_hash, actual_hash = hashlib.sha256(), hashlib.sha256()
    rows = differences = 0
    first = None
    # An empty SQLite path creates a private temporary database removed on close.
    with closing(sqlite3.connect("")) as db, conn.cursor(SSCursor) as cur:
        expected = _fold(db, events, layout)
        cur.execute(sql)
        for wanted, got in zip_longest(expected, cur):
            got = _normalize(got) if got is not None else None
            if wanted is not None:
                expected_hash.update((json.dumps(wanted) + "\n").encode())
            if got is not None:
                actual_hash.update((json.dumps(got) + "\n").encode())
                rows += 1
            if wanted != got:
                differences += 1
                if first is None:
                    first = {"row": rows, "expected": wanted, "actual": got}
    result = {"ok": not differences, "rows": rows, "mismatches": differences, "first": first,
              "expected_sha256": expected_hash.hexdigest(), "actual_sha256": actual_hash.hexdigest()}
    if differences:
        raise Mismatch(result)
    return result
