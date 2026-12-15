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


# Independent expectations, kept separate from the load mapping under test.
PEAKS = ("max_usage_units", "max_round_trip_ms", "max_queue_depth")
PROFILE = ("user_created_at", "signup_region", "signup_channel")


class Mismatch(AssertionError):
    def __init__(self, result):
        self.result = result
        super().__init__(f"StarRocks result mismatch: {result}")


def _camel(snake):
    first, *rest = snake.split("_")
    return first + "".join(part.title() for part in rest)


def _input(name):
    # Independent of the loader's source mapping. E.g. api_cached_events -> apiCached.
    if name == "event_count":
        return None
    return _camel(name.removeprefix("max_").removesuffix("_events"))


def _values(event, names):
    return tuple(1 if name is None else int(event[name]) for name in names)


def _millis(value):
    if isinstance(value, datetime):
        instant = value if value.tzinfo else value.replace(tzinfo=UTC)
        return round(instant.timestamp() * 1000)
    return int(value)


def _profile(event):
    return (_millis(event["userCreatedAt"]), event["signupRegion"], event["signupChannel"])


def _check_profiles(db, events):
    """Check all meters and hours for a tenant-scoped user, even across multiple flushes."""
    db.execute("""CREATE TABLE profiles (
        company INTEGER, org INTEGER, user INTEGER, created INTEGER, region TEXT, channel TEXT,
        PRIMARY KEY (company, org, user, created, region, channel)) WITHOUT ROWID""")
    for event in events:
        identity = (event["companyId"], event["organizationId"], event["userId"])
        db.execute("INSERT OR IGNORE INTO profiles VALUES (?, ?, ?, ?, ?, ?)", identity + _profile(event))
        yield event
    conflict = db.execute("""SELECT company, org, user FROM profiles
                             GROUP BY company, org, user HAVING count(*) > 1 LIMIT 1""").fetchone()
    if conflict:
        raise Mismatch({"ok": False, "conflicting_user_profile": conflict})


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
    requested = columns(workload, projection, params["meter_id"])
    measures = [c for c in requested if c != "bucket_start" and c not in PROFILE]
    names = [_input(c) for c in measures]
    is_peak = [c in PEAKS for c in measures]
    profile = ()
    groups = {}
    for event in events:
        if any(event[_camel(k)] != params[k] for k in keys):
            continue
        if query["entity"] == "user" and projection == "full":
            current = _profile(event)
            if profile and current != profile:
                raise Mismatch({"ok": False, "conflicting_user_profile": event["userId"]})
            profile = current
        key = ()
        if query["grain"] != "lifetime":
            ts = _millis(event["occurredAt"])
            if not params["start_ms"] <= ts < params["end_ms"]:
                continue
            key = (_bucket(ts, query["grain"]),)
        totals = groups.setdefault(key, [0] * len(names))
        for i, value in enumerate(_values(event, names)):
            totals[i] = max(totals[i], value) if is_peak[i] else totals[i] + value
    return tuple(key + tuple(groups[key]) + profile for key in sorted(groups))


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
        if name in ("occurredAt", "publishedAt", "userCreatedAt"):
            value = _millis(value)
        elif isinstance(value, bool):
            value = int(value)
        values.append(value)
    return tuple(values)


def _fold(db, events, layout):
    if layout == "raw" or "user_id" in TABLES[layout]["key"]:
        events = _check_profiles(db, events)
    if layout == "raw":
        db.execute("CREATE TABLE truth (id TEXT PRIMARY KEY, payload TEXT NOT NULL)")
        db.executemany("INSERT INTO truth VALUES (?, ?)",
                       ((e["eventId"], json.dumps(_raw(e))) for e in events))
        return (tuple(json.loads(payload)) for payload, in db.execute("SELECT payload FROM truth ORDER BY id"))

    table = TABLES[layout]
    keys = table["key"]
    peaks = PEAKS if "user_id" in keys else ()
    values = [_input(name) for name in (*SOURCES, *peaks)]
    names = [*keys, *SOURCES, *peaks]
    text_columns = {"meter_id", "bucket_start", "signup_region", "signup_channel"}
    fields = ", ".join(f"{k} {'TEXT' if k in text_columns else 'INTEGER'} NOT NULL"
                       for k in names)
    db.execute(f"CREATE TABLE truth ({fields}, PRIMARY KEY ({', '.join(keys)})) WITHOUT ROWID")
    updates = ", ".join([f"{k} = {k} + excluded.{k}" for k in SOURCES]
                        + [f"{k} = MAX({k}, excluded.{k})" for k in peaks])
    sql = f"INSERT INTO truth VALUES ({', '.join('?' for _ in names)}) ON CONFLICT DO UPDATE SET {updates}"
    for event in events:
        key = tuple(str(_bucket(event["occurredAt"], table["grain"])) if k == "bucket_start"
                    else _millis(event["userCreatedAt"]) if k == "user_created_at"
                    else event[_camel(k)] for k in keys)
        db.execute(sql, key + _values(event, values))
    return db.execute("SELECT * FROM truth ORDER BY " + ", ".join(keys))


def _normalize(row):
    return tuple(str(v) if isinstance(v, (str, datetime)) else int(v) for v in row)


def verify(conn, database, layout, events):
    """Compare all physical raw fields or all logical keys, sums and maxima, including extra rows."""
    target = table_name(database, layout)
    raw = layout == "raw"
    keys = ["eventId"] if raw else TABLES[layout]["key"]
    names = RAW_NAMES if raw else keys + list(SOURCES) + (list(PEAKS) if "user_id" in keys else [])
    sql = (f"SELECT {', '.join(map(identifier, names))} FROM {target} "
           f"ORDER BY {', '.join(map(identifier, keys))}")
    return verify_rows(conn, sql, layout, events)


def verify_rows(conn, sql, layout, events):
    """Compare an ordered projection in canonical key and measure order with the raw oracle."""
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


def expected_daily_queries(events, projection, params):
    """Independent raw-event oracle for the experiment's shared 30-day UTC range."""
    if not params:
        return []
    start, end = params[0]["start_ms"], params[0]["end_ms"]
    keys = CATALOG["keys"]["user"]
    requests = []
    wanted = {}
    for p in params:
        validate_params("user_daily_30d", p)
        if p["start_ms"] != start or p["end_ms"] != end:
            raise ValueError("Daily replay requires a shared time range")
        key = tuple(p[name] for name in keys)
        requests.append(key)
        wanted.setdefault(key, {})
    specs = {}
    for meter in {key[-1] for key in wanted}:
        names = [name for name in columns("user_daily_30d", projection, meter)
                 if name != "bucket_start" and name not in PROFILE]
        specs[meter] = ([_input(name) for name in names], [name in PEAKS for name in names])
    raw_keys = [_camel(key) for key in keys]
    profiles = {}
    for event in events:
        key = tuple(event[name] for name in raw_keys)
        if key not in wanted or not start <= _millis(event["occurredAt"]) < end:
            continue
        if projection == "full":
            current = _profile(event)
            if profiles.setdefault(key[:3], current) != current:
                raise Mismatch({"ok": False, "conflicting_user_profile": key[:3]})
        day = _bucket(event["occurredAt"], "daily")
        names, peaks = specs[key[-1]]
        totals = wanted[key].setdefault(day, [0] * len(names))
        for i, value in enumerate(_values(event, names)):
            totals[i] = max(totals[i], value) if peaks[i] else totals[i] + value
    results = {key: tuple((day, *measures, *profiles.get(key[:3], ()))
                          for day, measures in sorted(groups.items()))
               for key, groups in wanted.items()}
    return [results[key] for key in requests]
