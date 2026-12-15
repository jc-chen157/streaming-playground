"""Isolated StarRocks daily-history layouts, read paths and physical scan evidence."""

from datetime import datetime, timedelta
import json
from pathlib import Path
import re
import time

import yaml
from pymysql import ProgrammingError
from pymysql.cursors import DictCursor


HOURLY = "usage_user_hourly"
DAILY = "usage_user_daily"
ROLLUP = "usage_daily_rollup"
MV = "usage_daily_mv"
INDEX = {"query_time": HOURLY, "explicit_daily": DAILY, "sync_rollup": ROLLUP, "async_mv": MV}
SCHEMA = yaml.safe_load(
    (Path(__file__).absolute().parents[2] / "schemas/usage/usage-schemas.yaml").read_text()
)
METERS = tuple(SCHEMA["raw_event"]["meters"])
IDENTITY = ("company_id", "organization_id", "user_id", "meter_id")
PROFILE = tuple(SCHEMA["pre_aggregates"]["user_dimensions"])
SUMS = tuple(
    name for section in ("base", "flag_counts", "counters") for name in SCHEMA["measures"][section]
)
PEAKS = tuple(SCHEMA["user_peaks"]["fields"])
MEASURES = SUMS + PEAKS
DAY_KEYS = (*IDENTITY, "usage_day", *PROFILE)
NARROW = {
    "api_requests": (
        "usage_units",
        "api_cached_events",
        "api_items_read",
        "api_response_bytes",
        "api_included_requests",
        "api_overage_requests",
    ),
    "storage_byte_seconds": (
        "usage_units",
        "storage_object_seconds",
        "storage_standard_byte_seconds",
        "storage_infrequent_byte_seconds",
        "storage_archive_byte_seconds",
        "storage_overage_byte_seconds",
    ),
    "egress_bytes": (
        "usage_units",
        "transfer_public_bytes",
        "transfer_private_bytes",
        "transfer_cached_bytes",
        "transfer_origin_bytes",
        "transfer_overage_bytes",
    ),
}


def columns(grain):
    if grain not in ("hourly", "daily"):
        raise ValueError(f"Unknown grain {grain}")
    keys = list(SCHEMA["pre_aggregates"]["tables"]["usage_user_" + grain]["key"])
    if grain == "hourly":
        keys.insert(keys.index("bucket_start"), "usage_day")
    return keys + list(MEASURES)


def _id(name):
    if not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]{0,63}", name):
        raise ValueError(f"Invalid SQL identifier {name!r}")
    return f"`{name}`"


def _target(db, table):
    return f"{_id(db)}.{_id(table)}"


def _names(names):
    return ", ".join(map(_id, names))


def _agg(name):
    return f"{'MAX' if name in PEAKS else 'SUM'}({_id(name)})"


def _distribution(cfg):
    buckets = cfg["starrocks"]["buckets"]
    if type(buckets) is not int or buckets < 1 or cfg["starrocks"]["replicas"] != 1:
        raise ValueError("The local layout needs one replica and positive bucket count")
    return f"DISTRIBUTED BY HASH(company_id, organization_id) BUCKETS {buckets}"


def _table(db, cfg, grain):
    keys = columns(grain)[: -len(MEASURES)]
    model = SCHEMA["pre_aggregates"]
    types = model["key_columns"] | model["user_dimensions"] | {"usage_day": {"type": "DATETIME"}}
    fields = [f"{_id(k)} {types[k]['type']} NOT NULL" for k in keys]
    fields.extend(f"{_id(k)} BIGINT SUM NOT NULL" for k in SUMS)
    fields.extend(f"{_id(k)} BIGINT MAX NOT NULL" for k in PEAKS)
    date_key = "usage_day" if grain == "hourly" else "bucket_start"
    return (
        f"CREATE TABLE {_target(db, 'usage_user_' + grain)} (\n  "
        + ",\n  ".join(fields)
        + f"\n) ENGINE=OLAP\nAGGREGATE KEY ({_names(keys)})\n"
        + f"PARTITION BY date_trunc('day', {date_key})\n{_distribution(cfg)}\n"
        + 'PROPERTIES ("replication_num"="1")'
    )


def definitions(db, cfg):
    """Pure DDL preview. Construct the additional index/view only after restoring the seed."""
    strategy = cfg["strategy"]
    base = _target(db, HOURLY)
    ddl = {"hourly": _table(db, cfg, "hourly")}
    if strategy == "explicit_daily":
        ddl["daily"] = _table(db, cfg, "daily")
    elif strategy == "sync_rollup":
        ddl["rollup"] = f"ALTER TABLE {base} ADD ROLLUP {_id(ROLLUP)} ({_names(DAY_KEYS + MEASURES)})"
    elif strategy == "async_mv":
        interval = cfg["refresh_s"]
        if type(interval) is not int or interval < 1:
            raise ValueError("MV refresh interval must be positive")
        if interval < 60:
            ddl["refresh_minimum"] = (
                f'ADMIN SET FRONTEND CONFIG ("materialized_view_min_refresh_interval" = "{interval}")'
            )
        aggregates = ", ".join(f"{_agg(k)} AS {_id(k)}" for k in MEASURES)
        batch = cfg.get("mv_refresh_partitions", 0)
        if type(batch) is not int or batch < 0:
            raise ValueError("MV partition batch size must be a nonnegative integer")
        refresh = (
            f'"partition_refresh_strategy"="strict", "partition_refresh_number"="{batch}"'
            if batch
            else '"partition_refresh_number"="-1"'
        )
        ddl["mv"] = (
            f"CREATE MATERIALIZED VIEW {_target(db, MV)}\nPARTITION BY usage_day\n"
            f"{_distribution(cfg)}\nREFRESH ASYNC EVERY(INTERVAL {interval} SECOND)\n"
            f'PROPERTIES ("replication_num"="1", {refresh}) AS\n'
            f"SELECT {_names(DAY_KEYS)}, {aggregates} FROM {base} GROUP BY {_names(DAY_KEYS)}"
        )
    elif strategy != "query_time":
        raise ValueError(f"Unsupported daily strategy {strategy!r}")
    return ddl


def query(conn, sql, args=None):
    with conn.cursor() as cur:
        cur.execute(sql, args)
        return cur.fetchall()


def _private(db):
    if not re.fullmatch(r"sr02_[0-9a-f]{16}", db):
        raise ValueError("Require a fresh private sr02 database")


def create(conn, db, cfg, *, restored=False):
    _private(db)
    ddl = definitions(db, cfg)
    if not restored:
        query(conn, f"CREATE DATABASE {_id(db)}")
    query(conn, f"USE {_id(db)}")
    query(conn, "SET time_zone = '+00:00'")
    for grain in ("hourly", "daily"):
        if grain in ddl and not (restored and grain == "hourly"):
            query(conn, ddl[grain])
    return ddl


def initialize(conn, db, cfg):
    """Wait for the seed structure. Never trigger a manual refresh during measurement."""
    _private(db)
    ddl = definitions(db, cfg)
    if "rollup" not in ddl and "mv" not in ddl:
        return {}
    expected = count(conn, db, cfg, "hourly")
    if expected == 0:
        raise ValueError("Cannot initialize daily structure before hourly preload")
    if query(conn, "SELECT DATABASE()")[0][0] != db:
        raise ValueError("The private database must be active")
    for step in ("rollup", "refresh_minimum", "mv"):
        if step in ddl:
            query(conn, ddl[step])
    timeout = 2400 if "mv" in ddl and cfg.get("mv_refresh_partitions") else 900
    deadline = time.monotonic() + timeout
    last_count = 0.0
    state = None
    while time.monotonic() < deadline:
        if "rollup" in ddl:
            with conn.cursor(DictCursor) as cur:
                cur.execute(f"SHOW ALTER TABLE ROLLUP FROM {_id(db)}")
                for row in cur.fetchall():
                    if row["RollupIndexName"] == ROLLUP:
                        state = row
                        if row["State"] == "FINISHED":
                            return {"rollup_job_id": str(row["JobId"])}
                        if row["State"] == "CANCELLED":
                            raise RuntimeError(f"Rollup build failed: {row}")
        else:
            state = refreshes(conn, db)
            for task in state:
                if task["state"] == "FAILED":
                    raise RuntimeError(f"Initial MV refresh failed: {task}")
            latest = next((task for task in reversed(state) if task["state"] == "SUCCESS"), None)
            if latest and time.monotonic() >= last_count:
                if count(conn, db, cfg, "daily") == expected:
                    return {"refresh_id": latest["id"]}
                last_count = time.monotonic() + 10
        time.sleep(1)
    raise TimeoutError(f"Daily structure did not finish within {timeout}s: {state}")


def relation(db, cfg, grain):
    """The rollup is a transparent index on the hourly table."""
    if grain not in ("hourly", "daily"):
        raise ValueError(grain)
    index = HOURLY if grain == "hourly" else INDEX[cfg["strategy"]]
    table = HOURLY if index == ROLLUP else index
    day = "bucket_start" if table == DAILY else "usage_day"
    return _target(db, table), day


def projection(cfg, meter):
    if cfg["reads"]["projection"] == "full":
        return MEASURES + PROFILE
    if cfg["reads"]["projection"] != "narrow" or meter not in NARROW:
        raise ValueError("Unknown meter or projection")
    return NARROW[meter]


def statement(db, cfg, meter):
    table, day = relation(db, cfg, "daily")
    fields = projection(cfg, meter)
    select = [f"{_id(day)} AS `bucket_start`"]
    select.extend(_id(k) if k in PROFILE else f"{_agg(k)} AS {_id(k)}" for k in fields)
    keys = [day] + [k for k in fields if k in PROFILE]
    predicates = [f"{_id(k)} = %({k})s" for k in IDENTITY]
    predicates.extend(
        [
            f"{_id(day)} >= FROM_UNIXTIME(%(start_ms)s DIV 1000)",
            f"{_id(day)} < FROM_UNIXTIME(%(end_ms)s DIV 1000)",
        ]
    )
    return (
        "SELECT "
        + ", ".join(select)
        + f"\nFROM {table}\nWHERE "
        + " AND ".join(predicates)
        + f"\nGROUP BY {_names(keys)} ORDER BY 1"
    )


def probe_sql(db, cfg, grain, probes):
    """Probe the reserved hour, keeping tenant predicates and the requested grain."""
    if not probes:
        raise ValueError("Expected at least one probe")
    table, day = relation(db, cfg, grain)
    cutoff = datetime.fromisoformat(cfg["history"]["end_utc"]).replace(tzinfo=None) - timedelta(hours=1)
    keys = {}
    for probe in probes:
        identity = tuple(probe[k] for k in IDENTITY[:3])
        keys.setdefault(identity, []).append(probe["meter_id"])
    args = [cutoff.replace(hour=0)]
    predicates = [f"{day} = %s"]
    if grain == "hourly":
        predicates.append("bucket_start = %s")
        args.append(cutoff)
    tenants = []
    for identity, meters in keys.items():
        tenants.append(
            "(company_id=%s AND organization_id=%s AND user_id=%s "
            f"AND meter_id IN ({','.join(['%s'] * len(meters))}))"
        )
        args.extend((*identity, *meters))
    predicates.append("(" + " OR ".join(tenants) + ")")
    period = "bucket_start" if grain == "hourly" else day
    return (
        f"SELECT meter_id, SUM(event_count) FROM {table} WHERE "
        + " AND ".join(predicates)
        + f" GROUP BY meter_id, {period}",
        tuple(args),
    )


def _explain(conn, sql, args, expected):
    plan = "\n".join(row[0] for row in query(conn, "EXPLAIN " + sql, args))
    scans = re.findall(r"(?im)^\s*rollup:\s*([a-z0-9_]+)", plan)
    if scans != [expected]:
        raise RuntimeError(f"Wrong physical scan, expected {expected} but found {scans}: {plan}")
    return plan


def check_plan(conn, db, cfg, params):
    index = INDEX[cfg["strategy"]]
    plans = [_explain(conn, statement(db, cfg, params["meter_id"]), params, index)]
    probe = {"company_id": 1, "organization_id": 1, "user_id": 1, "meter_id": "probe_0"}
    for grain, expected in (("hourly", HOURLY), ("daily", index)):
        sql, args = probe_sql(db, cfg, grain, [probe])
        plans.append(_explain(conn, sql, args, expected))
    return "\n\n".join(plans)


def check_profile(profile, cfg):
    expected = INDEX[cfg["strategy"]]
    scans = re.findall(r"(?im)^\s*- Rollup:\s*([a-z0-9_]+)", profile or "")
    if set(scans) != {expected}:
        raise RuntimeError(f"Unexpected runtime scan, expected {expected} but found {scans}")
    return expected


def count(conn, db, cfg, grain):
    table, _ = relation(db, cfg, grain)
    # Include the hour to prevent a count of hourly events from using a rollup.
    hour = ", MAX(bucket_start)" if grain == "hourly" else ""
    return int(query(conn, f"SELECT COALESCE(SUM(event_count),0){hour} FROM {table}")[0][0])


def partition_versions(conn, db, cfg):
    """Use partition identity AND visible version. Unknown layouts always require a rescan."""
    table = INDEX[cfg["strategy"]]
    tables = {HOURLY, HOURLY if table == ROLLUP else table}
    rows = query(
        conn,
        """SELECT TABLE_NAME, PARTITION_NAME, PARTITION_ID, VISIBLE_VERSION,
                                  BUCKETS, REPLICATION_NUM
                           FROM information_schema.partitions_meta WHERE DB_NAME=%s""",
        (db,),
    )
    by_day = {}
    for name, part, identity, version, buckets, replicas in rows:
        if name not in tables or not re.fullmatch("p[0-9]{8}", part or ""):
            continue
        if identity is None or version is None:
            continue
        if int(buckets) != cfg["starrocks"]["buckets"] or int(replicas) != 1:
            raise RuntimeError(f"Unexpected bucket or replica count in {name}.{part}")
        day = datetime.strptime(part, "p%Y%m%d").date().isoformat()
        by_day.setdefault(day, {})[name] = [str(identity), str(version)]
    return {day: data for day, data in by_day.items() if data.keys() == tables}


def refreshes(conn, db):
    # The 4.1.4 FE can serve loads before _statistics_.task_run_history is
    # available. Retry only its known metadata RPC error, never a failed task.
    deadline = time.monotonic() + 120
    while True:
        try:
            return _refresh_history(conn, db)
        except ProgrammingError as exc:
            if "Internal error processing getTaskRuns" not in str(exc) or time.monotonic() >= deadline:
                raise
            time.sleep(2)


def _refresh_history(conn, db):
    rows = query(
        conn,
        """SELECT QUERY_ID, STATE, PROCESS_TIME, FINISH_TIME, ERROR_MESSAGE, EXTRA_MESSAGE
                          FROM information_schema.task_runs
                          WHERE `DATABASE`=%s AND TASK_SOURCE='MV'
                          ORDER BY CREATE_TIME, QUERY_ID""",
        (db,),
    )
    return [
        dict(
            id=task,
            state=state,
            started_at=str(start) if start else None,
            finished_at=str(end) if end else None,
            error=error,
            duration_s=(end - start).total_seconds() if end and start else None,
            partitions=json.loads(extra or "{}").get("mvPartitionsToRefresh", []),
        )
        for task, state, start, end, error, extra in rows
    ]


def _bytes(display):
    amount, unit = display.replace(",", "").split()
    return round(float(amount) * 1024 ** ("B", "KB", "MB", "GB", "TB", "PB").index(unit))


def storage(conn, db):
    indexes = []
    for (table,) in query(
        conn, "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA=%s", (db,)
    ):
        if table in (HOURLY, DAILY, MV):
            rows = query(conn, "SHOW DATA FROM " + _target(db, table))
            indexes.extend(
                dict(table=table, index=index, bytes=_bytes(size), rows=int(rows))
                for _, index, size, _, rows in rows
                if index != "Total"
            )
    hourly = sum(row["bytes"] for row in indexes if row["index"] == HOURLY)
    total = sum(row["bytes"] for row in indexes)
    return dict(hourly_bytes=hourly, daily_bytes=total - hourly, total_bytes=total, indexes=indexes)
