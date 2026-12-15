"""StarRocks objects and scan evidence for the local user-day comparison."""
import json
import re

from benchmarks.starrocks import stack
from benchmarks.starrocks.database import query
from benchmarks.starrocks.layouts import loader, project
from benchmarks.starrocks.layouts.project import identifier
from benchmarks.starrocks.verification import truth
from benchmarks.starrocks.workloads.resolve import columns, validate_params

HOURLY = "usage_user_hourly"
DAILY = "usage_user_daily"
ROLLUP = "usage_daily_rollup"
MV = "usage_daily_mv"
INDEX = {"query_time": HOURLY, "flink_daily": DAILY, "sync_rollup": ROLLUP, "async_mv": MV}
DIMENSIONS = ("company_id", "organization_id", "user_id", "meter_id")
DAY_KEY = (*DIMENSIONS, "usage_day", *project.USER_DIMENSIONS)


def _target(db, name):
    return f"{identifier(db)}.{identifier(name)}"


def _names(names):
    return ", ".join(map(identifier, names))


def _aggregates(names):
    return [f"{'MAX' if k in project.USER_PEAKS else 'SUM'}({identifier(k)}) AS {identifier(k)}"
            for k in names]


def definitions(db, config):
    """Resolve the exact same statements for preview and isolated trial setup."""
    strategy = config["daily_strategy"]
    buckets = config["buckets"]
    hourly = _target(db, HOURLY)
    statements = {"hourly": project.ddl(db, HOURLY, include_day=True, buckets=buckets)}
    measures = [*project.SOURCES, *project.USER_PEAKS]
    if strategy == "sync_rollup":
        # Retain the partition and distribution keys, and every measure, dropping only the hour.
        statements["rollup"] = (f"ALTER TABLE {hourly} ADD ROLLUP {identifier(ROLLUP)} "
                                f"({_names([*DAY_KEY, *measures])})")
    elif strategy == "async_mv":
        interval = config["refresh_s"]
        if type(interval) is not int or interval < 1:
            raise ValueError("Invalid MV refresh interval")
        statements["mv"] = (
            f"CREATE MATERIALIZED VIEW {_target(db, MV)}\n"
            "PARTITION BY usage_day\n"
            f"DISTRIBUTED BY HASH(company_id, organization_id) BUCKETS {buckets}\n"
            f"REFRESH ASYNC EVERY(INTERVAL {interval} SECOND)\n"
            'PROPERTIES ("replication_num"="1", "partition_refresh_number"="-1") AS\n'
            f"SELECT {_names(DAY_KEY)}, " + ", ".join(_aggregates(measures)) +
            f"\nFROM {hourly}\nGROUP BY {_names(DAY_KEY)}"
        )
    elif strategy == "flink_daily":
        statements["daily"] = project.ddl(db, DAILY, buckets=buckets)
    elif strategy != "query_time":
        raise ValueError(f"Unexpected daily strategy {strategy!r}")

    starts = dict.fromkeys(range(config["input"]["partitions"]), 0)
    for layout in (HOURLY, DAILY) if strategy == "flink_daily" else (HOURLY,):
        statements["load_" + layout] = loader.routine_load(
            db, layout, stack.DELTA if layout == HOURLY else stack.DAILY, "kafka:29092",
            "http://registry:8080" + stack.REGISTRY, starts, delta=True,
            batch_s=config["batch_s"], include_day=layout == HOURLY)
    return statements


def _rollup_built(conn, db):
    for row in query(conn, f"SHOW ALTER TABLE ROLLUP FROM {identifier(db)}"):
        if row[5] == ROLLUP:
            if row[8] == "CANCELLED":
                raise RuntimeError(f"Rollup failed: {row[9]}")
            return row[8] == "FINISHED"
    return False


def setup(conn, state, db, config):
    sql = definitions(db, config)
    if state["profile"] != "local-flink":
        raise ValueError("Daily strategy requires a dedicated local-flink workspace")
    query(conn, f"USE {identifier(db)}")
    if "mv" in sql and config["refresh_s"] < 60:
        # Only a disposable trial FE can lower 4.1's default minimum. Never touch the dev FE.
        if not (re.fullmatch(r"trial[0-9a-f]{15}", state["workspace"])
                and re.fullmatch(r"usage-[0-9a-f]{16}", state["project"])
                and stack.read(state["workspace"])["ports"]["sql"] == state["ports"]["sql"]):
            raise ValueError("Short MV schedules require a trial-owned frontend")
        sql = {"refresh_minimum": 'ADMIN SET FRONTEND CONFIG '
               f'("materialized_view_min_refresh_interval" = "{config["refresh_s"]}")', **sql}
    for name, statement_sql in sql.items():
        query(conn, statement_sql)
        if name == "rollup":
            stack.eventually(lambda: _rollup_built(conn, db), 120)
    return sql


def _relation(db, config):
    index = INDEX[config["daily_strategy"]]
    return _target(db, HOURLY if index == ROLLUP else index)


def _day(config):
    return "bucket_start" if config["daily_strategy"] == "flink_daily" else "usage_day"


def statement(db, config, meter):
    work = config["workload"]
    names = columns(work["id"], work["projection"], meter)
    day = _day(config)
    measures = [n for n in names if n in project.SOURCES or n in project.USER_PEAKS]
    dimensions = [n for n in names if n in project.USER_DIMENSIONS]
    select = [f"{identifier(day)} AS `bucket_start`", *_aggregates(measures), *map(identifier, dimensions)]
    predicates = [f"{identifier(k)} = %({k})s" for k in DIMENSIONS]
    predicates.extend([f"{identifier(day)} >= FROM_UNIXTIME(%(start_ms)s DIV 1000)",
                       f"{identifier(day)} < FROM_UNIXTIME(%(end_ms)s DIV 1000)"])
    return ("SELECT " + ", ".join(select) + "\nFROM " + _relation(db, config)
            + "\nWHERE " + " AND ".join(predicates)
            + "\nGROUP BY " + _names([day, *dimensions]) + "\nORDER BY 1")


def probe_sql(db, config, grain, count):
    """Force an hour-grain scan even when the daily rollup would answer SUM(event_count)."""
    if grain not in ("hourly", "daily") or type(count) is not int or count < 1:
        raise ValueError("Expected at least one probe and an hourly or daily grain")
    table = _target(db, HOURLY) if grain == "hourly" else _relation(db, config)
    period = "bucket_start" if grain == "hourly" else _day(config)
    return (f"SELECT meter_id, SUM(event_count) FROM {table} "
            f"WHERE meter_id IN ({','.join(['%s'] * count)}) GROUP BY meter_id, {period}")


def _explain(conn, sql, params, expected):
    plan = "\n".join(r[0] for r in query(conn, "EXPLAIN " + sql, params))
    scans = re.findall(r"(?im)^\s*rollup:\s*([a-z0-9_]+)", plan)
    if scans != [expected]:
        raise RuntimeError(f"Wrong physical scan, expected {expected} but found {scans}: {plan}")
    return plan


def check_profile(profile, config):
    expected = INDEX[config["daily_strategy"]]
    scans = re.findall(r"(?im)^\s*- Rollup:\s*([a-z0-9_]+)", profile or "")
    if set(scans) != {expected}:
        raise RuntimeError(f"Unexpected runtime scan, expected {expected} but found {scans}")
    return expected


def check_plan(conn, db, config, params):
    validate_params(config["workload"]["id"], params)
    expected = INDEX[config["daily_strategy"]]
    plans = [_explain(conn, statement(db, config, params["meter_id"]), params, expected)]
    for grain, index in (("hourly", HOURLY), ("daily", expected)):
        plans.append(_explain(conn, probe_sql(db, config, grain, 1), ("probe_1",), index))
    return "\n\n".join(plans)


def count(conn, db, config):
    return int(query(conn, "SELECT COALESCE(SUM(event_count),0) FROM " + _relation(db, config))[0][0])


def ready(conn, db, config):
    return bool(query(conn, "SELECT 1 FROM " + _relation(db, config) + " LIMIT 1"))


def verify(conn, db, config, event_factory):
    """Use the independent raw-event oracle for every field of both logical grains."""
    mismatch = query(conn, f"SELECT 1 FROM {_target(db, HOURLY)} "
                     "WHERE date_trunc('day', bucket_start) != usage_day LIMIT 1")
    if mismatch:
        raise truth.Mismatch({"ok": False, "reason": "Day key differs from the hourly bucket"})
    hourly = truth.verify(conn, db, HOURLY, event_factory())
    keys = [*DIMENSIONS, _day(config), *project.USER_DIMENSIONS]
    measures = _aggregates([*project.SOURCES, *project.USER_PEAKS])
    sql = (f"SELECT {_names(keys)}, " + ", ".join(measures) + f" FROM {_relation(db, config)} "
           f"GROUP BY {_names(keys)} ORDER BY {_names(keys)}")
    plan = _explain(conn, sql, None, INDEX[config["daily_strategy"]])
    daily = truth.verify_rows(conn, sql, DAILY, event_factory())
    return {"ok": True, "hourly": hourly, "daily": daily, "daily_plan": plan}


def refreshes(conn, db):
    rows = query(conn, """SELECT QUERY_ID, STATE, PROCESS_TIME, FINISH_TIME, ERROR_MESSAGE, EXTRA_MESSAGE
                          FROM information_schema.task_runs
                          WHERE `DATABASE`=%s AND TASK_SOURCE='MV'
                          ORDER BY CREATE_TIME, QUERY_ID""", (db,))
    return [dict(id=task, state=state, started_at=str(start) if start else None,
                 finished_at=str(end) if end else None, error=error,
                 duration_s=(end - start).total_seconds() if end and start else None,
                 partitions=json.loads(extra or "{}").get("mvPartitionsToRefresh", []))
            for task, state, start, end, error, extra in rows]


def _bytes(display):
    amount, unit = display.replace(",", "").split()
    return round(float(amount) * 1024 ** ("B", "KB", "MB", "GB", "TB", "PB").index(unit))


def storage(conn, db):
    """SHOW DATA is rounded, asynchronous backend reporting, including synchronous indexes."""
    indexes = []
    for table, in query(conn, "SELECT TABLE_NAME FROM information_schema.tables WHERE TABLE_SCHEMA=%s", (db,)):
        if table not in (HOURLY, DAILY, MV):
            continue
        rows = query(conn, "SHOW DATA FROM " + _target(db, table))
        indexes.extend(dict(table=table, index=index, bytes=_bytes(size), rows=int(rows))
                       for _, index, size, _, rows in rows if index != "Total")
    hourly = sum(row["bytes"] for row in indexes if row["index"] == HOURLY)
    total = sum(row["bytes"] for row in indexes)
    return dict(hourly_bytes=hourly, daily_bytes=total - hourly, total_bytes=total, indexes=indexes)


def expected_queries(events, config, params):
    """Fold each selected user/meter once for the settled replay, irrespective of QPS."""
    work = config["workload"]
    return truth.expected_daily_queries(events, work["projection"], params)
