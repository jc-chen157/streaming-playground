"""Single-request timing for a UTC-configured PyMySQL connection per client."""

import time

import pymysql

from benchmarks.starrocks.layouts.project import table_name
from benchmarks.starrocks.workloads.resolve import columns, resolve, validate_params


def _statement(database, layout, workload, projection, params):
    template = resolve(layout, workload, projection, params.get("meter_id"))
    validate_params(workload, params)
    return template.format(table=table_name(database, layout))


def explain(conn, database, layout, workload, projection, params):
    sql = _statement(database, layout, workload, projection, params)
    with conn.cursor() as cur:
        cur.execute("EXPLAIN " + sql, params)
        return "\n".join(str(row[0]) for row in cur.fetchall())


def _profile(cur, sample):
    try:
        cur.execute("SELECT LAST_QUERY_ID()")
        sample["profile_id"] = cur.fetchone()[0]
        cur.execute("SELECT GET_QUERY_PROFILE(%s)", (sample["profile_id"],))
        sample["profile"] = cur.fetchone()[0]
        if not sample["profile"]:
            sample["profile_error"] = "Profile unavailable"
    except pymysql.Error as exc:
        sample["profile_error"] = str(exc)


def run(conn, database, layout, workload, projection, params, *, profile=False, statement=None):
    """Return JSON-serializable timing metadata and the complete result separately."""
    sql = statement or _statement(database, layout, workload, projection, params)
    sample = {"query_id": workload, "params": params, "projection": projection,
              "error": None, "timeout": False, "rows": 0, "profile_id": None,
              "profile": None, "profile_error": None}
    rows = ()
    with conn.cursor() as cur:
        if profile:
            cur.execute("SET enable_profile = true")
        sample["started_ns"] = time.time_ns()
        start = time.monotonic_ns()
        try:
            cur.execute(sql, params)
            rows = cur.fetchall()
            sample["elapsed_ns"] = time.monotonic_ns() - start
            sample["rows"] = len(rows)
            actual = [col[0].lower() for col in cur.description]
            if actual != columns(workload, projection, params["meter_id"]):
                sample["error"] = f"Unexpected result columns: {actual}"
            if profile:
                _profile(cur, sample)
        except (pymysql.Error, TimeoutError) as exc:
            sample["elapsed_ns"] = time.monotonic_ns() - start
            sample["error"] = str(exc)
            msg = str(exc).lower()
            sample["timeout"] = isinstance(exc, TimeoutError) or "timeout" in msg or "timed out" in msg
        finally:
            if profile and conn.open:
                cur.execute("SET enable_profile = false")
    return sample, rows
