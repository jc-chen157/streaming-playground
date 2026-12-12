"""Pure workload validation and SQL generation, shared with experiment preview."""

from functools import cache
from pathlib import Path

import yaml

from benchmarks.starrocks.layouts.project import (
    KEYS, SECONDS, SOURCES, TABLES, bucket, identifier, measure,
)


HERE = Path(__file__).parent
CATALOG = yaml.safe_load((HERE / "catalog.yaml").read_text())
TEMPLATE = (HERE / "rollup.sql").read_text().strip()
QUERIES = CATALOG["queries"]


class UnsupportedQuery(ValueError):
    pass


def validate_params(workload, params):
    query = QUERIES[workload]
    required = CATALOG["keys"][query["entity"]]
    if any(k not in params for k in required):
        raise ValueError(f"Missing parameters for {workload}: expected {required}")
    if query["grain"] != "lifetime":
        start, end = params["start_ms"], params["end_ms"]
        if (type(start) is not int or type(end) is not int or start < 0
                or start % (1000 * SECONDS[query["grain"]])
                or end - start != query["hours"] * 3600000):
            raise ValueError(f"Invalid or misaligned interval for {workload}")


def columns(workload, projection):
    if projection not in ("narrow", "full"):
        raise UnsupportedQuery(f"Unsupported projection {projection}")
    result = [] if QUERIES[workload]["grain"] == "lifetime" else ["bucket_start"]
    return result + (list(SOURCES) if projection == "full" else CATALOG["narrow"])


@cache
def resolve(layout, workload, projection):
    """Render the SQL with a trusted table placeholder and PyMySQL named parameters."""
    if workload not in QUERIES:
        raise UnsupportedQuery(f"Unknown workload {workload}")
    query = QUERIES[workload]
    grain = query["grain"]
    raw = layout == "raw"
    keys = CATALOG["keys"][query["entity"]]
    if not raw:
        if layout not in TABLES:
            raise UnsupportedQuery(f"Unknown layout {layout}")
        source = TABLES[layout]
        base_keys = [k for k in source["key"] if k != "bucket_start"]
        if base_keys != keys or (grain != "lifetime" and
                                (source["grain"] == "lifetime" or SECONDS[source["grain"]] > SECONDS[grain])):
            raise UnsupportedQuery(f"{layout} cannot answer {workload}")

    predicates = [f"{identifier(KEYS[k]['source'] if raw else k)} = %({k})s" for k in keys]
    select = []
    grouping = "\nHAVING COUNT(*) > 0"
    if grain != "lifetime":
        if raw:
            time_expr = bucket("`occurredAt`", grain)
            predicates += ["`occurredAt` >= %(start_ms)s", "`occurredAt` < %(end_ms)s"]
        else:
            time_expr = "`bucket_start`"
            if grain != source["grain"]:
                unit = {"hourly": "hour", "daily": "day"}[grain]
                time_expr = f"DATE_TRUNC('{unit}', `bucket_start`)"
            predicates += ["`bucket_start` >= FROM_UNIXTIME(%(start_ms)s DIV 1000)",
                           "`bucket_start` < FROM_UNIXTIME(%(end_ms)s DIV 1000)"]
        select.append(f"{time_expr} AS `bucket_start`")
        grouping = "\nGROUP BY " + time_expr + "\nORDER BY 1"
    for name in columns(workload, projection):
        if name == "bucket_start":
            continue
        value = identifier(name)
        if raw:
            field = SOURCES[name]
            value = "1" if field == 1 else measure(name, identifier(field))
        select.append(f"SUM({value}) AS {identifier(name)}")
    return TEMPLATE.format(projection=",\n       ".join(select), table="{table}",
                           predicates=" AND ".join(predicates), grouping=grouping)
