"""Pure workload validation and SQL generation, shared with experiment preview."""

from functools import cache
from pathlib import Path

import yaml

from benchmarks.starrocks.layouts.project import (
    KEYS, SECONDS, SOURCES, TABLES, USER_DIMENSIONS, USER_PEAKS, bucket, identifier, measure,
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


def columns(workload, projection, meter="api_requests"):
    if projection not in ("narrow", "full"):
        raise UnsupportedQuery(f"Unsupported projection {projection}")
    result = [] if QUERIES[workload]["grain"] == "lifetime" else ["bucket_start"]
    if projection == "narrow":
        if meter not in CATALOG["narrow"]:
            raise UnsupportedQuery(f"Unknown meter {meter}")
        return result + CATALOG["narrow"][meter]
    result.extend(SOURCES)
    if QUERIES[workload]["entity"] == "user":
        result.extend(USER_PEAKS)
        result.extend(USER_DIMENSIONS)
    return result


@cache
def resolve(layout, workload, projection, meter="api_requests"):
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
        base_keys = [k for k in source["key"] if k != "bucket_start" and k not in USER_DIMENSIONS]
        if base_keys != keys or (grain != "lifetime" and
                                (source["grain"] == "lifetime" or SECONDS[source["grain"]] > SECONDS[grain])):
            raise UnsupportedQuery(f"{layout} cannot answer {workload}")

    predicates = [f"{identifier(KEYS[k]['source'] if raw else k)} = %({k})s" for k in keys]
    select = []
    group_by = []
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
        group_by.append(time_expr)
    for name in columns(workload, projection, meter):
        if name == "bucket_start":
            continue
        if name in USER_DIMENSIONS:
            value = identifier(KEYS[name]["source"] if raw else name)
            group_by.append(value)
        else:
            peak = name in USER_PEAKS
            field = USER_PEAKS[name] if peak else SOURCES[name]
            value = identifier(name)
            if raw:
                value = "1" if field == 1 else measure(name, identifier(field))
            value = f"{'MAX' if peak else 'SUM'}({value})"
        select.append(f"{value} AS {identifier(name)}")
    grouping = "\nGROUP BY " + ", ".join(group_by) if group_by else "\nHAVING COUNT(*) > 0"
    if grain != "lifetime":
        grouping += "\nORDER BY 1"
    return TEMPLATE.format(projection=",\n       ".join(select), table="{table}",
                           predicates=" AND ".join(predicates), grouping=grouping)
