"""Identical mixed traces, physical read targets and independent post-drain checks."""

from collections import defaultdict
from datetime import datetime, timedelta
import random

from . import archive, layouts, planning


FAMILIES = {
    "H24": ("hour", 24),
    "H168": ("hour", 168),
    "D30": ("day", 30),
    "D365": ("day", 365),
    "M3": ("month", 3),
    "M12": ("month", 12),
}
MIX = ["H24", "H168", "D30", "D365"] * 2 + ["M3", "M12"]


def bounds(cfg, family):
    grain, n = FAMILIES[family]
    end = datetime.fromisoformat(cfg["history"]["end_utc"])
    if grain == "hour":
        # Every selected user has data for the last complete hour. The live hour is sparse.
        end -= timedelta(hours=1)
        start = end - timedelta(hours=n)
    elif grain == "day":
        start = end - timedelta(days=n)
    else:
        last = end - timedelta(days=1)
        year, month = divmod(last.year * 12 + last.month - n, 12)
        start = last.replace(year=year, month=month + 1, day=1)
    if start < datetime.fromisoformat(cfg["history"]["end_utc"]) - timedelta(days=cfg["history"]["days"]):
        raise ValueError("Insufficient history for the matrix")
    return dict(start_ms=int(start.timestamp() * 1000), end_ms=int(end.timestamp() * 1000))


def trace(cfg, window):
    seed = cfg["live"]["seed"] + window
    rng = random.Random(seed + 1100)
    query_cfg = cfg | dict(live=cfg["live"] | dict(seed=seed))
    deck = []
    for item in planning.trace(query_cfg):
        if not deck:
            deck = MIX.copy()
            rng.shuffle(deck)
        family = deck.pop()
        item["params"].update(family=family, **bounds(cfg, family))
        yield item


def spec(db, cfg, family, meter):
    grain, n = FAMILIES[family]
    hour = grain == "hour"
    table, day = layouts.relation(db, cfg, "hourly" if hour else "daily")
    stamp = "bucket_start" if hour else day
    period = f"date_trunc('month', {stamp})" if grain == "month" else stamp
    clauses = [f"{col}=%({col})s" for col in layouts.IDENTITY]
    clauses.extend(
        [f"{stamp}>=from_unixtime(%(start_ms)s DIV 1000)", f"{stamp}<from_unixtime(%(end_ms)s DIV 1000)"]
    )
    if hour:
        clauses.extend(
            [
                "usage_day>=date_trunc('day',from_unixtime(%(start_ms)s DIV 1000))",
                "usage_day<from_unixtime(%(end_ms)s DIV 1000)",
            ]
        )
    measures = ", ".join(layouts._agg(c) for c in layouts.projection(cfg, meter))
    statement = (
        f"SELECT {period} AS period_start, {measures} FROM {table} WHERE "
        + " AND ".join(clauses)
        + f" GROUP BY {period} ORDER BY 1"
    )
    return dict(sql=statement, rows=n, strategy="query_time" if hour else cfg["strategy"])


def plans(conn, db, cfg, folder, slots):
    specs = {}
    for family in FAMILIES:
        for meter in layouts.METERS:
            item = spec(db, cfg, family, meter)
            specs[family, meter] = item
            params = next(
                x["params"]
                for x in slots
                if x["params"]["family"] == family and x["params"]["meter_id"] == meter
            )
            expected = layouts.INDEX[item["strategy"]]
            plan = layouts._explain(conn, item["sql"], params, expected)
            (folder / f"{family}-{meter}.sql").write_text(item["sql"])
            (folder / f"{family}-{meter}.txt").write_text(plan)
            if len(layouts.query(conn, item["sql"], params)) != item["rows"]:
                raise ValueError(f"Unpopulated key in {family}/{meter}")
    return specs


def _fold(rows, grain):
    result = defaultdict(lambda: [0] * 6)
    for ts, *values in rows:
        period = ts if grain == "hour" else ts.replace(hour=0, day=1 if grain == "month" else ts.day)
        target = result[period]
        for i, value in enumerate(values):
            target[i] += int(value)
    return tuple((t, *vals) for t, vals in sorted(result.items()))


def validate(conn, db, cfg, slots, specs):
    """Refold raw hourly keys in Python, independently of the selected aggregate index."""
    digests = {}
    for (family, meter), item in specs.items():
        params = next(
            x["params"]
            for x in slots
            if x["params"]["family"] == family and x["params"]["meter_id"] == meter
        )
        fields = layouts._names(layouts.projection(cfg, meter))
        source = (
            f"SELECT bucket_start,{fields} FROM {layouts._target(db, layouts.HOURLY)} "
            "WHERE company_id=%(company_id)s AND organization_id=%(organization_id)s "
            "AND user_id=%(user_id)s AND meter_id=%(meter_id)s "
            "AND usage_day>=date_trunc('day',from_unixtime(%(start_ms)s DIV 1000)) "
            "AND usage_day<from_unixtime(%(end_ms)s DIV 1000) "
            "AND bucket_start>=from_unixtime(%(start_ms)s DIV 1000) "
            "AND bucket_start<from_unixtime(%(end_ms)s DIV 1000)"
        )
        expected = _fold(layouts.query(conn, source, params), FAMILIES[family][0])
        actual = layouts.query(conn, item["sql"], params)
        if tuple(actual) != expected or len(expected) != item["rows"]:
            raise ValueError(f"Wrong settled totals for {family} {meter}")
        digests[family + "-" + meter] = archive.fingerprint(
            [[t.isoformat(), *vals] for t, *vals in expected]
        )
    return digests
