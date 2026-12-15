"""Partition-bounded checks against canonical seed files and the original live observations."""

from collections import defaultdict
from datetime import UTC, datetime, timedelta
import gzip
import hashlib
from itertools import zip_longest

from pymysql.cursors import SSCursor

from benchmarks.starrocks_only import layouts


class Mismatch(ValueError):
    """Ineligible trial. Include just the first differing row in the error."""


def _lines(entry):
    digest = hashlib.sha256()
    with gzip.open(entry["path"], "rb") as stream:
        for line in stream:
            digest.update(line)
            yield line.removesuffix(b"\n")
    if digest.hexdigest() != entry["plain_sha256"]:
        raise Mismatch(f"Uncompressed checksum mismatch for {entry['path']}")


def _plus(left, right):
    split = len(layouts.SUMS)
    return tuple(a + b for a, b in zip(left[:split], right[:split], strict=True)) + tuple(
        max(a, b) for a, b in zip(left[split:], right[split:], strict=True)
    )


def _identity(parts):
    return int(parts[0]), int(parts[1]), int(parts[2]), parts[3]


def _fold(live):
    """At most one vector per touched key and hour. Never read the writer's aggregate batches."""
    result = {"hourly": defaultdict(dict), "daily": defaultdict(dict)}
    if live is None:
        return result
    profiles = {}
    count = 0
    for batch in live["batches"]:
        for line in _lines(batch["raw"]):
            fields = line.split(b",")
            key = _identity(fields)
            profile = tuple(fields[5:8])
            if profiles.setdefault(key[:3], profile) != profile:
                raise Mismatch(f"Changed signup fields for user {key[:3]}")
            ts = datetime.fromtimestamp(int(fields[4]) // 1000, UTC)
            day = ts.date().isoformat()
            hour = ts.strftime("%Y-%m-%d %H:00:00").encode()
            units = tuple(map(int, fields[8:]))
            if len(units) != len(layouts.MEASURES) or units[0] != 1 or units[-3] != units[1]:
                raise Mismatch("Live trace is missing fields or contains a pre-aggregated row")
            by_key = result["hourly"][day]
            row = by_key.get((*key, hour))
            by_key[(*key, hour)] = (profile, units if row is None else _plus(row[1], units))
            count += 1
    if count != live["event_count"]:
        raise Mismatch(f"Read {count} live observations, expected {live['event_count']}")
    # Every hour is keyed by scoped identity. Combining the raw folds preserves individual peaks.
    for day, hours in result["hourly"].items():
        midnight = (day + " 00:00:00").encode()
        days = result["daily"][day]
        for key, (profile, values) in hours.items():
            daily_key = (*key[:4], midnight)
            previous = days.get(daily_key)
            days[daily_key] = (profile, values if previous is None else _plus(previous[1], values))
    return result


def _combine(line, key, row, grain):
    profile, values = row
    if line is None:
        fields = [*(str(i).encode() for i in key[:3]), key[3]]
        if grain == "hourly":
            fields.append(key[4][:10])
        fields.extend([key[4], *profile])
    else:
        start = 9 if grain == "hourly" else 8
        parts = line.split(b",")
        fields = parts[:start]
        if tuple(fields[-3:]) != profile:
            raise Mismatch(f"Signup fields differ between raw input and seed for {key[:3]}")
        values = _plus(tuple(map(int, parts[start:])), values)
    return b",".join((*fields, *(str(value).encode() for value in values)))


def _merge(entries, increments, grain):
    """Merge two ordered sources. Untouched partitions pass through without decoding."""
    updates = iter(sorted(increments))
    current = next(updates, None)
    bucket = 5 if grain == "hourly" else 4
    for entry in entries:
        for line in _lines(entry):
            if current is not None:
                fields = line.split(b",", bucket + 1)
                key = (*_identity(fields), fields[bucket])
                while current is not None and current < key:
                    yield _combine(None, current, increments[current], grain)
                    current = next(updates, None)
                if current == key:
                    line = _combine(line, key, increments[key], grain)
                    current = next(updates, None)
            yield line
    while current is not None:
        yield _combine(None, current, increments[current], grain)
        current = next(updates, None)


def _select(db, cfg, grain):
    """Send one canonical CSV field per row, avoiding 114 Python conversions per seed row."""
    table, day = layouts.relation(db, cfg, grain)
    keys = layouts.columns(grain)[: -len(layouts.MEASURES)]
    if grain == "daily":
        keys[keys.index("bucket_start")] = day
    expressions = [
        "CAST(usage_day AS DATE)" if k == "usage_day" and grain == "hourly" else layouts._id(k)
        for k in keys
    ]
    expressions.extend(layouts._agg(k) if grain == "daily" else layouts._id(k) for k in layouts.MEASURES)
    parts = ", ".join(f"CAST({expr} AS VARCHAR)" for expr in expressions)
    grouping = f" GROUP BY {layouts._names(keys)}" if grain == "daily" else ""
    return (
        f"SELECT CONCAT_WS(',', {parts}) FROM {table} WHERE {day} = %s"
        + grouping
        + f" ORDER BY {layouts._names(keys)}"
    )


def _compare(conn, db, cfg, grain, day, expected):
    digest = hashlib.sha256()
    sql = _select(db, cfg, grain)
    rows = 0
    with conn.cursor(SSCursor) as cur:
        cur.execute(sql, (day,))
        for rows, (want, got) in enumerate(zip_longest(expected, cur), start=1):
            actual = (got[0].encode() if isinstance(got[0], str) else got[0]) if got else None
            if want != actual:
                raise Mismatch(f"{grain} {day} row {rows}: expected {want!r}, received {actual!r}")
            digest.update(actual)
            digest.update(b"\n")
    return {"rows": rows, "sha256": digest.hexdigest()}


def _shards(history, grain):
    result = defaultdict(list)
    for entry in history[grain]:
        result[entry["day"]].append(entry)
    return result


def check_restored(seed, versions, days):
    """An image can only supply a proof for the exact hourly partitions it contained."""
    if set(seed["days"]) != days or set(seed["versions"]) != days or set(versions) != days:
        raise Mismatch("Snapshot partition set changed")
    for day in days:
        original = seed["versions"][day].get(layouts.HOURLY)
        if not original or versions[day].get(layouts.HOURLY) != original:
            raise Mismatch(f"Snapshot hourly partition changed on {day}")


def verify(conn, db, cfg, history, live=None, *, seed=None, restored=False, progress=None):
    """Validate both grains in UTC day order. Skip only proven unchanged partitions on replay."""
    increments = _fold(live)
    versions = layouts.partition_versions(conn, db, cfg)
    total = history["event_count"] + (0 if live is None else live["event_count"])
    result = {"ok": True, "event_count": total, "versions": versions, "days": {}, "rescanned": []}
    inputs = {grain: _shards(history, grain) for grain in ("hourly", "daily")}
    if set(inputs["hourly"]) != set(inputs["daily"]):
        raise Mismatch("Hourly and daily seed days differ")
    if seed is not None and (not seed["ok"] or seed["event_count"] != history["event_count"]):
        raise Mismatch("Seed verification missing or incompatible")
    days = sorted(inputs["hourly"].keys() | increments["hourly"].keys())
    if restored:
        if seed is None or live is not None:
            raise Mismatch("Snapshot verification requires a seed and no live input")
        check_restored(seed, versions, set(days))
        result["reused_hourly_days"] = len(days)
    for index, day in enumerate(days, 1):
        if (
            seed is not None
            and (not restored or cfg["strategy"] == "query_time")
            and day not in increments["hourly"]
            and day in versions
            and versions[day] == seed["versions"].get(day)
        ):
            result["days"][day] = seed["days"][day]
            continue
        if progress and (index == 1 or index % 10 == 0 or index == len(days)):
            target = "daily" if restored else "hourly and daily"
            progress(f"Verifying {target} partition {index}/{len(days)} ({day})")
        result["rescanned"].append(day)
        result["days"][day] = {}
        for grain in inputs:
            if restored and grain == "hourly":
                result["days"][day][grain] = seed["days"][day][grain]
                continue
            rows = _merge(inputs[grain][day], increments[grain].get(day, {}), grain)
            result["days"][day][grain] = _compare(conn, db, cfg, grain, day, rows)
    for grain in inputs:
        visible = layouts.count(conn, db, cfg, grain)
        if visible != total:
            raise Mismatch(f"{grain} has {visible} observations, expected {total}")
        result[grain + "_rows"] = sum(day[grain]["rows"] for day in result["days"].values())
        if live is None and result[grain + "_rows"] != history[grain + "_rows"]:
            raise Mismatch(f"{grain} seed row count differs from manifest")
    return result


def expected(cfg, history, live, params_list):
    """Compute each unique settled response once outside timing, only for requested days and users."""
    if not params_list:
        return []
    end = datetime.fromisoformat(cfg["history"]["end_utc"])
    start = end - timedelta(days=cfg["reads"]["days"])
    request_keys = []
    for params in params_list:
        if (params["start_ms"], params["end_ms"]) != (
            int(start.timestamp() * 1000),
            int(end.timestamp() * 1000),
        ):
            raise ValueError("Settled replay parameters do not match the configured UTC range")
        request_keys.append(
            (
                params["company_id"],
                params["organization_id"],
                params["user_id"],
                params["meter_id"].encode(),
            )
        )
    results = {key: [] for key in request_keys}
    positions = {
        meter.encode(): [layouts.columns("daily").index(col) for col in layouts.projection(cfg, meter)]
        for meter in layouts.METERS
    }
    daily = _fold(live)["daily"]
    files = _shards(history, "daily")
    for offset in range(cfg["reads"]["days"]):
        bucket = (start + timedelta(days=offset)).replace(tzinfo=None)
        day = bucket.date().isoformat()
        for line in _merge(files[day], daily.get(day, {}), "daily"):
            parts = line.split(b",")
            key = _identity(parts)
            if key in results:
                values = (parts[i].decode() if i in (6, 7) else int(parts[i]) for i in positions[key[3]])
                results[key].append((bucket, *values))
    cached = {key: tuple(rows) for key, rows in results.items()}
    return [cached[key] for key in request_keys]
