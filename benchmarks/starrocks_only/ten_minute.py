"""Materialize versioned bucket files and refold them into absolute hour and day rows.

The direct benchmark reserves one live UTC hour. Its preceding 23 hours are
represented by the verified daily seed. No historical hours are modified here.
"""

from datetime import datetime, timedelta
import gzip

from . import history, layouts, truth, sweep


def _rows(file, offset):
    for line in truth._lines(file):
        parts = line.split(b",")
        if len(parts) != offset + 3 + len(layouts.MEASURES):
            raise ValueError("Unexpected input layout")
        yield (
            tuple(parts[:4]),
            parts[offset - 1],
            (tuple(parts[offset : offset + 3]), tuple(map(int, parts[offset + 3 :]))),
        )


def _merge(previous, incoming):
    if previous is None:
        return incoming
    if previous[0] != incoming[0]:
        raise ValueError("Immutable user profile changed")
    return incoming[0], truth._plus(previous[1], incoming[1])


def _line(key, times, row, version):
    profile, values = row
    return (
        b",".join((*key, *times, *profile, *(str(n).encode() for n in values), str(version).encode()))
        + b"\n"
    )


def store_buckets(cfg, live, path):
    """The simulated streaming operator retains one ten-minute map, no hourly or daily state."""
    step = cfg["live"]["batch_s"]
    if 600 % step or live["definition"]["prior_day_fixture"]:
        raise ValueError("Snapshot trace requires aligned batches within one reserved hour")
    anchor = datetime.fromisoformat(cfg["history"]["end_utc"]) - timedelta(hours=1)
    current = {}
    files = []
    path.mkdir(parents=True)
    for i, batch in enumerate(live["batches"]):
        version = i + 1
        if batch["sequence"] != i or batch["release_s"] != version * step or i * step >= 3600:
            raise ValueError("Non-contiguous batch schedule")
        interval = i * step // 600
        if i and i * step % 600 == 0:
            current.clear()
            sweep.log(f"Closed interval {interval} · cleared active ten-minute state")
        start = (anchor + timedelta(minutes=10 * interval)).strftime("%Y-%m-%d %H:%M:%S").encode()
        name = f"{version:04d}"
        file = path / (name + ".csv.gz")
        with gzip.GzipFile(str(file), "wb", mtime=0, compresslevel=1) as ten:
            for key, period, row in _rows(batch["hourly"], 6):
                if period != anchor.strftime("%Y-%m-%d %H:00:00").encode():
                    raise ValueError("Event outside reserved hour")
                current[key] = _merge(current.get(key), row)
                ten.write(_line(key, [start], current[key], version))
        files.append(
            history._describe(path, name, anchor.date().isoformat(), batch["event_count"])
            | dict(path=str(file), interval=interval, version=version)
        )
    return files


def _read_bucket(entry):
    for line in truth._lines(entry):
        fields = line.split(b",")
        if len(fields) != 9 + len(layouts.MEASURES) or int(fields[-1]) != entry["version"]:
            raise ValueError("Invalid persisted bucket")
        yield tuple(fields[:4]), (tuple(fields[5:8]), tuple(map(int, fields[8:-1])))


def _completed(entries):
    # A key with no events near the boundary can be absent from the last flush.
    latest = {}
    for entry in entries:
        latest.update(_read_bucket(entry))
    return latest


def freeze(cfg, seed, live, path):
    files = store_buckets(cfg, live, path / "ten-minute")
    anchor = datetime.fromisoformat(cfg["history"]["end_utc"]) - timedelta(hours=1)
    day = anchor.date().isoformat()
    hour = anchor.strftime("%Y-%m-%d %H:00:00").encode()
    midnight = (day + " 00:00:00").encode()
    # An offline reference for the sum and peaks of the preceding closed hours.
    prefix = {}
    for file in seed["daily"]:
        if file["day"] == day:
            for key, period, row in _rows(file, 5):
                if period != midnight or key in prefix:
                    raise ValueError("Unmatched daily prefix")
                prefix[key] = row
    snap = live | dict(batches=[], ten_minute=files)
    closed = []
    for i, (batch, entry) in enumerate(zip(live["batches"], files, strict=True)):
        version = entry["version"]
        if entry["interval"] != len(closed):
            closed.append(_completed(e for e in files[:i] if e["interval"] == len(closed)))
        folder = path / str(i)
        folder.mkdir()
        updated = batch.copy()
        with (
            gzip.GzipFile(str(folder / "hourly.csv.gz"), "wb", mtime=0, compresslevel=1) as hourly,
            gzip.GzipFile(str(folder / "daily.csv.gz"), "wb", mtime=0, compresslevel=1) as daily,
        ):
            for key, active in _read_bucket(entry):
                total = active
                for closed_bucket in closed:
                    total = _merge(closed_bucket.get(key), total)
                hourly.write(_line(key, [day.encode(), hour], total, version))
                daily.write(_line(key, [midnight], _merge(prefix.get(key), total), version))
        for grain in ("hourly", "daily"):
            entry = history._describe(folder, grain, day, batch["event_count"])
            if entry["rows"] != batch[grain]["rows"]:
                raise ValueError("Snapshot must contain exactly the changed keys")
            updated[grain] = entry | dict(path=str(folder / entry["file"]), snapshot_version=version)
        snap["batches"].append(updated)
        if version % 12 == 0:
            sweep.log(f"Prepared {version}/{len(live['batches'])} cumulative batches")
    return snap
