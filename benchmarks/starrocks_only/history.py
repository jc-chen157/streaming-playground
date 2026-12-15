"""Deterministic Java-generated CSV shards. The on-disk manifests are relocatable."""

from contextlib import contextmanager
from datetime import datetime, timedelta
import fcntl
import gzip
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile

from benchmarks.starrocks_only import layouts

HERE = Path(__file__).absolute().parent
JAVA = HERE / "java"
SCHEMA = HERE.parents[1] / "schemas/usage/usage-schemas.yaml"
SLICE = 100


def _json(value):
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()


def _id(spec):
    return hashlib.sha256(_json(spec)).hexdigest()


def _sha(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def _identity(cfg):
    sources = [*JAVA.glob("*.java"), JAVA / "BUILD.bazel", HERE / "history.py"]
    return {
        "builder_sha256": _id({p.name: _sha(p) for p in sources}),
        "schema_sha256": _sha(SCHEMA),
        "meters": sorted(layouts.METERS),
        "feature_density": cfg["history"].get("feature_density", 0.2),
    }


def _last_day(cfg):
    end = datetime.fromisoformat(cfg["history"]["end_utc"])
    if end.utcoffset() != timedelta() or end.time() != datetime.min.time():
        raise ValueError("History must end at UTC midnight")
    return end.date() - timedelta(days=1)


@contextmanager
def _locked(root):
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".lock").open("a") as file:
        fcntl.flock(file, fcntl.LOCK_EX)
        yield


def _write(folder, manifest):
    data = _json(manifest)
    (folder / "manifest.json").write_bytes(data)
    (folder / "manifest.sha256").write_text(hashlib.sha256(data).hexdigest())


def _read(folder):
    if not folder.exists():
        return None
    data = (folder / "manifest.json").read_bytes()
    if hashlib.sha256(data).hexdigest() != (folder / "manifest.sha256").read_text():
        raise ValueError(f"Invalid manifest checksum in {folder}")
    return json.loads(data)


def _valid(folder, entry):
    path = folder / entry["file"]
    return path.is_file() and path.stat().st_size == entry["bytes"] and _sha(path) == entry["sha256"]


def _publish(stage, target, manifest, expected):
    if expected is not None and expected != manifest:
        raise ValueError(f"Rebuilt payload differs from the original frozen manifest for {target}")
    _write(stage, manifest)
    # No partial writes. Replacement payloads have already matched every frozen digest.
    if target.exists():
        target.rename(stage.with_name("damaged-" + stage.name))
    stage.rename(target)


def _describe(folder, name, day, count):
    path = folder / (name + ".csv.gz")
    digest = hashlib.sha256()
    size = rows = 0
    with gzip.open(path, "rb") as stream:
        while block := stream.read(1024 * 1024):
            digest.update(block)
            size += len(block)
            rows += block.count(b"\n")
    if not rows:
        raise ValueError(f"Empty generated file {path}")
    return {
        "file": path.name,
        "day": day,
        "rows": rows,
        "logical_count": count,
        "event_count": count,
        "bytes": path.stat().st_size,
        "plain_bytes": size,
        "sha256": _sha(path),
        "plain_sha256": digest.hexdigest(),
    }


def _command(stage, mode, *args):
    (stage / "columns.csv").write_text(",".join(layouts.MEASURES))
    return [str(JAVA / "generator"), mode, str(stage), *map(str, args)]


def _totals(path):
    # Keep billing units separate across meters. Each daily line is one user and meter.
    totals = {}
    with gzip.open(path, "rb") as stream:
        for line in stream:
            fields = line.split(b",")
            meter = fields[3].decode("ascii")
            row = totals.setdefault(
                meter, dict(event_count=0, usage_units=0, **dict.fromkeys(layouts.PEAKS, 0))
            )
            row["event_count"] += int(fields[8])
            row["usage_units"] += int(fields[9])
            for key, value in zip(layouts.PEAKS, fields[-3:], strict=True):
                row[key] = max(row[key], int(value))
    return totals


def _shards(spec):
    for offset in reversed(range(spec["days"])):
        day = (datetime.fromisoformat(spec["last_day"]).date() - timedelta(days=offset)).isoformat()
        for company in range(1, spec["companies"] + 1):
            for org in range(1, spec["organizations_per_company"] + 1):
                for first in range(1, spec["users_per_organization"] + 1, SLICE):
                    bounds = dict(
                        day=day,
                        company_id=company,
                        organization_id=org,
                        first_user=first,
                        last_user=min(spec["users_per_organization"], first + SLICE - 1),
                        hours=23 if offset == 0 else 24,
                    )
                    yield _id(spec["builder"] | bounds), bounds


def _build(stage, shards, missing, builder, workers, progress):
    fields = ("day", "company_id", "organization_id", "first_user", "last_user", "hours")
    with (stage / "shards.tsv").open("w") as tasks:
        for key, (bounds, _) in missing.items():
            print(key, *(bounds[k] for k in fields), sep="\t", file=tasks)
    draws = builder["observations_per_hour"]
    cmd = _command(stage, "history", builder["seed"], builder["feature_density"], draws, workers)
    with subprocess.Popen(cmd, text=True, stdout=subprocess.PIPE) as process:
        try:
            for n, line in enumerate(process.stdout, 1):
                key = line.strip()
                folder = stage / key
                bounds, expected = missing[key]
                daily = (bounds["last_user"] - bounds["first_user"] + 1) * len(builder["meters"])
                hourly = daily * bounds["hours"]
                count = hourly * draws
                manifest = {"id": key, "bounds": bounds, "builder": builder}
                for name, expected_rows in (("hourly", hourly), ("daily", daily)):
                    entry = _describe(folder, name, bounds["day"], count)
                    if entry["rows"] != expected_rows:
                        raise ValueError(f"{key} has unexpected {name} row count")
                    manifest[name] = entry
                manifest["totals"] = _totals(folder / "daily.csv.gz")
                if sum(m["event_count"] for m in manifest["totals"].values()) != count:
                    raise ValueError(f"Incorrect logical observation count for {key}")
                _publish(folder, shards / key, manifest, expected)
                if n == 1 or n % 25 == 0 or n == len(missing):
                    progress(f"Generated {n}/{len(missing)} missing history shards")
            if process.wait():
                raise RuntimeError(f"History generator exited with status {process.returncode}")
        except BaseException:
            process.terminate()
            raise


def _dataset(spec, shards, keys):
    data = {
        "id": _id(spec),
        "definition": spec,
        "event_count": 0,
        "hourly_rows": 0,
        "daily_rows": 0,
        "hourly": [],
        "daily": [],
        "day_totals": {},
    }
    for key in keys:
        part = _read(shards / key)
        if (
            not part
            or part["id"] != key
            or part["bounds"] != keys[key]
            or part["builder"] != spec["builder"]
        ):
            raise ValueError(f"Missing or incompatible shard {key}")
        for grain in ("hourly", "daily"):
            data[grain].append(part[grain] | {"shard": key, "bounds": part["bounds"]})
            data[grain + "_rows"] += part[grain]["rows"]
        data["event_count"] += part["hourly"]["logical_count"]
        day = data["day_totals"].setdefault(part["bounds"]["day"], {})
        for meter, fields in part["totals"].items():
            summary = day.setdefault(meter, dict.fromkeys(fields, 0))
            for k, value in fields.items():
                summary[k] = max(value, summary[k]) if k in layouts.PEAKS else summary[k] + value
    return data


def prepare(cfg, root, progress=print):
    """Materialize only missing UTC slices. Concurrent callers share a single cache lock."""
    history, population = cfg["history"], cfg["population"]
    builder = _identity(cfg) | {
        "seed": history["seed"],
        "observations_per_hour": history.get("observations_per_hour", 2),
    }
    spec = dict(
        builder=builder,
        last_day=_last_day(cfg).isoformat(),
        days=history["days"],
        companies=population["companies"],
        organizations_per_company=population["organizations_per_company"],
        users_per_organization=history["users_per_organization"],
        slice_users=SLICE,
    )
    root = Path(root).absolute()
    shards, target = root / "shards", root / "datasets" / _id(spec)
    with _locked(root), tempfile.TemporaryDirectory(dir=root) as tmp:
        stage = Path(tmp)
        shards.mkdir(exist_ok=True)
        target.parent.mkdir(exist_ok=True)
        pinned = _read(target)
        keys = dict(_shards(spec))
        missing = {}
        for key, bounds in keys.items():
            folder = shards / key
            expected = _read(folder)
            if not expected or not all(_valid(folder, expected[k]) for k in ("hourly", "daily")):
                missing[key] = (bounds, expected)
        progress(f"History cache contains {len(keys) - len(missing)}/{len(keys)} verified shards")
        if missing:
            _build(stage, shards, missing, builder, history.get("load_workers", 2), progress)
        data = _dataset(spec, shards, keys)
        if pinned is not None and data != pinned:
            raise ValueError("History dataset no longer matches its frozen manifest")
        if pinned is None:
            folder = stage / "dataset"
            folder.mkdir()
            _publish(folder, target, data, None)
    for grain in ("hourly", "daily"):
        for entry in data[grain]:
            entry["path"] = str(shards / entry["shard"] / entry["file"])
    return data


def _make_batch(folder, trace, start):
    sequence = start // trace["batch_s"]
    release = min(start + trace["batch_s"], trace["duration_s"])
    count = (release - start) * trace["observations_per_s"]
    days = [trace["day"]]
    if trace["prior_day_fixture"] and sequence == 0:
        days.insert(0, (datetime.fromisoformat(trace["day"]).date() - timedelta(days=1)).isoformat())
    result = {"sequence": sequence, "release_s": release, "event_count": count, "probes": [], "days": days}
    for grain in ("hourly", "daily", "raw"):
        result[grain] = _describe(folder, grain, trace["day"], count)
    if result["raw"]["rows"] != count or result["hourly"]["rows"] != result["daily"]["rows"]:
        raise ValueError(f"Live batch {sequence} row mismatch")
    with gzip.open(folder / "raw.csv.gz", "rb") as raw:
        for index, row in enumerate(raw):
            if b",probe_" in row:
                company, org, user, meter, occurred, _ = row.split(b",", 5)
                result["probes"].append(
                    dict(
                        company_id=int(company),
                        organization_id=int(org),
                        user_id=int(user),
                        meter_id=meter.decode(),
                        occurred_at_ms=int(occurred),
                        scheduled_s=start + index / trace["observations_per_s"],
                    )
                )
    expected = [s for s in range(start, release) if s % trace["probe_s"] == 0]
    if [p["scheduled_s"] for p in result["probes"]] != expected:
        raise ValueError(f"Incorrect probe schedule in batch {sequence}")
    return result


def live(cfg, dest):
    """Freeze the same active-user input across retention, query depth and strategy changes."""
    inputs, pop, timing = cfg["live"], cfg["population"], cfg["timing"]
    duration = sum(timing[key] for key in ("warmup_s", "ingest_s", "mixed_s"))
    if not 0 < duration <= 3600:
        raise ValueError("Live writes must fit the reserved hour")
    trace = (
        _identity(cfg)
        | dict(
            day=_last_day(cfg).isoformat(),
            companies=pop["companies"],
            organizations_per_company=pop["organizations_per_company"],
            active_users_per_organization=pop["active_users_per_organization"],
            prior_day_fixture=bool(cfg.get("fixture") and cfg["history"]["days"] >= 2),
            duration_s=duration,
            probe_s=1,
        )
        | inputs
    )
    root = Path(dest).absolute()
    target = root / _id(trace)
    with _locked(root), tempfile.TemporaryDirectory(dir=root) as tmp:
        data = _read(target)
        if data and (data["id"] != _id(trace) or data["definition"] != trace):
            raise ValueError("Mismatched live manifest")
        if not data or not all(
            _valid(target / str(b["sequence"]), b[k])
            for b in data["batches"]
            for k in ("hourly", "daily", "raw")
        ):
            stage = Path(tmp) / "live"
            stage.mkdir()
            cmd = _command(
                stage,
                "live",
                trace["seed"],
                trace["feature_density"],
                trace["day"],
                trace["companies"],
                trace["organizations_per_company"],
                trace["active_users_per_organization"],
                trace["observations_per_s"],
                trace["batch_s"],
                duration,
                trace["probe_s"],
                str(trace["prior_day_fixture"]).lower(),
            )
            subprocess.run(cmd, check=True)
            batches = [
                _make_batch(stage / str(i), trace, start)
                for i, start in enumerate(range(0, duration, trace["batch_s"]))
            ]
            manifest = {
                "id": _id(trace),
                "definition": trace,
                "batches": batches,
                "event_count": duration * trace["observations_per_s"],
            }
            _publish(stage, target, manifest, data)
            data = manifest
    for batch in data["batches"]:
        for key in ("hourly", "daily", "raw"):
            batch[key]["path"] = str(target / str(batch["sequence"]) / batch[key]["file"])
    return data
