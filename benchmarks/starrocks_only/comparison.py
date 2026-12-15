"""Paired load and daily layout trials against an unchanged verified hourly seed."""

from collections import defaultdict
from datetime import date, timedelta
import hashlib
import resource
from statistics import median
import time
import traceback

from pymysql.cursors import SSCursor

from . import archive, history, layouts, planning, recording, runtime, snapshot, stream_load, sweep, truth

LAYOUTS = {
    "rollup": ("day", 4),
    "daily": ("day", 4),
    "monthly": ("month", 4),
    "yearly": ("year", 4),
    "monthly_one": ("month", 1),
    "monthly_user": ("month", 4),
    "monthly_time": ("month", 4),
}
RATES = (5000, 10000, 20000, 40000, 80000)
WINDOW = 120


def configure(d):
    cfg = d["config"]
    if (
        cfg["starrocks"]["buckets"] != 4
        or cfg["live"]["batch_s"] != 10
        or cfg["sample_s"] > 5
        or not {"sync_rollup", "explicit_daily"} <= set(d["configs"])
    ):
        raise ValueError("Expected four buckets, 10-second loads and both daily strategies")
    cfg["reads"].update(qps=8)
    cfg["live"].update(observations_per_s=RATES[0])
    cfg["timing"].update(warmup_s=20, ingest_s=10, mixed_s=90, replay_s=0)
    d["sizing"].update(live_events=2 * WINDOW * RATES[0], mixed_requests=1440)
    d["trial_count"] = len(LAYOUTS) + 2 * (len(RATES) - 1)


def daily_ddl(db, cfg, name):
    grain, buckets = LAYOUTS[name]
    if name == "rollup":
        raise ValueError("A rollup has no second table")
    ddl = layouts.definitions(db, cfg)["daily"]
    ddl = ddl.replace("date_trunc('day', bucket_start)", f"date_trunc('{grain}', bucket_start)")
    ddl = ddl.replace("BUCKETS 4", f"BUCKETS {buckets}")
    if name == "monthly_user":
        ddl = ddl.replace("HASH(company_id, organization_id)", "HASH(company_id, organization_id, user_id)")
    if name == "monthly_time":
        keys = layouts.columns("daily")[: -len(layouts.MEASURES)]
        new = ["bucket_start"] + [k for k in keys if k != "bucket_start"]
        ddl = ddl.replace(layouts._names(keys), layouts._names(new))
        lines = ddl.splitlines()
        lines.insert(1, lines.pop(1 + keys.index("bucket_start")))
        ddl = "\n".join(lines)
    return ddl


def _daily_hashes(conn, db, expected):
    """Bound sorting to seven dates. Hash canonical rows in logical key order for each day."""
    cols = layouts.columns("daily")
    fields = ", ".join(f"CAST({layouts._id(k)} AS VARCHAR)" for k in cols)
    keys = layouts._names(cols[: -len(layouts.MEASURES)])
    sql = (
        f"SELECT CONCAT_WS(',', {fields}) FROM {layouts._target(db, layouts.DAILY)} "
        f"WHERE bucket_start >= %s AND bucket_start < %s ORDER BY bucket_start, {keys}"
    )
    days = sorted(expected)
    for start in range(0, len(days), 7):
        group = days[start : start + 7]
        end = date.fromisoformat(group[-1]) + timedelta(days=1)
        with conn.cursor(SSCursor) as cur:
            cur.execute(sql, (group[0], end.isoformat()))
            source = iter(cur)
            for day in group:
                sha = hashlib.sha256()
                want = expected[day]["daily"]
                for _ in range(want["rows"]):
                    row = next(source, None)
                    if not row:
                        raise truth.Mismatch(f"Missing daily results on {day}")
                    sha.update(row[0].encode() if isinstance(row[0], str) else row[0])
                    sha.update(b"\n")
                if sha.hexdigest() != want["sha256"]:
                    raise truth.Mismatch(f"Daily result mismatch on {day}")
            if next(source, None) is not None:
                raise truth.Mismatch("Extra daily results")
        if start % 70 == 0:
            sweep.log(f"Daily checks · {start + len(group)}/{len(days)}")


def _inventory(conn, db, name, days):
    grain, buckets = LAYOUTS[name]
    table = layouts.HOURLY if name == "rollup" else layouts.DAILY
    parts = layouts.query(
        conn,
        "SELECT PARTITION_NAME, PARTITION_ID, VISIBLE_VERSION, BUCKETS, REPLICATION_NUM "
        "FROM information_schema.partitions_meta WHERE DB_NAME=%s AND TABLE_NAME=%s ORDER BY PARTITION_NAME",
        (db, table),
    )
    parts = [p for p in parts if p[0] != "$shadow_automatic_partition"]
    width = {"day": 10, "month": 7, "year": 4}[grain]
    expected = {"p" + day[:width].replace("-", "") for day in days}
    if {p[0] for p in parts} != expected or any(int(p[3]) != buckets or int(p[4]) != 1 for p in parts):
        raise ValueError(f"Unexpected layout for {table}: {len(parts)} partitions, expected {len(expected)}")
    return [list(map(str, p)) for p in parts]


def _setup(state, conn, cfg, folder, seed, proof, name):
    db = state["db"]
    for child in ("definitions", "profiles"):
        (folder / child).mkdir()
    slots = [next(planning.trace(cfg))]
    if name == "rollup":
        recorder = recording.Recorder(state, folder, cfg, scored={}).start()
        try:
            initial = runtime._seed(state, cfg, conn, folder, seed, slots, recorder, {}, proof)
        finally:
            recorder.stop()
        if initial["days"] != proof["days"]:
            raise ValueError("Wrong rollup result")
    else:
        layouts._private(db)
        layouts.query(conn, f"USE {layouts._id(db)}")
        ddl = daily_ddl(db, cfg, name)
        (folder / "definitions/daily.sql").write_text(ddl)
        layouts.query(conn, ddl)
        job = stream_load.plan(state, cfg, seed, False, restored=True)
        with stream_load.launch(job, folder, "preload") as writer:
            writer.finish(600 * len(job["loads"]))
        runtime.visible(conn, db, cfg, seed["event_count"], ("daily",), time.monotonic() + 300)
        initial = truth.verify(conn, db, cfg | {"strategy": "query_time"}, seed, seed=proof, restored=True)
        _daily_hashes(conn, db, initial["days"])
        archive.write(folder / "seed-verification.json", initial)
        runtime._plans(conn, db, cfg, folder, "seed", slots)
        recording.stabilize(state, folder=folder)
    parts = _inventory(conn, db, name, initial["days"])
    archive.write(folder / "partitions.json", parts)
    return initial, len(parts)


def _child_cpu():
    stats = resource.getrusage(resource.RUSAGE_CHILDREN)
    return stats.ru_utime + stats.ru_stime


def _measures(path, row, cfg):
    loads = [a for a in archive.records(path / "loads.jsonl") if a["phase"] == "measure"]
    grouped = defaultdict(dict)
    for a in loads:
        grouped[a["sequence"]][a["grain"]] = (a["queue_ns"] + a["elapsed_ns"]) / 1e6
    if len(grouped) != 9 or any(set(g) != set(stream_load.grains(cfg)) for g in grouped.values()):
        raise ValueError("Expected nine complete mixed batches per destination")
    times = [max(g.values()) for g in grouped.values()]
    if not row["coverage"] or row["errors"] or (cfg["grafana"] and not row["grafana_cpu_samples"]):
        raise ValueError("Incomplete telemetry or query errors")
    row.update(
        batch_ms=median(times),
        batch_max_ms=max(times),
        batch_times_ms=times,
        physical_rows_s=sum(a["rows"] for a in loads) / 90,
        mib_s=sum(a["bytes"] for a in loads) / 90 / 2**20,
        miss_pct=100 * row["missed"] / row["slots"],
        trace=archive.digest(path / "trace.jsonl"),
    )
    return row


def differences(left, right):
    """Compare dual writes with the rollup. Direction must also agree across both windows."""
    flags = set()
    for field, relative, absolute in (
        ("batch_ms", 0.25, 150),
        ("cpu", 0.20, 0.1),
        ("daily_p95_s", 0, 1),
        ("miss_pct", 0, 1),
    ):
        a, b = left[field], right[field]
        if abs(a - b) >= max(absolute, relative * min(a, b)):
            flags.add(field + (":daily_higher" if a > b else ":rollup_higher"))
    return flags


def stop_reasons(daily, rollup):
    if len(daily) != 2 or len(rollup) != 2:
        raise ValueError("Need two complete windows")
    return sorted(set.intersection(*(differences(a, b) for a, b in zip(daily, rollup, strict=True))))


def _trial(folder, ref, cfg, name, rate, seed, proof, live):
    from . import stack

    start = time.monotonic()
    cfg = cfg | dict(strategy="sync_rollup" if name == "rollup" else "explicit_daily")
    state = stack.start(cfg, folder, ref)
    db = state["db"]
    with stack.connect(state, timeout=950) as conn:
        initial, partitions = _setup(state, conn, cfg, folder, seed, proof, name)
        setup = time.monotonic() - start
        steps = []
        for index in range(2):
            path = folder / f"window-{index + 1}"
            sweep.log(f"{name} · {rate:,}/s · window {index + 1}/2")
            part = sweep.window(live, index * WINDOW, WINDOW)
            cpu = _child_cpu()
            row = sweep._step(path, state, cfg, conn, part, seed["event_count"] + index * rate * WINDOW)
            row["helper_cpu_s"] = _child_cpu() - cpu
            steps.append(_measures(path, row, cfg))
            sweep.log(
                f"p95 {row['p95']:.1f} ms · median batch {row['batch_ms']:.1f} ms · CPU {row['cpu_pct']:.1f}%"
            )
        sweep.log(f"{name} · checking all changed data")
        source = cfg if name == "rollup" else cfg | dict(strategy="query_time")
        final = truth.verify(conn, db, source, seed, live, seed=initial)
        if name != "rollup":
            if layouts.count(conn, db, cfg, "daily") != final["event_count"]:
                raise ValueError("Daily totals diverged")
            _daily_hashes(conn, db, final["days"])
        _inventory(conn, db, name, final["days"])
        runtime._plans(conn, db, cfg, folder, "drained", [next(planning.trace(cfg))])
        archive.write(folder / "verification.json", final)
        return dict(
            name=name,
            rate=rate,
            live=live["id"],
            history=seed["id"],
            image=state["inventory"]["image"],
            verified=archive.fingerprint(final["days"]),
            event_count=final["event_count"],
            setup_s=setup,
            storage=layouts.storage(conn, db),
            partitions=partitions,
            steps=steps,
        )


def _attempt(study, ref, cfg, name, rate, seed, proof, live):
    from . import stack

    path = study / f"{rate}-{name}"
    path.mkdir(exist_ok=True)
    for old in sorted(path.iterdir()):
        if (old / "checksums.json").exists():
            if archive.read(old / "checksums.json") != archive.files(old):
                raise ValueError(f"Evidence mismatch in {old}")
            return archive.read(old / "result.json")
    folder = path / str(1 + len(list(path.iterdir())))
    folder.mkdir()
    sweep.log(f"Starting {name} · {rate:,} observations/s")
    snapshot.check_image(ref)
    try:
        result = _trial(folder, ref, cfg, name, rate, seed, proof, live)
    except BaseException:
        (folder / "failure.txt").write_text(traceback.format_exc())
        raise
    finally:
        stack.cleanup(folder, failed=(folder / "failure.txt").exists())
    result["path"] = str(folder.relative_to(study))
    archive.write(folder / "result.json", result)
    archive.write(folder / "checksums.json", archive.files(folder))
    return result


def run(study, d, cache, seed, proof, pin):
    cfg, ref = d["config"], d["snapshot"]
    snapshot.validate(ref, proof, seed)
    definition = dict(
        config=cfg,
        history=seed["id"],
        snapshot=ref["image"],
        proof=ref["proof_sha256"],
        layouts=LAYOUTS,
        rates=RATES,
        trace=list(planning.trace(cfg)),
    )
    path = study / "comparison.json"
    if path.exists() and archive.fingerprint(archive.read(path)) != archive.fingerprint(definition):
        raise ValueError("Resume requires the same configuration, image and trace")
    archive.write(path, definition)
    results = []
    flags = []
    for index, rate in enumerate(RATES):
        settings = cfg | dict(live=cfg["live"] | dict(observations_per_s=rate))
        generation = settings | dict(timing=cfg["timing"] | dict(mixed_s=2 * WINDOW - 30))
        sweep.log(f"Preparing {rate:,}/s trace")
        tick = time.monotonic()
        live = history.live(generation, cache / "live")
        timing = study / f"prepare-{rate}.json"
        if not timing.exists():
            archive.write(timing, dict(seconds=time.monotonic() - tick, live=pin(live)))
        if archive.read(timing)["live"] != pin(live) or live["event_count"] != 2 * WINDOW * rate:
            raise ValueError("Frozen live inputs changed")
        cases = list(LAYOUTS) if index == 0 else (["daily", "rollup"] if index % 2 else ["rollup", "daily"])
        pair = {}
        for name in cases:
            arm = _attempt(study, ref, settings, name, rate, seed, proof, live)
            if arm["live"] != live["id"] or arm["image"] != ref["image"] or arm["history"] != seed["id"]:
                raise ValueError("Mismatched trial input")
            if pair and (
                arm["verified"] != next(iter(pair.values()))["verified"]
                or [r["trace"] for r in arm["steps"]]
                != [r["trace"] for r in next(iter(pair.values()))["steps"]]
            ):
                raise ValueError("Unmatched results or query traces")
            pair[name] = arm
            results.append(arm)
            if len(pair) == 2:
                flags = stop_reasons(pair["daily"]["steps"], pair["rollup"]["steps"])
                sweep.log(f"Stop criteria for 01 at {rate:,}/s: {flags or 'none'}")
            archive.write(study / "results.json", dict(arms=results, stop=flags, complete=False))
        if flags:
            break
    archive.write(study / "results.json", dict(arms=results, stop=flags, complete=True))
    print(study / "results.json")
    return 0
