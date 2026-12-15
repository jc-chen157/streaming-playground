"""Run the six calendar layouts serially with the same frozen live inputs and read trace."""

from copy import deepcopy
import time
import traceback

from . import archive, comparison, history, layouts, matrix_queries as queries, recording, runtime
from . import snapshot, stack, stream_load, sweep, truth, week_seed

# Physical partitioning on the two grains. Synchronous indexes share the base partitions.
CASES = {
    "A": ("sync_rollup", "day", "day"),
    "B": ("explicit_daily", "day", "month"),
    "C": ("sync_rollup", "week", "week"),
    "D": ("explicit_daily", "week", "month"),
    "E": ("explicit_daily", "week", "week"),
    "F": ("query_time", "week", None),
}
ORDER = ("C", "B", "F", "E", "A", "D")


def configure(cfg):
    cfg = deepcopy(cfg)
    if (
        cfg["history"]["days"] < 365
        or cfg["reads"]["projection"] != "narrow"
        or cfg["live"]["batch_s"] != 10
        or cfg["sample_s"] > 5
    ):
        raise ValueError("Matrix expects annual narrow reads, 10s batches and <=5s sampling")
    cfg["timing"].update(warmup_s=20, ingest_s=10, mixed_s=90, replay_s=0)
    cfg["reads"].update(qps=8)
    return cfg


def _check_counts(conn, db, cfg, total):
    for grain in ("hourly", "daily"):
        if layouts.count(conn, db, cfg, grain) != total:
            raise ValueError(f"Incorrect {grain} count, expected {total}")


def _inventory(conn, db, cfg, days):
    result = {}
    for table, grain in ((layouts.HOURLY, cfg["base_period"]), (layouts.DAILY, cfg["daily_period"])):
        if table == layouts.DAILY and cfg["strategy"] != "explicit_daily":
            continue
        raw = layouts.query(
            conn,
            "SELECT PARTITION_NAME,PARTITION_ID,VISIBLE_VERSION,BUCKETS,REPLICATION_NUM "
            "FROM information_schema.partitions_meta WHERE DB_NAME=%s AND TABLE_NAME=%s",
            (db, table),
        )
        parts = {
            name: [str(v) for v in fields] for name, *fields in raw if name != "$shadow_automatic_partition"
        }
        if grain == "week":
            expected = {f"p{week_seed.monday(day):%Y%m%d}" for day in days}
        else:
            expected = {"p" + day[: 7 if grain == "month" else 10].replace("-", "") for day in days}
        if set(parts) != expected or any(
            v[-2:] != [str(cfg["starrocks"]["buckets"]), "1"] for v in parts.values()
        ):
            raise ValueError(f"Partition or bucket mismatch for {table}")
        result[table] = parts
    return result


def _setup(conn, state, cfg, folder, seed, proof, slots):
    db = state["db"]
    layouts._private(db)
    layouts.query(conn, f"USE {layouts._id(db)}")
    days = proof["days"]
    truth.check_restored(proof, week_seed.versions(conn, db, cfg, days), set(days))
    if cfg.get("write_mode") == "upsert":
        # The primary-key image already contains both fully verified tables.
        for grain in ("hourly", "daily"):
            sql = layouts.query(conn, "SHOW CREATE TABLE " + layouts._id("usage_user_" + grain))[0][1]
            if "PRIMARY KEY" not in sql or "snapshot_version" not in sql:
                raise ValueError("Expected versioned primary-key tables")
            (folder / f"{grain}.sql").write_text(sql)
        comparison._daily_hashes(conn, db, days)
    elif cfg["strategy"] == "explicit_daily":
        if cfg["daily_period"] == "month":
            ddl = comparison.daily_ddl(db, cfg, "monthly")
        else:
            ddl = week_seed.weekly_ddl(layouts.definitions(db, cfg)["daily"], "daily", days)
        (folder / "daily.sql").write_text(ddl)
        layouts.query(conn, ddl)
        job = stream_load.plan(state, cfg, seed, False, restored=True)
        with stream_load.launch(job, folder, "preload") as writer:
            writer.finish(600 * len(job["loads"]))
        runtime.visible(conn, db, cfg, seed["event_count"], ("daily",), time.monotonic() + 300)
        comparison._daily_hashes(conn, db, days)
    if cfg["strategy"] == "sync_rollup":
        (folder / "rollup.sql").write_text(layouts.definitions(db, cfg)["rollup"])
        archive.write(folder / "initialization.json", layouts.initialize(conn, db, cfg))
        shards = truth._shards(seed, "daily")
        for i, day in enumerate(sorted(days), 1):
            result = truth._compare(conn, db, cfg, "daily", day, truth._merge(shards[day], {}, "daily"))
            if result != days[day]["daily"]:
                raise ValueError(f"Wrong initial rollup for {day}")
            if i % 60 == 0:
                sweep.log(f"Rollup checks · {i}/{len(days)}")
    _check_counts(conn, db, cfg, seed["event_count"])
    truth.check_restored(proof, week_seed.versions(conn, db, cfg, days), set(days))
    parts = _inventory(conn, db, cfg, days)
    archive.write(folder / "partitions.json", parts)
    archive.write(folder / "storage-before.json", layouts.storage(conn, db))
    specs = queries.plans(conn, db, cfg, folder / "plans", slots)
    recording.stabilize(state, folder=folder)
    return specs


def _verify(conn, db, cfg, seed, proof, live, slots, specs, folder):
    days = deepcopy(proof["days"])
    changes = truth._fold(live)
    versions = week_seed.versions(conn, db, cfg, days)
    changed = {day for day, v in versions.items() if v != proof["versions"][day]}
    if not set(changes["hourly"]) <= changed:
        raise ValueError("Live keys absent from changed partition set")
    # Re-read every date in each changed physical partition, even if a batch touched one day.
    for grain in ("hourly", "daily"):
        shards = truth._shards(seed, grain)
        source = cfg if cfg["strategy"] == "sync_rollup" else cfg | dict(strategy="query_time")
        for day in sorted(changed):
            wanted = truth._merge(shards[day], changes[grain].get(day, {}), grain)
            days[day][grain] = truth._compare(conn, db, source, grain, day, wanted)
    if cfg["strategy"] == "explicit_daily":
        comparison._daily_hashes(conn, db, days)
    total = seed["event_count"] + live["event_count"]
    _check_counts(conn, db, cfg, total)
    _inventory(conn, db, cfg, days)
    checks = queries.validate(conn, db, cfg, slots, specs)
    archive.write(
        folder / "verification.json",
        dict(days=days, rescanned=sorted(changed), checks=checks, events=total),
    )
    return archive.fingerprint([days, checks])


def _run_one(folder, cfg, code, ref, proof, seed, live, traces, after_load=None):
    mode, base, daily = CASES[code]
    cfg = cfg | dict(strategy=mode, weekly=base == "week", base_period=base, daily_period=daily)
    snapshot.check_image(ref)
    snapshot.validate(ref, proof, seed)
    (folder / "plans").mkdir()
    start = time.monotonic()
    state = stack.start(cfg, folder, ref)
    db = state["db"]
    steps = []
    with stack.connect(state, timeout=950) as conn:
        specs = _setup(conn, state, cfg, folder, seed, proof, traces[0])
        setup = time.monotonic() - start
        for i, slots in enumerate(traces):
            path = folder / f"window-{i + 1}"
            sweep.log(
                f"{code} · {cfg.get('write_mode', 'increments')} · mixed window {i + 1}/{len(traces)}"
            )
            trace = sweep.window(live, i * 120, 120)
            row = sweep._step(
                path,
                state,
                cfg,
                conn,
                trace,
                seed["event_count"] + i * trace["event_count"],
                slots=slots,
                specs=specs,
            )
            steps.append(comparison._measures(path, row, cfg))
            sweep.log(
                f"{code} · p95 {row['p95']:.1f} ms · {row['missed']} misses · CPU {row['cpu_pct']:.1f}%"
            )
        storage = layouts.storage(conn, db)
        if after_load is not None:
            after_load(conn, state, cfg, folder, seed, live)
        sweep.log(f"{code} · reconciling changed partitions and validating all 18 query templates")
        digest = _verify(conn, db, cfg, seed, proof, live, traces[0], specs, folder)
    if stack.inspect(state) != state["inventory"]:
        raise ValueError("Changed environment")
    return dict(
        code=code,
        steps=steps,
        verified=digest,
        storage=storage,
        setup_s=setup,
        duration_s=time.monotonic() - start,
        image=ref["image"],
        workspace=state["workspace"],
    )


def attempt(study, cfg, code, base, seed, live, traces, *, after_load=None):
    root = study / code
    root.mkdir(exist_ok=True)
    for folder in sorted(root.iterdir()):
        if (folder / "checksums.json").exists():
            if archive.read(folder / "checksums.json") != archive.files(folder):
                raise ValueError(f"Evidence changed in {folder}")
            return archive.read(folder / "result.json")
        if (folder / "owner.json").exists():
            stack.cleanup(folder, failed=True)
    folder = root / str(len(list(root.iterdir())) + 1)
    folder.mkdir()
    try:
        result = _run_one(folder, cfg, code, *base, seed, live, traces, after_load)
    except BaseException:
        (folder / "failure.txt").write_text(traceback.format_exc())
        raise
    finally:
        stack.cleanup(folder, failed=(folder / "failure.txt").exists())
    result["path"] = str(folder.relative_to(study))
    archive.write(folder / "result.json", result)
    archive.write(folder / "checksums.json", archive.files(folder))
    return result


def run(study, cfg, seed, daily, weekly, cache, pin):
    cfg = configure(cfg)
    traces = [list(queries.trace(cfg, i)) for i in range(2)]
    live = history.live(cfg | dict(timing=cfg["timing"] | dict(mixed_s=210)), cache / "live")
    if live["event_count"] != 240 * cfg["live"]["observations_per_s"]:
        raise ValueError("Live trace has the wrong duration")
    bases = {"day": daily, "week": weekly}
    definition = dict(
        config=cfg,
        order=ORDER,
        cases=CASES,
        history=seed["id"],
        seed_events=seed["event_count"],
        live=pin(live),
        traces=traces,
        images={k: v[0]["image"] for k, v in bases.items()},
        seed_hash=archive.fingerprint(daily[1]["days"]),
        statements={
            code: {
                f + "-" + m: queries.spec("preview", cfg | dict(strategy=mode), f, m)
                for f in queries.FAMILIES
                for m in layouts.METERS
            }
            for code, (mode, _, _) in CASES.items()
        },
    )
    path = study / "matrix.json"
    if path.exists() and archive.fingerprint(archive.read(path)) != archive.fingerprint(definition):
        raise ValueError("Study IDs require identical inputs, trace, images and SQL")
    archive.write(path, definition)
    results = {}
    for i, code in enumerate(ORDER, 1):
        sweep.log(f"Trial {i}/6 · {code} · {CASES[code]}")
        arm = attempt(study, cfg, code, bases[CASES[code][1]], seed, live, traces)
        if results and arm["verified"] != next(iter(results.values()))["verified"]:
            raise ValueError(f"Different settled results in {code}")
        results[code] = arm
        archive.write(study / "results.json", results)
    from . import matrix_report

    print(matrix_report.render(study))
    return 0
