"""Direct ingestion of absolute values, guarded by per-key publication versions."""

import gzip
import time
from . import archive, history, layouts, planning, runtime, stack, stream_load, sweep, upsert_seed


def _entry(path, grain, day, count, version):
    data = history._describe(path, grain, day, count)
    return data | dict(path=str(path / data["file"]), snapshot_version=version)


def _write(path, rows):
    with gzip.GzipFile(str(path), "wb", mtime=0, compresslevel=1) as out:
        for row in rows:
            out.write(row + b"\n")


def _direct(state, cfg, folder, batch, tag):
    folder.mkdir()
    job = stream_load.plan(state, cfg, dict(batches=[batch]), True)
    # Prove conditional replacement independently of transaction-label deduplication.
    job.update(live=False, workers=1)
    for load in job["loads"]:
        load["label"] += "_" + tag
    with stream_load.launch(job, folder, "write") as writer:
        writer.finish(120)


def check(study, cache):
    cfg = planning.fixture()["config"] | dict(
        strategy="explicit_daily", write_mode="upsert", grafana=False, weekly=True
    )
    seed = history.prepare(cfg, cache, progress=sweep.log)
    day = seed["hourly"][-1]["day"]
    results = []
    try:
        state = stack.start(cfg, study)
        with stack.connect(state) as conn:
            upsert_seed.load(state, conn, cfg, seed, study)
            for i, (version, units, peak, expected) in enumerate(
                [
                    (1, 100, 100, (1, 100, 100)),
                    (2, 250, 150, (2, 250, 150)),
                    (2, 250, 150, (2, 250, 150)),
                    (1, 100, 100, (2, 250, 150)),
                    (3, 180, 90, (3, 180, 90)),
                ]
            ):
                path = study / f"case-{i}"
                path.mkdir()
                batch = dict(sequence=i, release_s=2)
                for grain in ("hourly", "daily"):
                    period = [day, day + " 23:00:00"] if grain == "hourly" else [day + " 00:00:00"]
                    values = [2, units, *([0] * (len(layouts.SUMS) - 2)), peak, 8, 2]
                    row = ",".join(
                        map(str, [1, 1, 1, "audit_meter", *period, 123, "ca", "paid", *values, version])
                    )
                    _write(path / (grain + ".csv.gz"), [row.encode()])
                    batch[grain] = _entry(path, grain, day, 2, version)
                _direct(state, cfg, path / "receipts", batch, f"test{i}")
                for grain in ("hourly", "daily"):
                    sql = f"SELECT snapshot_version,usage_units,{layouts.PEAKS[0]} FROM usage_user_{grain} WHERE meter_id='audit_meter'"
                    actual = layouts.query(conn, sql)
                    if tuple(actual) != (expected,):
                        raise ValueError(f"Wrong {grain} result {actual}, expected {expected}")
                results.append(dict(input=[version, units, peak], both=expected))
                sweep.log(f"Passed version {version}, units {units}, peak {peak} -> {expected}")
        archive.write(study / "check.json", results)
    finally:
        stack.cleanup(study, failed=not (study / "check.json").exists())
    return 0


def replay(conn, state, cfg, folder, seed, live):
    total = seed["event_count"] + live["event_count"]
    sweep.log("Replaying latest then oldest snapshots under new labels")
    results = {}
    batch_count = len(live["batches"])
    for tag, batch in (("before", None), ("duplicate", live["batches"][-1]), ("stale", live["batches"][0])):
        if batch:
            _direct(state, cfg, folder / tag, batch, tag)
        runtime.visible(conn, state["db"], cfg, total, ("hourly", "daily"), time.monotonic() + 90)
        stamps = {}
        for grain in ("hourly", "daily"):
            table, day = layouts.relation(state["db"], cfg, grain)
            stamps[grain] = [
                list(map(int, row))
                for row in layouts.query(
                    conn,
                    f"SELECT snapshot_version, COUNT(*), SUM(event_count) FROM {table} "
                    f"WHERE {day}=%s AND snapshot_version>0 GROUP BY snapshot_version ORDER BY 1",
                    (live["definition"]["day"],),
                )
            ]
            if not stamps[grain] or stamps[grain][-1][0] != batch_count:
                raise ValueError("Expected final snapshot version not visible")
        if tag != "before" and stamps != results["before"]:
            raise ValueError(f"{tag} changed the snapshot version distribution")
        results[tag] = stamps
    archive.write(folder / "replay.json", results)


def run(study, cfg, seed, weekly, primary, cache, pin):
    from . import matrix_runner, matrix_queries, ten_minute, upsert_report

    cfg = matrix_runner.configure(cfg)
    traces = [list(matrix_queries.trace(cfg, i)) for i in range(6)]
    generated = cfg | dict(timing=cfg["timing"] | dict(mixed_s=690))
    live = history.live(generated, cache / "live")
    manifest = study / "upsert.json"
    if manifest.exists():
        old = archive.read(manifest)
        absolute = archive.read(study / "payload.json")
        elapsed = old["prepare_s"]
    else:
        sweep.log("Preparing absolute totals from 10-minute buckets")
        started = time.monotonic()
        absolute = ten_minute.freeze(cfg, seed, live, study / "payload")
        elapsed = time.monotonic() - started
        archive.write(study / "payload.json", absolute)
    definition = dict(
        config=cfg,
        history=seed["id"],
        seed_events=seed["event_count"],
        source=archive.source(),
        live=pin(live),
        absolute=pin(absolute),
        traces=traces,
        images={"increments": weekly[0], "upsert": primary[0]},
        prepare_s=elapsed,
    )
    if manifest.exists() and archive.fingerprint(old) != archive.fingerprint(definition):
        raise ValueError("Input, image, or source drift on resume")
    archive.write(manifest, definition)
    (study / "upsert.sha256").write_text(archive.digest(manifest))
    results = {}
    for mode, base, feed in (("increments", weekly, live), ("upsert", primary, absolute)):
        sweep.log(f"Layout D · {mode} · {len(traces)} windows")
        root = study / mode
        root.mkdir(exist_ok=True)
        result = matrix_runner.attempt(
            root,
            cfg | dict(write_mode=mode),
            "D",
            base,
            seed,
            feed,
            traces,
            after_load=replay if mode == "upsert" else None,
        )
        results[mode] = result
        archive.write(study / "results.json", results)
    if results["increments"]["verified"] != results["upsert"]["verified"]:
        raise ValueError("Final hourly, daily or monthly totals differ")
    print(upsert_report.render(study))
    return 0
