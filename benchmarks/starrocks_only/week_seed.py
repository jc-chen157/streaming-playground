"""Weekly physical layout. Preserve every daily checksum and the existing daily image."""

from datetime import date, timedelta
from pathlib import Path
import tempfile
import time
from threading import Event, Thread

from . import archive, history, layouts, recording, runtime, snapshot, stack, stream_load, sweep, truth


def monday(day):
    d = date.fromisoformat(day)
    return d - timedelta(days=d.weekday())


def weekly_ddl(ddl, grain, days):
    key = {"hourly": "usage_day", "daily": "bucket_start"}[grain]
    expression = f"date_trunc('day', {key})"
    if ddl.count(expression) != 1 or not days:
        raise ValueError("Expected exactly one daily partition expression and populated dates")
    parts = []
    for start in sorted({monday(day) for day in days}):
        stop = start + timedelta(days=7)
        parts.append(f'PARTITION p{start:%Y%m%d} VALUES [("{start}"), ("{stop}"))')
    return ddl.replace(expression, f"RANGE({key}) (\n" + ",\n".join(parts) + "\n)")


def versions(conn, db, cfg, days):
    raw = layouts.partition_versions(conn, db, cfg | dict(strategy="query_time"))
    lookup = {day: monday(day).isoformat() if cfg.get("weekly") else day for day in days}
    if set(raw) != set(lookup.values()):
        raise ValueError(
            f"Calendar mismatch, expected {len(set(lookup.values()))} partitions, saw {len(raw)}"
        )
    return {day: raw[key] for day, key in lookup.items()}


def _build(folder, cfg, seed, daily_proof, ddl, key, base):
    start = time.monotonic()
    stop = Event()
    worker = Thread(target=snapshot._heartbeat, args=(folder, start, stop), daemon=True)
    worker.start()
    try:
        state = stack.start(cfg, folder)
        if state["inventory"]["image"] != base or state["free_bytes"] < 2 * sum(
            x["plain_bytes"] for x in seed["hourly"]
        ):
            raise ValueError("Check image and free Docker space for weekly seed")
        recorder = recording.Recorder(state, folder, cfg, scored={}).start()
        try:
            db = state["db"]
            layouts._private(db)
            with stack.connect(state, timeout=950) as conn:
                recorder.mark("preload")
                layouts.query(conn, f"CREATE DATABASE {layouts._id(db)}")
                layouts.query(conn, f"USE {layouts._id(db)}")
                actual = ddl.replace("`preview`.", layouts._id(db) + ".")
                (folder / "hourly.sql").write_text(actual)
                layouts.query(conn, actual)
                job = stream_load.plan(state, cfg, seed, False)
                sweep.log(f"Weekly preload · {len(job['loads'])} HTTP bundles")
                with stream_load.launch(job, folder, "preload") as writer:
                    writer.finish(600 * len(job["loads"]))
                runtime.visible(conn, db, cfg, seed["event_count"], ("hourly",), time.monotonic() + 300)
                recorder.mark("initialize")
                before = versions(conn, db, cfg, daily_proof["days"])
                proof = truth.verify(conn, db, cfg, seed, progress=sweep.log)
                if proof["days"] != daily_proof["days"]:
                    raise ValueError("Weekly history differs from the verified daily image")
                proof["versions"] = before
                archive.write(folder / "seed-verification.json", proof)
                recorder.mark("stabilize")
                recording.stabilize(state, folder=folder)
                truth.check_restored(proof, versions(conn, db, cfg, proof["days"]), set(proof["days"]))
        finally:
            recorder.stop()
        tag = f"sr02-seed:{key}-{db[5:]}"
        image = snapshot._freeze(state, tag)
        return dict(
            key=key,
            tag=tag,
            image=image,
            base=base,
            db=db,
            history=seed["id"],
            proof_sha256=archive.fingerprint(proof),
            built_at=archive.now(),
            build_s=time.monotonic() - start,
        )
    finally:
        stop.set()
        worker.join()
        stack.cleanup(folder)


def prepare(cache, cfg, seed, daily_ref, daily_proof):
    cfg = cfg | dict(strategy="query_time", weekly=True, grafana=False)
    ddl = weekly_ddl(layouts.definitions("preview", cfg)["hourly"], "hourly", daily_proof["days"])
    key = archive.fingerprint(
        dict(source=daily_ref["key"], ddl=ddl, builder=archive.digest(Path(__file__)))
    )
    target = cache / key
    with history._locked(cache):
        ref = history._read(target)
        if ref is None:
            with tempfile.TemporaryDirectory(dir=cache) as tmp:
                stage = Path(tmp)
                ref = _build(stage, cfg, seed, daily_proof, ddl, key, daily_ref["base"])
                snapshot.check_image(ref)
                snapshot.validate(ref, archive.read(stage / "seed-verification.json"), seed)
                history._write(stage, ref)
                stage.rename(target)
        if ref["key"] != key or ref["base"] != daily_ref["base"]:
            raise ValueError("Incompatible weekly image")
        snapshot.check_image(ref)
        proof = archive.read(target / "seed-verification.json")
        snapshot.validate(ref, proof, seed)
        if proof["days"] != daily_proof["days"]:
            raise ValueError("Unmatched history")
        sweep.log(f"Weekly snapshot ready · {ref['tag']}")
        return ref, proof
