"""Versioned full-row loads for weekly hourly and monthly daily usage."""

from . import (
    archive,
    history,
    layouts,
    recording,
    runtime,
    snapshot,
    stack,
    stream_load,
    sweep,
    truth,
    week_seed,
)
from threading import Event, Thread
import time


def ddl(db, cfg, grain, days):
    if grain not in ("hourly", "daily"):
        raise ValueError("Expected hourly or daily")
    keys = layouts.columns(grain)[: -len(layouts.MEASURES)]
    types = layouts.SCHEMA["pre_aggregates"]
    fields = types["key_columns"] | types["user_dimensions"] | {"usage_day": {"type": "DATETIME"}}
    columns = [f"{layouts._id(k)} {fields[k]['type']} NOT NULL" for k in keys]
    columns.extend(f"{layouts._id(k)} BIGINT NOT NULL" for k in layouts.MEASURES)
    columns.append('`snapshot_version` BIGINT NOT NULL DEFAULT "0"')
    # Signup attributes are values, never part of the business identity.
    primary = [k for k in keys if k not in layouts.PROFILE]
    part = "date_trunc('month', bucket_start)"
    if grain == "hourly":
        part = week_seed.weekly_ddl("date_trunc('day', usage_day)", grain, days)
    return (
        f"CREATE TABLE {layouts._target(db, 'usage_user_' + grain)} (\n  "
        + ",\n  ".join(columns)
        + f"\n) ENGINE=OLAP\nPRIMARY KEY ({layouts._names(primary)})\nPARTITION BY {part}\n"
        + layouts._distribution(cfg)
        + '\nPROPERTIES ("replication_num"="1", "enable_persistent_index"="true")'
    )


def load(state, conn, cfg, seed, folder):
    db = state["db"]
    days = {s["day"] for s in seed["hourly"]}
    layouts._private(db)
    layouts.query(conn, f"CREATE DATABASE {layouts._id(db)}")
    layouts.query(conn, f"USE {layouts._id(db)}")
    for grain in ("hourly", "daily"):
        sql = ddl(db, cfg, grain, days)
        (folder / (grain + ".sql")).write_text(sql)
        layouts.query(conn, sql)
    job = stream_load.plan(state, cfg, seed, False)
    sweep.log(f"Loading primary-key history, {len(job['loads'])} HTTP bundles")
    with stream_load.launch(job, folder, "preload") as writer:
        writer.finish(600 * len(job["loads"]))
    runtime.visible(conn, db, cfg, seed["event_count"], ("hourly", "daily"), time.monotonic() + 300)
    for tab in (layouts.HOURLY, layouts.DAILY):
        if layouts.query(conn, f"SELECT MAX(snapshot_version) FROM {layouts._id(tab)}")[0][0] != 0:
            raise ValueError("Unexpected seed version")


def prepare(state, conn, cfg, seed, folder, reference):
    started = time.monotonic()
    stop = Event()
    worker = Thread(target=snapshot._heartbeat, args=(folder, started, stop), daemon=True)
    worker.start()
    rec = recording.Recorder(state, folder, cfg, scored={}).start()
    try:
        rec.mark("preload")
        load(state, conn, cfg, seed, folder)
        rec.mark("initialize")
        proof = truth.verify(conn, state["db"], cfg, seed, progress=sweep.log)
        if proof["days"] != reference["days"]:
            raise ValueError("Seed differs from the increment baseline")
        proof["versions"] = week_seed.versions(conn, state["db"], cfg, proof["days"])
        archive.write(folder / "seed-verification.json", proof)
        rec.mark("stabilize")
        recording.stabilize(state, folder=folder)
        if stack.inspect(state) != state["inventory"]:
            raise RuntimeError("Container changed during preparation")
        return proof
    finally:
        stop.set()
        worker.join()
        rec.stop()


def image(cache, cfg, seed, weekly):
    import tempfile
    from pathlib import Path

    original, reference = weekly
    cfg = cfg | dict(strategy="explicit_daily", weekly=True, grafana=False)
    key = archive.fingerprint(
        dict(
            parent=original["key"],
            builder=archive.digest(Path(__file__)),
            ddl=[ddl("preview", cfg, g, reference["days"]) for g in ("hourly", "daily")],
        )
    )
    target = cache / key
    with history._locked(cache):
        ref = history._read(target)
        if ref is None:
            with tempfile.TemporaryDirectory(dir=cache) as tmp:
                stage = Path(tmp)
                start = time.monotonic()
                try:
                    state = stack.start(cfg, stage)
                    if state["inventory"]["image"] != original["base"] or state["free_bytes"] < 2 * sum(
                        x["plain_bytes"] for x in seed["hourly"]
                    ):
                        raise ValueError("Base image or Docker capacity incompatible")
                    with stack.connect(state, timeout=950) as conn:
                        proof = prepare(state, conn, cfg, seed, stage, reference)
                    tag = f"sr02-seed:{key}-{state['db'][5:]}"
                    frozen = snapshot._freeze(state, tag)
                    ref = dict(
                        key=key,
                        tag=tag,
                        image=frozen,
                        base=original["base"],
                        db=state["db"],
                        history=seed["id"],
                        proof_sha256=archive.fingerprint(proof),
                        built_at=archive.now(),
                        build_s=time.monotonic() - start,
                    )
                    snapshot.check_image(ref)
                    snapshot.validate(ref, proof, seed)
                finally:
                    stack.cleanup(stage)
                history._write(stage, ref)
                stage.rename(target)
        if ref["key"] != key or ref["base"] != original["base"]:
            raise ValueError("Unmatched primary-key image")
        snapshot.check_image(ref)
        proof = archive.read(target / "seed-verification.json")
        snapshot.validate(ref, proof, seed)
        if proof["days"] != reference["days"]:
            raise ValueError("Snapshot failed baseline equivalence")
        sweep.log(f"Verified primary-key image ready · {ref['tag']}")
        return ref, proof
