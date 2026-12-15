"""Seed one empty database and measure the timed path using independent client connections."""

from concurrent.futures import ThreadPoolExecutor
import json
import re
import resource
import sys
from threading import Event, Lock
import time

from . import layouts as sql, recording, stack, stream_load, truth


def _wait(until):
    time.sleep(max(0, until - time.monotonic()))


def _profile(text):
    """Keep raw profiles. Missing counters are different from zero work."""
    result = {}
    for field, name in (
        ("scan_rows", "RawRowsRead"),
        ("scan_bytes", "BytesRead"),
        ("cpu_ns", "QueryCumulativeCpuTime"),
        ("server_ns", "Total"),
    ):
        m = re.search(r" - " + name + r":\s*([\d.]+)[ ]*(ns|us|ms|s|KB|MB|GB|B|K|M)?\b", text)
        if m:
            scale = {
                "us": 1000,
                "ms": 10**6,
                "s": 10**9,
                "KB": 1024,
                "MB": 1024**2,
                "GB": 1024**3,
                "K": 1000,
                "M": 10**6,
            }
            result[field] = round(float(m[1]) * scale.get(m[2], 1))
    return result


def _plans(conn, db, cfg, folder, stage, slots):
    for meter in sql.METERS:
        params = slots[0]["params"] | {"meter_id": meter}
        statement = sql.statement(db, cfg, meter)
        (folder / "definitions" / f"read-{meter}.sql").write_text(statement)
        plan = sql.check_plan(conn, db, cfg, params)
        (folder / "profiles" / f"{stage}-{meter}.txt").write_text(plan)
        if not sql.query(conn, statement, params):
            raise ValueError(f"Unpopulated warm-up key for {meter}")


def reads(state, cfg, folder, slots, start, expected=None, *, specs=None):
    """Open-loop arrivals. Each fixed slot belongs to one client and is never rescheduled."""
    work = cfg["reads"]
    clients = work["clients"]
    phase = "measure" if expected is None else "settled"
    interval = clients / work["qps"]
    lock = Lock()
    templates = {m: sql.statement(state["db"], cfg, m) for m in sql.METERS}
    first = {}
    for slot in slots:
        params = slot["params"]
        first.setdefault((params.get("family"), params["meter_id"]), slot["sequence"])
    wall = time.time_ns() + round((start - time.monotonic()) * 1e9)

    def client(i):
        with stack.connect(state, timeout=60) as conn:
            for slot in slots[i::clients]:
                seq, params = slot["sequence"], slot["params"]
                scheduled = start + slot["offset_ns"] / 1e9
                meter = params["meter_id"]
                key = (params.get("family"), meter)
                spec = specs[key] if specs else None
                capture = seq % 100 == 0 or seq == first[key]
                _wait(scheduled)
                delay = max(0, time.monotonic() - scheduled)
                sample = dict(
                    phase=phase,
                    sequence=seq,
                    params=params,
                    client=i,
                    missed=delay >= interval,
                    scheduled_ns=wall + slot["offset_ns"],
                    queue_ns=round(delay * 1e9),
                )
                try:
                    if sample["missed"]:
                        continue
                    if capture:
                        sql.query(conn, "SET enable_profile=true")
                    sample["started_ns"] = time.time_ns()
                    sample["queue_ns"] = round(max(0, time.monotonic() - scheduled) * 1e9)
                    tick = time.monotonic_ns()
                    rows = sql.query(conn, spec["sql"] if spec else templates[meter], params)
                    sample.update(elapsed_ns=time.monotonic_ns() - tick, rows=len(rows))
                    target = spec["rows"] if spec else work["days"]
                    if len(rows) != target:
                        raise ValueError(f"Expected {target} rows, got {len(rows)}")
                    if expected is not None and tuple(rows) != expected[seq]:
                        raise ValueError(f"Incorrect settled result for request {seq}")
                    if capture:
                        qid = sql.query(conn, "SELECT LAST_QUERY_ID()")[0][0]
                        sql.query(conn, "SET enable_profile=false")
                        sample["profile_id"] = qid
                        # Resolve profiles off the timed connection, after the last scheduled read.
                        with lock:
                            profiles.append(sample)
                except Exception as error:
                    sample["error"] = str(error)
                    raise
                finally:
                    with lock:
                        collected.append(sample)
                        print(json.dumps(sample), file=log)

    def collect_profile(sample):
        with stack.connect(state) as conn:
            for _ in range(5):
                text = sql.query(conn, "SELECT GET_QUERY_PROFILE(%s)", (sample["profile_id"],))[0][0]
                if text:
                    path = f"profiles/{phase}-{sample['sequence']}.txt"
                    (folder / path).write_text(text)
                    params = sample["params"]
                    scan_cfg = specs[params["family"], params["meter_id"]] if specs else cfg
                    sample.update(_profile(text), scan=sql.check_profile(text, scan_cfg), profile_file=path)
                    return
                time.sleep(0.08)
            sample["profile_unavailable"] = True

    # Fetch periodically to avoid evicting profiles on long or busy trials.
    profiles, collected, pending = [], [], []
    with (
        (folder / f"{phase}-slots.jsonl").open("x") as log,
        ThreadPoolExecutor(max_workers=clients) as pool,
        ThreadPoolExecutor(max_workers=2) as profiler,
    ):
        futures = [pool.submit(client, i) for i in range(clients)]
        while True:
            finished = all(f.done() for f in futures)
            with lock:
                while profiles:
                    pending.append(profiler.submit(collect_profile, profiles.pop(0)))
            if finished:
                break
            time.sleep(0.05)
        for f in futures + pending:
            f.result()
    with (folder / "queries.jsonl").open("a") as out:
        for row in sorted(collected, key=lambda item: item["sequence"]):
            print(json.dumps(row), file=out)


def _probes(state, cfg, folder, live, start, stop, hourly_seen):
    """Observe both paths until the last batch has drained, including partial E visibility."""
    probes = [(item, batch["release_s"]) for batch in live["batches"] for item in batch["probes"]]
    pending = {}
    index = 0
    with stack.connect(state) as conn, (folder / "probes.jsonl").open("x") as out:
        while True:
            final = stop.is_set()
            now = time.monotonic()
            while index < len(probes) and now >= start + probes[index][1]:
                item, release = probes[index]
                pending[item["meter_id"]] = dict(probe=item, release=release)
                index += 1
            for grain in ("hourly", "daily"):
                markers = [p["probe"] for p in pending.values() if grain not in p]
                if not markers:
                    continue
                statement, args = sql.probe_sql(state["db"], cfg, grain, markers)
                rows = sql.query(conn, statement, args)
                elapsed = time.monotonic() - start
                for meter, count in rows:
                    if count != 1 or grain in pending[meter]:
                        raise ValueError(f"Duplicate visible marker {meter}")
                    pending[meter][grain] = elapsed
                    if grain == "hourly":
                        hourly_seen.set()
            for meter, item in list(pending.items()):
                if "hourly" in item and "daily" in item:
                    sent = item["probe"]["scheduled_s"]
                    release = item["release"]
                    row = dict(
                        phase=stream_load.phase(cfg, sent),
                        meter=meter,
                        scheduled_s=sent,
                        release_s=release,
                        hourly_probe_ms=(item["hourly"] - sent) * 1000,
                        probe_ms=(item["daily"] - sent) * 1000,
                        daily_release_ms=(item["daily"] - release) * 1000,
                        hourly_release_ms=(item["hourly"] - release) * 1000,
                    )
                    print(json.dumps(row), file=out, flush=True)
                    del pending[meter]
            if final:
                if pending or index < len(probes):
                    raise RuntimeError("Missing markers after drain")
                return
            stop.wait(max(0, now + 0.25 - time.monotonic()))


def visible(conn, db, cfg, count, grains, deadline):
    while time.monotonic() < deadline:
        counts = {grain: sql.count(conn, db, cfg, grain) for grain in grains}
        if any(n > count for n in counts.values()):
            raise ValueError(f"Duplicate increments, expected {count}: {counts}")
        if all(n == count for n in counts.values()):
            return counts
        time.sleep(0.5)
    raise TimeoutError(f"Visibility deadline reached waiting for {count} observations")


def _duplicate_check(state, conn, cfg, job, folder):
    # Only in the tiny fixture. Intentionally repeat a successful label after its receipt was saved.
    duplicate = folder / "duplicate-check"
    duplicate.mkdir()
    retry = job | {"loads": job["loads"][:1]}
    with stream_load.launch(retry, duplicate, "retry") as writer:
        try:
            writer.finish(60)
        except RuntimeError:
            receipt = json.loads((duplicate / "loads.jsonl").read_text())
            if (
                receipt["status"] == "Label Already Exists"
                and receipt["response"].get("ExistingJobStatus") == "FINISHED"
            ):
                return
            raise
    raise ValueError("A replayed label was accepted twice")


def _seed(state, cfg, conn, folder, seed, slots, recorder, runtime, restored=None):
    db = state["db"]
    recorder.mark("preload")
    ddl = sql.create(conn, db, cfg, restored=restored is not None)
    for name, statement in ddl.items():
        (folder / "definitions" / (name + ".sql")).write_text(statement)
    job = stream_load.plan(state, cfg, seed, False, restored=restored is not None)
    if restored is not None:
        print(f"Restored {seed['hourly_rows']:,} hourly rows from the snapshot", file=sys.stderr)
    if job["loads"]:
        print(f"Preloading {len(job['loads'])} HTTP bundles", file=sys.stderr)
        with stream_load.launch(job, folder, "preload") as writer:
            writer.finish(600 * len(job["loads"]))
        if cfg.get("fixture") and restored is None:
            _duplicate_check(state, conn, cfg, job, folder)
    else:
        (folder / "preload.json").write_text(json.dumps(job))
    visible(conn, db, cfg, seed["event_count"], stream_load.grains(cfg), time.monotonic() + 300)
    recorder.mark("initialize")
    runtime["initialization"] = sql.initialize(conn, db, cfg)
    proof = truth.verify(
        conn,
        db,
        cfg,
        seed,
        seed=restored,
        restored=restored is not None,
        progress=lambda msg: print(msg, file=sys.stderr),
    )
    (folder / "seed-verification.json").write_text(json.dumps(proof))
    _plans(conn, db, cfg, folder, "seed", slots)
    recorder.mark("stabilize")

    def idle():
        return cfg["strategy"] != "async_mv" or not any(
            r["state"] in ("PENDING", "RUNNING") for r in sql.refreshes(conn, db)
        )

    recording.stabilize(state, timeout_s=120 if state["fixture"] else 900, idle=idle, folder=folder)
    runtime["seed_storage"] = sql.storage(conn, db)
    runtime["seed_refreshes"] = sql.refreshes(conn, db) if cfg["strategy"] == "async_mv" else []
    return proof


def mixed(state, cfg, conn, folder, prior_events, live, slots, recorder, runtime, *, specs=None):
    """One continuous writer window, including all scheduled reads and a natural drain."""
    db = state["db"]
    t = cfg["timing"]
    job = stream_load.plan(state, cfg, live, True)
    stop = Event()
    with stream_load.launch(job, folder, "live") as writer, ThreadPoolExecutor(max_workers=1) as pool:
        start = time.monotonic() + 1
        origin = time.time_ns() + round((start - time.monotonic()) * 1e9)
        runtime["live_start_ns"] = origin
        writer.start(origin)
        recorder.mark("warmup", start)
        hourly_seen = Event()
        probes = pool.submit(_probes, state, cfg, folder, live, start, stop, hourly_seen)
        try:
            ingest = start + t["warmup_s"]
            mixed = ingest + t["ingest_s"]
            drain = mixed + t["mixed_s"]
            _wait(ingest - 0.25)
            recorder.mark("ingest", ingest)
            _wait(mixed - 0.5)
            if probes.done():
                probes.result()
            if writer.proc.poll() is not None:
                writer.finish(0.1)
                raise RuntimeError("Live writer ended before mixed phase")
            # A scheduled view can legitimately lag a short sweep warmup. The probe worker
            # still requires both sides of every marker, including pending ones, at drain.
            pending_daily = not (folder / "probes.jsonl").stat().st_size
            runtime["daily_pending_at_start"] = pending_daily
            if not hourly_seen.is_set() or (pending_daily and cfg["strategy"] != "async_mv"):
                raise RuntimeError("No live marker before mixed reads. Increase warmup_s.")
            recorder.mark("measure", mixed)
            # Count late completions separately without stretching the resource sampling window.
            recorder.mark("drain", drain)
            reads(state, cfg, folder, slots, mixed, specs=specs)
            _wait(drain)
            deadline = drain + t["drain_timeout_s"]
            writer.finish(deadline - time.monotonic())
            visible(conn, db, cfg, prior_events + live["event_count"], ("hourly", "daily"), deadline)
            runtime["drain_s"] = time.monotonic() - drain
        finally:
            stop.set()
        probes.result()
    recorder.mark("verify")
    if cfg["strategy"] == "async_mv":
        skip = {task["id"] for task in runtime["seed_refreshes"]}
        tasks = [task for task in sql.refreshes(conn, db) if task["id"] not in skip]
        runtime["refreshes"] = tasks
        if any(t["state"] == "FAILED" for t in tasks) or not any(t["state"] == "SUCCESS" for t in tasks):
            raise RuntimeError("Missing or failed scheduled refresh")
    runtime["storage"] = sql.storage(conn, db)


def _live(state, cfg, conn, folder, seed, live, slots, recorder, runtime, seed_proof):
    mixed(state, cfg, conn, folder, seed["event_count"], live, slots, recorder, runtime)
    db, t = state["db"], cfg["timing"]
    proof = truth.verify(conn, db, cfg, seed, live, seed=seed_proof)
    expected = truth.expected(cfg, seed, live, [s["params"] for s in slots])
    _plans(conn, db, cfg, folder, "drained", slots)
    replay = time.monotonic() + 1
    recorder.mark("settled", replay)
    reads(state, cfg, folder, slots, replay, expected)
    _wait(replay + t["replay_s"])
    recorder.mark("end", replay + t["replay_s"])
    runtime["storage_after_replay"] = sql.storage(conn, db)
    return proof


def run(state, cfg, folder, seed, live, slots, runtime, restored=None):
    (folder / "definitions").mkdir()
    (folder / "profiles").mkdir()
    runtime.update(container=state["inventory"], dashboard=state["dashboard"], version=state["version"])
    recorder = recording.Recorder(state, folder, cfg).start()
    tick = time.process_time()
    child = resource.getrusage(resource.RUSAGE_CHILDREN).ru_utime
    try:
        with stack.connect(state, timeout=950) as conn:
            initial = _seed(state, cfg, conn, folder, seed, slots, recorder, runtime, restored)
            proof = _live(state, cfg, conn, folder, seed, live, slots, recorder, runtime, initial)
    finally:
        recorder.stop()
        runtime["client_cpu_s"] = time.process_time() - tick
        runtime["child_user_cpu_s"] = resource.getrusage(resource.RUSAGE_CHILDREN).ru_utime - child
        try:
            runtime["grafana"] = recording.export(state, folder, cfg)
        except (OSError, KeyError, ValueError) as error:
            runtime["grafana"] = {"error": str(error)}
    if stack.inspect(state) != state["inventory"]:
        raise RuntimeError("Container identity or limits changed")
    return proof
