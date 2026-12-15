"""One isolated user-day trial. Resolve once, drive every strategy through the same phases."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
from pathlib import Path
import re
import sys
import threading
import time

from benchmarks.starrocks import daily_sql as sql, flink, measurement, producer, recording, stack
from benchmarks.starrocks.clients.python import runner
from benchmarks.starrocks.database import connect, database, query
from benchmarks.starrocks.experiments.user_daily_strategy import FlinkPlan
from benchmarks.starrocks.layouts import loader
from benchmarks.starrocks.runner.evidence import sha, write
from benchmarks.starrocks.runtime import _live_start, _send


class Timeline:
    """Use one monotonic epoch, with a UTC mapping for the producer and offline charts."""
    def __init__(self, folder, timing, origin_ns):
        self.folder = folder
        self.origin_ns = origin_ns
        self.start = time.monotonic() - (time.time_ns() - origin_ns) / 1e9
        self.period = timing["sample_s"]
        self.duration = timing["measure_s"]
        self.ingest = timing["warmup_s"]
        self.mixed = self.ingest + timing["ingest_s"]
        self.drain = self.mixed + self.duration
        self.phases = []
        self.wake = threading.Event()
        for name, offset in (("warmup", 0), ("ingest", self.ingest), ("measure", self.mixed), ("drain", self.drain)):
            self.mark(name, offset)

    def mark(self, phase, offset):
        self.phases.append((phase, offset))
        with (self.folder / "phases.jsonl").open("a") as log:
            print(json.dumps(dict(phase=phase, elapsed_s=offset,
                                  time_ns=self.origin_ns+round(offset*1e9))), file=log)
        self.wake.set()

    def phase_at(self, offset):
        return next((name for name, start in reversed(self.phases) if start <= offset), "warmup")

    def ticks(self, stop):
        tick = 0
        last = -1
        while not stop.is_set():
            self.wake.clear()
            tick = min([tick] + [offset for _, offset in self.phases if offset > last])
            if self.wake.wait(max(0, self.start + tick - time.monotonic())):
                continue
            if stop.is_set():
                return
            phase = self.phase_at(tick)
            yield phase, tick
            if phase == "end":
                return
            last, tick = tick, tick + self.period


def _probes(state, db, cfg, folder, clock, stop):
    path = folder / "producer/probes.jsonl"
    waiting, position = {}, 0
    with connect(state) as conn, (folder / "probes.jsonl").open("x") as output:
        while True:
            final = stop.is_set()
            if path.exists():
                with path.open() as source:
                    source.seek(position)
                    while (line := source.readline()).endswith("\n"):
                        probe = json.loads(line)
                        waiting[probe["meter"]] = dict(sent_ms=probe["sent_ms"])
                        position = source.tell()
            for grain in ("hourly", "daily"):
                markers = tuple(m for m, values in waiting.items() if grain not in values)
                if not markers:
                    continue
                rows = query(conn, sql.probe_sql(db, cfg, grain, len(markers)), markers)
                observed = time.time_ns()/1e6
                for meter, count in rows:
                    if count != 1 or grain in waiting[meter]:
                        raise ValueError(f"Duplicate probe {meter} on {grain} path")
                    waiting[meter][grain] = observed - waiting[meter]["sent_ms"]
            for meter, values in list(waiting.items()):
                if "hourly" in values and "daily" in values:
                    phase = clock.phase_at((values["sent_ms"]*1_000_000-clock.origin_ns)/1e9)
                    print(json.dumps(dict(meter=meter, time_ns=time.time_ns(), phase=phase,
                                          sent_ms=values["sent_ms"], hourly_probe_ms=values["hourly"],
                                          probe_ms=values["daily"], poll_ms=250)), file=output, flush=True)
                    del waiting[meter]
            if final:
                if waiting:
                    raise TimeoutError(f"{len(waiting)} probes missing after drain")
                return
            stop.wait(.25)


def _plans(conn, db, cfg, folder, phase):
    for meter in cfg["input"]["meters"]:
        params = measurement.parameters(cfg) | {"meter_id": meter}
        plan = sql.check_plan(conn, db, cfg, params)
        (folder / "profiles" / f"{phase}-{meter}.txt").write_text(plan)
        query(conn, sql.statement(db, cfg, meter), params)


def _profile(text):
    result = {"server_ns": measurement.server_time(text)}
    for field, metric in (("scan_rows", "RawRowsRead"), ("scan_bytes", "BytesRead"),
                          ("cpu_ns", "QueryCumulativeCpuTime")):
        match = re.search(r"\b" + metric + r":\s+([\d.]+)\s*(ns|us|ms|s|KB|MB|GB|B|K|M)?\b", text)
        if match:
            scale = {"ns": 1, "us": 1000, "ms": 1e6, "s": 1e9, "KB": 1024, "MB": 1024**2,
                     "GB": 1024**3, "K": 1000, "M": 1e6}
            result[field] = round(float(match[1])*scale.get(match[2], 1))
    return result


def _reads(state, db, cfg, folder, clock, offset, trace, expected=None):
    work = cfg["workload"]
    phase = "measure" if expected is None else "settled"
    clients = work["clients"]
    statements = {m: sql.statement(db, cfg, m) for m in cfg["input"]["meters"]}
    first = {}
    for slot in trace:
        first.setdefault(slot["params"]["meter_id"], slot["sequence"])
    lock = threading.Lock()

    def client(index):
        with connect(state) as conn:
            for slot in trace[index::clients]:
                seq, params = slot["sequence"], slot["params"]
                scheduled = offset + slot["offset_ns"]/1e9
                time.sleep(max(0, clock.start + scheduled - time.monotonic()))
                delay = max(0, time.monotonic()-clock.start-scheduled)
                missed = delay >= clients/work["qps"]
                sample = dict(phase=phase, client=index, sequence=seq, params=params, missed=missed,
                              scheduled_ns=clock.origin_ns + round(scheduled*1e9), queue_ns=round(delay*1e9))
                if not missed:
                    capture = seq % 100 == 0 or seq == first[params["meter_id"]]
                    data, rows = runner.run(conn, db, sql.HOURLY, work["id"], work["projection"], params,
                                            profile=capture, statement=statements[params["meter_id"]])
                    profile = data.pop("profile", None)
                    sample.update(data)
                    if capture and rows and not profile and data.get("profile_id"):
                        # StarRocks can publish profiles after the client has fetched the last row.
                        profile = query(conn, "SELECT GET_QUERY_PROFILE(%s)", (data["profile_id"],))[0][0]
                    if profile:
                        sample["profile_file"] = f"profiles/{phase}-{seq}.txt"
                        (folder / sample["profile_file"]).write_text(profile)
                        sample.update(_profile(profile))
                        if rows:
                            sample["scan"] = sql.check_profile(profile, cfg)
                    if expected is not None and tuple(rows) != expected[seq]:
                        sample["error"] = f"Settled result mismatch for slot {seq}"
                with lock:
                    print(json.dumps(sample), file=output, flush=True)
                if sample.get("error"):
                    raise RuntimeError(sample["error"])

    with (folder / "queries.jsonl").open("a") as output, ThreadPoolExecutor(max_workers=clients) as pool:
        list(pool.map(client, range(clients)))
    time.sleep(max(0, clock.start + offset + clock.duration - time.monotonic()))


def _drain(state, conn, db, cfg, result):
    start = time.monotonic()
    deadline = start + cfg["timing"]["drain_timeout_s"]
    count = cfg["events"]
    result["checkpoint"] = flink.drain(state, state["job_id"], deadline-start)
    result["load"] = loader.wait(conn, db, sql.HOURLY, count, deadline-time.monotonic())
    if cfg["flink"]["daily_topic"]:
        result["daily_load"] = loader.wait(conn, db, sql.DAILY, count, deadline-time.monotonic())

    def complete():
        actual = sql.count(conn, db, cfg)
        if actual > count:
            raise RuntimeError(f"Duplicate daily increments: {actual} for {count} events")
        return actual == count

    stack.eventually(complete, deadline-time.monotonic())
    result["drain_s"] = time.monotonic()-start
    if cfg["daily_strategy"] == "async_mv":
        result["refreshes"] = sql.refreshes(conn, db)
        if (not any(row["state"] == "SUCCESS" for row in result["refreshes"]) or
                any(row["state"] == "FAILED" for row in result["refreshes"])):
            raise RuntimeError("Missing successful refresh or failed refresh in task history")
    result["storage"] = sql.storage(conn, db)


def _exercise(state, conn, db, cfg, folder, result, binary):
    trace_path = Path(cfg["inputs_dir"]) / "trace.jsonl"
    trace = list(recording._lines(trace_path))
    result["trace_digest"] = sha(trace_path)
    stopped, drained = threading.Event(), threading.Event()
    with ThreadPoolExecutor(max_workers=3) as pool:
        sending = pool.submit(_send, state, folder, cfg, binary)
        clock = Timeline(folder, cfg["timing"], _live_start(folder, sending))
        monitor = pool.submit(recording.observe, state, db, cfg, folder, clock, stopped)
        probes = pool.submit(_probes, state, db, cfg, folder, clock, drained)
        try:
            stack.eventually(lambda: sql.ready(conn, db, cfg), clock.ingest)
            _plans(conn, db, cfg, folder, "warmup")
            if time.monotonic() > clock.start + clock.ingest:
                raise TimeoutError("Warm-up too short for populated daily reads. Increase warmup_s.")
            time.sleep(max(0, clock.start+clock.mixed-time.monotonic()-.5))
            for future in (monitor, probes, sending):
                if future.done():
                    future.result()
            _reads(state, db, cfg, folder, clock, clock.mixed, trace)
            manifest = sending.result()
            result.update(producer=manifest, business_digest=manifest["business_sha256"])
            if manifest["elapsed_ns"]/1e9 > 1.05*clock.drain:
                raise RuntimeError("Producer missed offered rate by over 5 percent")
            _drain(state, conn, db, cfg, result)
            drained.set()
            probes.result()
            clock.mark("verify", time.monotonic()-clock.start)
            _plans(conn, db, cfg, folder, "drained")
            result["verification"] = sql.verify(conn, db, cfg, lambda: producer.events(folder))
            expected = sql.expected_queries(producer.events(folder), cfg, [slot["params"] for slot in trace])
            replay = time.monotonic() - clock.start + 1
            clock.mark("settled", replay)
            clock.mark("end", replay + clock.duration)
            clock.wake.set()
            _reads(state, db, cfg, folder, clock, replay, trace, expected)
            monitor.result(timeout=cfg["timing"]["sample_s"]+30)
            result["storage_after_replay"] = sql.storage(conn, db)
            if cfg["daily_strategy"] == "async_mv":
                result["refreshes_after_replay"] = sql.refreshes(conn, db)
        finally:
            drained.set()
            stopped.set()
            clock.wake.set()
    with (folder / "samples.jsonl").open("ab") as samples:
        samples.write((folder / "probes.jsonl").read_bytes())


def run(config, directory):
    binary = producer.generator()
    recording.check_capacity(config["resources"])
    state = stack.up(config["workspace"], "local-flink", config["input"]["partitions"], daily=config)
    info = recording.inventory(state)
    recording.preflight(state)
    jar = Path(config["inputs_dir"]) / "job.jar"
    result = dict(profile="local-flink", project=state["project"], containers=info,
                  jar_sha256=sha(jar), telemetry=state.get("telemetry"))
    if state.get("dashboard"):
        print(state["dashboard"], file=sys.stderr, flush=True)
    with ExitStack() as resources:
        conn, db = resources.enter_context(database(state))
        result["version"] = query(conn, "SELECT current_version()")[0][0]
        plan = FlinkPlan(**config["flink"])
        definitions = directory / "definitions"
        rendered = stack.compose(state, "--profile", "*", "config", "--format", "json", capture=True)
        write(definitions / "compose.json", json.loads(rendered))
        job = flink.submit(state, config["flush_s"], config["checkpoint_s"], plan=plan,
                           jar=jar, directory=definitions)
        resources.callback(flink.cancel, state, job)
        result["job_id"] = state["job_id"] = job
        subjects = stack.http(stack.registry(state) + "/subjects")
        write(definitions / "schemas.json", {
            subject: stack.http(f"{stack.registry(state)}/subjects/{subject}/versions/latest")
            for subject in subjects if subject.startswith("usage.")
        })
        for name, statement in sql.setup(conn, state, db, config).items():
            (definitions / f"{name}.sql").write_text(statement)
        for layout in ([sql.HOURLY, sql.DAILY] if plan.daily_topic else [sql.HOURLY]):
            resources.callback(loader.stop, conn, db, layout)
            stack.eventually(lambda: loader.status(conn, db, layout)["state"] == "RUNNING", 60)
        # The first barrier can be declined while operators are still initializing.
        # Establish the baseline before any live traffic, never during scored phases.
        def initialized():
            ck = flink._rest(state, f"/jobs/{job}/checkpoints")
            return ck if ck["counts"]["completed"] else None

        startup = stack.eventually(initialized, config["checkpoint_s"] + 60)
        write(definitions / "startup-checkpoints.json", startup)
        state["startup_checkpoint_failures"] = startup["counts"]["failed"]
        start = round(time.time()*1000)
        try:
            _exercise(state, conn, db, config, directory, result, binary)
            if recording.inventory(state) != info:
                raise RuntimeError("Changed containers or limits")
        finally:
            if state.get("dashboard"):
                result["dashboard"] = f"{state['dashboard']}&from={start}&to={round(time.time()*1000)}"
            write(directory / "profiles/environment.json", result)
    return result
