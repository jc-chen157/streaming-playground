"""Bridge one resolved trial to real infrastructure. Archival and retries live in runner/."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
from pathlib import Path
import shutil
import sys
import threading
import time

from benchmarks.starrocks import measurement, producer, stack
from benchmarks.starrocks.clients.python import runner
from benchmarks.starrocks.database import database, loading, query
from benchmarks.starrocks.layouts import loader
from benchmarks.starrocks.runner.evidence import read, write
from benchmarks.starrocks.verification import truth

cleanup = stack.cleanup


class Clock:
    """Map UTC samples to the same warm-up and measurement boundaries as client timers."""
    def __init__(self, timing):
        self.timing = timing
        self.start_ns = None

    def start(self, now_ns):
        self.start_ns = now_ns
        return time.monotonic() - (time.time_ns() - now_ns) / 1e9

    def __call__(self, now_ns):
        if self.start_ns is None or now_ns < self.start_ns:
            return "prepare"
        elapsed = (now_ns - self.start_ns) / 1e9 - self.timing["warmup_s"]
        if elapsed < 0:
            return "warmup"
        return "measure" if elapsed < self.timing["measure_s"] else "drain"


def _send(state, directory, config, binary):
    spec = dict(config["input"], count=config["events"], sample_s=config["timing"]["sample_s"])
    if spec["mode"] != "live":
        spec["rate_eps"] = 0
    archive = Path(config["inputs_dir"]) / "frozen"
    frozen = spec["mode"] == "frozen"
    source = archive / "records.jsonl" if frozen and archive.exists() else None
    manifest = producer.publish(state, directory, spec, binary=binary, restore=source)
    if frozen and source:
        expected = read(archive / "input-manifest.json")
        for key in ("schema_id", "wire_sha256", "business_sha256"):
            if expected[key] != manifest[key]:
                raise ValueError(f"frozen input mismatch: {key}")
    elif frozen:
        # Publish the sealed archive only after all sends have been acknowledged.
        temp = archive.with_name("capture-" + state["project"])
        temp.mkdir()
        for item in ["input-manifest.json", "records.jsonl", "writer.avsc"]:
            shutil.copyfile(directory / "producer" / item, temp / item)
        temp.rename(archive)
    measurement.emit(state, {"producer_eps": manifest["count"] * 1e9 / manifest["elapsed_ns"]})
    return manifest


def _live_start(directory, future):
    source = directory / "producer/events.jsonl"
    def first():
        if future.done():
            future.result()
        if source.exists():
            with source.open() as file:
                line = file.readline()
                if line.endswith("\n"):
                    return json.loads(line)["publishedAt"] * 1000000
    return stack.eventually(first, 90)


def _profile(conn, name, config, directory):
    workload = config["workload"]
    params = measurement.parameters(config)
    args = (conn, name, config["layout"], workload["id"], workload["projection"], params)
    plan = runner.explain(*args)
    (directory / "profiles/scan.txt").write_text(plan)
    if config["layout"].lower() not in plan.lower():
        raise ValueError("wrong physical scan")
    sample, rows = runner.run(*args, profile=True)
    write(directory / "profiles/drained.json", sample)
    if sample["error"]:
        raise RuntimeError(sample["error"])
    truth.verify_query(rows, producer.events(directory), *args[3:])


def _drain(state, conn, name, config, manifest, job, result):
    timeout = config["timing"]["drain_timeout_s"]
    start = time.monotonic()
    last = {p: v - 1 for p, v in producer.partitions(manifest, "end").items()}
    if job:
        from benchmarks.starrocks import flink
        result["checkpoint"] = flink.drain(state, job, timeout)
        last = None  # Kafka control records create holes on the delta topic.
    remaining = timeout - (time.monotonic() - start)
    if config["workload"]["cache"] == "warm":
        result["load"] = loader.wait(conn, name, config["layout"], manifest["count"], remaining,
                                     last_offsets=last)
    else:
        # Reading SUM(event_count) would warm the first measured range.
        def arrived():
            status = loader.status(conn, name, config["layout"])
            loader.check(status)
            if status["loaded_rows"] == manifest["count"] and all(
                status["progress"].get(p, -1) >= v for p, v in last.items()
            ):
                return status
        result["load"] = stack.eventually(arrived, remaining)
    result["drain_s"] = time.monotonic() - start
    if result["drain_s"] > timeout:
        raise TimeoutError("visibility deadline exceeded")


def _marker(directory, phase, stamp=None):
    with (directory / "phases.jsonl").open("a") as stream:
        print(json.dumps({"phase": phase, "time_ns": stamp or time.time_ns()}), file=stream)


def _read_start(clock, directory, stamp, phase):
    _marker(directory, "warmup", stamp)
    _marker(directory, phase, stamp + clock.timing["warmup_s"] * 10**9)
    return clock.start(stamp)


def _exercise(state, conn, name, config, directory, binary, job, result):
    clock = Clock(config["timing"])
    stop = threading.Event()
    live = config["input"]["mode"] == "live"
    with ThreadPoolExecutor(max_workers=3) as pool:
        monitor = pool.submit(measurement.observe, state, name, config, directory, stop, clock)
        probes = None
        try:
            if live:
                probes = pool.submit(measurement.visible_probes, state, name, config, directory, stop, clock)
            if not live:
                _marker(directory, "load")
            sending = pool.submit(_send, state, directory, config, binary)
            if live:
                start = _read_start(clock, directory, _live_start(directory, sending), "measure")
                measurement.read_clients(state, config, name, directory, start)
            manifest = sending.result()
            result["producer"] = manifest
            result["business_digest"] = manifest["business_sha256"]
            _marker(directory, "drain")
            _drain(state, conn, name, config, manifest, job, result)
            if not live:
                start = _read_start(clock, directory, time.time_ns(), "read")
                measurement.read_clients(state, config, name, directory, start)
        finally:
            stop.set()
        monitor.result()
        if probes:
            probes.result()
            with (directory / "samples.jsonl").open("ab") as output:
                with (directory / "probes.jsonl").open("rb") as source:
                    shutil.copyfileobj(source, output)
    if live and manifest["elapsed_ns"] / 1e9 > 1.05 * config["events"] / config["input"]["rate_eps"]:
        raise RuntimeError("producer missed offered rate by over 5 percent")
    _marker(directory, "verify")
    _profile(conn, name, config, directory)
    result["verification"] = truth.verify(conn, name, config["layout"], producer.events(directory))
    _marker(directory, "end")


def run_trial(config, directory):
    if "daily_strategy" in config:
        from benchmarks.starrocks.daily_runtime import run
        return run(config, directory)
    delta = config["path"] == "flink"
    profile = "local-flink" if delta else config["environment"]
    if delta and config["environment"] != "local":
        raise ValueError("Flink comparison requires isolated local Kafka")
    binary = producer.generator()
    state = stack.up(config["workspace"], profile, config["input"]["partitions"])
    result = {"profile": profile, "project": state["project"], "telemetry": state.get("telemetry")}
    if "hardware" in state:
        proof = read(stack.ROOT / ".qualifications" / (profile + ".json"))["evidence"]
        current = state["hardware"]
        for field in ("role", "workers", "volume", "cache_bytes", "version", "replicas"):
            if current[field] != proof[field]:
                raise ValueError(f"storage drift ({field}), requalify {profile}")
        result["hardware"] = current
    else:
        result["images"] = stack.compose(state, "images", "--format", "json", capture=True)
    with ExitStack() as resources:
        conn, name = resources.enter_context(database(state))
        result["version"] = query(conn, "SELECT current_version()")[0][0]
        job = None
        if delta:
            from benchmarks.starrocks import flink
            job = flink.submit(state, config["flush_s"], config["checkpoint_s"])
            resources.callback(flink.cancel, state, job)
            result["job_id"] = state["job_id"] = job
        starts = {p: 0 for p in range(state["partitions"])}
        sql = resources.enter_context(loading(state, conn, name, config["layout"], starts,
                                               delta=delta, batch_s=config["batch_s"]))
        for key, text in sql.items():
            (directory / "definitions" / (key + ".sql")).write_text(text)
        start_ms = int(time.time()) * 1000
        try:
            _exercise(state, conn, name, config, directory, binary, job, result)
        finally:
            if state.get("dashboard"):
                # Cover the last subsecond probe when Grafana aligns its query step.
                end_ms = (int(time.time()) + 1) * 1000
                result["dashboard"] = f"{state['dashboard']}&from={start_ms}&to={end_ms}"
                print(f"{config['layout']} ({config['path']}) → {result['dashboard']}", file=sys.stderr)
            write(directory / "profiles/environment.json", result)
    return result
