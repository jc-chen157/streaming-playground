"""Keep client timings, visibility probes and server observations on separate connections."""
import gzip
import json
import random
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from urllib.request import urlopen

from benchmarks.starrocks import stack
from benchmarks.starrocks.clients.python import runner
from benchmarks.starrocks.database import connect, query
from benchmarks.starrocks.layouts import loader
from benchmarks.starrocks.layouts.project import table_name
from benchmarks.starrocks.workloads.resolve import QUERIES


def emit(state, metrics):
    if state.get("telemetry"):
        from benchmarks.starrocks.telemetry import emit as push
        push(state, metrics)


def parameters(config, rng=None):
    source = config["input"]
    spec = QUERIES[config["workload"]["id"]]
    start = int(datetime.fromisoformat(source["epoch_utc"]).timestamp()) * 1000
    hours = spec.get("hours", 0)
    if rng and hours:
        ranges = max(1, source["history_days"] * 24 // hours)
        start += rng.randrange(ranges) * hours * 3600000
    def draw(field):
        return rng.randint(1, source[field]) if rng else 1
    return dict(company_id=draw("companies"), organization_id=draw("organizations_per_company"),
                user_id=draw("users_per_organization"),
                meter_id=rng.choice(source["meters"]) if rng else source["meters"][0],
                start_ms=start, end_ms=start + hours * 3600000)


def server_time(profile):
    """Parse the summary total only. Unknown formats remain missing in reports."""
    match = re.search(r"(?m)^ +- Total: (.+)$", profile)
    if not match or not re.fullmatch(r"(?:[0-9]+(?:[.][0-9]+)?(?:ns|us|ms|s))+", match[1]):
        return None
    scale = {"ns": 1, "us": 1000, "ms": 1000000, "s": 1000000000}
    return round(sum(float(n) * scale[unit] for n, unit in
                     re.findall(r"([0-9.]+)(ns|us|ms|s)", match[1])))


def remote_read(profile):
    """Require measured remote bytes, even for a fresh table on a new cluster."""
    return any(float(n) > 0 for n in re.findall(
        r"CompressedBytesReadRemote:\s+([0-9.]+)", profile or ""))


def read_clients(state, config, name, directory, start):
    timing, workload = config["timing"], config["workload"]
    measure = start + timing["warmup_s"]
    end = measure + timing["measure_s"]
    lock = threading.Lock()
    remote_seen = threading.Event()
    policy = workload["cache"]

    def client(index):
        rng = random.Random(config["input"]["seed"] + index)
        i = 0
        previous_phase = None
        with connect(state) as conn:
            while (now := time.monotonic()) < end:
                phase = "warmup" if now < measure else "measure"
                # Repeat a known populated key alongside the seeded population.
                params = parameters(config, rng if i % 4 else None)
                access = "warm"
                if policy == "mixed":
                    access = "recent" if i % 2 == 0 else "history"
                    params = parameters(config)
                    width = params["end_ms"] - params["start_ms"]
                    ranges = config["input"]["history_days"] * 86400000 // width
                    offset = ranges - 1 if access == "recent" else rng.randrange(ranges - 1)
                    params["start_ms"] += width * offset
                    params["end_ms"] += width * offset
                elif policy == "cold":
                    access = "first"
                capture = index == 0 and (i % 100 == 0 or phase != previous_phase
                                           or policy == "mixed" and i % 100 == 1)
                previous_phase = phase
                sample, _ = runner.run(conn, name, config["layout"], workload["id"],
                                       workload["projection"], params, profile=capture)
                profile = sample.pop("profile", None)
                if profile:
                    sample["profile_file"] = f"profiles/query-{index}-{i}.txt"
                    (directory / sample["profile_file"]).write_text(profile)
                    sample["server_ns"] = server_time(profile)
                    sample["read_remote"] = remote_read(profile)
                    if sample["read_remote"] and phase == "measure" and access in ("first", "history"):
                        remote_seen.set()
                sample.update(client=index, phase=phase, sequence=i, access=access)
                with lock:
                    output.write(json.dumps(sample) + "\n")
                if sample["error"]:
                    raise RuntimeError(sample["error"])
                if index == 0 and i % 100 == 0:
                    emit(state, {"query_ms": sample["elapsed_ns"] / 1e6})
                if policy == "cold":
                    return
                i += 1

    with (directory / "queries.jsonl").open("x") as output:
        with ThreadPoolExecutor(max_workers=workload["clients"]) as pool:
            list(pool.map(client, range(workload["clients"])))
    if policy != "warm" and not remote_seen.is_set():
        raise RuntimeError("no measured remote bytes on the historical read, cannot label cache condition")


def scrape(state, directory, now):
    urls = state.get("metric_urls") or {
        role: f"http://127.0.0.1:{state['ports'][role]}/metrics" for role in ("fe", "be")}
    scores = []
    unavailable = []
    for role in ("fe", "be"):
        try:
            with urlopen(urls[role], timeout=4) as response:
                raw = response.read()
            with gzip.open(directory / "profiles" / f"{role}-{now}.prom.gz", "wb") as out:
                out.write(raw)
            for line in raw.splitlines():
                if line.startswith((b"starrocks_fe_max_tablet_compaction_score",
                                    b"starrocks_fe_lake_compaction_score_at_trigger")):
                    scores.append(float(line.split()[-1]))
        except (OSError, ValueError, KeyError):
            unavailable.append(role)
    return {"unavailable": unavailable, "compaction_score": max(scores, default=None)}


def lag(ends, progress):
    # Routine Load reports the last consumed offset, Kafka an exclusive end.
    return sum(max(0, end - progress.get(p, -1) - 1) for p, end in ends.items())


def observe(state, name, config, directory, stop, clock):
    from kafka import KafkaConsumer, TopicPartition
    topic = stack.DELTA if config["path"] == "flink" else state.get("topic", stack.RAW)
    parts = [TopicPartition(topic, p) for p in range(state["partitions"])]
    group = None
    if config["path"] == "flink":
        from benchmarks.starrocks.flink import _rest
        group = _rest(state, "/jobs/" + state["job_id"])["name"]
        raw = [TopicPartition(stack.RAW, p.partition) for p in parts]
    with connect(state) as conn, (directory / "samples.jsonl").open("x", buffering=1) as log:
        consumer = KafkaConsumer(bootstrap_servers=stack.broker(state), group_id=group, enable_auto_commit=False,
                                 api_version_auto_timeout_ms=10000)
        try:
            while True:
                now = time.time_ns()
                snap = loader.status(conn, name, config["layout"])
                ends = {p.partition: v for p, v in consumer.end_offsets(parts).items()}
                row = dict(snap, time_ns=now, phase=clock(now), ends=ends,
                           lag_offsets=lag(ends, snap["progress"]), topic=topic)
                if group:
                    high = consumer.end_offsets(raw)
                    committed = {p.partition: consumer.committed(p) or 0 for p in raw}
                    row["flink_input"] = {
                        "ends": {p.partition: high[p] for p in raw}, "committed": committed,
                        "lag_offsets": sum(high[p] - committed[p.partition] for p in raw),
                    }
                    row["completed_checkpoints"] = _rest(
                        state, "/jobs/" + state["job_id"] + "/checkpoints")["counts"]["completed"]
                row.update(scrape(state, directory, now))
                log.write(json.dumps(row) + "\n")
                loader.check(snap)
                emit(state, {"lag_offsets": row["lag_offsets"]})
                if stop.wait(config["timing"]["sample_s"]):
                    return
        finally:
            consumer.close()


def visible_probes(state, name, config, directory, stop, clock):
    """Measure first observed SQL visibility on this host, including the 250 ms poll interval."""
    layout = config["layout"]
    meter = "meterId" if layout == "raw" else "meter_id"
    path = directory / "producer/probes.jsonl"
    position = 0
    waiting = {}
    with connect(state) as conn, (directory / "probes.jsonl").open("x", buffering=1) as log:
        while True:
            finished = stop.is_set()
            if path.exists():
                with path.open() as stream:
                    stream.seek(position)
                    while (line := stream.readline()).endswith("\n"):
                        probe = json.loads(line)
                        waiting[probe["meter"]] = probe["sent_ms"]
                        position = stream.tell()
            if waiting:
                markers = ", ".join(["%s"] * len(waiting))
                statement = f"SELECT DISTINCT {meter} FROM {table_name(name, layout)} WHERE {meter} IN ({markers})"
                rows = query(conn, statement, tuple(waiting))
                now = time.time_ns()
                for (key,) in rows:
                    sent = waiting.pop(key)
                    delay = now / 1e6 - sent
                    log.write(json.dumps(dict(phase=clock(sent * 1000000), time_ns=now, meter=key,
                                              probe_ms=delay, poll_ms=250)) + "\n")
                    emit(state, {"probe_ms": delay})
            if finished:
                if waiting:
                    log.write(json.dumps({"probe_timeout": True, "count": len(waiting)}) + "\n")
                return
            stop.wait(.25)
