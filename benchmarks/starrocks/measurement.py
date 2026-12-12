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


def read_clients(state, config, name, directory, start):
    timing, workload = config["timing"], config["workload"]
    measure = start + timing["warmup_s"]
    end = measure + timing["measure_s"]
    lock = threading.Lock()

    def client(index):
        rng = random.Random(config["input"]["seed"] + index)
        i = 0
        with connect(state) as conn:
            while (now := time.monotonic()) < end:
                phase = "warmup" if now < measure else "measure"
                # Repeat a known populated key alongside the seeded population.
                params = parameters(config, rng if i % 4 else None)
                sample, _ = runner.run(conn, name, config["layout"], workload["id"],
                                       workload["projection"], params)
                sample.update(client=index, phase=phase, sequence=i)
                with lock:
                    output.write(json.dumps(sample) + "\n")
                if sample["error"]:
                    raise RuntimeError(sample["error"])
                if index == 0 and i % 100 == 0:
                    emit(state, {"query_ms": sample["elapsed_ns"] / 1e6})
                i += 1

    with (directory / "queries.jsonl").open("x") as output:
        with ThreadPoolExecutor(max_workers=workload["clients"]) as pool:
            list(pool.map(client, range(workload["clients"])))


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
    with connect(state) as conn, (directory / "samples.jsonl").open("x", buffering=1) as log:
        consumer = KafkaConsumer(bootstrap_servers=stack.broker(state), enable_auto_commit=False,
                                 api_version_auto_timeout_ms=10000)
        try:
            while True:
                now = time.time_ns()
                snap = loader.status(conn, name, config["layout"])
                ends = {p.partition: v for p, v in consumer.end_offsets(parts).items()}
                row = dict(snap, time_ns=now, phase=clock(now), ends=ends,
                           lag_offsets=lag(ends, snap["progress"]), topic=topic)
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
