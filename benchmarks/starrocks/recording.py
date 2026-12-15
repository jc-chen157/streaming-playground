"""Independent evidence for the daily study. No live Grafana dependency."""
from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import math
import re
import subprocess
import time
from urllib.request import urlopen

from benchmarks.starrocks import daily_sql, flink, measurement, stack
from benchmarks.starrocks.database import connect
from benchmarks.starrocks.layouts import loader
from benchmarks.starrocks.runner.evidence import read, write

SERVICES = ("starrocks", "jobmanager", "taskmanager", "kafka")
ENDPOINTS = {"fe": "starrocks_fe_", "be": "starrocks_be_", "jm": "flink_jobmanager_",
             "tm": "flink_taskmanager_", "jmx": "kafka_"}
CGROUP = """cd /sys/fs/cgroup && for f in cpu.stat memory.current memory.events io.stat; do
echo ==$f
cat "$f" || exit 1
done"""


def check_capacity(limits):
    cpu, memory = subprocess.check_output(
        ["docker", "info", "--format", "{{.NCPU}} {{.MemTotal}}"], timeout=15, text=True).split()
    if int(cpu) < limits["cpus"] or int(memory) < limits["memory_gib"] * 2**30:
        raise RuntimeError("StarRocks limits exceed Docker capacity. Adjust cpus or memory_gib.")


def inventory(state):
    """Keep only reproducibility metadata. Container environments may include secrets."""
    ids = stack.compose(state, "--profile", "*", "ps", "-q", *SERVICES, capture=True).split()
    containers = json.loads(subprocess.check_output(["docker", "inspect", *ids], timeout=12))
    info = {}
    for c in containers:
        role = c["Config"]["Labels"]["com.docker.compose.service"]
        host = c["HostConfig"]
        if c["RestartCount"] or c["State"]["OOMKilled"] or not c["State"]["Running"]:
            raise RuntimeError(f"Unhealthy or restarted {role}")
        info[role] = dict(id=c["Id"], image=c["Image"], cpus=host["NanoCpus"]/1e9, memory=host["Memory"])
    if set(info) != set(SERVICES):
        raise RuntimeError(f"Missing services: {set(SERVICES)-set(info)}")
    limits = state["daily"]
    if (info["starrocks"]["cpus"] != limits["cpus"] or
            info["starrocks"]["memory"] != limits["memory_gib"] * 2**30):
        raise RuntimeError("StarRocks resource limits do not match the study")
    state["containers"] = info
    return info


def cgroup(text):
    blocks = {}
    for block in text.split("==")[1:]:
        key, *lines = block.splitlines()
        blocks[key] = lines
    cpu = dict(line.split() for line in blocks["cpu.stat"])
    memory = dict(line.split() for line in blocks["memory.events"])
    if int(memory["oom"]) or int(memory["oom_kill"]):
        raise RuntimeError("Container encountered an out-of-memory event")
    values = {"cpu_time": (int(cpu["usage_usec"])/1e6, "s", "counter"),
              "throttled_time": (int(cpu.get("throttled_usec", 0))/1e6, "s", "counter"),
              "memory": (int(blocks["memory.current"][0]), "bytes", "gauge")}
    for field, name in (("rbytes", "read_bytes"), ("wbytes", "write_bytes")):
        amounts = re.findall(field + r"=(\d+)", " ".join(blocks["io.stat"]))
        if amounts:
            values[name] = (sum(map(int, amounts)), "bytes", "counter")
    return values


def fetch(state, source):
    if source in SERVICES:
        text = subprocess.check_output(["docker", "exec", state["containers"][source]["id"],
                                        "sh", "-ec", CGROUP], text=True, timeout=6)
        return text, cgroup(text)
    url = f"http://127.0.0.1:{state['ports'][source]}/metrics"
    with urlopen(url, timeout=4) as response:
        text = response.read().decode()
    if not re.search("^" + ENDPOINTS[source], text, re.M):
        raise ValueError(f"Missing {source} exporter metrics")
    values = {"scrape": (1, "success", "gauge")}
    scores = re.findall(r"^starrocks_fe_(?:tablet_max|max_tablet)_compaction_score(?:[{].*[}])? ([\d.]+)", text, re.M)
    if scores:
        values["compaction_score"] = (max(map(float, scores)), "score", "gauge")
    if source == "jmx":
        for name, topic in (("raw", stack.RAW), ("hourly", stack.DELTA), ("daily", stack.DAILY)):
            for direction in ("in", "out"):
                match = re.search(r'^kafka_topic_bytes' + direction + r'persec_total[{]topic="' +
                                  re.escape(topic) + r'"[}] ([\d.E+]+)', text, re.M)
                if match:
                    values[f"{name}_bytes_{direction}"] = float(match[1]), "bytes", "counter"
    if source == "tm":
        for branch in ("hourly", "daily"):
            points = re.findall(r'^flink_taskmanager_job_task_backPressuredTimeMsPerSecond[{].*task_name="usage_' +
                                branch + r'_deltas.*[}] ([\d.E+]+)', text, re.M)
            if points:
                values[f"{branch}_backpressure"] = max(map(float, points)), "ms/s", "gauge"
    return text, values


def preflight(state):
    for source in (*SERVICES, *ENDPOINTS):
        stack.eventually(lambda: fetch(state, source), 40)


def required(config):
    pairs = [(role, metric) for role in SERVICES for metric in ("cpu_time", "memory")]
    pairs += [(role, "scrape") for role in ENDPOINTS]
    pairs += [("pipeline", key) for key in ("lag_offsets", "flink_lag_offsets", "completed_checkpoints")]
    if config["daily_strategy"] == "flink_daily":
        pairs.append(("pipeline", "daily_lag_offsets"))
    return pairs


def coverage(config, series):
    timing = config["timing"]
    interval = timing["sample_s"] * 1000
    rows, errors = [], []
    by_key = {}
    for point in series:
        key = point["phase"], point["source"], point["metric"]
        by_key.setdefault(key, []).append((point["elapsed_ms"], point["value"]))
    for phase in ("ingest", "measure", "settled"):
        duration = timing["ingest_s" if phase == "ingest" else "measure_s"] * 1000
        expected = math.ceil(duration/interval) + 1
        for source, metric in required(config):
            points = sorted(by_key.get((phase, source, metric), []))
            fraction = len(points)/expected
            maximum = max((b[0]-a[0] for a, b in zip(points, points[1:])), default=duration)
            counters = metric in ("cpu_time", "completed_checkpoints")
            reset = counters and any(b[1] < a[1] for a, b in zip(points, points[1:]))
            ok = (fraction >= .95 and maximum <= 2*interval and not reset and
                  points[-1][0]-points[0][0] >= duration - min(interval/2, 1000))
            if not ok:
                errors.append(f"{phase} {source}.{metric}: {len(points)}/{expected} samples"
                              + (" (counter reset)" if reset else ""))
            rows.append(dict(phase=phase, source=source, metric=metric, observed=len(points),
                             expected=expected, fraction=fraction, max_gap_s=maximum/1000, ok=ok))
    return dict(ok=not errors, series=rows, errors=errors)


def _lines(path):
    with path.open() as stream:
        for line in stream:
            yield json.loads(line)


def validate(folder, cfg):
    with gzip.open(folder / "metrics/series.jsonl.gz", "rt") as stream:
        result = coverage(cfg, map(json.loads, stream))
    if result != read(folder / "metrics/coverage.json") or not result["ok"]:
        raise ValueError(f"Metric coverage failed: {result['errors'][:5]}")
    trace = list(_lines(folder.parents[3] / "inputs/trace.jsonl"))
    seen, scans = set(), set()
    for row in _lines(folder / "queries.jsonl"):
        phase = row["phase"]
        if phase not in ("measure", "settled"):
            continue
        seq = row["sequence"]
        if (not 0 <= seq < len(trace) or (phase, seq) in seen or row.get("missed")
                or row["params"] != trace[seq]["params"] or row.get("error") or row.get("timeout")):
            raise ValueError(f"Failed, missed or mismatched query slot {phase}/{seq}")
        if row.get("scan"):
            if row["scan"] != daily_sql.INDEX[cfg["daily_strategy"]]:
                raise ValueError("Mismatched sampled physical scan")
            scans.add(phase)
        seen.add((phase, seq))
    if scans != {"measure", "settled"}:
        raise ValueError("Missing runtime scan evidence for mixed or settled reads")
    if len(seen) != 2 * cfg["timing"]["measure_s"] * cfg["workload"]["qps"]:
        raise ValueError("Incomplete mixed or settled query trace")
    expected = {f"probe_{i-1}" for i in range(cfg["input"]["probe_every"], cfg["events"]+1,
                                               cfg["input"]["probe_every"])}
    for probe in _lines(folder / "probes.jsonl"):
        if (probe["meter"] not in expected or probe["probe_ms"] < 0 or probe["hourly_probe_ms"] < 0):
            raise ValueError("Invalid or duplicate probe")
        expected.remove(probe["meter"])
    if expected:
        raise ValueError(f"Missing {len(expected)} paired visibility probes")


def pipeline(state, conn, db, consumer, group):
    from kafka import TopicPartition

    def bounds(topic):
        partitions = [TopicPartition(topic, i) for i in range(state["partitions"])]
        return consumer.end_offsets(partitions)

    def status(layout, topic):
        snap = loader.status(conn, db, layout)
        loader.check(snap)
        ends = {p.partition: v for p, v in bounds(topic).items()}
        return dict(snap, ends=ends, lag_offsets=measurement.lag(ends, snap["progress"]), topic=topic)

    sample = status(daily_sql.HOURLY, stack.DELTA)
    if state["daily"]["topic"]:
        sample["daily_load"] = status(daily_sql.DAILY, stack.DAILY)
    ends = bounds(stack.RAW)
    committed = {p.partition: consumer.committed(p) or 0 for p in ends}
    sample["flink_input"] = dict(group=group, committed=committed,
                                 ends={p.partition: v for p, v in ends.items()},
                                 lag_offsets=sum(max(0, v-committed[p.partition]) for p, v in ends.items()))
    ck = flink._rest(state, f"/jobs/{state['job_id']}/checkpoints")
    if (ck["counts"].get("restored", 0) or
            ck["counts"].get("failed", 0) > state["startup_checkpoint_failures"]):
        raise RuntimeError(f"Checkpoint failure or restart during trial: {ck['counts']}")
    sample["completed_checkpoints"] = ck["counts"]["completed"]
    sample["checkpoint"] = ck["latest"].get("completed")
    return sample, ck["history"]


def observe(state, db, config, folder, clock, stop):
    """Only this worker touches metric files. Scrape concurrently, with one batch in flight."""
    from kafka import KafkaConsumer
    group = flink._rest(state, "/jobs/" + state["job_id"])["name"]
    root = folder / "metrics"
    (root / "raw").mkdir(parents=True)
    write(folder / "definitions/metrics.json", dict(version=1, required=required(config),
          period_s=config["timing"]["sample_s"], coverage=.95, max_missed_intervals=1))
    consumer = KafkaConsumer(bootstrap_servers=stack.broker(state), group_id=group,
                             enable_auto_commit=False, api_version_auto_timeout_ms=10000)
    series = []
    try:
        with connect(state) as conn, ThreadPoolExecutor(max_workers=10) as pool, \
                gzip.open(root / "series.jsonl.gz", "xt") as output, \
                (folder / "samples.jsonl").open("x") as samples, (root / "events.jsonl").open("x") as events:
            checkpoints = set()
            previous = None
            for phase, tick in clock.ticks(stop):
                now = time.time_ns()
                elapsed = round((time.monotonic()-clock.start)*1000)
                futures = {key: pool.submit(fetch, state, key) for key in (*SERVICES, *ENDPOINTS)}
                sample, history = pipeline(state, conn, db, consumer, group)
                for item in history:
                    key = item["id"], item["status"]
                    if key not in checkpoints:
                        print(json.dumps(dict(time_ns=now, checkpoint=item)), file=events)
                        checkpoints.add(key)
                sample.update(phase=phase, time_ns=now, elapsed_ms=elapsed, scheduled_ms=round(tick*1000))
                values = {"pipeline": {key: (sample[key], unit, kind) for key, unit, kind in (
                    ("lag_offsets", "offsets", "gauge"), ("loaded_rows", "rows", "counter"),
                    ("received_bytes", "bytes", "counter"), ("completed_checkpoints", "count", "counter"))}}
                pipe = values["pipeline"]
                pipe["flink_lag_offsets"] = sample["flink_input"]["lag_offsets"], "offsets", "gauge"
                if sample["checkpoint"]:
                    pipe["checkpoint_duration_ms"] = sample["checkpoint"]["end_to_end_duration"], "ms", "gauge"
                if "daily_load" in sample:
                    pipe["daily_lag_offsets"] = sample["daily_load"]["lag_offsets"], "offsets", "gauge"
                for source, future in futures.items():
                    try:
                        text, values[source] = future.result()
                    except (OSError, ValueError, subprocess.SubprocessError) as error:
                        print(json.dumps(dict(time_ns=now, source=source, error=str(error))), file=events)
                        continue
                    with gzip.open(root / "raw" / f"{source}-{now}.gz", "wt", compresslevel=2) as raw:
                        raw.write(text)
                if "compaction_score" in values.get("fe", {}):
                    pipe["compaction_score"] = values["fe"]["compaction_score"]
                    sample["compaction_score"] = pipe["compaction_score"][0]
                print(json.dumps(sample), file=samples, flush=True)
                # A boundary is the last counter observation of one phase and the first of the next.
                phases = [phase]
                if previous != phase and previous in ("ingest", "measure", "settled"):
                    phases.append(previous)
                for name in phases:
                    for source, metrics in values.items():
                        for metric, (value, unit, kind) in metrics.items():
                            point = dict(phase=name, elapsed_ms=elapsed, time_ns=now, source=source,
                                         metric=metric, value=value, unit=unit, kind=kind, labels={})
                            series.append(point)
                            print(json.dumps(point), file=output)
                previous = phase
                measurement.emit(state, {"lag_offsets": sample["lag_offsets"]})
    finally:
        consumer.close()
        write(root / "coverage.json", coverage(config, series))
