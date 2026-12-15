"""Trial-owned StarRocks observations. Dashboard snapshots are supplementary."""

from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import math
from pathlib import Path
from queue import Empty, Queue
import re
import subprocess
import threading
import time
from urllib.parse import urlencode
from urllib.request import urlopen


# No agent or Docker socket in the database. Read just the two server processes
# from their PID namespace. Linux stat fields 14+15 are CPU ticks, 24 is RSS.
_PROCESS = """
getconf CLK_TCK
getconf PAGESIZE
for f in /proc/[0-9]*/stat; do
    if read -r line 2>/dev/null < "$f"; then
        case "$line" in
            *" (java) "*|*" (starrocks_be) "*) echo "$line";;
        esac
    fi
done
"""
_SCORED = {"ingest": "ingest_s", "measure": "mixed_s", "settled": "replay_s"}
REQUIRED = {
    "fe": ("score",),
    "be": ("compaction_bytes", "disk_bytes", "open_loads"),
    "process": ("fe_cpu_s", "be_cpu_s", "fe_memory", "be_memory"),
}
COUNTERS = ("fe_cpu_s", "be_cpu_s", "compaction_bytes", "flush_bytes", "scan_bytes", "scan_rows")


def _process(text):
    ticks, page_size, *stats = text.splitlines()
    values = {}
    for row in stats:
        fields = row.split()
        role = {"(java)": "fe", "(starrocks_be)": "be"}[fields[1]]
        if role + "_pid" in values:
            raise ValueError(f"More than one {role} process")
        values[role + "_pid"] = int(fields[0])
        values[role + "_cpu_s"] = (int(fields[13]) + int(fields[14])) / int(ticks)
        values[role + "_memory"] = int(fields[23]) * int(page_size)
    return values


def _prometheus(source, text):
    names = (
        {"max_tablet_compaction_score": "score"}
        if source == "fe"
        else {
            "compaction_bytes_total": "compaction_bytes",
            "disks_data_used_capacity": "disk_bytes",
            "stream_load_pipe_count": "open_loads",
            "memtable_flush_disk_bytes_total": "flush_bytes",
            "query_scan_bytes": "scan_bytes",
            "query_scan_rows": "scan_rows",
        }
    )
    values = {}
    for name, value in re.findall(
        r"^starrocks_" + source + r"_(\w+)(?:\{[^\n]*\})?\s+([\d.eE+-]+)", text, re.M
    ):
        if name in names:
            key = names[name]
            values[key] = values.get(key, 0) + float(value)
    return values


def _fetch(state, source):
    if source == "process":
        text = subprocess.check_output(
            ["docker", "exec", state["container"], "sh", "-ec", _PROCESS], text=True, timeout=5
        )
        values = _process(text)
    else:
        with urlopen(f"http://127.0.0.1:{state['ports'][source]}/metrics", timeout=4) as response:
            text = response.read().decode()
        values = _prometheus(source, text)
    missing = set(REQUIRED[source]) - values.keys()
    if missing:
        raise ValueError(f"{source} missing {sorted(missing)}")
    return text, values


def stabilize(state, timeout_s=900, idle=None, folder=None):
    """Require consecutive idle samples, stable compaction bytes and a non-rising score."""
    tiny = state.get("fixture")
    period, required = (2, 2) if tiny else (5, 6)
    deadline = time.monotonic() + timeout_s
    previous, streak = None, 0
    while time.monotonic() < deadline:
        _, fe = _fetch(state, "fe")
        _, be = _fetch(state, "be")
        ready = be["open_loads"] == 0 and (idle is None or idle())
        stable = (
            previous
            and fe["score"] <= previous["score"]
            and be["compaction_bytes"] == previous["compaction_bytes"]
        )
        streak = (streak + 1 if stable else 1) if ready else 0
        previous = dict(time_ns=time.time_ns(), idle=ready, consecutive=streak, **fe, **be)
        if folder:
            with (folder / "stabilization.jsonl").open("a") as log:
                print(json.dumps(previous), file=log)
        if streak >= required:
            return previous
        time.sleep(min(period, max(0, deadline - time.monotonic())))
    raise TimeoutError(f"StarRocks did not stabilize in {timeout_s}s. Last sample {previous}")


class Recorder:
    """Marking a phase never waits for Docker, Prometheus or a file writer."""

    def __init__(self, state, folder, cfg, *, scored=_SCORED):
        self.scored = scored
        self.state, self.folder, self.cfg = state, folder, cfg
        self.period = cfg.get("sample_s", 5)
        self.queue = Queue()
        self.worker = threading.Thread(target=self._run, name="starrocks-metrics", daemon=True)
        self.error = None
        self.last_mark = None

    def start(self):
        self.origin = time.monotonic()
        self.origin_ns = time.time_ns()
        self.root = self.folder / "metrics"
        (self.root / "raw").mkdir(parents=True)
        self.worker.start()
        return self

    def mark(self, phase, at=None):
        stamp = time.monotonic() if at is None else at
        if self.last_mark and stamp < self.last_mark[1]:
            raise ValueError("Phase markers must be chronological")
        self.last_mark = (phase, stamp)
        self.queue.put(self.last_mark)

    def stop(self):
        if not self.last_mark or self.last_mark[0] != "end":
            self.mark("end", max(time.monotonic(), self.last_mark[1] if self.last_mark else self.origin))
        self.worker.join()
        if self.error:
            raise RuntimeError(f"Metrics recorder failed: {self.error}") from self.error

    def _run(self):
        try:
            with (
                ThreadPoolExecutor(max_workers=3) as pool,
                (self.folder / "phases.jsonl").open("x") as log,
                gzip.open(self.root / "series.jsonl.gz", "xt") as series,
            ):
                self._sample(pool, log, series)
            data = coverage(self.folder, self.cfg, scored=self.scored)
            (self.root / "coverage.json").write_text(json.dumps(data, indent=2))
        except Exception as error:
            self.error = error

    def _sample(self, pool, log, series):
        phase, tick, pending = None, None, self.queue.get()
        deferred = None
        while True:
            if not pending:
                try:
                    pending = self.queue.get(timeout=max(0, tick - time.monotonic()))
                except Empty:
                    pass
            # A phase boundary closes the prior interval and opens the next one.
            # Collapse periodic ticks close to a boundary, even with clock jitter.
            change = pending and (tick is None or pending[1] <= tick + 0.05)
            if change:
                previous = phase
                phase, tick = pending
                pending = None
                time.sleep(max(0, tick - time.monotonic()))
                offset = tick - self.origin
                print(
                    json.dumps(
                        dict(
                            phase=phase,
                            time_ns=self.origin_ns + round(offset * 1e9),
                            elapsed_ms=round(offset * 1000),
                        )
                    ),
                    file=log,
                    flush=True,
                )
            else:
                previous = None
                time.sleep(max(0, tick - time.monotonic()))
            # A query worker can announce its end just after a regular tick.
            # Share that reading instead of counting it twice or shifting the baseline.
            scheduled_ms = round((tick - self.origin) * 1000)
            if change and deferred and deferred["scheduled_ms"] == scheduled_ms:
                row = deferred
            else:
                if deferred:
                    print(json.dumps(dict(deferred, phase=previous or phase, boundary=None)), file=series)
                row = self._capture(pool, scheduled_ms)
            deferred = None
            if previous:
                print(json.dumps(dict(row, phase=previous, boundary="end")), file=series)
            if phase == "end":
                return
            if change:
                print(json.dumps(dict(row, phase=phase, boundary="start")), file=series)
            else:
                deferred = row
            tick += self.period

    def _capture(self, pool, scheduled_ms):
        stamp = time.time_ns()
        row = dict(
            time_ns=stamp,
            elapsed_ms=round((time.monotonic() - self.origin) * 1000),
            scheduled_ms=scheduled_ms,
            errors={},
        )
        futures = {source: pool.submit(_fetch, self.state, source) for source in REQUIRED}
        for source, future in futures.items():
            try:
                text, values = future.result()
            except (ValueError, OSError, subprocess.SubprocessError, IndexError) as exc:
                row["errors"][source] = str(exc)
                continue
            with gzip.open(self.root / "raw" / f"{source}-{stamp}.gz", "wt", compresslevel=2) as raw:
                raw.write(text)
            row.update(values)
        return row


def samples(folder):
    with gzip.open(folder / "metrics/series.jsonl.gz", "rt") as stream:
        return [json.loads(line) for line in stream]


def coverage(folder, cfg, *, scored=_SCORED):
    data = samples(folder)
    interval = cfg.get("sample_s", 5) * 1000
    checks, errors = [], []
    for phase, setting in scored.items():
        expected = math.ceil(cfg["timing"][setting] * 1000 / interval) + 1
        for source, required in REQUIRED.items():
            rows = [
                r
                for r in data
                if r["phase"] == phase and all(math.isfinite(r.get(key, math.nan)) for key in required)
            ]
            gap = max((b["elapsed_ms"] - a["elapsed_ms"] for a, b in zip(rows, rows[1:])), default=0)
            boundaries = (
                len(rows) >= 2
                and rows[0]["boundary"] == "start"
                and rows[-1]["boundary"] == "end"
                and all(
                    abs(r["elapsed_ms"] - r["scheduled_ms"]) <= min(1000, interval / 2)
                    for r in (rows[0], rows[-1])
                )
            )
            missing = any(
                not (folder / "metrics/raw" / f"{source}-{r['time_ns']}.gz").is_file() for r in rows
            )
            reset = any(b[k] < a[k] for k in required if k in COUNTERS for a, b in zip(rows, rows[1:]))
            ok = (
                len(rows) >= 0.95 * expected
                and gap <= 2 * interval
                and boundaries
                and not missing
                and not reset
            )
            checks.append(
                dict(
                    phase=phase,
                    source=source,
                    expected=expected,
                    observed=len(rows),
                    max_gap_s=gap / 1000,
                    boundaries=boundaries,
                    reset=reset,
                    ok=ok,
                )
            )
            if not ok:
                errors.append(
                    f"{phase} {source} coverage {len(rows)}/{expected}, gap {gap} ms, "
                    f"boundaries {boundaries}, missing raw data {missing}, counter reset {reset}"
                )
    for key in ("fe_pid", "be_pid"):
        if len({row[key] for row in data if key in row}) != 1:
            errors.append(f"Missing or changed {key}")
    return dict(series=checks, errors=errors, ok=not errors)


def validate(folder, cfg):
    try:
        actual = coverage(folder, cfg)
    except EOFError as exc:
        raise ValueError("Truncated observation file") from exc
    saved = json.loads((folder / "metrics/coverage.json").read_text())
    if actual != saved:
        raise ValueError("Coverage differs from recorded data")
    if actual["errors"]:
        raise ValueError("Inadequate metric coverage. " + " | ".join(actual["errors"]))
    return actual


def export(state, folder, cfg):
    """Fetch each provisioned panel once. Split its range into portable phase snapshots."""
    if not state.get("dashboard"):
        return {"enabled": False}
    root = folder / "grafana"
    root.mkdir(exist_ok=True)
    dashboard = json.loads((Path(__file__).parent / "grafana/dashboard.json").read_text())
    markers = [json.loads(s) for s in (folder / "phases.jsonl").read_text().splitlines()]
    if len(markers) < 2:
        return {"enabled": True, "error": "No completed phase"}
    start, end = markers[0]["time_ns"] / 1e9, markers[-1]["time_ns"] / 1e9
    endpoint = f"http://127.0.0.1:{state['ports']['grafana']}/api/datasources/proxy/uid/prometheus/api/v1/query_range"
    queries = {
        panel["title"]: dict(
            query=panel["targets"][0]["expr"].replace('"$workspace"', json.dumps(state["workspace"])),
            start=start,
            end=end,
            step=max(5, math.ceil((end - start) / 10000)),
        )
        for panel in dashboard["panels"]
    }
    (root / "queries.json").write_text(json.dumps(queries, indent=2))

    def fetch(name):
        try:
            with urlopen(endpoint + "?" + urlencode(queries[name]), timeout=6) as response:
                result = json.load(response)
            if result["status"] == "success":
                return result["data"]["result"]
        except (OSError, ValueError, KeyError):
            pass
        return []

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = dict(zip(queries, pool.map(fetch, queries)))
    for a, b in zip(markers, markers[1:]):
        snapshot = {}
        for name, series in results.items():
            snapshot[name] = [
                dict(
                    metric=line["metric"],
                    values=[
                        item for item in line["values"] if a["time_ns"] <= item[0] * 1e9 < b["time_ns"]
                    ],
                )
                for line in series
            ]
        (root / (a["phase"] + ".json")).write_text(json.dumps(snapshot))
    return dict(enabled=True, missing=[name for name, rows in results.items() if not rows])
