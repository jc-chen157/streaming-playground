#!/usr/bin/env python3
"""Read a study's phase markers without loading Bazel, Docker, or the benchmark client."""
import argparse
from contextlib import contextmanager
from datetime import datetime
import json
import os
from pathlib import Path
import re
import statistics
import sys
from threading import Event, Thread
import time


NAMES = {"setup": "starting services", "warmup": "warm-up", "ingest": "ingestion",
         "measure": "concurrent queries", "drain": "draining", "verify": "verification",
         "settled": "settled replay", "end": "finalizing", "load": "loading data", "read": "reading"}


def duration(seconds):
    minutes, seconds = divmod(max(0, round(seconds)), 60)
    return f"{minutes}m{seconds:02d}s"


def _time(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def _read(file):
    try:
        return json.loads(file.read_bytes())
    except (FileNotFoundError, ValueError):
        return {}


def _markers(folder, now):
    # The runner schedules some transitions in advance. Ignore future and partial records.
    path = folder / "phases.jsonl"
    starts = {}
    if path.is_file():
        with path.open("rb") as stream:
            for line in stream:
                if line.endswith(b"\n"):
                    item = json.loads(line)
                    if item["time_ns"] <= now * 1e9:
                        starts[item["phase"]] = item["time_ns"] / 1e9
    return starts


def _history(study, cell):
    path = study / "attempts" / str(cell["block"]) / cell["variant"]
    if not path.is_dir():
        return []
    return sorted((p for p in path.iterdir() if p.name.isdigit()), key=lambda p: int(p.name), reverse=True)


def snapshot(study, definition, now=None):
    """Return a change key, human-readable progress and whether collection has stopped."""
    now = time.time() if now is None else now
    cells = definition["trials"]
    completed, histories, pending = [], [], []
    for index, cell in enumerate(cells, 1):
        attempts = _history(study, cell)
        current = attempts[0] if attempts else None
        result = _read(current / "outcome.json") if current else {}
        manifest = _read(current / "manifest.json") if current else {}
        if result.get("eligible"):
            finished = _time(result["finished_at"])
            completed.append(finished - _time(manifest["started_at"]))
            starts = {"setup": _time(manifest["started_at"]), **_markers(current, finished)}
            ends = [*list(starts.values())[1:], finished]
            histories.append({phase: end-start for (phase, start), end in zip(starts.items(), ends)})
        else:
            pending.append((index, cell, current, result, manifest))
    if not pending:
        return "complete", f"{study.name} · {len(cells)}/{len(cells)} trials complete", True

    index, cell, folder, result, manifest = pending[0]
    prefix = (f"{study.name} · trial {index}/{len(cells)} · block {cell['block']} · {cell['variant']}"
              + (f" · attempt {folder.name}" if folder and folder.name != "1" else ""))
    if result:
        return (index, "failed"), f"{prefix} · {result['status']} · {result['reason']}", True
    if not manifest:
        return (index, "pending"), f"{prefix} · queued", False

    timing = definition["configs"][cell["variant"]]["timing"]
    markers = {"setup": _time(manifest["started_at"]), **_markers(folder, now)}
    phase = next(reversed(markers))
    elapsed = max(0, now - markers[phase])
    text = f"{prefix} · {NAMES[phase]} {duration(elapsed)}"
    daily = "ingest_s" in timing
    fixed = {"warmup": timing["warmup_s"], "measure": timing["measure_s"]}
    order = ["setup", "warmup", "measure", "drain", "verify", "end"]
    if daily:
        fixed.update(ingest=timing["ingest_s"], settled=timing["measure_s"])
        order = ["setup", "warmup", "ingest", "measure", "drain", "verify", "settled", "end"]
    elif definition["configs"][cell["variant"]]["input"]["mode"] != "live":
        fixed["read"] = fixed.pop("measure")
        order = ["setup", "load", "drain", "warmup", "read", "verify", "end"]
    if phase in fixed:
        text += f"/{duration(fixed[phase])} ({duration(fixed[phase]-elapsed)} left)"
    elif phase == "drain":
        text += f" (timeout {duration(timing['drain_timeout_s'])})"
    remaining = order[order.index(phase):]
    timed = sum(fixed.get(k, 0) for k in remaining)
    if phase in fixed:
        timed -= min(elapsed, fixed[phase])
    if histories:
        overhead = sum(max(0, statistics.median(h.get(k, 0) for h in histories)
                           - (elapsed if k == phase else 0)) for k in remaining if k not in fixed)
        trial = timed + overhead
        estimate = trial + (len(pending)-1)*statistics.median(completed)
        text += f" · trial ~{duration(trial)} left" if trial >= 1 else " · waiting for completion"
        if estimate >= 1:
            text += f" · study ~{duration(estimate)} left"
    else:
        minimum = timed + (len(pending)-1)*sum(fixed.values())
        text += f" · study ≥{duration(minimum)} of timed work left + overhead"
    return (index, phase, folder.name), text, False


def follow(study, definition, stop, interval=30, *, attached=False):
    last, due = None, 0
    while not stop.is_set():
        key, message, terminal = snapshot(study, definition)
        if key != last or time.monotonic() >= due:
            print(time.strftime("[%H:%M:%S]"), message, file=sys.stderr, flush=True)
            last, due = key, time.monotonic() + interval
        if terminal and not attached:
            return
        stop.wait(min(1, interval))


@contextmanager
def live_log(study, definition):
    """Run outside the timed client, with no writes to the sealed evidence."""
    stop = Event()
    def monitor():
        try:
            follow(study, definition, stop, attached=True)
        except (OSError, ValueError, KeyError) as exc:
            print(f"Progress unavailable: {exc}", file=sys.stderr)
    thread = Thread(target=monitor, daemon=True, name="usage-progress")
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("study")
    parser.add_argument("--watch", action="store_true")
    parser.add_argument("--interval", type=int, default=30, help="heartbeat seconds (default 30)")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}", args.study) or args.interval < 1:
        parser.error("expected a study ID and positive interval")
    root = Path(os.environ.get("USAGE_RESULTS_DIR", Path(__file__).resolve().parents[1]/".usage-runs"))
    study = root / args.study
    definition = _read(study / "resolved.json")
    if not definition:
        parser.error(f"no resolved study at {study}")
    if args.watch:
        try:
            follow(study, definition, Event(), args.interval)
        except KeyboardInterrupt:
            pass
    else:
        print(snapshot(study, definition)[1])


if __name__ == "__main__":
    main()
