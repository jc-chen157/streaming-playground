"""Study and phase heartbeats are independent of SQL clients and the writer."""

import json
import time
from datetime import datetime
from statistics import median
from threading import Event, Thread
from contextlib import contextmanager
import sys

from .archive import read


def duration(seconds):
    mins, secs = divmod(max(0, round(seconds)), 60)
    return f"{mins}m{secs:02d}s"


def snapshot(study, now=None):
    now = time.time() if now is None else now
    d = read(study / "resolved.json")
    history = []
    timings = d["config"]["timing"]
    fixed = {
        "warmup": timings["warmup_s"],
        "ingest": timings["ingest_s"],
        "measure": timings["mixed_s"],
        "settled": timings["replay_s"],
    }
    phases = [
        "setup",
        "preload",
        "initialize",
        "stabilize",
        "warmup",
        "ingest",
        "measure",
        "drain",
        "verify",
        "settled",
        "end",
    ]
    total = len(d["trials"])
    for i, cell in enumerate(d["trials"], 1):
        root = study / "attempts" / str(cell["block"]) / cell["variant"]
        folder = max(
            (p for p in root.glob("*") if p.name.isdigit()), key=lambda p: int(p.name), default=None
        )
        prefix = f"{study.name} · trial {i}/{total} · block {cell['block']} · {cell['variant']}"
        if folder is None or not (folder / "manifest.json").exists():
            return prefix + " · queued", False
        start = datetime.fromisoformat(read(folder / "manifest.json")["started_at"]).timestamp()
        if (folder / "outcome.json").exists():
            outcome = read(folder / "outcome.json")
            if not outcome["eligible"]:
                return prefix + " · failed · " + outcome["reason"], True
            history.append(datetime.fromisoformat(outcome["finished_at"]).timestamp() - start)
            continue
        phase, stamp = "setup", start
        if (folder / "phases.jsonl").exists():
            with (folder / "phases.jsonl").open() as file:
                for line in file:
                    if line.endswith("\n"):
                        item = json.loads(line)
                        if item["time_ns"] / 1e9 <= now:
                            phase, stamp = item["phase"], item["time_ns"] / 1e9
        elapsed = max(0, now - stamp)
        text = prefix + f" · {phase} {duration(elapsed)}"
        if phase in fixed:
            text += f"/{duration(fixed[phase])} ({duration(fixed[phase] - elapsed)} left)"
        remaining = sum(fixed.get(p, 0) for p in phases[phases.index(phase) :]) - min(
            elapsed, fixed.get(phase, 0)
        )
        floor = remaining + (total - i) * sum(fixed.values())
        if history:
            typical = median(history)
            eta = max(floor, typical * (total - i + 1) - (now - start))
            text += f" · study ~{duration(eta)} left" if eta else " · finalizing"
        else:
            text += f" · ≥{duration(floor)} timed work left + overhead"
        return text, False
    return f"{study.name} · {total}/{total} trials complete", True


def watch(study, stop=None):
    last, due = "", 0
    while stop is None or not stop.is_set():
        text, done = snapshot(study)
        stage = tuple(part.split()[0] if i == 4 else part for i, part in enumerate(text.split(" · ")[:5]))
        if stage != last or time.monotonic() >= due:
            print(time.strftime("[%H:%M:%S]"), text, file=sys.stderr, flush=True)
            last, due = stage, time.monotonic() + 30
        if done and stop is None:
            return
        if stop is None:
            time.sleep(1)
        else:
            stop.wait(1)


@contextmanager
def logging(study):
    stop = Event()
    worker = Thread(target=watch, args=(study, stop), daemon=True)
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join(timeout=2)
