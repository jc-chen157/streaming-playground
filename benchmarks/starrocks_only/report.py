"""Deterministic offline summaries for direct HTTP loads and daily reads."""

from collections import defaultdict
import csv
from datetime import datetime, timezone
import json
import math
import statistics

from . import html_report, recording

PHASES = ("preload", "initialize", "stabilize", "warmup", "ingest", "measure", "drain", "verify", "settled")


def _json(path, default):
    return json.loads(path.read_text()) if path.is_file() else default


def _records(path):
    if path.is_file():
        with path.open() as stream:
            for line in stream:
                yield json.loads(line)


def _csv(path, rows, columns=()):
    fields = list(dict.fromkeys([*columns, *(key for row in rows for key in row)]))
    with path.open("x", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fields)
        writer.writeheader()
        for row in rows:
            writer.writerow(
                {
                    key: json.dumps(value, sort_keys=True) if isinstance(value, (dict, list)) else value
                    for key, value in row.items()
                }
            )


def _p(values, rank=95):
    return sorted(values)[math.ceil(len(values) * rank / 100) - 1] if values else None


def _quantiles(values, name):
    return {f"{name}_p{p}_ms": _p(values, p) for p in (50, 95, 99)}


def _reads(rows, duration):
    success = [q for q in rows if not any(q.get(k) for k in ("missed", "error", "timeout"))]
    # Process ends before starts on ties to measure overlapping half-open intervals.
    events = []
    for q in success:
        if "started_ns" in q:
            events += [(q["started_ns"], 1), (q["started_ns"] + q["elapsed_ns"], -1)]
    active = peak = 0
    for _, delta in sorted(events):
        active += delta
        peak = max(active, peak)
    result = dict(
        requests=len(rows),
        successes=len(success),
        peak_concurrency=peak if events else None,
        misses=sum(bool(r.get("missed")) for r in rows),
        errors=sum(bool(r.get("error") or r.get("timeout")) for r in rows),
        qps=len(success) / duration if duration else None,
        scans=", ".join(sorted({q["scan"] for q in success if q.get("scan")})),
    )
    for name, fields in (
        ("query", ["elapsed_ns"]),
        ("queue", ["queue_ns"]),
        ("total", ["queue_ns", "elapsed_ns"]),
        ("server", ["server_ns"]),
    ):
        values = [
            sum(q[k] for k in fields) / 1e6 for q in success if all(q.get(k) is not None for k in fields)
        ]
        result.update(_quantiles(values, name))
    for key in ("rows", "scan_rows", "scan_bytes", "cpu_ns"):
        values = [q[key] for q in success if q.get(key) is not None]
        result["mean_" + key] = statistics.mean(values) if values else None
    return result


def _loads(receipts, duration):
    result = {"load_count": len(receipts)}
    for grain in ("hourly", "daily"):
        side = [r for r in receipts if r["grain"] == grain]
        if side:
            result[grain + "_loads"] = len(side)
            result[grain + "_load_p95_ms"] = _p([r["elapsed_ns"] / 1e6 for r in side])
            result[grain + "_queue_p95_ms"] = _p([r["queue_ns"] / 1e6 for r in side if "queue_ns" in r])
    # Each daily file in the explicit strategy is a second representation of
    # the same logical observations. Only physical throughput adds both sides.
    result["observations"] = sum(r["logical_count"] for r in receipts if r["grain"] == "hourly")
    result["load_rows"] = sum(r["rows"] for r in receipts)
    result["load_bytes"] = sum(r["bytes"] for r in receipts)
    result["peak_queue"] = max((r["queue_depth"] for r in receipts if "queue_depth" in r), default=None)
    if duration:
        for key in ("observations", "load_rows", "load_bytes"):
            result[key + "_s"] = result[key] / duration
    return result


def _resources(points):
    result = {}
    for key in recording.COUNTERS:
        if len(points) > 1 and all(key in p for p in (points[0], points[-1])):
            change = points[-1][key] - points[0][key]
            if change >= 0:
                result[key] = change
    if "fe_cpu_s" in result and "be_cpu_s" in result:
        result["cpu_s"] = result["fe_cpu_s"] + result["be_cpu_s"]
    for key in ("fe_memory", "be_memory", "score", "open_loads", "disk_bytes"):
        result["peak_" + key] = max((p[key] for p in points if key in p), default=None)
    return result


def _phases(path, receipts, points):
    grouped = {}
    for file in ("queries", "probes"):
        groups = grouped[file] = defaultdict(list)
        for row in _records(path / (file + ".jsonl")):
            groups[row["phase"]].append(row)
    markers = list(_records(path / "phases.jsonl"))
    durations = {a["phase"]: (b["time_ns"] - a["time_ns"]) / 1e9 for a, b in zip(markers, markers[1:])}
    for phase in PHASES:
        queries = grouped["queries"][phase]
        probes = grouped["probes"][phase]
        writes = [r for r in receipts if r["phase"] == phase]
        samples = [p for p in points if p["phase"] == phase]
        if not (queries or probes or writes or samples or phase in durations):
            continue
        duration = durations.get(phase)
        data = dict(phase=phase, duration_s=duration, probes=len(probes))
        if queries:
            data.update(_reads(queries, duration))
        if writes:
            data.update(_loads(writes, duration))
        data.update(_resources(samples))
        if data.get("observations") and "cpu_s" in data:
            data["cpu_s_per_million"] = data["cpu_s"] * 1e6 / data["observations"]
        for field in ("probe_ms", "hourly_probe_ms", "daily_release_ms", "hourly_release_ms"):
            data.update(_quantiles([p[field] for p in probes if p.get(field) is not None], field[:-3]))
        data["one_side_visible_p95_ms"] = _p(
            [
                abs(p["hourly_release_ms"] - p["daily_release_ms"])
                for p in probes
                if "hourly_release_ms" in p and "daily_release_ms" in p
            ]
        )
        yield data


def _grafana(path):
    for phase in PHASES:
        snapshot = _json(path / "grafana" / (phase + ".json"), {})
        for panel, series in snapshot.items():
            for line in series:
                labels = json.dumps(line["metric"], sort_keys=True)
                for stamp, value in line["values"]:
                    yield dict(phase=phase, panel=panel, labels=labels, time_s=stamp, value=value)


def _attempt(path, key):
    manifest = _json(path / "manifest.json", {})
    runtime = manifest.get("runtime") or {}
    result = dict(
        key,
        workspace=manifest.get("workspace"),
        dashboard=runtime.get("dashboard"),
        startup_s=runtime.get("startup_s"),
        client_cpu_s=runtime.get("client_cpu_s"),
        child_user_cpu_s=runtime.get("child_user_cpu_s"),
        drain_s=runtime.get("drain_s"),
    )
    storage = runtime.get("storage") or {}
    for field in ("hourly_bytes", "daily_bytes", "total_bytes"):
        result[field] = storage.get(field)
    # FE storage accounting can lag even when the logical data fully reconciles.
    if not result["hourly_bytes"]:
        result["hourly_bytes"] = result["total_bytes"] = None
    if key["variant"] != "query_time" and not result["daily_bytes"]:
        result["daily_bytes"] = result["total_bytes"] = None
    if runtime.get("refreshes"):
        refreshes = runtime["refreshes"]
        result.update(
            refreshes=len(refreshes),
            failed_refreshes=sum(r["state"] == "FAILED" for r in refreshes),
            refresh_p95_s=_p([r["duration_s"] for r in refreshes if r.get("duration_s") is not None]),
        )
    points = recording.samples(path) if (path / "metrics/series.jsonl.gz").is_file() else []
    receipts = list(_records(path / "loads.jsonl"))
    phases = list(_phases(path, receipts, points))
    for phase in phases:
        result.update({phase["phase"] + "_" + k: v for k, v in phase.items() if k != "phase"})
    checks = _json(path / "metrics/coverage.json", {}).get("series", [])
    dashboard = list(_grafana(path))
    result["dashboard_samples"] = len(dashboard)
    return result, phases, points, receipts, checks, dashboard


def _pairs(baseline, chosen, valid):
    for (block, variant), row in chosen.items():
        if variant == baseline or block not in valid:
            continue
        base = chosen[block, baseline]
        delta = row["measure_query_p95_ms"] - base["measure_query_p95_ms"]
        yield dict(
            block=block,
            variant=variant,
            difference_ms=delta,
            difference_pct=100 * delta / base["measure_query_p95_ms"]
            if base["measure_query_p95_ms"]
            else None,
            hourly_regression_ms=row["measure_hourly_probe_p95_ms"] - base["measure_hourly_probe_p95_ms"],
        )


def generate(study):
    """Render all configurations, including failed and unattempted strategies."""
    definition = _json(study / "resolved.json", {})
    selected = {(r["block"], r["variant"], r["attempt"]) for r in _json(study / "selection.json", [])}
    blocks = _json(study / "pairs.json", [])
    exclusions = {
        issue.partition(": ")[0]: issue.partition(": ")[2] for issue in _json(study / "exclusions.json", [])
    }
    valid = {b["block"] for b in blocks if b["eligible"]}
    chosen, timelines = {}, {}
    entries, phases, receipts, coverage, dashboard = [], [], [], [], []
    for cell in definition["trials"]:
        name, block = cell["variant"], cell["block"]
        root = study / "attempts" / str(block) / name
        paths = sorted(
            (p for p in root.glob("*") if p.is_dir() and p.name.isdigit()), key=lambda p: int(p.name)
        )
        if not paths:
            entries.append(dict(cell, status="missing", selected=False, reason="Not attempted"))
        for path in paths:
            key = dict(variant=name, block=block, attempt=int(path.name))
            ident = block, name, key["attempt"]
            try:
                outcome = _json(path / "outcome.json", {})
            except (ValueError, OSError) as exc:
                outcome = {"status": "corrupt", "reason": str(exc)}
            row = dict(
                key,
                selected=ident in selected and bool(outcome.get("eligible")),
                status=outcome.get("status", "incomplete"),
                reason=outcome.get("reason") or ("" if outcome else "Missing outcome"),
            )
            issue = exclusions.get(f"{block}/{name}/{path.name}")
            if issue:
                row.update(selected=False, status="excluded", reason=issue)
            try:
                result, summaries, points, loads, checks, snapshots = _attempt(path, key)
                row.update(result)
                timelines[ident] = points
                for target, data in (
                    (phases, summaries),
                    (receipts, loads),
                    (coverage, checks),
                    (dashboard, snapshots),
                ):
                    target.extend(item | key for item in data)
            except (ValueError, KeyError, TypeError, OSError, EOFError) as exc:
                # A failed process can leave a partial last line or a truncated gzip.
                if row["selected"]:
                    raise
                row["reason"] += f" · Partial observations ({exc})"
            entries.append(row)
            if row["selected"]:
                chosen[block, name] = row
    valid = {b for b in valid if all((b, name) in chosen for name in definition["configs"])}
    pairs = [] if definition.get("mode") else list(_pairs(definition["baseline"], chosen, valid))
    revision = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    output = study / "reports" / revision
    output.mkdir(parents=True)
    for file, rows in (
        ("summary", entries),
        ("phase_metrics", phases),
        ("load_batches", receipts),
        ("grafana", dashboard),
        ("coverage", coverage),
    ):
        _csv(output / (file + ".csv"), rows, ("variant", "block", "attempt"))
    _csv(
        output / "pairs.csv",
        pairs,
        ("variant", "block", "difference_ms", "difference_pct", "hourly_regression_ms"),
    )
    _csv(output / "blocks.csv", blocks, ("block", "eligible", "reason"))
    html_report.render(output, definition, entries, valid, pairs, blocks, phases, coverage, timelines)
    return output / "comparison.html"
