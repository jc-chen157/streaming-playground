"""Offline results. Keep per-attempt observations separate from paired comparisons."""

import csv
import gzip
import hashlib
import json
import math
import statistics
from datetime import datetime, timezone

from . import evidence, trial
from .evidence import read, write


def _p(values, rank):
    if not values:
        return None
    return sorted(values)[math.ceil(len(values) * rank / 100) - 1]


def _percentiles(name, observations):
    return {f"{name}_p{rank}_ms": _p(observations, rank) for rank in (50, 95, 99)}


def _query_summary(queries, config):
    successful = [q for q in queries if not (q.get("error") or q.get("timeout") or q.get("missed"))]
    durations = [q["elapsed_ns"] / 1e6 for q in successful]
    server = [q["server_ns"] / 1e6 for q in successful if q.get("server_ns") is not None]
    queue = [q["queue_ns"] / 1e6 for q in successful if q.get("queue_ns") is not None]
    total = [(q["elapsed_ns"] + q["queue_ns"]) / 1e6 for q in successful if q.get("queue_ns") is not None]
    errors = sum(bool(q.get("error")) for q in queries)
    timeouts = sum(bool(q.get("timeout")) for q in queries)
    stats = {
        "requests": len(queries), "successes": len(successful),
        "empty_results": sum(q.get("rows") == 0 for q in successful),
        "errors": errors, "timeouts": timeouts,
        "missed": sum(bool(q.get("missed")) for q in queries),
        "error_rate": errors / len(queries) if queries else None,
        "timeout_rate": timeouts / len(queries) if queries else None,
        "qps": None if config["workload"]["cache"] == "cold" else len(successful) / config["timing"]["measure_s"],
        "sparse_p99": len(successful) < 100, "server_samples": len(server),
        "scan_samples": sum(bool(q.get("scan")) for q in successful),
        "scan_targets": ", ".join(sorted({q["scan"] for q in successful if q.get("scan")})),
        **_percentiles("query", durations), **_percentiles("server", server),
        **_percentiles("queue", queue), **_percentiles("scheduled", total),
    }
    for key in ("scan_bytes", "scan_rows", "cpu_ns", "rows"):
        samples = [q[key] for q in successful if q.get(key) is not None]
        stats[f"mean_{key}"] = statistics.mean(samples) if samples else None
    return stats


def _loader(samples):
    """Routine Load counts delta records on a Flink path, raw records on a direct path."""
    values = {}
    for key, rate in (("loaded_rows", "loader_rows_s"), ("received_bytes", "loader_bytes_s"),
                      ("lag_offsets", "lag_offsets_s"), ("error_rows", None), ("compaction_score", None)):
        points = [(s["time_ns"], s[key]) for s in samples if s.get(key) is not None and "time_ns" in s]
        if points:
            values[f"last_{key}"] = points[-1][1]
            elapsed = points[-1][0] - points[0][0]
            if rate and elapsed > 0:
                values[rate] = (points[-1][1] - points[0][1]) * 1e9 / elapsed
    return values


def _ingestion(samples):
    probes = [s["probe_ms"] for s in samples if s.get("probe_ms") is not None]
    hourly = [s["hourly_probe_ms"] for s in samples if s.get("hourly_probe_ms") is not None]
    daily = [s["daily_load"] | {"time_ns": s["time_ns"]} for s in samples if s.get("daily_load")]
    return {
        "probes": len(probes), **_percentiles("probe", probes), **_percentiles("hourly_probe", hourly),
        **_loader(samples), **{"daily_" + k: v for k, v in _loader(daily).items()},
    }


def _series(folder):
    """Use only unambiguous series for scorecard reductions. Raw series retain all labels."""
    data = {}
    path = folder / "metrics/series.jsonl.gz"
    if path.exists():
        with gzip.open(path, "rt") as series:
            for line in series:
                point = json.loads(line)
                key = (point["source"], point["metric"])
                if key[0] in ("starrocks", "jobmanager", "taskmanager", "kafka", "pipeline", "jmx", "tm", "fe"):
                    phase = data.setdefault(point["phase"], {})
                    phase.setdefault(key, []).append((point["elapsed_ms"], point["value"]))
    return data


def _resources(series):
    result = {}
    for (source, name), points in series.items():
        points.sort()
        metric = f"{source}_{name}"
        if name.endswith(("_bytes_in", "_bytes_out")) or name in ("cpu_time", "throttled_time", "received_bytes", "loaded_rows",
                    "completed_checkpoints", "read_bytes", "write_bytes"):
            if len(points) > 1 and all(b[1] >= a[1] for a, b in zip(points, points[1:])):
                result[metric] = points[-1][1] - points[0][1]
        else:
            result[metric + "_peak"] = max(v for _, v in points)
            duration = points[-1][0] - points[0][0]
            if duration > 0:
                result[metric + "_mean"] = sum((b[0] - a[0]) * a[1]
                                               for a, b in zip(points, points[1:])) / duration
    if all(k in result for k in ("jobmanager_cpu_time", "taskmanager_cpu_time")):
        result["flink_cpu_time"] = result["jobmanager_cpu_time"] + result["taskmanager_cpu_time"]
        if "starrocks_cpu_time" in result:
            result["combined_cpu_time"] = result["starrocks_cpu_time"] + result["flink_cpu_time"]
    return result


def _phase_metrics(folder, config, series):
    queries, samples = {}, {}
    for name, groups in (("queries.jsonl", queries), ("samples.jsonl", samples)):
        if (folder / name).exists():
            for row in trial.records(folder / name):
                groups.setdefault(row.get("phase"), []).append(row)
    # Use raw Kafka high watermarks at phase boundaries. Each producer record on
    # this isolated, non-transactional input topic represents one original event.
    bounds = {}
    for sample in (s for batch in samples.values() for s in batch if "flink_input" in s and "elapsed_ms" in s):
        bounds[sample["elapsed_ms"]] = sum(sample["flink_input"]["ends"].values())
    for phase in ("warmup", "ingest", "measure", "drain", "verify", "settled"):
        if phase in queries or phase in samples or phase in series:
            values = _resources(series.get(phase, {})) | _ingestion(samples.get(phase, []))
            times = series.get(phase, {}).get(("pipeline", "flink_lag_offsets"), [])
            if times and times[0][0] in bounds and times[-1][0] in bounds:
                count = bounds[times[-1][0]] - bounds[times[0][0]]
                values["original_events"] = count
                if count > 0 and "combined_cpu_time" in values:
                    values["cpu_s_per_million_events"] = values["combined_cpu_time"] * 1e6 / count
            if phase in ("measure", "settled"):
                values.update(_query_summary(queries.get(phase, []), config))
            yield {"phase": phase, **values}


def _measure(folder, config, runtime):
    phases = {r["phase"]: r for r in _phase_metrics(folder, config, _series(folder))}
    stats = {k: v for k, v in phases.get("measure", {}).items() if k != "phase"}
    for phase in ("ingest", "settled"):
        stats.update({f"{phase}_{k}": v for k, v in phases.get(phase, {}).items() if k != "phase"})
    producer = runtime.get("producer", {})
    stats["offered_eps"] = config["input"]["rate_eps"]
    stats["loader_unit"] = "delta" if config["path"] == "flink" else "event"
    if producer.get("elapsed_ns") and "count" in producer:
        stats["producer_eps"] = producer["count"] * 1e9 / producer["elapsed_ns"]
    stats["drain_s"] = runtime.get("drain_s")
    if runtime.get("storage"):
        # FE tablet statistics can still be zero for a populated table at drain.
        storage = runtime["storage"]
        for key in ("hourly_bytes", "daily_bytes", "total_bytes"):
            amount = storage.get(key)
            if not amount and not (key == "daily_bytes" and config.get("daily_strategy") == "query_time"):
                amount = None
            stats[key] = amount
        if config.get("daily_strategy") and (stats["hourly_bytes"] is None or stats["daily_bytes"] is None):
            stats["total_bytes"] = None
    if runtime.get("refreshes"):
        refreshes = runtime["refreshes"]
        stats["refresh_count"] = len(refreshes)
        stats["failed_refreshes"] = sum(r.get("state") == "FAILED" for r in refreshes)
        stats["refresh_p95_s"] = _p([r["duration_s"] for r in refreshes if r.get("duration_s") is not None], 95)
    return stats


def _environment_digest(containers):
    """Ignore generated container IDs while pinning images and actual resource limits."""
    observed = {service: {key: c[key] for key in ("image", "cpus", "memory")}
                for service, c in containers.items()}
    return hashlib.sha256(json.dumps(observed, sort_keys=True).encode()).hexdigest()


def rows(study, definition):
    """Index failures as well as the first intact, verified attempt in each cell."""
    for cell in definition["trials"]:
        attempts = trial.history(study, cell)
        if not attempts:
            yield cell | {"status": "missing", "selected": False, "reason": "not attempted"}
        selected = False
        for directory in attempts:
            outcome = evidence.inspect(directory, cell)
            row = cell | {
                "attempt": int(directory.name), "status": outcome["status"],
                "reason": outcome["reason"], "selected": False,
            }
            if outcome["status"] in ("failed", "complete"):
                try:
                    manifest = read(directory / "manifest.json")
                    if manifest["resolved_sha256"] != evidence.sha(study / "resolved.json"):
                        raise ValueError("definition mismatch")
                    runtime = manifest.get("runtime", {})
                    row["business_digest"] = runtime.get("business_digest")
                    row["trace_digest"] = runtime.get("trace_digest")
                    if runtime.get("containers"):
                        row["environment_digest"] = _environment_digest(runtime["containers"])
                    if (directory / "queries.jsonl").exists() and (directory / "samples.jsonl").exists():
                        row.update(_measure(directory, definition["configs"][cell["variant"]], runtime))
                    if outcome["eligible"]:
                        if definition["factor"] == "daily_strategy":
                            from benchmarks.starrocks.recording import validate
                            validate(directory, definition["configs"][cell["variant"]])
                        if not row.get("business_digest") or not row.get("successes"):
                            raise ValueError("missing measurements or input digest")
                        row["selected"] = not selected
                        if selected:
                            row["reason"] = "earlier eligible attempt"
                        selected = True
                except (ValueError, KeyError, TypeError, OSError, EOFError, RuntimeError) as error:
                    if outcome["eligible"]:
                        row.update(status="corrupt", reason=str(error))
                    else:
                        row["reason"] += f" (partial evidence: {error})"
            yield row


def _block_issue(definition, block, valid):
    """Daily strategy comparisons require a matched set across every arm."""
    rows = [valid.get((block, name)) for name in definition["configs"]]
    if not all(rows):
        return "incomplete block"
    for key in ("business_digest", "trace_digest", "environment_digest"):
        if not rows[0].get(key) or any(r.get(key) != rows[0][key] for r in rows):
            return f"missing or mismatched {key}"
    if any(r["successes"] == r["empty_results"] for r in rows):
        return "only empty reads during measurement"
    if any(r.get(definition["metric"]) is None for r in rows):
        return f"missing {definition['metric']}"
    return None


def pairs(definition, entries):
    valid = {(r["block"], r["variant"]): r for r in entries if r["selected"]}
    metric = definition["metric"]
    for cell in definition["trials"]:
        if cell["variant"] == definition["baseline"]:
            continue
        block = cell["block"]
        left = valid.get((block, definition["baseline"]))
        right = valid.get((block, cell["variant"]))
        issue = _block_issue(definition, block, valid) if definition["factor"] == "daily_strategy" else None
        if issue:
            yield cell | {"reason": issue}
        elif not left or not right:
            yield cell | {"reason": "missing eligible baseline or variant"}
        elif left["business_digest"] != right["business_digest"]:
            yield cell | {"reason": "business digest mismatch"}
        elif metric != "probe_p95_ms" and any(r["successes"] == r["empty_results"] for r in (left, right)):
            yield cell | {"reason": "only empty reads during measurement"}
        elif left.get(metric) is None or right.get(metric) is None:
            yield cell | {"reason": f"missing {metric}"}
        else:
            difference = right[metric] - left[metric]
            yield cell | {"difference": difference, "difference_pct": (
                100 * difference / left[metric] if left[metric] else None)}


def describe(study):
    definition = evidence.load(study)
    trial.verify_inputs(study)
    entries = list(rows(study, definition))
    comparisons = list(pairs(definition, entries))
    return definition, entries, comparisons


def _write_csv(path, data, columns=()):
    headers = list(dict.fromkeys([*columns, *(k for row in data for k in row)]))
    with path.open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=headers)
        writer.writeheader()
        writer.writerows(data)


def report(study, definition, entries, comparisons):
    folder = study / "reports" / datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    folder.mkdir()
    _write_csv(folder / "summary.csv", entries)
    _write_csv(folder / "pairs.csv", comparisons)
    write(folder / "selection.json", [r for r in entries if r["selected"]])
    lines = [
        f"# {study.name}", "", definition["question"], "",
        f"Paired {definition['metric']} differences subtract {definition['baseline']} within each block.",
        definition["interpretation"], "",
        "## Comparisons", "",
        "| Variant | Complete pairs | Median difference | Range |",
        "|---|---:|---:|---:|",
    ]
    for name in sorted(set(row["variant"] for row in comparisons)):
        values = [r["difference"] for r in comparisons if r["variant"] == name and "difference" in r]
        if values:
            lines.append(f"| {name} | {len(values)} | {statistics.median(values):.6g} | "
                         f"{min(values):.6g} to {max(values):.6g} |")
        else:
            lines.append(f"| {name} | 0 | Inconclusive | No complete pairs |")
    lines.extend(["", "## Evidence", "", "Each entry lists block / variant / attempt.", ""])
    for entry in entries:
        status = "selected" if entry["selected"] else entry["status"]
        lines.append(f"- {entry['block']} / {entry['variant']} / {entry.get('attempt', '–')} "
                     f"**{status}** {entry['reason']}".strip())
    for pair in comparisons:
        if "reason" in pair:
            lines.append(f"- Excluded block {pair['block']} for {pair['variant']} because {pair['reason']}.")
    lines.extend(["", "See [trial metrics](summary.csv) and [paired differences](pairs.csv).",
                  "Missing metrics were unavailable. Treat p99 from fewer than 100 queries as sparse.",
                  "A local comparison cannot establish sustainable throughput or hardware rankings."])
    (folder / "comparison.md").write_text("\n".join(lines) + "\n")
    _export(study, folder, definition, entries, comparisons)
    return folder


def _export(study, folder, definition, entries, comparisons):
    from . import html_report
    from scripts import usage_grafana
    grafana = []
    identity = ("variant", "block", "attempt")
    phases, coverage, timelines = [], [], {}
    for entry in entries:
        if entry["status"] not in ("complete", "failed"):
            continue
        owner = {key: entry[key] for key in identity}
        path = trial.cell_dir(study, owner) / str(owner["attempt"])
        try:
            check = path / "metrics/coverage.json"
            if check.exists():
                coverage.extend(owner | row for row in read(check)["series"])
            series = _series(path)
            config = definition["configs"][entry["variant"]]
            phases.extend(owner | row for row in _phase_metrics(path, config, series))
            timelines[tuple(owner.values())] = series
            if entry["selected"] and "daily_strategy" in config and (path / "manifest.json").exists():
                try:
                    snapshot = usage_grafana.load_snapshot(path)
                    if snapshot:
                        grafana.extend(owner | usage_grafana.summarize(snapshot, phase)
                                       for phase in ("ingest", "measure", "settled"))
                except (ValueError, OSError, KeyError, EOFError) as error:
                    grafana.append(owner | {"error": str(error)})
        except (ValueError, OSError, KeyError, TypeError, EOFError) as error:
            # Interrupted writers can leave truncated files on a failed attempt.
            if entry["selected"]:
                raise
            coverage.append(owner | {"ok": False, "error": str(error)})
    _write_csv(folder / "phase_metrics.csv", phases, (*identity, "phase"))
    _write_csv(folder / "coverage.csv", coverage, (*identity, "phase", "source", "metric", "ok"))
    if grafana:
        _write_csv(folder / "grafana.csv", grafana, (*identity, "phase"))
    html_report.render(folder, study.name, definition, entries, comparisons, phases, coverage, timelines, grafana)


def compare(left, right):
    if left == right:
        raise ValueError("choose two different studies")
    a, rows_a, pairs_a = describe(left)
    b, rows_b, pairs_b = describe(right)
    evidence.check_source(a["source"], b["source"])
    for key in ("configs", "sql", "trials", "baseline", "factor", "metric", "proof"):
        if a[key] != b[key]:
            raise ValueError(f"incompatible {key}")
    if any("reason" in p for p in pairs_a + pairs_b):
        raise ValueError("incomplete or mismatched pairs")
    for key in ("business_digest", "trace_digest", "environment_digest"):
        if [r.get(key) for r in rows_a if r["selected"]] != [r.get(key) for r in rows_b if r["selected"]]:
            raise ValueError(f"different {key}")
    return {
        "metric": a["metric"], "factor": a["factor"], "baseline": a["baseline"],
        "studies": {left.name: pairs_a, right.name: pairs_b},
    }
