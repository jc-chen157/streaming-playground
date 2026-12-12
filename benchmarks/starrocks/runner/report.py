"""Offline results. Keep per-attempt observations separate from paired comparisons."""

import csv
import math
import statistics
from datetime import datetime, timezone

from . import evidence, trial
from .evidence import read, write


def _p(values, rank):
    if not values:
        return None
    return sorted(values)[math.ceil(len(values) * rank / 100) - 1]


def _ingestion(folder, config, runtime):
    """Input counts are original records. Flink loader rows count emitted deltas."""
    producer = runtime.get("producer", {})
    values = {
        "offered_eps": config["input"]["rate_eps"],
        "loader_unit": "delta" if config["path"] == "flink" else "event",
    }
    if producer.get("elapsed_ns") and "count" in producer:
        values["producer_eps"] = producer["count"] * 1e9 / producer["elapsed_ns"]
    first = {}
    last = {}
    probes = []
    for sample in trial.records(folder / "samples.jsonl"):
        if sample.get("phase") != "measure":
            continue
        if sample.get("probe_ms") is not None:
            probes.append(sample["probe_ms"])
        for key in ("received_bytes", "loaded_rows", "lag_offsets", "error_rows", "compaction_score"):
            if sample.get(key) is not None:
                values[f"last_{key}"] = sample[key]
                if "time_ns" in sample:
                    item = (sample["time_ns"], sample[key])
                    first.setdefault(key, item)
                    last[key] = item
    for key, rate in (("loaded_rows", "loader_rows_s"), ("received_bytes", "loader_bytes_s"),
                      ("lag_offsets", "lag_offsets_s")):
        if key in first and last[key][0] > first[key][0]:
            values[rate] = (last[key][1] - first[key][1]) * 1e9 / (last[key][0] - first[key][0])
    return values, probes


def _measure(folder, config, runtime):
    durations = []
    server = []
    errors = timeouts = requests = empty = 0
    for q in trial.records(folder / "queries.jsonl"):
        if q.get("phase") != "measure":
            continue
        requests += 1
        errors += int(bool(q.get("error")))
        timeouts += int(bool(q.get("timeout")))
        if not q.get("error") and not q.get("timeout"):
            empty += int(q.get("rows") == 0)
            durations.append(q["elapsed_ns"] / 1e6)
            if q.get("server_ns") is not None:
                server.append(q["server_ns"] / 1e6)
    loader, probes = _ingestion(folder, config, runtime)
    return {
        "requests": requests, "empty_results": empty, "successes": len(durations), "errors": errors, "timeouts": timeouts,
        "error_rate": errors / requests if requests else None,
        "timeout_rate": timeouts / requests if requests else None,
        "qps": None if config["workload"]["cache"] == "cold" else len(durations) / config["timing"]["measure_s"],
        "sparse_p99": len(durations) < 100,
        "server_samples": len(server), "probes": len(probes),
        **{f"{label}_p{rank}_ms": _p(values, rank) for label, values in (
            ("query", durations), ("server", server), ("probe", probes)
        ) for rank in (50, 95, 99)},
        **loader,
    }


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
                    if (directory / "queries.jsonl").exists() and (directory / "samples.jsonl").exists():
                        row.update(_measure(directory, definition["configs"][cell["variant"]], runtime))
                    if outcome["eligible"]:
                        if not row.get("business_digest") or not row.get("successes"):
                            raise ValueError("missing measurements or input digest")
                        row["selected"] = not selected
                        if selected:
                            row["reason"] = "earlier eligible attempt"
                        selected = True
                except (ValueError, KeyError, TypeError, OSError) as error:
                    row.update(status="corrupt", reason=str(error))
            yield row


def pairs(definition, entries):
    valid = {(r["block"], r["variant"]): r for r in entries if r["selected"]}
    metric = definition["metric"]
    for cell in definition["trials"]:
        if cell["variant"] == definition["baseline"]:
            continue
        block = cell["block"]
        left = valid.get((block, definition["baseline"]))
        right = valid.get((block, cell["variant"]))
        if not left or not right:
            yield cell | {"reason": "missing eligible baseline or variant"}
        elif left["business_digest"] != right["business_digest"]:
            yield cell | {"reason": "business digest mismatch"}
        elif metric != "probe_p95_ms" and any(r["successes"] == r["empty_results"] for r in (left, right)):
            yield cell | {"reason": "only empty reads during measurement"}
        elif left.get(metric) is None or right.get(metric) is None:
            yield cell | {"reason": f"missing {metric}"}
        else:
            yield cell | {"difference": right[metric] - left[metric]}


def describe(study):
    definition = evidence.load(study)
    trial.verify_inputs(study)
    entries = list(rows(study, definition))
    comparisons = list(pairs(definition, entries))
    return definition, entries, comparisons


def _write_csv(path, data):
    headers = list(dict.fromkeys(k for row in data for k in row))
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
    return folder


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
    if [r["business_digest"] for r in rows_a if r["selected"]] != [
        r["business_digest"] for r in rows_b if r["selected"]
    ]:
        raise ValueError("different input digests")
    return {
        "metric": a["metric"], "factor": a["factor"], "baseline": a["baseline"],
        "studies": {left.name: pairs_a, right.name: pairs_b},
    }
