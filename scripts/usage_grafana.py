#!/usr/bin/env python3
"""Snapshot the provisioned Grafana dashboard's Prometheus data outside sealed attempts."""
import argparse
from datetime import datetime, timezone
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sys
from urllib.parse import urlencode, urlsplit
from urllib.request import urlopen


def fetch(url, **params):
    with urlopen(url + ("?" + urlencode(params) if params else ""), timeout=12) as response:
        return json.load(response)


def capture(attempt, base):
    owner = json.loads((attempt / "manifest.json").read_text())
    workspace = owner["workspace"]
    if not re.fullmatch("trial[0-9a-f]{15}", workspace):
        raise ValueError("Expected an isolated trial workspace")
    phases = {d["phase"]: d["time_ns"]/1e9 for d in
              map(json.loads, (attempt / "phases.jsonl").read_text().splitlines())}
    if "end" not in phases:
        raise ValueError("No recorded replay end")
    start, end = phases["warmup"], phases["end"]
    dashboard = fetch(base + "/api/dashboards/uid/starrocks-usage")["dashboard"]
    source = base + "/api/datasources/proxy/uid/prometheus/api/v1/"
    result = dict(study=owner["study"], workspace=workspace, variant=owner["variant"],
                  block=owner["block"], attempt=owner["attempt"], phases=phases,
                  dashboard=owner["runtime"]["dashboard"], uid=dashboard["uid"],
                  captured_at=datetime.now(timezone.utc).isoformat(),
                  dashboard_version=dashboard.get("version"), step=5, queries=[])
    windows = {"whole": (start, end), "ingest": (phases["ingest"], phases["measure"]),
               "measure": (phases["measure"], phases["drain"]), "settled": (phases["settled"], end)}
    for panel in dashboard["panels"]:
        for target in panel.get("targets", []):
            expr = target["expr"]
            if 'usage_workspace="$workspace"' not in expr:
                continue
            instant = target.get("instant", False)
            for phase, (lo, hi) in (windows if instant else {"whole": (start, end)}).items():
                resolved = expr.replace("$workspace", workspace).replace("$__range", f"{round(hi-lo)}s")
                entry = dict(panel=panel["title"], legend=target.get("legendFormat", ""), ref=target["refId"],
                             expression=resolved, phase=phase, start=lo, end=hi, series=[])
                result["queries"].append(entry)
                try:
                    if instant:
                        reply = fetch(source + "query", query=resolved, time=hi)
                    else:
                        reply = fetch(source + "query_range", query=resolved, start=lo, end=hi, step=result["step"])
                    if reply.get("status") != "success":
                        raise ValueError(reply.get("error", "query failed"))
                    entry["series"] = reply["data"]["result"]
                    if reply.get("warnings"):
                        entry["warnings"] = reply["warnings"]
                except (OSError, ValueError) as failure:
                    entry["error"] = str(failure)
    return result



def archive_attempt(attempt, port=None, refresh=False):
    """Write a separate immutable snapshot. A failed exporter cannot fail a timed trial."""
    owner = json.loads((attempt / "manifest.json").read_text())
    url = owner.get("runtime", {}).get("dashboard")
    if not url or "daily_strategy" not in json.loads((attempt / "definitions/config.json").read_text()):
        return
    archive = attempt.parents[3] / "grafana"
    archive.mkdir(exist_ok=True)
    workspace = owner["workspace"]
    if not refresh and any(archive.glob(f"{workspace}-*.json.gz")):
        return
    data = capture(attempt, f"http://127.0.0.1:{port or urlsplit(url).port or 13030}")
    available = sum(bool(q["series"]) for q in data["queries"])
    errors = sum("error" in q for q in data["queries"])
    if not available:
        raise ValueError(f"No Grafana data for {workspace}")
    revision = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    path = archive / f"{workspace}-{revision}.json.gz"
    raw = gzip.compress(json.dumps(data, ensure_ascii=False, allow_nan=False).encode())
    with path.open("xb") as handle:
        handle.write(raw)
    path.with_suffix(".sha256").write_text(f"{hashlib.sha256(raw).hexdigest()}  {path.name}\n")
    print(f"{data['variant']} · Grafana {available}/{len(data['queries'])} queries returned data · "
          f"{errors} errors · {path}", file=sys.stderr)


def load_snapshot(attempt):
    owner = json.loads((attempt / "manifest.json").read_text())
    paths = sorted((attempt.parents[3] / "grafana").glob(f"{owner['workspace']}-*.json.gz"))
    if not paths:
        return None
    path = paths[-1]
    raw = path.read_bytes()
    if not path.with_suffix(".sha256").read_text().startswith(hashlib.sha256(raw).hexdigest() + "  "):
        raise ValueError(f"Grafana checksum mismatch for {owner['workspace']}")
    data = json.loads(gzip.decompress(raw))
    if any(data[k] != owner[k] for k in ("workspace", "study", "block", "variant", "attempt")):
        raise ValueError("Grafana snapshot does not match trial")
    return data


def summarize(data, phase="measure"):
    """Use the dashboard's range totals. Other statistics summarize only observed five-second points."""
    bounds = data["phases"]
    start = bounds[phase]
    end = bounds[{"ingest": "measure", "measure": "drain", "settled": "end"}[phase]]
    totals = {"StarRocks CPU · selected range": "starrocks_cpu_s",
              "Flink CPU · selected range": "flink_cpu_s", "StarRocks scans · selected range": "scan_bytes"}
    stats = {"phase": phase, "workspace": data["workspace"],
             "available": sum(bool(q["series"]) for q in data["queries"]), "queries": len(data["queries"])}
    for q in data["queries"]:
        title = q["panel"]
        if q["phase"] == phase and title in totals and q["series"]:
            value = float(q["series"][0]["value"][1])
            if math.isfinite(value):
                stats[totals[title]] = value
        if q["phase"] != "whole":
            continue
        for series in q["series"]:
            points = [float(v) for t, v in series.get("values", []) if start <= t < end and math.isfinite(float(v))]
            if not points:
                continue
            if title == "CPU by engine":
                stats[q["legend"].lower() + "_peak_cores"] = max(points)
            elif title == "StarRocks memory" and series["metric"].get("component") in ("BE", "FE"):
                stats[series["metric"]["component"].lower() + "_peak_rss_bytes"] = max(points)
            elif title == "Last checkpoint duration":
                stats["max_checkpoint_ms"] = max(points)
            elif title == "Busy and backpressured time" and "backpressured" in q["legend"]:
                stats["peak_backpressure_ms_s"] = max(stats.get("peak_backpressure_ms_s", 0), max(points))
            elif title == "Scrape health":
                stats["targets"] = stats.get("targets", 0) + 1
                stats["unhealthy_samples"] = stats.get("unhealthy_samples", 0) + sum(v < 1 for v in points)
    return stats


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("study")
    parser.add_argument("--port", type=int, help="override the recorded local Grafana port")
    parser.add_argument("--refresh", action="store_true", help="capture a new revision for previously exported workspaces")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}", args.study):
        parser.error("Invalid study name")
    root = Path(os.environ.get("USAGE_RESULTS_DIR", Path(__file__).resolve().parents[1]/".usage-runs"))
    study = root / args.study
    if not (study / "resolved.json").exists():
        parser.error(f"Study not found at {study}")
    archive = study / "grafana"
    archive.mkdir(exist_ok=True)
    failures = 0
    for outcome in sorted(study.glob("attempts/*/*/*/outcome.json")):
        if not json.loads(outcome.read_text()).get("eligible"):
            continue
        try:
            archive_attempt(outcome.parent, port=args.port, refresh=args.refresh)
        except (OSError, ValueError, KeyError) as error:
            print(f"Grafana export failed: {error}", file=sys.stderr)
            failures += 1
    return int(bool(failures))


if __name__ == "__main__":
    sys.exit(main())
