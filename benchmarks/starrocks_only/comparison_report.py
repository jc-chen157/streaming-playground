"""Offline analysis of paired local trials. Each window remains visible independently."""

from collections import defaultdict
from html import escape
import re
from statistics import mean

from . import archive, comparison, layouts, recording, report, stream_load

NAMES = {
    "rollup": "Sync rollup",
    "daily": "Daily partitions",
    "monthly": "Monthly",
    "yearly": "Yearly",
    "monthly_one": "Monthly · one bucket",
    "monthly_user": "Monthly · user hash",
    "monthly_time": "Monthly · time first",
}


def _profiles(step, cfg):
    counters = []
    queries = list(archive.records(step / "queries.jsonl"))
    for q in queries:
        if not q["missed"] and q.get("rows") != cfg["reads"]["days"]:
            raise ValueError("Incomplete query response")
        if q.get("profile_file"):
            path = step / q["profile_file"]
            text = path.read_text()
            layouts.check_profile(text, cfg)
            tablets = re.findall(r" - TabletCount: (\d+)\b", text)
            counters.append((sum(map(int, tablets)), q.get("scan_rows"), q.get("scan_bytes")))
    if not counters or not all(t and r and b for t, r, b in counters):
        raise ValueError(f"Incomplete runtime profiles in {step}")
    return dict(
        samples=len(counters),
        tablet_count=mean(t for t, _, _ in counters),
        raw_rows=mean(r for _, r, _ in counters),
        profile_kib=mean(b for _, _, b in counters) / 1024,
    )


def verify(study):
    definition = archive.read(study / "comparison.json")
    data = archive.read(study / "results.json")
    groups = defaultdict(dict)
    rows = []
    series = []
    if not data["complete"]:
        raise ValueError("Comparison is still in progress")
    for arm in data["arms"]:
        name, rate = arm["name"], arm["rate"]
        base = study / arm["path"]
        if base.resolve().parent != (study / f"{rate}-{name}").resolve() or not base.name.isdigit():
            raise ValueError("Invalid evidence path")
        if archive.read(base / "checksums.json") != archive.files(base) or arm != archive.read(
            base / "result.json"
        ):
            raise ValueError(f"Trial evidence changed in {base}")
        final = archive.read(base / "verification.json")
        if (
            not final["ok"]
            or arm["verified"] != archive.fingerprint(final["days"])
            or arm["history"] != definition["history"]
            or arm["image"] != definition["snapshot"]
            or arm["live"] != archive.read(study / f"prepare-{rate}.json")["live"]["id"]
            or name in groups[rate]
            or len(arm["steps"]) != 2
        ):
            raise ValueError("Unmatched trial")
        groups[rate][name] = arm
        cfg = definition["config"] | dict(strategy=arm["steps"][0]["strategy"])
        for i, step in enumerate(arm["steps"], 1):
            path = base / f"window-{i}"
            if (
                not recording.coverage(path, cfg, scored={"measure": "mixed_s"})["ok"]
                or list(archive.records(path / "trace.jsonl")) != definition["trace"]
                or step["errors"]
                or step["completed"] + step["missed"] != step["slots"]
            ):
                raise ValueError(f"Invalid measurements in {path}")
            loads = list(archive.records(path / "loads.jsonl"))
            stream_load.check_receipts(archive.read(path / "live.json")["loads"], loads)
            if len(list(archive.records(path / "probes.jsonl"))) != comparison.WINDOW:
                raise ValueError("Incomplete marker evidence")
            points = [p for p in report._grafana(path) if p["phase"] == "measure"]
            if len(points) != step["grafana_points"] or any(
                float(p["value"]) != 1 for p in points if p["panel"] == "Scrape health"
            ):
                raise ValueError("Incomplete Grafana evidence")
            key = dict(layout=name, rate=rate, window=i)
            series.extend(key | p for p in points)
            rows.append(
                key
                | step
                | _profiles(path, cfg)
                | dict(
                    partitions=arm["partitions"],
                    daily_bytes=arm["storage"]["daily_bytes"],
                    evidence=str(path.relative_to(study)),
                )
            )
    for i, (rate, arms) in enumerate(groups.items()):
        if (
            rate != comparison.RATES[i]
            or set(arms) != (set(NAMES) if not i else {"daily", "rollup"})
            or len({(a["verified"], a["live"]) for a in arms.values()}) != 1
        ):
            raise ValueError("Missing or unmatched arm")
        flags = comparison.stop_reasons(arms["daily"]["steps"], arms["rollup"]["steps"])
        if flags and i + 1 < len(groups):
            raise ValueError("A stop rule was ignored")
    if not rows or flags != data["stop"] or (not flags and len(groups) < len(comparison.RATES)):
        raise ValueError("Incorrect stopping decision")
    return data, rows, series


def _table(head, rows):
    return (
        "<div class=wide><table><thead><tr>"
        + "".join(f"<th>{v}</th>" for v in head)
        + "</tr></thead><tbody>"
        + "".join("<tr>" + "".join(f"<td>{v}</td>" for v in r) + "</tr>" for r in rows)
        + "</tbody></table></div>"
    )


def _pair(arm, k, decimals=0):
    return " / ".join(f"{r[k]:,.{decimals}f}" for r in arm["steps"])


def _link(arm):
    return f'<a href="../{arm["path"]}/result.json">{NAMES[arm["name"]]}</a>'


def render(study):
    data, rows, series = verify(study)
    out = study / "report"
    out.mkdir(exist_ok=True)
    for file, records in (("windows", rows), ("grafana", series)):
        tmp = out / (file + ".tmp")
        if tmp.exists():
            raise ValueError(f"Unfinished report in {tmp}")
        report._csv(tmp, records)
        tmp.replace(out / (file + ".csv"))
    settings = archive.read(study / "comparison.json")["config"]
    arms = data["arms"]
    top = [a for a in arms if a["rate"] == comparison.RATES[0]]
    ingestion = [a for a in arms if a["name"] in ("rollup", "daily")]
    last = arms[-1]["rate"]
    page = """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Daily usage | Layout and ingestion</title>
<style>
*{box-sizing:border-box}body{margin:auto;max-width:1130px;padding:3rem 4%;font:16px/1.55 system-ui;color:#17353f;background:#fcfdfb;border-top:6px solid #006757}
h1,h2{font:normal clamp(2.2rem,5vw,3.25rem)/1.09 Georgia,serif;letter-spacing:-.03em;margin:16px 0}h2{font-size:1.95rem}h3{font-size:1.08rem;margin:24px 0 6px}section{margin-top:32px;padding-top:18px;border-top:1px solid #bbcecf}
p{max-width:81ch}aside{background:#e5f2ef;border-left:3px solid #076a59;padding:16px 20px;margin:20px 0}small{font-weight:700;letter-spacing:.1em;color:#116c62}a{color:#045f60;text-underline-offset:3px}nav{display:flex;flex-wrap:wrap;gap:7px 17px}nav a{font-weight:650}
.wide{overflow:auto}table{width:100%;font-size:.93rem;border-collapse:collapse;text-align:right}th,td{padding:9px;white-space:nowrap;border-bottom:1px solid #dce7e6}th{background:#1b3941;color:white;font-size:.82rem}td:first-child,th:first-child{text-align:left}tr:nth-child(even){background:#eff5f4}
summary{font-weight:bold;cursor:pointer;padding:.7rem 0}.bar{display:grid;grid-template-columns:minmax(120px,24%) 1fr 68px;gap:12px;align-items:center;font-size:14px;margin:7px 0}.rail{background:#eaf0ee;height:14px}.rail div{height:100%;background:#086e63}.bar b{text-align:right}details{border-bottom:1px solid #ccdbd9}
@media(max-width:540px){body{padding-top:24px}td,th{padding:7px 5px;font-size:13px}.bar{font-size:12px;gap:4px}}
</style>
<small>STARROCKS &nbsp; / &nbsp; DAILY USAGE</small>
<h1>Daily layout and ingestion</h1>
<nav><a href="#layout">03 · Layout</a><a href="#ingest">01 · Ingestion</a><a href="#evidence">Evidence</a><a href="windows.csv">Window metrics</a><a href="grafana.csv">Grafana data</a></nav>"""
    page += f"""<p>{settings["reads"]["days"]} days per lookup · 8 queries/s · {settings["reads"]["clients"]} clients · {settings["starrocks"]["cpus"]} cores and {settings["starrocks"]["memory_gib"]} GiB shared by the FE and BE. Each query asks for one user's daily usage for one meter and six measures.</p>"""
    page += """<section id="layout"><small>03 &nbsp; / &nbsp; PHYSICAL LAYOUT</small><h2>Same daily totals, different partitions</h2>
<p>At 5,000 observations/s the hourly base stays daily-partitioned. Each additional table holds daily values even when monthly or yearly partitions store them together. Four tenant hash buckets and tenant-first keys are the default.</p>"""
    daily = next(a for a in top if a["name"] == "daily")
    month = next(a for a in top if a["name"] == "monthly")
    page += f"""<aside>Changing the explicit table from daily to monthly partitions moved p95 from <b>{_pair(daily, "p95")} ms</b> to <b>{_pair(month, "p95")} ms</b>. CPU moved from {_pair(daily, "cpu_pct", 1)}% to {_pair(month, "cpu_pct", 1)}%. Each pair of values shows the two consecutive windows in order.</aside>"""
    page += "<h3>Average of the two window p95 values</h3>"
    values = [mean(r["p95"] for r in a["steps"]) for a in top]
    for a, value in zip(top, values, strict=True):
        page += f'<div class="bar"><span>{NAMES[a["name"]]}</span><div class="rail"><div style="width:{100 * value / max(values):.2f}%"></div></div><b>{value:.1f} ms</b></div>'
    page += _table(
        ["Layout", "Partitions", "p50 ms", "p95 ms", "p99 ms", "CPU %", "Missed", "Daily GiB"],
        [
            [
                _link(a),
                a["partitions"],
                _pair(a, "p50"),
                _pair(a, "p95"),
                _pair(a, "p99"),
                _pair(a, "cpu_pct", 1),
                _pair(a, "missed"),
                f"{a['storage']['daily_bytes'] / 2**30:.2f}",
            ]
            for a in top
        ],
    )
    page += "<h3>What the query actually read</h3><p>Means across sampled profiles. Tablets describe the number of storage units involved. The byte counter is the engine profile's BytesRead value. It does not measure physical disk traffic.</p>"
    scans = []
    for a in top:
        points = [r for r in rows if r["rate"] == a["rate"] and r["layout"] == a["name"]]
        scans.append(
            [
                NAMES[a["name"]],
                sum(r["samples"] for r in points),
                *[
                    f"{mean(r[k] for r in points):,.1f}"
                    for k in ("tablet_count", "raw_rows", "profile_kib", "scan_mib_s")
                ],
            ]
        )
    page += _table(["Layout", "Profiles", "Tablets", "Raw rows", "KiB / profile", "BE MiB/s"], scans)
    page += """<p>One bucket changes the bucket count only. User hash adds user ID to the tenant hash. Time first moves the daily timestamp to the front of the key. Each varies one setting relative to Monthly. This is a single ordered pass at a fixed offer. It does not establish maximum query capacity.</p></section>"""
    page += """<section id="ingest"><small>01 &nbsp; / &nbsp; INGESTION</small><h2>How much does a second write cost?</h2>
<p>The comparison uses the original daily partitions on both sides. The first pair also appears above. Each higher rate reverses execution order. There are nine ten-second batches per mixed window. Batch completion includes queueing through the last required HTTP acknowledgement. Freshness includes time spent waiting for batch release.</p>"""
    flags = []
    for flag in data["stop"]:
        k, direction = flag.split(":")
        field = {
            "cpu": "average server CPU",
            "batch_ms": "median batch completion time",
            "daily_p95_s": "daily visibility p95",
            "miss_pct": "missed request share",
        }[k]
        flags.append(
            field + " was higher for " + ("dual writes" if direction == "daily_higher" else "rollup")
        )
    decision = (
        f"Stopped at {last:,} observations/s. In both windows, " + " and ".join(flags) + "."
        if flags
        else "No threshold was met in both windows through the last planned rate."
    )
    page += f"<aside><b>{escape(decision)}</b> This rule detects a repeatable difference. It does not identify an ingestion ceiling.</aside>"
    page += _table(
        ["Method", "Events/s", "Batch median ms", "CPU cores", "Daily p95 s", "Read p95 ms", "Missed"],
        [
            [
                _link(a),
                f"{a['rate']:,}",
                _pair(a, "batch_ms"),
                _pair(a, "cpu", 2),
                _pair(a, "daily_p95_s", 2),
                _pair(a, "p95"),
                _pair(a, "missed"),
            ]
            for a in ingestion
        ],
    )
    page += """<p>A trigger requires the same direction in both windows. Thresholds are 25% and 150 ms for median batch completion, 20% and 0.1 cores for CPU, one second for p95 daily visibility or one percentage point for missed requests. CPU includes concurrent reads, ingestion and background work.</p>"""
    page += "<h3>Logical input and physical writes</h3>"
    page += _table(
        ["Method", "Events/s", "Rows/s", "MiB/s", "Hourly HTTP p95 ms", "Helper CPU s"],
        [
            [
                _link(a),
                f"{a['rate']:,}",
                _pair(a, "physical_rows_s"),
                _pair(a, "mib_s", 2),
                _pair(a, "load_p95_ms"),
                _pair(a, "helper_cpu_s", 1),
            ]
            for a in ingestion
        ],
    )
    page += """<p>Aggregation happens before the timed HTTP write. Repeated observations for one key collapse into fewer rows. Dual writes send both representations. Helper CPU includes the Java writer and monitoring subprocesses throughout each window. It excludes preparing the common input trace and does not estimate production Flink cost.</p></section>"""
    page += f"""<section id="evidence"><small>VALIDATION</small><h2>Evidence and limits</h2><p>{len(rows)} windows · {sum(r["slots"] for r in rows):,} scheduled reads · {sum(r["missed"] for r in rows):,} missed · {sum(r["errors"] for r in rows):,} SQL errors · {len(series):,} archived Grafana samples.</p>
<p>Each arm used a private copy of a verified seed. Every window had 20 seconds of warmup, 10 seconds of ingestion, 90 seconds of mixed traffic and a drain. Query percentiles cover executed requests and exclude queueing. Window metrics include scheduled-to-completion p95. We checked response shape and scan paths, all load receipts, marker coverage and equal daily and hourly results after drain.</p>"""
    failures = sorted(study.glob("*-*/*/failure.txt"))
    if failures:
        page += "<h3>Excluded attempts</h3><ul>"
        for failure in failures:
            reason = failure.read_text().strip().splitlines()[-1]
            link = escape(str(failure.relative_to(study)))
            page += f'<li><a href="../{link}">{link}</a> · {escape(reason[:300])}</li>'
        page += "</ul>"
    for a in arms:
        base = "../" + a["path"]
        page += f"""<details><summary>{NAMES[a["name"]]} · {a["rate"]:,}/s · {a["event_count"]:,} reconciled observations</summary>
        <nav><a href="{base}/definitions/{"rollup" if a["name"] == "rollup" else "daily"}.sql">DDL</a><a href="{base}/partitions.json">Partitions</a>
        <a href="{base}/verification.json">Verification</a><a href="{base}/profiles/seed-api_requests.txt">Plan</a></nav>"""
        for i in [1, 2]:
            path = base + f"/window-{i}"
            page += f'<p>Window {i} · <a href="{path}/queries.jsonl">Queries</a> · <a href="{path}/loads.jsonl">Writes</a> · <a href="{path}/probes.jsonl">Markers</a>'
            if a["steps"][i - 1]["grafana_points"]:
                page += f' · <a href="{path}/grafana/measure.json">Grafana panels</a>'
            page += "</p>"
        page += "</details>"
    page += '<p><a href="../comparison.json">Frozen definition</a> · <a href="../results.json">All results</a></p></section></html>'
    (out / "index.html").write_text(page)
    return out / "index.html"
