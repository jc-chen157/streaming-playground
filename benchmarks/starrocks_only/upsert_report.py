"""Recheck direct ingestion evidence and compare full-row writes with increments."""

from collections import defaultdict
from html import escape
from statistics import mean, median

from . import archive, matrix_queries, matrix_report, report, stream_load

MODES = ("increments", "upsert")
LABELS = {"increments": "Aggregate increments", "upsert": "Primary Key snapshots"}


def verify(study):
    manifest = study / "upsert.json"
    if archive.digest(manifest) != (study / "upsert.sha256").read_text():
        raise ValueError("Study manifest changed")
    definition = archive.read(manifest)
    results = archive.read(study / "results.json")
    if set(results) != set(MODES) or len({a["verified"] for a in results.values()}) != 1:
        raise ValueError("Unmatched study")
    cfg = definition["config"] | dict(strategy="explicit_daily")
    rows = []
    panels = []
    for mode in MODES:
        arm = results[mode]
        folder = study / mode / arm["path"]
        if folder.resolve().parent != (study / mode / "D").resolve() or not folder.name.isdigit():
            raise ValueError("Invalid result path")
        if archive.files(folder) != archive.read(folder / "checksums.json") or arm != archive.read(
            folder / "result.json"
        ):
            raise ValueError("Trial changed after verification")
        proof = archive.read(folder / "verification.json")
        env = archive.read(folder / "environment.json")
        if (
            proof["events"] != definition["seed_events"] + definition["live"]["event_count"]
            or archive.fingerprint([proof["days"], proof["checks"]]) != arm["verified"]
            or len(proof["checks"]) != 18
            or arm["image"] != definition["images"][mode]["image"]
            or env["inventory"]["image"] != arm["image"]
            or env["limits"] != cfg["starrocks"]
        ):
            raise ValueError("Mismatched final data or environment")
        if mode == "upsert":
            outcome = archive.read(folder / "replay.json")
            for tag in ("duplicate", "stale"):
                if outcome[tag] != outcome["before"]:
                    raise ValueError(f"Changed version distribution after {tag}")
                job = archive.read(folder / tag / "write.json")
                if not job["versioned"]:
                    raise ValueError("Missing conditional update")
                stream_load.check_receipts(job["loads"], archive.records(folder / tag / "loads.jsonl"))
        for i, (trace, step) in enumerate(zip(definition["traces"], arm["steps"], strict=True), 1):
            path = folder / f"window-{i}"
            job = archive.read(path / "live.json")
            if job["versioned"] != (mode == "upsert") or len(job["loads"]) != 24:
                raise ValueError("Wrong live write semantics")
            feed = definition["absolute" if mode == "upsert" else "live"]
            for row in job["loads"]:
                entry = feed["batches"][row["sequence"]][row["grain"]]
                if [f["plain_sha256"] for f in row["files"]] != [entry["plain_sha256"]]:
                    raise ValueError("Mismatched live input")
            _, points = matrix_report._check_window(folder, cfg, trace, mode, i)
            panels.extend(points)
            rows.append(dict(mode=mode, window=i, **step))
    return definition, results, rows, panels


def _summary(folder, mode):
    times = defaultdict(list)
    writes = defaultdict(list)
    freshness = []
    for path in sorted(folder.glob("window-*")):
        for row in archive.records(path / "queries.jsonl"):
            if not row["missed"]:
                times[row["params"]["family"]].append(row["elapsed_ns"] / 1e6)
        for item in archive.records(path / "loads.jsonl"):
            if item["phase"] == "measure":
                writes[item["grain"]].append((item["queue_ns"] + item["elapsed_ns"]) / 1e6)
        freshness.extend(
            p["probe_ms"] / 1e3 for p in archive.records(path / "probes.jsonl") if p["phase"] == "measure"
        )
    return dict(
        mode=mode,
        freshness=report._p(freshness),
        hour_publish=report._p(writes["hourly"]),
        day_publish=report._p(writes["daily"]),
        **{f: report._p(times[f]) for f in matrix_queries.FAMILIES},
    )


def render(study):
    d, results, windows, panels = verify(study)
    out = study / "report"
    out.mkdir(exist_ok=True)
    summaries = [_summary(study / m / results[m]["path"], m) for m in MODES]
    for name, rows in (("windows", windows), ("grafana", panels), ("latency", summaries)):
        temp = out / (name + ".tmp")
        report._csv(temp, rows)
        temp.replace(out / (name + ".csv"))
    table = matrix_report._table
    cfg = d["config"]
    arms = [results[m] for m in MODES]
    total = d["live"]["event_count"] + d["seed_events"]
    page = """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Usage snapshots versus increments</title><style>
body{max-width:1020px;margin:auto;padding:3rem 4%;font:16px/1.6 system-ui;color:#183740;background:#fcfdfb;border-top:6px solid #006858}
h1,h2{font:normal 2.9rem/1.12 Georgia,serif;letter-spacing:-.03em;margin:18px 0}h2{font-size:1.8rem;margin-top:36px}
p{max-width:80ch}a,b,small{color:#006757}small{font-weight:700;letter-spacing:.08em}a{text-underline-offset:3px}
aside{background:#e2f2ec;border-left:3px solid #087962;padding:14px 18px;margin:24px 0}
.wide{overflow:auto}table{width:100%;text-align:right;font-variant-numeric:tabular-nums;font-size:.94rem;border-collapse:collapse}
th,td{white-space:nowrap;padding:9px;border-bottom:1px solid #dce6e4}th{background:#183941;color:white;font-size:.85rem}
th:first-child,td:first-child{text-align:left}tr:nth-child(even){background:#eef5f3}svg{vertical-align:middle}
nav{display:flex;gap:16px;flex-wrap:wrap}details{margin:10px 0}summary{cursor:pointer;font-weight:bold}
@media(max-width:600px){body{padding-top:22px}h1{font-size:2.2rem}td,th{font-size:13px;padding:6px}}
</style><small>STARROCKS · DIRECT STREAM LOAD · LAYOUT D</small><h1>Replacing totals versus adding increments</h1>
<nav><a href="latency.csv">Latency CSV</a><a href="windows.csv">Window CSV</a><a href="grafana.csv">Grafana CSV</a></nav>"""
    page += f"""<p>Both methods wrote hourly rows in weekly partitions and daily rows in monthly partitions. Each used {cfg["starrocks"]["cpus"]} cores and {cfg["starrocks"]["memory_gib"]} GiB with {cfg["live"]["observations_per_s"]:,} logical observations/s and eight mixed queries/s.</p>
<aside>Both destinations reconciled to <b>{total:,} observations</b> in each trial. Replaying the last and first snapshots under new transaction labels left the version distribution and final values intact.</aside>
<h2>Publication under concurrent reads</h2><p>Each of six windows includes nine measured batches per destination. Published times include writer queueing. Batch time ends at the later of the two acknowledgements. Freshness is p95 to observe the daily marker including the ten-second batch delay.</p>"""
    write = []
    for m, a, s in zip(MODES, arms, summaries, strict=True):
        ts = [t for w in a["steps"] for t in w["batch_times_ms"]]
        write.append(
            [
                LABELS[m],
                f"{s['hour_publish']:.0f}",
                f"{s['day_publish']:.0f}",
                f"{median(ts):.0f}",
                f"{report._p(ts):.0f}",
                f"{s['freshness']:.2f} s",
            ]
        )
    page += table(
        ["Method", "Hour p95 ms", "Day p95 ms", "Batch p50 ms", "Batch p95 ms", "Freshness"], write
    )
    page += "<h2>Query p95 by time range, in milliseconds</h2><p>Percentiles pool completed requests. The last two queries group by calendar month. The hourly views end before the sparse live hour.</p>"
    page += table(
        ["Method", "Hour · 24h", "Hour · 7d", "Day · 30d", "Day · 365d", "Month · 3m", "Month · 12m"],
        [[LABELS[s["mode"]], *[f"{s[f]:,.1f}" for f in matrix_queries.FAMILIES]] for s in summaries],
    )
    page += "<h2>Resource use</h2><p>CPU is the mean share of the configured cap. Memory is peak FE and BE process RSS. Storage comes from SHOW DATA before the retry checks and can lag background compaction.</p>"
    page += table(
        ["Method", "CPU %", "Peak GiB", "Rows/s", "MiB/s", "Storage GiB", "Missed"],
        [
            [
                LABELS[m],
                f"{mean(w['cpu_pct'] for w in a['steps']):.1f}",
                f"{max(w['rss_gib'] for w in a['steps']):.2f}",
                f"{mean(w['physical_rows_s'] for w in a['steps']):,.0f}",
                f"{mean(w['mib_s'] for w in a['steps']):.2f}",
                f"{a['storage']['total_bytes'] / 2**30:.2f}",
                sum(w["missed"] for w in a["steps"]),
            ]
            for m, a in zip(MODES, arms)
        ],
    )
    page += f"""<h2>Ten-minute state and recovery</h2><p>The offline simulator holds one active ten-minute map and persists changed keys to local files. At minute ten it clears that map. A separate step reads stored interval totals, takes the newest version per key, combines sums and maxima, and includes the first 23 hours in the daily snapshot. Version zero belongs to historical rows. Each new publication has a higher version. Equal versions must carry identical content.</p>
<p>Preparing the snapshot payloads took {d["prepare_s"]:.1f} s outside the timed benchmark. Both write paths use precomputed files. The 72 ten-second batches cover 12 simulated minutes in the final UTC hour, with natural drains between two-minute windows. No Flink, CN or S3 costs were measured. This test does not simulate reopening earlier hours or atomic visibility across the two tables.</p>
<h2>Evidence and limits</h2><p>{sum(r["slots"] for r in windows):,} scheduled reads · {len(panels):,} Grafana samples · 18 settled query checks per method. Each arm ran once, increments first. This is a fixed-rate comparison. It cannot determine maximum throughput.</p>"""
    for mode, arm in zip(MODES, arms):
        base = f"../{mode}/{arm['path']}"
        page += f"<details><summary>{LABELS[mode]}</summary>"
        page += table(
            ["Window", "Batch median ms", "CPU %", "Query p95 ms", "Freshness s", "Grafana"],
            [
                [
                    i,
                    f"{r['batch_ms']:.1f}",
                    f"{r['cpu_pct']:.1f}",
                    f"{r['p95']:.1f}",
                    f"{r['daily_p95_s']:.2f}",
                    f'<a href="{base}/window-{i}/grafana/measure.json">Panels</a>'
                    if r["grafana_points"]
                    else "—",
                ]
                for i, r in enumerate(arm["steps"], 1)
            ],
        )
        page += f'<a href="{base}/verification.json">Verification</a> · <a href="{base}/daily.sql">Daily DDL</a>'
        if mode == "upsert":
            page += f' · <a href="{base}/hourly.sql">Hourly DDL</a> · <a href="{base}/replay.json">Replay evidence</a>'
        page += "</details>"
    for failed in study.glob("*/D/*/failure.txt"):
        page += f"<p>Excluded attempt · {escape(str(failed.relative_to(study)))} · {escape(failed.read_text().splitlines()[-1][:200])}</p>"
    (out / "index.html").write_text(page + "</html>")
    return out / "index.html"
