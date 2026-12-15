"""Self-contained six-layout review and checksummed raw evidence."""

from collections import defaultdict
from html import escape
import json
import re
from statistics import mean

from . import archive, layouts, matrix_queries as queries, matrix_runner, recording, report, stream_load


LABELS = {
    "A": "Daily rollup",
    "B": "Daily + monthly",
    "C": "Weekly rollup",
    "D": "Weekly + monthly",
    "E": "Weekly + weekly",
    "F": "Weekly hourly only",
}
FAMILY_NAMES = {
    "H24": "24 hours",
    "H168": "7 days",
    "D30": "30 days",
    "D365": "365 days",
    "M3": "3 months",
    "M12": "12 months",
}


def _stats(code, family, items, window):
    stats = report._reads(items, None)
    profiles = [q for q in items if "tablets" in q]
    return dict(
        code=code,
        family=family,
        window=window,
        profiles=len(profiles),
        tablets=mean(q["tablets"] for q in profiles) if profiles else None,
        **stats,
    )


def _check_window(folder, cfg, trace, code, window):
    path = folder / f"window-{window}"
    rows = list(archive.records(path / "queries.jsonl"))
    if len(rows) != len(trace) or list(archive.records(path / "trace.jsonl")) != trace:
        raise ValueError("Frozen arrival trace changed")
    if not recording.coverage(path, cfg, scored={"measure": "mixed_s"})["ok"]:
        raise ValueError("Incomplete metric coverage")
    stream_load.check_receipts(
        archive.read(path / "live.json")["loads"], archive.records(path / "loads.jsonl")
    )
    probes = list(archive.records(path / "probes.jsonl"))
    if len(probes) != 120 or len({p["meter"] for p in probes}) != 120:
        raise ValueError("Missing visibility evidence")
    scans = set()
    for row, slot in zip(rows, trace, strict=True):
        if row["sequence"] != slot["sequence"] or row["params"] != slot["params"] or row.get("error"):
            raise ValueError("Invalid scheduled query")
        family = row["params"]["family"]
        if not row["missed"] and row["rows"] != queries.FAMILIES[family][1]:
            raise ValueError("Invalid result shape")
        if "profile_file" in row:
            text = (path / row["profile_file"]).read_text()
            strategy = "query_time" if family.startswith("H") else cfg["strategy"]
            layouts.check_profile(text, dict(strategy=strategy))
            tablets = re.findall(r" - TabletCount: (\d+)\b", text)
            if not tablets:
                raise ValueError("Missing tablet count")
            row["tablets"] = sum(map(int, tablets))
            scans.add(family)
    if set(queries.FAMILIES) != scans:
        raise ValueError("Missing query family scan")
    panels = [dict(code=code, window=window, **p) for p in report._grafana(path) if p["phase"] == "measure"]
    if cfg["grafana"] and (
        len({p["panel"] for p in panels}) != 12
        or any(float(p["value"]) != 1 for p in panels if p["panel"] == "Scrape health")
    ):
        raise ValueError("Grafana coverage missing")
    return rows, panels


def verify(study):
    d = archive.read(study / "matrix.json")
    arms = archive.read(study / "results.json")
    if set(arms) != set(matrix_runner.CASES) or len({a["verified"] for a in arms.values()}) != 1:
        raise ValueError("Need all six matching trials")
    stats = []
    panels = []
    for code, arm in sorted(arms.items()):
        folder = study / arm["path"]
        if folder.resolve().parent != (study / code).resolve() or not folder.name.isdigit():
            raise ValueError("Invalid attempt path")
        if (
            archive.files(folder) != archive.read(folder / "checksums.json")
            or archive.read(folder / "result.json") != arm
        ):
            raise ValueError(f"Evidence mismatch in {code}")
        mode, base, _ = d["cases"][code]
        cfg = d["config"] | dict(strategy=mode)
        env = archive.read(folder / "environment.json")
        proof = archive.read(folder / "verification.json")
        if (
            arm["image"] != d["images"][base]
            or env["inventory"]["image"] != arm["image"]
            or env["limits"] != cfg["starrocks"]
            or len(proof["checks"]) != 18
            or proof["events"] != d["seed_events"] + d["live"]["event_count"]
            or archive.fingerprint([proof["days"], proof["checks"]]) != arm["verified"]
        ):
            raise ValueError("Incorrect verification evidence")
        if mode == "explicit_daily":
            stream_load.check_receipts(
                archive.read(folder / "preload.json")["loads"], archive.records(folder / "loads.jsonl")
            )
        all_rows = defaultdict(list)
        for i, trace in enumerate(d["traces"], 1):
            rows, points = _check_window(folder, cfg, trace, code, i)
            panels.extend(points)
            for family in queries.FAMILIES:
                subset = [q for q in rows if q["params"]["family"] == family]
                stats.append(_stats(code, family, subset, i))
                all_rows[family].extend(subset)
        for family, items in all_rows.items():
            stats.append(_stats(code, family, items, "both"))
    return d, arms, stats, panels


def _table(head, rows):
    return (
        '<div class="wide"><table><thead><tr>'
        + "".join(f"<th>{h}</th>" for h in head)
        + "</tr></thead><tbody>"
        + "".join("<tr>" + "".join(f"<td>{v}</td>" for v in row) + "</tr>" for row in rows)
        + "</tbody></table></div>"
    )


def _spark(series):
    hi = max(series + [0.01])
    pts = " ".join(
        f"{1 + i * 98 / max(1, len(series) - 1):.2f},{23 - v * 21 / hi:.2f}" for i, v in enumerate(series)
    )
    return f'<svg width="100" height="24" viewBox="0 0 100 24"><polyline fill="none" stroke="#087163" stroke-width="1.6" points="{pts}"/></svg>'


def _dashboard(panels, code):
    lines = []
    for name, scale in (("CPU usage by process", 1), ("Resident memory", 2**30), ("Bytes scanned", 2**20)):
        row = [
            {
                "CPU usage by process": "CPU cores",
                "Resident memory": "RSS GiB",
                "Bytes scanned": "Scan MiB/s",
            }[name]
        ]
        for window in (1, 2):
            series = defaultdict(float)
            for p in panels:
                if p["code"] == code and p["window"] == window and p["panel"] == name:
                    series[p["time_s"]] += float(p["value"]) / scale
            vals = [series[k] for k in sorted(series)]
            if not vals:
                return ""
            row.extend([_spark(vals), f"{mean(vals):.2f}", f"{max(vals):.2f}"])
        lines.append(row)
    return _table(["Grafana", "Window 1", "Mean", "Peak", "Window 2", "Mean", "Peak"], lines)


def render(study):
    d, arms, stats, panels = verify(study)
    out = study / "report"
    out.mkdir(exist_ok=True)
    for name, rows in (
        ("queries", stats),
        ("grafana", panels),
        ("windows", [dict(code=c, **r) for c, a in arms.items() for r in a["steps"]]),
    ):
        temp = out / (name + ".tmp")
        report._csv(temp, rows)
        temp.replace(out / (name + ".csv"))
    cfg = d["config"]
    idx = {(s["code"], s["family"], s["window"]): s for s in stats}

    def val(c, f, key="query_p95_ms", window="both"):
        return idx[c, f, window][key]

    def label(c):
        return f'<a href="#case-{c}">{c} · {LABELS[c]}</a>'

    def pair(c, key, scale=1):
        return " / ".join(f"{s[key] / scale:,.2f}" for s in arms[c]["steps"])

    def heat(c, f):
        v = val(c, f)
        lo = min(val(k, f) for k in LABELS)
        return f"<b>{v:,.1f}</b>" if v == lo else f"{v:,.1f}"

    total = sum(r["requests"] for r in stats if r["window"] == "both")
    misses = sum(r["misses"] for r in stats if r["window"] == "both")
    page = """<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Usage under load · Six layouts</title>
<style>
*{box-sizing:border-box}body{margin:auto;max-width:1100px;padding:3rem 4%;color:#153644;font:16px/1.58 system-ui;background:#fbfcfa;border-top:7px solid #007565}
h1,h2{font:normal clamp(2.1rem,5vw,3.25rem)/1.08 Georgia,serif;letter-spacing:-.03em;margin:15px 0}h2{font-size:1.94rem}
h3{font-size:1.15rem}section{margin-top:31px;padding-top:14px;border-top:1px solid #bacdca}b,a,small{color:#076b5b}small{letter-spacing:.12em;font-weight:700}
p{max-width:83ch}nav{display:flex;flex-wrap:wrap;gap:8px 20px}nav a{font-weight:650}aside{border-left:3px solid #007565;background:#e1f2ed;padding:15px 22px;margin:20px 0}
table{width:100%;font-size:.91rem;border-collapse:collapse;text-align:right;font-variant-numeric:tabular-nums}.wide{overflow:auto}
th,td{padding:10px 8px;white-space:nowrap;border-bottom:1px solid #dce6e4}th{background:#183944;color:#fff;font-size:.82rem}
th:first-child,td:first-child{text-align:left}tr:nth-child(even){background:#eef4f2}td b{color:#054c40;background:#cff1df;padding:4px}a{text-underline-offset:3px}
summary{cursor:pointer;color:#0a6659;font-weight:700;padding:10px 0}details{margin:7px 0}details:target{outline:2px solid #359788}
svg{vertical-align:middle}.bar{display:grid;grid-template-columns:160px 1fr 90px;align-items:center;gap:12px;margin:10px 0}
.rail{height:12px;background:#e5ecea}.rail div{height:100%;background:#087566}.bar span:last-child{text-align:right;font-variant-numeric:tabular-nums}
select{font:inherit;padding:6px;border:1px solid #94b5b1;color:#153644;background:white;margin:2px}
@media(max-width:620px){body{padding-top:20px}th,td{font-size:13px;padding:7px}.bar{grid-template-columns:126px 1fr 66px;font-size:12px;gap:6px}}
</style>
<small>STARROCKS &nbsp; / &nbsp; SIX LAYOUTS</small><h1>Hourly, daily and monthly usage</h1>
<nav><a href="#latency">Read latency</a><a href="#explore">Compare</a><a href="#cost">Write cost</a><a href="#cases">Per-layout Grafana</a><a href="#checks">Verification</a></nav>"""
    page += f"""<p>One FE and one BE sharing {cfg["starrocks"]["cpus"]} CPUs and {cfg["starrocks"]["memory_gib"]} GiB · {cfg["live"]["observations_per_s"]:,} observations/s · 8 reads/s · {cfg["reads"]["clients"]} clients. Each layout ran the same two 90-second mixes. A and B were remeasured alongside the new layouts.</p>"""
    page += _table(
        ["ID", "How daily totals are produced", "Hourly partitions", "Daily partitions"],
        [
            [
                label(c),
                {
                    "sync_rollup": "Synchronous rollup",
                    "explicit_daily": "Explicit writes",
                    "query_time": "Group hourly rows at read time",
                }[a],
                b,
                v or "No daily structure",
            ]
            for c, (a, b, v) in d["cases"].items()
        ],
    )
    page += """<section id="latency"><small>01 &nbsp; / &nbsp; CLIENT LATENCY</small><h2>p95 by result grain, in milliseconds</h2>
<p>Each row has the same query mix. First two columns return hourly buckets, next two return daily buckets, last two group by calendar month. Highlighted values are the lowest observed p95 in each column.</p>"""
    page += _table(
        ["Layout", "Hour · 24h", "Hour · 7d", "Day · 30d", "Day · 365d", "Month · 3m", "Month · 12m"],
        [[label(c)] + [heat(c, f) for f in queries.FAMILIES] for c in LABELS],
    )
    page += f"""<aside>For a year of daily rows, changing rollup partitions from days to weeks moved p95 from <b>{val("A", "D365"):.1f} to {val("C", "D365"):.1f} ms</b>. With weekly hourly partitions, grouping on demand took {val("F", "D365"):.1f} ms. Explicit monthly partitions took {val("D", "D365"):.1f} ms.</aside>"""
    page += """<p>Hourly windows end before the reserved live hour, so each selected key has 24 or 168 complete buckets. Daily and monthly windows include the live day. The last calendar month is partial. The six projected measures are additive and specific to each meter. All lookups filter one company, organization, user and meter.</p></section>"""
    page += (
        """<section id="explore"><small>02 &nbsp; / &nbsp; EXPLORE</small><h2>Compare one query at a time</h2>
<select aria-label="Query family" id="family">"""
        + "".join(
            f'<option value="{f}" {("selected" if f == "D365" else "")}>{g} rows · {FAMILY_NAMES[f]}</option>'
            for f, (g, n) in queries.FAMILIES.items()
        )
        + """</select>
<select aria-label="Metric" id="metric"><option value="query_p95_ms">Query p95 · ms</option><option value="query_p50_ms">p50 · ms</option><option value="query_p99_ms">p99 · ms</option><option value="total_p95_ms">Including queue p95 · ms</option><option value="tablets">Tablets per profile</option><option value="mean_scan_rows">Rows per profile</option></select><div id="chart"></div>"""
    )
    page += (
        "<script>const stats="
        + json.dumps([r for r in stats if r["window"] == "both"])
        + ",labels="
        + json.dumps(LABELS)
        + """;
function draw(){const metric=document.getElementById('metric').value;const points=stats.filter(s=>s.family===document.getElementById('family').value);const hi=Math.max(1,...points.map(s=>s[metric]));document.getElementById('chart').innerHTML=points.map(s=>`<div class="bar"><span>${s.code} · ${labels[s.code]}</span><div class="rail"><div style="width:${100*s[metric]/hi}%"></div></div><span>${s[metric]?.toLocaleString('en-US',{maximumFractionDigits:1})??'—'}</span></div>`).join('')}
document.querySelectorAll("select").forEach(x=>x.onchange=draw);draw()</script>"""
    )
    page += "<p>Expand a family for the two separate p95 readings. Combined percentiles use individual successful requests. Missed slots have no latency sample. Tablet and scan counters come from sampled profiles.</p>"
    for f, (g, n) in queries.FAMILIES.items():
        page += f"<details><summary>{g.title()} rows · {FAMILY_NAMES[f]}</summary>"
        page += _table(
            ["Case", "Window 1 p95", "Window 2 p95", "p50", "p99", "Missed", "Tablets", "Rows read"],
            [
                [
                    c,
                    *[f"{val(c, f, window=i):.1f}" for i in (1, 2)],
                    f"{val(c, f, 'query_p50_ms'):.1f}",
                    f"{val(c, f, 'query_p99_ms'):.1f}",
                    val(c, f, "misses"),
                    f"{val(c, f, 'tablets'):.1f}",
                    f"{val(c, f, 'mean_scan_rows'):,.0f}",
                ]
                for c in LABELS
            ],
        )
        page += "</details>"
    page += """</section><section id="cost"><small>03 &nbsp; / &nbsp; MIXED TRAFFIC</small><h2>CPU, storage and write latency</h2><p>Pairs follow window order. Average CPU is a percentage of the container cap. Batch times are medians to the last required HTTP receipt, including writer queueing. Freshness p95 includes the ten-second batching interval.</p>"""
    page += _table(
        ["Layout", "CPU %", "Batch ms", "Fresh s", "Hourly GiB", "Extra GiB", "Missed"],
        [
            [
                label(c),
                pair(c, "cpu_pct"),
                pair(c, "batch_ms"),
                pair(c, "daily_p95_s"),
                *[f"{a['storage'][k] / 2**30:.2f}" for k in ("hourly_bytes", "daily_bytes")],
                sum(r["missed"] for r in a["steps"]),
            ]
            for c, a in arms.items()
        ],
    )
    page += """</section><section id="cases"><small>04 &nbsp; / &nbsp; EVIDENCE</small><h2>Grafana and per-layout results</h2><p>Charts show dashboard samples in each mixed window. Each line uses its own scale. CPU rates use rolling windows, so they can differ from the recorder's boundary counters.</p>"""
    for c, a in arms.items():
        base = "../" + a["path"]
        page += f'<details id="case-{c}"><summary>{c} · {LABELS[c]}</summary>' + _dashboard(panels, c)
        page += f'<nav><a href="{base}/partitions.json">Partitions</a><a href="{base}/verification.json">Checks</a><a href="{base}/plans/D365-api_requests.txt">Annual plan</a><a href="{base}/result.json">Metrics</a></nav>'
        for i in (1, 2):
            root = base + f"/window-{i}"
            page += f'<p>Window {i} · <a href="{root}/queries.jsonl">Queries</a> · <a href="{root}/loads.jsonl">Writes</a> · <a href="{root}/probes.jsonl">Markers</a>'
            if cfg["grafana"]:
                page += f' · <a href="{root}/grafana/measure.json">Grafana</a>'
            page += "</p>"
        page += "</details>"
    page += """<script>function openCase(){let x=document.getElementById(location.hash.slice(1));if(x?.tagName==='DETAILS')x.open=true}window.addEventListener('hashchange',openCase);openCase()</script>"""
    page += f"""</section><section id="checks"><h2>Validation and limits</h2>
<p>{total:,} scheduled reads · {misses:,} missed slots · {len(panels):,} archived Grafana samples. Each layout reconciled {d["seed_events"] + d["live"]["event_count"]:,} observations. The runner verified image identity, load receipts, query shapes, physical scans, changes to each affected partition and settled totals for all 18 meter and query combinations against independently regrouped hourly results.</p>
<p>Weekly partitions are explicit UTC Monday-to-Monday ranges. The runner compared every seed date across both images. Each layout ran once in order {", ".join(d["order"])}. Consecutive windows share a database and caches. These measurements describe this workload and do not establish saturation or production capacity.</p>"""
    for failure in study.glob("*/*/failure.txt"):
        link = escape(str(failure.relative_to(study)))
        page += f'<p>Excluded · <a href="../{link}">{link}</a> · {escape(failure.read_text().strip().splitlines()[-1][:240])}</p>'
    page += '<nav><a href="queries.csv">Latency CSV</a><a href="windows.csv">Window CSV</a><a href="grafana.csv">Grafana CSV</a><a href="../matrix.json">Frozen inputs</a></nav></section></html>'
    (out / "index.html").write_text(page)
    return out / "index.html"
