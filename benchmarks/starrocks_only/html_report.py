"""Portable HTML and inline SVG for the direct-load benchmark. No external assets."""

from html import escape
import json
import statistics
from urllib.parse import quote


NAMES = {
    "query_time": "Hourly SQL",
    "explicit_daily": "Explicit daily table",
    "sync_rollup": "Synchronous rollup",
    "async_mv": "Scheduled MV",
}
PHASES = {
    "preload": "Preload",
    "initialize": "Initialize",
    "stabilize": "Stabilize",
    "warmup": "Warm-up",
    "ingest": "Ingest",
    "measure": "Mixed",
    "drain": "Drain",
    "verify": "Verify",
    "settled": "Settled",
}
STYLE = """
:root{--ink:#102d3e;--sub:#496575;--rule:#d7e1e4;--sea:#006e61;--paper:#f5f8f8;--blue:#365c91}
*{box-sizing:border-box}body{margin:0;color:var(--ink);background:var(--paper);
font:15px/1.55 "Avenir Next","Segoe UI",sans-serif;font-variant-numeric:tabular-nums}
main,.wrap{width:min(1180px,92vw);margin:auto}header{background:#112f42;color:#fff;border-bottom:5px solid #97deaf}
.wrap{padding:29px 0}header p{color:#c5dbe2;margin:5px 0 0}
h1,h2,h3{margin:0}h1,h2{font:normal clamp(2rem,4.5vw,3.4rem)/1.2 Georgia,serif;letter-spacing:-.03em}
h1{margin:16px 0 7px;overflow-wrap:anywhere}h2{font-size:28px;margin:33px 0 12px}
h3{font-size:16px;margin:14px 0 9px}p{color:var(--sub);max-width:95ch;margin:6px 0 14px}
a{color:var(--sea);text-underline-offset:3px;text-decoration-thickness:1px}a:hover{text-decoration-thickness:2px}
header small{display:block;color:#a7eabf;font:600 12px ui-monospace,monospace;text-transform:uppercase;letter-spacing:1.4px}
nav,footer,.legend{display:flex;flex-wrap:wrap;align-items:center;gap:10px 19px}
nav{padding:17px 0;border-bottom:1px solid var(--rule);font-weight:600}
.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:20px;margin-top:15px}
.plot,.scroll,details{border:1px solid var(--rule);background:#fff}
.plot{padding:15px 20px;min-width:0}.plot h3{margin:0 0 12px}
.bars{display:grid;grid-template-columns:minmax(125px,1fr) 1.6fr auto;align-items:center;gap:12px;font-size:14px}
.track{height:13px;background:#e9f0f1}.track i{display:block;background:var(--sea);height:100%}.track i.base{background:var(--blue)}
.bars b{text-align:right}.scroll{overflow:auto}table{width:100%;border-collapse:collapse;text-align:right;white-space:nowrap;font-size:14px}
th,td{padding:11px 13px;border-bottom:1px solid var(--rule)}
th{font-size:11px;text-transform:uppercase;letter-spacing:.5px;color:#345563;background:#e8eff1}
th:first-child,td:first-child{text-align:left}tr:last-child td{border:none}tr:hover td{background:#f5faf9}
.bad,.ok{font-weight:600}.bad{color:#a23818}.ok{color:#006957}.reason{white-space:normal;overflow-wrap:anywhere}
details{margin-top:14px;padding:12px 16px}summary{cursor:pointer;font-weight:600;overflow-wrap:anywhere}
pre{font:13px/1.5 ui-monospace,monospace;white-space:pre-wrap;overflow-wrap:anywhere;padding:12px;background:#f2f6f6}
svg{width:100%;display:block}.legend{font-size:12px;color:var(--sub)}
.legend i{display:inline-block;margin-right:6px;width:9px;height:9px;border-radius:50%}
footer{margin:32px 0 56px;padding-top:18px;border-top:1px solid var(--rule)}
@media(max-width:880px){.grid{grid-template-columns:1fr}.plot{padding:12px}.bars{gap:7px;font-size:13px}}
@media print{body{background:#fff}nav,footer{display:none}.scroll{overflow:visible}th,td{font-size:9px;padding:5px}
h2,h3{break-after:avoid}.plot,tr{break-inside:avoid}}
"""


def _n(value, scale=1):
    if value is None:
        return "—"
    num = value / scale
    return f"{num:,.2f}".rstrip("0").rstrip(".") if abs(num) >= 0.01 else f"{num:.3g}"


def _link(name, anchor=""):
    return f'<a href="config-{quote(name, safe="")}.html{anchor}">{NAMES[name]}</a>'


def _table(head, rows):
    th = "".join(f"<th>{escape(c)}</th>" for c in head)
    td = "".join(
        "<tr>"
        + "".join(
            f'<td class="{"reason" if k == "Reason" else ""}">{value}</td>'
            for k, value in zip(head, row, strict=True)
        )
        + "</tr>"
        for row in rows
    )
    if not td:
        return "<p>No observations available.</p>"
    return f'<div class="scroll"><table><thead><tr>{th}</tr></thead><tbody>{td}</tbody></table></div>'


def _median(rows, key):
    values = [r[key] for r in rows if r.get(key) is not None]
    return statistics.median(values) if values else None


def _bar(groups, title, metric, scale=1):
    values = {name: _median(rows, metric) for name, rows in groups.items()}
    high = max((v for v in values.values() if v), default=1)
    body = []
    for name, value in values.items():
        bar = "base" if name == "query_time" else ""
        body.append(
            _link(name)
            + f'<div class="track"><i class="{bar}" style="width:{100 * (value or 0) / high:.3f}%">'
            f"</i></div><b>{_n(value, scale)}</b>"
        )
    return f'<section class="plot"><h3>{title}</h3><div class="bars">{"".join(body)}</div></section>'


def _comparison(definition, entries, valid, pairs, blocks):
    groups = {
        name: [e for e in entries if e["selected"] and e["block"] in valid and e["variant"] == name]
        for name in definition["configs"]
    }
    body = "<h2>Read speed and write cost</h2>"
    if definition.get("mode"):
        body += "<p>Unranked validation. Open each configuration for timing, coverage and correctness evidence.</p>"
    elif valid:
        body += (
            "<p>Each bar shows the median trial value across complete matched blocks. "
            "Blue marks the hourly SQL baseline. Lower values are better on these four charts.</p>"
        )
        body += (
            '<div class="grid">'
            + "".join(
                [
                    _bar(groups, "Mixed query p95 · ms", "measure_query_p95_ms"),
                    _bar(groups, "Settled query p95 · ms", "settled_query_p95_ms"),
                    _bar(
                        groups, "Ingest CPU · seconds per million observations", "ingest_cpu_s_per_million"
                    ),
                    _bar(
                        groups,
                        "Daily visibility p95 · seconds from observation",
                        "measure_probe_p95_ms",
                        1000,
                    ),
                ]
            )
            + "</div>"
        )
        changes = []
        budgets = []
        for name, rows in groups.items():
            matched = [p for p in pairs if p["variant"] == name]
            changes.append(
                [
                    _link(name),
                    _n(_median(rows, "measure_qps")),
                    _n(_median(rows, "measure_query_p50_ms")),
                    _n(_median(rows, "measure_query_p99_ms")),
                    _n(_median(matched, "difference_ms")),
                    _n(_median(matched, "difference_pct")),
                    _n(_median(matched, "hourly_regression_ms")),
                ]
            )
            p95 = [r["measure_probe_p95_ms"] for r in rows if r.get("measure_probe_p95_ms") is not None]
            budgets.append(
                [
                    _link(name),
                    _n(_median(rows, "measure_hourly_probe_p95_ms"), 1000),
                    _n(_median(rows, "measure_probe_p95_ms"), 1000),
                    _n(_median(rows, "measure_daily_release_p95_ms"), 1000),
                    *[
                        f"{sum(v <= ms for v in p95)} / {len(rows)}" if len(p95) == len(rows) else "—"
                        for ms in (15000, 30000, 60000)
                    ],
                ]
            )
        body += "<h2>Mixed reads relative to hourly SQL</h2>"
        body += _table(
            [
                "Strategy",
                "Queries/s",
                "p50 ms",
                "p99 ms",
                "Query p95 Δ ms",
                "Query p95 Δ %",
                "Hourly visibility p95 Δ ms",
            ],
            changes,
        )
        body += (
            "<p>Each delta subtracts the same block’s baseline before taking the median. "
            "A negative delta means a shorter wait. Hourly visibility measures the effect on existing reads.</p>"
        )
        body += "<h2>Freshness budgets</h2>"
        body += _table(
            ["Strategy", "Hourly p95 s", "Daily p95 s", "From release p95 s", "≤15 s", "≤30 s", "≤60 s"],
            budgets,
        )
        body += (
            "<p>Hourly and daily clocks begin at the scheduled observation. The release clock excludes the batch wait. "
            "Budget columns count blocks whose daily observation p95 meets each threshold.</p>"
        )
        body += "<h2>Preparing and storing history</h2>"
        body += _table(
            [
                "Strategy",
                "Startup s",
                "Preload s",
                "Initialize s",
                "Stabilize s",
                "Drain s",
                "Hourly MiB",
                "Daily MiB",
                "Client CPU s",
            ],
            [
                [
                    _link(name),
                    *[
                        _n(_median(rows, k), scale)
                        for k, scale in (
                            ("startup_s", 1),
                            ("preload_duration_s", 1),
                            ("initialize_duration_s", 1),
                            ("stabilize_duration_s", 1),
                            ("drain_s", 1),
                            ("hourly_bytes", 2**20),
                            ("daily_bytes", 2**20),
                            ("client_cpu_s", 1),
                        )
                    ],
                ]
                for name, rows in groups.items()
            ],
        )
        body += (
            "<p>History preparation took "
            + _n(definition.get("prepare_s"))
            + " s once for this study. Restore and initialization repeat for each fresh database. "
            "Additional daily storage includes a rollup index where applicable.</p>"
        )
        seed_count = definition.get("sizing", {}).get("seed_events")
        preload = _median(groups[definition["baseline"]], "preload_duration_s")
        if ref := definition.get("snapshot"):
            action = "Cache lookup" if ref["reused"] else "First build"
            body += (
                f"<p>Verified hourly snapshot · {action} took {_n(ref['prepare_s'])} s. "
                f"The original build took {_n(ref['build_s'])} s including full verification. "
                "Startup includes launching each private copy. Preload includes only additional loads. "
                "Initialization checks every newly built daily result. "
                "Changed days are rechecked after live traffic.</p>"
            )
        elif seed_count and preload is not None:
            rate = definition["configs"][definition["baseline"]]["live"]["observations_per_s"]
            paced = seed_count / rate
            body += (
                f"<p>At {_n(rate)} observations/s, paced history replay would take {_n(paced)} s. "
                f"The baseline bulk restore took {_n(preload)} s, a difference of {_n(paced - preload)} s "
                "per trial against this theoretical replay time. Preparation is separate.</p>"
            )
    else:
        body += '<p class="bad">No complete matched blocks. Check the exclusions and individual attempts before retrying.</p>'
    body += "<h2>Matched blocks</h2>"
    body += _table(
        ["Block", "Decision", "Reason"],
        [
            [
                b["block"],
                '<span class="ok">Included</span>'
                if b["block"] in valid
                else '<span class="bad">Excluded</span>',
                escape(b.get("reason") or ""),
            ]
            for b in blocks
        ],
    )
    if pairs:
        body += "<details><summary>Per-block changes from baseline</summary>"
        body += (
            _table(
                ["Configuration", "Block", "Query Δ ms", "Query Δ %", "Hourly Δ ms"],
                [
                    [
                        _link(p["variant"]),
                        p["block"],
                        _n(p["difference_ms"]),
                        _n(p["difference_pct"]),
                        _n(p["hourly_regression_ms"]),
                    ]
                    for p in pairs
                ],
            )
            + "</details>"
        )
    return body


def _chart(points, title, signals, *, rate=False, scale=1):
    """Draw per-phase lines, breaking at phase boundaries and missing samples."""
    colors = ("#007467", "#bd541d")
    curves = []
    for (key, label), color in zip(signals, colors):
        line, prev = [], None
        for p in points:
            if prev and (p["phase"] != prev["phase"] or key not in prev or key not in p):
                if len(line) > 1:
                    curves.append((color, line))
                line = []
            if key in p:
                if not rate:
                    line.append((p["elapsed_ms"], p[key] / scale))
                elif (
                    prev
                    and key in prev
                    and p["phase"] == prev["phase"]
                    and p["elapsed_ms"] > prev["elapsed_ms"]
                ):
                    speed = (p[key] - prev[key]) * 1000 / (p["elapsed_ms"] - prev["elapsed_ms"]) / scale
                    if speed >= 0:
                        if not line:
                            line.append((prev["elapsed_ms"], speed))
                        line.append((p["elapsed_ms"], speed))
            prev = p
        if len(line) > 1:
            curves.append((color, line))
    if not curves:
        return ""
    peak = max(v for _, line in curves for _, v in line)
    start, end = points[0]["elapsed_ms"], points[-1]["elapsed_ms"]

    def x(t):
        return 64 + 434 * (t - start) / max(1, end - start)

    def y(v):
        return 155 - 116 * v / (peak or 1)

    svg = []
    for v in [0, peak / 2, peak] if peak else [0]:
        svg.append(
            f'<path d="M64,{y(v)}H498" stroke="#d0dbe0"/>'
            f'<text x="57" y="{y(v) + 4}" text-anchor="end">{_n(v)}</text>'
        )
    for p in points:
        if p["boundary"] == "start":
            xx = x(p["elapsed_ms"])
            svg.append(f'<path d="M{xx:.1f},30V155" stroke="#73909a" stroke-dasharray="3 3"/>')
            if p["phase"] in ("ingest", "measure", "settled"):
                svg.append(f'<text x="{xx + 3:.1f}" y="20">{PHASES[p["phase"]]}</text>')
    for color, line in curves:
        coords = " ".join(f"{x(t):.1f},{y(v):.1f}" for t, v in line)
        svg.append(f'<polyline fill="none" points="{coords}" stroke="{color}" stroke-width="2"/>')
    for i in range(5):
        t = start + (end - start) * i / 4
        svg.append(f'<text x="{x(t):.1f}" y="178" text-anchor="middle">{t / 1000:.1f}s</text>')
    legend = "".join(
        f'<span><i style="background:{color}"></i>{label}</span>'
        for (_, label), color in zip(signals, colors)
    )
    return (
        f'<section class="plot"><h3>{title}</h3><div class="legend">{legend}</div>'
        f'<svg role="img" aria-label="{title}" viewBox="0 0 530 192" font-size="11" fill="#47616f">'
        + "".join(svg)
        + "</svg></section>"
    )


def _plots(samples):
    points = [
        p for p in samples if p["phase"] in ("warmup", "ingest", "measure", "drain", "verify", "settled")
    ]
    return "".join(
        [
            _chart(points, "CPU · cores", [("fe_cpu_s", "FE"), ("be_cpu_s", "BE")], rate=True),
            _chart(
                points, "Resident memory · MiB", [("fe_memory", "FE"), ("be_memory", "BE")], scale=2**20
            ),
            _chart(
                points,
                "Disk traffic · MiB/s",
                [("flush_bytes", "Flush"), ("compaction_bytes", "Compaction")],
                rate=True,
                scale=2**20,
            ),
            _chart(points, "Disk usage · MiB", [("disk_bytes", "Data stored")], scale=2**20),
            _chart(points, "Read traffic · MiB/s", [("scan_bytes", "Scanned")], rate=True, scale=2**20),
            _chart(
                points, "Read volume · thousand rows/s", [("scan_rows", "Scanned")], rate=True, scale=1000
            ),
        ]
    )


def _attempts(entries):
    rows = []
    for r in entries:
        anchor = f"#b{r['block']}-a{r['attempt']}" if "attempt" in r else ""
        state = (
            '<b class="ok">Selected</b>' if r["selected"] else f'<b class="bad">{escape(r["status"])}</b>'
        )
        rows.append(
            [
                _link(r["variant"], anchor),
                r["block"],
                r.get("attempt", "—"),
                state,
                _n(r.get("measure_query_p95_ms")),
                _n(r.get("settled_query_p95_ms")),
                escape(r.get("reason") or ""),
            ]
        )
    return (
        "<h2>Attempt history</h2><p>Only selected attempts in complete blocks contribute to comparisons.</p>"
        + _table(
            ["Configuration", "Block", "Attempt", "State", "Mixed p95 ms", "Settled p95 ms", "Reason"], rows
        )
    )


def _metrics(subset, headers, fields, condition):
    return _table(
        ["Phase", *headers],
        [
            [PHASES[p["phase"]], *[_n(p.get(k), scale) for k, scale in fields]]
            for p in subset
            if condition in p
        ],
    )


def _dashboard(path, phase):
    import math

    file = path / "grafana" / (phase + ".json")
    if file.is_file():
        for panel, group in json.loads(file.read_text()).items():
            for series in group:
                tags = series["metric"]
                label = (
                    tags.get("component")
                    or tags.get("type")
                    or tags.get("quantile")
                    or tags.get("job")
                    or ""
                )
                values = [float(v) for _, v in series["values"] if math.isfinite(float(v))]
                if values:
                    yield (panel + " " + label).strip(), values


def _details(output, row, phases, coverage, timelines):
    variant, block, attempt = row["variant"], row["block"], row["attempt"]
    ref = f"../../attempts/{block}/{variant}/{attempt}"
    path = output.parent.parent / "attempts" / str(block) / variant / str(attempt)

    def matches(item):
        return (item["variant"], item["block"], item["attempt"]) == (variant, block, attempt)

    subset = [p for p in phases if matches(p)]
    checks = [r for r in coverage if matches(r)]
    body = f'<h2 id="b{block}-a{attempt}">Block {block} · Attempt {attempt}</h2>'
    links = [
        f'<a href="{ref}/{file}">{name}</a>'
        for file, name in (
            ("manifest.json", "Manifest"),
            ("verification.json", "Verification"),
            ("loads.jsonl", "Receipts"),
            ("queries.jsonl", "Queries"),
            ("probes.jsonl", "Visibility probes"),
            ("metrics/raw/", "Raw metrics"),
            ("grafana/", "Dashboard snapshots"),
        )
        if (path / file).exists()
    ]
    if links:
        body += "<p>" + " · ".join(links) + "</p>"
    if not subset:
        return body + "<p>No complete measurements for this attempt.</p>"
    body += "<h3>Client readings</h3>"
    body += _metrics(
        subset,
        [
            "Reads",
            "Missed",
            "Errors",
            "Queries/s",
            "Peak overlap",
            "p50 ms",
            "p95 ms",
            "p99 ms",
            "Queue p95 ms",
            "Total p95 ms",
        ],
        [
            (key, 1)
            for key in (
                "successes",
                "misses",
                "errors",
                "qps",
                "peak_concurrency",
                "query_p50_ms",
                "query_p95_ms",
                "query_p99_ms",
                "queue_p95_ms",
                "total_p95_ms",
            )
        ],
        "requests",
    )
    body += (
        "<p>Total includes scheduling delay. Overlap counts requests in flight at the same time. "
        "Each profile mean uses the available samples from that phase.</p>"
    )
    body += _table(
        [
            "Phase",
            "Physical scan",
            "Mean rows returned",
            "Mean rows scanned",
            "Mean scan KiB",
            "Mean CPU ms",
        ],
        [
            [
                PHASES[p["phase"]],
                escape(p.get("scans") or "—"),
                _n(p.get("mean_rows")),
                _n(p.get("mean_scan_rows")),
                _n(p.get("mean_scan_bytes"), 1024),
                _n(p.get("mean_cpu_ns"), 1e6),
            ]
            for p in subset
            if "requests" in p
        ],
    )
    body += "<h3>Visibility p95 · seconds</h3>"
    body += _metrics(
        subset,
        [
            "Probes",
            "Observation → hour",
            "Observation → day",
            "Release → hour",
            "Release → day",
            "One side visible",
        ],
        [
            ("probes", 1),
            ("hourly_probe_p95_ms", 1000),
            ("probe_p95_ms", 1000),
            ("hourly_release_p95_ms", 1000),
            ("daily_release_p95_ms", 1000),
            ("one_side_visible_p95_ms", 1000),
        ],
        "probe_p95_ms",
    )
    body += "<h3>Stream Load</h3>"
    body += _metrics(
        subset,
        [
            "Requests",
            "Logical/s",
            "Rows/s",
            "MiB/s",
            "Hourly p95 ms",
            "Daily p95 ms",
            "Max queue",
            "Hourly queue p95 ms",
            "Daily queue p95 ms",
        ],
        [
            ("load_count", 1),
            ("observations_s", 1),
            ("load_rows_s", 1),
            ("load_bytes_s", 2**20),
            ("hourly_load_p95_ms", 1),
            ("daily_load_p95_ms", 1),
            ("peak_queue", 1),
            ("hourly_queue_p95_ms", 1),
            ("daily_queue_p95_ms", 1),
        ],
        "load_count",
    )
    body += (
        "<p>The explicit table writes the same observations twice. Rows and bytes include both writes. "
        "Logical rate counts those observations once. Batches are grouped by their scheduled input phase.</p>"
    )
    body += "<h3>Phase costs</h3>"
    body += (
        f"<p>Python client CPU · {_n(row.get('client_cpu_s'))} s. "
        f"Child processes used {_n(row.get('child_user_cpu_s'))} s of user CPU. "
        "FE and BE counters below measure only the StarRocks processes.</p>"
    )
    body += _metrics(
        subset,
        [
            "Time s",
            "FE CPU s",
            "BE CPU s",
            "CPU s / 1M",
            "Peak FE MiB",
            "Peak BE MiB",
            "Compaction MiB",
            "Max score",
            "Peak disk MiB",
        ],
        [
            ("duration_s", 1),
            ("fe_cpu_s", 1),
            ("be_cpu_s", 1),
            ("cpu_s_per_million", 1),
            ("peak_fe_memory", 2**20),
            ("peak_be_memory", 2**20),
            ("compaction_bytes", 2**20),
            ("peak_score", 1),
            ("peak_disk_bytes", 2**20),
        ],
        "duration_s",
    )
    body += "<h3>Storage and refresh activity</h3>"
    body += _table(
        ["Hourly MiB", "Daily MiB", "Total MiB", "Refresh runs", "Failed refreshes", "Refresh p95 s"],
        [
            [
                _n(row.get(k), scale)
                for k, scale in (
                    ("hourly_bytes", 2**20),
                    ("daily_bytes", 2**20),
                    ("total_bytes", 2**20),
                    ("refreshes", 1),
                    ("failed_refreshes", 1),
                    ("refresh_p95_s", 1),
                )
            ]
        ],
    )
    body += "<p>Storage counters may lag. A dash marks unavailable data.</p>"
    if row.get("dashboard_samples"):
        body += "<h3>Grafana · archived observations</h3>"
        body += _table(
            ["Phase", "Dashboard series", "Samples", "Minimum", "Mean", "Maximum"],
            [
                [
                    PHASES[p["phase"]],
                    escape(panel),
                    _n(len(values)),
                    _n(min(values)),
                    _n(sum(values) / len(values)),
                    _n(max(values)),
                ]
                for p in subset
                if p["phase"] in ("ingest", "measure", "settled")
                for panel, values in _dashboard(path, p["phase"])
            ],
        )
        body += '<p>CPU in cores, memory and storage in bytes, throughput per second. <a href="grafana.csv">All dashboard observations</a></p>'
    plots = _plots(timelines[(block, variant, attempt)])
    if plots:
        body += (
            "<h3>Live workload through settled replay</h3><p>Elapsed time from recorder start. Dotted lines "
            "mark phase boundaries. Rates use changes between local counter samples.</p>"
            f'<div class="grid">{plots}</div>'
        )
    body += (
        "<details><summary>Local coverage and dashboard export</summary>"
        f"<p>Archived dashboard points · {_n(row.get('dashboard_samples'))}. Missing dashboard data stays "
        "unavailable. The local series below drive the measurements.</p>"
    )
    body += (
        _table(
            ["Source", "Phase", "Observed", "Expected", "Max gap s", "Boundaries", "Coverage"],
            [
                [
                    escape(c["source"]),
                    PHASES[c["phase"]],
                    c["observed"],
                    c["expected"],
                    _n(c["max_gap_s"]),
                    "Yes" if c["boundaries"] else "No",
                    '<b class="ok">Pass</b>' if c["ok"] else '<b class="bad">Fail</b>',
                ]
                for c in checks
            ],
        )
        + "</details>"
    )
    profiles = sorted((path / "profiles").glob("*.txt"))
    if profiles:
        body += "<details><summary>Query plans and sampled execution profiles</summary>"
        for profile in profiles:
            body += f'<a href="{ref}/profiles/{quote(profile.name)}">{escape(profile.name)}</a> · '
        body += "</details>"
    return body


def render(output, definition, entries, valid, pairs, blocks, phases, coverage, timelines):
    names = definition["configs"]
    study = escape(definition["study"])
    sizing = definition.get("sizing", {})
    for name in [None, *names]:
        cfg = names[name or definition["baseline"]]
        title = NAMES[name] if name else study
        if definition.get("mode"):
            title = escape(definition["mode"]) + " · " + title
        intro = study if name else "Daily usage under concurrent reads and writes"
        links = ["<b>Comparison</b>" if not name else '<a href="comparison.html">Comparison</a>']
        links.extend(_link(k) if k != name else f"<b>{NAMES[k]}</b>" for k in names)
        here = [e for e in entries if name is None or e["variant"] == name]
        summary = _table(
            [
                "History",
                "Hourly seed rows",
                "Live observations",
                "Read range",
                "SQL clients",
                "Target QPS",
                "StarRocks",
                "Matched blocks",
            ],
            [
                [
                    f"{cfg['history']['days']} days",
                    _n(sizing.get("hourly_rows")),
                    _n(sizing.get("live_events")),
                    f"{cfg['reads']['days']} days",
                    cfg["reads"]["clients"],
                    cfg["reads"]["qps"],
                    f"{cfg['starrocks']['cpus']} CPU · {cfg['starrocks']['memory_gib']} GiB",
                    f"{len(valid)} / {cfg['blocks']}",
                ]
            ],
        )
        body = "<h2>Study conditions</h2>" + summary
        if name:
            sql = definition.get("sql", {}).get(name, {})
            ddl = definition.get("ddl", {}).get(name, {})
            body += (
                "<details><summary>Configuration and SQL</summary>"
                f"<pre>{escape(json.dumps(cfg, indent=2, sort_keys=True))}</pre>"
            )
            for statement, text in {**ddl, **sql}.items():
                body += f"<h3>{escape(statement)}</h3><pre>{escape(text)}</pre>"
            body += "</details>" + _attempts(here)
            for r in here:
                if "attempt" in r:
                    body += _details(output, r, phases, coverage, timelines)
        else:
            body += _comparison(definition, here, valid, pairs, blocks) + _attempts(here)
        warning = "<p>One block gives a directional observation only.</p>" if len(valid) == 1 else ""
        filename = f"config-{name}.html" if name else "comparison.html"
        (output / filename).write_text(
            f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">
<title>{title} · StarRocks history</title><style>{STYLE}</style></head><body>
<header><div class="wrap"><small>StarRocks &nbsp; / &nbsp; Experiment 02 · Direct loads</small>
<h1>{title}</h1><p>{intro}</p></div></header>
<main><nav>{"".join(links)}</nav>{body}<h2>Interpretation</h2>{warning}
<p>Mixed reads run while new data arrives. Settled reads repeat the same trace after both grains reconcile.
Percentiles use nearest rank. Treat p99 from fewer than 100 requests as sparse. A dash indicates unavailable data.
A fixed load cannot establish maximum throughput.</p>
<footer><a href="summary.csv">Attempts</a><a href="pairs.csv">Paired changes</a><a href="blocks.csv">Eligibility</a>
<a href="phase_metrics.csv">Phase metrics</a><a href="load_batches.csv">Load batches</a>
<a href="coverage.csv">Coverage</a><a href="grafana.csv">Dashboard data</a>
<a href="../../resolved.json">Study definition</a></footer></main></body></html>""",
            encoding="utf-8",
        )
