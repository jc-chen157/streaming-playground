"""Self-contained offline study and configuration pages, rendered from verified attempts."""

import json
import statistics
from html import escape
from urllib.parse import quote


_STYLE = """
:root{--ink:#132f33;--dim:#4c6668;--accent:#006d63;--edge:#d4dfdc;--paper:#f8faf8}
*{box-sizing:border-box}
body{margin:0;background:var(--paper);color:var(--ink);font:15px/1.5 "Avenir Next",Verdana,sans-serif;
font-variant-numeric:tabular-nums}
header{color:white;background:#10363c;border-bottom:5px solid #9dd3ad}
main,.wrap{margin:auto;width:min(1160px,92vw)}
.wrap{padding:26px 0 29px}main{padding-bottom:64px}
a{color:var(--accent);text-decoration-thickness:1px;text-underline-offset:3px}
a:hover{text-decoration-thickness:2px}
h1,h2,h3,p{margin:0}
h1{font:normal clamp(33px,5vw,54px)/1.2 Georgia,serif;letter-spacing:-1.2px;margin:16px 0 8px;overflow-wrap:anywhere}
h2{font:normal 28px/1.2 Georgia,serif;margin:34px 0 10px}
h3{font-size:16px;margin:18px 0 10px}
p{color:var(--dim);max-width:92ch;margin:6px 0 14px}
header p{color:#d7e8e4;font-size:17px;margin:0}
.mast{color:#a8ddba;font:600 12px ui-monospace,monospace;text-transform:uppercase;letter-spacing:1.6px}
.meta,nav,footer,.legend{display:flex;flex-wrap:wrap;align-items:center;gap:9px 19px}
.meta{font-size:13px;color:#d5ebe5;margin-top:20px}
nav{padding:18px 0;border-bottom:1px solid var(--edge);font-weight:600}
nav a{overflow-wrap:anywhere}nav b{color:var(--ink)}
.scroll{overflow-x:auto;background:white;border:1px solid var(--edge)}
table{border-collapse:collapse;width:100%;text-align:right;font-size:14px}
th,td{padding:12px 14px;white-space:nowrap;border-bottom:1px solid var(--edge)}
th{text-transform:uppercase;font-size:11px;letter-spacing:.6px;background:#e8efec;color:#3c5a58}
td:first-child,th:first-child{text-align:left}tr:last-child td{border-bottom:none}
tr:hover td{background:#f0f7f3}.reason{text-align:left;white-space:normal;min-width:210px;overflow-wrap:anywhere}
.good,.bad{font-weight:600}.good{color:#006857}.bad{color:#a53119}
.chart{display:grid;grid-template-columns:minmax(140px,1fr) 3fr auto;gap:14px;align-items:center;
padding:20px 22px;background:white;border:1px solid var(--edge)}
.chart a{overflow-wrap:anywhere}.chart strong{text-align:right}
.track{height:18px;background:#edf2ef}.bar{height:100%;background:#067a6c}.baseline{background:#345577}
small,.legend{font-size:12px;color:var(--dim)}
details{margin-top:16px;border:1px solid var(--edge);background:white;padding:14px}
summary{font-weight:600;cursor:pointer;overflow-wrap:anywhere}summary:hover{color:var(--accent)}
pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#f1f5f3;padding:16px;font:13px/1.6 ui-monospace,monospace}
svg{width:100%;height:auto;display:block;min-width:530px}
.dot{display:inline-block;width:9px;height:9px;margin-right:5px;border-radius:50%}
footer{margin-top:36px;border-top:1px solid var(--edge);padding-top:16px;font-size:14px}
@media(max-width:600px){.chart{grid-template-columns:minmax(96px,1fr) 1fr auto;font-size:13px;padding:12px;gap:9px}}
@media print{.scroll{overflow:visible}th,td{font-size:9px;padding:4px}body{background:white}h2,h3{break-after:avoid}tr,svg{break-inside:avoid}nav,footer{display:none}}
"""
_METRICS = {"query_p95_ms": "Query p95", "query_p99_ms": "Query p99",
            "probe_p95_ms": "Visibility p95", "qps": "Query throughput"}
_PHASES = {"measure": "Mixed", "ingest": "Ingest", "settled": "Settled", "drain": "Drain",
           "verify": "Verify", "warmup": "Warm-up"}
_NAMES = {"query_time": "Query time", "sync_rollup": "Synchronous rollup",
          "flink_daily": "Flink daily", "async_mv": "Asynchronous MV"}
_COLORS = ("#00776b", "#a54e13", "#3e5ca0", "#8e3d75")


def _name(variant):
    return escape(_NAMES.get(variant, variant))


def _path(variant):
    return "config-" + quote(variant, safe="") + ".html"


def _config_link(variant):
    return f'<a href="{_path(variant)}">{_name(variant)}</a>'


def _number(value, signed=False, scale=1):
    if value is None:
        return "—"
    value /= scale
    sign = "+" if signed and value > 0 else ""
    return sign + (f"{value:,.2f}".rstrip("0").rstrip(".") if abs(value) >= .01 else f"{value:.3g}")


def _median(rows, key):
    values = [r[key] for r in rows if r.get(key) is not None]
    return statistics.median(values) if values else None


def _table(headings, rows):
    head = "".join(f"<th>{escape(h)}</th>" for h in headings)
    body = "".join("<tr>" + "".join(f'<td class="{"reason" if h == "Reason" else ""}">{v}</td>'
                                   for h, v in zip(headings, row, strict=True)) + "</tr>" for row in rows)
    return (f'<div class="scroll"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>'
            if body else "<p>No observations available.</p>")


def _chart(names, values, baseline, unit):
    peak = max((v for v in values if v is not None), default=0)
    bars = []
    for name, value in zip(names, values, strict=True):
        percent = 100 * value / peak if value and peak else 0
        cls = "bar baseline" if name == baseline else "bar"
        label = f"{_number(value)} {unit}" if value is not None else "—"
        bars.append(f'{_config_link(name)}<div class="track"><div class="{cls}" '
                    f'style="width:{percent:.4f}%"></div></div><strong>{label}</strong>')
    return '<div class="chart">' + "".join(bars) + "</div>"


def _timeline(series, signals, title, unit, *, rate=False, scale=1):
    """Separate paths by phase to avoid lines over gaps and counter resets."""
    curves, phases, keys = [], [], {}
    for phase, metrics in series.items():
        for index, (key, label) in enumerate(signals):
            pts = sorted(metrics.get(key, []))
            if rate:
                pts = [(t, (v - x) * 1000 / (t - s)) for (s, x), (t, v) in zip(pts, pts[1:])
                       if t > s and v >= x]
            if len(pts) >= 2:
                keys[label] = _COLORS[index]
                curves.append((_COLORS[index], pts))
                phases.append((pts[0][0], phase))
    if not curves:
        return ""
    first = min(pts[0][0] for _, pts in curves)
    last = max(pts[-1][0] for _, pts in curves)
    peak = max(v for _, pts in curves for _, v in pts)

    def x(t):
        return 78 + 788 * (t - first) / max(1, last - first)

    def y(v):
        return 157 - 115 * v / (peak or 1)

    svg = []
    for v in ([0, peak/2, peak] if peak else [0]):
        svg.append(f'<path d="M78,{y(v)}H866" stroke="#d5dfdb"/>'
                   f'<text x="70" y="{y(v)+4}" text-anchor="end">{_number(v, scale=scale)}</text>')
    for phase in dict.fromkeys(p for _, p in phases):
        t = min(t for t, p in phases if p == phase)
        svg.append(f'<path d="M{x(t):.1f} 34V157" stroke="#809a93" stroke-dasharray="3,4"/>')
    # Short verification and drain intervals may share a pixel. Only label phases that fit.
    starts = sorted((min(t for t, p in phases if p == phase), phase) for phase in set(p for _, p in phases))
    for (t, phase), (end, _) in zip(starts, starts[1:] + [(last, "")]):
        if x(end) - x(t) > 62:
            svg.append(f'<text x="{x(t)+4:.1f}" y="23">{escape(_PHASES.get(phase, phase))}</text>')
    for color, pts in curves:
        line = " ".join(f"{x(t):.1f},{y(v):.1f}" for t, v in pts)
        svg.append(f'<polyline fill="none" stroke="{color}" stroke-width="2.1" points="{line}"/>')
    for i in range(6):
        t = first + (last - first) * i / 5
        svg.append(f'<text x="{x(t):.1f}" y="181" text-anchor="middle">{t/1000:.1f}s</text>')
    legend = "".join(f'<span><i class="dot" style="background:{color}"></i>{label}</span>'
                     for label, color in keys.items())
    return (f'<h3>{title} · {unit}</h3><p class="legend">{legend}</p><div class="scroll">'
            f'<svg viewBox="0 0 900 198" role="img" aria-label="{title} by elapsed time" '
            f'font-size="12" fill="#48635f">{"".join(svg)}</svg></div>')


def _attempt_charts(series):
    components = (("starrocks", "StarRocks"), ("jobmanager", "JobManager"),
                  ("taskmanager", "TaskManager"), ("kafka", "Kafka"))
    cpu = [((src, "cpu_time"), name) for src, name in components]
    memory = [((src, "memory"), name) for src, name in components]
    lag = [(("pipeline", name), label) for name, label in
           (("flink_lag_offsets", "Flink input"), ("lag_offsets", "Hourly loader"),
            ("daily_lag_offsets", "Daily loader"))]
    return (_timeline(series, cpu, "CPU usage", "cores", rate=True)
            + _timeline(series, memory, "Memory", "MiB", scale=2**20)
            + _timeline(series, lag, "Backlog", "offsets"))


def _comparisons(definition, entries, pairs):
    baseline, metric = definition["baseline"], definition["metric"]
    unit = "q/s" if metric == "qps" else "ms"
    variants = list(definition["configs"])
    selected = [r for r in entries if r["selected"]]
    valid = {p["block"] for p in pairs if "reason" not in p} - {p["block"] for p in pairs if "reason" in p}
    grouped = {name: [r for r in selected if r["block"] in valid and r["variant"] == name] for name in variants}
    label = _METRICS[metric]
    direction = "Higher is better" if metric == "qps" else "Lower is better"
    body = f'<h2>{label} across configurations</h2>'
    if valid:
        count = "one complete block" if len(valid) == 1 else f"{len(valid)} complete blocks"
        body += (f'<p>Median of {count}. {direction}. '
                 f'The baseline is {_name(baseline)}.</p>')
        body += _chart(variants, [_median(rows, metric) for rows in grouped.values()], baseline, unit)
    else:
        body += ('<p class="bad">No complete matched blocks. Results remain inconclusive. '
                 'See the attempt history and exclusions below.</p>')
    if definition["factor"] == "daily_strategy" and not valid and selected:
        body += "<h3>Individual observations · unpaired</h3>"
        body += ("<p>These trials passed their own checks. Cross-trial checks excluded the block. "
                 "Values below are descriptive only.</p>")
        body += _table(["Config", "Block", "Mixed p95 ms", "Settled p95 ms", "Daily visibility p95 s", "Mixed CPU s"], [
            [_config_link(r["variant"]), r["block"], _number(r.get("query_p95_ms")),
             _number(r.get("settled_query_p95_ms")), _number(r.get("probe_p95_ms"), scale=1000),
             _number(r.get("combined_cpu_time"))] for r in selected])
    if definition["factor"] == "daily_strategy" and valid:
        body += "<h2>Daily usage under load</h2><p>Median trial values in complete blocks. Each p95 uses individual observations within its own trial.</p>"
        rows = []
        for name, items in grouped.items():
            stats = [_number(_median(items, key), scale=scale) for key, scale in (
                ("query_p95_ms", 1), ("settled_query_p95_ms", 1), ("hourly_probe_p95_ms", 1000),
                ("probe_p95_ms", 1000), ("combined_cpu_time", 1), ("daily_bytes", 2**20))]
            rows.append([_config_link(name), *stats])
        body += _table(["Config", "Mixed p95 ms", "Settled p95 ms", "Hourly p95 s",
                        "Daily p95 s", "Mixed CPU s", "Daily MiB"], rows)
        body += ('<p>Hourly and daily visibility run from send to first SQL observation. '
                 'Mixed CPU sums StarRocks and Flink. Daily MiB is additional storage.</p>')
        body += "<h3>Ingestion cost and read workload</h3>"
        body += _table(["Config", "Events/s", "Ingest CPU s", "CPU s / 1M", "Lag Δ/s", "Reads/s", "Missed slots", "Drain s"], [
            [_config_link(name), *[_number(_median(items, k)) for k in (
                "producer_eps", "ingest_combined_cpu_time", "ingest_cpu_s_per_million_events", "ingest_lag_offsets_s", "qps", "missed", "drain_s")]]
            for name, items in grouped.items()])
        body += ("<p>Events/s covers the full send interval. Positive lag change means hourly backlog grew during "
                 "ingestion. Missed slots indicate that the requested query rate was unsustainable.</p>")
        body += "<h3>Daily freshness budgets</h3><p>Blocks whose daily visibility p95 meets each illustrative budget.</p>"
        body += _table(["Config", "15 s", "30 s", "60 s"], [
            [_config_link(name), *[f'{sum(r["probe_p95_ms"] <= budget * 1000 for r in items)} / {len(items)}'
                                   if all(r.get("probe_p95_ms") is not None for r in items) else "—"
                                   for budget in (15, 30, 60)]] for name, items in grouped.items()])
    body += (f'<h2>Paired differences</h2><p>Each difference subtracts {_name(baseline)} '
             'in the same block. Percent changes use that block’s baseline as the denominator.</p>')
    rows = []
    for name in variants:
        if name == baseline:
            continue
        available = [p for p in pairs if p["variant"] == name and "difference" in p]
        rows.append([_config_link(name), len(available), _number(_median(available, "difference"), True),
                     _number(_median(available, "difference_pct"), True)])
    body += _table(["Config", "Matched pairs", f"Median Δ {unit}", "Median Δ %"], rows)
    body += '<details><summary>Block differences and exclusions</summary>'
    body += _table(["Config", "Block", f"Δ {unit}", "Δ %", "Reason"], [
        [_config_link(p["variant"]), p["block"], _number(p.get("difference"), True),
         _number(p.get("difference_pct"), True), escape(p.get("reason", ""))] for p in pairs])
    return body + "</details>"


def _attempts(entries):
    rows = []
    for r in entries:
        status = "Selected" if r["selected"] else escape(r["status"].capitalize())
        tone = "good" if r["selected"] else "bad"
        variant = r["variant"]
        ref = f'#block-{r["block"]}-attempt-{r["attempt"]}' if "attempt" in r else ""
        link = f'<a href="{_path(variant)}{ref}">{_name(variant)}</a>'
        rows.append([link, r["block"], r.get("attempt", "—"),
                     f'<strong class="{tone}">{status}</strong>', _number(r.get("query_p95_ms")),
                     _number(r.get("qps")), _number(r.get("producer_eps")), escape(r.get("reason", ""))])
    return ("<h2>Attempt history</h2><p>Selected attempts passed trial checks. Comparisons also require a matching baseline.</p>"
            + _table(["Config", "Block", "Attempt", "Status", "p95 ms", "Queries/s", "Events/s", "Reason"], rows))


def _configuration(name, config, sql, entries, phases, coverage, timelines):
    resources = config.get("resources", {})
    body = "<h2>Resolved configuration</h2>"
    body += _table(["Input", "Events", "Target /s", "Query", "Clients", "Target QPS", "SR CPUs", "SR GiB"], [[
        escape(config["input"]["mode"]), _number(config.get("events")), _number(config["input"]["rate_eps"]),
        escape(config["workload"]["id"]), _number(config["workload"]["clients"]), _number(config["workload"].get("qps")),
        _number(resources.get("cpus")), _number(resources.get("memory_gib"))]])
    body += ('<details><summary>Input, settings and SQL</summary>'
             f'<pre>{escape(json.dumps(config, indent=2, sort_keys=True))}</pre><pre>{escape(sql)}</pre></details>')
    for r in entries:
        if "attempt" not in r:
            continue
        block, attempt = r["block"], r["attempt"]
        relative = f"../../attempts/{block}/{quote(name, safe='')}/{attempt}"
        caption = f'Block {block} · Attempt {attempt}'
        part = (f'<h2 id="block-{block}-attempt-{attempt}">{caption}</h2>'
                f'<p><a href="{relative}/manifest.json">Manifest</a> · <a href="{relative}/">Attempt directory</a></p>')

        def matches(item):
            return (item["variant"], item["block"], item["attempt"]) == (name, block, attempt)

        subset = [row for row in phases if matches(row)]
        if subset:
            part += _table(["Phase", "Reads", "Misses", "p50 ms", "p95 ms", "p99 ms", "Hourly p95 s", "Visibility p95 s"], [
                [_PHASES[p["phase"]], *[_number(p.get(key)) for key in
                 ("successes", "missed", "query_p50_ms", "query_p95_ms", "query_p99_ms")],
                 _number(p.get("hourly_probe_p95_ms"), scale=1000), _number(p.get("probe_p95_ms"), scale=1000)]
                for p in subset])
            if "daily_strategy" in config:
                part += '<details><summary>Query timing and sampled profiles</summary>'
                part += _table(["Phase", "Sampled scan targets", "Verified scans", "Empty reads", "Errors", "Timeouts"], [
                    [_PHASES[p["phase"]], escape(p.get("scan_targets") or "—"),
                     *[_number(p.get(k)) for k in ("scan_samples", "empty_results", "errors", "timeouts")]]
                    for p in subset if p.get("requests")])
                part += _table(["Phase", "Queue p95 ms", "Total p95 ms", "Rows", "Scan rows", "Scan KiB", "CPU ms"], [
                    [_PHASES[p["phase"]], *[_number(p.get(key), scale=scale) for key, scale in
                     (("queue_p95_ms", 1), ("scheduled_p95_ms", 1), ("mean_rows", 1), ("mean_scan_rows", 1),
                      ("mean_scan_bytes", 1024), ("mean_cpu_ns", 1e6))]]
                    for p in subset if p.get("requests")])
                part += ("<small>Total includes queue time. Rows are per response. "
                         "Scan and CPU columns are means of available profile samples.</small></details>")
            part += '<h3>Ingestion and compute</h3>'
            part += _table(["Phase", "Rows/s", "Lag Δ/s", "StarRocks CPU s", "Flink CPU s", "Peak StarRocks MiB"], [
                [_PHASES[p["phase"]], *[_number(p.get(key)) for key in
                 ("loader_rows_s", "lag_offsets_s", "starrocks_cpu_time", "flink_cpu_time")],
                 _number(p.get("starrocks_memory_peak"), scale=2**20)] for p in subset])
            part += '<small>Rows/s measures the main loader. CPU is cumulative time used in the phase. Positive lag change means backlog grew.</small>'
        if "total_bytes" in r:
            part += "<h3>Storage and refreshes</h3>"
            part += _table(["Hourly MiB", "Daily MiB", "Total MiB", "Refreshes", "Failed", "Refresh p95 s"], [
                [_number(r.get(k), scale=2**20) for k in ("hourly_bytes", "daily_bytes", "total_bytes")] +
                [_number(r.get(k)) for k in ("refresh_count", "failed_refreshes", "refresh_p95_s")]])
            part += ("<small>StarRocks reports rounded storage estimates after drain. "
                     "Pending tablet statistics appear as a dash.</small>")
        if "daily_strategy" in config and subset:
            part += "<h3>Kafka and Flink</h3>"
            part += _table(["Phase", "Raw MiB", "Hourly MiB", "Daily MiB", "Checkpoints",
                            "Longest checkpoint ms", "Hourly pressure ms/s", "Daily pressure ms/s"], [
                [_PHASES[p["phase"]], *[_number(p.get(k), scale=scale) for k, scale in (
                    ("jmx_raw_bytes_in", 2**20), ("jmx_hourly_bytes_in", 2**20), ("jmx_daily_bytes_in", 2**20),
                    ("pipeline_completed_checkpoints", 1), ("pipeline_checkpoint_duration_ms_peak", 1),
                    ("tm_hourly_backpressure_peak", 1), ("tm_daily_backpressure_peak", 1))]]
                for p in subset if p["phase"] in ("ingest", "measure", "settled")])
            part += ("<small>Broker bytes received per topic. Pressure is peak sampled backpressure "
                     "across subtasks. Checkpoint durations are sampled from the last completed checkpoint.</small>")
        checks = [item for item in coverage if matches(item)]
        if checks:
            passed = sum(bool(item.get("ok")) for item in checks)
            part += f'<details><summary>Metric coverage · {passed} of {len(checks)} checks passed</summary>'
            part += _table(["Source", "Metric", "Phase", "Observed", "Expected", "Coverage %", "Max gap s", "Result"], [
                [escape(str(item.get("source", ""))), escape(str(item.get("metric", ""))),
                 escape(str(item.get("phase", ""))), _number(item.get("observed")), _number(item.get("expected")),
                 _number(item.get("fraction"), scale=.01), _number(item.get("max_gap_s")),
                 '<b class="good">Pass</b>' if item.get("ok") else '<b class="bad">Fail</b>'] for item in checks])
            part += "</details>"
        part += _attempt_charts(timelines.get((name, block, attempt), {}))
        body += part
    return body


def _grafana(rows):
    body = "<h2>Grafana · engine measurements</h2>"
    body += ("<p>These values come from the dashboard’s Prometheus data source. CPU is process time "
             "for FE and BE or JVM time for Flink. It can differ from the container totals above. "
             "Scans include monitoring queries. Peaks use five-second samples of a 20-second rate.</p>")
    body += _table(["Config", "Block", "Phase", "StarRocks CPU s", "Flink CPU s", "Peak SR cores",
                    "Peak Flink cores", "Scanned MiB", "BE peak RSS MiB", "Backpressure ms/s", "Failed scrapes"], [
        [_config_link(r["variant"]), r["block"], _PHASES[r["phase"]],
         *[_number(r.get(key), scale=scale) for key, scale in (
            ("starrocks_cpu_s", 1), ("flink_cpu_s", 1), ("starrocks_peak_cores", 1),
            ("flink_peak_cores", 1), ("scan_bytes", 2**20), ("be_peak_rss_bytes", 2**20),
            ("peak_backpressure_ms_s", 1), ("unhealthy_samples", 1))]]
        for r in rows if "phase" in r])
    for row in rows:
        if row.get("error"):
            body += f'<p class="bad">{escape(row["error"])}</p>'
    return body + '<p><a href="grafana.csv">Download Grafana phase metrics</a></p>'


def render(folder, study, definition, entries, comparisons, phases, coverage, timelines, grafana=()):
    """Keep each report portable. Only navigation and evidence links reference sibling files."""
    configs = definition["configs"]
    for name in [None, *configs]:
        here = [r for r in entries if name is None or r["variant"] == name]
        title = _name(name) if name else escape(study)
        selected = sum(r["selected"] for r in here)
        trials = len({(r["block"], r["variant"]) for r in here})
        links = ['<b>Comparison</b>' if not name else '<a href="comparison.html">Comparison</a>']
        links += [f'<b>{_name(k)}</b>' if k == name else _config_link(k) for k in configs]
        if name:
            body = _attempts(here) + _configuration(name, configs[name], definition["sql"][name], here,
                                                    phases, coverage, timelines)
        else:
            body = _comparisons(definition, entries, comparisons) + _attempts(here)
        observed = [r for r in grafana if r["variant"] == name or
                    (name is None and r.get("phase", "measure") == "measure")]
        if observed:
            body += _grafana(observed)
        subtitle = f'Configuration · {escape(study)}' if name else "Study comparison"
        target = _path(name) if name else "comparison.html"
        document = f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'">
<title>{title} · Streaming Playground</title><style>{_STYLE}</style></head>
<body><header><div class="wrap"><div class="mast">Streaming Playground &nbsp; / &nbsp; {subtitle}</div>
<h1>{title}</h1><p>{escape(definition['question'])}</p>
<div class="meta"><span>{selected} of {trials} trials selected</span><span>{len(configs)} configurations</span>
<span>Baseline · {_name(definition["baseline"])}</span><span>Factor · {escape(definition["factor"])}</span></div>
</div></header><main><nav>{"".join(links)}</nav>{body}
<h3>Reading the results</h3><p>{escape(definition.get("interpretation", ""))} A dash indicates unavailable data.
Percentiles use nearest rank. Treat p99 from fewer than 100 observations as sparse. A fixed load cannot establish maximum throughput.</p>
<footer><a href="summary.csv">Trial metrics</a><a href="pairs.csv">Paired differences</a>
<a href="phase_metrics.csv">Phase metrics</a><a href="coverage.csv">Coverage</a>
<a href="../../resolved.json">Resolved study</a></footer></main></body></html>"""
        (folder / target).write_text(document, encoding="utf-8")
