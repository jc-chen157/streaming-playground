"""Sequential capacity probes. Reuse one private database per strategy, never across strategies."""

from copy import deepcopy
import csv
from html import escape
import json
import sys
import time
import traceback

from . import archive, layouts, planning, recording, report, runtime, snapshot, stack, stream_load, truth

STRATEGIES = ("explicit_daily", "sync_rollup", "async_mv")
RATES = (2, 3, 5, 8, 13, 21, 25, 34, 55, 89, 144, 233)
LIMIT = 16


def log(message):
    print(time.strftime("[%H:%M:%S]"), message, file=sys.stderr, flush=True)


def configure(d, names, confirm=None):
    names = names or list(STRATEGIES)
    cfg = d["config"]
    if len(set(names)) != len(names) or any(name not in d["configs"] for name in names):
        raise ValueError("Choose distinct strategies present in the config")
    if cfg["live"]["batch_s"] != 10 or cfg["sample_s"] > 5 or cfg["reads"]["clients"] > 90:
        raise ValueError("Sweep expects ten-second batches, <=5s sampling and at most 90 clients")
    duration = 120
    for item in [cfg, *d["configs"].values()]:
        item["timing"].update(warmup_s=20, ingest_s=10, mixed_s=90, replay_s=0)
        item["reads"]["qps"] = RATES[0]
    cfg["strategies"] = names
    d["sweep"] = dict(strategies=names, rates=RATES, step_s=duration, max_steps=LIMIT)
    d["mode"] = "Adaptive capacity sweep"
    if confirm is not None:
        if (
            not confirm
            or len(confirm) * 2 > LIMIT
            or len(set(confirm)) != len(confirm)
            or any(type(q) is not int or not 1 <= q <= max(RATES) for q in confirm)
        ):
            raise ValueError("Confirm one to eight distinct rates between 1 and 233 QPS")
        d["sweep"]["rates"] = confirm + confirm[::-1]
        d["mode"] = "Fixed capacity confirmation"
    d["trials"] = [dict(variant=name, block=1) for name in names]
    d["trial_count"] = len(names)
    for field in ("configs", "ddl", "sql"):
        d[field] = {name: d[field][name] for name in names}
    d.pop("baseline")
    d["metric"] = "highest_observed_qps"
    # Pre-generate enough distinct marker IDs and raw observations for every possible step.
    s = d["sizing"]
    events = duration * LIMIT * cfg["live"]["observations_per_s"]
    s.update(
        live_events=events,
        live_batches=duration * LIMIT // 10,
        final_events=s["seed_events"] + events,
        mixed_requests=90
        * (sum(d["sweep"]["rates"]) if confirm else (sum(RATES) + (LIMIT - len(RATES)) * max(RATES))),
        timed_floor_s=duration * len(names),
    )
    d["sizing_note"] = "Provisioned live trace. Actual counts and query traces are recorded per step."
    return duration


def input_config(d):
    cfg = deepcopy(d["config"])
    t = cfg["timing"]
    t["mixed_s"] = d["sweep"]["step_s"] * d["sweep"]["max_steps"] - t["warmup_s"] - t["ingest_s"]
    return cfg


def window(live, offset, duration):
    batches = []
    for batch in live["batches"]:
        if offset < batch["release_s"] <= offset + duration:
            probes = [p | dict(scheduled_s=p["scheduled_s"] - offset) for p in batch["probes"]]
            batches.append(batch | dict(probes=probes, release_s=batch["release_s"] - offset))
    if not batches or batches[-1]["release_s"] != duration:
        raise ValueError("Live trace exhausted or step cuts through a batch")
    return dict(batches=batches, event_count=sum(b["event_count"] for b in batches))


def next_rate(rows):
    """Always probe 25, then bisect the tightest observed boundary down to 1 QPS."""
    if len(rows) >= LIMIT:
        return None
    tested = {r["offered"]: r["kept_up"] for r in rows}
    # Keep the same live batches at each common rate through the 25 QPS control.
    for rate in RATES:
        if rate <= 25 and rate not in tested:
            return rate
    best = max([k for k, v in tested.items() if v], default=0)
    fail = min((k for k, v in tested.items() if not v and k > best), default=None)
    if fail is None:
        return next((k for k in RATES if k > best), None)
    return (best + fail) // 2 if fail - best > 1 else None


def confirm_rate(rows):
    """Retest the best candidate. If it fails, try the next lower unconfirmed pass."""
    if len(rows) >= LIMIT:
        return None
    for rate in sorted({r["offered"] for r in rows}, reverse=True):
        attempts = [r for r in rows if r["offered"] == rate]
        if all(r["kept_up"] for r in attempts):
            return rate if len(attempts) == 1 else None
    return None


def _stats(path, cfg, slots, trace, info):
    queries = list(archive.records(path / "queries.jsonl"))
    probes = list(archive.records(path / "probes.jsonl"))
    acks = list(archive.records(path / "loads.jsonl"))
    job = archive.read(path / "live.json")
    stream_load.check_receipts(job["loads"], acks)
    expected = [p["meter_id"] for b in trace["batches"] for p in b["probes"]]
    if sorted(p["meter"] for p in probes) != sorted(expected):
        raise ValueError("Wrong visibility markers")
    if len(queries) != len(slots) or any(
        q["params"] != slot["params"] or q["sequence"] != slot["sequence"]
        for q, slot in zip(queries, slots, strict=True)
    ):
        raise ValueError("Incomplete or incorrect request trace")
    duration = cfg["timing"]["mixed_s"]
    end = queries[0]["scheduled_ns"] + duration * 10**9
    completed = [q for q in queries if not q["missed"] and not q.get("error")]
    ontime = sum(q["started_ns"] + q["elapsed_ns"] <= end for q in completed)
    if not completed or not any(q.get("scan") == layouts.INDEX[cfg["strategy"]] for q in completed):
        raise ValueError("Missing executed scan evidence")
    coverage = archive.read(path / "metrics/coverage.json")
    points = recording.samples(path)
    mixed = [r for r in points if r["phase"] == "measure"]
    summary = next(x for x in report._phases(path, acks, points) if x["phase"] == "measure")
    if summary["observations"] != cfg["live"]["observations_per_s"] * duration:
        raise ValueError("Incomplete measured live traffic")
    if any(v.get(k) is None for v in [mixed[0], mixed[-1]] for k in recording.REQUIRED["process"]):
        raise ValueError("Missing CPU measurement boundary")
    rss = max((p["fe_memory"] + p["be_memory"] for p in mixed if "fe_memory" in p and "be_memory" in p))
    panel = archive.read(path / "grafana/measure.json") if (path / "grafana/measure.json").exists() else {}
    series = panel.get("CPU usage by process", [])
    samples = sum(len(s["values"]) for data in panel.values() for s in data)
    row = dict(
        strategy=cfg["strategy"],
        step=path.name,
        offered=cfg["reads"]["qps"],
        slots=len(slots),
        completed=len(completed),
        missed=summary["misses"],
        errors=summary["errors"],
        inside_window=ontime,
        achieved=ontime / duration,
        kept_up=len(completed) == len(slots) and ontime >= 0.98 * len(slots),
        p50=summary["query_p50_ms"],
        p95=summary["query_p95_ms"],
        p99=summary["query_p99_ms"],
        total_p95=summary["total_p95_ms"],
        queue_p95=summary["queue_p95_ms"],
        peak_clients=summary["peak_concurrency"],
        cpu=summary["cpu_s"] / duration,
        cpu_pct=100 * summary["cpu_s"] / duration / cfg["starrocks"]["cpus"],
        rss_gib=rss / 2**30,
        scan_mib_s=summary.get("scan_bytes", 0) / 2**20 / duration,
        daily_p95_s=summary["probe_p95_ms"] / 1000,
        hourly_p95_s=summary["hourly_probe_p95_ms"] / 1000,
        load_p95_ms=summary["hourly_load_p95_ms"],
        drain_s=info["drain_s"],
        coverage=coverage["ok"],
        grafana_points=samples,
        grafana_cpu_samples=sum(len(s["values"]) for s in series),
        refreshes=sum(t["state"] == "SUCCESS" for t in info.get("refreshes", [])),
        live_events=trace["event_count"],
        physical_loads=len(acks),
        scan=summary["scans"],
    )
    archive.write(path / "summary.json", row)
    return row


def _step(path, state, cfg, conn, trace, prior, *, slots=None, specs=None):
    path.mkdir()
    (path / "profiles").mkdir()
    if slots is None:
        slots = list(planning.trace(cfg))
    with (path / "trace.jsonl").open("x") as file:
        for item in slots:
            print(json.dumps(item), file=file)
    info = dict(
        seed_refreshes=layouts.refreshes(conn, state["db"]) if cfg["strategy"] == "async_mv" else []
    )
    recorder = recording.Recorder(state, path, cfg, scored={"measure": "mixed_s"}).start()
    try:
        runtime.mixed(state, cfg, conn, path, prior, trace, slots, recorder, info, specs=specs)
    finally:
        recorder.stop()
        info["grafana"] = recording.export(state, path, cfg)
        archive.write(path / "runtime.json", info)
    if stack.inspect(state) != state["inventory"]:
        raise RuntimeError("Changed container identity")
    return _stats(path, cfg, slots, trace, info)


def _arm(folder, cfg, seed, proof, live, duration, ref, result, save, fixed):
    snapshot.check_image(ref)
    snapshot.validate(ref, proof, seed)
    folder.mkdir()
    for dirname in ("profiles", "definitions"):
        (folder / dirname).mkdir()
    state = stack.start(cfg, folder, ref)
    info = dict(environment=state)
    log(f"{cfg['strategy']} · restoring private snapshot and verifying daily results")
    with stack.connect(state, timeout=950) as conn:
        recorder = recording.Recorder(state, folder, cfg, scored={}).start()
        slots = [next(planning.trace(cfg))]
        try:
            base = runtime._seed(state, cfg, conn, folder, seed, slots, recorder, info, proof)
        finally:
            recorder.stop()
            archive.write(folder / "setup.json", info)
        if base["days"] != proof["days"]:
            raise ValueError("Daily results differ from snapshot")
        rows = result["steps"]
        used = dict(batches=[], event_count=0)
        confirming = False
        while len(rows) < LIMIT:
            if fixed:
                if len(rows) >= len(fixed):
                    break
                rate = fixed[len(rows)]
                confirming = len(rows) >= len(fixed) // 2
            else:
                rate = None if confirming else next_rate(rows)
                if rate is None:
                    confirming = True
                    rate = confirm_rate(rows)
                    if rate is None:
                        break
            index = len(rows)
            part = window(live, index * duration, duration)
            settings = cfg | dict(reads=cfg["reads"] | dict(qps=rate))
            path = folder / f"{index + 1:02d}-{rate}qps"
            log(f"{cfg['strategy']} · step {index + 1} · {rate} QPS · {duration}s plus drain")
            row = _step(path, state, settings, conn, part, seed["event_count"] + used["event_count"])
            row["confirmation"] = confirming
            rows.append(row)
            used["batches"].extend(part["batches"])
            used["event_count"] += part["event_count"]
            save()
            log(
                f"{rate} offered · {row['achieved']:.2f} completed/s · {row['missed']} missed · "
                f"p95 {row['p95']:.1f} ms · {row['cpu_pct']:.1f}% CPU · {row['rss_gib']:.2f} GiB RSS"
            )
            if row["rss_gib"] >= 0.95 * cfg["starrocks"]["memory_gib"]:
                result["stop"] = "Process RSS safety limit"
                break
            if row["cpu_pct"] >= 90 or row["rss_gib"] > 0.85 * cfg["starrocks"]["memory_gib"]:
                log("Resource pressure · waiting for stability before the next window")
                recording.stabilize(state, timeout_s=180, folder=path)
        log(f"{cfg['strategy']} · reconciling {used['event_count']:,} live observations")
        final = truth.verify(conn, state["db"], cfg, seed, used, seed=base)
        archive.write(folder / "verification.json", final)
        runtime._plans(conn, state["db"], cfg, folder, "drained", slots)
        result.update(
            verified=True,
            events=final["event_count"],
            rescanned=final["rescanned"],
            storage=layouts.storage(conn, state["db"]),
            workspace=state["workspace"],
        )


def _save(study, results):
    archive.write(study / "sweep.json", results)
    rows = [r for arm in results.values() for r in arm["steps"]]
    if not rows:
        return
    with (study / "sweep.csv").open("w", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    body = """<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>StarRocks capacity sweep</title><style>body{font:16px/1.5 system-ui;color:#193542;margin:4%;max-width:1100px}
table{width:100%;border-collapse:collapse;text-align:right}td,th{padding:6px;border-bottom:1px solid #dce5e3}
div{overflow:auto}th{background:#f1f7f5}a,h2{color:#006757}.fail{background:#fff0e6}</style>
<h1>Daily query capacity</h1><p>Each step has 20 seconds of warmup, 10 of ingestion and 90 of concurrent traffic.
Completed QPS counts results received by the end of that window. A pass requires zero missed or failed slots
and at least 98% returned in time. Percentiles use completed requests, including late responses.
CPU is the share of the configured cap. Memory is peak combined process RSS.</p>
<p><a href="sweep.csv">All metrics</a> · <a href="sweep.json">Verification and results</a></p>"""
    for name, arm in results.items():
        status = "Reconciled" if arm.get("verified") else arm.get("error", "Pending reconciliation")
        body += f"<h2>{name}</h2><p>{escape(status)}</p><div><table><tr>"
        for title in (
            "QPS",
            "Completed/s",
            "Missed",
            "p50 ms",
            "p95 ms",
            "p99 ms",
            "CPU %",
            "GiB",
            "Daily p95 s",
            "Grafana",
            "Kept up",
        ):
            body += f"<th>{title}</th>"
        body += "</tr>"
        for row in arm["steps"]:
            link = f"{name}/{row['step']}"
            body += "<tr>" if row["kept_up"] else "<tr class=fail>"
            for k in (
                "offered",
                "achieved",
                "missed",
                "p50",
                "p95",
                "p99",
                "cpu_pct",
                "rss_gib",
                "daily_p95_s",
            ):
                x = row[k]
                if k == "offered" and row["confirmation"]:
                    x = f"{x} (repeat)"
                body += "<td>" + (f"{x:.2f}" if isinstance(x, float) else str(x)) + "</td>"
            chart = (
                f'<a href="{link}/grafana/measure.json">{row["grafana_points"]}</a>'
                if row["grafana_points"]
                else "—"
            )
            body += f"""<td>{chart}</td>
            <td><a href="{link}/summary.json">{"Yes" if row["kept_up"] else "No"}</a></td></tr>"""
        body += "</table></div>"
    (study / "sweep.html").write_text(body)


def run(study, d, seed, proof, live, duration):
    results = {}
    for name in d["sweep"]["strategies"]:
        arm = results[name] = dict(steps=[], verified=False)
        folder = study / name
        _save(study, results)
        try:
            _arm(
                folder,
                d["configs"][name],
                seed,
                proof,
                live,
                duration,
                d["snapshot"],
                arm,
                lambda: _save(study, results),
                d["sweep"]["rates"] if d["mode"] == "Fixed capacity confirmation" else None,
            )
        except Exception as error:
            arm["error"] = str(error)
            (study / (name + "-error.txt")).write_text(traceback.format_exc())
            log(f"{name} interrupted · {error}")
        finally:
            stack.cleanup(folder, failed=not arm["verified"])
            _save(study, results)
    archive.write(study / "checksums.json", archive.files(study))
    print(study / "sweep.html")
    return int(any(not a["verified"] for a in results.values()))
