"""Experiment 02 lifecycle. Use --snapshot to share a verified hourly seed across isolated trials."""

import argparse
from contextlib import contextmanager
from copy import deepcopy
import fcntl
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import sys
import time
import traceback

import pymysql
import yaml

from benchmarks.starrocks_only import (
    archive,
    comparison,
    comparison_report,
    history,
    planning,
    progress,
    report,
    runtime,
    snapshot,
    stack,
    sweep,
)


def log(message):
    print(message, file=sys.stderr, flush=True)


def root():
    return Path(os.environ.get("USAGE_RESULTS_DIR", ".usage-runs")).absolute()


def study_path(name):
    if not re.fullmatch("[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}", name):
        raise ValueError("Use a study ID with letters, digits, _ or -")
    path = root() / "starrocks-only" / name
    if path.is_symlink():
        raise ValueError("Refusing a symlinked study")
    return path


@contextmanager
def lock(study):
    with (study / "lock").open("a") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise ValueError(f"{study.name} is active. Use progress instead.") from None
        yield


def datasets(d):
    cfg = d["config"]
    cache = root() / ".history"
    started = time.monotonic()
    # Use a real, reusable partial-day slice to size the full build.
    sample = deepcopy(cfg)
    sample["history"].update(
        days=1, users_per_organization=min(100, cfg["history"]["users_per_organization"])
    )
    sample["population"].update(companies=1, organizations_per_company=1)
    size = history.prepare(sample, cache, progress=log)
    scale = d["sizing"]["hourly_rows"] / size["hourly_rows"]
    slices = size["hourly"] + size["daily"]
    guess = int(sum(s["bytes"] for s in slices) * scale)
    scratch = int(sum(s["plain_bytes"] for s in slices) * scale * 2)
    traffic = d["sizing"]["live_events"] * 512
    evidence = d["trial_count"] * (64 * 2**20 + d["sizing"]["mixed_requests"] * 2200)
    budget = dict(
        cache_bytes=guess, docker_free_target=scratch, live_budget=traffic, archive_budget=evidence
    )
    log(
        f"Estimated cache {guess / 2**20:.1f} MiB · Docker scratch {scratch / 2**20:.1f} MiB · "
        f"live + evidence budget {(traffic + evidence) / 2**20:.1f} MiB"
    )
    if shutil.disk_usage(cache).free < guess + traffic + evidence:
        raise ValueError("Insufficient disk for projected history, live batches and study archive")
    seed = history.prepare(cfg, cache, progress=log)
    live_cfg = sweep.input_config(d) if d.get("sweep") else cfg
    live = history.live(live_cfg, cache / "live")
    if (
        seed["hourly_rows"] != d["sizing"]["hourly_rows"]
        or seed["daily_rows"] != d["sizing"]["daily_rows"]
        or seed["event_count"] != d["sizing"]["seed_events"]
        or live["event_count"] != d["sizing"]["live_events"]
    ):
        raise ValueError("History or live counts do not match the resolved study")
    budget["actual_cache_bytes"] = sum(s["bytes"] for s in seed["hourly"] + seed["daily"])
    return seed, live, budget, time.monotonic() - started


def pin(data):
    # Paths are local deployment details. Pin portable content IDs and hashes.
    if isinstance(data, dict):
        return {k: pin(v) for k, v in data.items() if k != "path"}
    if isinstance(data, list):
        return [pin(v) for v in data]
    return data


def initialize(study, d, seed, live, budget, elapsed, proof=None):
    (study / "inputs").mkdir()
    (study / "attempts").mkdir()
    if proof is not None:
        archive.write(study / "inputs/snapshot.json", proof)
    archive.write(study / "inputs/history.json", pin(seed))
    archive.write(study / "inputs/live.json", pin(live))
    with (study / "inputs/trace.jsonl").open("x") as stream:
        for item in planning.trace(d["config"]):
            print(json.dumps(item, sort_keys=True), file=stream)
    d.update(
        study=study.name,
        created_at=archive.now(),
        prepare_s=elapsed,
        source=archive.source(),
        budget=budget,
        inputs=archive.inputs(study),
        history={k: seed[k] for k in ("id", "event_count", "hourly_rows", "daily_rows")},
        live=dict(
            id=live["id"],
            event_count=live["event_count"],
            probes=[p["meter_id"] for b in live["batches"] for p in b["probes"]],
        ),
    )
    archive.write(study / "resolved.json", d)
    (study / "resolved.sha256").write_text(archive.digest(study / "resolved.json"))


def attempt(study, d, cell, seed, live, slots):
    cfg = d["configs"][cell["variant"]]
    root = study / "attempts" / str(cell["block"]) / cell["variant"]
    number = max((int(p.name) for p in root.glob("*") if p.name.isdigit()), default=0) + 1
    folder = root / str(number)
    folder.mkdir(parents=True)
    manifest = dict(
        cell,
        study=study.name,
        attempt=number,
        started_at=archive.now(),
        definition=archive.digest(study / "resolved.json"),
        history=seed["id"],
        live=live["id"],
        runtime={},
    )
    archive.write(folder / "manifest.json", manifest)
    reason = ""
    try:
        ref = d.get("snapshot")
        proof = None
        if ref:
            snapshot.check_image(ref)
            proof = archive.read(study / "inputs/snapshot.json")
            snapshot.validate(ref, proof, seed)
        tick = time.monotonic()
        state = stack.start(cfg, folder, ref)
        manifest["runtime"]["startup_s"] = time.monotonic() - tick
        manifest.update(workspace=state["workspace"])
        if state["free_bytes"] < d["budget"]["docker_free_target"]:
            raise ValueError("Insufficient Docker space for load and compaction scratch")
        result = runtime.run(state, cfg, folder, seed, live, slots, manifest["runtime"], proof)
        archive.write(folder / "verification.json", result)
        archive.check_measurements(folder, cfg, d, slots)
    except BaseException as error:
        reason = f"{type(error).__name__}: {error}"
        (folder / "failure.txt").write_text(traceback.format_exc())
        if not isinstance(error, Exception):
            raise
    finally:
        try:
            stack.cleanup(folder, failed=bool(reason))
        except Exception as error:
            reason += f" Cleanup failed: {error}"
        archive.write(folder / "manifest.json", manifest)
        archive.seal(folder, cell, number, reason)
    if reason:
        log(f"{folder}: {reason}")
        return False
    log(f"Verified {folder}")
    return True


def review(study, render=False):
    chosen, blocks, issues = archive.select(study)
    for issue in issues:
        log(issue)
    for b in blocks:
        if not b["eligible"]:
            log(f"Excluded block {b['block']} · {b['reason']}")
    if render:
        print(report.generate(study), flush=True)
    else:
        print(
            json.dumps(dict(study=study.name, selected=len(chosen), blocks=blocks, issues=issues), indent=2)
        )
    return int(any(not b["eligible"] for b in blocks))


def execute(study, d, seed, live):
    selected, _, _ = archive.select(study)
    completed = {(c["block"], c["variant"]) for c in selected}
    slots = list(archive.records(study / "inputs/trace.jsonl"))
    success = True
    try:
        with progress.logging(study):
            for index, cell in enumerate(d["trials"], 1):
                if (cell["block"], cell["variant"]) in completed:
                    continue
                log(f"{study.name} · trial {index}/{d['trial_count']} · {cell['variant']}")
                if not attempt(study, d, cell, seed, live, slots):
                    success = False
                    break
    finally:
        status = review(study, render=True)
    return status or int(not success)


def prepare_snapshot(d, seed, budget):
    ref, proof = snapshot.prepare(root() / ".history/snapshots", d["config"], seed, pin(seed), budget)
    d["snapshot"] = ref
    return proof


def run(study, d, use_snapshot=False):
    if study.exists():
        raise ValueError("Study exists. Resume it or choose a fresh study ID")
    stack.check_capacity(d["config"])
    seed, live, budget, elapsed = datasets(d)
    proof = prepare_snapshot(d, seed, budget) if use_snapshot else None
    study.mkdir(parents=True, mode=0o700)
    with lock(study):
        initialize(study, d, seed, live, budget, elapsed, proof)
        return execute(study, d, seed, live)


def resume(study):
    with lock(study):
        d = archive.definition(study)
        if d["source"] != archive.source():
            raise ValueError("Experiment code or schema changed. Choose a new study ID")
        seed, live, _, _ = datasets(d)
        for name, value in (("history", seed), ("live", live)):
            if pin(value) != archive.read(study / "inputs" / (name + ".json")):
                raise ValueError("Frozen dataset drift")
        for cell in d["trials"]:
            for folder in (study / "attempts" / str(cell["block"]) / cell["variant"]).glob("*"):
                if not (folder / "closed").exists() and (folder / "owner.json").exists():
                    archive.identify(folder, study, cell)
                    stack.cleanup(folder)
        return execute(study, d, seed, live)


def main():
    os.chdir(os.environ.get("BUILD_WORKSPACE_DIRECTORY", "."))
    parser = argparse.ArgumentParser(prog="./scripts/usage-starrocks", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("plan", "prepare", "run"):
        cmd = commands.add_parser(name)
        cmd.add_argument("config", type=Path, nargs="?", default=planning.DEFAULT)
        cmd.add_argument("--blocks", type=int)
        if name != "plan":
            cmd.add_argument(
                "--snapshot", action="store_true", help="Build or reuse a verified local hourly image"
            )
        if name == "run":
            cmd.add_argument("--study", required=True)
    calibration = commands.add_parser("calibrate", help="short, unranked hourly-only load calibration")
    calibration.add_argument("config", type=Path, nargs="?", default=planning.DEFAULT)
    calibration.add_argument("--study", required=True)
    check = commands.add_parser("check", help="unranked two-day direct-load qualification")
    for cmd in (check, calibration):
        cmd.add_argument(
            "--snapshot", action="store_true", help="Build or reuse a verified local hourly image"
        )
    check.add_argument("--case", choices=["daily-history"], default="daily-history")
    for name in ("resume", "verify", "report", "progress"):
        cmd = commands.add_parser(name)
        cmd.add_argument("study")
        if name == "progress":
            cmd.add_argument("--watch", action="store_true")
        if name == "resume":
            cmd.add_argument("--failed-only", action="store_true", required=True)
    ladder = commands.add_parser("sweep", help="Annual mixed load at increasing QPS on private snapshots")
    ladder.add_argument("config", type=Path)
    ladder.add_argument("--study", required=True)
    ladder.add_argument("--strategy", choices=sweep.STRATEGIES, action="append")
    ladder.add_argument(
        "--confirm", nargs="+", type=int, metavar="QPS", help="Repeat a fixed rate list in reverse order"
    )
    compare = commands.add_parser("compare", help="Daily layout and ingestion comparisons")
    compare.add_argument("config", type=Path)
    compare.add_argument("--study", required=True)
    compare.add_argument("--resume", action="store_true")
    matrix = commands.add_parser("matrix", help="Compare six hourly and daily physical layouts")
    matrix.add_argument("config", type=Path)
    action = matrix.add_mutually_exclusive_group(required=True)
    action.add_argument("--prepare", action="store_true")
    action.add_argument("--study")
    up = commands.add_parser("upsert", help="Versioned hourly and daily snapshots on primary-key tables")
    up.add_argument("config", type=Path, nargs="?", default=planning.DEFAULT.with_name("annual-10k.yaml"))
    up.add_argument("--study", required=True)
    action = up.add_mutually_exclusive_group()
    action.add_argument("--check", action="store_true")
    action.add_argument("--prepare", action="store_true")
    action.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    if args.command == "upsert":
        from benchmarks.starrocks_only import upsert

        study = study_path(args.study)
        if args.resume and not (study / "upsert.json").exists():
            raise ValueError("No frozen upsert study to resume")
        study.mkdir(mode=0o700, parents=True, exist_ok=args.resume)
        with lock(study):
            if args.check:
                return upsert.check(study, root() / ".history")
            d = planning.read(args.config, 1)
            cfg = d["config"]
            stack.check_capacity(cfg)
            cache = root() / ".history"
            seed = history.prepare(cfg, cache, progress=log)
            proof = prepare_snapshot(
                d,
                seed,
                {"docker_free_target": 2 * sum(s["plain_bytes"] for s in seed["hourly"] + seed["daily"])},
            )
            from benchmarks.starrocks_only import week_seed

            weekly = week_seed.prepare(cache / "snapshots", cfg, seed, d["snapshot"], proof)
            from benchmarks.starrocks_only import upsert_seed

            primary = upsert_seed.image(cache / "snapshots", cfg, seed, weekly)
            if args.prepare:
                archive.write(study / "prepared.json", primary[0])
                return 0
            return upsert.run(study, cfg, seed, weekly, primary, cache, pin)

    if args.command == "matrix":
        from benchmarks.starrocks_only import week_seed

        d = planning.read(args.config, 1)
        cfg = d["config"]
        stack.check_capacity(cfg)
        cache = root() / ".history"
        seed = history.prepare(cfg, cache, progress=log)
        proof = prepare_snapshot(
            d,
            seed,
            {"docker_free_target": 2 * sum(s["plain_bytes"] for s in seed["hourly"] + seed["daily"])},
        )
        weekly = week_seed.prepare(cache / "snapshots", cfg, seed, d["snapshot"], proof)
        if args.prepare:
            return 0
        from benchmarks.starrocks_only import matrix_runner

        study = study_path(args.study)
        study.mkdir(mode=0o700, parents=True, exist_ok=True)
        with lock(study):
            return matrix_runner.run(study, cfg, seed, (d["snapshot"], proof), weekly, cache, pin)
    if args.command == "compare":
        study = study_path(args.study)
        if study.exists() and (not args.resume or not (study / "comparison.json").exists()):
            raise ValueError("Use a new study or --resume for an existing comparison")
        study.mkdir(parents=True, exist_ok=True, mode=0o700)
        with lock(study):
            d = planning.read(args.config, 1)
            comparison.configure(d)
            stack.check_capacity(d["config"])
            cache = root() / ".history"
            seed = history.prepare(d["config"], cache, progress=log)
            proof = prepare_snapshot(
                d,
                seed,
                {"docker_free_target": 2 * sum(s["plain_bytes"] for s in seed["hourly"] + seed["daily"])},
            )
            comparison.run(study, d, cache, seed, proof, pin)
            print(comparison_report.render(study))
            return 0
    if args.command == "sweep":
        study = study_path(args.study)
        if study.exists():
            raise ValueError("Choose a new sweep ID")
        d = planning.read(args.config, 1)
        duration = sweep.configure(d, args.strategy, args.confirm)
        stack.check_capacity(d["config"])
        seed, live, budget, elapsed = datasets(d)
        proof = prepare_snapshot(d, seed, budget)
        study.mkdir(parents=True, mode=0o700)
        with lock(study):
            initialize(study, d, seed, live, budget, elapsed, proof)
            return sweep.run(study, d, seed, proof, live, duration)
    if args.command == "calibrate":
        return run(study_path(args.study), planning.calibration(args.config), args.snapshot)
    if args.command == "check":
        return run(study_path("check-" + secrets.token_hex(6)), planning.fixture(), args.snapshot)
    if args.command in ("plan", "prepare", "run"):
        d = planning.read(args.config, args.blocks)
        if args.command == "plan":
            print(json.dumps(d, indent=2))
            return 0
        if args.command == "prepare":
            seed, live, budget, elapsed = datasets(d)
            if args.snapshot:
                stack.check_capacity(d["config"])
                prepare_snapshot(d, seed, budget)
            print(
                json.dumps(
                    dict(
                        dataset=seed["id"],
                        live=live["id"],
                        prepare_s=elapsed,
                        sizing=d["sizing"],
                        budget=budget,
                        **({"snapshot": d["snapshot"]} if args.snapshot else {}),
                    ),
                    indent=2,
                )
            )
            return 0
        return run(study_path(args.study), d, args.snapshot)
    study = study_path(args.study)
    if (study / "upsert.json").exists():
        from benchmarks.starrocks_only import upsert_report

        if args.command not in ("report", "verify"):
            parser.error("Use upsert --study STUDY --resume for a stopped upsert study")
        with lock(study):
            if args.command == "report":
                print(upsert_report.render(study))
            else:
                _, _, rows, panels = upsert_report.verify(study)
                print(f"Verified both write modes, {len(rows)} windows and {len(panels)} Grafana points")
            return 0
    if (study / "matrix.json").exists():
        from benchmarks.starrocks_only import matrix_report

        if args.command not in ("verify", "report"):
            parser.error("Use matrix CONFIG --study STUDY to resume the six-layout comparison.")
        with lock(study):
            if args.command == "verify":
                _, arms, rows, series = matrix_report.verify(study)
                reads = sum(r["requests"] for r in rows if r["window"] == "both")
                print(
                    f"Verified {len(arms)} layouts, {reads} scheduled reads, {len(series)} Grafana samples"
                )
            else:
                print(matrix_report.render(study))
            return 0
    if (study / "comparison.json").exists():
        if args.command not in ("verify", "report"):
            parser.error("Use compare CONFIG --study STUDY --resume for a comparison.")
        with lock(study):
            if args.command == "verify":
                data, rows, series = comparison_report.verify(study)
                print(
                    f"Verified {len(data['arms'])} trials, {len(rows)} windows and {len(series)} Grafana samples"
                )
            else:
                print(comparison_report.render(study))
            return 0
    if (study / "sweep.json").exists():
        parser.error("For a QPS sweep use the standalone sweep.html and sweep.json results")
    if not (study / "resolved.json").is_file():
        parser.error("Study not found")
    if args.command == "progress":
        if args.watch:
            progress.watch(study)
        else:
            print(progress.snapshot(study)[0])
        return 0
    if args.command == "resume":
        return resume(study)
    with lock(study):
        return review(study, render=args.command == "report")


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
    except (
        ValueError,
        RuntimeError,
        OSError,
        subprocess.SubprocessError,
        pymysql.Error,
        yaml.YAMLError,
    ) as error:
        sys.exit(f"StarRocks experiment: {error}")
