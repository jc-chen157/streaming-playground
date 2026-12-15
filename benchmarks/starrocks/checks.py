"""Bounded acceptance fixtures. Never run a performance campaign here."""
import secrets

from benchmarks.starrocks import producer, stack


def check(args):
    if args.case == "daily-smoke":
        if args.workspace or args.profile != "local-flink":
            raise ValueError("daily-smoke needs its own local-flink workspace")
        return daily_fixture()
    if args.case == "runner":
        if args.workspace or args.profile not in ("local", "local-flink"):
            raise ValueError("runner check needs its own fresh local workspace")
        return runner_fixture(args.profile)
    if args.case == "daily":
        if args.workspace or args.profile != "local-flink":
            raise ValueError("daily check requires a fresh local-flink workspace")
        return qualify_daily()
    name = args.workspace or ("check" + secrets.token_hex(6))
    state = stack.read(name) if args.workspace else stack.up(name, args.profile)
    directory = stack.workspace(name) / secrets.token_hex(8)
    try:
        if args.case == "replay":
            return producer.replay(state, directory)
        from benchmarks.starrocks.validation import check_database
        return check_database(state, directory, args.case)
    finally:
        if not args.workspace:
            stack.cleanup(name)


def qualify_daily(resources=None):
    from benchmarks.starrocks import flink
    from benchmarks.starrocks.experiments.user_daily_strategy import Experiment
    from benchmarks.starrocks.recording import inventory, preflight, check_capacity
    config = Experiment(**(resources or {})).resolve()["configs"]["flink_daily"]
    check_capacity(config["resources"])
    name = "check" + secrets.token_hex(6)
    state = stack.up(name, "local-flink", daily=config)
    try:
        state["daily_config"] = config
        inventory(state)
        preflight(state)
        return flink.recover(state, stack.workspace(name) / "recovery", "daily")
    finally:
        stack.cleanup(name)


def runner_fixture(profile):
    """One short correctness fixture through the real runner, never a ranked comparison."""
    from pathlib import Path
    from benchmarks.starrocks import runtime
    from benchmarks.starrocks.runner import trial, evidence
    from benchmarks.starrocks.runner.resolve import resolve
    definition = resolve(Path("benchmarks/starrocks/experiments/user-hourly.yaml").read_text())
    cell = next(item for item in definition["trials"] if item["variant"] == "hourly")
    config = definition["configs"]["hourly"]
    config["timing"].update(warmup_s=2, measure_s=4, sample_s=1)
    config.update(events=60)
    if profile == "local-flink":
        config.update(path="flink", flush_s=1, checkpoint_s=3)
    config["input"].update(rate_eps=10, probe_every=10)
    # Keep fixtures out of the named studies index.
    folder = stack.ROOT / ".fixtures" / secrets.token_hex(8)
    for sub in ("attempts", "inputs", "reports"):
        (folder / sub).mkdir(parents=True)
    evidence.write(folder / "resolved.json", definition)
    attempt = trial.run_cell(folder, definition, cell, runtime)
    result = evidence.inspect(attempt, cell)
    if not result["eligible"]:
        raise RuntimeError(f"runner fixture failed in {attempt}: {result['reason']}")
    probes = list(trial.records(attempt / "probes.jsonl"))
    samples = list(trial.records(attempt / "samples.jsonl"))
    if len(probes) != 6 or not any(row.get("lag_offsets", 0) > 0 for row in samples):
        raise AssertionError(f"missing probes or lag during ingestion in {attempt}")
    return {"fixture": str(attempt), "ok": True, "probes": len(probes)}

def daily_fixture():
    """One unranked fixture to check the async read path, live probes and offline evidence."""
    from benchmarks.starrocks import build, runtime
    from benchmarks.starrocks.experiments.user_daily_strategy import Experiment, trace
    from benchmarks.starrocks.runner import trial, evidence
    import json
    import shutil

    definition = Experiment(strategies=("query_time", "async_mv"), blocks=1, warmup_s=30,
                            ingest_s=8, measure_s=8, sample_s=2, qps=1, flush_s=1, checkpoint_s=2,
                            refresh_s=5, buckets=1, rate_eps=4, companies=1,
                            organizations_per_company=1, users_per_organization=1).resolve()
    folder = stack.ROOT / ".fixtures" / secrets.token_hex(8)
    (folder / "inputs").mkdir(parents=True)
    shutil.copyfile(build.artifact("jobs/flink/usage-aggregation-java", "job_deploy.jar"),
                    folder / "inputs/job.jar")
    with (folder / "inputs/trace.jsonl").open("x") as output:
        for slot in trace(definition["configs"]["async_mv"]):
            print(json.dumps(slot), file=output)
    evidence.write(folder / "resolved.json", definition)
    cell = definition["trials"][1]
    attempt = trial.run_cell(folder, definition, cell, runtime)
    outcome = evidence.inspect(attempt, cell)
    if not outcome["eligible"]:
        raise RuntimeError(f"daily smoke failed in {attempt}: {outcome['reason']}")
    return {"fixture": str(attempt), "ok": True}
