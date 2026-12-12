"""Bounded acceptance fixtures. Never run a performance campaign here."""
import secrets

from benchmarks.starrocks import producer, stack


def check(args):
    if args.case == "runner":
        if args.workspace or args.profile not in ("local", "local-flink"):
            raise ValueError("runner check needs its own fresh local workspace")
        return runner_fixture(args.profile)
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
