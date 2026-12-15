"""Study front end. Only commands which allocate or release resources import the runtime."""

import argparse
import fcntl
import json
import re
import sys
from contextlib import contextmanager
from pathlib import Path

import yaml

from scripts import usage_grafana, usage_progress

from . import capabilities, evidence, report, trial
from .resolve import resolve


def _arguments(argv):
    parser = argparse.ArgumentParser(prog="./scripts/usage")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("plan", "run"):
        command = commands.add_parser(name)
        command.add_argument("spec", type=Path, help="YAML path or user-daily-strategy")
        command.add_argument("--config", type=Path, help="daily settings YAML for the registered experiment")
        command.add_argument("--blocks", type=int)
        if name == "run":
            command.add_argument("--study", required=True)
    for name in ("status", "verify", "report", "cleanup", "resume", "repeat", "compare"):
        command = commands.add_parser(name)
        command.add_argument("source")
        if name == "compare":
            command.add_argument("other")
        elif name == "repeat":
            command.add_argument("--study", required=True)
        elif name == "cleanup":
            command.add_argument("--resources-only", action="store_true", required=True)
        elif name == "resume":
            command.add_argument("--failed-only", action="store_true", required=True)
    return parser.parse_args(argv)


@contextmanager
def _exclusive(study):
    with (study / "resolved.sha256").open() as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def _cleanup(study, definition, runtime):
    for cell in definition["trials"]:
        for directory in trial.history(study, cell):
            if not (directory / "manifest.json").exists() and not (directory / "outcome.json").exists():
                # Crash before resource ownership was recorded. No project can be inferred.
                continue
            manifest = evidence.read(directory / "manifest.json")
            if (manifest["study"] != study.name
                    or manifest["attempt"] != int(directory.name)
                    or any(manifest[k] != v for k, v in cell.items())
                    or manifest["resolved_sha256"] != evidence.sha(study / "resolved.json")
                    or not re.fullmatch(r"trial[0-9a-f]{15}", manifest["workspace"])):
                raise ValueError("invalid resource ownership record")
            runtime.cleanup(manifest["workspace"])


def _run(study, runtime):
    try:
        with usage_progress.live_log(study, evidence.load(study)):
            failure = _execute(study, runtime)
    finally:
        print("Verifying evidence and rendering offline reports…", file=sys.stderr, flush=True)
        definition, entries, pairs = report.describe(study)
        print(report.report(study, definition, entries, pairs) / "comparison.html", flush=True)
    for issue in sorted({p["reason"] for p in pairs if "reason" in p}):
        print(f"Comparison excluded · {issue}", file=sys.stderr)
    return failure or int(any("reason" in pair for pair in pairs))


def _execute(study, runtime):
    definition = evidence.load(study)
    selected = {(entry["block"], entry["variant"]) for entry in report.rows(study, definition)
                if entry["selected"]}
    for cell in definition["trials"]:
        if (cell["block"], cell["variant"]) in selected:
            continue
        print(f"Starting {study.name} block {cell['block']} · {cell['variant']}", file=sys.stderr, flush=True)
        folder = trial.run_cell(study, definition, cell, runtime)
        outcome = evidence.inspect(folder, cell)
        print(f"{folder}: {outcome['status']} {outcome['reason']}", file=sys.stderr)
        if not outcome["eligible"]:
            return 1
        if definition["factor"] == "daily_strategy":
            try:
                usage_grafana.archive_attempt(folder)
            except (OSError, ValueError, KeyError) as error:
                print(f"Supplemental Grafana export unavailable: {error}", file=sys.stderr)
    return 0


def _show(study, command):
    definition, entries, pairs = report.describe(study)
    if command == "report":
        folder = report.report(study, definition, entries, pairs)
        print(folder / "comparison.html")
    else:
        print(json.dumps({"study": study.name, "attempts": entries, "pairs": pairs}, indent=2))
    return int(command == "verify" and any("reason" in pair for pair in pairs))


def _dispatch(args, runtime):
    if args.command in ("plan", "run"):
        from benchmarks.starrocks.experiments.user_daily_strategy import ID
        if str(args.spec) == ID:
            from .resolve import _StrictLoader
            spec = yaml.load(args.config.read_text(), Loader=_StrictLoader) if args.config else {}
            if not isinstance(spec, dict) or spec.get("experiment", ID) != ID:
                raise ValueError("expected user-daily-strategy settings")
            text = yaml.safe_dump({"experiment": ID, **spec}, sort_keys=False)
        elif args.config:
            raise ValueError("--config requires the user-daily-strategy experiment ID")
        else:
            text = args.spec.read_text()
        definition = resolve(text, args.blocks)
        if args.command == "plan":
            print(json.dumps(definition | {"required_profiles": capabilities.required(definition)}, indent=2))
            return 0
        if definition["factor"] == "daily_strategy":
            if evidence.study_path(args.study).exists():
                raise ValueError(f"Study {args.study} already exists. Choose a new ID or resume it.")
            try:
                capabilities.proofs(definition)
            except ValueError:
                from benchmarks.starrocks.checks import qualify_daily
                print("Checking dual-output Flink recovery in a disposable workspace…", file=sys.stderr)
                qualify_daily(definition["configs"]["query_time"]["resources"])
        study = trial.reserve(args.study, text, definition)
        with _exclusive(study):
            return _run(study, runtime)

    study = evidence.study_path(args.source)
    if args.command == "compare":
        print(json.dumps(report.compare(study, evidence.study_path(args.other)), indent=2))
        return 0
    if args.command in ("report", "status", "verify"):
        return _show(study, args.command)

    with _exclusive(study):
        saved = evidence.load(study)
        if args.command == "cleanup":
            _cleanup(study, saved, runtime)
            return 0
        trial.verify_inputs(study)
        evidence.check_source(saved["source"], evidence.source())
        text = (study / "spec.yaml").read_text()
        definition = resolve(text, **saved["overrides"])
        if any(saved[key] != value for key, value in definition.items()):
            raise ValueError("definition drift")
        if args.command == "repeat":
            new_study = trial.reserve(args.study, text, definition, parent=study)
            with _exclusive(new_study):
                return _run(new_study, runtime)
        if capabilities.proofs(definition) != saved["proof"]:
            raise ValueError("profile qualification changed, start a fresh study")
        _cleanup(study, saved, runtime)
        return _run(study, runtime)


def main(argv, *, runtime=None):
    args = _arguments(argv)
    try:
        if runtime is None and args.command in ("run", "resume", "repeat", "cleanup"):
            from benchmarks.starrocks import runtime
        return _dispatch(args, runtime)
    except (OSError, ValueError, KeyError, RuntimeError, yaml.YAMLError) as exc:
        print(f"{args.command}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
