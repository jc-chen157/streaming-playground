"""Execute isolated attempts. A crash leaves a directory without an outcome."""

import json
import shutil
import uuid

from . import capabilities, evidence
from .evidence import now, read, sha, write


def reserve(name, text, definition, parent=None):
    proof = capabilities.proofs(definition)
    study = evidence.study_path(name)
    study.parent.mkdir(parents=True, exist_ok=True)
    if shutil.disk_usage(study.parent).free < definition["estimated_bytes"]:
        raise ValueError("insufficient free space for the estimated study size")
    study.mkdir(mode=0o700)
    (study / "spec.yaml").write_text(text)
    if parent:
        shutil.copytree(parent / "inputs", study / "inputs")
        if (parent / "inputs.sha256").exists():
            shutil.copyfile(parent / "inputs.sha256", study / "inputs.sha256")
    else:
        (study / "inputs").mkdir()
    if definition["factor"] == "daily_strategy" and not parent:
        from benchmarks.starrocks import build
        from benchmarks.starrocks.experiments.user_daily_strategy import trace
        binary = build.artifact("jobs/flink/usage-aggregation-java", "job_deploy.jar")
        shutil.copyfile(binary, study / "inputs/job.jar")
        with (study / "inputs/trace.jsonl").open("x") as output:
            for row in trace(definition["configs"]["query_time"]):
                print(json.dumps(row, sort_keys=True), file=output)
        (study / "inputs.sha256").write_text(evidence.checksums(study / "inputs"))
    (study / "attempts").mkdir()
    (study / "reports").mkdir()
    info = evidence.source(study / "source.tar.gz")
    enriched = definition | {
        "study": name, "parent": parent.name if parent else None, "created": now(),
        "source": info, "proof": proof, "artifacts": {
            file: sha(study / file) for file in ("spec.yaml", "source.tar.gz")
        },
    }
    if definition["factor"] == "daily_strategy":
        enriched["artifacts"]["inputs.sha256"] = sha(study / "inputs.sha256")
    write(study / "resolved.json", enriched)
    (study / "resolved.sha256").write_text(sha(study / "resolved.json") + "\n")
    return study


def verify_inputs(study):
    hashes = study / "inputs.sha256"
    if not (study / "inputs").is_dir():
        raise ValueError("missing shared inputs directory")
    if not hashes.exists() and any(
        read(path).get("eligible") for path in (study / "attempts").glob("*/*/*/outcome.json")
    ):
        raise ValueError("missing shared inputs checksum")
    if hashes.exists() and hashes.read_text() != evidence.checksums(study / "inputs"):
        raise ValueError("shared inputs checksum mismatch")


def cell_dir(study, cell):
    return study / "attempts" / str(cell["block"]) / cell["variant"]


def history(study, cell):
    base = cell_dir(study, cell)
    return sorted((p for p in base.glob("*") if p.name.isdigit()), key=lambda p: int(p.name))


def records(path):
    with path.open() as stream:
        for line in stream:
            yield json.loads(line)


def _check(folder, result):
    if result["verification"].get("ok") is not True:
        raise ValueError("verification failed")
    if not isinstance(result.get("business_digest"), str) or not result["business_digest"]:
        raise ValueError("missing business digest")
    measured = 0
    for q in records(folder / "queries.jsonl"):
        if q.get("error") or q.get("timeout"):
            raise ValueError("query failed or timed out")
        if q["phase"] == "measure" and not q.get("missed"):
            if type(q["elapsed_ns"]) is not int or q["elapsed_ns"] < 0:
                raise ValueError("invalid elapsed_ns")
            measured += 1
    if not measured:
        raise ValueError("no measured queries")
    samples = 0
    for sample in records(folder / "samples.jsonl"):
        if sample.get("error_rows") or sample.get("unselected_rows") or sample.get("probe_timeout"):
            raise ValueError("loader rejected input or probe timed out")
        samples += 1
    if not samples:
        raise ValueError("missing telemetry")


def run_cell(study, definition, cell, runtime):
    previous = history(study, cell)
    number = int(previous[-1].name) + 1 if previous else 1
    directory = cell_dir(study, cell) / str(number)
    directory.mkdir(parents=True)
    workspace = "trial" + uuid.uuid4().hex[:15]
    owner = cell | {"attempt": number, "workspace": workspace, "study": study.name}
    config = definition["configs"][cell["variant"]] | {
        "workspace": workspace, "inputs_dir": str(study / "inputs"),
    }
    manifest = owner | {"started_at": now(), "resolved_sha256": sha(study / "resolved.json")}
    write(directory / "manifest.json", manifest)
    (directory / "profiles").mkdir()
    definitions = directory / "definitions"
    definitions.mkdir()
    write(definitions / "config.json", config)
    (definitions / "query.sql").write_text(definition["sql"][cell["variant"]])
    reason = cleanup_error = ""
    try:
        verify_inputs(study)
        result = runtime.run_trial(config, directory)
        write(directory / "verification.json", result["verification"])
        manifest["runtime"] = {key: value for key, value in result.items() if key != "verification"}
        _check(directory, result)
        if "daily_strategy" in config:
            from benchmarks.starrocks.recording import validate
            validate(directory, config)
        verify_inputs(study)
        if not (study / "inputs.sha256").exists():
            (study / "inputs.sha256").write_text(evidence.checksums(study / "inputs"))
    except BaseException as exc:
        reason = f"{type(exc).__name__}: {exc}"
        if isinstance(getattr(exc, "result", None), dict):
            # The oracle may include SQL Decimals and timestamps in its mismatch sample.
            write(directory / "verification.json", json.loads(json.dumps(exc.result, default=str)))
        if not isinstance(exc, Exception):
            raise
    finally:
        try:
            runtime.cleanup(workspace)
        except Exception as exc:
            cleanup_error = str(exc) or type(exc).__name__
            reason = reason or f"cleanup failed for {workspace}"
        write(directory / "manifest.json", manifest)
        evidence.seal(directory, cell | {
            "attempt": number, "status": "failed" if reason else "complete",
            "eligible": not reason, "reason": reason, "cleanup_error": cleanup_error,
        })
    return directory
