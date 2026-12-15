"""Offline evidence contains no references to ephemeral Compose or Bazel files."""

import hashlib
import json
import os
import platform
import re
import subprocess
import tarfile
from datetime import datetime, timezone
from importlib import metadata
from pathlib import Path

from jsonschema import Draft202012Validator

from .resolve import ROOT

OUTCOME = Draft202012Validator(json.loads((ROOT / "results/schema.json").read_text()))


def now():
    return datetime.now(timezone.utc).isoformat()


def read(path):
    return json.loads(path.read_text())


def write(path, data):
    """Only publish complete JSON, including for the final terminal marker."""
    temp = path.with_suffix(path.suffix + ".tmp")
    with temp.open("w") as stream:
        json.dump(data, stream, allow_nan=False, indent=2, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
    temp.replace(path)


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def checksums(folder, skip=()):
    return "".join(
        f"{sha(path)}  {path.relative_to(folder)}\n"
        for path in sorted(folder.rglob("*"))
        if path.is_file() and str(path.relative_to(folder)) not in skip
    )


def results():
    return Path(os.environ.get("USAGE_RESULTS_DIR", ".usage-runs")).resolve()


def study_path(name):
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,62}", name):
        raise ValueError("study IDs must be 1-63 letters, digits, hyphens or underscores")
    path = results() / name
    if path.is_symlink():
        raise ValueError("study directory cannot be a symlink")
    return path


def source(snapshot=None):
    """Capture relevant code only. Never archive the worktree or a user's .env."""
    paths = [
        "benchmarks/starrocks", "schemas/usage", "producers/usage-generator-java",
        "jobs/flink/usage-aggregation-java", "scripts/usage", "infra/usage", "infra/starrocks",
        "scripts/BUILD.bazel", "scripts/usage_progress.py", "scripts/usage_grafana.py",
        "compose.usage.yaml", "compose.daily.yaml", "infra/kafka/Dockerfile", "infra/kafka/jmx-exporter.yaml", "compose.telemetry.yaml", "compose.grafana.yaml", "infra/grafana/provisioning.yaml",
        "infra/grafana/dashboards/usage.json", "MODULE.bazel", "MODULE.bazel.lock", "requirements.lock",
        ".bazelversion", ".bazelrc", "BUILD.bazel", "maven_install.json",
        *sorted(Path(".").glob("*.bzl")),
    ]
    suffixes = {".py", ".java", ".avsc", ".yaml", ".sh", ".sql", ".json", ".bazel", ".bzl", ".lock"}
    files = []
    for entry in map(Path, paths):
        if entry.is_file():
            files.append(entry)
        elif entry.is_dir():
            files.extend(
                p for p in entry.rglob("*")
                if p.is_file() and (p.suffix in suffixes or p.name == "Dockerfile")
                and not any(part.startswith(".") for part in p.parts)
            )
    if snapshot:
        with tarfile.open(snapshot, "x:gz", dereference=True) as archive:
            for path in sorted(files):
                archive.add(path, arcname=str(path))
    versions = {"python": platform.python_version()}
    for package in ("pyyaml", "jsonschema", "pymysql", "kafka-python"):
        try:
            versions[package] = metadata.version(package)
        except metadata.PackageNotFoundError:
            versions[package] = "unknown"
    try:
        git = subprocess.check_output(["git", "rev-parse", "HEAD"], stderr=subprocess.DEVNULL, text=True).strip()
        dirty = subprocess.check_output(
            ["git", "status", "--short", "--", *paths], stderr=subprocess.DEVNULL, text=True
        ).splitlines()
    except (OSError, subprocess.CalledProcessError):
        git, dirty = "unknown", []
    return {"git": git, "changes": dirty, "files": {str(p): sha(p) for p in sorted(files)}, "versions": versions}


def check_source(old, new):
    if old["files"] != new["files"] or old["versions"] != new["versions"]:
        raise ValueError("trial source or toolchain drift, start a new study")


def load(study):
    if sha(study / "resolved.json") != (study / "resolved.sha256").read_text().strip():
        raise ValueError("resolved definition checksum mismatch")
    data = read(study / "resolved.json")
    for name, expected in data["artifacts"].items():
        if sha(study / name) != expected:
            raise ValueError(f"{name} checksum mismatch")
    return data


def seal(folder, outcome):
    hashes = folder / "checksums.sha256"
    hashes.write_text(checksums(folder))
    terminal = outcome | {"checksums_sha256": sha(hashes), "finished_at": now(), "version": 1}
    OUTCOME.validate(terminal)
    write(folder / "outcome.json", terminal)


def inspect(folder, cell):
    """Check one attempt without discarding corrupt or partial attempts."""
    invalid = {"eligible": False, "status": "incomplete", "reason": "no terminal outcome"}
    if not (folder / "outcome.json").is_file():
        return invalid
    try:
        outcome = read(folder / "outcome.json")
        if not OUTCOME.is_valid(outcome):
            raise ValueError("invalid terminal outcome")
        if any(outcome[k] != v for k, v in cell.items()) or str(outcome["attempt"]) != folder.name:
            raise ValueError("attempt identity mismatch")
        hashes = folder / "checksums.sha256"
        if (sha(hashes) != outcome["checksums_sha256"]
                or hashes.read_text() != checksums(folder, ("checksums.sha256", "outcome.json"))):
            raise ValueError("checksum mismatch")
        if outcome["eligible"] and read(folder / "verification.json").get("ok") is not True:
            raise ValueError("verification failed")
        return outcome
    except (ValueError, OSError, KeyError, TypeError) as error:
        return invalid | {"status": "corrupt", "reason": str(error)}
