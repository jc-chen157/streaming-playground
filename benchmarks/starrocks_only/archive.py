"""Portable study evidence and strict offline selection for Experiment 02."""

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

from . import layouts, recording, stream_load, truth


def now():
    return datetime.now(timezone.utc).isoformat()


def read(path):
    return json.loads(path.read_bytes())


def write(path, data):
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, sort_keys=True, indent=2, allow_nan=False) + "\n")
    tmp.replace(path)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def fingerprint(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def source():
    package = Path("benchmarks/starrocks_only")
    files = [
        Path(s)
        for s in (
            "scripts/usage-starrocks",
            "schemas/usage/usage-schemas.yaml",
            ".bazelversion",
            ".bazelrc",
            "MODULE.bazel",
            "maven_install.json",
            "requirements.lock",
        )
    ]
    files.extend(
        p
        for p in package.rglob("*")
        if p.is_file()
        and p.suffix in (".py", ".java", ".yaml", ".json", ".bazel")
        and "experiments" not in p.parts
    )
    return {str(p): digest(p) for p in files}


def inputs(study):
    return {p.name: digest(p) for p in (study / "inputs").iterdir() if p.is_file()}


def files(folder):
    return {
        str(p.relative_to(folder)): digest(p)
        for p in sorted(folder.rglob("*"))
        if p.is_file() and p not in (folder / "checksums.json", folder / "outcome.json")
    }


def definition(study):
    path = study / "resolved.json"
    if digest(path) != (study / "resolved.sha256").read_text().strip():
        raise ValueError("Study definition checksum mismatch")
    data = read(path)
    if data["inputs"] != inputs(study):
        raise ValueError("Study input checksum mismatch")
    return data


def records(path):
    with path.open() as file:
        for line in file:
            yield json.loads(line)


def check_measurements(folder, cfg, d, slots):
    recording.validate(folder, cfg)
    receipt_files = [read(folder / (name + ".json"))["loads"] for name in ("preload", "live")]
    stream_load.check_receipts(receipt_files[0] + receipt_files[1], records(folder / "loads.jsonl"))
    for jobs, expected in zip(receipt_files, ("seed_events", "live_events")):
        destinations = set(stream_load.grains(cfg))
        if d.get("snapshot") and expected == "seed_events":
            destinations.remove("hourly")
        if {j["grain"] for j in jobs} != destinations:
            raise ValueError("Unexpected destination")
        for grain in destinations:
            side = [j for j in jobs if j["grain"] == grain]
            if sum(j["logical_count"] for j in side) != d["sizing"][expected]:
                raise ValueError(f"Incomplete logical input for {grain}")
            if expected == "live_events" and len(side) != d["sizing"]["live_batches"]:
                raise ValueError(f"Missing publication for {grain}")
    verified = read(folder / "verification.json")
    if not verified["ok"] or verified["event_count"] != d["sizing"]["final_events"]:
        raise ValueError("Wrong merged total")
    seed = read(folder / "seed-verification.json")
    if not seed["ok"] or seed["event_count"] != d["sizing"]["seed_events"]:
        raise ValueError("Invalid seed")
    if ref := d.get("snapshot"):
        original = read(folder.parents[3] / "inputs/snapshot.json")
        if (
            read(folder / "environment.json")["inventory"]["image"] != ref["image"]
            or original["event_count"] != seed["event_count"]
            or fingerprint(original) != ref["proof_sha256"]
            or ref["history"] != d["history"]["id"]
            or original["days"] != seed["days"]
        ):
            raise ValueError("Mismatched snapshot evidence")
        truth.check_restored(original, seed["versions"], set(seed["days"]))
        expected = set() if cfg["strategy"] == "query_time" else set(original["days"])
        if set(seed["rescanned"]) != expected:
            raise ValueError("Incomplete daily snapshot verification")
    seen, scans = set(), set()
    for item in records(folder / "queries.jsonl"):
        phase, seq = item["phase"], item["sequence"]
        if (
            phase not in ("measure", "settled")
            or not 0 <= seq < len(slots)
            or (phase, seq) in seen
            or item["params"] != slots[seq]["params"]
        ):
            raise ValueError("Mismatched request trace")
        if item["missed"] or item.get("error") or item.get("elapsed_ns", 0) <= 0:
            raise ValueError(f"Missed or failed {phase} slot {seq}. Check client capacity and offered QPS.")
        seen.add((phase, seq))
        if item.get("scan"):
            layouts.check_profile((folder / item["profile_file"]).read_text(), cfg)
            scans.add(phase)
    if len(seen) != 2 * len(slots) or scans != {"measure", "settled"}:
        raise ValueError("Missing query slots or physical scan evidence")
    probes = list(records(folder / "probes.jsonl"))
    expected = d["live"]["probes"]
    if (
        len(probes) != len(expected)
        or sorted(r["meter"] for r in probes) != sorted(expected)
        or any(min(row[k] for k in ("hourly_release_ms", "daily_release_ms")) < 0 for row in probes)
    ):
        raise ValueError("Missing or invalid visibility evidence")


def seal(folder, cell, attempt, reason):
    write(folder / "checksums.json", files(folder))
    write(
        folder / "outcome.json",
        dict(
            cell,
            attempt=attempt,
            eligible=not reason,
            status="failed" if reason else "complete",
            reason=reason,
            finished_at=now(),
            checksum=digest(folder / "checksums.json"),
        ),
    )


def identify(folder, study, cell):
    manifest = read(folder / "manifest.json")
    if (
        manifest["study"] != study.name
        or manifest["attempt"] != int(folder.name)
        or any(manifest[k] != v for k, v in cell.items())
        or manifest["definition"] != digest(study / "resolved.json")
    ):
        raise ValueError("Attempt identity mismatch")
    return manifest


def select(study):
    """Inspect sealed successes even when old failed or interrupted attempts remain."""
    d = definition(study)
    slots = list(records(study / "inputs/trace.jsonl"))
    chosen, issues = [], []
    for cell in d["trials"]:
        variant = cell["variant"]
        root = study / "attempts" / str(cell["block"]) / variant
        for path in sorted((p for p in root.glob("*") if p.name.isdigit()), key=lambda p: int(p.name)):
            if not (path / "outcome.json").is_file():
                continue
            try:
                outcome = read(path / "outcome.json")
                if not outcome["eligible"]:
                    continue
                manifest = identify(path, study, cell)
                if outcome["checksum"] != digest(path / "checksums.json") or read(
                    path / "checksums.json"
                ) != files(path):
                    raise ValueError("Attempt checksum mismatch")
                check_measurements(path, d["configs"][variant], d, slots)
                env = manifest["runtime"]["container"]
                proof = read(path / "verification.json")
                key = dict(
                    history=manifest["history"],
                    live=manifest["live"],
                    trace=d["inputs"]["trace.jsonl"],
                    environment=env,
                    truth=fingerprint(proof["days"]),
                )
                if manifest["history"] != d["history"]["id"] or manifest["live"] != d["live"]["id"]:
                    raise ValueError("Attempt uses different input")
                chosen.append(dict(cell, attempt=int(path.name), identity=key))
                break
            except (ValueError, KeyError, TypeError, OSError, RuntimeError) as error:
                issues.append(f"{cell['block']}/{variant}/{path.name}: {error}")
    blocks = []
    for i in range(1, d["config"]["blocks"] + 1):
        group = [row for row in chosen if row["block"] == i]
        issue = ""
        if len(group) != len(d["configs"]):
            issue = "Incomplete matched block"
        elif any(row["identity"] != group[0]["identity"] for row in group):
            issue = "Mismatched image, resources, inputs or verified rows"
        blocks.append(dict(block=i, eligible=not issue, reason=issue))
    write(study / "selection.json", chosen)
    write(study / "pairs.json", blocks)
    write(study / "exclusions.json", issues)
    return chosen, blocks, issues
