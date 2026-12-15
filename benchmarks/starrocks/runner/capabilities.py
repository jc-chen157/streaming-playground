"""Persist successful fixture evidence separately from repeatable study definitions."""

from .evidence import check_source, now, read, results, source, write


def _validate(profile, proof):
    if profile == "local-flink":
        if proof.get("read_committed") is not True:
            raise ValueError("Flink requires committed-only load evidence")
    elif profile in ("hybrid", "nvme"):
        expected = "CN" if profile == "hybrid" else "BE"
        if proof.get("role") != expected or proof.get("nvme") is not True:
            raise ValueError(f"{profile} requires an NVMe {expected}")
        if profile == "hybrid" and (
            proof.get("volume_active") is not True or proof.get("cache_bytes", 0) <= 0
        ):
            raise ValueError("hybrid requires active volume and positive cache capacity")
    else:
        raise ValueError(f"unknown qualification {profile}")


def qualify(profile, evidence):
    _validate(profile, evidence)
    path = results() / ".qualifications"
    path.mkdir(parents=True, exist_ok=True)
    write(path / f"{profile}.json", {"checked": now(), "evidence": evidence, "source": source()})


def required(definition):
    profiles = set()
    for config in definition["configs"].values():
        if config["path"] == "flink":
            profiles.add("local-flink")
        if config["environment"] != "local":
            profiles.add(config["environment"])
    return sorted(profiles)


def proofs(definition):
    out = {}
    daily = definition.get("factor") == "daily_strategy"
    for profile in required(definition):
        path = results() / ".qualifications" / f"{profile}.json"
        if not path.is_file():
            case = "daily" if daily else "flink-recovery" if profile == "local-flink" else "storage"
            raise ValueError(f"missing qualification: ./scripts/usage check --case {case} --profile {profile}")
        doc = read(path)
        _validate(profile, doc["evidence"])
        if daily and not doc["evidence"].get("dual_output", {}).get("ok"):
            raise ValueError("Daily recovery required: ./scripts/usage check --case daily --profile local-flink")
        try:
            check_source(doc["source"], source())
        except ValueError as error:
            if daily:
                raise ValueError("Requalify changed source: ./scripts/usage check --case daily --profile local-flink") from error
            raise
        out[profile] = doc
    return out
