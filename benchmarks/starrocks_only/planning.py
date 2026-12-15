"""Strict plain-data configuration. No services or filesystem mutations during preview."""

from copy import deepcopy
from datetime import datetime, timedelta
import os
from pathlib import Path
import random

import yaml

from benchmarks.starrocks_only import layouts

DEFAULT = Path(__file__).parent / "experiments/daily-history.yaml"


class Unique(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        self.flatten_mapping(node)
        seen = set()
        for key, _ in node.value:
            name = self.construct_object(key)
            if not isinstance(name, str) or name in seen:
                raise ValueError(f"Invalid or duplicate setting {name}")
            seen.add(name)
        return super().construct_mapping(node, deep)


def _merge(default, supplied, prefix=""):
    if not isinstance(supplied, dict):
        raise ValueError(f"Expected a mapping at {prefix or 'root'}")
    cfg = deepcopy(default)
    for name, value in supplied.items():
        path = prefix + name
        if name not in cfg:
            raise ValueError(f"Unknown setting {path}")
        template = cfg[name]
        if isinstance(template, dict):
            value = _merge(template, value, path + ".")
        elif type(template) is int:
            if type(value) is not int or value < (0 if name in ("seed", "mv_refresh_partitions") else 1):
                raise ValueError(f"Invalid integer for {path}")
        elif type(template) is float:
            if type(value) not in (int, float) or not 0 <= value <= 1:
                raise ValueError(f"Expected density from 0 to 1 at {path}")
        elif type(value) is not type(template):
            raise ValueError(f"Invalid type for {path}")
        cfg[name] = value
    return cfg


def resolve(overrides, blocks=None):
    defaults = yaml.load(DEFAULT.read_text(), Loader=Unique)
    c = _merge(defaults, overrides)
    if blocks is not None:
        if type(blocks) is not int or blocks <= 0:
            raise ValueError("blocks must be positive")
        c["blocks"] = blocks
    if "USAGE_GRAFANA" in os.environ:
        flag = os.environ["USAGE_GRAFANA"]
        if flag not in ("1", "0"):
            raise ValueError("USAGE_GRAFANA expects 0 or 1")
        c["grafana"] = flag == "1"
    h, p, writes, r, t, s = (
        c[k] for k in ("history", "population", "live", "reads", "timing", "starrocks")
    )
    if c["experiment"] != "daily-history" or c["profile"] != "starrocks-only":
        raise ValueError("Expected daily-history on starrocks-only")
    names = c["strategies"]
    if (
        any(not isinstance(n, str) or n not in layouts.INDEX for n in names)
        or len(set(names)) != len(names)
        or len(names) < 2
        or "query_time" not in names
    ):
        raise ValueError("Choose query_time and one or more distinct daily strategies")
    if s["replicas"] != 1 or s["memory_gib"] < 4:
        raise ValueError("This single-node profile needs one replica and at least 4 GiB")
    if h["load_workers"] > 4:
        raise ValueError("Use 1 to 4 preload workers within the writer heap")
    if h["users_per_organization"] < p["active_users_per_organization"]:
        raise ValueError("Active population exceeds history")
    if h["days"] < r["days"] or r["projection"] not in ("narrow", "full"):
        raise ValueError("Read range must fit history and projection must be narrow or full")
    end = datetime.strptime(h["end_utc"], "%Y-%m-%dT%H:%M:%SZ")
    if end != end.replace(hour=0, minute=0, second=0):
        raise ValueError("Align the exclusive query end to UTC midnight")
    if any(
        v >= 2**31
        for v in (
            *p.values(),
            h["days"],
            h["users_per_organization"],
            h["observations_per_hour"],
            writes["observations_per_s"],
        )
    ):
        raise ValueError("Configured value exceeds Java integer range")
    if max(h["seed"], writes["seed"]) > 2**63 - 1:
        raise ValueError("Seeds must fit in a signed long")
    live_s = t["warmup_s"] + t["ingest_s"] + t["mixed_s"]
    if live_s > 3600 or any(t[k] % writes["batch_s"] for k in ("warmup_s", "ingest_s", "mixed_s")):
        raise ValueError("Live phases require whole batches within the reserved hour")
    if writes["observations_per_s"] < 2 or writes["probe_s"] > writes["batch_s"]:
        raise ValueError("Need at least two observations per second and a probe per batch")
    if t["mixed_s"] != t["replay_s"] or min(t["mixed_s"], t["ingest_s"]) < 2 * c["sample_s"]:
        raise ValueError("Match mixed and replay durations and allow two sample intervals per scored phase")
    if r["clients"] > r["qps"] * t["mixed_s"]:
        raise ValueError("More clients than query slots")
    users = p["companies"] * p["organizations_per_company"] * h["users_per_organization"]
    hourly = users * len(layouts.METERS) * (h["days"] * 24 - 1)
    daily = users * len(layouts.METERS) * h["days"]
    live = live_s * writes["observations_per_s"]
    size = dict(
        hourly_rows=hourly,
        daily_rows=daily,
        seed_events=hourly * h["observations_per_hour"],
        live_events=live,
        final_events=hourly * h["observations_per_hour"] + live,
        live_batches=live_s // writes["batch_s"],
        mixed_requests=t["mixed_s"] * r["qps"],
        timed_floor_s=(live_s + t["replay_s"]) * len(names) * c["blocks"],
    )
    configs = {name: c | {"strategy": name} for name in names}
    trials = [
        dict(block=i + 1, variant=name)
        for i in range(c["blocks"])
        for name in (names[i % len(names) :] + names[: i % len(names)])
    ]
    return dict(
        version=1,
        config=c,
        configs=configs,
        trials=trials,
        trial_count=len(trials),
        baseline="query_time",
        sizing=size,
        metric="query_p95_ms",
        ddl={name: layouts.definitions("preview", cfg) for name, cfg in configs.items()},
        sql={
            name: {m: layouts.statement("preview", cfg, m) for m in layouts.METERS}
            for name, cfg in configs.items()
        },
    )


def read(path, blocks=None):
    return resolve(yaml.load(Path(path).read_text(), Loader=Unique), blocks)


def fixture():
    d = resolve(
        dict(
            history=dict(days=2, users_per_organization=2, load_workers=2),
            population=dict(companies=1, organizations_per_company=1, active_users_per_organization=2),
            reads=dict(days=2, clients=2, qps=3),
            live=dict(observations_per_s=4, batch_s=2),
            starrocks=dict(cpus=2, memory_gib=4, buckets=1),
            timing=dict(warmup_s=4, ingest_s=6, mixed_s=8, replay_s=8, drain_timeout_s=60),
            sample_s=2,
            refresh_s=5,
            blocks=1,
        )
    )
    for cfg in d["configs"].values():
        cfg["fixture"] = True
    d["config"]["fixture"] = True
    d["mode"] = "Qualification only"
    # Qualify scheduling and task-history readiness before other isolated checks.
    d["trials"].sort(key=lambda cell: cell["variant"] != "async_mv")
    return d


def trace(cfg):
    r, p = cfg["reads"], cfg["population"]
    end = datetime.fromisoformat(cfg["history"]["end_utc"])
    start = end - timedelta(days=r["days"])
    rng = random.Random(cfg["live"]["seed"])
    for seq in range(r["qps"] * cfg["timing"]["mixed_s"]):
        params = dict(
            company_id=rng.randint(1, p["companies"]),
            organization_id=rng.randint(1, p["organizations_per_company"]),
            user_id=rng.randint(1, p["active_users_per_organization"]),
            meter_id=rng.choice(layouts.METERS),
            start_ms=int(start.timestamp()) * 1000,
            end_ms=int(end.timestamp()) * 1000,
        )
        if seq % 4 == 0:
            params.update(company_id=1, organization_id=1, user_id=1, meter_id="api_requests")
        yield dict(sequence=seq, offset_ns=seq * 10**9 // r["qps"], params=params)


def calibration(path):
    """One unscored hourly trial with the requested seed, arrival rate, trace mix and client count."""
    cfg = read(path, 1)["config"]
    step = cfg["live"]["batch_s"]
    minimum = 2 * cfg["sample_s"]

    def window(target):
        return ((max(target, minimum) + step - 1) // step) * step

    duration = window(30)
    cfg["timing"].update(warmup_s=window(20), ingest_s=window(10), mixed_s=duration, replay_s=duration)
    d = resolve(cfg)
    d["mode"] = "Calibration only"
    d["trial_count"] = 1
    d["trials"] = [{"block": 1, "variant": "query_time"}]
    d["sizing"]["timed_floor_s"] //= len(cfg["strategies"])
    for key in ("ddl", "sql", "configs"):
        d[key] = {"query_time": d[key]["query_time"]}
    d["config"]["strategies"] = ["query_time"]
    return d
