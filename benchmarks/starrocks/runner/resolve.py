"""Resolve one controlled change into explicit configurations without provisioning."""

import json
import math
from datetime import datetime
from pathlib import Path

import yaml
from jsonschema import Draft202012Validator

from .schedule import schedule

ROOT = Path(__file__).parent.parent
DEFAULTS = {"path": "direct", "environment": "local", "batch_s": 5, "flush_s": 10, "checkpoint_s": 10}


class _StrictLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        self.flatten_mapping(node)
        seen = set()
        for key, _ in node.value:
            field = self.construct_object(key)
            if type(field) is not str or field in seen:
                raise ValueError(f"invalid or duplicate field {field!r} at {key.start_mark}")
            seen.add(field)
        return super().construct_mapping(node, deep)


def resolve(text, blocks=None):
    from benchmarks.starrocks.workloads.resolve import QUERIES, resolve as query_sql

    spec = yaml.load(text, Loader=_StrictLoader)
    if isinstance(spec, dict) and spec.get("experiment") == "user-daily-strategy":
        from benchmarks.starrocks.experiments.user_daily_strategy import define
        return define({k: v for k, v in spec.items() if k != "experiment"}).resolve(blocks)
    schema = json.loads((ROOT / "experiments/schema.json").read_text())
    error = next(Draft202012Validator(schema).iter_errors(spec), None)
    if error:
        raise ValueError(f"{error.json_path}: {error.message}")
    # JSON Schema accepts 1.0 for integer. Prevent floats entering range(), JVM counts, etc.
    for group in (spec, spec["input"], spec["timing"], spec["workload"], *spec["variants"].values()):
        for k, v in group.items():
            if isinstance(v, float) and (k != "feature_density" or not math.isfinite(v)):
                raise ValueError(f"invalid number for {k}")
    epoch = datetime.fromisoformat(spec["input"]["epoch_utc"])
    if epoch.hour or epoch.minute or epoch.second:
        raise ValueError("use UTC midnight to align calendar buckets")
    baseline = spec["baseline"]
    if baseline not in spec["variants"]:
        raise ValueError("missing baseline variant")
    factor = spec["factor"]
    if factor in spec:
        raise ValueError(f"set {factor} only in the variants")
    if blocks is not None and blocks < 1:
        raise ValueError("blocks must be positive")
    shared = {k: spec[k] for k in (*DEFAULTS, "layout", "input", "workload", "timing") if k in spec}
    source = spec["input"]
    if source["mode"] != "live" and ("probe_every" in source or spec.get("metric") == "probe_p95_ms"):
        raise ValueError("visibility measurements require live input")
    cadence = max(2, source["rate_eps"]) if source["mode"] == "live" else 0
    shared["input"] = {"history_days": 1, "late_every": 0, "probe_every": cadence} | source
    configs = {}
    templates = {}
    values = set()
    query = spec["workload"]
    timing = spec["timing"]
    count = (timing["warmup_s"] + timing["measure_s"]) * spec["input"]["rate_eps"]
    for name, changes in spec["variants"].items():
        if set(changes) != {factor} or changes[factor] in values:
            raise ValueError(f"{name} must vary only {factor} with a distinct value")
        values.add(changes[factor])
        config = DEFAULTS | shared | changes | {"events": count}
        if "layout" not in config:
            raise ValueError("missing layout")
        if config["path"] == "flink" and config["environment"] != "local":
            raise ValueError("Flink requires an isolated local-flink workspace")
        if config["path"] == "flink" and config["checkpoint_s"] > 300:
            raise ValueError("checkpoint interval exceeds the job limit")
        if config["path"] == "flink" and config["layout"] != "usage_user_hourly":
            raise ValueError("Flink supports usage_user_hourly only")
        if config["path"] != "flink" and factor in ("flush_s", "checkpoint_s"):
            raise ValueError(f"{factor} only affects Flink trials")
        templates[name] = ";\n\n".join(
            f"-- {meter}\n" + query_sql(config["layout"], query["id"], query["projection"], meter)
            for meter in source["meters"]
        )
        configs[name] = config

    if query["cache"] != "warm":
        if source["mode"] != "history" or any(c["environment"] != "hybrid" for c in configs.values()):
            raise ValueError("cache probes require preloaded hybrid history")
        if query["cache"] == "cold":
            if timing["warmup_s"] or query["clients"] != 1 or spec.get("metric") == "qps":
                raise ValueError("cold is one profiled first read per block, with no warm-up or QPS")
        else:
            hours = QUERIES[query["id"]].get("hours")
            if not hours or shared["input"]["history_days"] * 24 < 2 * hours:
                raise ValueError("mixed reads need two disjoint historical ranges")
    trials = list(schedule(configs, baseline, blocks or spec["blocks"]))
    return {
        "version": 1, "id": spec["id"], "question": spec["question"], "factor": factor,
        "metric": spec.get("metric", "query_p95_ms"), "baseline": baseline,
        "interpretation": spec.get("interpretation", ""),
        "overrides": {"blocks": blocks} if blocks is not None else {},
        "configs": configs, "sql": templates, "trials": trials,
        "trial_count": len(trials),
        # Budget for framed records, diagnostics, and warm-up. Also enforce a live free-space check.
        "estimated_bytes": len(trials) * (count * 4096 + 1024 * 1024),
    }
