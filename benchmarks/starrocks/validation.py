"""Checks for a bounded stream, including deliberately rejected data."""
import json
import time

from benchmarks.starrocks import producer
from benchmarks.starrocks.clients.python import runner
from benchmarks.starrocks.database import database, loading, query
from benchmarks.starrocks.layouts import loader
from benchmarks.starrocks.layouts.project import TABLES
from benchmarks.starrocks.verification import truth
from benchmarks.starrocks.workloads.resolve import QUERIES


def compare_query(conn, name, layout, root):
    entity, grain = layout.split("_")[1:] if layout != "raw" else ("user", "hourly")
    workload = next(key for key, spec in QUERIES.items()
                    if spec["entity"] == entity and spec["grain"] == grain)
    start = 1767225600000 + (9 * 3600000 if grain == "10m" else 0)
    params = dict(company_id=1, organization_id=1, user_id=1, meter_id="api_requests",
                  start_ms=start, end_ms=start + QUERIES[workload].get("hours", 0) * 3600000)
    samples = []
    for projection in ["narrow", "full"]:
        args = (conn, name, layout, workload, projection, params)
        plan = runner.explain(*args)
        if layout.lower() not in plan.lower():
            raise AssertionError(f"unexpected scan plan {plan}")
        sample, rows = runner.run(*args, profile=True)
        if sample["error"]:
            raise RuntimeError(sample["error"])
        truth.verify_query(rows, producer.events(root), *args[3:])
        (root / f"{layout}-{projection}.json").write_text(json.dumps({"plan": plan, **sample}))
        samples.append(sample["elapsed_ns"])
    return samples


def one_layout(state, conn, name, layout, root, manifest, with_queries=False):
    starts = producer.partitions(manifest, "start")
    last = {p: off - 1 for p, off in producer.partitions(manifest, "end").items()}
    with loading(state, conn, name, layout, starts) as sql:
        (root / f"{layout}.json").write_text(json.dumps(sql))
        loader.wait(conn, name, layout, manifest["count"], last_offsets=last)
        result = truth.verify(conn, name, layout, producer.events(root))
        if with_queries:
            result["elapsed_ns"] = compare_query(conn, name, layout, root)
        return result


def negative(state, root):
    manifest = producer.publish(state, root, {"count": 1, "fixture": "invalid"})
    with database(state) as (conn, name):
        with loading(state, conn, name, "raw", producer.partitions(manifest, "start")):
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                status = loader.status(conn, name, "raw")
                if status["loaded_rows"] or query(conn, f"SELECT COUNT(*) FROM {name}.raw")[0][0]:
                    raise AssertionError("malformed fixture was accepted")
                # A deserializer failure can abort the whole task before row accounting.
                reason = status["reason"].lower()
                if status["error_rows"] or ("deserializ" in reason and "avro" in reason
                        and int(status["statistic"].get("abortedTaskNum", 0)) > 0):
                    return {"state": status["state"], "reason": status["reason"],
                            "rejected": status["error_rows"], "loaded": 0}
                time.sleep(1)
            raise TimeoutError(f"no explicit Avro rejection: {status}")


def check_database(state, root, case):
    if case in ("flink-recovery", "end-to-end"):
        from benchmarks.starrocks.flink import recover
        return recover(state, root, case)
    if state["profile"] == "kafka":
        raise ValueError("need a StarRocks workspace")
    if case == "storage":
        from benchmarks.starrocks.environments.preflight import inspect
        proof = inspect(state)
    manifest = producer.publish(state, root, {"fixture": "direct", "count": 11})
    selected = list(TABLES) if case == "layouts" else ["raw", "usage_user_hourly"]
    results = {}
    with database(state) as (conn, name):
        results["version"] = query(conn, "SELECT current_version()")[0][0]
        for layout in selected:
            results[layout] = one_layout(state, conn, name, layout, root, manifest, case in ("query", "layouts", "storage"))
    if case == "direct":
        wide = root / "wide"
        meta = producer.publish(state, wide, {"fixture": "wide", "count": 4})
        with database(state) as (conn, name):
            for layout in selected:
                results["wide_" + layout] = one_layout(state, conn, name, layout, wide, meta)
        duplicate = root / "duplicate"
        meta = producer.publish(state, duplicate, {"fixture": "duplicate", "count": 2})
        with database(state) as (conn, name):
            results["duplicate"] = one_layout(state, conn, name, "usage_user_hourly", duplicate, meta)
            rows = list(producer.events(duplicate))
            if rows[0] != rows[1] or results["duplicate"]["rows"] != 1:
                raise AssertionError("expected two identical increments for one aggregate key")
            results["duplicate"]["received"] = 2
            results["duplicate"]["unique_ids"] = 1
        results["malformed"] = negative(state, root / "negative")
    if case == "storage":
        from benchmarks.starrocks.runner.capabilities import qualify
        qualify(state["profile"], proof)
        results["storage"] = proof
    return results
