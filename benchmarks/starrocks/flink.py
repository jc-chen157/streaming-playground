"""Submit and verify the isolated Java 21 Flink comparison job."""
import json
import re
import secrets
import subprocess
import time

from kafka import KafkaConsumer, KafkaProducer, TopicPartition

from benchmarks.starrocks import build, producer, stack
from benchmarks.starrocks.database import database, loading, query
from benchmarks.starrocks.layouts import loader
from benchmarks.starrocks.verification import truth

LAYOUT = "usage_user_hourly"
MAIN = "dev.streamingplayground.usage.UsageAggregationJob"


def _rest(state, path):
    return stack.http(f"http://127.0.0.1:{state['ports']['flink']}{path}")


def _compose(state, *args):
    return stack.compose(state, "--profile", "flink", *args, capture=True, timeout=90)


def _running(state, job_id):
    details = _rest(state, "/jobs/" + job_id)
    if details["state"] in {"FAILED", "FINISHED", "CANCELED"}:
        failure = _rest(state, f"/jobs/{job_id}/exceptions").get("root-exception")
        raise RuntimeError(f"Flink job {job_id} ended unexpectedly: {failure}")
    return (details["state"] == "RUNNING" and details["jid"] == job_id
            and all(v["status"] == "RUNNING" for v in details["vertices"]))


def submit(state, flush_s, checkpoint_s, *, plan=None, jar=None, directory=None):
    """Starts from earliest, so run only on an isolated topic pair."""
    if state["profile"] != "local-flink":
        raise ValueError("Flink needs a local-flink workspace")
    jar = jar or build.artifact("jobs/flink/usage-aggregation-java", "job_deploy.jar")
    _compose(state, "cp", str(jar), "jobmanager:/tmp/usage.jar")
    for service in ("jobmanager", "taskmanager"):
        version = _compose(state, "exec", "-T", service, "java", "--version")
        if not re.search(r"\b21\.", version):
            raise RuntimeError(f"{service} JVM is not Java 21: {version}")
    run = secrets.token_hex(10)
    outputs = plan.args() if plan else ["--output-topic", stack.DELTA]
    args = ["--bootstrap", "kafka:29092", "--registry", "http://registry:8080" + stack.REGISTRY,
            "--topic", stack.RAW, *outputs, "--run-id", run,
            "--flush-ms", str(round(flush_s * 1000)), "--checkpoint-ms", str(round(checkpoint_s * 1000))]
    if directory:
        (directory / "flink-args.json").write_text(json.dumps(args, indent=2))
    try:
        output = _compose(state, "exec", "-T", "jobmanager", "flink", "run", "-d",
                          "-c", MAIN, "/tmp/usage.jar", *args)
    except subprocess.CalledProcessError as error:
        raise RuntimeError(f"Flink submission failed: {error.stdout} {error.stderr}") from error
    match = re.search(r"JobID\s+([a-f0-9]{32})", output)
    if not match:
        raise RuntimeError(f"Missing job ID in {output}")
    job_id = match[1]
    try:
        stack.eventually(lambda: _running(state, job_id), 90)
        details = _rest(state, "/jobs/" + job_id)
        if details["name"] != "usage-aggregation-" + run:
            raise RuntimeError("Unexpected Flink job")
        if directory:
            (directory / "flink-graph.json").write_text(json.dumps(details, indent=2))
        if plan:
            graph = " ".join(v["name"] for v in details["vertices"])
            for branch in ("hourly", "daily"):
                expected = branch == "hourly" or bool(plan.daily_topic)
                for op in ("deltas", "output"):
                    if (f"usage-{branch}-{op}" in graph) != expected:
                        raise RuntimeError(f"unexpected {branch} branch in {graph}")
        state["flink_flush_s"] = flush_s
        return job_id
    except BaseException:
        cancel(state, job_id)
        raise


def cancel(state, job_id):
    if _rest(state, "/jobs/" + job_id)["state"] not in {"FINISHED", "FAILED", "CANCELED"}:
        _compose(state, "exec", "-T", "jobmanager", "flink", "cancel", job_id)
        stack.eventually(lambda: _rest(state, "/jobs/" + job_id)["state"] == "CANCELED", 30)


def _latest(state, job_id):
    return _rest(state, f"/jobs/{job_id}/checkpoints")["latest"]


def drain(state, job_id, timeout_s):
    """Require a checkpoint triggered after the last flush. SQL visibility is checked separately."""
    threshold = round((time.time() + state["flink_flush_s"]) * 1000)

    def completed():
        if _running(state, job_id):
            checkpoint = _latest(state, job_id).get("completed")
            if checkpoint and checkpoint["trigger_timestamp"] >= threshold:
                return checkpoint
        return None

    return stack.eventually(completed, timeout_s)


def _consumer(state, topic):
    consumer = KafkaConsumer(bootstrap_servers=stack.broker(state), enable_auto_commit=False,
                             isolation_level="read_uncommitted", auto_offset_reset="earliest")
    partitions = [TopicPartition(topic, i) for i in range(state["partitions"])]
    consumer.assign(partitions)
    return consumer, partitions


def _fresh(state):
    for topic in ([stack.RAW, stack.DELTA, stack.DAILY] if state.get("daily") else [stack.RAW, stack.DELTA]):
        consumer, partitions = _consumer(state, topic)
        try:
            if any(consumer.end_offsets(partitions).values()):
                raise ValueError(f"{topic} has previous input. Use a fresh local-flink workspace")
        finally:
            consumer.close()


def _restart_after_emit(state, job_id, root):
    """Interrupt an observed, uncommitted output and prove restoration of the prior checkpoint."""
    consumer, partitions = _consumer(state, stack.DELTA)
    try:
        consumer.seek_to_beginning(*partitions)
        binary = producer.generator()
        prior = drain(state, job_id, 60)
        producer.publish(state, root / "ten", {"count": 1, "fixture": "flink"}, binary=binary)
        emitted = stack.eventually(lambda: consumer.poll(timeout_ms=500, max_records=1), 20)
        msg = next(iter(emitted.values()))[0]
        _compose(state, "restart", "-t", "0", "taskmanager")
        stack.eventually(lambda: _running(state, job_id) and _latest(state, job_id).get("restored"), 90)
        restored = _latest(state, job_id)["restored"]
        if restored["id"] != prior["id"]:
            raise RuntimeError(f"Missed pre-commit restart window, expected checkpoint {prior['id']}, got {restored}")
        return prior, restored, msg
    finally:
        consumer.close()


def _abort_fixture(state, payload, partition):
    """Use identical open, aborted and committed payloads in a fresh loader on one partition."""
    txn = KafkaProducer(bootstrap_servers=stack.broker(state), transactional_id="abort-" + secrets.token_hex(8),
                        max_block_ms=30000, transaction_timeout_ms=90000)
    try:
        txn.init_transactions()
        txn.begin_transaction()
        first = txn.send(stack.DELTA, value=payload, partition=partition).get(timeout=15)
        with database(state) as (conn, name):
            with loading(state, conn, name, LAYOUT, {partition: first.offset}, delta=True):
                stack.eventually(lambda: loader.status(conn, name, LAYOUT)["state"] == "RUNNING", 30)
                # Leave the transaction open through two five-second load intervals.
                time.sleep(11)
                loader.check(loader.status(conn, name, LAYOUT))
                if query(conn, f"SELECT COUNT(*) FROM {name}.{LAYOUT}")[0][0] != 0:
                    raise AssertionError("Open Kafka transaction became visible")
                txn.abort_transaction()
                txn.begin_transaction()
                committed = txn.send(stack.DELTA, value=payload, partition=partition).get(timeout=15)
                txn.commit_transaction()
                status = loader.wait(conn, name, LAYOUT, 1, last_offsets={partition: committed.offset})
                return {"partition": partition, "aborted_offset": first.offset,
                        "committed_offset": committed.offset, "progress": status["progress"]}
    finally:
        txn.close(timeout=10)


def recover(state, root, case):
    from benchmarks.starrocks.runner.capabilities import qualify
    from benchmarks.starrocks.validation import negative, one_layout

    _fresh(state)
    root.mkdir(parents=True, exist_ok=True)
    from benchmarks.starrocks.experiments.user_daily_strategy import FlinkPlan
    plan = FlinkPlan(daily_topic=stack.DAILY) if state.get("daily") else None
    job_id = submit(state, 1, 15, plan=plan, directory=root)
    try:
        prior, restored, emitted = _restart_after_emit(state, job_id, root)
        with database(state) as (conn, name):
            starts = {p: 0 for p in range(state["partitions"])}
            with loading(state, conn, name, LAYOUT, starts, delta=True) as sql:
                (root / "delta-load.json").write_text(json.dumps(sql))
                first = drain(state, job_id, 60)
                loader.wait(conn, name, LAYOUT, 1)
                truth.verify(conn, name, LAYOUT, producer.events(root / "ten"))
                producer.publish(state, root / "two", {"count": 1, "fixture": "flink", "start_index": 1})
                final = drain(state, job_id, 60)
                progress = loader.wait(conn, name, LAYOUT, 2)
                events = [*producer.events(root / "ten"), *producer.events(root / "two")]
                if events[1]["occurredAt"] >= events[0]["occurredAt"]:
                    raise AssertionError("Expected an out-of-order second event")
                delta = truth.verify(conn, name, LAYOUT, events)
                if query(conn, f"SELECT usage_units FROM {name}.{LAYOUT}") != ((12,),):
                    raise AssertionError("Expected one row totalling 12 usage units")
        if plan:
            from benchmarks.starrocks import daily_sql
            cfg = state["daily_config"]
            with database(state) as (conn, name):
                daily_sql.setup(conn, state, name, cfg)
                try:
                    loader.wait(conn, name, LAYOUT, len(events))
                    loader.wait(conn, name, "usage_user_daily", len(events))
                    recovery = daily_sql.verify(conn, name, cfg, lambda: iter(events))
                finally:
                    for layout in (LAYOUT, "usage_user_daily"):
                        loader.stop(conn, name, layout)
    finally:
        cancel(state, job_id)
    direct = root / "direct"
    (direct / "producer").mkdir(parents=True)
    (direct / "producer/events.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
    bounds = json.loads((root / "ten/producer/input-manifest.json").read_text())
    last = json.loads((root / "two/producer/input-manifest.json").read_text())
    for p, part in bounds["partitions"].items():
        part["end"] = last["partitions"][p]["end"]
    bounds["count"] = 2
    with database(state) as (conn, name):
        raw = one_layout(state, conn, name, LAYOUT, direct, bounds)
        if raw["actual_sha256"] != delta["actual_sha256"]:
            raise AssertionError("Direct and Flink results differ")
    proof = {"job_id": job_id, "checkpoint": prior["id"], "restored": restored,
             "after_recovery": first["id"], "final_checkpoint": final["id"],
             "event_times_ms": [event["occurredAt"] for event in events],
             "visible_progress": progress["progress"], "totals": delta,
             "transactions": _abort_fixture(state, emitted.value, emitted.partition), "read_committed": True}
    if plan:
        proof["dual_output"] = recovery
    if case == "end-to-end":
        proof["malformed"] = negative(state, root / "invalid")
    (root / "proof.json").write_text(json.dumps(proof))
    qualify("local-flink", proof)
    return proof
