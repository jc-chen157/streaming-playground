"""Drive the Java simulator and retain evidence independently of Compose volumes."""
import json
import os
from pathlib import Path
import subprocess

from benchmarks.starrocks import stack


def generator():
    target = "//producers/usage-generator-java:generator"
    subprocess.run([os.getenv("BAZEL", "bazel"), "build", target], check=True)
    return Path("bazel-bin/producers/usage-generator-java/generator").absolute()


def publish(state, root, spec, *, restore=None, binary=None):
    binary = binary or generator()
    root.mkdir(parents=True, exist_ok=True)
    source = root / "input.json"
    source.write_text(json.dumps({"partitions": state["partitions"], **spec}))
    output = root / "producer"
    args = [binary, "--bootstrap", stack.broker(state), "--registry", stack.registry(state),
            "--topic", state.get("topic", stack.RAW), "--input", source.absolute(), "--output", output.absolute()]
    if restore:
        args.extend(["--restore", restore.absolute()])
    seconds = spec["count"] / max(1, spec.get("rate_eps", 0))
    with (root / "producer.log").open("w") as log:
        subprocess.run(args, stdout=log, stderr=subprocess.STDOUT,
                       timeout=180 + seconds * 2, check=True)
    manifest = json.loads((output / "input-manifest.json").read_text())
    if sum(p["count"] for p in manifest["partitions"].values()) != spec["count"]:
        raise ValueError("producer count mismatch")
    return manifest


def events(root):
    with (root / "producer/events.jsonl").open() as f:
        for line in f:
            yield json.loads(line)


def partitions(manifest, field):
    return {int(p): bounds[field] for p, bounds in manifest["partitions"].items()
            if bounds["count"]}


def replay(state, root):
    spec = {"count": 12, "fixture": "wide"}
    first = publish(state, root / "first", spec)
    second = publish(state, root / "second", spec,
                     restore=root / "first/producer/records.jsonl")
    for key in ["business_sha256", "wire_sha256", "schema_id"]:
        if first[key] != second[key]:
            raise ValueError(f"replay mismatch in {key}")
    # Verify what a consumer receives, independent of producer-side hashes.
    from kafka import KafkaConsumer, TopicPartition
    import base64
    consumer = KafkaConsumer(bootstrap_servers=stack.broker(state), enable_auto_commit=False,
                             consumer_timeout_ms=10000, isolation_level="read_committed")
    try:
        for sub, meta in (("first", first), ("second", second)):
            records = (root / sub / "producer/records.jsonl").read_text().splitlines()
            expect = {}
            for line in records:
                r = json.loads(line)
                expect[(r["partition"], r["offset"])] = base64.b64decode(r["value"])
            starts = partitions(meta, "start")
            consumer.assign([TopicPartition(stack.RAW, p) for p in starts])
            for p, start in starts.items():
                consumer.seek(TopicPartition(stack.RAW, p), start)
            ends = partitions(meta, "end")
            for msg in consumer:
                if msg.offset >= ends[msg.partition]:
                    continue
                if expect.pop((msg.partition, msg.offset)) != msg.value:
                    raise ValueError("stored bytes differ from wire archive")
                if not expect:
                    break
            if expect:
                raise ValueError(f"{len(expect)} missing records")
    finally:
        consumer.close()
    return {"records": spec["count"], "sha256": first["wire_sha256"]}
