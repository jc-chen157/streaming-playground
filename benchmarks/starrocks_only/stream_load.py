"""Prepare deterministic label/CSV mappings and supervise a Java HTTP writer."""

from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import select
import subprocess

from benchmarks.starrocks_only import layouts

LIMIT = 128 * 1024**2
WRITER = Path(__file__).absolute().parent / "writer/writer"


def bundles(shards, grain):
    group, size = [], 0
    for shard in shards:
        length = shard["plain_bytes"]
        if not 0 < length <= LIMIT:
            raise ValueError("Shard exceeds the uncompressed bundle limit")
        # Group entire slices. Avoid a transaction per user or a partition explosion.
        if group and (
            size + length > LIMIT
            or (grain == "hourly" and group[0]["day"] != shard["day"])
            or (grain == "daily" and len({s["day"] for s in group} | {shard["day"]}) > 7)
        ):
            yield group
            group, size = [], 0
        group.append(shard)
        size += length
    if group:
        yield group


def grains(cfg):
    return ("hourly", "daily") if cfg["strategy"] == "explicit_daily" else ("hourly",)


def phase(cfg, second):
    timing = cfg["timing"]
    if second < timing["warmup_s"]:
        return "warmup"
    return "ingest" if second < timing["warmup_s"] + timing["ingest_s"] else "measure"


def plan(state, cfg, data, live, *, restored=False):
    if restored and live:
        raise ValueError("All live destinations must be written")
    loads = []

    def add(grain, seq, group, release=0):
        size = sum(f["plain_bytes"] for f in group)
        if size > LIMIT:
            raise ValueError(f"{grain} batch exceeds 128 MiB, reduce batch_s or input rate")
        identity = hashlib.sha256("".join(f["plain_sha256"] for f in group).encode()).hexdigest()[:20]
        stage = phase(cfg, release - cfg["live"]["batch_s"]) if live else "preload"
        label = f"{state['db']}_{stage}_{grain}_{seq}_{identity}"
        loads.append(
            dict(
                phase=stage,
                grain=grain,
                sequence=seq,
                release_ms=round(release * 1000),
                label=label,
                rows=sum(f["rows"] for f in group),
                bytes=size,
                logical_count=sum(f["event_count"] for f in group),
                files=[{k: f[k] for k in ("path", "sha256", "plain_sha256", "plain_bytes")} for f in group],
            )
        )

    versioned = live and cfg.get("write_mode") == "upsert"
    if live:
        for batch in data["batches"]:
            for grain in grains(cfg):
                if versioned != ("snapshot_version" in batch[grain]):
                    raise ValueError("Mismatched increment and versioned snapshot formats")
                add(grain, batch["sequence"], [batch[grain]], batch["release_s"])
    else:
        for grain in grains(cfg):
            if restored and grain == "hourly":
                continue
            for seq, group in enumerate(bundles(data[grain], grain)):
                add(grain, seq, group)
    if (not loads and not restored) or len({r["label"] for r in loads}) != len(loads):
        raise ValueError("Missing loads or duplicate labels")
    return dict(
        port=state["ports"]["be"],
        database=state["db"],
        live=live,
        columns={
            g: ",".join(layouts.columns(g)) + (",snapshot_version" if versioned else "")
            for g in grains(cfg)
        },
        versioned=versioned,
        timeout_s=cfg["timing"]["drain_timeout_s"] if live else 600,
        workers=cfg["history"]["load_workers"],
        loads=loads,
    )


def check_receipts(requests, receipts):
    wanted = {r["label"]: r for r in requests}
    for ack in receipts:
        spec = wanted.pop(ack["label"], None)
        result = ack.get("response", {})
        if (
            not spec
            or ack.get("error")
            or ack.get("status") not in ("Success", "Publish Timeout")
            or result.get("Label") != ack["label"]
            or result.get("TxnId", 0) <= 0
            or result.get("NumberTotalRows") != spec["rows"]
            or result.get("NumberLoadedRows") != spec["rows"]
            or result.get("NumberUnselectedRows") != 0
            or result.get("NumberFilteredRows") != 0
            or any(
                ack[k] != spec[k] for k in ("grain", "phase", "sequence", "rows", "bytes", "logical_count")
            )
        ):
            raise ValueError(f"Unconfirmed load {ack['label']}: {ack.get('error') or result.get('Status')}")
    if wanted:
        raise ValueError(f"Missing {len(wanted)} receipts including {next(iter(wanted))}")


class Writer:
    def __init__(self, job, folder, name):
        self.job, self.folder, self.name = job, folder, name
        self.log = folder / "loads.jsonl"
        self.offset = self.log.stat().st_size if self.log.exists() else 0

    def start(self, wall_ns):
        print(wall_ns, file=self.proc.stdin, flush=True)
        self.proc.stdin.close()

    def finish(self, timeout):
        code = self.proc.wait(timeout=max(0.01, timeout))
        if hasattr(self, "reader"):
            self.reader.join()
        with self.log.open("rb") as source:
            source.seek(self.offset)
            receipts = [json.loads(line) for line in source]
        if code:
            message = (self.folder / (self.name + ".log")).read_text()
            raise RuntimeError(f"{self.name} failed: {message[-1800:]}")
        check_receipts(self.job["loads"], receipts)
        return receipts


@contextmanager
def launch(job, folder, name):
    writer = Writer(job, folder, name)
    manifest = folder / (name + ".json")
    manifest.write_text(json.dumps(job))
    with writer.log.open("ab") as stream, (folder / (name + ".log")).open("x") as errors:
        process = subprocess.Popen(
            [WRITER, manifest],
            text=True,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE if job["live"] else stream,
            stderr=errors,
        )
        writer.proc = process
        try:
            if job["live"]:
                if (
                    not select.select([process.stdout], [], [], 45)[0]
                    or process.stdout.readline().strip() != "READY"
                ):
                    raise RuntimeError(
                        "Writer initialization failed: " + (folder / (name + ".log")).read_text()[-1400:]
                    )
                # Drain receipts while the fixed-rate client and probe readers are running.
                import threading

                def collect():
                    for line in process.stdout:
                        stream.write(line.encode())
                        stream.flush()

                reader = threading.Thread(target=collect, daemon=True)
                reader.start()
                writer.reader = reader
            yield writer
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            if hasattr(writer, "reader"):
                writer.reader.join()
            if process.stdout:
                process.stdout.close()
            process.stdin.close()
