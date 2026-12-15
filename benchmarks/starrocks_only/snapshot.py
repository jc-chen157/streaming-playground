"""Local, stopped StarRocks images with a pinned full-history verification."""

import json
from pathlib import Path
import re
import sys
import tempfile
from threading import Event, Thread
import time

from . import archive, history, layouts, planning, progress, recording, runtime, stack, truth


def identity(cfg, pinned, base):
    # QPS, read projection, live events and daily strategy do not affect the hourly seed.
    return archive.fingerprint(
        dict(
            format=1,
            base=base,
            history=archive.fingerprint(pinned),
            limits=cfg["starrocks"],
            ddl=layouts.definitions("seed", cfg | {"strategy": "query_time"}),
            verifier={
                name: archive.digest(Path(__file__).with_name(name))
                for name in ("truth.py", "layouts.py", "compose.yaml", "snapshot.py")
            },
        )
    )


def _image(tag):
    return stack.docker("image", "inspect", "--format", "{{.Id}}", tag)


def check_image(ref):
    if (
        not re.fullmatch(r"[0-9a-f]{64}", ref["key"])
        or ref["tag"] != f"sr02-seed:{ref['key']}-{ref['db'][5:]}"
        or not re.fullmatch(r"sha256:[0-9a-f]{64}", ref["image"])
        or _image(ref["tag"]) != ref["image"]
    ):
        raise ValueError("Snapshot image identity changed")
    layouts._private(ref["db"])


def validate(ref, proof, seed):
    if (
        archive.fingerprint(proof) != ref["proof_sha256"]
        or not proof["ok"]
        or ref["history"] != seed["id"]
        or any(proof[k] != seed[k] for k in ("event_count", "hourly_rows", "daily_rows"))
    ):
        raise ValueError("Invalid snapshot verification evidence")
    days = {entry["day"] for entry in seed["hourly"]}
    truth.check_restored(proof, proof["versions"], days)
    if set(proof["rescanned"]) != days:
        raise ValueError("Snapshot requires full verification")


def _freeze(state, tag):
    if stack.inspect(state) != state["inventory"]:
        raise RuntimeError("Builder container changed")
    stack.compose(state, "stop", "--timeout", "120", "starrocks")
    info = json.loads(stack.docker("inspect", state["container"]))[0]
    if (
        info["Mounts"]
        or info["State"]["Status"] != "exited"
        or info["State"]["ExitCode"] != 0
        or info["State"]["OOMKilled"]
    ):
        raise RuntimeError("Snapshot requires a cleanly stopped, volume-free database")
    print("Saving the verified StarRocks image in local Docker storage", file=sys.stderr, flush=True)
    return stack.docker("commit", state["container"], tag, timeout=3600)


def _heartbeat(folder, started, stop):
    # Snapshot preparation precedes the study and its per-trial progress thread.
    while not stop.wait(30):
        phase = "starting"
        path = folder / "phases.jsonl"
        if path.exists():
            for line in path.read_text().splitlines(keepends=True):
                if line.endswith("\n"):
                    phase = json.loads(line)["phase"]
        if phase == "preload" and (folder / "loads.jsonl").exists():
            count = (folder / "loads.jsonl").read_bytes().count(b"\n")
            phase += f" · {count} bundles received"
        elif phase == "end":
            phase = "saving image"
        elapsed = progress.duration(time.monotonic() - started)
        print(f"Hourly snapshot · {phase} · {elapsed} elapsed", file=sys.stderr, flush=True)


def _build(folder, cfg, seed, budget, base, key):
    print("Building the hourly snapshot once, with full verification", file=sys.stderr, flush=True)
    start = time.monotonic()
    cfg = cfg | {"strategy": "query_time", "grafana": False}
    (folder / "definitions").mkdir()
    (folder / "profiles").mkdir()
    stop = Event()
    worker = Thread(target=_heartbeat, args=(folder, start, stop), daemon=True)
    worker.start()
    try:
        state = stack.start(cfg, folder)
        if state["inventory"]["image"] != base:
            raise RuntimeError("Base image changed during snapshot build")
        if state["free_bytes"] < budget["docker_free_target"]:
            raise ValueError("Insufficient Docker space for snapshot build")
        recorder = recording.Recorder(state, folder, cfg, scored={}).start()
        try:
            with stack.connect(state, timeout=950) as conn:
                proof = runtime._seed(
                    state, cfg, conn, folder, seed, [next(planning.trace(cfg))], recorder, {}
                )
                truth.check_restored(
                    proof,
                    layouts.partition_versions(conn, state["db"], cfg),
                    {entry["day"] for entry in seed["hourly"]},
                )
        finally:
            recorder.stop()
        # Include this builder's nonce so independent cache roots cannot retag one another.
        tag = f"sr02-seed:{key}-{state['db'][5:]}"
        image = _freeze(state, tag)
        return dict(
            key=key,
            tag=tag,
            image=image,
            base=base,
            db=state["db"],
            history=seed["id"],
            proof_sha256=archive.fingerprint(proof),
            built_at=archive.now(),
            build_s=time.monotonic() - start,
        )
    finally:
        stop.set()
        worker.join()
        stack.cleanup(folder)


def prepare(cache, cfg, seed, pinned, budget):
    started = time.monotonic()
    if not stack.docker("image", "ls", "-q", stack.BASE_IMAGE):
        stack.docker("pull", stack.BASE_IMAGE, timeout=1800)
    base = _image(stack.BASE_IMAGE)
    key = identity(cfg, pinned, base)
    target = cache / key
    with history._locked(cache):
        ref = history._read(target)
        reused = ref is not None
        if ref is None:
            with tempfile.TemporaryDirectory(dir=cache) as tmp:
                stage = Path(tmp)
                ref = _build(stage, cfg, seed, budget, base, key)
                validate(ref, archive.read(stage / "seed-verification.json"), seed)
                check_image(ref)
                history._write(stage, ref)
                stage.rename(target)
        if ref["key"] != key or ref["base"] != base:
            raise ValueError("Incompatible snapshot")
        check_image(ref)
        proof = archive.read(target / "seed-verification.json")
        validate(ref, proof, seed)
        print(f"{'Reusing' if reused else 'Built'} {ref['tag']}", file=sys.stderr, flush=True)
        return ref | dict(reused=reused, prepare_s=time.monotonic() - started), proof
