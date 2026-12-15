"""Owned, ephemeral StarRocks only. No ambient Compose projects or fixed database ports."""

import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import time

import pymysql


BASE_IMAGE = "starrocks/allin1-ubuntu:4.1.4"


def docker(*args, timeout=300):
    result = subprocess.run(["docker", *args], text=True, capture_output=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(result.stderr[-3000:] or result.stdout[-1000:] or "Docker failed")
    return result.stdout.strip()


def compose(state, *args, monitor=False):
    project = state["workspace"]
    if not re.fullmatch(r"sr02-[a-f0-9]{16}", project):
        raise ValueError("Invalid Experiment 02 workspace")
    files = ["monitor.yaml"] if monitor else ["compose.yaml"]
    if not monitor and state["grafana"]:
        files.append("collector.yaml")
    env = os.environ.copy()
    memory = state["limits"]["memory_gib"]
    env.update(
        SR02_WORKSPACE=project,
        SR02_IMAGE=state.get("seed_image", BASE_IMAGE),
        SR02_PULL="never" if "seed_image" in state else "missing",
        SR02_RESTORE="1" if "seed_image" in state else "0",
        SR02_CPUS=str(state["limits"]["cpus"]),
        SR02_GIB=str(memory),
        SR02_FE_MB=str(memory * 256),
        SR02_BE_BYTES=str(memory * 2**29),
    )
    # The source checkout owns bind mounts, even when this module runs via Bazel.
    root = Path("benchmarks/starrocks_only")
    cmd = ["docker", "compose", "-p", "sr02-monitor" if monitor else project]
    for name in files:
        cmd.extend(("-f", str(root / name)))
    result = subprocess.run([*cmd, *args], env=env, timeout=300, text=True, capture_output=True)
    if result.returncode:
        raise RuntimeError(result.stderr[-3000:] or result.stdout[-1000:] or "Compose failed")
    return result.stdout.strip()


def connect(state, timeout=300):
    return pymysql.connect(
        host="127.0.0.1",
        port=state["ports"]["sql"],
        user="root",
        autocommit=True,
        init_command="SET time_zone='+00:00'",
        connect_timeout=5,
        read_timeout=timeout,
        write_timeout=60,
    )


def inspect(state):
    info = json.loads(docker("inspect", state["container"]))[0]
    if (
        info["Config"]["Labels"]["com.docker.compose.project"] != state["workspace"]
        or info["RestartCount"]
        or not info["State"]["Running"]
        or info["State"]["OOMKilled"]
    ):
        raise RuntimeError("Unexpected, restarted or unhealthy trial container")
    limits = info["HostConfig"]
    if (
        limits["NanoCpus"] != state["limits"]["cpus"] * 10**9
        or limits["Memory"] != state["limits"]["memory_gib"] * 2**30
    ):
        raise RuntimeError("Docker did not apply the requested CPU and memory limits")
    return dict(image=info["Image"], cpus=limits["NanoCpus"] / 1e9, memory=limits["Memory"])


def check_capacity(cfg):
    limits = cfg["starrocks"]
    cpu, mem = docker("info", "--format", "{{.NCPU}} {{.MemTotal}}").split()
    if int(cpu) < limits["cpus"] or int(mem) < limits["memory_gib"] * 2**30:
        raise RuntimeError("Requested StarRocks limits exceed available Docker resources")


def start(cfg, folder, snapshot=None):
    key = secrets.token_hex(8)
    limits = cfg["starrocks"]
    state = dict(
        workspace="sr02-" + key,
        db="sr02_" + key,
        grafana=cfg["grafana"],
        limits=limits,
        fixture=cfg.get("fixture", False),
        dashboard=None,
        ports={},
    )
    if snapshot:
        if not re.fullmatch(r"sr02-seed:[a-f0-9]{64}-[a-f0-9]{16}", snapshot["tag"]):
            raise ValueError("Invalid snapshot tag")
        state["seed_image"] = snapshot["tag"]
    owner = folder / "owner.json"
    if docker("ps", "-aq", "--filter", f"label=com.docker.compose.project={state['workspace']}"):
        raise RuntimeError("Workspace already in use")
    with owner.open("x") as file:
        json.dump(state, file)
    (folder / "other-services.txt").write_text(docker("ps", "--format", "{{.Image}} {{.Status}}"))
    if state["grafana"]:
        compose(state, "up", "-d", "--wait", "--wait-timeout", "200", monitor=True)
        port = int(compose(state, "port", "observability", "3000", monitor=True).rsplit(":", 1)[1])
        state["ports"]["grafana"] = port
        state["dashboard"] = (
            f"http://127.0.0.1:{port}/d/starrocks-history/daily-history?var-workspace={state['workspace']}"
        )
        print(f"Grafana → {state['dashboard']}", file=sys.stderr, flush=True)
    model = json.loads(compose(state, "config", "--format", "json"))
    allowed = {"starrocks", "otel-collector"} if state["grafana"] else {"starrocks"}
    if set(model["services"]) != allowed:
        raise RuntimeError("Unexpected services in isolated project")
    (folder / "compose.json").write_text(json.dumps(model, indent=2))
    compose(state, "up", "-d", "--wait", "--wait-timeout", "200")
    state["container"] = compose(state, "ps", "-q", "starrocks")
    info = json.loads(docker("inspect", state["container"]))[0]
    for name, port in (("sql", 9030), ("fe", 8030), ("be", 8040)):
        bound = info["NetworkSettings"]["Ports"][f"{port}/tcp"][0]
        if bound["HostIp"] != "127.0.0.1":
            raise RuntimeError("Trial port must be loopback only")
        state["ports"][name] = int(bound["HostPort"])
    state["inventory"] = inspect(state)
    if snapshot:
        if state["inventory"]["image"] != snapshot["image"] or info["Mounts"]:
            raise RuntimeError("Snapshot image changed or container has mounted data")
        # Each disposable project has a distinct owner. The database lives inside its private layer.
        state["db"] = snapshot["db"]
    # The image health check can pass shortly before the BE registers with the FE.
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            with connect(state) as conn, conn.cursor(pymysql.cursors.DictCursor) as cur:
                cur.execute("SHOW BACKENDS")
                if any(str(row["Alive"]).lower() == "true" for row in cur.fetchall()):
                    cur.execute("SELECT current_version() AS version")
                    state["version"] = cur.fetchone()["version"]
                    break
        except pymysql.OperationalError:
            pass
        time.sleep(1)
    else:
        raise TimeoutError("No registered StarRocks BE")
    stats = docker("exec", state["container"], "df", "-Pk", "/data/deploy/starrocks/be").splitlines()
    state["free_bytes"] = int(stats[-1].split()[3]) * 1024
    (folder / "environment.json").write_text(json.dumps(state, indent=2))
    return state


def cleanup(folder, failed=False):
    path = folder / "owner.json"
    if not path.is_file() or (folder / "closed").exists():
        return
    state = json.loads(path.read_text())
    if state["workspace"] != "sr02-" + state["db"].removeprefix("sr02_"):
        raise RuntimeError("Invalid ownership record")
    if failed:
        try:
            (folder / "services.log").write_text(compose(state, "logs", "--tail", "60"))
        except RuntimeError:
            pass
    compose(state, "down", "--volumes", "--timeout", "15")
    (folder / "closed").touch()
