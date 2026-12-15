"""Isolation and ownership for the standalone usage stack."""
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import sys
import time
import urllib.request

RAW = "usage.events.v1"
DELTA = "usage.user-hourly-deltas.v1"
DAILY = "usage.user-daily-deltas.v1"
REGISTRY = "/apis/ccompat/v7"
ROOT = Path(os.environ.get("USAGE_RESULTS_DIR", ".usage-runs")).resolve()


def workspace(name):
    if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,48}", name):
        raise ValueError("unsafe workspace name")
    return ROOT / ".workspaces" / name


def ports(names):
    sockets = []
    try:
        for _ in names:
            sock = socket.socket()
            sockets.append(sock)
            sock.bind(("127.0.0.1", 0))
        return {name: sock.getsockname()[1] for name, sock in zip(names, sockets)}
    finally:
        for sock in sockets:
            sock.close()


def read(name):
    data = json.loads((workspace(name) / "owner.json").read_text())
    if not re.fullmatch(r"usage-[0-9a-f]{16}", data["project"]) or data["workspace"] != name:
        raise ValueError("invalid ownership manifest")
    return data


def compose(state, *args, capture=False, timeout=300):
    env = os.environ.copy()
    env.update({f"USAGE_{k.upper()}_PORT": str(v) for k, v in state["ports"].items()})
    env["USAGE_PARTITIONS"] = str(state["partitions"])
    files = ["-f", "compose.usage.yaml"]
    if state.get("daily"):
        resources = state["daily"]
        memory = resources["memory_gib"]
        env.update(DAILY_CPUS=str(resources["cpus"]), DAILY_MEMORY_GIB=str(memory),
                   DAILY_FE_MB=str(memory * 256), DAILY_BE_BYTES=str(memory * 2**29),
                   DAILY_TOPIC=resources["topic"] or "")
        files += ["-f", "compose.daily.yaml"]
    if state.get("telemetry") or state.get("daily"):
        env["USAGE_WORKSPACE"] = state["workspace"]
        if state["profile"] == "local-flink":
            env["USAGE_FLINK_TARGETS"] = '["jobmanager:9249", "taskmanager:9249"]'
            env["USAGE_FLINK_REPORTER"] = (
                "metrics.reporter.prom.factory.class: org.apache.flink.metrics.prometheus.PrometheusReporterFactory\n"
                "metrics.reporter.prom.port: 9249"
            )
    if state.get("telemetry"):
        files += ["-f", "compose.telemetry.yaml"]
    return subprocess.run(
        ["docker", "compose", *files, "-p", state["project"], *args],
        env=env, timeout=timeout, check=True, capture_output=capture, text=True,
    ).stdout


def cleanup(name):
    owner = workspace(name) / "owner.json"
    if owner.exists():
        state = read(name)
        if state["profile"] in ("hybrid", "nvme"):
            from benchmarks.starrocks.environments import preflight
            if "owned_topic" in state:
                preflight.cleanup(state)
        else:
            compose(state, "--profile", "*", "down", "--volumes", "--timeout", "10")
        owner.rename(owner.with_name(state["project"] + ".closed.json"))


def http(url):
    with urllib.request.urlopen(url, timeout=5) as response:
        return json.load(response)


def eventually(fn, seconds=120):
    end = time.monotonic() + seconds
    reason = None
    while time.monotonic() < end:
        try:
            result = fn()
            if result:
                return result
        except (OSError, ValueError) as error:
            reason = error
        time.sleep(1)
    raise TimeoutError(f"readiness deadline exceeded: {reason or fn}")


def _start_grafana(state):
    """Keep the metrics store outside the disposable trial project."""
    backend = ["docker", "compose", "-p", "usage-grafana", "-f", "compose.grafana.yaml"]
    subprocess.run([*backend, "up", "-d", "--wait"], check=True, timeout=200)
    binding = subprocess.check_output([*backend, "port", "observability", "3000"], text=True)
    port = int(binding.rsplit(":", 1)[1])
    state["ports"]["grafana"] = port
    state["dashboard"] = (f"http://127.0.0.1:{port}/d/starrocks-usage/starrocks-usage-experiments"
                          f"?var-workspace={state['workspace']}")
    print(f"Grafana → {state['dashboard']}", file=sys.stderr, flush=True)


def up(name, profile, partitions=3, *, daily=None):
    directory = workspace(name)
    directory.mkdir(parents=True, exist_ok=True)
    state = dict(workspace=name, project="usage-" + secrets.token_hex(8),
                 profile=profile, partitions=partitions,
                 telemetry=profile in ("local", "local-flink") and os.environ.get("USAGE_GRAFANA", "1") == "1",
                 ports=ports(["kafka", "registry", "sql", "fe", "be", "flink", "otlp"]))
    if daily:
        state["daily"] = daily["resources"] | {"topic": daily["flink"]["daily_topic"]}
        state["ports"] = ports([*state["ports"], "jmx", "jm", "tm"])
    with (directory / "owner.json").open("x") as stream:
        json.dump(state, stream)
    try:
        if profile in ("hybrid", "nvme"):
            from benchmarks.starrocks.environments import preflight
            prepared = preflight.prepare(profile, state["project"], partitions)
            state.update(prepared)
            temp = directory / "prepared.json"
            temp.write_text(json.dumps(state))
            temp.replace(directory / "owner.json")
            return state
        profiles = []
        if profile in ("local", "local-flink"):
            profiles += ["--profile", "local"]
        if profile == "local-flink":
            profiles += ["--profile", "flink"]
        if state["telemetry"]:
            _start_grafana(state)
            temp = directory / "monitored.json"
            temp.write_text(json.dumps(state))
            temp.replace(directory / "owner.json")
        if daily:
            # Compose stamps its project name into the image config. Keep only the
            # build project stable. Networks, volumes and containers stay per trial.
            compose(state | {"project": "usage-daily-build"}, *profiles,
                    "build", "--provenance=false", "kafka")
        compose(state, *profiles, "up", "-d", "--wait", "--wait-timeout", "200")
        eventually(lambda: isinstance(http(registry(state) + "/subjects"), list))
        return state
    except BaseException:
        try:
            if profile not in ("hybrid", "nvme"):
                compose(state, "--profile", "*", "logs", "--tail", "30")
        finally:
            cleanup(name)
        raise


def registry(state):
    if "registry" in state:
        return state.get("producer_registry", state["registry"])
    return f"http://127.0.0.1:{state['ports']['registry']}{REGISTRY}"


def broker(state):
    if "brokers" in state:
        return state.get("producer_brokers", state["brokers"])
    return f"127.0.0.1:{state['ports']['kafka']}"
