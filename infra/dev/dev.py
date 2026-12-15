"""Persistent, local-only services. Never allocate or clean up experiment workspaces."""
import fcntl
from functools import cache
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time

import pymysql
from pymysql.cursors import DictCursor

from benchmarks.starrocks import stack
from benchmarks.starrocks.layouts import loader, project

PROJECT = "streaming-playground-dev"
PERSISTENT = ("kafka", "kafka-init", "registry")
BIN = Path("bin/dev")
JOB = "usage-aggregation-dev"
HOURLY = "usage_user_hourly"
DIRECT = "usage_direct"
FLINK = "usage_flink"
TARGETS = [(DIRECT, name) for name in ("raw", *project.TABLES)] + [(FLINK, HOURLY)]
CHECKPOINTS = "/opt/flink/checkpoints"
REPORTER = ("metrics.reporter.prom.factory.class: org.apache.flink.metrics.prometheus.PrometheusReporterFactory\n"
            "metrics.reporter.prom.port: 9249")


def stage(output):
    """Copy the classpath out of Bazel's cache for Docker Desktop bind mounts."""
    libs = output / "producers/usage-generator-java/server_libs"
    digest = hashlib.sha256()
    jars = sorted(libs.glob("*.jar"))
    if not jars:
        raise RuntimeError("Spring Boot runtime classpath is empty")
    for jar in jars:
        digest.update(jar.name.encode())
        digest.update(jar.read_bytes())
    revision = digest.hexdigest()
    dest = BIN / revision
    if not dest.exists():
        staging = BIN / (revision + ".tmp")
        shutil.copytree(libs, staging, dirs_exist_ok=True)
        staging.rename(dest)
    (BIN / "revision").write_text(revision)
    shutil.copyfile(output / "jobs/flink/usage-aggregation-java/job_deploy.jar", BIN / "job.jar")


def compose(*args, capture=False, timeout=360):
    env = os.environ.copy()
    env["USAGE_FLINK_REPORTER"] = REPORTER
    if (BIN / "revision").exists():
        env["DEV_GENERATOR_BUILD"] = (BIN / "revision").read_text().strip()
    result = subprocess.run(
        ["docker", "compose", "-p", PROJECT, "-f", "compose.yaml",
         "--profile", "local", "--profile", "flink", "--profile", "tools", *args],
        check=True, text=True, capture_output=capture, timeout=timeout, env=env)
    return result.stdout.strip() if capture else None


@cache
def port(service, internal):
    binding = compose("port", service, str(internal), capture=True)
    return int(binding.splitlines()[0].rsplit(":", 1)[1])


def wait_for(label, check, timeout=100):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        try:
            value = check()
            if value:
                return value
        except (OSError, pymysql.OperationalError, ValueError) as error:
            last = error
        time.sleep(1)
    raise RuntimeError(f"Timed out waiting for {label}: {last or 'not ready'}")


def active_job(jobs):
    active = [job for job in jobs if job["name"] == JOB
              and job["state"] not in {"FAILED", "FINISHED", "CANCELED"}]
    if len(active) > 1:
        raise RuntimeError(f"Multiple active {JOB} jobs. Resolve the duplicate in Flink first.")
    return active[0]["jid"] if active else None


def jm(*args):
    return compose("exec", "-T", "jobmanager", *args, capture=True, timeout=120)


def end_offsets(topic):
    lines = compose("exec", "-T", "-e", "KAFKA_OPTS=", "kafka",
                    "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", "kafka:29092",
                    "--topic", topic, capture=True).splitlines()
    offsets = {}
    for line in lines:
        name, partition, offset = line.split(":")
        if name != topic or not offset.isdigit():
            raise RuntimeError(f"Unexpected Kafka offset: {line}")
        offsets[partition] = int(offset)
    if len(lines) != 3 or set(offsets) != {"0", "1", "2"}:
        raise RuntimeError(f"Expected three development partitions for {topic}")
    return offsets


def restore_path():
    # Prefer the latest completed state, including a stop-with-savepoint on normal shutdown.
    metadata = jm("sh", "-c",
                  f"find {CHECKPOINTS}/dev -type f -name _metadata -printf '%T@ %h\\n' "
                  "2>/dev/null | sort -nr | head -1")
    if metadata:
        path = metadata.split(" ", 1)[1]
        if not path.startswith(CHECKPOINTS + "/dev/"):
            raise RuntimeError("Unexpected Flink restore path")
        return "file://" + path
    if any(end_offsets(stack.DELTA).values()):
        raise RuntimeError("Missing Flink state for existing deltas. Refusing to replay into populated tables.")
    return None


def ensure_job(endpoint, install):
    def current():
        return active_job(stack.http(endpoint + "/jobs/overview")["jobs"])

    job_id = current()
    if not job_id and install:
        wait_for("a Flink task slot", lambda: stack.http(endpoint + "/overview")["slots-available"] > 0)
        restore = restore_path()
        compose("cp", str((BIN / "job.jar").resolve()), "jobmanager:/tmp/usage.jar")
        print(f"Starting {JOB} from {restore or 'the beginning of the new topic'}", flush=True)
        args = ["-s", restore] if restore else []
        jm("flink", "run", "-d", *args, "-c", "dev.streamingplayground.usage.UsageAggregationJob",
           "/tmp/usage.jar", "--bootstrap", "kafka:29092", "--registry", "http://registry:8080" + stack.REGISTRY,
           "--topic", stack.RAW, "--output-topic", stack.DELTA, "--run-id", "dev",
           "--checkpoint-ms", "5000")
        job_id = wait_for(JOB, current, timeout=30)
    if not job_id:
        raise RuntimeError(f"No active {JOB} job")

    def running():
        job = stack.http(f"{endpoint}/jobs/{job_id}")
        if job["state"] in {"FAILED", "CANCELED", "FINISHED"}:
            raise RuntimeError(stack.http(f"{endpoint}/jobs/{job_id}/exceptions")["root-exception"])
        return job["state"] == "RUNNING" and all(v["status"] == "RUNNING" for v in job["vertices"])

    wait_for("running Flink operators", running)
    print(f"Flink job  {JOB}  {job_id}  RUNNING", flush=True)


def jobs(cursor, db):
    cursor.execute(f"SHOW ROUTINE LOAD FROM {db}")
    return {row["Name"]: row for row in cursor.fetchall()}


def ensure_table(cursor, db, layout, live):
    target = project.table_name(db, layout)
    cursor.execute(project.ddl(db, layout).replace("CREATE TABLE ", "CREATE TABLE IF NOT EXISTS ", 1))
    cursor.execute(f"SHOW COLUMNS FROM {target}")
    columns = [row["Field"] for row in cursor.fetchall()]
    expected = project.RAW_NAMES if layout == "raw" else [
        *project.TABLES[layout]["key"], *project.SOURCES, *project.peaks(layout)]
    # Duplicate Key raw tables place the sort columns first.
    if set(columns) != set(expected):
        raise RuntimeError(f"Incompatible columns in {target}. Migrate the table or reset the dev stack.")
    if loader.job_name(db, layout) in live:
        return
    cursor.execute(f"SELECT 1 FROM {target} LIMIT 1")
    if cursor.fetchone():
        raise RuntimeError(f"Missing loader for populated table {target}. Refusing to duplicate data.")
    delta = db == FLINK
    # The single local BE has 16 Routine Load task slots shared by 14 jobs.
    cursor.execute(loader.routine_load(
        db, layout, stack.DELTA if delta else stack.RAW, "kafka:29092",
        "http://registry:8080" + stack.REGISTRY, {0: 0, 1: 0, 2: 0}, delta=delta, concurrency=1))


def ensure_loaders(conn, install):
    with conn.cursor(DictCursor) as cur:
        if install:
            for db in (DIRECT, FLINK):
                cur.execute(f"CREATE DATABASE IF NOT EXISTS {db}")
                existing = jobs(cur, db)
                for owner, layout in TARGETS:
                    if owner == db:
                        ensure_table(cur, db, layout, existing)
        waiting = {}

        def running():
            waiting.clear()
            by_db = {db: jobs(cur, db) for db in (DIRECT, FLINK)}
            for db, layout in TARGETS:
                row = by_db[db].get(loader.job_name(db, layout))
                if not row:
                    raise RuntimeError(f"Missing Routine Load for {db}.{layout}")
                source = json.loads(row["DataSourceProperties"])
                topic = stack.DELTA if db == FLINK else stack.RAW
                if (row["TableName"] != layout or source["topic"] != topic
                        or source["brokerList"] != "kafka:29092"):
                    raise RuntimeError(f"Unexpected source or destination for {db}.{layout}")
                if row["State"] == "PAUSED":
                    raise RuntimeError(f"{db}.{layout} paused: {row['ReasonOfStateChanged']}")
                if row["State"] != "RUNNING" or not int(row["CurrentTaskNum"]):
                    waiting[f"{db}.{layout}"] = row["State"]
            return not waiting

        try:
            wait_for("StarRocks Routine Load jobs", running, timeout=90)
        except RuntimeError as error:
            raise RuntimeError(f"{error}. Pending: {waiting}") from error
    print(f"StarRocks  {len(TARGETS)} running loaders across {DIRECT} and {FLINK}", flush=True)


def url(service, internal):
    return f"http://127.0.0.1:{port(service, internal)}"


def service_summary():
    grafana = url("observability", 3000)
    registry = url("registry", 8080)
    return f"""
Development service URLs
  Spring Boot generator  {url("generator", 8090)}/
  Grafana dashboard      {grafana}/d/starrocks-usage/starrocks-usage-experiments?var-workspace=dev
  Grafana home           {grafana}/
  Flink dashboard        {url("jobmanager", 8081)}/
  Kafka UI               {url("kafka-ui", 8080)}/
  Apicurio Registry      {registry}{stack.REGISTRY}/subjects
  StarRocks FE           {url("starrocks", 8030)}/
  StarRocks BE           {url("starrocks", 8040)}/
  Prometheus             {url("observability", 9090)}/

Client connections
  Kafka broker           127.0.0.1:{port("kafka", 9092)}
  StarRocks SQL          127.0.0.1:{port("starrocks", 9030)} (make sql, root, blank password)
  OTLP HTTP              {url("otel-collector", 4318)}
  OTLP gRPC              127.0.0.1:{port("otel-collector", 4317)}"""


def generator_status():
    info = stack.http(url("generator", 8090) + "/api/generator")
    if info["topic"] != stack.RAW or info["broker"] != "kafka:29092":
        raise RuntimeError("Generator is connected to a different broker or topic")
    return info


def bootstrap(install):
    flink = url("jobmanager", 8081)
    sql = port("starrocks", 9030)
    wait_for("Spring generator", generator_status)
    ensure_job(flink, install)

    def ready():
        with pymysql.connect(host="127.0.0.1", port=sql, user="root", connect_timeout=4,
                             read_timeout=30, autocommit=True) as conn:
            with conn.cursor(DictCursor) as cursor:
                cursor.execute("SHOW BACKENDS")
                if not any(str(row["Alive"]).lower() == "true" for row in cursor.fetchall()):
                    return False
        return True

    wait_for("registered StarRocks backend", ready)
    with pymysql.connect(host="127.0.0.1", port=sql, user="root", autocommit=True,
                         init_command="SET time_zone='+00:00'", read_timeout=45) as conn:
        ensure_loaders(conn, install)
    print(service_summary())


def require_idle():
    if generator_status()["phase"] not in {"IDLE", "COMPLETED", "STOPPED", "FAILED"}:
        raise RuntimeError("Stop generation and wait for pending sends before running make clear.")


def event_totals(cursor):
    # Compare original events, not the number of aggregated rows or transactional Kafka offsets.
    queries = []
    for db, layout in TARGETS:
        count = "COUNT(*)" if layout == "raw" else "COALESCE(SUM(event_count), 0)"
        queries.append(f"SELECT {count} AS events FROM {project.table_name(db, layout)}")
    cursor.execute(" UNION ALL ".join(queries))
    return [int(row["events"]) for row in cursor.fetchall()]


def drained(cursor, ends, marker):
    require_idle()
    direct = jobs(cursor, DIRECT)
    for db, layout in TARGETS:
        if db != DIRECT:
            continue
        row = direct.get(loader.job_name(db, layout))
        if not row or row["State"] != "RUNNING":
            raise RuntimeError(f"Expected running loader for {db}.{layout}")
        progress = json.loads(row["Progress"])
        # Routine Load stores the last consumed offset. Kafka reports the next offset.
        for partition, end in ends.items():
            value = str(progress.get(partition))
            if end and (not value.isdigit() or int(value) < end - 1):
                return False
    totals = event_totals(cursor)
    if len(totals) != len(TARGETS):
        return None
    raw = direct[loader.job_name(DIRECT, "raw")]
    proof = {"offsets": ends, "source": [raw["Id"], str(raw["CreateTime"])], "events": max(totals)}
    if len(set(totals)) == 1:
        return proof
    # TRUNCATE commits per table. Retry only the same already-drained batch after a partial clear.
    if marker.exists() and set(totals) == {0, max(totals)} and json.loads(marker.read_text()) == proof:
        return proof
    return None


def clear_tables(cursor, proof, marker):
    require_idle()
    # Block new UI runs during the non-atomic sequence of TRUNCATE statements.
    compose("pause", "generator")
    try:
        if end_offsets(stack.RAW) != proof["offsets"]:
            raise RuntimeError("Kafka input changed during drain. Stop all writers and retry make clear.")
        marker.write_text(json.dumps(proof))
        for db, layout in TARGETS:
            target = project.table_name(db, layout)
            print(f"Clearing {target}", flush=True)
            cursor.execute(f"TRUNCATE TABLE {target}")
        if event_totals(cursor) != [0] * len(TARGETS):
            raise RuntimeError("Usage data remains after clearing. Check for concurrent Kafka writers.")
        marker.unlink()
    finally:
        compose("unpause", "generator")


def clear(*, dry_run=False):
    require_idle()
    ensure_job(url("jobmanager", 8081), install=False)
    with pymysql.connect(host="127.0.0.1", port=port("starrocks", 9030), user="root",
                         autocommit=True, connect_timeout=4, read_timeout=45) as conn:
        ensure_loaders(conn, install=False)
        ends = end_offsets(stack.RAW)
        marker = BIN / "clear-in-progress.json"
        print("Waiting for direct loads and committed Flink totals to catch up…", flush=True)
        with conn.cursor(DictCursor) as cursor:
            proof = wait_for("all usage tables to agree on the event count",
                             lambda: drained(cursor, ends, marker), timeout=180)
            if dry_run:
                print(f"Ready to clear {len(TARGETS)} development tables ({proof['events']} events). No data changed.")
                return
            if not proof["events"]:
                marker.unlink(missing_ok=True)
                print("Development usage tables are already empty.")
                return
            clear_tables(cursor, proof, marker)
        ensure_loaders(conn, install=False)
    print(f"Cleared {len(TARGETS)} development tables. Kafka offsets and Flink state retained.")


def startup():
    # A plain Compose up also restarts the completed topic initializer. Only skip
    # the dependency chain if this project's containers match the current config.
    hashes = dict(line.split() for line in compose("config", "--hash", "*", capture=True).splitlines())
    status = compose("ps", "--all", "--format",
                     '{{.Service}} {{.State}} {{.Health}} {{.ExitCode}} {{.Label "com.docker.compose.config-hash"}}',
                     *PERSISTENT, capture=True)
    expected = {
        ("kafka", "running", "healthy", "0", hashes["kafka"]),
        ("registry", "running", "healthy", "0", hashes["registry"]),
        ("kafka-init", "exited", "0", hashes["kafka-init"]),
    }
    args = []
    if {tuple(line.split()) for line in status.splitlines()} == expected:
        print("Reusing Kafka and Apicurio Registry. Skipping topic initialization.", flush=True)
        args = ["--no-deps", *(service for service in hashes if service not in PERSISTENT)]
    compose("up", "-d", "--wait", "--wait-timeout", "240", *args)
    bootstrap(install=True)


def running_services():
    return compose("ps", "--services", "--filter", "status=running", capture=True).splitlines()


def show_urls():
    running = running_services()
    if "generator" in running:
        print(service_summary())
        return
    if "registry" in running:
        print(f"Apicurio Registry  {url('registry', 8080)}{stack.REGISTRY}/subjects")
    if "kafka" in running:
        print(f"Kafka broker       127.0.0.1:{port('kafka', 9092)}")
    print("Run make up to start the development applications.")


def shutdown(*, all_services=False):
    running = running_services()
    if "generator" in running:
        compose("stop", "generator")
    if "jobmanager" in running:
        endpoint = f"http://127.0.0.1:{port('jobmanager', 8081)}"
        job_id = active_job(stack.http(endpoint + "/jobs/overview")["jobs"])
        if job_id:
            print("Stopping Flink with a savepoint", flush=True)
            print(jm("flink", "stop", "-p", f"file://{CHECKPOINTS}/dev/savepoints", job_id))
    if all_services:
        compose("down", "--timeout", "30")
        return
    # Never pass an empty service list to Compose stop: it would stop the broker too.
    others = [s for s in running if s not in PERSISTENT and s != "generator"]
    if others:
        compose("stop", "--timeout", "30", *others)
    print("Kafka and Apicurio Registry are left as-is. Use make down-all to stop everything.")


def main(action, *args):
    os.chdir(os.environ["BUILD_WORKSPACE_DIRECTORY"])
    BIN.mkdir(parents=True, exist_ok=True)
    with (BIN / "lifecycle.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if action == "stage":
            stage(Path(args[0]))
        elif action == "up":
            startup()
        elif action == "status":
            bootstrap(install=False)
        elif action == "clear" and args in ((), ("--dry-run",)):
            clear(dry_run=bool(args))
        elif action == "urls":
            show_urls()
        elif action in ("down", "down-all"):
            shutdown(all_services=action == "down-all")
        else:
            raise ValueError(action)


if __name__ == "__main__":
    try:
        main(*sys.argv[1:])
    except subprocess.CalledProcessError as exc:
        sys.exit(exc.stderr or exc.stdout or str(exc))
    except (RuntimeError, pymysql.Error, OSError) as exc:
        sys.exit(f"Development stack: {exc}")
