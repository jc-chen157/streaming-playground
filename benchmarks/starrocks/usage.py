"""Single entry point for usage fixtures and benchmark studies."""
import argparse
import json
import os
import subprocess
import sys


def main(argv):
    os.chdir(os.environ.get("BUILD_WORKSPACE_DIRECTORY", "."))
    from benchmarks.starrocks import stack
    if argv and argv[0] == "ui":
        from benchmarks.starrocks import build
        cli = argparse.ArgumentParser(prog="./scripts/usage ui", description="Run the local Spring Boot generator")
        cli.add_argument("--workspace", help="Use an explicitly named isolated workspace instead of the shared stack")
        cli.add_argument("--port", type=int, help="Override the host port (shared 8090, isolated 8091)")
        args = cli.parse_args(argv[1:])
        if args.port is not None and not 1 <= args.port <= 65535:
            cli.error("port must be between 1 and 65535")
        if not args.workspace:
            env = os.environ.copy()
            if args.port:
                env["GENERATOR_PORT"] = str(args.port)
            return subprocess.call(["make", "up"], env=env)
        port = args.port or 8091
        state = stack.read(args.workspace)
        if state["profile"] not in ("local", "kafka", "local-flink"):
            cli.error("The interactive producer requires a local workspace")
        server = build.artifact("producers/usage-generator-java", "server")
        try:
            print(f"Usage generator → http://127.0.0.1:{port}", flush=True)
            return subprocess.call([server, f"--server.port={port}",
                                    f"--usage.bootstrap={stack.broker(state)}",
                                    f"--usage.registry={stack.registry(state)}",
                                    f"--usage.topic={stack.RAW}", f"--usage.partitions={state['partitions']}"])
        except KeyboardInterrupt:
            return 130
    if argv and argv[0] not in ("up", "down", "check", "-h", "--help"):
        from benchmarks.starrocks.runner.cli import main as study
        return study(argv)
    cli = argparse.ArgumentParser(description="Use ui to launch the Spring generator. Study commands: plan/run/status/verify/report/resume/repeat/compare/cleanup")
    cli.add_argument("command", choices=["up", "down", "check"])
    cli.add_argument("--workspace")
    cli.add_argument("--profile", choices=["kafka", "local", "local-flink", "nvme", "hybrid"], default="local")
    cli.add_argument("--case", choices=["replay", "daily", "daily-smoke", "runner", "direct", "query", "layouts", "flink-recovery", "storage", "end-to-end"])
    args = cli.parse_args(argv)
    if args.command == "check":
        if not args.case:
            cli.error("--case is required")
        from benchmarks.starrocks.checks import check
        print(json.dumps(check(args), default=str, indent=2))
    elif not args.workspace:
        cli.error("--workspace is required")
    elif args.command == "up":
        print(json.dumps(stack.up(args.workspace, args.profile), indent=2))
    else:
        stack.cleanup(args.workspace)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
