"""Single entry point for usage fixtures and benchmark studies."""
import argparse
import json
import os
import sys



def main(argv):
    os.chdir(os.environ.get("BUILD_WORKSPACE_DIRECTORY", "."))
    from benchmarks.starrocks import stack
    if argv and argv[0] not in ("up", "down", "check", "-h", "--help"):
        from benchmarks.starrocks.runner.cli import main as study
        return study(argv)
    cli = argparse.ArgumentParser(description="Usage stack. Study commands: plan/run/status/verify/report/resume/repeat/compare/cleanup")
    cli.add_argument("command", choices=["up", "down", "check"])
    cli.add_argument("--workspace")
    cli.add_argument("--profile", choices=["kafka", "local", "local-flink", "nvme", "hybrid"], default="local")
    cli.add_argument("--case", choices=["replay", "runner", "direct", "query", "layouts", "flink-recovery", "storage", "end-to-end"])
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
