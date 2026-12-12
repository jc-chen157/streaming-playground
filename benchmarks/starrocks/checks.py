"""Bounded acceptance fixtures. Never run a performance campaign here."""
import secrets

from benchmarks.starrocks import producer, stack


def check(args):
    name = args.workspace or ("check" + secrets.token_hex(6))
    state = stack.read(name) if args.workspace else stack.up(name, args.profile)
    directory = stack.workspace(name) / secrets.token_hex(8)
    try:
        if args.case == "replay":
            return producer.replay(state, directory)
        from benchmarks.starrocks.validation import check_database
        return check_database(state, directory, args.case)
    finally:
        if not args.workspace:
            stack.cleanup(name)
