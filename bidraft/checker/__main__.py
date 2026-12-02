"""Command line: `python -m bidraft.checker <data_dir> [--confirmed file.jsonl]`.

Prints each violation and a summary; exit code 0 when all invariants hold, 1 otherwise, 2 when
there is nothing to check. Used by `make check` and after every demo scenario.
"""
import argparse
import json
import sys
from pathlib import Path

from bidraft.checker.checks import check
from bidraft.checker.loader import load_confirmed, load_run


def main(argv: list[str] | None = None) -> int:
    """Run the checks on a data directory and return the exit code."""
    parser = argparse.ArgumentParser(description="Verify BidRaft safety invariants from logs")
    parser.add_argument("data_dir", type=Path, help="directory with one sub-directory per node")
    parser.add_argument("--confirmed", type=Path, help="JSON-lines file of confirmed bids")
    args = parser.parse_args(argv)
    if not args.data_dir.is_dir():
        print("no such directory:", args.data_dir)
        return 2
    logs, commit = load_run(args.data_dir)
    if not logs:
        print("no node logs found under", args.data_dir)
        return 2
    confirmed = load_confirmed(args.confirmed) if args.confirmed else None
    report = check(logs, commit, confirmed)
    for violation in report.violations:
        print("VIOLATION of invariant %d: %s" % (violation.invariant, violation.message))
    print(json.dumps(report.stats, sort_keys=True))
    print("OK: all invariants hold" if report.ok else "FAILED: %d violation(s)"
          % len(report.violations))
    return 0 if report.ok else 1


if __name__ == "__main__":
    sys.exit(main())
