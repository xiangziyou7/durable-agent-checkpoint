"""Console entry points. Inspection opens existing databases read-only."""

import argparse
import json
import sqlite3
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any, TextIO

from ._benchmark import EXPECTED_SHA256, run_benchmarks
from ._core import CheckpointError, canonical_json
from .html_report import render_report
from .journal import ExecutionJournal


def main(argv: Sequence[str] | None = None, *, stdout: TextIO | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dac")
    subs = parser.add_subparsers(dest="command", required=True)
    for name in ("inspect", "verify-chain", "replay-diff", "benchmark", "report"):
        sub = subs.add_parser(name)
        if name == "report":
            sub.add_argument("--from-benchmark", action="store_true", required=True)
            sub.add_argument("--out", type=Path, required=True)
            continue
        sub.add_argument("--json", action="store_true")
        if name == "benchmark":
            sub.add_argument("--check", action="store_true")
        else:
            sub.add_argument("--db", type=Path, required=True)
            if name == "replay-diff":
                sub.add_argument("--run-a", required=True)
                sub.add_argument("--run-b", required=True)
            else:
                sub.add_argument("--run-id", required=True)
    args = parser.parse_args(argv)
    rc = 0
    try:
        result: dict[str, Any]
        if args.command in ("benchmark", "report"):
            result = run_benchmarks()
            if args.command == "report":
                args.out.write_bytes(render_report(result).encode("utf-8"))
                return 0
            if args.check and result["sha256"] != EXPECTED_SHA256:
                rc = 1
            if not args.json:
                print(result["sha256"], file=stdout)
                return rc
        else:
            with ExecutionJournal(args.db, readonly=True) as j, j.transaction(write=False):
                if args.command == "inspect":
                    result = {
                        "run_id": args.run_id,
                        "state": j.reconstruct_state(args.run_id),
                        "entries": [e.model_dump() for e in j.entries(args.run_id)],
                    }
                elif args.command == "verify-chain":
                    report = j.verify_chain(args.run_id)
                    result = report.model_dump()
                    rc = int(not report.valid)
                else:
                    a, b = (j.reconstruct_state(run) for run in (args.run_a, args.run_b))
                    result = {
                        "added": {k: b[k] for k in b.keys() - a.keys()},
                        "removed": {k: a[k] for k in a.keys() - b.keys()},
                        "changed": {
                            k: [a[k], b[k]]
                            for k in a.keys() & b.keys()
                            if canonical_json(a[k]) != canonical_json(b[k])
                        },
                    }
        print(
            canonical_json(result) if args.json else json.dumps(result, indent=2, sort_keys=True),
            file=stdout,
        )
        return rc
    except (CheckpointError, sqlite3.Error, KeyError, ValueError, OSError) as exc:
        print(f"dac: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
