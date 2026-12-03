"""Run all release scenarios and check the exact canonical fixture bytes."""

import argparse
from pathlib import Path

from durable_agent_checkpoint import canonical_json
from durable_agent_checkpoint._benchmark import V110_SHA256, run_release_suite


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    report = run_release_suite()
    data = (canonical_json(report) + "\n").encode("ascii")
    if args.check:
        if (
            Path(__file__).with_name("expected_results.json").read_bytes() != data
            or report["sha256"] != V110_SHA256
        ):
            print("Release benchmark differs from expected_results.json or its pinned digest")
            return 1
        print(f"{len(report['scenarios'])}/12 scenarios passed  {report['sha256']}")
    else:
        print(data.decode("ascii"), end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
