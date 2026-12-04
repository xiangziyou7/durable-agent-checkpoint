"""Run the original v1.0 benchmark against the installed package."""

import sys

from durable_agent_checkpoint.cli import main

if __name__ == "__main__":
    raise SystemExit(main(["benchmark", "--version", "1.0.0", *sys.argv[1:]]))
