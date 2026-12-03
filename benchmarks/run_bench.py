"""Run the release benchmark against the installed package."""

import sys

from durable_agent_checkpoint.cli import main

if __name__ == "__main__":
    raise SystemExit(main(["benchmark", *sys.argv[1:]]))
