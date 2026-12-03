"""Reserve seats, abandon a speculative reservation, and resume by rerunning this file."""

import argparse
import json
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from durable_agent_checkpoint import (
    DurableAgentRunner,
    ExecutionJournal,
    KeyedTool,
    SideEffectKind,
    ToolReceipt,
    canonical_json,
)


def workflow(directory: Path) -> dict:
    directory.mkdir(parents=True, exist_ok=True)
    receiver = directory / "reservations.sqlite"
    with closing(sqlite3.connect(receiver)) as db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS receipts (key TEXT PRIMARY KEY, result TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS seats (reservation TEXT PRIMARY KEY, quantity INTEGER);
        """)

    def lookup(key):
        with closing(sqlite3.connect(receiver)) as db:
            row = db.execute("SELECT result FROM receipts WHERE key=?", (key,)).fetchone()
        return ToolReceipt(json.loads(row[0])) if row else None

    def apply(key, args):
        with closing(sqlite3.connect(receiver)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT result FROM receipts WHERE key=?", (key,)).fetchone()
            if row:
                return json.loads(row[0])
            if "output" in args:
                db.execute(
                    "DELETE FROM seats WHERE reservation=?", (args["output"]["reservation"],)
                )
                result = {"released": args["output"]["reservation"]}
            else:
                db.execute("INSERT INTO seats VALUES (?,?)", (key, args["quantity"]))
                result = {"reservation": key, "quantity": args["quantity"]}
            db.execute("INSERT INTO receipts VALUES (?,?)", (key, canonical_json(result)))
            return result

    reserve = KeyedTool("reserve-seats-v1", apply, lookup)
    release = KeyedTool("release-seats-v1", apply, lookup)
    with ExecutionJournal(directory / "workflow.sqlite") as journal:
        runner = DurableAgentRunner(journal, "booking")
        runner.run_step(
            "required",
            reserve,
            {"quantity": 2},
            kind=SideEffectKind.IDEMPOTENT_WRITE,
            compensate=release,
        )
        child = runner.fork_branch("extra")
        child.run_step(
            "optional",
            reserve,
            {"quantity": 1},
            kind=SideEffectKind.EXTERNAL_MUTATION,
            compensate=release,
        )
        child.abandon_branch()
        return {
            "state": runner.state(),
            "chain_valid": journal.verify_chain("booking").valid,
            "replay_hits": runner.ledger.counts.replay_hits,
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--directory", type=Path)
    args = parser.parse_args()
    if args.directory:
        print(canonical_json(workflow(args.directory)))
    else:
        with TemporaryDirectory() as temporary:
            print(canonical_json(workflow(Path(temporary))))
