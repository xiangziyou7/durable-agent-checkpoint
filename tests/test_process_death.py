"""Kill the interpreter inside the receiver handoff, before Python can unwind the journal."""

import os
import sqlite3
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import pytest

from durable_agent_checkpoint import DurableAgentRunner, ExecutionJournal, KeyedTool, SideEffectKind
from durable_agent_checkpoint._benchmark import ReceiptStore, receiver_case

WORKER = """
import os, sys
from pathlib import Path
from durable_agent_checkpoint import CrashInjector, CrashPhase, DurableAgentRunner, ExecutionJournal
from durable_agent_checkpoint._benchmark import receiver_case

class PowerLoss(CrashInjector):
    def visit(self, branch_id, step_key, phase):
        if branch_id == sys.argv[3] and step_key == sys.argv[4] and phase == CrashPhase.DURING_EXECUTION:
            os._exit(73)

root = Path(sys.argv[1])
with ExecutionJournal(root / 'journal.sqlite') as j:
    receiver_case(root, sys.argv[2]).workflow(DurableAgentRunner(j, 'r', injector=PowerLoss()))
"""


@pytest.mark.parametrize(
    ("scenario", "branch", "step", "applied", "live"),
    [
        ("linear", "main", "first", 2, 2),
        ("saga", "main", "@undo/second", 4, 0),
        ("branch", "discard", "@undo/alternative", 4, 2),
        ("branch", "winner", "selection", 4, 2),
    ],
)
def test_abrupt_interpreter_death(tmp_path, scenario, branch, step, applied, live):
    env = os.environ.copy()
    src = str(Path(__file__).resolve().parents[1] / "src")
    env["PYTHONPATH"] = os.pathsep.join([src, env.get("PYTHONPATH", "")])
    proc = subprocess.run(
        [sys.executable, "-c", WORKER, str(tmp_path), scenario, branch, step],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 73, proc.stderr
    before = ReceiptStore(tmp_path / "receiver.sqlite").observe()
    assert len(before.applications) > 0
    with ExecutionJournal(tmp_path / "journal.sqlite") as j:
        case = receiver_case(tmp_path, scenario)
        r = DurableAgentRunner(j, "r")
        case.workflow(r)
        audit = case.observe()
        assert r.ledger.counts.replay_hits > 0
        assert list(audit.applications.values()) == [1] * applied
        assert len(audit.live) == live
        assert j.verify_chain("r").valid


TRANSACTION_WORKER = """
import os, sqlite3, sys
from contextlib import closing
from pathlib import Path
from durable_agent_checkpoint import DurableAgentRunner, ExecutionJournal, KeyedTool, SideEffectKind

root = Path(sys.argv[1])
def reserve(key, args):
    with closing(sqlite3.connect(root / 'service.sqlite')) as db, db:
        db.execute('CREATE TABLE bookings (key TEXT PRIMARY KEY, quantity INTEGER)')
        db.execute('INSERT INTO bookings VALUES (?,?)', (key, args['quantity']))
        if sys.argv[2] == 'uncommitted':
            os._exit(74)
    os._exit(74)

with ExecutionJournal(root / 'agent.sqlite') as j:
    r = DurableAgentRunner(j, 'r')
    r.run_step('book', KeyedTool('reserve', reserve), {'quantity': 2}, kind=SideEffectKind.EXTERNAL_MUTATION)
"""


@pytest.mark.parametrize("phase", ["uncommitted", "committed"])
def test_process_dies_inside_receiver_transaction_boundary(tmp_path, phase):
    env = os.environ.copy()
    src = str(Path(__file__).resolve().parents[1] / "src")
    env["PYTHONPATH"] = os.pathsep.join([src, env.get("PYTHONPATH", "")])
    proc = subprocess.run(
        [sys.executable, "-c", TRANSACTION_WORKER, str(tmp_path), phase],
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 74, proc.stderr
    service = tmp_path / "service.sqlite"
    with closing(sqlite3.connect(service)) as db:
        assert db.execute("SELECT COUNT(*) FROM bookings").fetchone()[0] == int(
            phase == "committed"
        )

    def reserve(key, args):
        with closing(sqlite3.connect(service)) as db, db:
            db.execute("INSERT OR IGNORE INTO bookings VALUES (?,?)", (key, args["quantity"]))
            return db.execute("SELECT quantity FROM bookings WHERE key=?", (key,)).fetchone()[0]

    with ExecutionJournal(tmp_path / "agent.sqlite") as j:
        r = DurableAgentRunner(j, "r")
        assert (
            r.run_step(
                "book",
                KeyedTool("reserve", reserve),
                {"quantity": 2},
                kind=SideEffectKind.EXTERNAL_MUTATION,
            )
            == 2
        )
        assert j.verify_chain("r").valid
    with closing(sqlite3.connect(service)) as db:
        assert list(db.execute("SELECT quantity FROM bookings")) == [(2,)]
