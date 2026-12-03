"""Release fixtures use an independent SQLite receiver with atomic effect receipts."""

import json
import sqlite3
from contextlib import closing
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from ._core import (
    ReplayDivergenceError,
    SideEffectKind,
    StepStatus,
    canonical_json,
    sha256_canonical,
)
from .executor import DurableAgentRunner
from .idempotency import KeyedTool, ToolReceipt
from .journal import ExecutionJournal
from .verifier import EffectAudit, RecoveryVerifier, VerificationCase

EXPECTED_SHA256 = "07bb8317c86a919c850a35717824b60d241a53327cf954269ac6618ccbff88e9"


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


class ReceiptStore:
    """A receiver-owned business table plus an append-only record of physical applications."""

    def __init__(self, path: Path):
        self.path = path
        with closing(sqlite3.connect(path)) as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS receipts (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS applications (key TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS live (key TEXT PRIMARY KEY);
            """)

    def apply(self, key: str, args: dict[str, Any]) -> object:
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            cached = db.execute("SELECT value FROM receipts WHERE key=?", (key,)).fetchone()
            if cached:
                return json.loads(cached[0])
            if "output" in args:
                origin = args["output"]["receipt"]
                changed = db.execute("DELETE FROM live WHERE key=?", (origin,)).rowcount
                require(changed == 1, "undo target missing")
                result: object = {"released": origin}
            else:
                db.execute("INSERT INTO live VALUES (?)", (key,))
                result = {"receipt": key, "value": args["value"]}
            db.execute("INSERT INTO applications VALUES (?)", (key,))
            db.execute("INSERT INTO receipts VALUES (?,?)", (key, canonical_json(result)))
            return result

    def observe(self) -> EffectAudit:
        with closing(sqlite3.connect(self.path)) as db:
            counts = dict(db.execute("SELECT key,COUNT(*) FROM applications GROUP BY key"))
            live = tuple(r[0] for r in db.execute("SELECT key FROM live ORDER BY key"))
        return EffectAudit(applications=counts, live=live)

    def lookup(self, key: str) -> ToolReceipt | None:
        with closing(sqlite3.connect(self.path)) as db:
            row = db.execute("SELECT value FROM receipts WHERE key=?", (key,)).fetchone()
        return ToolReceipt(json.loads(row[0])) if row else None


def receiver_case(directory: Path, scenario: str) -> VerificationCase:
    endpoint = ReceiptStore(directory / "receiver.sqlite")
    put = KeyedTool("reserve", endpoint.apply, endpoint.lookup)
    undo = KeyedTool("release", endpoint.apply, endpoint.lookup)

    def step(r: DurableAgentRunner, name: str, kind: SideEffectKind) -> Any:
        return r.run_step(name, put, {"value": name}, kind=kind, compensate=undo)

    def workflow(r: DurableAgentRunner) -> object:
        step(r, "first", SideEffectKind.IDEMPOTENT_WRITE)
        if scenario == "branch":
            loser = r.fork_branch("discard")
            step(loser, "alternative", SideEffectKind.EXTERNAL_MUTATION)
            loser.abandon_branch()
            winner = r.fork_branch("winner")
            step(winner, "selection", SideEffectKind.EXTERNAL_MUTATION)
            winner.commit_branch()
            require(set(r.state()) == {"first", "selection"}, "branch isolation failed")
        else:
            step(r, "second", SideEffectKind.EXTERNAL_MUTATION)
            if scenario == "saga":
                r.rollback()
                order = [
                    e.step_key
                    for e in r.journal.entries(r.run_id)
                    if e.status == StepStatus.COMPENSATED
                ]
                require(order == ["@undo/second", "@undo/first"], "compensation order changed")
            else:
                r.run_step("finish", lambda value: value + 1, {"value": 2}, tool_name="increment")
        return r.state()

    return VerificationCase(workflow, endpoint.observe)


def run_benchmarks() -> dict[str, Any]:
    from .cli import main
    from .html_report import render_report

    scenarios: list[dict[str, Any]] = []
    with TemporaryDirectory() as tmp:
        directory = Path(tmp)
        path = directory / "audit.sqlite"
        with ExecutionJournal(path) as j:
            r = DurableAgentRunner(j, "audit")
            r.run_step("input", str, {}, tool_name="text")
            clean = j.verify_chain("audit")
            require(clean.valid, "clean chain failed")
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("UPDATE entries SET output_json='123' WHERE seq=3")
        with ExecutionJournal(path, readonly=True) as j:
            altered = j.verify_chain("audit")
            require(not altered.valid and altered.at_seq == 3, "tamper went undetected")
        scenarios.append(
            {
                "name": "chain-integrity",
                "clean": clean.model_dump(),
                "tampered": altered.model_dump(),
            }
        )

        def recovery(mode: str, name: str) -> None:
            report = RecoveryVerifier().verify(lambda root: receiver_case(root, mode))
            scenarios.append({"name": name, **report.model_dump(mode="json")})

        recovery("linear", "single-crash-recovery")
        with ExecutionJournal(directory / "inspect.sqlite") as j:
            r = DurableAgentRunner(j, "audit")
            r.run_step("arg", lambda x: x, {"x": 1}, tool_name="identity")
            try:
                r.run_step("arg", lambda x: x, {"x": 2}, tool_name="identity")
            except ReplayDivergenceError:
                scenarios.append(
                    {
                        "name": "replay-divergence",
                        "rejected": True,
                        "dispatches": r.ledger.counts.fresh_executions,
                    }
                )
            else:
                raise RuntimeError("argument conflict went undetected")
        recovery("saga", "saga-rollback")
        recovery("branch", "branch-isolation")

        branch_path = directory / "timeline.sqlite"
        case = receiver_case(directory, "branch")
        with ExecutionJournal(branch_path) as j:
            case.workflow(DurableAgentRunner(j, "timeline"))
            timeline = [
                {"seq": e.seq, "branch": e.branch_id, "step": e.step_key, "status": e.status.value}
                for e in j.entries("timeline")
                if e.status not in (StepStatus.PENDING, StepStatus.RUNNING)
            ]
        buf = StringIO()
        rc = main(
            ["verify-chain", "--db", str(branch_path), "--run-id", "timeline", "--json"], stdout=buf
        )
        require(rc == 0 and json.loads(buf.getvalue())["valid"], "CLI verification failed")
        payload = {"scenarios": scenarios, "timeline": timeline}
        html = render_report(payload)
        require(
            "<svg" in html and "<script" not in html and "https://" not in html,
            "offline report failed",
        )
        scenarios.append(
            {
                "name": "offline-report-cli",
                "verified_events": json.loads(buf.getvalue())["checked"],
                "preview_sha256": sha256_canonical(html),
            }
        )
        return {**payload, "sha256": sha256_canonical(payload)}
