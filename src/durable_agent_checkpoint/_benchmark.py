"""Release fixtures use an independent SQLite receiver with atomic effect receipts."""

import asyncio
import hashlib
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
from .archive import compact_run, export_run_archive, import_run_archive
from .async_executor import AsyncDurableAgentRunner
from .executor import DurableAgentRunner
from .idempotency import KeyedTool, ToolReceipt
from .journal import ExecutionJournal
from .otlp import export_run_otlp
from .schemas import write_schema_bundle
from .subruns import spawn_subrun, verify_subrun_tree
from .verifier import EffectAudit, RecoveryVerifier, VerificationCase

EXPECTED_SHA256 = "07bb8317c86a919c850a35717824b60d241a53327cf954269ac6618ccbff88e9"


RELEASE_SHA256 = "3e2578dc71aed111616fda38bd80b40e741ef0e0fa59a64d1798e217e4c9f0ed"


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


def receiver_case(
    directory: Path, scenario: str, *, record_retries: bool = True
) -> VerificationCase:
    endpoint = ReceiptStore(directory / "receiver.sqlite")
    put = KeyedTool("reserve", endpoint.apply, endpoint.lookup)
    undo = KeyedTool("release", endpoint.apply, endpoint.lookup)

    def step(r: DurableAgentRunner, name: str, kind: SideEffectKind) -> Any:
        return r.run_step(name, put, {"value": name}, kind=kind, compensate=undo)

    def workflow(r: DurableAgentRunner) -> object:
        r.ledger._record_retries = record_retries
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


def run_benchmarks(*, include_v02: bool = False) -> dict[str, Any]:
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
            report = RecoveryVerifier().verify(
                lambda root: receiver_case(root, mode, record_retries=False)
            )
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
        if include_v02:
            scenarios.extend(_release_scenarios(directory))
        return {**payload, "sha256": sha256_canonical(payload)}


def _release_scenarios(directory: Path) -> list[dict[str, Any]]:
    path = directory / "delegation.sqlite"
    receiver = ReceiptStore(directory / "async-receiver.sqlite")

    async def interrupt() -> None:
        applied = asyncio.Event()

        async def reserve(key: str, args: dict[str, Any]) -> object:
            result = receiver.apply(key, args)
            applied.set()
            await asyncio.Future[None]()
            return result

        with ExecutionJournal(path) as journal:
            runner = AsyncDurableAgentRunner(journal, "parent")
            task = asyncio.create_task(
                runner.arun_step(
                    "reserve",
                    KeyedTool("service", reserve),
                    {"value": 7},
                    kind=SideEffectKind.EXTERNAL_MUTATION,
                )
            )
            await applied.wait()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                require(journal.verify_chain("parent").valid, "cancel damaged the chain")
            else:
                raise RuntimeError("task swallowed cancellation")

    asyncio.run(interrupt())
    with ExecutionJournal(path) as journal:
        runner = AsyncDurableAgentRunner(journal, "parent")
        result = asyncio.run(
            runner.arun_step(
                "reserve",
                KeyedTool("service", receiver.apply, receiver.lookup),
                {"value": 7},
                kind=SideEffectKind.EXTERNAL_MUTATION,
            )
        )
        require(
            result["value"] == 7 and list(receiver.observe().applications.values()) == [1],
            "cancelled dispatch was lost or duplicated",
        )

        calls = 0

        def workflow(child: DurableAgentRunner) -> object:
            nonlocal calls
            calls += 1
            return child.run_step("answer", lambda: 42, {}, tool_name="answer.v1")

        for _ in range(2):
            require(spawn_subrun(runner, "delegate", workflow) == 42, "child output mismatch")
        tree = verify_subrun_tree(journal, "parent")
        require(calls == 1 and tree.valid and len(tree.runs) == 2, "delegation replay failed")
        async_result = {
            "name": "async-cancellation-subrun-tree",
            "applications": sum(receiver.observe().applications.values()),
            "child_workflows": calls,
            "runs": len(tree.runs),
            "replay_hits": runner.ledger.counts.replay_hits,
        }
        state = runner.state()
        anchor = compact_run(journal, "parent", 4)
        archive = directory / "tree.jsonl"
        manifest = export_run_archive(journal, "parent", archive)
        trace = export_run_otlp(journal, "parent", base_time_ns=100)
        with ExecutionJournal() as restored:
            require(import_run_archive(restored, archive) == manifest, "manifest mismatch")
            require(
                restored.reconstruct_state("parent") == state
                and export_run_otlp(restored, "parent", base_time_ns=100) == trace,
                "archive lost state or trace data",
            )
            require(verify_subrun_tree(restored, "parent") == tree, "archive lost descendants")
        schemas = directory / "schemas"
        index = write_schema_bundle(schemas)
        require(
            len(index) == 6
            and all(
                json.loads((schemas / name).read_bytes())["$schema"].endswith("/2020-12/schema")
                and hashlib.sha256((schemas / name).read_bytes()).hexdigest() == index[name]
                for name in index
            ),
            "schema bundle incomplete",
        )
        return [
            async_result,
            {
                "name": "archive-compaction-otlp-schemas",
                "manifest_sha256": manifest.manifest_sha256,
                "anchor_prev_sha256": anchor.anchor_prev_sha256,
                "schema_files": sorted(index),
                "otlp_sha256": sha256_canonical(trace),
                "spans": len(trace["resourceSpans"][0]["scopeSpans"][0]["spans"]),
            },
        ]
