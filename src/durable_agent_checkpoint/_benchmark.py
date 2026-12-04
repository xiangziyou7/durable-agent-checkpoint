"""Release fixtures use an independent SQLite receiver with atomic effect receipts."""

import asyncio
import hashlib
import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from ._core import (
    IndeterminateEffect,
    ReplayDivergenceError,
    SideEffectKind,
    StepFailed,
    StepStatus,
    ToolRejected,
    sha256_canonical,
)
from ._receiver import ReceiptStore
from .approval import ApprovalDecision, ApprovalGate, ApprovalPolicy
from .archive import compact_run, export_run_archive, import_run_archive
from .async_executor import AsyncDurableAgentRunner
from .chaos import ChaosProfile, run_chaos_soak
from .compaction_gc import execute_compaction_gc, plan_compaction, verify_merkle_epoch_receipt
from .distributed_saga_coordinator import (
    DistributedSagaCoordinator,
    SagaCrashInjected,
    SagaHandlers,
    SagaLogEntry,
    SagaStepSpec,
    verify_saga_receipt,
)
from .executor import DurableAgentRunner
from .idempotency import InjectedCrash, KeyedTool, ToolReceipt
from .journal import ExecutionJournal
from .lease import FakeClock, LeaseHeldError, LeaseManager, StaleLeaseError
from .merkle import (
    build_checkpoint_merkle_tree,
    verify_append_only_extension,
    verify_inclusion_proof,
)
from .otlp import export_run_otlp
from .retry import RetryPolicy, TransientStepError
from .schemas import write_schema_bundle
from .sqlite_store import SqliteJournalStore
from .subruns import spawn_subrun, verify_subrun_tree
from .verifier import RecoveryVerifier, VerificationCase

EXPECTED_SHA256 = "07bb8317c86a919c850a35717824b60d241a53327cf954269ac6618ccbff88e9"


RELEASE_SHA256 = "3e2578dc71aed111616fda38bd80b40e741ef0e0fa59a64d1798e217e4c9f0ed"
V1_SHA256 = "349d08d173dda0ce23338d36864fece9209531fc973274bfa254ba43a299a09b"
V110_SHA256 = "a39836960a9292c1b683a6fcf991e6d13abc3e81e8dc62066fc826d7c829c2ab"


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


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


def run_benchmarks(*, include_v02: bool = False, include_v1: bool = False) -> dict[str, Any]:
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
        if include_v02 or include_v1:
            scenarios.extend(_release_scenarios(directory, include_v1))
        if include_v1:
            scenarios.extend((_lease_scenario(directory), _retry_scenario()))
        return {**payload, "sha256": sha256_canonical(payload)}


def _release_scenarios(directory: Path, include_v1: bool) -> list[dict[str, Any]]:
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
        index = write_schema_bundle(schemas, version="1.0.0" if include_v1 else "0.2.0")
        require(
            len(index) == (8 if include_v1 else 6)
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


def _lease_scenario(directory: Path) -> dict[str, Any]:
    path = directory / "workers.sqlite"
    clock = FakeClock()
    with ExecutionJournal(path, clock=clock) as a, ExecutionJournal(path, clock=clock) as b:
        manager = LeaseManager(a)
        first = manager.acquire("run", "a", 5)
        zombie = DurableAgentRunner(a, "run", lease=first)
        other = LeaseManager(b)
        try:
            other.acquire("run", "b", 5)
        except LeaseHeldError:
            pass
        else:
            raise RuntimeError("overlapping lease granted")
        clock.advance(5)
        second = other.acquire("run", "b", 5)
        owner = DurableAgentRunner(b, "run", lease=second)
        owner.run_step("winning", int, {})
        head = b.head("run")
        try:
            zombie.run_step("late", int, {})
        except StaleLeaseError:
            require(head == b.head("run") and b.verify_chain("run").valid, "stale write escaped")
        else:
            raise RuntimeError("stale worker committed")
        require(second.fencing_token == first.fencing_token + 1, "token did not advance")
        return {
            "name": "split-brain-lease-fencing",
            "first_token": first.fencing_token,
            "takeover_token": second.fencing_token,
            "zombie_dispatches": zombie.ledger.counts.fresh_executions,
            "head_sha256": head[1],
        }


def _retry_scenario() -> dict[str, Any]:
    clock = FakeClock()
    observed: list[float] = []
    policy = RetryPolicy(
        initial_delay_seconds=2, max_delay_seconds=3, retryable_exceptions=(Exception,)
    )

    def read() -> int:
        observed.append(clock())
        if len(observed) < 3:
            raise TransientStepError()
        return 7

    def rejected() -> None:
        raise ToolRejected()

    def unknown() -> None:
        raise TransientStepError()

    with ExecutionJournal(clock=clock) as j:
        r = DurableAgentRunner(j, "read", retry_policy=policy, sleep=clock.advance)
        require(r.run_step("read", read, {}) == 7 and observed == [0, 2, 5], "backoff changed")
        stops = []
        for name, tool, error in (
            ("rejected", rejected, StepFailed),
            ("unknown", unknown, IndeterminateEffect),
        ):
            writer = DurableAgentRunner(j, name, retry_policy=policy, sleep=clock.advance)
            try:
                writer.run_step("write", tool, {}, kind=SideEffectKind.EXTERNAL_MUTATION)
            except error:
                require(writer.ledger.counts.fresh_executions == 1, "permanent write repeated")
                stops.append(error.__name__)
            else:
                raise RuntimeError("permanent write failure ignored")
        metadata = [e.output for e in j.entries("read") if e.step_key == "@retry/read"]
        require(
            [a["attempt"] for a in metadata if a["error_code"] is None] == [1, 2, 3],
            "attempt metadata missing",
        )
        return {
            "name": "deterministic-retry-guards",
            "dispatch_times": observed,
            "stopped": stops,
            "attempts_sha256": sha256_canonical(metadata),
        }


def _migration_scenario(directory: Path) -> dict[str, Any]:
    with SqliteJournalStore(directory / "source.sqlite") as source:
        source.append_entry("audit", "main", "reserve", output_json="3")
        snap = source.save_snapshot("audit")
        source.record_receipt("audit", "reservation", ToolReceipt(3))
        events = source.load_entries("audit")
        path = source.export_to_file_journal("audit", directory / "export")
    with ExecutionJournal(path, readonly=True) as legacy:
        require(legacy.entries("audit") == events, "legacy read changed exported entries")
    with SqliteJournalStore(directory / "copy.sqlite") as target:
        target.import_from_file_journal(path)
        audit = target.audit_database()
        require(
            audit.valid
            and target.load_entries("audit") == events
            and target.load_latest_snapshot("audit") == snap
            and target.lookup_receipt("reservation") == ToolReceipt(3),
            "migration changed data",
        )
        target._db.execute("UPDATE entries SET output_json='4' WHERE seq=1")
        damaged = target.audit_database()
        require(not damaged.valid and damaged.runs["audit"].at_seq == 1, "altered output accepted")
        return {
            "name": "sqlite_wal_tamper_and_migration",
            "clean": audit.model_dump(mode="json"),
            "tampered": damaged.model_dump(mode="json"),
        }


def run_release_suite() -> dict[str, Any]:
    report = run_benchmarks(include_v1=True)
    require(report.pop("sha256") == V1_SHA256, "v1.0.0 benchmark changed")
    with TemporaryDirectory() as tmp:
        report["scenarios"].append(_migration_scenario(Path(tmp)))
    chaos = run_chaos_soak(ChaosProfile())
    require(chaos.valid, "chaos invariant failed")
    report["scenarios"].append(
        {"name": "chaos_soak_multi_worker_fencing", **chaos.model_dump(mode="json")}
    )
    return {**report, "sha256": sha256_canonical(report)}


V120_SHA256 = "dd699a8694f80e448539b25d6dce718e1587dcbc05404058848338ce3755abdc"


def _approval_scenario(directory: Path) -> dict[str, Any]:
    path = directory / "review.sqlite"
    credentials = {"alice": ("operator", b"a" * 32), "bob": ("security", b"b" * 32)}
    receiver = ReceiptStore(directory / "service.sqlite")
    tool = KeyedTool("reserve", receiver.apply, receiver.lookup)
    args = {"value": 7}
    payload = sha256_canonical({"tool": tool.name, "args": args})
    try:
        with SqliteJournalStore(path) as store:
            gate = ApprovalGate(store, "run", approvers=credentials)
            req = gate.request_approval(
                "review",
                step_id="write",
                action_summary="reserve",
                payload_sha256=payload,
                policy=ApprovalPolicy(required_approvals=2, ttl_ms=10),
                now_ms=0,
            )
            require(
                not gate.can_resume("review", expected_payload_sha256=payload, now_ms=0).valid,
                "pending gate opened",
            )
            raise InjectedCrash()
    except InjectedCrash:
        pass
    with SqliteJournalStore(path) as store:
        gate = ApprovalGate(store, "run", approvers=credentials)
        first = ApprovalDecision.sign(
            req,
            decision_id="vote-a",
            approver_id="alice",
            role="operator",
            verdict="approve",
            decided_at_ms=1,
            key=credentials["alice"][1],
        )
        second = ApprovalDecision.sign(
            req,
            decision_id="vote-b",
            approver_id="bob",
            role="security",
            verdict="approve",
            decided_at_ms=2,
            key=credentials["bob"][1],
        )
        require(gate.record_decision(first, now_ms=1).status == "pending", "premature quorum")
        for invalid in (
            ApprovalDecision.sign(
                req,
                decision_id="again",
                approver_id="alice",
                role="operator",
                verdict="approve",
                decided_at_ms=2,
                key=credentials["alice"][1],
            ),
            replace(second, role="operator"),
        ):
            try:
                gate.record_decision(invalid, now_ms=2)
            except ValueError:
                pass
            else:
                raise RuntimeError("invalid reviewer accepted")
        require(gate.record_decision(second, now_ms=2).status == "approved", "missing quorum")
        for digest, when in (("0" * 64, 2), (payload, 10)):
            require(
                not gate.can_resume("review", expected_payload_sha256=digest, now_ms=when).valid,
                "stale or changed contract accepted",
            )
        for _ in range(2):
            gate.resume_step("review", tool, args, now_ms=2)
        applications = sum(receiver.observe().applications.values())
        require(applications == 1, "reviewed step applied more than once")
        return {
            "name": "S13_hitl_approval_quorum_crash_resume",
            "approvals": 2,
            "applications": applications,
            "head_sha256": store.head("run")[1],
        }


def _merkle_scenario() -> dict[str, Any]:
    with ExecutionJournal() as journal:
        events = [
            journal.append("proofs", "main", f"step-{i}", output_json=str(i)) for i in range(64)
        ]
    tree = build_checkpoint_merkle_tree(events)
    old = build_checkpoint_merkle_tree(events[:37])
    require(verify_append_only_extension(37, old.root_hash, events).valid, "prefix root changed")
    rejected = 0
    for i, event in enumerate(events):
        proof = tree.inclusion_proof(i)
        require(
            len(proof.steps) == 6
            and verify_inclusion_proof(proof, expected_root=tree.root_hash, event=event),
            "invalid inclusion path",
        )
        for bit in range(256):
            altered = replace(proof, leaf_hash=f"{int(proof.leaf_hash, 16) ^ (1 << bit):064x}")
            rejected += not verify_inclusion_proof(altered, expected_root=tree.root_hash)
    require(rejected == 64 * 256, "accepted altered leaf")
    return {
        "name": "S14_merkle_inclusion_and_tamper_detection",
        "root_hash": tree.root_hash,
        "old_root": old.root_hash,
        "verified": len(events),
        "rejected": rejected,
        "steps": 6,
    }


def run_v120_suite() -> dict[str, Any]:
    report = run_release_suite()
    require(report.pop("sha256") == V110_SHA256, "v1.1.0 benchmark changed")
    with TemporaryDirectory() as directory:
        report["scenarios"].extend((_approval_scenario(Path(directory)), _merkle_scenario()))
    return {**report, "sha256": sha256_canonical(report)}


V130_SHA256 = "f0bd4028531a232eb26e6a8989d0d60a2fe8d5b97c64b87b14b89ebab4d17850"


def _seed_gc_events(journal: ExecutionJournal, run: str) -> None:
    for i in range(8):
        journal.append(run, "main", f"step-{i}", output_json=str(i))


def _pinned_gc_scenario() -> dict[str, Any]:
    def pause(child: DurableAgentRunner) -> None:
        raise InjectedCrash()

    with ExecutionJournal(clock=FakeClock(10)) as journal:
        ApprovalGate(journal, "review").request_approval(
            "request",
            step_id="write",
            action_summary="reserve",
            payload_sha256=sha256_canonical(7),
            now_ms=0,
        )
        try:
            spawn_subrun(
                DurableAgentRunner(journal, "parent"), "delegate", pause, child_run_id="child"
            )
        except InjectedCrash:
            pass
        edge = journal.latest("parent", "main", "@subrun/delegate")
        if edge is None:
            raise RuntimeError("missing active subrun")
        runs = ["review", "parent", "owned"]
        for run in runs:
            _seed_gc_events(journal, run)
        pre = {run: journal.entries(run) for run in runs}
        roots = {run: build_checkpoint_merkle_tree(events).root_hash for run, events in pre.items()}
        lease = LeaseManager(journal).acquire("owned", "worker", 10)
        require(
            plan_compaction(journal, ["owned"]).entries[0].reason == "active_lease_held",
            "leased run planned without credentials",
        )
        report = execute_compaction_gc(journal, runs, leases={"owned": lease})
        owned, parent, review = report.plan.entries
        require(
            report.compacted_run_ids == ["owned", "parent"]
            and review.reason == "pinned_by_pending_approval"
            and review.pinned_seq == 1
            and journal.entries("review") == pre["review"]
            and parent.pinned_seq == parent.planned_retain_from_seq == edge.seq
            and owned.pinned_seq is None,
            "GC moved past an approval or subrun pin",
        )
        verified = sum(
            verify_merkle_epoch_receipt(
                r, pre_events=pre[r.run_id], expected_pre_root=roots[r.run_id]
            )
            for r in report.receipts
        )
        require(
            verified == 2 and report.receipts[0].fencing_token == lease.fencing_token,
            "missing or invalid fenced epoch receipt",
        )
        return {
            "name": "S15_lease_protected_compaction_gc",
            "approval_pin": review.pinned_seq,
            "subrun_pin": parent.pinned_seq,
            "fencing_token": report.receipts[0].fencing_token,
            "verified_receipts": verified,
            "report_sha256": report.report_sha256,
        }


def _mixed_gc_scenario() -> dict[str, Any]:
    clock = FakeClock(0)
    with ExecutionJournal(clock=clock) as journal:
        runs = ["corrupt", "expired", "healthy-a", "healthy-b", "stale"]
        for run in runs:
            _seed_gc_events(journal, run)
        manager = LeaseManager(journal)
        expired = manager.acquire("expired", "worker", 1)
        stale = manager.acquire("stale", "worker", 10)
        manager.acquire("stale", "worker", 10)
        clock.advance(1)
        journal._db.execute("UPDATE entries SET output_json='9' WHERE run_id='corrupt' AND seq=2")
        pre = {run: journal.entries(run) for run in ("healthy-a", "healthy-b")}
        heads = {run: journal.head(run) for run in runs}
        report = execute_compaction_gc(journal, runs, leases={"stale": stale, "expired": expired})
        skips = {e.run_id: e.reason for e in report.plan.entries if e.action == "skip"}
        require(
            skips
            == {"corrupt": "integrity_error", "expired": "stale_lease", "stale": "stale_lease"}
            and all(journal.head(run) == heads[run] for run in skips)
            and report.compacted_run_ids == sorted(pre),
            "GC did not isolate the skipped runs",
        )
        rejected = 0
        for receipt in report.receipts:
            run = receipt.run_id
            require(
                journal.verify_chain(run).valid
                and verify_merkle_epoch_receipt(receipt, pre_events=pre[run]),
                "healthy run failed verification",
            )
            flipped = f"{int(receipt.receipt_sha256, 16) ^ 1:064x}"
            altered = receipt.model_copy(update={"receipt_sha256": flipped})
            rejected += not verify_merkle_epoch_receipt(altered, pre_events=pre[run])
        require(rejected == len(pre), "altered epoch receipt accepted")
        return {
            "name": "S16_mixed_compaction_gc",
            "compacted": report.compacted_run_ids,
            "skipped": skips,
            "tamper_rejections": rejected,
            "report_sha256": report.report_sha256,
        }


def run_v130_suite() -> dict[str, Any]:
    report = run_v120_suite()
    require(report.pop("sha256") == V120_SHA256, "v1.2.0 benchmark changed")
    report["scenarios"].extend((_pinned_gc_scenario(), _mixed_gc_scenario()))
    return {**report, "sha256": sha256_canonical(report)}


V140_SHA256 = "24b18b80c372826bdd816142773e8d8499baec6b827cf68781f87e323df2e175"


def _saga_steps(*names: str) -> list[SagaStepSpec]:
    return [
        SagaStepSpec(
            step_id=name, service=name, payload={}, idempotency_key=name, max_compensation_retries=2
        )
        for name in names
    ]


def _saga_service(outcome: str) -> SagaHandlers:
    def execute(spec: SagaStepSpec) -> str:
        if spec.step_id == "confirm" and outcome != "committed":
            raise ValueError("confirmation declined")
        return spec.idempotency_key

    def compensate(spec: SagaStepSpec, saved: Any) -> str:
        if outcome == "failed_compensation":
            raise ValueError("release declined")
        return str(saved)

    return SagaHandlers(execute, compensate)


def _saga_crash_scenario(directory: Path) -> dict[str, Any]:
    plan = _saga_steps("reserve", "confirm")
    recovered: list[str] = []
    for outcome in ("committed", "compensated", "failed_compensation"):
        handlers = dict.fromkeys((s.service for s in plan), _saga_service(outcome))
        with DistributedSagaCoordinator(":memory:") as control:
            control.start_saga(outcome, plan)
            baseline = control.run_saga(outcome, handlers)
        require(baseline.status == outcome and verify_saga_receipt(baseline), "invalid control")

        for entry in baseline.log_entries:

            def stop(
                event: str, step: str | None, attempt: int, target: SagaLogEntry = entry
            ) -> bool:
                return (event, step, attempt) == (target.event, target.step_id, target.attempt)

            path = directory / f"{outcome}-{entry.seq}.sqlite"
            with DistributedSagaCoordinator(path) as writer:
                writer.start_saga(outcome, plan)
                try:
                    writer.run_saga(outcome, handlers, crash_on=stop)
                except SagaCrashInjected:
                    pass
                else:
                    raise RuntimeError("missed saga crash boundary")
            with DistributedSagaCoordinator(path) as reader:
                prefix = reader.get_receipt(outcome)
                require(
                    prefix.log_entries == baseline.log_entries[: entry.seq], "lost crash prefix"
                )
                receipt = reader.run_saga(outcome, handlers)
            require(
                verify_saga_receipt(prefix)
                and verify_saga_receipt(receipt)
                and receipt.log_entries[: entry.seq] == prefix.log_entries
                and receipt.step_statuses == baseline.step_statuses
                and receipt.status == outcome
                and receipt.committed_order == baseline.committed_order
                and receipt.compensated_order == baseline.compensated_order,
                "saga recovery diverged",
            )
            recovered.append(receipt.receipt_hash)
    return {
        "name": "S17_saga_crash_resume",
        "crash_boundaries": len(recovered),
        "receipts_sha256": sha256_canonical(recovered),
    }


def _saga_exhaustion_scenario(directory: Path) -> dict[str, Any]:
    plan = _saga_steps("reserve", "charge", "pack", "ship")
    undone: list[str] = []

    def execute(spec: SagaStepSpec) -> dict[str, str]:
        if spec.step_id == "ship":
            raise ValueError("shipment declined")
        return {"confirmation": spec.idempotency_key}

    def compensate(spec: SagaStepSpec, saved: Any) -> None:
        require(saved == {"confirmation": spec.idempotency_key}, "incorrect compensation input")
        undone.append(spec.step_id)
        if spec.step_id == "charge":
            raise ValueError("refund declined")

    path = directory / "order.sqlite"
    handlers = dict.fromkeys((s.service for s in plan), SagaHandlers(execute, compensate))
    with DistributedSagaCoordinator(path) as writer:
        writer.start_saga("order", plan)
        receipt = writer.run_saga("order", handlers)
    with DistributedSagaCoordinator(path, readonly=True) as reader:
        saved = reader.get_receipt("order")
    require(
        undone == ["pack", "charge", "charge", "reserve"]
        and receipt.status == "failed_compensation"
        and receipt.compensated_order == ("pack", "reserve")
        and receipt.step_statuses["charge"] == "compensation_failed"
        and receipt.model_dump_json() == saved.model_dump_json()
        and verify_saga_receipt(saved),
        "partial compensation did not preserve the rollback order or terminal receipt",
    )
    return {
        "name": "S18_saga_compensation_exhaustion",
        "rollback_attempts": undone,
        "receipt_sha256": receipt.receipt_hash,
    }


def run_v140_suite() -> dict[str, Any]:
    report = run_v130_suite()
    require(report.pop("sha256") == V130_SHA256, "v1.3.0 benchmark changed")
    with TemporaryDirectory() as directory:
        path = Path(directory)
        report["scenarios"].extend((_saga_crash_scenario(path), _saga_exhaustion_scenario(path)))
    return {**report, "sha256": sha256_canonical(report)}
