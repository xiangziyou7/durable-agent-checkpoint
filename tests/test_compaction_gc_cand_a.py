"""Black-box retention, governance, atomicity and epoch wire-contract tests."""

import hashlib
import json
import sqlite3
import subprocess
import sys
from collections import UserDict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, suppress
from pathlib import Path
from threading import Barrier

import pytest
from pydantic import ValidationError

from durable_agent_checkpoint import (
    ApprovalDecision,
    ApprovalGate,
    ApprovalPolicy,
    CheckpointModel,
    DurableAgentRunner,
    ExecutionJournal,
    FakeClock,
    LeaseManager,
    StaleLeaseError,
    SubRunLink,
    WorkerLease,
    build_checkpoint_merkle_tree,
    canonical_json,
    compact_run,
    spawn_subrun,
)
from durable_agent_checkpoint import compaction_gc as gc
from durable_agent_checkpoint.compaction_gc import (
    CompactionGcReport,
    CompactionPlan,
    CompactionPlanEntry,
    MerkleEpochReceipt,
    RetentionPolicy,
    execute_compaction_gc,
    plan_compaction,
    verify_merkle_epoch_receipt,
)


@pytest.fixture
def clock():
    return FakeClock(10)


@pytest.fixture
def db(tmp_path):
    return tmp_path / "journal.db"


@pytest.fixture
def journal(db, clock):
    with ExecutionJournal(db, clock=clock) as store:
        yield store


def fill(journal, count, run="r", branch="main"):
    for i in range(count):
        journal.append(run, branch, f"step/{i}", output_json=canonical_json({"index": i}))


def entry(journal, **kwargs):
    return plan_compaction(journal, ["r"], **kwargs).entries[0]


def assert_skip(actual, reason, head, current=1, pin=None):
    assert actual.model_dump() == {
        "run_id": "r",
        "action": "skip",
        "reason": reason,
        "head_seq": head,
        "current_retain_from_seq": current,
        "planned_retain_from_seq": current,
        "events_to_compact": 0,
        "pinned_seq": pin,
    }


def assert_compact(actual, head, target, current=1, pin=None):
    assert actual.model_dump() == {
        "run_id": "r",
        "action": "compact",
        "reason": "eligible",
        "head_seq": head,
        "current_retain_from_seq": current,
        "planned_retain_from_seq": target,
        "events_to_compact": target - current,
        "pinned_seq": pin,
    }


def digest(model, field):
    data = model.model_dump(mode="json", exclude={field})
    wire = json.dumps(
        data, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    )
    return hashlib.sha256(wire.encode("utf-8")).hexdigest()


def flip(digest_hex):
    return f"{int(digest_hex, 16) ^ 1:064x}"


def reseal(receipt, **changes):
    data = receipt.model_dump(mode="json", exclude={"receipt_sha256"}) | changes
    checksum = hashlib.sha256(canonical_json(data).encode()).hexdigest()
    return receipt.model_copy(update=changes | {"receipt_sha256": checksum})


@pytest.fixture
def epoch(journal):
    fill(journal, 9)
    events = journal.entries("r")
    (receipt,) = execute_compaction_gc(journal, ["r"]).receipts
    return receipt, events


def db_bytes(db):
    files = [db, Path(str(db) + "-wal")]
    return tuple(path.read_bytes() if path.exists() else None for path in files)


def sql(db, statement):
    with closing(sqlite3.connect(db)) as conn, conn:
        return conn.execute(statement).fetchall()


def review(journal, required=1, request_id="review"):
    gate = ApprovalGate(
        journal, "r", approvers={"a": ("operator", b"a" * 32), "b": ("security", b"b" * 32)}
    )
    req = gate.request_approval(
        request_id,
        step_id="step-" + request_id,
        action_summary="publish value",
        payload_sha256="d" * 64,
        now_ms=5,
        policy=ApprovalPolicy(required_approvals=required, ttl_ms=10),
    )
    return gate, req


def vote(gate, req, who="a", verdict="approve", now=7):
    decision = ApprovalDecision.sign(
        req,
        approver_id=who,
        role="operator" if who == "a" else "security",
        decision_id="vote-" + who,
        verdict=verdict,
        reason="reviewed",
        decided_at_ms=6,
        key=who.encode() * 32,
    )
    return gate.record_decision(decision, now_ms=now)


def link(journal, name="task", branch="main"):
    relation = SubRunLink(
        parent_run_id="r",
        parent_step_key=name,
        parent_branch_id=branch,
        child_run_id="child-" + name,
        child_idempotency_key="key-" + name,
    )
    return journal.append(
        "r", branch, "@subrun/" + name, output_json=canonical_json(relation.model_dump())
    )


def test_public_exports_and_models():
    models = [
        RetentionPolicy,
        MerkleEpochReceipt,
        CompactionPlanEntry,
        CompactionPlan,
        CompactionGcReport,
    ]
    names = {cls.__name__ for cls in models}
    assert names | {
        "plan_compaction",
        "execute_compaction_gc",
        "verify_merkle_epoch_receipt",
    } <= set(gc.__all__)
    for cls in models:
        assert issubclass(cls, CheckpointModel)
        assert cls.model_config["frozen"] and cls.model_config["extra"] == "forbid"


def test_policy_defaults():
    assert RetentionPolicy().model_dump() == {
        "keep_last_events": 4,
        "min_events_to_compact": 8,
        "protect_active_leases": True,
        "protect_pending_approvals": True,
        "protect_active_subruns": True,
        "require_merkle_epoch_seal": True,
    }


@pytest.mark.parametrize("field,minimum", [("keep_last_events", 1), ("min_events_to_compact", 2)])
@pytest.mark.parametrize("bad", [False, True, "8", 8.0, float("nan"), None, -1])
def test_policy_requires_strict_positive_integers(field, minimum, bad):
    with pytest.raises(ValidationError):
        RetentionPolicy.model_validate({field: bad})
    with pytest.raises(ValidationError):
        RetentionPolicy.model_validate({field: minimum - 1})


@pytest.mark.parametrize("bad", ["", "  \t", None, 1, True, [], float("nan")])
@pytest.mark.parametrize("op", [plan_compaction, execute_compaction_gc])
def test_invalid_run_in_generator_rejects_whole_input(journal, db, bad, op):
    fill(journal, 8)
    before = db_bytes(db)
    with pytest.raises(ValueError):
        op(journal, iter(["r", bad]))
    assert db_bytes(db) == before


def test_nonblank_run_id_preserves_whitespace(journal):
    fill(journal, 8, " r ")
    plan = plan_compaction(journal, ["r", " r "])
    assert [(e.run_id, e.reason) for e in plan.entries] == [
        (" r ", "eligible"),
        ("r", "unknown_run"),
    ]


@pytest.mark.parametrize("dry", [True, False])
def test_empty_batch_is_sealed(journal, dry):
    report = execute_compaction_gc(journal, iter([]), dry_run=dry)
    assert report.dry_run is dry
    assert (
        report.plan.entries
        == report.compacted_run_ids
        == report.skipped_run_ids
        == report.receipts
        == []
    )
    assert (
        report.plan.compactable_runs
        == report.plan.skipped_runs
        == report.total_newly_compacted_events
        == 0
    )
    assert report.plan.plan_sha256 == digest(report.plan, "plan_sha256")
    assert report.report_sha256 == digest(report, "report_sha256")


@pytest.mark.parametrize("started", [False, True])
def test_unknown_run_wins_even_with_lease(journal, started):
    if started:
        journal.start("r")
    lease = LeaseManager(journal).acquire("r", "owner", 1)
    assert_skip(entry(journal), "unknown_run", 0)
    assert_skip(entry(journal, leases={"r": lease}), "unknown_run", 0)


@pytest.mark.parametrize("size", [1, 7])
def test_threshold_is_run_head(journal, size):
    fill(journal, size)
    assert_skip(entry(journal), "below_min_events", size)


@pytest.mark.parametrize("keep,target", [(1, 8), (2, 7), (4, 5), (7, 2)])
def test_threshold_inclusive_and_boundary_one_based(journal, keep, target):
    fill(journal, 8)
    assert_compact(entry(journal, policy=RetentionPolicy(keep_last_events=keep)), 8, target)


@pytest.mark.parametrize("keep", [8, 19])
def test_already_compacted_without_prior_anchor(journal, keep):
    fill(journal, 8)
    assert_skip(
        entry(journal, policy=RetentionPolicy(keep_last_events=keep)), "already_compacted", 8
    )


def test_corruption_beats_active_and_stale_leases(journal, db):
    fill(journal, 8)
    lease = LeaseManager(journal).acquire("r", "worker", 2)
    sql(db, "UPDATE entries SET step_key='broken' WHERE run_id='r' AND seq=3")
    assert not journal.verify_chain("r").valid
    assert_skip(entry(journal), "integrity_error", 8)
    forged = lease.model_copy(update={"run_id": "other"})
    assert_skip(entry(journal, leases={"r": forged}), "integrity_error", 8)


def test_corrupted_prefix_resets_boundary_without_poisoning_other_runs(journal, db):
    fill(journal, 9)
    compact_run(journal, "r", 4)
    fill(journal, 8, "good")
    sql(db, "UPDATE prefixes SET history=x'0017' WHERE run_id='r'")
    report = execute_compaction_gc(journal, ["r", "good"])
    assert_skip(report.plan.entries[1], "integrity_error", 10)
    assert report.compacted_run_ids == ["good"]
    assert report.skipped_run_ids == ["r"]
    assert journal.head("r")[0] == 10


def test_active_lease_beats_minimum(journal):
    fill(journal, 1)
    LeaseManager(journal).acquire("r", "w", 5)
    assert_skip(entry(journal), "active_lease_held", 1)


def test_stale_lease_beats_minimum_and_preserves_prior_boundary(journal):
    fill(journal, 5)
    compact_run(journal, "r", 4)
    lease = LeaseManager(journal).acquire("r", "w", 5)
    assert_skip(
        entry(journal, leases={"r": lease.model_copy(update={"worker_id": "x"})}),
        "stale_lease",
        6,
        4,
    )
    assert_skip(entry(journal, leases={"r": lease}), "below_min_events", 6, 4)


def test_explicit_lease_authorizes_only_named_run(journal):
    for run in ("r", "s"):
        fill(journal, 8, run)
    manager = LeaseManager(journal)
    old = manager.acquire("r", "worker", 5)
    lease = manager.acquire("r", "worker", 5)
    manager.acquire("s", "worker", 5)
    assert lease.fencing_token > old.fencing_token
    report = execute_compaction_gc(journal, ["s", "r"], leases={"r": lease})
    assert report.compacted_run_ids == ["r"] and report.skipped_run_ids == ["s"]
    assert report.receipts[0].fencing_token == lease.fencing_token
    assert report.receipts[0].receipt_sha256 == digest(report.receipts[0], "receipt_sha256")
    assert journal.head("s")[0] == 8


@pytest.mark.parametrize(
    "changes", [{"worker_id": "other"}, {"run_id": "s"}, {"fencing_token": 2}, {"expires_at": 10.0}]
)
@pytest.mark.parametrize("protect", [True, False])
def test_explicit_invalid_lease_always_skips(journal, changes, protect):
    fill(journal, 8)
    lease = LeaseManager(journal).acquire("r", "worker", 5)
    report = execute_compaction_gc(
        journal,
        ["r"],
        RetentionPolicy(protect_active_leases=protect),
        leases={"r": lease.model_copy(update=changes)},
    )
    assert_skip(report.plan.entries[0], "stale_lease", 8)
    assert report.compacted_run_ids == report.receipts == []
    assert journal.head("r")[0] == 8


def test_absent_lease_row_cannot_authorize(journal):
    fill(journal, 8)
    lease = WorkerLease(run_id="r", worker_id="w", fencing_token=1, expires_at=100)
    assert_skip(entry(journal, leases={"r": lease}), "stale_lease", 8)


def test_reacquiring_same_worker_fences_old_generation(journal):
    fill(journal, 8)
    manager = LeaseManager(journal)
    old = manager.acquire("r", "w", 5)
    manager.acquire("r", "w", 5)
    assert_skip(entry(journal, leases={"r": old}), "stale_lease", 8)


@pytest.mark.parametrize("state", ["expire", "release"])
def test_historical_lease_allows_only_uncredentialed_gc(journal, clock, state):
    fill(journal, 8)
    manager = LeaseManager(journal)
    lease = manager.acquire("r", "w", 2)
    if state == "expire":
        clock.advance(2)
    else:
        manager.release(lease)
    rows = manager.inspect()
    assert_skip(entry(journal, leases={"r": lease}), "stale_lease", 8)
    report = execute_compaction_gc(journal, ["r"])
    assert report.compacted_run_ids == ["r"] and report.receipts[0].fencing_token is None
    assert manager.inspect() == rows
    assert manager.acquire("r", "next", 5).fencing_token == lease.fencing_token + 1


def test_active_lease_policy_override_preserves_ownership(journal):
    fill(journal, 8)
    manager = LeaseManager(journal)
    lease = manager.acquire("r", "w", 4)
    rows = manager.inspect()
    report = execute_compaction_gc(journal, ["r"], RetentionPolicy(protect_active_leases=False))
    assert report.compacted_run_ids == ["r"] and report.receipts[0].fencing_token is None
    assert manager.inspect() == rows
    assert manager.renew(lease, 8).fencing_token == lease.fencing_token


def test_detects_release_between_public_plan_and_execute(journal):
    fill(journal, 8)
    manager = LeaseManager(journal)
    lease = manager.acquire("r", "w", 1)
    assert_compact(entry(journal, leases={"r": lease}), 8, 5)
    manager.release(lease)
    report = execute_compaction_gc(journal, ["r"], leases={"r": lease})
    assert_skip(report.plan.entries[0], "stale_lease", 8)
    assert journal.head("r")[0] == 8


def test_competing_owner_after_public_plan(journal, db, clock):
    fill(journal, 8)
    assert_compact(entry(journal), 8, 5)
    with LeaseManager(db, clock=clock) as manager:
        manager.acquire("r", "second", 2)
    report = execute_compaction_gc(journal, ["r"])
    assert_skip(report.plan.entries[0], "active_lease_held", 8)
    assert report.skipped_run_ids == ["r"] and not report.receipts


def test_credential_expires_at_write_boundary(journal, db, clock):
    fill(journal, 8)
    lease = LeaseManager(journal).acquire("r", "owner", 2)
    head = journal.head("r")
    assert_compact(entry(journal, leases={"r": lease}), 8, 5)
    # Advance logical time on the first clock sample under SQLite's writer lock.
    # The separate connection observes that lock for either planning strategy.
    with closing(sqlite3.connect(db, isolation_level=None, timeout=0)) as observer:

        def now():
            try:
                observer.execute("BEGIN IMMEDIATE")
            except sqlite3.OperationalError as exc:
                if exc.sqlite_errorcode != sqlite3.SQLITE_BUSY:
                    raise
                if clock() < lease.expires_at:
                    clock.advance(lease.expires_at - clock())
            else:
                observer.rollback()
            return clock()

        journal.clock = now
        try:
            report = execute_compaction_gc(journal, ["r"], leases={"r": lease})
        except StaleLeaseError:
            pass
        else:
            assert_skip(report.plan.entries[0], "stale_lease", 8)
            assert report.receipts == [] and report.total_newly_compacted_events == 0
        journal.clock = clock
    assert journal.head("r") == head and journal.latest("r", "main", "@compact") is None
    assert journal.verify_chain("r").valid


def test_pending_first_request_pins_at_one(journal):
    review(journal)
    fill(journal, 7)
    assert_skip(entry(journal), "pinned_by_pending_approval", 8, pin=1)


def test_minimum_beats_approval_pin(journal):
    review(journal)
    fill(journal, 6)
    assert_skip(entry(journal), "below_min_events", 7)


def test_already_compacted_beats_governance_pin(journal):
    review(journal)
    fill(journal, 7)
    compact_run(journal, "r", 6)
    assert_skip(entry(journal), "already_compacted", 9, current=6)


def test_quorum_one_of_two_still_pins(journal):
    gate, req = review(journal, required=2)
    assert vote(gate, req).status == "pending"
    fill(journal, 6)
    assert_skip(entry(journal), "pinned_by_pending_approval", 8, pin=1)


@pytest.mark.parametrize("resolution", ["quorum", "rejected", "expired"])
def test_resolved_request_releases_pin(journal, resolution):
    gate, req = review(journal, required=2)
    vote(gate, req)
    if resolution == "quorum":
        assert vote(gate, req, "b").status == "approved"
    elif resolution == "rejected":
        assert vote(gate, req, "b", "reject").status == "rejected"
    else:
        assert vote(gate, req, "b", now=15).status == "expired"
    fill(journal, 5)
    assert_compact(entry(journal), 8, 5)


def test_clamp_then_repeat_preserves_hot_request(journal, db):
    fill(journal, 2)
    review(journal)
    fill(journal, 7)
    report = execute_compaction_gc(journal, ["r"])
    assert_compact(report.plan.entries[0], 10, 3, pin=3)
    assert report.total_newly_compacted_events == 2 and report.receipts[0].retain_from_seq == 3
    assert sql(db, "SELECT MIN(seq) FROM entries WHERE run_id='r'") == [(3,)]
    head = journal.head("r")
    repeat = execute_compaction_gc(journal, ["r"])
    assert_skip(repeat.plan.entries[0], "pinned_by_pending_approval", 11, 3, 3)
    assert journal.head("r") == head
    assert repeat.receipts == repeat.compacted_run_ids == []


def test_past_pin_does_not_move_boundary_backwards(journal):
    fill(journal, 1)
    review(journal)
    fill(journal, 8)
    compact_run(journal, "r", 4)
    assert_skip(entry(journal), "pinned_by_pending_approval", 11, 4, 2)


def test_pin_equal_to_raw_target_does_not_mark_clamp(journal):
    fill(journal, 4)
    review(journal)
    fill(journal, 3)
    assert_compact(entry(journal), 8, 5)


def test_approval_protection_can_be_disabled(journal):
    review(journal)
    fill(journal, 7)
    assert_compact(entry(journal, policy=RetentionPolicy(protect_pending_approvals=False)), 8, 5)


def test_governance_state_is_per_request(journal):
    gate, first = review(journal, request_id="first")
    review(journal, request_id="second")
    vote(gate, first)
    fill(journal, 5)
    assert_compact(entry(journal), 8, 2, pin=2)


@pytest.mark.parametrize(
    "branch,key,step",
    [("side", "a", "@approval/x"), ("main", "", "@approval/x"), ("main", "a", "approval/x")],
)
def test_approval_scan_is_scoped(journal, branch, key, step):
    journal.append(
        "r",
        branch,
        step,
        idempotency_key=key,
        output_json=canonical_json(
            {"type": "APPROVAL_REQUESTED", "request": {"policy": {"required_approvals": 1}}}
        ),
    )
    fill(journal, 7)
    assert_compact(entry(journal), 8, 5)


@pytest.mark.parametrize(
    "terminal,receipt", [(False, False), (True, False), (False, True), (True, True)]
)
def test_subrun_requires_both_completion_records(journal, terminal, receipt):
    link(journal)
    if terminal:
        journal.append("child-task", "main", "@result", output_json="42")
    if receipt:
        journal.append("r", "main", "@receipt/task", output_json="{}")
    fill(journal, 7 - int(receipt))
    if terminal and receipt:
        assert_compact(entry(journal), 8, 5)
    else:
        assert_skip(entry(journal), "pinned_by_active_subrun", 8, pin=1)


def test_wrong_branch_receipt_keeps_edge_active(journal):
    parent = DurableAgentRunner(journal, "r")
    parent.fork_branch("side")
    edge = link(journal, branch="side")
    journal.append("child-task", "main", "@result", output_json="1")
    journal.append("r", "main", "@receipt/task", output_json="{}")
    fill(journal, 5)
    assert_compact(entry(journal), 8, edge.seq, pin=edge.seq)


def test_completed_spawn_subrun_unpins(journal):
    parent = DurableAgentRunner(journal, "r")
    assert spawn_subrun(parent, "delegate", lambda _: 19, child_run_id="child") == 19
    fill(journal, 8)
    head = journal.head("r")[0]
    assert_compact(entry(journal), head, head - 3)


def test_subrun_protection_can_be_disabled(journal):
    link(journal)
    fill(journal, 7)
    assert_compact(entry(journal, policy=RetentionPolicy(protect_active_subruns=False)), 8, 5)


@pytest.mark.parametrize("first", ["approval", "subrun"])
def test_earliest_governance_pin_wins(journal, first):
    if first == "approval":
        review(journal)
        link(journal)
        reason = "pinned_by_pending_approval"
    else:
        link(journal)
        review(journal)
        reason = "pinned_by_active_subrun"
    fill(journal, 6)
    assert_skip(entry(journal), reason, 8, pin=1)
    policy = RetentionPolicy(
        protect_pending_approvals=first != "approval", protect_active_subruns=first != "subrun"
    )
    assert_compact(entry(journal, policy=policy), 8, 2, pin=2)


def test_later_active_subrun_after_completed_edge(journal):
    link(journal, "first")
    journal.append("child-first", "main", "@result", output_json="1")
    journal.append("r", "main", "@receipt/first", output_json="{}")
    link(journal, "second")
    fill(journal, 5)
    assert_compact(entry(journal), 8, 3, pin=3)


def test_read_only_modes_leave_db_wal_and_head_unchanged(journal, db):
    fill(journal, 8)
    fill(journal, 2, "tiny")
    head = journal.head("r")
    before = db_bytes(db)
    assert before[1] is not None
    plan = plan_compaction(journal, ["r", "tiny", "missing"])
    assert db_bytes(db) == before
    report = execute_compaction_gc(journal, ["missing", "r", "r", "tiny"], dry_run=True)
    assert report.plan == plan
    assert report.dry_run and report.compacted_run_ids == report.receipts == []
    assert report.skipped_run_ids == ["missing", "tiny"]
    assert report.total_newly_compacted_events == 0
    assert db_bytes(db) == before
    assert journal.head("r") == head and journal.latest("r", "main", "@compact") is None


def test_planning_works_through_readonly_db_connection(journal, db):
    fill(journal, 10)
    before = db_bytes(db)
    with ExecutionJournal(db, readonly=True) as reader:
        assert_compact(entry(reader), 10, 7)
        report = execute_compaction_gc(reader, ["r"], dry_run=True)
        assert report.plan.total_events_to_compact == 6
    assert db_bytes(db) == before


def test_readonly_planning_on_prelease_database(journal, db):
    fill(journal, 8)
    sql(db, "DROP TABLE worker_leases")
    before = db_bytes(db)
    with ExecutionJournal(db, readonly=True) as reader:
        assert_compact(entry(reader), 8, 5)
    assert db_bytes(db) == before


def test_dry_run_hashes_include_all_sorted_entries(journal):
    for run, count in [("z", 8), ("a", 9), ("b", 2)]:
        fill(journal, count, run)
    first = execute_compaction_gc(journal, ["z", "a", "b", "a"], dry_run=True)
    other = execute_compaction_gc(journal, iter(["b", "z", "b", "a"]), dry_run=True)
    assert first == other
    assert [e.run_id for e in first.plan.entries] == ["a", "b", "z"]
    assert (
        first.plan.compactable_runs,
        first.plan.skipped_runs,
        first.plan.total_events_to_compact,
    ) == (2, 1, 9)
    assert first.plan.plan_sha256 == digest(first.plan, "plan_sha256")
    assert first.report_sha256 == digest(first, "report_sha256")


def test_execution_hashes_independent_of_input_order(tmp_path):
    reports = []
    for index, ids in enumerate([["z", "s", "a", "z"], ["a", "a", "z", "s"]]):
        with ExecutionJournal(tmp_path / f"batch{index}.db") as store:
            fill(store, 8, "z")
            fill(store, 9, "a")
            dry = execute_compaction_gc(store, ids, dry_run=True)
            report = execute_compaction_gc(store, iter(ids))
            assert report.plan == dry.plan and report.report_sha256 != dry.report_sha256
            reports.append(report)
    first, second = reports
    assert first == second
    assert (
        not first.dry_run
        and first.compacted_run_ids == ["a", "z"]
        and first.skipped_run_ids == ["s"]
    )
    assert [r.run_id for r in first.receipts] == ["a", "z"]
    assert (
        first.total_newly_compacted_events
        == sum(r.newly_compacted_count for r in first.receipts)
        == 9
    )
    assert first.report_sha256 == digest(first, "report_sha256")
    assert [first.schema_version, first.plan.schema_version] == ["1.3.0"] * 2


def test_unsealed_compaction_still_counts_changes(journal):
    fill(journal, 8)
    fill(journal, 11, "b")
    plan = plan_compaction(journal, ["r", "b"])
    report = execute_compaction_gc(
        journal, ["r", "b"], RetentionPolicy(require_merkle_epoch_seal=False)
    )
    assert report.plan == plan
    assert report.receipts == [] and report.compacted_run_ids == ["b", "r"]
    assert report.total_newly_compacted_events == 11
    assert journal.head("r")[0] == 9 and journal.head("b")[0] == 12
    assert journal.verify_chain("r").valid and journal.verify_chain("b").valid


def test_receipt_exact_wire_fields(epoch, journal):
    receipt, events = epoch
    anchor = journal.latest("r", "main", "@compact")
    assert anchor.seq == len(events) + 1
    assert journal.entries("r")[:-1] == events
    assert receipt.model_dump() == {
        "schema_version": "1.3.0",
        "run_id": "r",
        "prior_retain_from_seq": 1,
        "retain_from_seq": 6,
        "pre_head_seq": 9,
        "pruned_event_count": 5,
        "newly_compacted_count": 5,
        "pre_merkle_root": build_checkpoint_merkle_tree(events).root_hash,
        "pruned_prefix_root": build_checkpoint_merkle_tree(events[:5]).root_hash,
        "anchor_prev_sha256": events[5].prev_entry_sha256,
        "fencing_token": None,
        "receipt_sha256": digest(receipt, "receipt_sha256"),
    }
    assert receipt.anchor_prev_sha256 == anchor.output["anchor_prev_sha256"]


def test_valid_receipt_against_model_or_mapping_generators(epoch):
    receipt, events = epoch
    root = build_checkpoint_merkle_tree(events).root_hash
    assert verify_merkle_epoch_receipt(receipt)
    assert verify_merkle_epoch_receipt(receipt, expected_pre_root=root)
    assert verify_merkle_epoch_receipt(receipt, pre_events=iter(events), expected_pre_root=root)
    wire = (UserDict(event.model_dump(mode="json")) for event in events)
    assert verify_merkle_epoch_receipt(receipt, pre_events=wire)


@pytest.mark.parametrize(
    "field", ["pre_merkle_root", "pruned_prefix_root", "anchor_prev_sha256", "receipt_sha256"]
)
def test_one_bit_digest_changes_invalidate_self_hash(epoch, field):
    receipt, _ = epoch
    changed = receipt.model_copy(update={field: flip(getattr(receipt, field))})
    assert verify_merkle_epoch_receipt(changed) is False


@pytest.mark.parametrize(
    "field,bad",
    [
        ("schema_version", "1.3.1"),
        ("run_id", "different"),
        ("prior_retain_from_seq", 2),
        ("retain_from_seq", 7),
        ("pre_head_seq", 10),
        ("pruned_event_count", 4),
        ("newly_compacted_count", 4),
        ("fencing_token", 2),
    ],
)
def test_each_metadata_field_is_digest_bound(epoch, field, bad):
    receipt, _ = epoch
    assert verify_merkle_epoch_receipt(receipt.model_copy(update={field: bad})) is False


@pytest.mark.parametrize(
    "changes",
    [
        {"pruned_event_count": 4},
        {"newly_compacted_count": 4},
        {"prior_retain_from_seq": 6, "newly_compacted_count": 0},
        {"prior_retain_from_seq": 7, "newly_compacted_count": -1},
        {"prior_retain_from_seq": 0, "newly_compacted_count": 6},
        {"pre_head_seq": 5},
        {"schema_version": "1.2.0"},
    ],
)
def test_rehashed_invalid_arithmetic_and_version_fail_closed(epoch, changes):
    receipt, _ = epoch
    assert verify_merkle_epoch_receipt(reseal(receipt, **changes)) is False


@pytest.mark.parametrize("field", ["pre_merkle_root", "pruned_prefix_root", "anchor_prev_sha256"])
def test_rehashed_wrong_digest_is_detected_from_pre_events(epoch, field):
    receipt, events = epoch
    forged = reseal(receipt, **{field: flip(getattr(receipt, field))})
    assert verify_merkle_epoch_receipt(forged, pre_events=events) is False


def test_wrong_external_root_alone_rejects_receipt(epoch):
    receipt, _ = epoch
    assert not verify_merkle_epoch_receipt(receipt, expected_pre_root=flip(receipt.pre_merkle_root))


@pytest.mark.parametrize(
    "change", ["short", "long", "reverse", "duplicate", "edit", "mixed", "missing-prev"]
)
def test_wrong_event_evidence_fails_closed(epoch, change):
    receipt, events = epoch
    evidence = [e.model_dump(mode="json") for e in events]
    if change == "short":
        evidence.pop()
    elif change == "long":
        evidence.append(evidence[-1])
    elif change == "reverse":
        evidence.reverse()
    elif change == "duplicate":
        evidence[-1] = evidence[0]
    elif change == "edit":
        evidence[-1]["output_json"] = '"changed"'
    elif change == "mixed":
        evidence[-1]["run_id"] = "s"
    else:
        del evidence[receipt.retain_from_seq - 1]["prev_entry_sha256"]
        receipt = reseal(receipt, pre_merkle_root=build_checkpoint_merkle_tree(evidence).root_hash)
    assert verify_merkle_epoch_receipt(receipt, pre_events=iter(evidence)) is False


def test_rehashed_wrong_pre_head_with_valid_counts_still_rejects_events(epoch):
    receipt, events = epoch
    assert not verify_merkle_epoch_receipt(reseal(receipt, pre_head_seq=10), pre_events=events)


@pytest.mark.parametrize(
    "field,bad",
    [
        ("pre_head_seq", "9"),
        ("retain_from_seq", None),
        ("prior_retain_from_seq", True),
        ("fencing_token", float("nan")),
        ("receipt_sha256", object()),
        ("pruned_event_count", []),
    ],
)
def test_unvalidated_receipt_cannot_raise(epoch, field, bad):
    receipt, events = epoch
    changed = receipt.model_copy(update={field: bad})
    assert verify_merkle_epoch_receipt(changed, pre_events=events) is False


@pytest.mark.parametrize(
    "field",
    [
        "prior_retain_from_seq",
        "retain_from_seq",
        "pre_head_seq",
        "newly_compacted_count",
        "pruned_event_count",
        "fencing_token",
    ],
)
def test_receipt_numeric_fields_are_strict(epoch, field):
    receipt, _ = epoch
    for bad in [True, "4", 4.0, float("nan")]:
        with pytest.raises(ValidationError):
            MerkleEpochReceipt.model_validate(receipt.model_dump() | {field: bad})


@pytest.mark.parametrize(
    "field", ["pre_merkle_root", "pruned_prefix_root", "anchor_prev_sha256", "receipt_sha256"]
)
def test_wire_hash_requires_lowercase_hex(epoch, field):
    receipt, _ = epoch
    for bad in ["A" * 64, "g" * 64, "0" * 63]:
        with pytest.raises(ValidationError):
            MerkleEpochReceipt.model_validate(receipt.model_dump() | {field: bad})


def test_later_epoch_counts_increment_but_seals_whole_prefix(epoch, journal, db):
    prior, _ = epoch
    fill(journal, 4)
    before = journal.entries("r")
    report = execute_compaction_gc(journal, ["r"])
    (receipt,) = report.receipts
    boundary = len(before) - 3
    assert receipt.prior_retain_from_seq == prior.retain_from_seq
    assert receipt.retain_from_seq == boundary
    assert (
        receipt.newly_compacted_count
        == report.total_newly_compacted_events
        == boundary - prior.retain_from_seq
    )
    assert receipt.pruned_event_count == boundary - 1
    assert (
        receipt.pruned_prefix_root == build_checkpoint_merkle_tree(before[: boundary - 1]).root_hash
    )
    assert verify_merkle_epoch_receipt(receipt, pre_events=before)
    assert sql(db, "SELECT MIN(seq),COUNT(*) FROM entries WHERE run_id='r'") == [(boundary, 5)]


def test_reconstructed_state_on_both_sides_of_fork_survives_reopen(journal, db):
    parent = DurableAgentRunner(journal, "r")
    fill(journal, 2)
    parent.fork_branch("side")
    fork_seq = journal.head("r")[0]
    fill(journal, 3, branch="side")
    journal.snapshot("r", "side")
    fill(journal, 4)
    head = journal.head("r")[0]
    points = [
        (branch, seq)
        for branch, start in [("main", 0), ("side", fork_seq)]
        for seq in range(start, head + 1)
    ]
    states = {(branch, seq): journal.reconstruct_state("r", seq, branch) for branch, seq in points}
    references = {(branch, seq): journal.references("r", branch, seq) for branch, seq in points}
    assert states["main", head] != states["side", head]
    events = journal.entries("r")
    report = execute_compaction_gc(journal, ["r"])
    assert report.compacted_run_ids == ["r"]
    with ExecutionJournal(db, readonly=True) as reader:
        assert reader.verify_chain("r").valid
        assert reader.entries("r")[:-1] == events
        for branch, seq in points:
            assert reader.reconstruct_state("r", seq, branch) == states[branch, seq]
            assert reader.references("r", branch, seq) == references[branch, seq]
        for branch in ("main", "side"):
            assert reader.reconstruct_state("r", branch_id=branch) == states[branch, head]


def test_aborted_prefix_write_leaves_no_partial_epoch(journal, db):
    fill(journal, 8)
    events = journal.entries("r")
    head = journal.head("r")
    sql(
        db,
        """CREATE TRIGGER abort_pack BEFORE DELETE ON entries WHEN OLD.seq=2
                BEGIN SELECT RAISE(ABORT, 'injected pack interruption'); END""",
    )
    # The public contract specifies atomic state, independent of the storage error wrapper.
    with suppress(Exception):
        execute_compaction_gc(journal, ["r"])
    with ExecutionJournal(db, readonly=True) as reader:
        assert reader.head("r") == head
        assert reader.entries("r") == events and reader.latest("r", "main", "@compact") is None
        assert reader.verify_chain("r").valid
    assert sql(db, "SELECT COUNT(*) FROM prefixes") == [(0,)]
    sql(db, "DROP TRIGGER abort_pack")
    retried = execute_compaction_gc(journal, ["r"])
    assert verify_merkle_epoch_receipt(retried.receipts[0], pre_events=events)


def test_two_writers_at_stable_pin_make_one_epoch(journal, db):
    fill(journal, 2)
    review(journal)
    fill(journal, 7)
    barrier = Barrier(2)

    def compact():
        with ExecutionJournal(db) as writer:
            barrier.wait(timeout=10)
            return execute_compaction_gc(writer, ["r"])

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(compact) for _ in range(2)]
        reports = [future.result(timeout=20) for future in futures]
    assert sorted(r.total_newly_compacted_events for r in reports) == [0, 2]
    assert sorted(len(r.receipts) for r in reports) == [0, 1]
    assert journal.head("r")[0] == 11 and journal.verify_chain("r").valid


@pytest.mark.parametrize("commit", [False, True], ids=["before-commit", "after-commit"])
def test_durable_epoch_across_abrupt_process_exit(db, commit):
    with ExecutionJournal(db) as writer:
        fill(writer, 8)
        events = writer.entries("r")

    worker = """
import os
import sys
from durable_agent_checkpoint import ExecutionJournal
from durable_agent_checkpoint.compaction_gc import execute_compaction_gc

with ExecutionJournal(sys.argv[1]) as journal:
    with journal.transaction():
        report = execute_compaction_gc(journal, ["r"])
        assert report.total_newly_compacted_events == 4
        if sys.argv[2] == "before":
            os._exit(73)
    os._exit(73)
"""
    child = subprocess.run(
        [sys.executable, "-B", "-c", worker, str(db), "after" if commit else "before"],
        cwd=Path(gc.__file__).resolve().parents[1],
        capture_output=True,
        check=False,
        text=True,
        timeout=20,
    )
    assert child.returncode == 73, child.stderr
    with ExecutionJournal(db) as reopened:
        assert reopened.verify_chain("r").valid
        assert reopened.entries("r")[:8] == events
        assert reopened.head("r")[0] == 8 + int(commit)
        anchor = reopened.latest("r", "main", "@compact")
        if commit:
            assert anchor.output["retain_from_seq"] == 5
            assert sql(db, "SELECT MIN(seq) FROM entries") == [(5,)]
        else:
            assert anchor is None and sql(db, "SELECT COUNT(*) FROM prefixes") == [(0,)]
            retried = execute_compaction_gc(reopened, ["r"])
            assert verify_merkle_epoch_receipt(retried.receipts[0], pre_events=events)
