"""Public-interface contract tests for retention decisions and Merkle epoch evidence."""

import hashlib
import json
import sqlite3
from contextlib import closing, nullcontext

import pytest
from pydantic import ValidationError

from durable_agent_checkpoint import (
    ApprovalDecision,
    ApprovalGate,
    ApprovalPolicy,
    CheckpointModel,
    CompactionAnchor,
    DurableAgentRunner,
    ExecutionJournal,
    FakeClock,
    LeaseManager,
    SubRunLink,
    WorkerLease,
    build_checkpoint_merkle_tree,
    canonical_json,
    compact_run,
    compaction_gc,
    sha256_canonical,
)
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
def journal():
    with ExecutionJournal(clock=FakeClock(10)) as store:
        yield store


def append(journal, count, run="r"):
    for i in range(count):
        journal.append(run, "main", "value", output_json=canonical_json({"v": i}))


def only(journal, policy=None, **kwargs):
    (entry,) = plan_compaction(journal, ["r"], policy, **kwargs).entries
    return entry


def check_skip(entry, reason, head, current=1, pin=None):
    assert entry.model_dump() == {
        "run_id": entry.run_id,
        "action": "skip",
        "reason": reason,
        "head_seq": head,
        "current_retain_from_seq": current,
        "planned_retain_from_seq": current,
        "events_to_compact": 0,
        "pinned_seq": pin,
    }


def check_eligible(entry, target, *, current=1, pin=None):
    assert (entry.action, entry.reason) == ("compact", "eligible")
    assert (entry.current_retain_from_seq, entry.planned_retain_from_seq) == (current, target)
    assert entry.events_to_compact == target - current
    assert entry.pinned_seq == pin


def assert_seal(model, field):
    payload = model.model_dump(mode="json")
    digest = payload.pop(field)
    assert payload["schema_version"] == "1.3.0"
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=True, separators=(",", ":"))
    assert hashlib.sha256(encoded.encode("utf-8")).hexdigest() == digest


def db_dump(path):
    with closing(sqlite3.connect(path)) as db:
        return list(db.iterdump())


def flip(digest):
    return format(int(digest[0], 16) ^ 1, "x") + digest[1:]


def reseal(receipt, **changes):
    data = receipt.model_dump(mode="json", exclude={"receipt_sha256"}) | changes
    return receipt.model_copy(update=changes | {"receipt_sha256": sha256_canonical(data)})


@pytest.fixture
def epoch(journal):
    append(journal, 9)
    events = journal.entries("r")
    lease = LeaseManager(journal).acquire("r", "owner", 30)
    (receipt,) = execute_compaction_gc(journal, ["r"], leases={"r": lease}).receipts
    return receipt, events


@pytest.mark.parametrize(
    "model",
    [RetentionPolicy, MerkleEpochReceipt, CompactionPlanEntry, CompactionPlan, CompactionGcReport],
)
def test_models_use_frozen_closed_schema(model):
    assert issubclass(model, CheckpointModel)
    assert model.model_config["frozen"] and model.model_config["extra"] == "forbid"


def test_retention_defaults():
    assert RetentionPolicy().model_dump() == {
        "keep_last_events": 4,
        "min_events_to_compact": 8,
        "protect_active_leases": True,
        "protect_pending_approvals": True,
        "protect_active_subruns": True,
        "require_merkle_epoch_seal": True,
    }


def test_exported_contract():
    assert set(compaction_gc.__all__) == {
        "RetentionPolicy",
        "MerkleEpochReceipt",
        "CompactionPlanEntry",
        "CompactionPlan",
        "CompactionGcReport",
        "plan_compaction",
        "execute_compaction_gc",
        "verify_merkle_epoch_receipt",
    }


@pytest.mark.parametrize("field,lower", [("keep_last_events", 1), ("min_events_to_compact", 2)])
@pytest.mark.parametrize("value", [True, "4", 4.0, 0, -1])
def test_policy_rejects_non_integer_or_out_of_range(field, lower, value):
    with pytest.raises(ValidationError):
        RetentionPolicy.model_validate({field: value})
    assert getattr(RetentionPolicy.model_validate({field: lower}), field) == lower


def test_empty_batch_is_sealed(journal):
    plan = plan_compaction(journal, iter(()))
    assert (
        plan.entries,
        plan.compactable_runs,
        plan.skipped_runs,
        plan.total_events_to_compact,
    ) == ([], 0, 0, 0)
    assert_seal(plan, "plan_sha256")
    report = execute_compaction_gc(journal, [])
    assert report.plan == plan
    assert report.compacted_run_ids == report.skipped_run_ids == report.receipts == []
    assert report.total_newly_compacted_events == 0
    assert_seal(report, "report_sha256")


@pytest.mark.parametrize("bad", ["", "  ", "\t", 0, None, ["r"]])
@pytest.mark.parametrize("fn", [plan_compaction, execute_compaction_gc])
def test_invalid_run_in_iterator_rejects_whole_batch(journal, fn, bad):
    append(journal, 8)
    before = journal.head("r")
    with pytest.raises(ValueError):
        fn(journal, iter(["r", bad]))
    assert journal.head("r") == before


def test_sort_deduplicate_and_preserve_nonblank_ids(journal):
    ids = ["z", "r", " r", "r ", "z", " r", "a"]
    for run in ("z", " r", "r "):
        append(journal, 8, run)
    plan = plan_compaction(journal, iter(ids))
    assert [e.run_id for e in plan.entries] == sorted(set(ids))
    assert (plan.compactable_runs, plan.skipped_runs, plan.total_events_to_compact) == (3, 2, 12)
    assert plan == plan_compaction(journal, reversed(ids))
    assert_seal(plan, "plan_sha256")


@pytest.mark.parametrize("started", [True, False])
def test_zero_head_and_absent_row_skip_before_leases(journal, started):
    if started:
        journal.start("r")
    lease = LeaseManager(journal).acquire("r", "owner", 2)
    check_skip(only(journal), "unknown_run", 0)
    check_skip(
        only(journal, leases={"r": lease.model_copy(update={"run_id": "x"})}), "unknown_run", 0
    )


@pytest.mark.parametrize("head", [1, 6, 7])
def test_threshold_uses_pre_compaction_head(journal, head):
    append(journal, head)
    check_skip(only(journal), "below_min_events", head)


@pytest.mark.parametrize("head,keep,target", [(8, 4, 5), (9, 4, 6), (8, 1, 8), (8, 7, 2)])
def test_inclusive_cut_and_threshold_equality(journal, head, keep, target):
    append(journal, head)
    entry = only(journal, RetentionPolicy(keep_last_events=keep))
    assert entry.head_seq == head
    check_eligible(entry, target)


@pytest.mark.parametrize("keep", [8, 9, 1000])
def test_keep_at_least_head_means_already_compacted(journal, keep):
    append(journal, 8)
    check_skip(only(journal, RetentionPolicy(keep_last_events=keep)), "already_compacted", 8)


def test_existing_cut_does_not_retreat(journal):
    append(journal, 8)
    compact_run(journal, "r", 7)
    for keep in [3, 4, 100]:
        check_skip(only(journal, RetentionPolicy(keep_last_events=keep)), "already_compacted", 9, 7)
    check_skip(only(journal, RetentionPolicy(min_events_to_compact=10)), "below_min_events", 9, 7)


def test_readonly_planning_and_dry_run_preserve_all_sql_rows(tmp_path):
    path = tmp_path / "journal.sqlite"
    with ExecutionJournal(path) as j:
        append(j, 8, "z")
        append(j, 12, "a")
        compact_run(j, "a", 3)
    before = db_dump(path)
    with ExecutionJournal(path, readonly=True) as j:
        ids = ["z", "missing", "a", "z"]
        plan = plan_compaction(j, ids)
        report = execute_compaction_gc(j, reversed(ids), dry_run=True)
        assert report.dry_run and report.plan == plan
        assert report.compacted_run_ids == report.receipts == []
        assert report.skipped_run_ids == ["missing"]
        assert report.total_newly_compacted_events == 0 < plan.total_events_to_compact
        assert_seal(report, "report_sha256")
    assert db_dump(path) == before


@pytest.mark.parametrize("seal", [True, False])
def test_batch_totals_and_lossless_storage(tmp_path, seal):
    path = tmp_path / "journal.sqlite"
    with ExecutionJournal(path) as j:
        append(j, 10, "z")
        append(j, 8, "a")
        append(j, 1, "b")
        snapshots = {r: j.entries(r) for r in ("a", "b", "z")}
        policy = RetentionPolicy(require_merkle_epoch_seal=seal)
        ids = ["z", "x", "a", "z", "b"]
        plan = plan_compaction(j, ids, policy)
        report = execute_compaction_gc(j, iter(ids), policy)
        assert report.plan == plan and not report.dry_run
        assert report.compacted_run_ids == ["a", "z"] and report.skipped_run_ids == ["b", "x"]
        assert [r.run_id for r in report.receipts] == (["a", "z"] if seal else [])
        assert report.total_newly_compacted_events == plan.total_events_to_compact == 10
        for r in report.receipts:
            assert r.fencing_token is None
            assert verify_merkle_epoch_receipt(r, pre_events=snapshots[r.run_id])
        assert_seal(report, "report_sha256")
        assert j.entries("b") == snapshots["b"]
    with ExecutionJournal(path, readonly=True) as j, closing(sqlite3.connect(path)) as db:
        for run, cut in [("a", 5), ("z", 7)]:
            assert j.verify_chain(run).valid
            assert j.entries(run)[:-1] == snapshots[run]
            anchor = CompactionAnchor.model_validate(j.latest(run, "main", "@compact").output)
            assert anchor.retain_from_seq == cut
            assert db.execute("SELECT MIN(seq) FROM entries WHERE run_id=?", (run,)).fetchone() == (
                cut,
            )


def test_live_owner_before_minimum_and_pin(journal):
    append(journal, 2)
    LeaseManager(journal).acquire("r", "owner", 2)
    check_skip(only(journal, leases={}), "active_lease_held", 2)


def test_explicit_lease_must_have_a_row(journal):
    append(journal, 8)
    lease = WorkerLease(run_id="r", worker_id="owner", fencing_token=1, expires_at=100)
    check_skip(only(journal, leases={"r": lease}), "stale_lease", 8)


@pytest.mark.parametrize("protect", [True, False])
@pytest.mark.parametrize(
    "field,replacement", [("run_id", "s"), ("worker_id", "other"), ("fencing_token", 2)]
)
def test_explicit_credential_identity_precedes_policy(journal, field, replacement, protect):
    append(journal, 8)
    compact_run(journal, "r", 3)
    lease = LeaseManager(journal).acquire("r", "owner", 20)
    report = execute_compaction_gc(
        journal,
        ["r"],
        RetentionPolicy(protect_active_leases=protect),
        leases={"r": lease.model_copy(update={field: replacement})},
    )
    check_skip(report.plan.entries[0], "stale_lease", 9, 3)
    assert not report.compacted_run_ids and journal.head("r")[0] == 9


@pytest.mark.parametrize("advance", [2, 3])
def test_expiry_is_exclusive_in_both_modes(journal, advance):
    append(journal, 8)
    mgr = LeaseManager(journal)
    lease = mgr.acquire("r", "owner", 2)
    journal.clock.advance(advance)
    check_skip(only(journal, leases={"r": lease}), "stale_lease", 8)
    before = mgr.inspect("r")
    report = execute_compaction_gc(journal, ["r"])
    assert report.compacted_run_ids == ["r"]
    assert report.receipts[0].fencing_token is None
    assert mgr.inspect("r") == before


def test_explicit_credential_expires_even_if_row_was_renewed(journal):
    append(journal, 8)
    mgr = LeaseManager(journal)
    old = mgr.acquire("r", "owner", 2)
    new = mgr.renew(old, 8)
    journal.clock.advance(2)
    assert mgr.inspect("r")[0]["status"] == "active"
    check_skip(only(journal, leases={"r": old}), "stale_lease", 8)
    check_eligible(only(journal, leases={"r": new}), 5)


def test_expired_row_cannot_be_extended_by_credential_alone(journal):
    append(journal, 8)
    old = LeaseManager(journal).acquire("r", "owner", 1)
    journal.clock.advance(1)
    check_skip(
        only(journal, leases={"r": old.model_copy(update={"expires_at": 100})}), "stale_lease", 8
    )


def test_reacquire_by_same_owner_invalidates_old_token(journal):
    append(journal, 8)
    mgr = LeaseManager(journal)
    old = mgr.acquire("r", "owner", 3)
    new = mgr.acquire("r", "owner", 3)
    check_skip(only(journal, leases={"r": old}), "stale_lease", 8)
    report = execute_compaction_gc(journal, ["r"], leases={"r": new})
    assert report.receipts[0].fencing_token == new.fencing_token > old.fencing_token
    assert journal.head("r")[0] == 9 and journal.verify_chain("r").valid


def test_released_row_cannot_authorize_explicit_credential(journal):
    append(journal, 8)
    mgr = LeaseManager(journal)
    lease = mgr.acquire("r", "owner", 30)
    mgr.release(lease)
    check_skip(
        only(journal, RetentionPolicy(protect_active_leases=False), leases={"r": lease}),
        "stale_lease",
        8,
    )
    assert execute_compaction_gc(journal, ["r"]).compacted_run_ids == ["r"]
    assert mgr.inspect("r")[0]["status"] == "released"


def test_opt_out_allows_maintenance_without_claiming_worker_identity(journal):
    append(journal, 8)
    mgr = LeaseManager(journal)
    lease = mgr.acquire("r", "owner", 5)
    before = mgr.inspect("r")
    report = execute_compaction_gc(
        journal, ["r"], RetentionPolicy(protect_active_leases=False), leases={"other": lease}
    )
    assert report.receipts[0].fencing_token is None
    assert mgr.inspect("r") == before
    assert mgr.renew(lease, 6).fencing_token == lease.fencing_token


def test_batch_with_two_lease_owners_and_one_missing_credential(journal):
    mgr = LeaseManager(journal)
    leases = {}
    for run in ["z", "b", "a"]:
        append(journal, 8, run)
        leases[run] = mgr.acquire(run, run, 20)
    leases.pop("b")
    report = execute_compaction_gc(journal, ["z", "b", "a"], leases=leases)
    assert report.compacted_run_ids == ["a", "z"] and report.skipped_run_ids == ["b"]
    assert [r.fencing_token for r in report.receipts] == [
        leases[r].fencing_token for r in ["a", "z"]
    ]


KEYS = {"amy": ("operator", b"a" * 32), "bo": ("security", b"b" * 32)}


def request_review(journal, name="one", quorum=1):
    gate = ApprovalGate(journal, "r", approvers=KEYS)
    return gate.request_approval(
        name,
        step_id="step-" + name,
        action_summary=name,
        payload_sha256=sha256_canonical(name),
        now_ms=1,
        policy=ApprovalPolicy(required_approvals=quorum, ttl_ms=10),
    )


def vote(journal, request, who="amy", verdict="approve", now=3):
    role, key = KEYS[who]
    decision = ApprovalDecision.sign(
        request,
        decision_id=who,
        approver_id=who,
        role=role,
        key=key,
        decided_at_ms=3,
        verdict=verdict,
        reason="reviewed",
    )
    return ApprovalGate(journal, "r", approvers=KEYS).record_decision(decision, now_ms=now)


def test_first_approval_prevents_compaction(journal):
    request_review(journal)
    append(journal, 8)
    check_skip(only(journal), "pinned_by_pending_approval", 9, pin=1)
    assert execute_compaction_gc(journal, ["r"]).receipts == []


def test_quorum_and_second_epoch_after_final_vote(journal):
    append(journal, 2)
    review = request_review(journal, quorum=2)
    assert vote(journal, review).status == "pending"
    append(journal, 8)
    report = execute_compaction_gc(journal, ["r"])
    check_eligible(report.plan.entries[0], 3, pin=3)
    check_skip(only(journal), "pinned_by_pending_approval", 13, 3, 3)
    assert vote(journal, review, who="bo").status == "approved"
    check_eligible(only(journal), 11, current=3)


@pytest.mark.parametrize("resolve_earlier", [True, False])
def test_each_approval_has_independent_lifetime(journal, resolve_earlier):
    append(journal, 1)
    early = request_review(journal, "early")
    append(journal, 3)
    later = request_review(journal, "later")
    vote(journal, early if resolve_earlier else later)
    append(journal, 6)
    pin = 6 if resolve_earlier else 2
    check_eligible(only(journal), pin, pin=pin)


@pytest.mark.parametrize(
    "verdict,now,status",
    [("approve", 3, "approved"), ("reject", 3, "rejected"), ("approve", 11, "expired")],
)
def test_terminal_approval_records_remove_pin(journal, verdict, now, status):
    review = request_review(journal)
    assert vote(journal, review, verdict=verdict, now=now).status == status
    append(journal, 8)
    check_eligible(only(journal), 7)


def test_opt_out_approval_and_pin_before_existing_cut(journal):
    append(journal, 1)
    request_review(journal)
    append(journal, 9)
    report = execute_compaction_gc(journal, ["r"], RetentionPolicy(protect_pending_approvals=False))
    check_eligible(report.plan.entries[0], 8)
    check_skip(only(journal), "pinned_by_pending_approval", 12, 8, 2)


@pytest.mark.parametrize("before", [4, 5])
def test_pin_at_or_after_target_is_not_reported(journal, before):
    append(journal, before)
    request_review(journal)
    append(journal, 7 - before)
    check_eligible(only(journal), 5)


@pytest.mark.parametrize("branch,key", [("main", ""), ("fork", "real-key")])
def test_approval_scan_filters_branch_and_idempotency_key(journal, branch, key):
    journal.append("r", branch, "@approval/a", idempotency_key=key, output_json="null")
    append(journal, 7)
    check_eligible(only(journal), 5)


def link(journal, child="child", branch="main"):
    step = "step-" + child
    edge = SubRunLink(
        parent_run_id="r",
        parent_branch_id=branch,
        parent_step_key=step,
        child_run_id=child,
        child_idempotency_key="key-" + child,
    )
    journal.append("r", branch, "@subrun/" + step, output_json=canonical_json(edge.model_dump()))
    journal.append(child, "main", "@parent", output_json=canonical_json(edge.model_dump()))
    return edge


def finish_child(journal, edge):
    journal.append(edge.child_run_id, "main", "@result", output_json="42")


def parent_receipt(journal, edge, branch=None):
    journal.append(
        "r",
        branch or edge.parent_branch_id,
        "@receipt/" + edge.parent_step_key,
        output_json=canonical_json({"child_run_id": edge.child_run_id}),
    )


@pytest.mark.parametrize(
    "terminal,receipt", [(False, False), (True, False), (False, True), (True, True)]
)
def test_subrun_requires_both_endpoints(journal, terminal, receipt):
    edge = link(journal)
    if terminal:
        finish_child(journal, edge)
    if receipt:
        parent_receipt(journal, edge)
    append(journal, 8)
    if terminal and receipt:
        check_eligible(only(journal), 7)
    else:
        check_skip(only(journal), "pinned_by_active_subrun", journal.head("r")[0], pin=1)


def test_fork_subrun_ignores_receipt_on_wrong_branch(journal):
    DurableAgentRunner(journal, "r").fork_branch("trial")
    edge = link(journal, branch="trial")
    finish_child(journal, edge)
    parent_receipt(journal, edge, branch="main")
    append(journal, 8)
    report = execute_compaction_gc(journal, ["r"])
    check_eligible(report.plan.entries[0], 2, pin=2)
    check_skip(only(journal), "pinned_by_active_subrun", 12, 2, 2)
    parent_receipt(journal, edge)
    check_eligible(only(journal), 10, current=2)


def test_completed_earlier_subrun_does_not_mask_next_active_one(journal):
    first = link(journal, "first")
    finish_child(journal, first)
    parent_receipt(journal, first)
    append(journal, 1)
    link(journal, "second")
    link(journal, "third")
    append(journal, 7)
    check_eligible(only(journal), 4, pin=4)


def test_protection_flags_independently_select_earliest_pin(journal):
    append(journal, 1)
    link(journal)
    append(journal, 1)
    request_review(journal)
    append(journal, 8)
    check_eligible(only(journal), 2, pin=2)
    check_eligible(only(journal, RetentionPolicy(protect_active_subruns=False)), 4, pin=4)
    check_eligible(only(journal, RetentionPolicy(protect_pending_approvals=False)), 2, pin=2)
    check_eligible(
        only(
            journal, RetentionPolicy(protect_pending_approvals=False, protect_active_subruns=False)
        ),
        9,
    )


def test_approval_before_active_subrun_takes_precedence(journal):
    request_review(journal)
    link(journal)
    append(journal, 8)
    check_skip(only(journal), "pinned_by_pending_approval", 10, pin=1)


def test_raw_target_precedes_pin_scan(journal):
    request_review(journal)
    append(journal, 7)
    check_skip(only(journal, RetentionPolicy(keep_last_events=8)), "already_compacted", 8)


@pytest.mark.parametrize("damage", ["value", "prefix", "anchor"])
def test_corrupt_run_isolated_even_when_leased(tmp_path, damage):
    path = tmp_path / "journal.sqlite"
    with ExecutionJournal(path) as j:
        for run in ["run-bad", "run-good"]:
            append(j, 8, run)
        anchor = compact_run(j, "run-bad", 2)
        if damage == "anchor":
            # Schema-invalid control record with a valid entry digest and physical boundary.
            payload = anchor.model_dump(exclude={"snapshots"})
            j.append("run-bad", "main", "@compact", output_json=canonical_json(payload))
        head = j.head("run-bad")
        LeaseManager(j).acquire("run-bad", "owner", 100)
    with closing(sqlite3.connect(path)) as db, db:
        if damage == "value":
            db.execute("UPDATE entries SET output_json='42' WHERE run_id='run-bad' AND seq=5")
        if damage == "prefix":
            db.execute("UPDATE prefixes SET history=X'00' WHERE run_id='run-bad'")
    with ExecutionJournal(path) as j:
        report = execute_compaction_gc(j, ["run-good", "run-bad"])
        check_skip(report.plan.entries[0], "integrity_error", head[0])
        assert report.skipped_run_ids == ["run-bad"] and report.compacted_run_ids == ["run-good"]
        assert j.head("run-bad") == head and j.verify_chain("run-good").valid
        assert report.total_newly_compacted_events == 4
        assert [r.run_id for r in report.receipts] == ["run-good"]


def test_three_epochs_commit_to_full_archived_prefix(journal):
    append(journal, 9)
    prior = 1
    for added in [0, 4, 6]:
        append(journal, added)
        events = journal.entries("r")
        cut = len(events) - 3
        report = execute_compaction_gc(journal, ["r"])
        (r,) = report.receipts
        check_eligible(report.plan.entries[0], cut, current=prior)
        assert (r.pre_head_seq, r.prior_retain_from_seq, r.retain_from_seq) == (
            len(events),
            prior,
            cut,
        )
        assert r.newly_compacted_count == report.total_newly_compacted_events == cut - prior
        assert r.pruned_event_count == cut - 1
        assert r.pre_merkle_root == build_checkpoint_merkle_tree(events).root_hash
        assert r.pruned_prefix_root == build_checkpoint_merkle_tree(events[: cut - 1]).root_hash
        assert (
            r.anchor_prev_sha256
            == events[cut - 1].prev_entry_sha256
            == events[cut - 2].entry_sha256
        )
        assert verify_merkle_epoch_receipt(
            r, pre_events=iter(events), expected_pre_root=r.pre_merkle_root
        )
        if prior > 1:
            assert r.newly_compacted_count < r.pruned_event_count
            assert (
                r.pruned_prefix_root
                != build_checkpoint_merkle_tree(events[prior - 1 : cut - 1]).root_hash
            )
        assert_seal(r, "receipt_sha256")
        prior = cut


@pytest.mark.parametrize("form", ["objects", "dicts", "mixed"])
def test_verification_consumes_one_snapshot_in_wire_or_model_form(epoch, form):
    r, events = epoch
    evidence = (
        e.model_dump(mode="json") if form == "dicts" or (form == "mixed" and e.seq % 2) else e
        for e in events
    )
    assert verify_merkle_epoch_receipt(r, pre_events=evidence, expected_pre_root=r.pre_merkle_root)
    assert list(evidence) == []


def test_standalone_receipt_and_trusted_root(epoch):
    r, _ = epoch
    assert verify_merkle_epoch_receipt(r)
    assert verify_merkle_epoch_receipt(r, expected_pre_root=r.pre_merkle_root)
    assert verify_merkle_epoch_receipt(r, expected_pre_root=flip(r.pre_merkle_root)) is False


@pytest.mark.parametrize(
    "field", ["pre_merkle_root", "pruned_prefix_root", "anchor_prev_sha256", "receipt_sha256"]
)
def test_one_bit_change_in_each_digest_breaks_seal(epoch, field):
    r, events = epoch
    tampered = r.model_copy(update={field: flip(getattr(r, field))})
    assert verify_merkle_epoch_receipt(tampered) is False
    assert verify_merkle_epoch_receipt(tampered, pre_events=events) is False


@pytest.mark.parametrize(
    "field",
    [
        "pre_head_seq",
        "prior_retain_from_seq",
        "retain_from_seq",
        "newly_compacted_count",
        "pruned_event_count",
        "fencing_token",
    ],
)
def test_one_bit_change_in_each_integer_breaks_seal(epoch, field):
    r, _ = epoch
    assert verify_merkle_epoch_receipt(r.model_copy(update={field: getattr(r, field) ^ 2})) is False


@pytest.mark.parametrize("field", ["pre_merkle_root", "pruned_prefix_root", "anchor_prev_sha256"])
@pytest.mark.parametrize("wire", [False, True])
def test_rehashed_commitment_still_needs_to_match_evidence(epoch, field, wire):
    r, events = epoch
    tampered = reseal(r, **{field: flip(getattr(r, field))})
    evidence = (e.model_dump(mode="json") if wire else e for e in events)
    assert verify_merkle_epoch_receipt(tampered, pre_events=evidence) is False


@pytest.mark.parametrize(
    "changes",
    [
        {"pruned_event_count": 4},
        {"newly_compacted_count": 3},
        {"prior_retain_from_seq": 0},
        {"pre_head_seq": 5},
        {"pre_head_seq": True},
        {"fencing_token": False},
        {"fencing_token": 0},
        {"schema_version": "1.2.0"},
        {"newly_compacted_count": "5"},
        {"run_id": ""},
        {"pre_merkle_root": "A" * 64},
        {"pruned_prefix_root": "a" * 63},
        {"anchor_prev_sha256": "g" * 64},
    ],
)
def test_resealed_receipt_rejects_invalid_arithmetic_and_wire_types(epoch, changes):
    r, _ = epoch
    assert verify_merkle_epoch_receipt(reseal(r, **changes)) is False


@pytest.mark.parametrize(
    "field,value", [("run_id", "another"), ("pre_head_seq", 8), ("pre_head_seq", 10)]
)
def test_resealed_identity_and_length_must_match_snapshot(epoch, field, value):
    r, events = epoch
    assert verify_merkle_epoch_receipt(reseal(r, **{field: value}), pre_events=events) is False


@pytest.mark.parametrize(
    "change", ["empty", "first_missing", "last_missing", "duplicate", "reordered", "extra"]
)
def test_wrong_snapshot_geometry_fails_closed(epoch, change):
    r, events = epoch
    broken = {
        "empty": [],
        "first_missing": events[1:],
        "last_missing": events[:-1],
        "duplicate": [events[1], *events[1:]],
        "reordered": [events[1], events[0], *events[2:]],
        "extra": [*events, events[-1]],
    }[change]
    assert verify_merkle_epoch_receipt(r, pre_events=iter(broken)) is False


@pytest.mark.parametrize(
    "field", ["run_id", "output_json", "entry_sha256", "prev_entry_sha256", "seq"]
)
def test_event_tamper_in_mapping_fails_closed(epoch, field):
    r, events = epoch
    data = [e.model_dump(mode="json") for e in events]
    data[r.retain_from_seq - 1][field] = "changed"
    assert verify_merkle_epoch_receipt(r, pre_events=iter(data)) is False


def test_malformed_event_mapping_fails_closed(epoch):
    r, events = epoch
    data = [e.model_dump(mode="json") for e in events]
    del data[r.retain_from_seq - 1]["prev_entry_sha256"]
    assert verify_merkle_epoch_receipt(r, pre_events=data) is False


def test_interrupted_evidence_iterator_fails_closed(epoch):
    r, events = epoch

    def interrupted():
        yield events[0]
        raise ValueError("truncated evidence stream")

    assert verify_merkle_epoch_receipt(r, pre_events=interrupted()) is False


def test_matching_counter_arithmetic_cannot_rewrite_previous_epoch(journal):
    append(journal, 8)
    compact_run(journal, "r", 3)
    events = journal.entries("r")
    (r,) = execute_compaction_gc(journal, ["r"]).receipts
    tampered = reseal(r, prior_retain_from_seq=1, newly_compacted_count=r.retain_from_seq - 1)
    assert verify_merkle_epoch_receipt(tampered, pre_events=events) is False


@pytest.mark.parametrize("outer_transaction", [False, True])
def test_expiry_during_write_rolls_back_only_its_epoch(journal, outer_transaction):
    append(journal, 8, "a")
    append(journal, 8, "z")
    lease = LeaseManager(journal).acquire("a", "owner", 5)
    before = journal.entries("a")
    original_clock = journal.clock

    def clock():
        if journal.head("a")[0] > len(before) and original_clock() < lease.expires_at:
            original_clock.advance(5)
        return original_clock()

    journal.clock = clock
    with journal.transaction() if outer_transaction else nullcontext():
        report = execute_compaction_gc(journal, ["a", "z"], leases={"a": lease})
        check_skip(report.plan.entries[0], "stale_lease", 8)
        assert report.compacted_run_ids == ["z"] and report.total_newly_compacted_events == 4
        assert [r.run_id for r in report.receipts] == ["z"]
    assert journal.entries("a") == before
    assert journal.verify_chain("a").valid and journal.verify_chain("z").valid
    assert journal.head("z")[0] == 9


def test_rehashed_dict_evidence_cannot_hide_broken_entry_digest(epoch):
    receipt, events = epoch
    evidence = [e.model_dump(mode="json") for e in events]
    evidence[-1]["step_key"] = "changed after sealing"
    tampered = reseal(receipt, pre_merkle_root=build_checkpoint_merkle_tree(evidence).root_hash)
    assert verify_merkle_epoch_receipt(tampered, pre_events=evidence) is False


def test_snapshot_with_valid_digest_must_describe_its_actual_boundary(journal):
    append(journal, 9)
    anchor = compact_run(journal, "r", 4)
    data = anchor.model_dump(mode="json")
    data["snapshots"]["main"].update(state_json="{}", state_sha256=sha256_canonical({}))
    journal.append("r", "main", "@compact", output_json=canonical_json(data))
    assert journal.verify_chain("r").valid
    check_skip(only(journal), "integrity_error", 11)


def test_report_preserves_wire_schema_on_json_round_trip(epoch, journal):
    receipt, _ = epoch
    assert MerkleEpochReceipt.model_validate_json(receipt.model_dump_json()) == receipt
    report = execute_compaction_gc(journal, ["r"], dry_run=True)
    assert CompactionGcReport.model_validate_json(report.model_dump_json()) == report
    assert CompactionPlan.model_validate_json(report.plan.model_dump_json()) == report.plan
