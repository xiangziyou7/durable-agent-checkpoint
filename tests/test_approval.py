import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from io import StringIO
from pathlib import Path
from threading import Barrier

import pytest

from durable_agent_checkpoint import (
    ApprovalDecision,
    ApprovalGate,
    ApprovalPolicy,
    CheckpointError,
    DurableAgentRunner,
    ExecutionJournal,
    JournalStore,
    KeyedTool,
    SqliteJournalStore,
    sha256_canonical,
)
from durable_agent_checkpoint.cli import main

KEYS = {"a": ("operator", b"A" * 32), "b": ("security", b"B" * 32)}
HASH = sha256_canonical({"tool": "write", "args": {"value": 1}})


def request(gate, **kwargs):
    params = {
        "step_id": "write",
        "action_summary": "write value",
        "payload_sha256": HASH,
        "now_ms": 5,
        "policy": ApprovalPolicy(required_approvals=2, ttl_ms=10),
    }
    return gate.request_approval("review", **(params | kwargs))


def vote(req, who="a", **kwargs):
    role, key = KEYS[who]
    params = {
        "decision_id": who,
        "approver_id": who,
        "role": role,
        "key": key,
        "verdict": "approve",
        "decided_at_ms": 6,
    }
    return ApprovalDecision.sign(req, **(params | kwargs))


def check(gate, now=7, digest=HASH):
    return gate.can_resume("review", expected_payload_sha256=digest, now_ms=now)


@pytest.fixture(params=[JournalStore, SqliteJournalStore], ids=["file", "sqlite"])
def gate(tmp_path, request):
    with request.param(tmp_path / "journal.sqlite") as store:
        yield ApprovalGate(store, "r", approvers=KEYS)


def test_pause_replay_quorum_and_single_application(gate):
    req = request(gate)
    head = gate.store.head("r")
    assert req == request(gate, now_ms=9)
    assert gate.store.head("r") == head
    with pytest.raises(CheckpointError, match="resume_step"):
        DurableAgentRunner(gate.store, "r").run_step("write", int, {})
    with pytest.raises(ValueError, match="already reviewed"):
        gate.request_approval(
            "other", step_id="write", action_summary="other", payload_sha256=HASH, now_ms=7
        )
    applied = []
    tool = KeyedTool("write", lambda key, args: applied.append(key))
    for reviewer, status in [("a", "pending"), ("b", "approved")]:
        assert not check(gate).valid
        with pytest.raises(ValueError):
            gate.resume_step("review", tool, {"value": 1}, now_ms=6)
        assert gate.record_decision(vote(req, reviewer), now_ms=7).status == status
    result = check(gate)
    assert result.valid and result.approvals == 2
    with pytest.raises(ValueError):
        gate.resume_step("review", tool, {"value": 2}, now_ms=7)
    for _ in range(2):
        gate.resume_step("review", tool, {"value": 1}, now_ms=7)
    assert len(applied) == 1
    assert not check(gate, now=6).valid
    assert check(gate, now=14).valid
    assert not check(gate, now=15).valid
    assert not check(gate, digest="0" * 64).valid
    assert request(gate).status == "approved"


@pytest.mark.parametrize(
    "change",
    [
        {"step_id": "other"},
        {"action_summary": "replacement"},
        {"payload_sha256": "1" * 64},
        {"policy": ApprovalPolicy()},
        {"step_id": "@reserved"},
        {"now_ms": False},
        {"now_ms": -1},
        {"payload_sha256": "AB" * 32},
        {"action_summary": " "},
    ],
)
def test_request_contract_is_immutable(gate, change):
    request(gate)
    head = gate.store.head("r")
    with pytest.raises(ValueError):
        request(gate, **change)
    assert gate.store.head("r") == head


@pytest.mark.parametrize(
    "change",
    [
        {"decision_id": "other"},
        {"request_id": "other"},
        {"run_id": "other"},
        {"approver_id": "b"},
        {"approver_id": "unknown"},
        {"role": "security"},
        {"role": "admin"},
        {"verdict": "reject"},
        {"decided_at_ms": 4},
        {"decided_at_ms": 9},
        {"reason": "different"},
        {"decision_sha256": "0" * 64},
        {"decision_sha256": "G" * 64},
    ],
)
def test_altered_vote_never_advances_state(gate, change):
    req = request(gate)
    before = gate.store.head("r")
    with pytest.raises(ValueError):
        gate.record_decision(replace(vote(req), **change), now_ms=7)
    assert gate.store.head("r") == before
    assert check(gate).approvals == 0


@pytest.mark.parametrize("allow_repeats", [False, True])
def test_distinct_reviewers_and_replay(gate, allow_repeats):
    policy = ApprovalPolicy(required_approvals=2, distinct_approvers=not allow_repeats)
    req = request(gate, policy=policy)
    first = vote(req)
    gate.record_decision(first, now_ms=6)
    with pytest.raises(ValueError):
        gate.record_decision(first, now_ms=6)
    second = vote(req, decision_id="new")
    if allow_repeats:
        assert gate.record_decision(second, now_ms=6).status == "approved"
    else:
        with pytest.raises(ValueError):
            gate.record_decision(second, now_ms=6)
        assert gate.get_request("review").status == "pending"


@pytest.mark.parametrize("fail_closed", [True, False])
def test_late_decisions_cannot_authorize(gate, fail_closed):
    req = request(gate, policy=ApprovalPolicy(ttl_ms=1, fail_closed_on_expiry=fail_closed))
    if fail_closed:
        assert gate.record_decision(vote(req), now_ms=6).status == "expired"
        assert gate.get_request("review").status == "expired"
    else:
        with pytest.raises(ValueError):
            gate.record_decision(vote(req), now_ms=6)
    assert not check(gate).valid and check(gate).approvals == 0


@pytest.mark.parametrize("require_reason", [True, False])
def test_rejection_veto(gate, require_reason):
    req = request(
        gate, policy=ApprovalPolicy(required_approvals=2, require_reason_on_reject=require_reason)
    )
    gate.record_decision(vote(req), now_ms=6)
    reject = vote(req, "b", verdict="reject")
    if require_reason:
        with pytest.raises(ValueError):
            gate.record_decision(reject, now_ms=7)
        reject = vote(req, "b", verdict="reject", reason="budget exceeded")
    assert gate.record_decision(reject, now_ms=7).status == "rejected"
    assert not check(gate).valid
    with pytest.raises(ValueError):
        gate.record_decision(vote(req, "b"), now_ms=7)


def test_role_allowlist_and_forged_contract(gate):
    req = request(gate, policy=ApprovalPolicy(allowed_roles=("security",)))
    with pytest.raises(ValueError, match="role"):
        gate.record_decision(vote(req), now_ms=6)
    for modified in (
        replace(req, payload_sha256="0" * 64),
        replace(req, step_id="elsewhere"),
        replace(req, policy=ApprovalPolicy()),
        replace(req, created_at_ms=0),
    ):
        with pytest.raises(ValueError, match="authentication"):
            gate.record_decision(vote(modified, "b"), now_ms=6)


def test_unknown_and_corrupt_checkpoint_fail_closed(gate):
    assert not check(gate).valid
    req = request(gate)
    gate.record_decision(vote(req), now_ms=6)
    gate.store._db.execute("DELETE FROM entries WHERE seq=2")
    assert not check(gate).valid
    assert not check(gate, digest="bad").valid


@pytest.mark.parametrize(
    "invalid",
    [
        {"ttl_ms": 0},
        {"ttl_ms": False},
        {"required_approvals": True},
        {"required_approvals": -1},
        {"allowed_roles": []},
        {"allowed_roles": ("",)},
        {"allowed_roles": ()},
        {"distinct_approvers": 1},
        {"fail_closed_on_expiry": "yes"},
        {"require_reason_on_reject": 0},
    ],
)
def test_invalid_policy(invalid):
    with pytest.raises(ValueError):
        ApprovalPolicy(**invalid)


@pytest.mark.parametrize(
    "keys",
    [
        {"a": ("operator", b"x")},
        {"a": ("operator", b"a" * 32), "b": ("security", b"a" * 32)},
        {"": ("operator", b"a" * 32)},
        {"a": ("", b"a" * 32)},
    ],
)
def test_invalid_credentials(keys):
    with ExecutionJournal() as store, pytest.raises(ValueError):
        ApprovalGate(store, "r", approvers=keys)


@pytest.mark.parametrize("same_person", [True, False])
def test_competing_writers(tmp_path, same_person):
    path = tmp_path / "race.sqlite"
    with SqliteJournalStore(path) as store:
        req = request(ApprovalGate(store, "r", approvers=KEYS))
    barrier = Barrier(2)

    def write(who):
        with SqliteJournalStore(path) as store:
            gate = ApprovalGate(store, "r", approvers=KEYS)
            barrier.wait(timeout=10)
            try:
                return gate.record_decision(vote(req, who), now_ms=7).status
            except ValueError:
                return "denied"

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = list(pool.map(write, ("a", "a" if same_person else "b")))
    assert set(outcomes) == {"pending", "denied" if same_person else "approved"}
    with SqliteJournalStore(path) as store:
        result = check(ApprovalGate(store, "r", approvers=KEYS))
        assert result.valid == (not same_person)
        assert result.approvals == (1 if same_person else 2)


def test_process_death_after_first_vote(tmp_path):
    program = """
import os, sys
from durable_agent_checkpoint import *
s = SqliteJournalStore(sys.argv[1])
g = ApprovalGate(s, 'r', approvers={'a': ('operator', b'A'*32)})
r = g.request_approval('review', step_id='write', action_summary='write value',
    now_ms=5, payload_sha256=sys.argv[2], policy=ApprovalPolicy(required_approvals=2, ttl_ms=10))
v = ApprovalDecision.sign(r, decision_id='a', approver_id='a', role='operator', verdict='approve',
    decided_at_ms=6, key=b'A'*32)
g.record_decision(v, now_ms=6)
os._exit(73)
"""
    path = tmp_path / "journal.sqlite"
    src = str(Path(__file__).resolve().parents[1] / "src")
    worker = subprocess.run(
        [sys.executable, "-c", program, str(path), HASH],
        env={**os.environ, "PYTHONPATH": src},
        timeout=30,
        check=False,
    )
    assert worker.returncode == 73
    with JournalStore(path) as store:
        gate = ApprovalGate(store, "r", approvers=KEYS)
        assert check(gate).approvals == 1
        req = request(gate)
        with pytest.raises(ValueError):
            gate.record_decision(vote(req), now_ms=7)
        assert gate.record_decision(vote(req, "b"), now_ms=7).status == "approved"
        assert check(gate).valid


def test_cli_replays_approvals_without_writing_journal(tmp_path):
    path = tmp_path / "journal.sqlite"
    keys = tmp_path / "reviewers.json"
    keys.write_text(
        json.dumps({who: {"role": role, "key_hex": key.hex()} for who, (role, key) in KEYS.items()})
    )
    with JournalStore(path) as store:
        gate = ApprovalGate(store, "r", approvers=KEYS)
        req = request(gate)
        for who in KEYS:
            gate.record_decision(vote(req, who), now_ms=6)
        head = store.head("r")
    args = [
        "verify-approval",
        "--store",
        str(path),
        "--run-id",
        "r",
        "--request-id",
        "review",
        "--now-ms",
        "6",
        "--keys",
        str(keys),
    ]
    out = tmp_path / "verification.json"
    assert main([*args, "--out", str(out)]) == 0
    assert json.loads(out.read_bytes())["valid"]
    for extra in (["--now-ms", "15"], ["--expected-payload-sha256", "0" * 64]):
        stream = StringIO()
        assert main([*args, *extra], stdout=stream) == 1
        assert not json.loads(stream.getvalue())["valid"]
    assert main([*args, "--out", str(keys)]) == 2
    assert main([*args, "--out", str(path)]) == 2
    with JournalStore(path, readonly=True) as store:
        assert store.head("r") == head
