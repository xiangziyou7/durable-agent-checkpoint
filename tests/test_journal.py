import sqlite3
from contextlib import closing

import pytest

from durable_agent_checkpoint import (
    DurableAgentRunner,
    ExecutionJournal,
    IntegrityError,
    StepStatus,
    canonical_json,
    sha256_canonical,
)


@pytest.fixture
def journal_path(tmp_path):
    path = tmp_path / "chain.sqlite"
    with ExecutionJournal(path) as j:
        for i in range(5):
            j.append("r", "main", str(i), output_json=canonical_json(i))
        j.append("other", "main", "unrelated")
    return path


@pytest.mark.parametrize("seq", [1, 3, 5])
@pytest.mark.parametrize(
    ("field", "replacement"),
    [
        ("seq", 8),
        ("branch_id", "other"),
        ("parent_seq", 90),
        ("step_key", "modified"),
        ("kind", "external_mutation"),
        ("status", "pending"),
        ("output_json", "null"),
        ("output_json", "bad-json"),
        ("output_json", "NaN"),
        ("output_sha256", None),
        ("entry_sha256", "bad"),
        ("prev_entry_sha256", "wrong"),
        ("input_sha256", "bad"),
        ("idempotency_key", "other-key"),
        ("error_code", "change"),
    ],
)
def test_corruption_at_head_middle_or_tail(journal_path, field, replacement, seq):
    with closing(sqlite3.connect(journal_path)) as db, db:
        db.execute(f"UPDATE entries SET {field}=? WHERE run_id='r' AND seq=?", (replacement, seq))
    with ExecutionJournal(journal_path, readonly=True) as j:
        assert not j.verify_chain("r").valid
        assert j.verify_chain("other").valid


@pytest.mark.parametrize("first_deleted", [1, 2, 3, 4, 5])
def test_every_suffix_truncation_detected(journal_path, first_deleted):
    with closing(sqlite3.connect(journal_path)) as db, db:
        db.execute("DELETE FROM entries WHERE run_id='r' AND seq>=?", (first_deleted,))
    with ExecutionJournal(journal_path) as j:
        report = j.verify_chain("r")
        assert not report.valid and report.checked == first_deleted - 1
        with pytest.raises(IntegrityError):
            j.append("r", "main", "new")


def test_snapshot_and_time_travel_across_branch_transitions():
    with ExecutionJournal() as j:
        root = DurableAgentRunner(j, "r")
        states = [{}]
        root.run_step("base", lambda: None, {})
        states.extend([{}, {}, {}, {"base": None}])
        snap = j.snapshot("r")
        assert snap.state_json == '{"base":null}'
        assert snap.state_sha256 == sha256_canonical({"base": None})
        assert snap.at_seq == 5
        assert root.state(snap.at_seq) == {"base": None}
        child = root.fork_branch("trial", at_seq=4)
        child.run_step("new", lambda: 3, {})
        before = j.head("r")[0]
        child.commit_branch()
        for seq, state in enumerate(states):
            assert root.state(seq) == state
        assert root.state(before) == {"base": None}
        assert root.state(before + 1) == {"base": None, "new": 3}
        assert child.state() == root.state()
        with pytest.raises(KeyError):
            child.state(4)


def test_snapshot_corruption_fails_closed(journal_path):
    with ExecutionJournal(journal_path) as j:
        j.snapshot("r")
    with closing(sqlite3.connect(journal_path)) as db, db:
        db.execute("UPDATE entries SET output_json='{}' WHERE step_key='@snapshot'")
    with ExecutionJournal(journal_path) as j, pytest.raises(IntegrityError):
        j.reconstruct_state("r")


def test_snapshot_is_a_forkable_checkpoint_with_interleaved_branches():
    with ExecutionJournal() as j:
        root = DurableAgentRunner(j, "r")
        sibling = root.fork_branch("sibling")
        sibling.run_step("private", lambda: 3, {})
        snapshot = j.snapshot("r", "main")
        other = root.fork_branch("other", at_seq=snapshot.at_seq)
        assert other.state() == {}
        assert j.get("r", snapshot.at_seq).step_key == "@snapshot"


def test_damaged_cached_result_cannot_be_replayed(tmp_path):
    path = tmp_path / "cache.sqlite"

    def read():
        return 22

    with ExecutionJournal(path) as j:
        DurableAgentRunner(j, "r").run_step("s", read, {})
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("UPDATE entries SET output_json='false' WHERE status='committed'")
    with ExecutionJournal(path) as j, pytest.raises(IntegrityError):
        DurableAgentRunner(j, "r").run_step("s", read, {})


def test_transaction_abort_rolls_back_head_and_entries(journal_path):
    with ExecutionJournal(journal_path) as j:
        before = j.head("r")
        with pytest.raises(LookupError), j.transaction():
            j.append("r", "main", "x", status=StepStatus.PENDING)
            raise LookupError()
        assert j.head("r") == before
        assert j.verify_chain("r").valid


def test_context_manager_releases_database_for_rename(journal_path):
    with ExecutionJournal(journal_path) as j:
        assert j.verify_chain("r").valid
    with pytest.raises(sqlite3.ProgrammingError):
        j.head("r")
    moved = journal_path.rename(journal_path.with_suffix(".moved"))
    with ExecutionJournal(moved, readonly=True) as reopened:
        assert reopened.verify_chain("r").valid
