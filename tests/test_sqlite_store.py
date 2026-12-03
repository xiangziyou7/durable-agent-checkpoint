import json
import multiprocessing
import os
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier

import pytest

from durable_agent_checkpoint import (
    DurableAgentRunner,
    ExecutionJournal,
    FakeClock,
    IntegrityError,
    LeaseHeldError,
    SideEffectKind,
    SqliteJournalStore,
    SqliteLeaseStore,
    StaleLeaseError,
    StepStatus,
    ToolReceipt,
    compact_run,
    spawn_subrun,
    verify_subrun_tree,
)


@pytest.mark.parametrize("payload", [None, "null", "false", "0", ' { "b": [2], "a": 1 } '])
@pytest.mark.parametrize("status", list(StepStatus))
@pytest.mark.parametrize("kind", list(SideEffectKind))
def test_entry_wire_contract(tmp_path, kind, status, payload):
    path = tmp_path / "events.sqlite"
    with ExecutionJournal() as legacy, SqliteJournalStore(path) as store:
        fields = {"kind": kind, "status": status, "output_json": payload}
        first = legacy.append("r", "main", "one")
        assert first == store.append_entry("r", "main", "one")
        expected = legacy.append("r", "main", "two", **fields)
        assert store.append_entry("r", "main", "two", **fields) == expected
    with SqliteJournalStore(path, readonly=True) as reader:
        assert reader.verify_chain("r").head_sha256 == expected.entry_sha256
        assert reader.load_entries("r") == [first, expected]
        assert reader.audit_database().valid
    path.rename(tmp_path / "closed.sqlite")


@pytest.mark.parametrize("seq", [1, 2, 3])
@pytest.mark.parametrize(
    "change",
    [
        "DELETE FROM entries",
        "UPDATE entries SET output_json='null'",
        "UPDATE entries SET output_json='{'",
        "UPDATE entries SET output_sha256='x'",
        "UPDATE entries SET entry_sha256='x'",
        "UPDATE entries SET prev_entry_sha256='x'",
        "UPDATE entries SET parent_seq=55",
        "UPDATE entries SET status='invalid'",
        "UPDATE entries SET idempotency_key='replaced'",
        "UPDATE entries SET branch_id='other'",
    ],
)
def test_external_tamper_fails_verification_and_import(tmp_path, seq, change):
    path = tmp_path / "journal.sqlite"
    with SqliteJournalStore(path) as store:
        for i in range(3):
            store.append_entry("r", "main", str(i), output_json=str(i))
    with closing(sqlite3.connect(path)) as writer, writer:
        writer.execute(change + " WHERE seq=?", (seq,))
    with SqliteJournalStore(path, readonly=True) as store, SqliteJournalStore(":memory:") as target:
        chain = store.verify_chain("r")
        assert not chain.valid and chain.reason and chain.at_seq == seq
        assert not store.audit_database().valid
        with pytest.raises(IntegrityError):
            target.import_from_file_journal(store)
        assert target.audit_database().runs == {}


def test_connection_pragmas_and_cross_connection_rollback(tmp_path):
    path = tmp_path / "wal.sqlite"
    with SqliteJournalStore(path) as writer, SqliteJournalStore(path) as reader:
        for pragma, value in (
            ("journal_mode", "wal"),
            ("synchronous", 2),
            ("foreign_keys", 1),
            ("busy_timeout", 5000),
        ):
            assert writer._db.execute("PRAGMA " + pragma).fetchone()[0] == value
        with pytest.raises(RuntimeError), writer.transaction():
            writer.append_entry("r", "main", "payload")
            writer.save_snapshot("r")
            writer.record_receipt("r", "key", ToolReceipt(None))
            assert reader.load_entries("r") == []
            raise RuntimeError()
        assert writer.audit_database().runs == {} and reader.lookup_receipt("key") is None


@pytest.mark.parametrize("output", [None, False, 0, "", [], {}, [True, None], {"nested": [3]}])
def test_receipt_conflicts_and_roundtrip(tmp_path, output):
    with SqliteJournalStore(":memory:") as source, SqliteJournalStore(":memory:") as target:
        for _ in range(2):
            source.record_receipt("r", "key", ToolReceipt(output))
        with pytest.raises(IntegrityError):
            source.record_receipt("other", "key", ToolReceipt(output))
        with pytest.raises(IntegrityError):
            source.record_receipt("r", "key", ToolReceipt("different"))
        assert source.lookup_receipt("key") == ToolReceipt(output)
        assert source.lookup_receipt("absent") is None and source.audit_database().receipts == 1
        exported = source.export_to_file_journal("r", tmp_path)
        target.import_from_file_journal(exported)
        target.import_from_file_journal(tmp_path)
        assert target.lookup_receipt("key") == ToolReceipt(output)
        assert target.audit_database() == source.audit_database()


def test_old_compacted_tree_migrates_with_snapshots_and_branches(tmp_path):
    with ExecutionJournal() as old, SqliteJournalStore(":memory:") as store:
        runner = DurableAgentRunner(old, "root")
        runner.run_step("a", int, {})
        snap = old.snapshot("root")
        fork = runner.fork_branch("option")
        fork.run_step("b", str, {})
        fork_snap = old.snapshot("root", "option")
        fork.commit_branch()
        spawn_subrun(
            runner, "child", lambda child: child.run_step("work", int, {}), child_run_id="child"
        )
        compact_run(old, "root", snap.at_seq + 1)
        old.start("unrelated")
        store.import_from_file_journal(old)
        assert store.load_latest_snapshot("root") == snap
        assert store.load_latest_snapshot("root", "option") == fork_snap
        path = store.export_to_file_journal("root", tmp_path)
        with ExecutionJournal(path, readonly=True) as copy:
            assert verify_subrun_tree(copy, "root").valid
            for run in ("root", "child"):
                assert copy.entries(run) == old.entries(run)
                assert copy.reconstruct_state(run) == old.reconstruct_state(run)
            with pytest.raises(KeyError):
                copy.head("unrelated")


@pytest.mark.parametrize(
    "table,column",
    [
        ("receipts", "output_json"),
        ("receipts", "digest"),
        ("snapshots", "state_json"),
        ("snapshots", "state_sha256"),
    ],
)
def test_sidecar_tamper_rejects_whole_migration(tmp_path, table, column):
    with (
        SqliteJournalStore(tmp_path / "source.sqlite") as source,
        SqliteJournalStore(":memory:") as dest,
    ):
        source.start("first")
        source.append_entry("second", "main", "x", output_json="1")
        source.save_snapshot("second")
        source.record_receipt("second", "key", ToolReceipt(3))
        source._db.execute(f"UPDATE {table} SET {column}='9'")
        assert not source.audit_database().valid
        with dest.transaction():
            dest.start("existing")
            with pytest.raises(IntegrityError):
                dest.import_from_file_journal(source)
            assert list(dest.audit_database().runs) == ["existing"]


def test_workers_race_for_same_run(tmp_path):
    path = tmp_path / "leases.sqlite"
    clock = FakeClock()
    barrier = Barrier(4)

    def claim(i):
        barrier.wait(timeout=10)
        with SqliteLeaseStore(path, clock=clock) as leases:
            barrier.wait(timeout=10)
            try:
                return leases.acquire("r", str(i), 2)
            except LeaseHeldError:
                return None

    with ThreadPoolExecutor(4) as pool:
        winners = [lease for lease in pool.map(claim, range(4)) if lease is not None]
    assert len(winners) == 1
    first = winners[0]
    with SqliteLeaseStore(path, clock=clock) as leases:
        assert leases.validate_fencing_token("r", first.fencing_token)
        first = leases.renew(first, 3)
        clock.advance(2)
        assert leases.expire_stale() == 0
        clock.advance(1)
        assert leases.expire_stale() == 1 and leases.expire_stale() == 0
        second = leases.acquire("r", "successor", 1)
        assert second.fencing_token == first.fencing_token + 1
        with pytest.raises(StaleLeaseError):
            leases.validate_fencing_token("r", first.fencing_token)
        assert leases.list_leases()[0]["worker_id"] == "successor"
    path.rename(tmp_path / "closed.sqlite")


@pytest.mark.parametrize("loss", ["release", "expiry", "reacquire"])
@pytest.mark.parametrize(
    "operation", ["append", "snapshot", "receipt", "validate", "renew", "release"]
)
def test_zombie_cannot_mutate_after_loss(tmp_path, loss, operation):
    path = tmp_path / "leases.sqlite"
    clock = FakeClock()
    with SqliteLeaseStore(path, clock=clock) as leases:
        lease = leases.acquire("r", owner_id="first", ttl_seconds=2)
        with SqliteJournalStore(path, clock=clock, lease=lease) as journal:
            journal.append_entry("r", "main", "initial", output_json="1")
            before = journal.audit_database()
            if loss == "release":
                leases.release(lease)
            elif loss == "expiry":
                clock.advance(2)
            else:
                leases.acquire("r", "first", 2)
            operations = {
                "append": lambda: journal.append_entry("r", "main", "stale"),
                "snapshot": lambda: journal.save_snapshot("r"),
                "receipt": lambda: journal.record_receipt("r", "key", ToolReceipt("stale")),
                "validate": lambda: leases.validate_fencing_token("r", lease.fencing_token),
                "renew": lambda: leases.renew(lease, 2),
                "release": lambda: leases.release(lease),
            }
            with pytest.raises(StaleLeaseError):
                operations[operation]()
            assert journal.audit_database() == before


def test_snapshot_state_and_atomic_history_conflict():
    with SqliteJournalStore(":memory:") as old, SqliteJournalStore(":memory:") as new:
        old.start("first")
        old.append_entry("last", "main", "balance", output_json="12")
        assert old.load_latest_snapshot("last") is None
        snap = old.save_snapshot("last")
        assert json.loads(snap.state_json) == {"balance": 12}
        new.append_entry("last", "main", "different")
        with pytest.raises(IntegrityError):
            new.import_from_file_journal(old)
        assert list(new.audit_database().runs) == ["last"]


def _interrupted_writer(path, committed):
    with SqliteJournalStore(path) as store:
        with store.transaction():
            store.append_entry("r", "main", "delta", output_json="3")
            store.save_snapshot("r")
            store.record_receipt("r", "delta", ToolReceipt(3))
            if not committed:
                os._exit(73)
        os._exit(74)


@pytest.mark.parametrize("committed", [False, True])
def test_process_death_is_atomic_across_all_tables(tmp_path, committed):
    path = tmp_path / "killed.sqlite"
    with SqliteJournalStore(path) as reader:
        reader.start("r")
        process = multiprocessing.get_context("spawn").Process(
            target=_interrupted_writer, args=(path, committed)
        )
        process.start()
        try:
            process.join(timeout=15)
            assert process.exitcode == (74 if committed else 73)
        finally:
            if process.is_alive():
                process.terminate()
                process.join()
            process.close()
        report = reader.audit_database()
        assert report.valid and report.runs["r"].checked == (2 if committed else 0)
        assert report.snapshots == report.receipts == int(committed)
        assert reader.lookup_receipt("delta") == (ToolReceipt(3) if committed else None)


def test_legacy_readonly_receipt_lookup(tmp_path):
    path = tmp_path / "old.sqlite"
    with ExecutionJournal(path) as legacy:
        legacy.start("r")
    with SqliteJournalStore(path, readonly=True) as store:
        assert store.lookup_receipt("missing") is None


def test_invalid_receipt_json_rejects_import_and_lookup():
    with SqliteJournalStore(":memory:") as source, SqliteJournalStore(":memory:") as dest:
        source.record_receipt("r", "key", ToolReceipt(1))
        source._db.execute("UPDATE receipts SET output_json='{'")
        with pytest.raises(IntegrityError):
            source.lookup_receipt("key")
        with pytest.raises(IntegrityError):
            dest.import_from_file_journal(source)
        assert not dest.audit_database().runs


def test_migration_preserves_lease_before_first_event(tmp_path):
    path = tmp_path / "source.sqlite"
    clock = FakeClock()
    with SqliteLeaseStore(path, clock=clock) as leases:
        first = leases.acquire("pending", "first", 5)
        leases.release(first)
    with SqliteJournalStore(path, clock=clock) as source:
        exported = source.export_to_file_journal("pending", tmp_path / "export")
    target = tmp_path / "target.sqlite"
    with SqliteJournalStore(target, clock=clock) as store:
        store.import_from_file_journal(exported)
        assert store.audit_database().runs == {}
    with SqliteLeaseStore(target, clock=clock) as leases:
        assert leases.acquire("pending", "second", 5).fencing_token == first.fencing_token + 1
