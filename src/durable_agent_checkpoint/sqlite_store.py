"""WAL-backed run storage using the original journal wire format and fencing protocol."""

import json
import sqlite3
import time
from pathlib import Path
from typing import Self

from ._core import CheckpointModel, IntegrityError, canonical_json, sha256_canonical
from .archive import ArchiveHead, _check_chain, _restore_runs
from .idempotency import ToolReceipt
from .journal import ChainVerificationReport, ExecutionJournal, JournalEntry, StateSnapshot
from .lease import LeaseClock, LeaseManager, StaleLeaseError, WorkerLease
from .subruns import _inspect_tree

_SCHEMA = """
CREATE TABLE IF NOT EXISTS snapshots (
    run_id TEXT NOT NULL REFERENCES heads(run_id), branch_id TEXT NOT NULL, at_seq INTEGER NOT NULL,
    state_json TEXT NOT NULL, state_sha256 TEXT NOT NULL, PRIMARY KEY (run_id, at_seq)
);
CREATE TABLE IF NOT EXISTS receipts (
    idempotency_key TEXT PRIMARY KEY, run_id TEXT NOT NULL REFERENCES heads(run_id),
    output_json TEXT NOT NULL, digest TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS receipts_by_run ON receipts(run_id);
"""


class SqliteAuditReport(CheckpointModel):
    valid: bool
    runs: dict[str, ChainVerificationReport]
    snapshots: int
    receipts: int
    errors: tuple[str, ...]


def _table(journal: ExecutionJournal, name: str) -> bool:
    return (
        journal._db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).fetchone()
        is not None
    )


def _snapshot(entry: JournalEntry) -> StateSnapshot:
    payload = entry.output
    try:
        snap = StateSnapshot.model_validate({k: payload[k] for k in StateSnapshot.model_fields})
        state = json.loads(snap.state_json)
        if (snap.run_id, snap.branch_id, snap.at_seq) != (entry.run_id, entry.branch_id, entry.seq):
            raise IntegrityError("snapshot coordinates disagree with entry")
        if canonical_json(state) != snap.state_json or sha256_canonical(state) != snap.state_sha256:
            raise IntegrityError("snapshot state digest mismatch")
    except (KeyError, TypeError, ValueError) as exc:
        raise IntegrityError("invalid snapshot payload") from exc
    return snap


def _check_snapshot(source: ExecutionJournal, row: sqlite3.Row) -> None:
    try:
        snapshot = StateSnapshot.model_validate(dict(row))
        entry = source.get(snapshot.run_id, snapshot.at_seq)
    except (KeyError, TypeError, ValueError) as exc:
        raise IntegrityError("invalid snapshot row or journal reference") from exc
    if entry.step_key != "@snapshot" or _snapshot(entry) != snapshot:
        raise IntegrityError("snapshot row disagrees with journal")


def _receipt(row: sqlite3.Row) -> ToolReceipt:
    try:
        output = json.loads(row["output_json"])
        if (
            canonical_json(output) != row["output_json"]
            or sha256_canonical([row["run_id"], row["idempotency_key"], output]) != row["digest"]
        ):
            raise IntegrityError("receipt digest mismatch")
    except (TypeError, ValueError) as exc:
        raise IntegrityError("invalid receipt payload") from exc
    return ToolReceipt(output)


def _enable_wal(db: sqlite3.Connection, timeout: float) -> None:
    # During competing first opens the lock upgrade can bypass SQLite's busy handler.
    deadline = time.monotonic() + timeout
    while True:
        try:
            db.execute("PRAGMA journal_mode=WAL")
            return
        except sqlite3.OperationalError as exc:
            remaining = deadline - time.monotonic()
            if exc.sqlite_errorcode != sqlite3.SQLITE_BUSY or remaining <= 0:
                raise
            time.sleep(min(0.01, remaining))


class SqliteJournalStore(ExecutionJournal):
    """One connection per worker. Bound runner views share their owner's transaction."""

    _timeout_seconds = 5
    append_entry = ExecutionJournal.append
    load_entries = ExecutionJournal.entries

    def __init__(
        self,
        path: str | Path,
        *,
        readonly: bool = False,
        lease: WorkerLease | None = None,
        clock: LeaseClock = time.monotonic,
    ):
        super().__init__(path, readonly=readonly, lease=lease, clock=clock)
        try:
            if not readonly:
                self._db.executescript(_SCHEMA)
        except BaseException:
            self.close()
            raise

    def _enable_wal(self) -> None:
        _enable_wal(self._db, self._timeout_seconds)

    def snapshot(self, run_id: str, branch_id: str = "main") -> StateSnapshot:
        with self._atomic_write():
            result = super().snapshot(run_id, branch_id)
            self._index_snapshot(result)
            return result

    save_snapshot = snapshot

    def _index_snapshot(self, snap: StateSnapshot) -> None:
        self._db.execute(
            "INSERT INTO snapshots VALUES (:run_id,:branch_id,:at_seq,:state_json,:state_sha256) "
            "ON CONFLICT(run_id,at_seq) DO NOTHING",
            snap.model_dump(),
        )
        row = self._db.execute(
            "SELECT * FROM snapshots WHERE run_id=? AND at_seq=?", (snap.run_id, snap.at_seq)
        ).fetchone()
        if dict(row) != snap.model_dump():
            raise IntegrityError("conflicting snapshot row")

    def load_latest_snapshot(self, run_id: str, branch_id: str = "main") -> StateSnapshot | None:
        with self.transaction(write=False):
            entry = self.latest(run_id, branch_id, "@snapshot")
            if entry is None:
                return None
            snap = _snapshot(entry)
            if _table(self, "snapshots"):
                row = self._db.execute(
                    "SELECT * FROM snapshots WHERE run_id=? AND at_seq=?", (run_id, entry.seq)
                ).fetchone()
                if row and dict(row) != snap.model_dump():
                    raise IntegrityError("snapshot row disagrees with journal")
            return snap

    def record_receipt(self, run_id: str, idempotency_key: str, receipt: ToolReceipt) -> None:
        if not idempotency_key:
            raise ValueError("empty idempotency key")
        encoded = canonical_json(receipt.output)
        digest = sha256_canonical([run_id, idempotency_key, receipt.output])
        with self._atomic_write():
            self.start(run_id)
            row = self._db.execute(
                "SELECT * FROM receipts WHERE idempotency_key=?", (idempotency_key,)
            ).fetchone()
            if row:
                _receipt(row)
                if row["digest"] != digest:
                    raise IntegrityError("conflicting receipt for idempotency key")
            else:
                self._db.execute(
                    "INSERT INTO receipts VALUES (?,?,?,?)",
                    (idempotency_key, run_id, encoded, digest),
                )

    def lookup_receipt(self, idempotency_key: str) -> ToolReceipt | None:
        if not _table(self, "receipts"):
            return None
        row = self._db.execute(
            "SELECT * FROM receipts WHERE idempotency_key=?", (idempotency_key,)
        ).fetchone()
        return None if row is None else _receipt(row)

    def audit_database(self) -> SqliteAuditReport:
        runs: dict[str, ChainVerificationReport] = {}
        errors: list[str] = []
        snapshots = receipts = 0
        with self.transaction(write=False):
            try:
                errors.extend(
                    str(r[0]) for r in self._db.execute("PRAGMA quick_check") if r[0] != "ok"
                )
                errors.extend(
                    f"foreign key violation in {r[0]}"
                    for r in self._db.execute("PRAGMA foreign_key_check")
                )
                for (run,) in self._db.execute("SELECT run_id FROM heads ORDER BY run_id"):
                    runs[run] = self.verify_chain(run)
                    if not runs[run].valid:
                        errors.append(f"{run}: {runs[run].reason}")
                if _table(self, "snapshots"):
                    for row in self._db.execute("SELECT * FROM snapshots ORDER BY run_id,at_seq"):
                        snapshots += 1
                        try:
                            _check_snapshot(self, row)
                        except IntegrityError as exc:
                            errors.append(f"snapshot {row['run_id']} at {row['at_seq']}: {exc}")
                if _table(self, "receipts"):
                    for row in self._db.execute("SELECT * FROM receipts ORDER BY idempotency_key"):
                        receipts += 1
                        try:
                            _receipt(row)
                        except IntegrityError as exc:
                            errors.append(f"receipt {row['idempotency_key']}: {exc}")
            except (sqlite3.Error, IntegrityError, ValueError, TypeError, KeyError) as exc:
                errors.append(str(exc))
        return SqliteAuditReport(
            valid=not errors,
            runs=runs,
            snapshots=snapshots,
            receipts=receipts,
            errors=tuple(errors),
        )

    def export_to_file_journal(self, run_id: str, target_dir: str | Path) -> Path:
        directory = Path(target_dir)
        path = directory / "journal.sqlite"
        self.check_output_path(path)
        with self.transaction(write=False):
            try:
                self.head(run_id)
            except KeyError:
                if not self._db.execute(
                    "SELECT 1 FROM worker_leases WHERE run_id=?", (run_id,)
                ).fetchone():
                    raise IntegrityError("unknown run") from None
                runs = [run_id]
            else:
                tree = _inspect_tree(self, run_id, require_compensation=False)
                if not tree.valid:
                    raise IntegrityError(", ".join(tree.errors))
                runs = sorted(tree.runs)
            directory.mkdir(parents=True, exist_ok=True)
            with SqliteJournalStore(path, clock=self.clock) as target:
                target._copy_runs(self, runs)
        return path

    def import_from_file_journal(self, source_journal: ExecutionJournal | str | Path) -> None:
        if not isinstance(source_journal, ExecutionJournal):
            path = Path(source_journal)
            with ExecutionJournal(
                path / "journal.sqlite" if path.is_dir() else path, readonly=True
            ) as source:
                self.import_from_file_journal(source)
            return
        with source_journal.transaction(write=False):
            query = "SELECT run_id FROM heads"
            if _table(source_journal, "worker_leases"):
                query += " UNION SELECT run_id FROM worker_leases"
            runs = [r[0] for r in source_journal._db.execute(query + " ORDER BY run_id")]
            self._copy_runs(source_journal, runs)

    def _copy_runs(self, source: ExecutionJournal, runs: list[str]) -> None:
        database = source._db.execute("PRAGMA database_list").fetchone()[2]
        if database:
            self.check_output_path(Path(database))
        elif source._db is self._db:
            raise ValueError("source and destination share a connection")
        with self._atomic_write():
            for run in runs:
                lease = (
                    source._db.execute(
                        "SELECT * FROM worker_leases WHERE run_id=?", (run,)
                    ).fetchone()
                    if _table(source, "worker_leases")
                    else None
                )
                existing = self._db.execute(
                    "SELECT * FROM worker_leases WHERE run_id=?", (run,)
                ).fetchone()
                self._check_worker(run)
                if source._db.execute("SELECT 1 FROM heads WHERE run_id=?", (run,)).fetchone():
                    self._copy_history(source, run)
                if lease and not existing:
                    self._db.execute("INSERT INTO worker_leases VALUES (?,?,?,?,?)", tuple(lease))
                elif lease and existing and tuple(lease) != tuple(existing):
                    raise IntegrityError("conflicting lease history")

    def _copy_history(self, source: ExecutionJournal, run: str) -> None:
        _check_chain(source, run)
        seq, digest = source.head(run)
        _restore_runs(self, source, {run: ArchiveHead(seq=seq, head_sha256=digest)})
        if _table(source, "snapshots"):
            for row in source._db.execute("SELECT * FROM snapshots WHERE run_id=?", (run,)):
                _check_snapshot(source, row)
        for entry in source.entries(run):
            if entry.step_key == "@snapshot":
                self._index_snapshot(_snapshot(entry))
        if _table(source, "receipts"):
            for row in source._db.execute("SELECT * FROM receipts WHERE run_id=?", (run,)):
                self.record_receipt(run, row["idempotency_key"], _receipt(row))


class SqliteLeaseStore:
    """Acquire and validate leases in the same database as the guarded writes."""

    def __init__(self, path: str | Path, *, clock: LeaseClock = time.monotonic):
        self._journal = SqliteJournalStore(path, clock=clock)
        self._manager = LeaseManager(self._journal)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        self._journal.close()

    def acquire(self, run_id: str, owner_id: str, ttl_seconds: float) -> WorkerLease:
        return self._manager.acquire(run_id, owner_id, ttl_seconds)

    def renew(self, lease: WorkerLease, ttl_seconds: float) -> WorkerLease:
        return self._manager.renew(lease, ttl_seconds)

    def release(self, lease: WorkerLease) -> None:
        self._manager.release(lease)

    def validate_fencing_token(self, run_id: str, token: int) -> bool:
        with self._journal.transaction(write=False):
            row = self._journal._db.execute(
                "SELECT fencing_token FROM worker_leases WHERE run_id=? AND released=0 AND expires_at>?",
                (run_id, self._journal.clock()),
            ).fetchone()
            if not row or type(token) is not int or row[0] != token:
                raise StaleLeaseError(f"stale or expired lease for {run_id!r}")
            return True

    def list_leases(self) -> list[dict[str, object]]:
        return self._manager.inspect()

    def expire_stale(self) -> int:
        with self._journal.transaction():
            return self._journal._db.execute(
                "UPDATE worker_leases SET released=1 WHERE released=0 AND expires_at<=?",
                (self._journal.clock(),),
            ).rowcount
