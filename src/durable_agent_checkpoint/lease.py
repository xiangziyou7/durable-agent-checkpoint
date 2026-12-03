"""Run-scoped SQLite leases. Expiry values use the caller's monotonic clock domain."""

import math
import time
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Protocol, Self

from pydantic import Field, FiniteFloat

from ._core import CheckpointError, CheckpointModel

if TYPE_CHECKING:
    from .journal import ExecutionJournal


class LeaseClock(Protocol):
    def __call__(self) -> float: ...


class FakeClock:
    def __init__(self, now: float = 0.0):
        if not math.isfinite(now):
            raise ValueError("clock must be finite")
        self._now = now

    def __call__(self) -> float:
        return self._now

    def advance(self, seconds: float) -> None:
        if seconds < 0 or not math.isfinite(self._now + seconds):
            raise ValueError("clock advance must be finite and nonnegative")
        self._now += seconds


class WorkerLease(CheckpointModel):
    run_id: str = Field(min_length=1)
    worker_id: str = Field(min_length=1)
    fencing_token: int = Field(strict=True, ge=1, le=2**63 - 1)
    expires_at: FiniteFloat


class LeaseHeldError(CheckpointError):
    """A different worker still owns the run."""


class StaleLeaseError(CheckpointError):
    """The supplied credential cannot authorize this write."""


LEASE_SCHEMA = """
CREATE TABLE IF NOT EXISTS worker_leases (
    run_id TEXT PRIMARY KEY, worker_id TEXT NOT NULL, fencing_token INTEGER NOT NULL,
    expires_at REAL NOT NULL, released INTEGER NOT NULL DEFAULT 0
);
"""


def _deadline(now: float, ttl: float) -> float:
    end = now + ttl
    if not math.isfinite(now) or not math.isfinite(end) or end <= now:
        raise ValueError("lease TTL must give a finite future deadline")
    return end


class LeaseManager:
    """Borrow a journal connection or own one when constructed with a database path."""

    def __init__(
        self, journal: "ExecutionJournal | str | Path", *, clock: LeaseClock | None = None
    ):
        from .journal import ExecutionJournal

        self._owned = not isinstance(journal, ExecutionJournal)
        self.journal = (
            journal
            if isinstance(journal, ExecutionJournal)
            else ExecutionJournal(journal, clock=time.monotonic if clock is None else clock)
        )
        if clock is not None:
            self.journal.clock = clock

    @property
    def clock(self) -> LeaseClock:
        return self.journal.clock

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, typ: type[BaseException] | None, value: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.close()

    def close(self) -> None:
        if self._owned:
            self.journal.close()

    def acquire(self, run_id: str, worker_id: str, ttl_seconds: float) -> WorkerLease:
        j = self.journal
        j.require_dispatch_boundary()
        with j.transaction():
            now = self.clock()
            expires = _deadline(now, ttl_seconds)
            row = j._db.execute("SELECT * FROM worker_leases WHERE run_id=?", (run_id,)).fetchone()
            if (
                row
                and not row["released"]
                and now < row["expires_at"]
                and worker_id != row["worker_id"]
            ):
                raise LeaseHeldError(f"run {run_id!r} already leased")
            lease = WorkerLease(
                run_id=run_id,
                worker_id=worker_id,
                fencing_token=row["fencing_token"] + 1 if row else 1,
                expires_at=expires,
            )
            j._db.execute(
                "INSERT OR REPLACE INTO worker_leases VALUES (?,?,?,?,0)",
                (run_id, worker_id, lease.fencing_token, expires),
            )
            return lease

    def renew(self, lease: WorkerLease, ttl_seconds: float) -> WorkerLease:
        j = self.journal
        j.require_dispatch_boundary()
        with j.transaction():
            now = self.clock()
            j._validate_lease(lease, now)
            expires = _deadline(now, ttl_seconds)
            j._db.execute(
                "UPDATE worker_leases SET expires_at=? WHERE run_id=?", (expires, lease.run_id)
            )
            return lease.model_copy(update={"expires_at": expires})

    def release(self, lease: WorkerLease) -> None:
        j = self.journal
        j.require_dispatch_boundary()
        with j.transaction():
            j._validate_lease(lease, self.clock())
            j._db.execute("UPDATE worker_leases SET released=1 WHERE run_id=?", (lease.run_id,))

    def inspect(self, run_id: str | None = None) -> list[dict[str, object]]:
        db = self.journal._db
        if not db.execute("SELECT 1 FROM sqlite_master WHERE name='worker_leases'").fetchone():
            return []
        query = "SELECT * FROM worker_leases"
        if run_id is not None:
            query += " WHERE run_id=?"
        now = self.clock()
        result = []
        for row in db.execute(query + " ORDER BY run_id", () if run_id is None else (run_id,)):
            fields = dict(row)
            released = fields.pop("released")
            fields["status"] = (
                "released" if released else "active" if now < fields["expires_at"] else "expired"
            )
            result.append(fields)
        return result
