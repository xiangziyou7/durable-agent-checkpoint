"""SQLite journal with per-run sequence numbers and independently stored high-water marks."""

import json
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from types import TracebackType
from typing import Any, Self

from ._core import (
    CheckpointModel,
    IntegrityError,
    SideEffectKind,
    StepStatus,
    canonical_json,
    sha256_canonical,
)

GENESIS = "0" * 64


class JournalEntry(CheckpointModel):
    seq: int
    run_id: str
    branch_id: str
    parent_seq: int
    step_key: str
    idempotency_key: str
    kind: SideEffectKind
    status: StepStatus
    input_sha256: str
    output_json: str | None
    output_sha256: str | None
    error_code: str | None
    prev_entry_sha256: str
    entry_sha256: str

    @property
    def output(self) -> Any:
        return json.loads(self.output_json) if self.output_json is not None else None

    def check_integrity(self) -> None:
        if self.output_json is None:
            if self.output_sha256 is not None:
                raise IntegrityError("unexpected output digest")
        elif (
            canonical_json(self.output) != self.output_json
            or sha256_canonical(self.output) != self.output_sha256
        ):
            raise IntegrityError("output digest mismatch")
        if sha256_canonical(self.model_dump(exclude={"entry_sha256"})) != self.entry_sha256:
            raise IntegrityError("entry digest mismatch")


class ChainVerificationReport(CheckpointModel):
    valid: bool
    checked: int
    head_sha256: str
    reason: str | None = None
    at_seq: int | None = None


class StateSnapshot(CheckpointModel):
    run_id: str
    branch_id: str
    at_seq: int
    state_json: str
    state_sha256: str


_SCHEMA = """
CREATE TABLE IF NOT EXISTS heads (
    run_id TEXT PRIMARY KEY, seq INTEGER NOT NULL, digest TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS entries (
    seq INTEGER NOT NULL, run_id TEXT NOT NULL REFERENCES heads(run_id),
    branch_id TEXT NOT NULL, parent_seq INTEGER NOT NULL, step_key TEXT NOT NULL,
    idempotency_key TEXT NOT NULL, kind TEXT NOT NULL, status TEXT NOT NULL,
    input_sha256 TEXT NOT NULL, output_json TEXT, output_sha256 TEXT, error_code TEXT,
    prev_entry_sha256 TEXT NOT NULL, entry_sha256 TEXT NOT NULL,
    PRIMARY KEY (run_id, seq)
);
CREATE INDEX IF NOT EXISTS step_history ON entries(run_id, branch_id, step_key, seq);
CREATE INDEX IF NOT EXISTS branch_history ON entries(run_id, branch_id, seq);
"""


class ExecutionJournal:
    """Use one connection per worker thread. BEGIN IMMEDIATE serializes writers."""

    def __init__(self, path: str | Path = ":memory:", *, readonly: bool = False):
        target = Path(path).resolve().as_uri() + "?mode=ro" if readonly else str(path)
        self._db = sqlite3.connect(target, uri=readonly, isolation_level=None, timeout=30)
        try:
            self._db.row_factory = sqlite3.Row
            self._db.execute("PRAGMA foreign_keys=ON")
            if not readonly:
                self._db.execute("PRAGMA journal_mode=WAL")
                self._db.execute("PRAGMA synchronous=FULL")
                self._db.executescript(_SCHEMA)
        except BaseException:
            self.close()
            raise

    def close(self) -> None:
        self._db.close()

    def require_dispatch_boundary(self) -> None:
        if self._db.in_transaction:
            raise RuntimeError("tool dispatch requires independent durable transactions")

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, typ: type[BaseException] | None, value: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.close()

    @contextmanager
    def transaction(self, *, write: bool = True) -> Iterator[None]:
        if self._db.in_transaction:
            yield
            return
        self._db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        try:
            yield
            self._db.commit()
        except BaseException:
            self._db.rollback()
            raise

    def start(self, run_id: str) -> None:
        if not run_id:
            raise ValueError("empty run identifier")
        self._db.execute("INSERT OR IGNORE INTO heads VALUES (?, 0, ?)", (run_id, GENESIS))

    def head(self, run_id: str) -> tuple[int, str]:
        row = self._db.execute("SELECT seq,digest FROM heads WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            raise KeyError("unknown run")
        return int(row[0]), str(row[1])

    def entries(self, run_id: str, branch_id: str | None = None) -> list[JournalEntry]:
        sql = "SELECT * FROM entries WHERE run_id=?"
        params = (run_id,) if branch_id is None else (run_id, branch_id)
        if branch_id is not None:
            sql += " AND branch_id=?"
        return [JournalEntry(**dict(r)) for r in self._db.execute(sql + " ORDER BY seq", params)]

    def latest(
        self, run_id: str, branch_id: str, step_key: str | None = None
    ) -> JournalEntry | None:
        sql = "SELECT * FROM entries WHERE run_id=? AND branch_id=?"
        params: tuple[str, ...] = (run_id, branch_id)
        if step_key is not None:
            sql += " AND step_key=?"
            params += (step_key,)
        row = self._db.execute(sql + " ORDER BY seq DESC LIMIT 1", params).fetchone()
        if row is None:
            return None
        entry = JournalEntry(**dict(row))
        entry.check_integrity()
        return entry

    def get(self, run_id: str, seq: int) -> JournalEntry:
        row = self._db.execute(
            "SELECT * FROM entries WHERE run_id=? AND seq=?", (run_id, seq)
        ).fetchone()
        if row is None:
            raise KeyError("unknown sequence")
        entry = JournalEntry(**dict(row))
        entry.check_integrity()
        return entry

    def append(
        self,
        run_id: str,
        branch_id: str,
        step_key: str,
        *,
        status: StepStatus = StepStatus.COMMITTED,
        kind: SideEffectKind = SideEffectKind.READ_ONLY,
        idempotency_key: str = "",
        input_sha256: str = GENESIS,
        output_json: str | None = None,
        error_code: str | None = None,
        parent_seq: int | None = None,
    ) -> JournalEntry:
        with self.transaction():
            self.start(run_id)
            seq, digest = self.head(run_id)
            tip = self._db.execute(
                "SELECT seq,entry_sha256 FROM entries WHERE run_id=? ORDER BY seq DESC LIMIT 1",
                (run_id,),
            ).fetchone()
            if (tuple(tip) if tip else (0, GENESIS)) != (seq, digest):
                raise IntegrityError("journal tip disagrees with stored head")
            if parent_seq is None:
                last = self.latest(run_id, branch_id)
                parent_seq = last.seq if last else 0
            if not 0 <= parent_seq <= seq:
                raise ValueError("invalid parent sequence")
            encoded = None if output_json is None else canonical_json(json.loads(output_json))
            fields: dict[str, Any] = {
                "seq": seq + 1,
                "run_id": run_id,
                "branch_id": branch_id,
                "parent_seq": parent_seq,
                "step_key": step_key,
                "idempotency_key": idempotency_key,
                "kind": kind,
                "status": status,
                "input_sha256": input_sha256,
                "output_json": encoded,
                "output_sha256": None if encoded is None else sha256_canonical(json.loads(encoded)),
                "error_code": error_code,
                "prev_entry_sha256": digest,
            }
            entry = JournalEntry(**fields, entry_sha256=sha256_canonical(fields))
            values = entry.model_dump(mode="json")
            self._db.execute(
                f"INSERT INTO entries ({','.join(values)}) VALUES ({','.join('?' for _ in values)})",
                tuple(values.values()),
            )
            self._db.execute(
                "UPDATE heads SET seq=?,digest=? WHERE run_id=?",
                (entry.seq, entry.entry_sha256, run_id),
            )
            return entry

    def verify_chain(self, run_id: str) -> ChainVerificationReport:
        prev = GENESIS
        count = 0
        with self.transaction(write=False):
            try:
                head = self.head(run_id)
                rows = self._db.execute(
                    "SELECT * FROM entries WHERE run_id=? ORDER BY seq", (run_id,)
                )
                for row in rows:
                    e = JournalEntry(**dict(row))
                    if e.seq != count + 1 or not 0 <= e.parent_seq < e.seq:
                        raise IntegrityError("sequence discontinuity")
                    if e.prev_entry_sha256 != prev:
                        raise IntegrityError("previous digest mismatch")
                    e.check_integrity()
                    prev, count = e.entry_sha256, e.seq
                if head != (count, prev):
                    raise IntegrityError("stored head mismatch or truncated journal")
            except (ValueError, TypeError, KeyError, IntegrityError) as exc:
                return ChainVerificationReport(
                    valid=False, checked=count, head_sha256=prev, at_seq=count + 1, reason=str(exc)
                )
        return ChainVerificationReport(valid=True, checked=count, head_sha256=prev)

    def references(self, run_id: str, branch_id: str, at_seq: int | None = None) -> dict[str, int]:
        """Map visible step keys to commit events at a run-global sequence."""
        with self.transaction(write=False):
            head, _ = self.head(run_id)
            end = head if at_seq is None else at_seq
            if not 0 <= end <= head:
                raise ValueError("sequence outside run")
            params = (run_id, branch_id, end)
            base = self._db.execute(
                "SELECT * FROM entries WHERE run_id=? AND branch_id=? AND seq<=? "
                "AND step_key IN ('@snapshot','@fork','@promote') ORDER BY seq DESC LIMIT 1",
                params,
            ).fetchone()
            refs: dict[str, int] = {}
            start = 0
            if base is not None:
                event = JournalEntry(**dict(base))
                event.check_integrity()
                refs = dict(event.output["refs"])
                start = event.seq
            elif branch_id != "main":
                raise KeyError("branch did not exist at requested sequence")
            for row in self._db.execute(
                "SELECT seq, step_key, status FROM entries WHERE run_id=? AND branch_id=? "
                "AND seq<=? AND seq>? ORDER BY seq",
                (*params, start),
            ):
                key = str(row["step_key"])
                if row["status"] == StepStatus.COMMITTED and not key.startswith("@"):
                    refs[key] = row["seq"]
                elif row["status"] in (StepStatus.COMPENSATED, StepStatus.ROLLED_BACK):
                    refs.pop(key.removeprefix("@undo/"), None)
            return refs

    def reconstruct_state(
        self, run_id: str, at_seq: int | None = None, branch_id: str = "main"
    ) -> dict[str, Any]:
        if at_seq is not None and 0 < at_seq <= self.head(run_id)[0]:
            point = self.get(run_id, at_seq)
            if point.branch_id == branch_id and point.step_key == "@snapshot":
                payload = point.output
                state: dict[str, Any] = json.loads(payload["state_json"])
                if sha256_canonical(state) != payload["state_sha256"]:
                    raise IntegrityError("serialized snapshot digest mismatch")
                return state
        return {
            k: self.get(run_id, s).output
            for k, s in self.references(run_id, branch_id, at_seq).items()
        }

    def snapshot(self, run_id: str, branch_id: str = "main") -> StateSnapshot:
        with self.transaction():
            refs = self.references(run_id, branch_id)
            state = {k: self.get(run_id, s).output for k, s in refs.items()}
            snapshot = StateSnapshot(
                run_id=run_id,
                branch_id=branch_id,
                at_seq=self.head(run_id)[0] + 1,
                state_json=canonical_json(state),
                state_sha256=sha256_canonical(state),
            )
            self.append(
                run_id,
                branch_id,
                "@snapshot",
                output_json=canonical_json({"refs": refs, **snapshot.model_dump()}),
            )
            return snapshot
