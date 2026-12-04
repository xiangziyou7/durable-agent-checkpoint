"""Coordinate ordered service calls and reverse compensation from a durable event log."""

import json
import sqlite3
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import Annotated, Any, Literal, Self

from pydantic import Field, StringConstraints, field_validator

from ._core import CheckpointModel, IntegrityError, canonical_json, sha256_canonical
from .journal import GENESIS
from .sqlite_store import _enable_wal

__all__ = [
    "DistributedSagaCoordinator",
    "SagaCrashInjected",
    "SagaHandlers",
    "SagaLogEntry",
    "SagaReceipt",
    "SagaStatus",
    "SagaStepHandler",
    "SagaStepSpec",
    "SagaStepStatus",
    "verify_saga_receipt",
]

SagaStepStatus = Literal["pending", "committed", "failed", "compensated", "compensation_failed"]
SagaStatus = Literal["running", "committed", "compensating", "compensated", "failed_compensation"]
_Event = Literal[
    "saga_started",
    "step_prepare",
    "step_committed",
    "step_failed",
    "comp_started",
    "comp_succeeded",
    "comp_failed",
    "saga_committed",
    "saga_compensated",
    "saga_failed_compensation",
]
_Name = Annotated[str, StringConstraints(strict=True, strip_whitespace=True, min_length=1)]
_Positive = Annotated[int, Field(strict=True, ge=1)]
_Count = Annotated[int, Field(strict=True, ge=0)]
_Digest = Annotated[str, Field(pattern="^[0-9a-f]{64}$")]
_CrashHook = Callable[[str, str | None, int], bool]


class SagaStepSpec(CheckpointModel):
    step_id: _Name
    service: _Name
    payload: dict[str, Any]
    idempotency_key: _Name
    max_compensation_retries: _Positive = 3

    @field_validator("payload", mode="before")
    @classmethod
    def _json_payload(cls, value: object) -> object:
        try:
            canonical_json(value)
        except TypeError as exc:
            raise ValueError(str(exc)) from exc
        return value


class SagaLogEntry(CheckpointModel):
    seq: _Positive
    saga_id: str
    step_id: str | None
    event: _Event
    attempt: _Positive
    result: Any = None
    error: str | None = None
    prev_hash: _Digest
    entry_hash: _Digest


class SagaReceipt(CheckpointModel):
    saga_id: str
    status: SagaStatus
    step_statuses: dict[str, SagaStepStatus]
    committed_order: tuple[str, ...]
    compensated_order: tuple[str, ...]
    forward_attempts: dict[str, _Count]
    compensation_attempts: dict[str, _Count]
    log_entries: tuple[SagaLogEntry, ...]
    chain_head_hash: _Digest
    receipt_hash: _Digest


@dataclass(frozen=True)
class SagaHandlers:
    """Return JSON results and deduplicate uncertain calls by operation and idempotency key."""

    execute: Callable[[SagaStepSpec], Any]
    compensate: Callable[[SagaStepSpec, Any], Any]


SagaStepHandler = SagaHandlers


class SagaCrashInjected(RuntimeError):
    """A simulated process interruption leaves the last durable event intact."""


def _validate_steps(steps: Sequence[SagaStepSpec]) -> None:
    if not steps:
        raise ValueError("a saga needs at least one step")
    if len({s.step_id for s in steps}) != len(steps):
        raise ValueError("duplicate step_id")
    if len({s.idempotency_key for s in steps}) != len(steps):
        raise ValueError("duplicate idempotency_key")


class _History:
    """Replay and live execution share the same transition rules."""

    def __init__(self, saga_id: str, steps: list[SagaStepSpec]):
        _validate_steps(steps)
        self.saga_id = saga_id
        self.steps = steps
        self.by_id = {s.step_id: s for s in steps}
        self.status: SagaStatus = "running"
        self.statuses: dict[str, SagaStepStatus] = dict.fromkeys(self.by_id, "pending")
        self.forward = dict.fromkeys(self.by_id, 0)
        self.compensation = self.forward.copy()
        self.results: dict[str, Any] = {}
        self.remaining: list[str] = []
        self.compensated: list[str] = []
        self.entries: list[SagaLogEntry] = []
        self.head = GENESIS

    @property
    def terminal(self) -> bool:
        return self.status not in ("running", "compensating")

    def intent(self) -> tuple[_Event, str | None, int]:
        if self.terminal:
            raise IntegrityError("event after terminal decision")
        if not self.entries:
            return "saga_started", None, 1
        if self.status == "running":
            if len(self.results) == len(self.steps):
                return "saga_committed", None, 1
            step = self.steps[len(self.results)].step_id
            return "step_prepare", step, self.forward[step] + 1
        if self.remaining:
            step = self.remaining[-1]
            return "comp_started", step, self.compensation[step] + 1
        if "compensation_failed" in self.statuses.values():
            return "saga_failed_compensation", None, 1
        return "saga_compensated", None, 1

    def accept(self, entry: SagaLogEntry) -> None:
        event, step, attempt = entry.event, entry.step_id, entry.attempt
        fields = vars(entry).copy()
        digest = fields.pop("entry_hash")
        if (
            entry.saga_id != self.saga_id
            or entry.seq != len(self.entries) + 1
            or entry.prev_hash != self.head
            or sha256_canonical(fields) != digest
        ):
            raise IntegrityError("invalid saga hash chain")
        previous = self.entries[-1] if self.entries else None
        if event in ("step_committed", "step_failed", "comp_succeeded", "comp_failed"):
            expected = "step_prepare" if event.startswith("step_") else "comp_started"
            if previous is None or (previous.event, previous.step_id, previous.attempt) != (
                expected,
                step,
                attempt,
            ):
                raise IntegrityError("outcome has no matching dispatch")
        elif (event, step, attempt) != self.intent() or (
            previous is not None and previous.event == "comp_started"
        ):
            raise IntegrityError("invalid saga transition")
        if (entry.error is not None) != (event in ("step_failed", "comp_failed")) or (
            entry.result is not None
            and event not in ("saga_started", "step_committed", "comp_succeeded")
        ):
            raise IntegrityError("unexpected saga event data")

        if event == "saga_started":
            if canonical_json(entry.result) != canonical_json([s.model_dump() for s in self.steps]):
                raise IntegrityError("saga definition differs from the start event")
        elif step is not None:
            if event == "step_prepare":
                self.forward[step] = attempt
            elif event == "step_committed":
                self.statuses[step] = "committed"
                self.results[step] = entry.result
            elif event == "step_failed":
                self.statuses[step] = "failed"
                self.status = "compensating"
                self.remaining = list(self.results)
            elif event == "comp_started":
                self.compensation[step] = attempt
            elif event == "comp_succeeded":
                self.statuses[step] = "compensated"
                self.compensated.append(self.remaining.pop())
            elif attempt == self.by_id[step].max_compensation_retries:
                self.statuses[step] = "compensation_failed"
                self.remaining.pop()
        elif event == "saga_committed":
            self.status = "committed"
        elif event == "saga_compensated":
            self.status = "compensated"
        else:
            self.status = "failed_compensation"
        self.entries.append(entry)
        self.head = entry.entry_hash

    def receipt(self) -> SagaReceipt:
        fields = {
            "saga_id": self.saga_id,
            "status": self.status,
            "step_statuses": self.statuses,
            "committed_order": list(self.results),
            "compensated_order": self.compensated,
            "forward_attempts": self.forward,
            "compensation_attempts": self.compensation,
            "log_entries": [vars(e) for e in self.entries],
            "chain_head_hash": self.head,
        }
        return SagaReceipt.model_validate({**fields, "receipt_hash": sha256_canonical(fields)})


def verify_saga_receipt(receipt: SagaReceipt) -> bool:
    """Verify canonical digests and replay the ordered plan to check every summary field."""
    try:
        if not isinstance(receipt, SagaReceipt):
            return False
        receipt = SagaReceipt.model_validate(vars(receipt), strict=True)
        if not receipt.log_entries:
            counts = dict.fromkeys(receipt.step_statuses, 0)
            return (
                bool(counts)
                and receipt.status == "running"
                and set(receipt.step_statuses.values()) == {"pending"}
                and receipt.forward_attempts == receipt.compensation_attempts == counts
                and receipt.committed_order == receipt.compensated_order == ()
                and receipt.chain_head_hash == GENESIS
                and sha256_canonical(receipt.model_dump(mode="json", exclude={"receipt_hash"}))
                == receipt.receipt_hash
            )
        plan = receipt.log_entries[0].result
        if not isinstance(plan, list):
            return False
        history = _History(
            receipt.saga_id, [SagaStepSpec.model_validate(s, strict=True) for s in plan]
        )
        for raw in receipt.log_entries:
            history.accept(SagaLogEntry.model_validate(vars(raw), strict=True))
        return receipt == history.receipt()
    except Exception:  # noqa: BLE001
        # model_construct/model_copy can bypass field validation, including on nested events.
        return False


class DistributedSagaCoordinator:
    """Persist each event before the crash hook and serialize dispatch against competing writers."""

    def __init__(self, store_path: str | Path, *, readonly: bool = False):
        target = Path(store_path).resolve().as_uri() + "?mode=ro" if readonly else str(store_path)
        self._db = sqlite3.connect(target, uri=readonly, isolation_level=None)
        if readonly:
            return
        try:
            _enable_wal(self._db, 5.0)
            self._db.execute("PRAGMA synchronous=FULL")
            self._db.execute("PRAGMA foreign_keys=ON")
            self._db.executescript("""
                CREATE TABLE IF NOT EXISTS saga_definitions (
                    saga_id TEXT PRIMARY KEY, steps TEXT NOT NULL, head TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS saga_events (
                    saga_id TEXT NOT NULL REFERENCES saga_definitions, seq INTEGER NOT NULL,
                    entry TEXT NOT NULL, PRIMARY KEY (saga_id, seq)
                );
            """)
        except BaseException:
            self._db.close()
            raise

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        self._db.close()

    @contextmanager
    def _transaction(self, *, write: bool) -> Iterator[None]:
        if self._db.in_transaction:
            if write:
                raise RuntimeError("nested saga dispatch")
            yield
            return
        with self._db:
            self._db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield

    def start_saga(self, saga_id: str, steps: Sequence[SagaStepSpec]) -> None:
        """Register the ordered plan. The first run records it in the saga_started event."""
        if not isinstance(saga_id, str) or not saga_id.strip():
            raise ValueError("saga_id must be a nonblank string")
        validated = [SagaStepSpec.model_validate(vars(s), strict=True) for s in steps]
        _validate_steps(validated)
        plan = canonical_json([s.model_dump() for s in validated])
        with self._transaction(write=True):
            self._db.execute(
                "INSERT INTO saga_definitions VALUES (?, ?, ?) ON CONFLICT(saga_id) DO NOTHING",
                (saga_id, plan, GENESIS),
            )
            if self._definition(saga_id)[0] != plan:
                raise ValueError("saga_id already registered with different steps")

    def _definition(self, saga_id: str) -> tuple[str, str]:
        row = self._db.execute(
            "SELECT steps, head FROM saga_definitions WHERE saga_id=?", (saga_id,)
        ).fetchone()
        if row is None:
            raise KeyError(saga_id)
        return row[0], row[1]

    def _load(self, saga_id: str) -> _History:
        with self._transaction(write=False):
            plan, head = self._definition(saga_id)
            state = _History(saga_id, [SagaStepSpec.model_validate(s) for s in json.loads(plan)])
            for seq, raw in self._db.execute(
                "SELECT seq, entry FROM saga_events WHERE saga_id=? ORDER BY seq", (saga_id,)
            ):
                entry = SagaLogEntry.model_validate_json(raw, strict=True)
                if seq != entry.seq:
                    raise IntegrityError("saga event sequence mismatch")
                state.accept(entry)
            if state.head != head:
                raise IntegrityError("saga head mismatch")
            return state

    def get_receipt(self, saga_id: str) -> SagaReceipt:
        return self._load(saga_id).receipt()

    def run_saga(
        self,
        saga_id: str,
        handlers: Mapping[str, SagaHandlers],
        *,
        crash_on: _CrashHook | None = None,
    ) -> SagaReceipt:
        """Resume using handlers keyed by service. The crash hook runs after each event commits."""
        state = self._load(saga_id)
        if state.terminal:
            return state.receipt()
        services = {}
        for name in dict.fromkeys(s.service for s in state.steps):
            if name not in handlers:
                raise KeyError(name)
            handler = handlers[name]
            if not (
                isinstance(handler, SagaHandlers)
                and callable(handler.execute)
                and callable(handler.compensate)
            ):
                raise TypeError(f"invalid saga handler for {name!r}")
            services[name] = handler
        # A resumed forward intent gets a fresh numbered prepare. An outstanding compensation
        # consumes its current attempt only when its outcome has been recorded.
        prepared_here = False
        while not state.terminal:
            with self._transaction(write=True):
                if self._definition(saga_id)[1] != state.head:
                    state = self._load(saga_id)
                    prepared_here = False
                    continue
                last = state.entries[-1] if state.entries else None
                result = error = None
                event: _Event
                if last is not None and (prepared_here or last.event == "comp_started"):
                    step, attempt = last.step_id, last.attempt
                    assert step is not None
                    spec = state.by_id[step].model_copy(deep=True)
                    forward = last.event == "step_prepare"
                    service = services[spec.service]
                    try:
                        if forward:
                            result = service.execute(spec)
                        else:
                            saved = json.loads(canonical_json(state.results[step]))
                            result = service.compensate(spec, saved)
                    except SagaCrashInjected:
                        raise
                    except Exception as exc:  # noqa: BLE001 - service exceptions are saga outcomes
                        event = "step_failed" if forward else "comp_failed"
                        error = str(exc)
                    else:
                        event = "step_committed" if forward else "comp_succeeded"
                        result = json.loads(canonical_json(result))
                else:
                    event, step, attempt = state.intent()
                    if event == "saga_started":
                        result = json.loads(canonical_json([s.model_dump() for s in state.steps]))
                fields = {
                    "seq": len(state.entries) + 1,
                    "saga_id": saga_id,
                    "step_id": step,
                    "event": event,
                    "attempt": attempt,
                    "result": result,
                    "error": error,
                    "prev_hash": state.head,
                }
                entry = SagaLogEntry.model_validate(
                    {**fields, "entry_hash": sha256_canonical(fields)}
                )
                state.accept(entry)
                self._db.execute(
                    "INSERT INTO saga_events VALUES (?, ?, ?)",
                    (saga_id, entry.seq, canonical_json(vars(entry))),
                )
                self._db.execute(
                    "UPDATE saga_definitions SET head=? WHERE saga_id=?", (state.head, saga_id)
                )
            if crash_on is not None and crash_on(event, step, attempt):
                raise SagaCrashInjected(f"{event} ({step}, attempt {attempt})")
            prepared_here = event == "step_prepare"
        return state.receipt()
