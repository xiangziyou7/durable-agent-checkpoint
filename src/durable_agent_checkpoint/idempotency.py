"""Persist dispatch intent before crossing the tool boundary and receipt before commit."""

import json
from collections.abc import Awaitable, Callable, Generator
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Generic, TypeVar

from ._core import (
    CheckpointModel,
    IndeterminateEffect,
    ReplayDivergenceError,
    SideEffectKind,
    StepFailed,
    StepStatus,
    ToolRejected,
    canonical_json,
    sha256_canonical,
)
from .journal import ExecutionJournal, JournalEntry


class IdempotencyKey(CheckpointModel):
    value: str
    input_sha256: str

    @classmethod
    def derive(
        cls,
        run_id: str,
        branch_id: str,
        step_key: str,
        tool_name: str,
        args: object,
        *,
        keyed: bool = False,
    ) -> "IdempotencyKey":
        contract = {"tool": tool_name, "args": args}
        return cls(
            value=sha256_canonical([run_id, branch_id, step_key, contract]),
            input_sha256=sha256_canonical({**contract, "keyed": keyed}),
        )


@dataclass(frozen=True)
class ToolReceipt:
    """Result of a committed application, including a JSON null result."""

    output: object


_Lookup = ToolReceipt | None | Awaitable[ToolReceipt | None]
if TYPE_CHECKING:
    from typing_extensions import TypeVar as _DefaultTypeVar

    _ReceiptT_co = _DefaultTypeVar(
        "_ReceiptT_co", bound=_Lookup, default=ToolReceipt | None, covariant=True
    )
else:
    _ReceiptT_co = TypeVar("_ReceiptT_co", bound=_Lookup, covariant=True)


@dataclass(frozen=True)
class KeyedTool(Generic[_ReceiptT_co]):
    """Receiver must atomically persist the key, effect and result before acknowledging."""

    name: str
    apply: Callable[[str, dict[str, Any]], object]
    lookup: Callable[[str], _ReceiptT_co] | None = None


Tool = KeyedTool[_Lookup] | Callable[..., object]


class CrashPhase(StrEnum):
    BEFORE_STEP = "before_step"
    AFTER_PENDING = "after_pending"
    AFTER_INTENT = "after_intent"
    DURING_EXECUTION = "during_execution"
    BEFORE_COMMIT = "before_commit"
    AFTER_COMMIT = "after_commit"


class CrashPoint(CheckpointModel):
    branch_id: str
    step_key: str
    phase: CrashPhase


class InjectedCrash(BaseException):
    """Simulated process death, intentionally outside ordinary exception handlers."""


class CrashInjector:
    def __init__(self, target: CrashPoint | None = None):
        self.target = target
        self.seen: list[CrashPoint] = []
        self.fired = False

    def visit(self, branch_id: str, step_key: str, phase: CrashPhase) -> None:
        point = CrashPoint(branch_id=branch_id, step_key=step_key, phase=phase)
        self.seen.append(point)
        if point == self.target and not self.fired:
            self.fired = True
            raise InjectedCrash(point)


@dataclass
class ExecutionCounts:
    replay_hits: int = 0
    fresh_executions: int = 0


class SideEffectLedger:
    def __init__(
        self, journal: ExecutionJournal, run_id: str, injector: CrashInjector | None = None
    ):
        self.journal = journal
        self.run_id = run_id
        self.injector = injector
        self.counts = ExecutionCounts()
        self._record_retries = True

    def confirm_result(
        self, branch: str, step: str, *, idempotency_key: str, output: object
    ) -> None:
        """Stage an independently confirmed receiver result for an ambiguous write."""
        encoded = canonical_json(output)
        with self.journal.transaction():
            current = self.journal.latest(self.run_id, branch, step)
            if (
                current is None
                or not current.idempotency_key
                or current.idempotency_key != idempotency_key
            ):
                raise ReplayDivergenceError("receipt does not identify this dispatch")
            if current.output_json is not None:
                if current.output_json != encoded:
                    raise ReplayDivergenceError("receipt conflicts with recorded result")
                return
            if current.status != StepStatus.RUNNING or current.kind == SideEffectKind.READ_ONLY:
                raise ValueError("receipt requires a dispatched write")
            self.journal.append(
                self.run_id,
                branch,
                step,
                kind=current.kind,
                status=StepStatus.RUNNING,
                idempotency_key=idempotency_key,
                input_sha256=current.input_sha256,
                output_json=encoded,
            )

    def execute(
        self,
        branch: str,
        step: str,
        tool: Tool,
        args: dict[str, Any],
        kind: SideEffectKind,
        terminal: StepStatus,
        check_open: Callable[[], None],
        inherited: Callable[[], JournalEntry | None],
        tool_name: str | None = None,
    ) -> Any:
        operation = self._operation(
            branch, step, tool, args, kind, terminal, check_open, inherited, tool_name
        )
        try:
            value = next(operation)
            while True:
                value = operation.send(value)
        except StopIteration as done:
            return done.value

    def _operation(
        self,
        branch: str,
        step: str,
        tool: Tool,
        args: dict[str, Any],
        kind: SideEffectKind,
        terminal: StepStatus,
        check_open: Callable[[], None],
        inherited: Callable[[], JournalEntry | None],
        tool_name: str | None = None,
    ) -> Generator[object, Any, Any]:
        self.journal.require_dispatch_boundary()
        name = tool_name or (
            tool.name if isinstance(tool, KeyedTool) else getattr(tool, "__qualname__", None)
        )
        if not isinstance(name, str) or not name:
            name = type(tool).__qualname__
        # Detach mutable caller-owned input before computing the contract or dispatching.
        detached = json.loads(canonical_json(args))
        key = IdempotencyKey.derive(
            self.run_id, branch, step, name, detached, keyed=isinstance(tool, KeyedTool)
        )
        j = self.journal

        def record(
            status: StepStatus, output: str | None = None, error: str | None = None
        ) -> JournalEntry:
            return j.append(
                self.run_id,
                branch,
                step,
                kind=kind,
                status=status,
                idempotency_key=key.value,
                input_sha256=key.input_sha256,
                output_json=output,
                error_code=error,
            )

        def hit(phase: CrashPhase) -> None:
            if self.injector is not None:
                self.injector.visit(branch, step, phase)

        with j.transaction():
            last = j.latest(self.run_id, branch, step) or inherited()
            if last is not None:
                if last.input_sha256 != key.input_sha256 or last.kind != kind:
                    raise ReplayDivergenceError(f"step contract changed: {step}")
                if last.status == terminal:
                    self.counts.replay_hits += 1
                    return last.output
                if last.status == StepStatus.FAILED:
                    raise StepFailed(last.error_code)
            check_open()
            hit(CrashPhase.BEFORE_STEP)
            if last is None:
                record(StepStatus.PENDING)
        hit(CrashPhase.AFTER_PENDING)
        # Claim in a separate durable transaction. A worker seeing RUNNING cannot
        # safely redispatch an opaque write, even if the previous worker disappeared.
        with j.transaction():
            current = j.latest(self.run_id, branch, step)
            assert current is not None
            if current.status == terminal:
                self.counts.replay_hits += 1
                return current.output
            if current.status == StepStatus.FAILED:
                raise StepFailed(current.error_code)
            dispatch = current.output_json is None
            if not dispatch:
                self.counts.replay_hits += 1
            recovering = current.status == StepStatus.RUNNING and dispatch
            if current.status == StepStatus.PENDING:
                record(StepStatus.RUNNING)
            elif dispatch and kind != SideEffectKind.READ_ONLY and not isinstance(tool, KeyedTool):
                raise IndeterminateEffect(f"unconfirmed dispatch: {step} ({key.value})")
            elif recovering and self._record_retries:
                record(StepStatus.RUNNING)

        if dispatch:
            hit(CrashPhase.AFTER_INTENT)
            receipt = (
                (yield tool.lookup(key.value))
                if recovering and isinstance(tool, KeyedTool) and tool.lookup
                else None
            )
            try:
                if receipt is not None:
                    result = receipt.output
                    self.counts.replay_hits += 1
                else:
                    self.counts.fresh_executions += 1
                    result = yield (
                        tool.apply(key.value, detached)
                        if isinstance(tool, KeyedTool)
                        else tool(**detached)
                    )
                hit(CrashPhase.DURING_EXECUTION)
                encoded = canonical_json(result)
            except Exception as exc:
                if kind != SideEffectKind.READ_ONLY and not isinstance(exc, ToolRejected):
                    raise IndeterminateEffect(f"unconfirmed result: {step} ({key.value})") from exc
                with j.transaction():
                    current = j.latest(self.run_id, branch, step)
                    assert current is not None
                    if current.status == terminal or current.output_json is not None:
                        raise ReplayDivergenceError("tool both succeeded and failed") from exc
                    record(StepStatus.FAILED, error=type(exc).__name__)
                raise StepFailed(type(exc).__name__) from exc
            with j.transaction():
                current = j.latest(self.run_id, branch, step)
                assert current is not None
                if current.status == StepStatus.FAILED or (
                    current.output_json is not None and current.output_json != encoded
                ):
                    raise ReplayDivergenceError("inconsistent tool receipt")
                if current.output_json is None:
                    record(StepStatus.RUNNING, encoded)
        hit(CrashPhase.BEFORE_COMMIT)
        with j.transaction():
            current = j.latest(self.run_id, branch, step)
            assert current is not None and current.output_json is not None
            if current.status != terminal:
                current = record(terminal, current.output_json)
        hit(CrashPhase.AFTER_COMMIT)
        return current.output
