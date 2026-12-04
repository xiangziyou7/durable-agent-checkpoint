"""Durable step execution and forked saga lifecycles."""

from collections.abc import Callable, Iterator
from typing import Any, Self

from ._core import (
    BranchConflict,
    CheckpointError,
    IndeterminateEffect,
    SideEffectKind,
    StepFailed,
    StepStatus,
    canonical_json,
)
from .idempotency import CrashInjector, SideEffectLedger, Tool
from .journal import ExecutionJournal, JournalEntry
from .lease import WorkerLease
from .retry import RetryPolicy


class DurableAgentRunner:
    def __init__(
        self,
        journal: ExecutionJournal,
        run_id: str,
        branch_id: str = "main",
        *,
        injector: CrashInjector | None = None,
        lease: WorkerLease | None = None,
        retry_policy: RetryPolicy | None = None,
        sleep: Callable[[float], object] | None = None,
    ):
        self.journal = journal._bound(lease)
        self.run_id = run_id
        self.branch_id = branch_id
        self._approval_request_id: str | None = None
        self.ledger = SideEffectLedger(
            self.journal, run_id, injector, retry_policy=retry_policy, sleep=sleep
        )
        self._compensators: dict[tuple[str, str], Tool] = {}
        self.journal.start(run_id)
        if branch_id != "main" and self._last("@fork") is None:
            raise BranchConflict("unknown branch")

    def _last(self, step: str) -> JournalEntry | None:
        return self.journal.latest(self.run_id, self.branch_id, step)

    def _control(self, key: str, payload: object, parent_seq: int | None = None) -> JournalEntry:
        return self.journal.append(
            self.run_id,
            self.branch_id,
            key,
            output_json=canonical_json(payload),
            parent_seq=parent_seq,
        )

    def _open(self) -> None:
        if self._last("@rollback") or self._last("@closed"):
            raise BranchConflict("branch is rolling back or closed")

    def _settled(self) -> None:
        """A transition cannot overtake an unresolved call or strand an open child."""
        latest: dict[str, JournalEntry] = {}
        children: set[str] = set()
        for e in self.journal.entries(self.run_id):
            if e.branch_id == self.branch_id:
                latest[e.step_key] = e
            if e.step_key == "@fork" and e.output["parent"] == self.branch_id:
                children.add(e.branch_id)
            if e.step_key == "@closed":
                children.discard(e.branch_id)
        if children:
            raise BranchConflict("close child branches first")
        if any(e.status in (StepStatus.PENDING, StepStatus.RUNNING) for e in latest.values()):
            raise IndeterminateEffect("resolve in-flight operations first")

    def _view(self, branch_id: str) -> Self:
        other = type(self)(self.journal, self.run_id, branch_id)
        other.ledger = self.ledger
        other._compensators = self._compensators
        return other

    def _child(self, branch_id: str) -> Self:
        other = self._view(branch_id)
        fork = other._last("@fork")
        if fork is None or fork.output["parent"] != self.branch_id:
            raise BranchConflict("expected a direct child")
        return other

    def register_compensation(self, step_key: str, compensate: Tool) -> None:
        self._compensators[self.branch_id, step_key] = compensate

    def run_step(
        self,
        step_key: str,
        fn: Tool,
        args: dict[str, Any],
        *,
        kind: SideEffectKind = SideEffectKind.READ_ONLY,
        compensate: Tool | None = None,
        tool_name: str | None = None,
        retry_policy: RetryPolicy | None = None,
    ) -> Any:
        kind = SideEffectKind(kind)
        preflight, inherited = self._step_checks(step_key, args, kind, compensate)
        try:
            return self.ledger.execute(
                self.branch_id,
                step_key,
                fn,
                args,
                kind,
                StepStatus.COMMITTED,
                preflight,
                inherited,
                tool_name,
                retry_policy,
            )
        except StepFailed:
            self.rollback()
            raise

    def _step_checks(
        self, step_key: str, args: dict[str, Any], kind: SideEffectKind, compensate: Tool | None
    ) -> tuple[Callable[[], None], Callable[[], JournalEntry | None]]:
        if not step_key or step_key.startswith("@"):
            raise ValueError("step keys must be nonempty and cannot begin with @")
        if not isinstance(args, dict):
            raise TypeError("step arguments must be a JSON object")
        if compensate is not None:
            self.register_compensation(step_key, compensate)

        def inherited() -> JournalEntry | None:
            # A step with no local history can only have arrived by fork or promotion.
            bases = [e for e in (self._last("@fork"), self._last("@promote")) if e]
            if bases:
                refs = max(bases, key=lambda e: e.seq).output["refs"]
                if step_key in refs:
                    return self.journal.get(self.run_id, refs[step_key])
            return None

        def preflight() -> None:
            self._open()
            if self.branch_id == "main":
                review = self._last("@approval/" + step_key)
                if review and self._approval_request_id != review.idempotency_key:
                    raise CheckpointError("use ApprovalGate.resume_step for the reviewed step")
            if (
                self.branch_id != "main"
                and kind != SideEffectKind.READ_ONLY
                and (self.branch_id, step_key) not in self._compensators
            ):
                raise BranchConflict("speculative writes require compensation")

        return preflight, inherited

    def state(self, at_seq: int | None = None) -> dict[str, Any]:
        return self.journal.reconstruct_state(self.run_id, at_seq, self.branch_id)

    def fork_branch(self, branch_id: str, at_seq: int | None = None) -> Self:
        if not branch_id or branch_id == "main":
            raise ValueError("invalid child branch identifier")
        j = self.journal
        with j.transaction():
            previous = j.latest(self.run_id, branch_id, "@fork")
            if previous:
                if at_seq is not None and at_seq != previous.parent_seq:
                    raise BranchConflict("branch already forked at a different checkpoint")
                return self._child(branch_id)
            self._open()
            if at_seq is None:
                last = j.latest(self.run_id, self.branch_id)
                at_seq = last.seq if last else 0
            if at_seq:
                pivot = j.get(self.run_id, at_seq)
                if pivot.branch_id != self.branch_id or pivot.status != StepStatus.COMMITTED:
                    raise BranchConflict("fork requires a committed checkpoint on the parent")
            refs = j.references(self.run_id, self.branch_id, at_seq)
            j.append(
                self.run_id,
                branch_id,
                "@fork",
                parent_seq=at_seq,
                output_json=canonical_json({"parent": self.branch_id, "refs": refs}),
            )
            return self._view(branch_id)

    def commit_branch(self, branch_id: str | None = None) -> None:
        if branch_id is not None:
            self._child(branch_id).commit_branch()
            return
        j = self.journal
        with j.transaction():
            fork = self._last("@fork")
            if fork is None:
                raise BranchConflict("main has no parent")
            closed = self._last("@closed")
            if closed and closed.output == "promoted":
                return
            self._open()
            self._settled()
            parent = self._view(fork.output["parent"])
            parent._open()
            current = j.references(self.run_id, parent.branch_id)
            if current != fork.output["refs"]:
                raise BranchConflict("parent state changed since fork")
            # A pending parent write could acquire the same logical step key.
            pending = {e.step_key: e.status for e in j.entries(self.run_id, parent.branch_id)}
            if any(s in (StepStatus.PENDING, StepStatus.RUNNING) for s in pending.values()):
                raise BranchConflict("parent has pending steps")
            parent._control(
                "@promote",
                {"child": self.branch_id, "refs": j.references(self.run_id, self.branch_id)},
            )
            self._control("@closed", "promoted")

    def abandon_branch(self, branch_id: str | None = None) -> None:
        if branch_id is not None:
            self._child(branch_id).abandon_branch()
            return
        if self.branch_id == "main":
            raise BranchConflict("use rollback for main")
        self.rollback()

    def rollback(self) -> None:
        """Undo the local visible delta. Each undo is itself a recoverable journaled call."""
        for undo, tool, entry in self._rollback_calls():
            self.ledger.execute(
                self.branch_id,
                undo,
                tool,
                {"output": entry.output},
                entry.kind,
                StepStatus.COMPENSATED,
                lambda: None,
                lambda: None,
            )

    def _rollback_calls(self) -> Iterator[tuple[str, Tool, JournalEntry]]:
        j = self.journal
        with j.transaction():
            closed = self._last("@closed")
            if closed:
                if closed.output == "promoted":
                    raise BranchConflict("promoted effects belong to the parent")
                return
            if self._last("@rollback") is None:
                self._settled()
                self._control("@rollback", None)
            inherited = self._last("@fork")
            base = inherited.output["refs"] if inherited else {}
            refs = j.references(self.run_id, self.branch_id)
            targets = sorted((seq for k, seq in refs.items() if base.get(k) != seq), reverse=True)
        for seq in targets:
            entry = j.get(self.run_id, seq)
            undo = "@undo/" + entry.step_key
            if entry.kind == SideEffectKind.READ_ONLY:
                with j.transaction():
                    if self._last(undo) is None:
                        j.append(self.run_id, self.branch_id, undo, status=StepStatus.ROLLED_BACK)
                continue
            tool = self._compensators.get((entry.branch_id, entry.step_key))
            if tool is None:
                raise CheckpointError(
                    f"register compensator for {entry.branch_id}/{entry.step_key}"
                )
            yield undo, tool, entry
        with j.transaction():
            if self._last("@closed") is None:
                self._control("@closed", "abandoned" if inherited else "rolled_back")
