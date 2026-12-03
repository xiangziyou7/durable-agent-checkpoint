"""Cooperative dispatch with the same durable claim and receipt as the sync runner."""

import asyncio
import inspect
from collections.abc import Generator
from typing import Any

from ._core import BranchConflict, SideEffectKind, StepFailed, StepStatus
from .executor import DurableAgentRunner
from .idempotency import Tool
from .retry import RetryPolicy


async def _drive(operation: Generator[object, Any, Any]) -> Any:
    # The ledger yields only at receiver boundaries, after its transaction commits.
    try:
        value = next(operation)
        while True:
            try:
                result = await value if inspect.isawaitable(value) else value
            except Exception as exc:  # noqa: BLE001 - classify receiver errors inside the ledger
                value = operation.throw(exc)
            else:
                value = operation.send(result)
    except StopIteration as done:
        return done.value
    finally:
        operation.close()


class AsyncDurableAgentRunner(DurableAgentRunner):
    async def arun_step(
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
            return await _drive(
                self.ledger._operation(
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
                    asyncio.sleep,
                )
            )
        except StepFailed:
            await self.arollback()
            raise

    async def acommit_branch(self, branch_id: str | None = None) -> None:
        self.commit_branch(branch_id)

    async def aabandon_branch(self, branch_id: str | None = None) -> None:
        if branch_id is not None:
            await self._child(branch_id).aabandon_branch()
            return
        if self.branch_id == "main":
            raise BranchConflict("use arollback for main")
        await self.arollback()

    async def arollback(self) -> None:
        for undo, tool, entry in self._rollback_calls():
            await _drive(
                self.ledger._operation(
                    self.branch_id,
                    undo,
                    tool,
                    {"output": entry.output},
                    entry.kind,
                    StepStatus.COMPENSATED,
                    lambda: None,
                    lambda: None,
                    default_sleep=asyncio.sleep,
                )
            )
