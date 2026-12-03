"""Journal-backed delegation. Both ends of each edge are bound into a run hash chain."""

from collections.abc import Callable
from typing import Any

from ._core import (
    BranchConflict,
    CheckpointError,
    CheckpointModel,
    IntegrityError,
    ReplayDivergenceError,
    SideEffectKind,
    StepFailed,
    StepStatus,
    ToolRejected,
    canonical_json,
    sha256_canonical,
)
from .executor import DurableAgentRunner
from .idempotency import KeyedTool, Tool, ToolReceipt
from .journal import ExecutionJournal, JournalEntry
from .lease import WorkerLease


class SubRunLink(CheckpointModel):
    parent_run_id: str
    parent_branch_id: str
    parent_step_key: str
    child_run_id: str
    child_idempotency_key: str


class SubRunTreeReport(CheckpointModel):
    root_run_id: str
    valid: bool
    runs: tuple[str, ...]
    links: tuple[SubRunLink, ...]
    errors: tuple[str, ...]


def _receipt(journal: ExecutionJournal, link: SubRunLink) -> JournalEntry | None:
    origin = journal.latest(link.child_run_id, "main", "@parent")
    if origin is None or origin.seq != 1 or origin.output != link.model_dump():
        raise IntegrityError("missing or conflicting child origin")
    terminal = journal.latest(link.child_run_id, "main", "@result")
    receipt = journal.latest(
        link.parent_run_id, link.parent_branch_id, "@receipt/" + link.parent_step_key
    )
    if terminal is None and receipt is None:
        return None
    if (
        terminal is None
        or terminal.status != StepStatus.COMMITTED
        or terminal.output_json is None
        or receipt is None
        or receipt.output
        != {
            "child_run_id": link.child_run_id,
            "entry_sha256": terminal.entry_sha256,
            "output_sha256": terminal.output_sha256,
        }
    ):
        raise IntegrityError("child terminal result disagrees with parent receipt")
    if journal.head(link.child_run_id)[0] > terminal.seq and any(
        e.seq > terminal.seq and e.step_key not in ("@snapshot", "@compact")
        for e in journal.entries(link.child_run_id)
    ):
        raise IntegrityError("child execution continued past terminal result")
    return terminal


def spawn_subrun(
    parent: DurableAgentRunner,
    step_key: str,
    workflow: Callable[[DurableAgentRunner], object],
    *,
    child_run_id: str | None = None,
    child_idempotency_key: str | None = None,
    compensate: Tool | None = None,
    child_lease: WorkerLease | None = None,
) -> Any:
    """Run a child workflow as a keyed parent step and return its terminal JSON result."""
    j = parent.journal
    child_journal = j._for_subrun(child_lease)
    j.require_dispatch_boundary()
    identity = [parent.run_id, parent.branch_id, step_key]
    key = child_idempotency_key if child_idempotency_key is not None else sha256_canonical(identity)
    child_id = child_run_id if child_run_id is not None else sha256_canonical([*identity, key])
    if not key or not child_id or child_id == parent.run_id:
        raise ValueError("delegation requires a distinct child and a nonempty key")
    link = SubRunLink(
        parent_run_id=parent.run_id,
        parent_branch_id=parent.branch_id,
        parent_step_key=step_key,
        child_run_id=child_id,
        child_idempotency_key=key,
    )
    edge = "@subrun/" + step_key

    def existing() -> JournalEntry | None:
        record = parent._last(edge)
        if record is None:
            return None
        if record.output != link.model_dump():
            raise ReplayDivergenceError("delegation identity changed")
        chain = j.verify_chain(child_id)
        if not chain.valid:
            raise IntegrityError(f"invalid child chain: {chain.reason}")
        return _receipt(j, link)

    def lookup(_: str) -> ToolReceipt | None:
        with j.transaction(write=False):
            result = existing()
            return ToolReceipt(result.output) if result else None

    def apply(_: str, args: dict[str, Any]) -> object:
        with j.transaction():
            result = existing()
            if result:
                return result.output
            if parent._last(edge) is None:
                try:
                    j.head(child_id)
                except KeyError:
                    child_journal.start(child_id)
                else:
                    raise BranchConflict("child run already belongs to another workflow")
                parent._control(edge, link.model_dump())
                child_journal.append(
                    child_id, "main", "@parent", output_json=canonical_json(link.model_dump())
                )
        child = DurableAgentRunner(
            child_journal,
            child_id,
            injector=parent.ledger.injector,
            retry_policy=parent.ledger.retry_policy,
            sleep=parent.ledger.sleep,
        )
        if child._last("@failed"):
            child.rollback()
            raise ToolRejected("child workflow failed and rolled back")
        try:
            output = canonical_json(workflow(child))
        except StepFailed as exc:
            if child._last("@closed"):
                raise ToolRejected("child step failed and rolled back") from exc
            raise
        except CheckpointError:
            raise
        except Exception as exc:
            with j.transaction():
                if not child._last("@failed"):
                    child_journal.append(
                        child_id,
                        "main",
                        "@failed",
                        status=StepStatus.FAILED,
                        error_code=type(exc).__name__,
                    )
            child.rollback()
            raise ToolRejected("child workflow failed and rolled back") from exc
        with j.transaction():
            result = existing()
            if result:
                if result.output_json != output:
                    raise ReplayDivergenceError("conflicting child workflow results")
                return result.output
            child._open()
            child._settled()
            terminal = child_journal.append(child_id, "main", "@result", output_json=output)
            parent._control(
                "@receipt/" + step_key,
                {
                    "child_run_id": child_id,
                    "entry_sha256": terminal.entry_sha256,
                    "output_sha256": terminal.output_sha256,
                },
            )
            return terminal.output

    with j.transaction(write=False):
        terminal = existing()
        prior = parent._last(step_key)
        if (
            prior
            and prior.output_json is not None
            and (terminal is None or prior.output_json != terminal.output_json)
        ):
            raise IntegrityError("committed delegation has no matching child receipt")
    return parent.run_step(
        step_key,
        KeyedTool("dac.spawn_subrun.v1", apply, lookup),
        link.model_dump(),
        kind=SideEffectKind.EXTERNAL_MUTATION,
        compensate=compensate,
    )


def verify_subrun_tree(journal: ExecutionJournal, root_run_id: str) -> SubRunTreeReport:
    return _inspect_tree(journal, root_run_id, require_compensation=True)


def _inspect_tree(
    journal: ExecutionJournal, root_run_id: str, *, require_compensation: bool
) -> SubRunTreeReport:
    runs: list[str] = []
    links: list[SubRunLink] = []
    errors: list[str] = []
    seen: set[str] = set()
    pending = [root_run_id]
    with journal.transaction(write=False):
        while pending:
            run = pending.pop()
            if run in seen:
                errors.append(f"{run}: cycle or repeated child")
                continue
            seen.add(run)
            runs.append(run)
            chain = journal.verify_chain(run)
            if not chain.valid:
                errors.append(f"{run}: {chain.reason}")
                continue
            entries = journal.entries(run)
            if require_compensation:
                failed = {e.branch_id for e in entries if e.status == StepStatus.FAILED}
                for branch in sorted(failed):
                    closed = journal.latest(run, branch, "@closed")
                    fork = journal.latest(run, branch, "@fork")
                    if (
                        not closed
                        or closed.output not in ("abandoned", "rolled_back")
                        or journal.references(run, branch) != (fork.output["refs"] if fork else {})
                    ):
                        errors.append(f"{run}/{branch}: uncompensated failure")
            edges = {
                (e.branch_id, e.step_key[8:]) for e in entries if e.step_key.startswith("@subrun/")
            }
            children = []
            for event in entries:
                if (
                    event.step_key.startswith("@receipt/")
                    and (event.branch_id, event.step_key[9:]) not in edges
                ):
                    errors.append(f"{run}: orphan child receipt")
                if not event.step_key.startswith("@subrun/"):
                    continue
                try:
                    link = SubRunLink.model_validate(event.output)
                    if (
                        link.parent_run_id != run
                        or link.parent_branch_id != event.branch_id
                        or event.step_key != "@subrun/" + link.parent_step_key
                    ):
                        raise IntegrityError("child link disagrees with parent identity")
                    links.append(link)
                    children.append(link.child_run_id)
                    result = _receipt(journal, link)
                    parent_step = journal.latest(run, link.parent_branch_id, link.parent_step_key)
                    if (
                        parent_step
                        and parent_step.status == StepStatus.COMMITTED
                        and (result is None or parent_step.output_json != result.output_json)
                    ):
                        raise IntegrityError("parent output disagrees with child result")
                except (ValueError, TypeError, KeyError, IntegrityError) as exc:
                    errors.append(f"{run}: {exc}")
            pending.extend(reversed(children))
    return SubRunTreeReport(
        root_run_id=root_run_id,
        valid=not errors,
        runs=tuple(runs),
        links=tuple(links),
        errors=tuple(errors),
    )
