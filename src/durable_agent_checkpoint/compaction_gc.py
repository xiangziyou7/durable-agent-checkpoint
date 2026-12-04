"""Plan lossless prefix compaction and seal each applied boundary against its pre-image."""

import json
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from typing import Annotated, Literal, Self, TypeVar

from pydantic import Field, model_validator

from ._core import CheckpointModel, IntegrityError, canonical_json, sha256_canonical
from .archive import CompactionAnchor, compact_run
from .journal import GENESIS, ExecutionJournal, JournalEntry
from .lease import LeaseManager, StaleLeaseError, WorkerLease
from .merkle import build_checkpoint_merkle_tree
from .subruns import SubRunLink

__all__ = [
    "CompactionGcReport",
    "CompactionPlan",
    "CompactionPlanEntry",
    "MerkleEpochReceipt",
    "RetentionPolicy",
    "execute_compaction_gc",
    "plan_compaction",
    "verify_merkle_epoch_receipt",
]

_Digest = Annotated[str, Field(pattern="^[0-9a-f]{64}$")]
_Reason = Literal[
    "eligible",
    "unknown_run",
    "integrity_error",
    "active_lease_held",
    "stale_lease",
    "below_min_events",
    "already_compacted",
    "pinned_by_pending_approval",
    "pinned_by_active_subrun",
]


class RetentionPolicy(CheckpointModel):
    keep_last_events: int = Field(default=4, strict=True, ge=1)
    min_events_to_compact: int = Field(default=8, strict=True, ge=2)
    protect_active_leases: bool = True
    protect_pending_approvals: bool = True
    protect_active_subruns: bool = True
    require_merkle_epoch_seal: bool = True


def _check_digest(model: CheckpointModel, name: str, digest: str) -> None:
    if sha256_canonical(model.model_dump(mode="json", exclude={name})) != digest:
        raise ValueError(f"{name} mismatch")


class MerkleEpochReceipt(CheckpointModel):
    schema_version: Literal["1.3.0"] = "1.3.0"
    run_id: str = Field(min_length=1)
    prior_retain_from_seq: int = Field(strict=True, ge=1)
    retain_from_seq: int = Field(strict=True, ge=2)
    pre_head_seq: int = Field(strict=True, ge=2)
    pruned_event_count: int = Field(strict=True, ge=1)
    newly_compacted_count: int = Field(strict=True, ge=1)
    pre_merkle_root: _Digest
    pruned_prefix_root: _Digest
    anchor_prev_sha256: _Digest
    fencing_token: int | None = Field(default=None, strict=True, ge=1)
    receipt_sha256: _Digest

    @model_validator(mode="after")
    def _check_epoch(self) -> Self:
        if (
            self.retain_from_seq > self.pre_head_seq
            or self.pruned_event_count != self.retain_from_seq - 1
            or self.newly_compacted_count != self.retain_from_seq - self.prior_retain_from_seq
        ):
            raise ValueError("inconsistent compaction epoch")
        _check_digest(self, "receipt_sha256", self.receipt_sha256)
        return self


class CompactionPlanEntry(CheckpointModel):
    run_id: str
    action: Literal["compact", "skip"]
    reason: _Reason
    head_seq: int = Field(strict=True, ge=0)
    current_retain_from_seq: int = Field(strict=True, ge=1)
    planned_retain_from_seq: int = Field(strict=True, ge=1)
    events_to_compact: int = Field(strict=True, ge=0)
    pinned_seq: int | None = Field(default=None, strict=True, ge=1)

    @model_validator(mode="after")
    def _check_boundary(self) -> Self:
        delta = self.planned_retain_from_seq - self.current_retain_from_seq
        if (
            self.events_to_compact != delta
            or (self.action == "compact") != (delta > 0)
            or (self.reason == "eligible") != (self.action == "compact")
            or self.planned_retain_from_seq > max(1, self.head_seq)
        ):
            raise ValueError("inconsistent plan entry")
        return self


class CompactionPlan(CheckpointModel):
    schema_version: Literal["1.3.0"] = "1.3.0"
    entries: list[CompactionPlanEntry]
    compactable_runs: int = Field(strict=True, ge=0)
    skipped_runs: int = Field(strict=True, ge=0)
    total_events_to_compact: int = Field(strict=True, ge=0)
    plan_sha256: _Digest

    @model_validator(mode="after")
    def _check_plan(self) -> Self:
        ids = [e.run_id for e in self.entries]
        compactable = sum(e.action == "compact" for e in self.entries)
        if (
            ids != sorted(set(ids))
            or self.compactable_runs != compactable
            or self.skipped_runs != len(ids) - compactable
            or self.total_events_to_compact != sum(e.events_to_compact for e in self.entries)
        ):
            raise ValueError("inconsistent compaction plan")
        _check_digest(self, "plan_sha256", self.plan_sha256)
        return self


class CompactionGcReport(CheckpointModel):
    schema_version: Literal["1.3.0"] = "1.3.0"
    dry_run: bool
    plan: CompactionPlan
    compacted_run_ids: list[str]
    skipped_run_ids: list[str]
    receipts: list[MerkleEpochReceipt]
    total_newly_compacted_events: int = Field(strict=True, ge=0)
    report_sha256: _Digest

    @model_validator(mode="after")
    def _check_report(self) -> Self:
        applied = [e for e in self.plan.entries if not self.dry_run and e.action == "compact"]
        if (
            self.compacted_run_ids != [e.run_id for e in applied]
            or self.skipped_run_ids != [e.run_id for e in self.plan.entries if e.action == "skip"]
            or self.total_newly_compacted_events != sum(e.events_to_compact for e in applied)
            or (self.receipts and [r.run_id for r in self.receipts] != self.compacted_run_ids)
        ):
            raise ValueError("inconsistent compaction report")
        for entry, receipt in zip(applied, self.receipts):
            if (
                receipt.pre_head_seq != entry.head_seq
                or receipt.prior_retain_from_seq != entry.current_retain_from_seq
                or receipt.retain_from_seq != entry.planned_retain_from_seq
            ):
                raise ValueError("receipt disagrees with plan")
        _check_digest(self, "report_sha256", self.report_sha256)
        return self


_Model = TypeVar("_Model", bound=CheckpointModel)


def _seal(cls: type[_Model], digest_field: str, **fields: object) -> _Model:
    fields["schema_version"] = "1.3.0"
    fields[digest_field] = sha256_canonical(fields)
    return cls.model_validate(fields)


def _run_ids(values: Iterable[str]) -> list[str]:
    ids = set()
    for run in values:
        if not isinstance(run, str) or not run.strip():
            raise ValueError("run_id must be a nonblank string")
        ids.add(run)
    return sorted(ids)


def _prior_boundary(
    entries: list[JournalEntry], event: JournalEntry | None, journal: ExecutionJournal | None = None
) -> int:
    if event is None:
        return 1
    anchor = CompactionAnchor.model_validate(event.output, strict=True)
    cut = anchor.retain_from_seq
    if (
        anchor.run_id != event.run_id
        or not 1 <= cut < event.seq
        or anchor.anchor_prev_sha256 != entries[cut - 1].prev_entry_sha256
    ):
        raise IntegrityError("invalid compaction anchor")
    branches = {"main"} | {e.branch_id for e in entries[:cut] if e.step_key == "@fork"}
    if set(anchor.snapshots) != branches:
        raise IntegrityError("invalid compaction snapshot branches")
    for branch, snapshot in anchor.snapshots.items():
        state = json.loads(snapshot.state_json)
        if (
            snapshot.run_id != event.run_id
            or snapshot.branch_id != branch
            or snapshot.at_seq != cut
            or not isinstance(state, dict)
            or snapshot.state_json != canonical_json(state)
            or snapshot.state_sha256 != sha256_canonical(state)
            or (
                journal is not None
                and snapshot.state_json
                != canonical_json(journal.reconstruct_state(event.run_id, cut, branch))
            )
        ):
            raise IntegrityError("invalid compaction snapshot")
    return cut


def _approval_pin(entries: list[JournalEntry]) -> int | None:
    # Each outstanding request retains its first event and its remaining quorum.
    pending: dict[str, tuple[int, int]] = {}
    for event in entries:
        key = event.idempotency_key
        if event.branch_id != "main" or not event.step_key.startswith("@approval/") or not key:
            continue
        record = event.output
        kind = record["type"]
        if kind == "APPROVAL_REQUESTED":
            required = int(record["request"]["policy"]["required_approvals"])
            if required < 1 or key in pending:
                raise IntegrityError("invalid approval request")
            pending[key] = event.seq, required
        elif kind == "APPROVAL_EXPIRED":
            del pending[key]
        elif kind == "APPROVAL_DECIDED":
            first, remaining = pending[key]
            verdict = record["decision"]["verdict"]
            if verdict == "reject" or (verdict == "approve" and remaining == 1):
                del pending[key]
            elif verdict == "approve":
                pending[key] = first, remaining - 1
            else:
                raise IntegrityError("invalid approval verdict")
    return min((first for first, _ in pending.values()), default=None)


def _subrun_pin(journal: ExecutionJournal, run: str, entries: list[JournalEntry]) -> int | None:
    for event in entries:
        if event.step_key.startswith("@subrun/"):
            link = SubRunLink.model_validate(event.output)
            if (
                journal.latest(link.child_run_id, "main", "@result") is None
                or journal.latest(run, link.parent_branch_id, "@receipt/" + link.parent_step_key)
                is None
            ):
                return event.seq
    return None


def _skip(
    run: str, head: int, current: int, reason: _Reason, pin: int | None = None
) -> CompactionPlanEntry:
    return CompactionPlanEntry(
        run_id=run,
        action="skip",
        reason=reason,
        head_seq=head,
        current_retain_from_seq=current,
        planned_retain_from_seq=current,
        events_to_compact=0,
        pinned_seq=pin,
    )


def _authorize(
    journal: ExecutionJournal, run: str, lease: WorkerLease, active: bool
) -> WorkerLease:
    if not active or not isinstance(lease, WorkerLease):
        raise StaleLeaseError("no active lease for supplied credential")
    try:
        lease = WorkerLease.model_validate(vars(lease), strict=True)
    except ValueError as exc:
        raise StaleLeaseError("invalid lease credential") from exc
    now = journal.clock()
    if lease.run_id != run or not now < lease.expires_at:
        raise StaleLeaseError("expired credential or wrong run")
    journal._validate_lease(lease, now)
    return lease


def _decision(
    journal: ExecutionJournal,
    run: str,
    head: int,
    current: int,
    entries: list[JournalEntry],
    policy: RetentionPolicy,
) -> CompactionPlanEntry:
    if head < policy.min_events_to_compact:
        return _skip(run, head, current, "below_min_events")
    target = max(1, head - policy.keep_last_events + 1)
    if target <= current:
        return _skip(run, head, current, "already_compacted")
    approval = _approval_pin(entries) if policy.protect_pending_approvals else None
    child = _subrun_pin(journal, run, entries) if policy.protect_active_subruns else None
    reason: _Reason = "pinned_by_pending_approval"
    pin = approval
    if child is not None and (pin is None or child < pin):
        pin, reason = child, "pinned_by_active_subrun"
    if pin is None or pin >= target:
        pin = None
    elif pin <= current:
        return _skip(run, head, current, reason, pin)
    else:
        target = pin
    return CompactionPlanEntry(
        run_id=run,
        action="compact",
        reason="eligible",
        head_seq=head,
        current_retain_from_seq=current,
        planned_retain_from_seq=target,
        events_to_compact=target - current,
        pinned_seq=pin,
    )


class _MaintenanceJournal(ExecutionJournal):
    """Borrow the locked connection for compact_run's append to an existing run.

    Normal worker appends require a credential even for a released lease row.
    The retention policy independently authorizes this maintenance transaction.
    """

    def __init__(self, journal: ExecutionJournal, run: str):
        self.__dict__.update(vars(journal))
        self._maintenance_run = run

    def start(self, run_id: str) -> None:
        if run_id != self._maintenance_run:
            raise IntegrityError("compaction crossed run boundary")
        self.head(run_id)


def _receipt(
    entry: CompactionPlanEntry,
    events: list[JournalEntry],
    anchor: CompactionAnchor,
    lease: WorkerLease | None,
) -> MerkleEpochReceipt:
    cut = entry.planned_retain_from_seq
    return _seal(
        MerkleEpochReceipt,
        "receipt_sha256",
        run_id=entry.run_id,
        prior_retain_from_seq=entry.current_retain_from_seq,
        retain_from_seq=cut,
        pre_head_seq=entry.head_seq,
        pruned_event_count=cut - 1,
        newly_compacted_count=entry.events_to_compact,
        pre_merkle_root=build_checkpoint_merkle_tree(events).root_hash,
        pruned_prefix_root=build_checkpoint_merkle_tree(events[: cut - 1]).root_hash,
        anchor_prev_sha256=anchor.anchor_prev_sha256,
        fencing_token=lease.fencing_token if lease is not None else None,
    )


@contextmanager
def _write_epoch(journal: ExecutionJournal) -> Iterator[None]:
    # SQLite rolls back its savepoint; mirror that rollback in the outer
    # transaction's in-memory set of leases that still authorize pending writes.
    previous = journal._commit_leases.copy()
    try:
        with journal._atomic_write():
            yield
    except BaseException:
        journal._commit_leases.intersection_update(previous)
        raise


def _process_run(
    journal: ExecutionJournal,
    run: str,
    policy: RetentionPolicy,
    leases: Mapping[str, WorkerLease] | None,
    *,
    write: bool,
) -> tuple[CompactionPlanEntry, MerkleEpochReceipt | None]:
    head, current = 0, 1
    try:
        with _write_epoch(journal) if write else journal.transaction(write=False):
            try:
                head, _ = journal.head(run)
            except KeyError:
                pass
            if head == 0:
                return _skip(run, head, 1, "unknown_run"), None
            chain = journal.verify_chain(run)
            if not chain.valid:
                raise IntegrityError(chain.reason or "invalid journal")
            events = journal.entries(run)
            current = _prior_boundary(events, journal.latest(run, "main", "@compact"), journal)
            rows = LeaseManager(journal).inspect(run)
            active = bool(rows and rows[0]["status"] == "active")
            lease = None
            if leases is not None and run in leases:
                lease = _authorize(journal, run, leases[run], active)
            elif active and policy.protect_active_leases:
                return _skip(run, head, current, "active_lease_held"), None
            entry = _decision(journal, run, head, current, events, policy)
            if not write or entry.action == "skip":
                return entry, None
            writer = journal._bound(lease)
            if rows and writer._lease is None and not writer._ancestor_leases:
                writer = _MaintenanceJournal(journal, run)
            anchor = compact_run(writer, run, entry.planned_retain_from_seq)
            receipt = (
                _receipt(entry, events, anchor, lease) if policy.require_merkle_epoch_seal else None
            )
            if lease is not None and not journal.clock() < lease.expires_at:
                raise StaleLeaseError("credential expired during compaction")
            return entry, receipt
    except StaleLeaseError:
        return _skip(run, head, current, "stale_lease"), None
    except (
        IntegrityError,
        ValueError,
        KeyError,
        TypeError,
        IndexError,
        OverflowError,
        RecursionError,
    ):
        return _skip(run, max(0, head), 1, "integrity_error"), None


def _plan(entries: list[CompactionPlanEntry]) -> CompactionPlan:
    count = sum(e.action == "compact" for e in entries)
    return _seal(
        CompactionPlan,
        "plan_sha256",
        entries=[e.model_dump(mode="json") for e in entries],
        compactable_runs=count,
        skipped_runs=len(entries) - count,
        total_events_to_compact=sum(e.events_to_compact for e in entries),
    )


def plan_compaction(
    journal: ExecutionJournal,
    run_ids: Iterable[str],
    policy: RetentionPolicy | None = None,
    *,
    leases: Mapping[str, WorkerLease] | None = None,
) -> CompactionPlan:
    """Evaluate the requested runs in one read-only snapshot."""
    policy = policy or RetentionPolicy()
    with journal.transaction(write=False):
        return _plan(
            [
                _process_run(journal, run, policy, leases, write=False)[0]
                for run in _run_ids(run_ids)
            ]
        )


def execute_compaction_gc(
    journal: ExecutionJournal,
    run_ids: Iterable[str],
    policy: RetentionPolicy | None = None,
    *,
    leases: Mapping[str, WorkerLease] | None = None,
    dry_run: bool = False,
) -> CompactionGcReport:
    """Plan and apply each epoch under its own write lock, or preview the batch."""
    receipts = []
    if dry_run:
        plan = plan_compaction(journal, run_ids, policy, leases=leases)
    else:
        policy = policy or RetentionPolicy()
        entries = []
        for run in _run_ids(run_ids):
            entry, receipt = _process_run(journal, run, policy, leases, write=True)
            entries.append(entry)
            if receipt is not None:
                receipts.append(receipt.model_dump(mode="json"))
        plan = _plan(entries)
    return _seal(
        CompactionGcReport,
        "report_sha256",
        plan=plan.model_dump(mode="json"),
        dry_run=dry_run,
        compacted_run_ids=[e.run_id for e in plan.entries if not dry_run and e.action == "compact"],
        skipped_run_ids=[e.run_id for e in plan.entries if e.action == "skip"],
        receipts=receipts,
        total_newly_compacted_events=0 if dry_run else plan.total_events_to_compact,
    )


def verify_merkle_epoch_receipt(
    receipt: MerkleEpochReceipt,
    *,
    pre_events: Iterable[JournalEntry | Mapping[str, object]] | None = None,
    expected_pre_root: str | None = None,
) -> bool:
    """Verify internal consistency and any supplied external commitments."""
    try:
        # model_copy and model_construct can both bypass Pydantic validation.
        if (
            not isinstance(receipt, MerkleEpochReceipt)
            or vars(receipt).keys() != MerkleEpochReceipt.model_fields.keys()
        ):
            return False
        receipt = MerkleEpochReceipt.model_validate(vars(receipt), strict=True)
        if expected_pre_root is not None and receipt.pre_merkle_root != expected_pre_root:
            return False
        if pre_events is None:
            return True
        events: list[JournalEntry] = []
        prior = None
        prev = GENESIS
        for seq, raw in enumerate(pre_events, 1):
            if seq > receipt.pre_head_seq:
                return False
            data = vars(raw) if isinstance(raw, JournalEntry) else dict(raw)
            event = JournalEntry.model_validate(data)
            if (
                data != event.model_dump(mode="json")
                or type(data["seq"]) is not int
                or type(data["parent_seq"]) is not int
                or event.run_id != receipt.run_id
                or event.seq != seq
                or not 0 <= event.parent_seq < seq
                or event.prev_entry_sha256 != prev
            ):
                return False
            event.check_integrity()
            events.append(event)
            prev = event.entry_sha256
            if event.branch_id == "main" and event.step_key == "@compact":
                prior = event
        cut = receipt.pruned_event_count
        return (
            len(events) == receipt.pre_head_seq
            and _prior_boundary(events, prior) == receipt.prior_retain_from_seq
            and events[cut].prev_entry_sha256 == receipt.anchor_prev_sha256
            and build_checkpoint_merkle_tree(events).root_hash == receipt.pre_merkle_root
            and build_checkpoint_merkle_tree(events[:cut]).root_hash == receipt.pruned_prefix_root
        )
    except Exception:  # noqa: BLE001
        # The caller may supply a damaged model or an iterator that fails mid-read.
        return False
