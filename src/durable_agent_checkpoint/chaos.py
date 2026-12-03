"""Replayable crash schedules against independent journal and receiver databases."""

import random
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

from pydantic import Field

from ._core import CheckpointModel, SideEffectKind
from ._receiver import ReceiptStore
from .executor import DurableAgentRunner
from .idempotency import (
    CrashInjector,
    CrashPhase,
    CrashPoint,
    IdempotencyKey,
    InjectedCrash,
    KeyedTool,
)
from .journal import ExecutionJournal
from .lease import FakeClock, LeaseHeldError, LeaseManager, StaleLeaseError
from .retry import RetryPolicy, TransientStepError
from .sqlite_store import SqliteJournalStore, SqliteLeaseStore

Backend = Literal["file", "sqlite"]


class ChaosProfile(CheckpointModel):
    seed: int = Field(default=7, strict=True)
    trials: int = Field(default=12, ge=1, strict=True)
    workers: int = Field(default=3, ge=1, strict=True)
    backend: Literal["both", "file", "sqlite"] = "both"


class ChaosTrialResult(CheckpointModel):
    trial: int
    backend: Backend
    phase: CrashPhase
    owners: tuple[str, ...]
    crash_observed: bool
    retry_count: int
    lease_contentions: int
    duplicate_side_effects: int
    expected_stale_writes: int
    stale_writes_rejected: int
    chain_valid: bool
    head_sha256: str
    final_state_matches_oracle: bool
    valid: bool


class ChaosRunReport(CheckpointModel):
    profile: ChaosProfile
    trials: tuple[ChaosTrialResult, ...]
    valid: bool


def _trial(
    root: Path,
    index: int,
    backend: Backend,
    phase: CrashPhase,
    owners: list[str],
    value: int,
    failures: int,
    seed: int,
) -> ChaosTrialResult:
    root.mkdir()
    path = root / "journal.sqlite"
    clock = FakeClock()
    store = SqliteJournalStore if backend == "sqlite" else ExecutionJournal
    point = CrashPoint(branch_id="main", step_key="reserve", phase=phase)
    injector = CrashInjector(point)
    policy = RetryPolicy(max_attempts=failures + 1, seed=seed)
    receiver = ReceiptStore(root / "receiver.sqlite")
    service = KeyedTool("reserve", receiver.apply, receiver.lookup)
    args = {"value": value}
    attempts = 0

    def read() -> int:
        nonlocal attempts
        attempts += 1
        if attempts <= failures:
            raise TransientStepError()
        return value

    def workflow(runner: DurableAgentRunner) -> None:
        runner.run_step("read", read, {}, tool_name="read", retry_policy=policy)
        runner.run_step("reserve", service, args, kind=SideEffectKind.IDEMPOTENT_WRITE)

    stale = contentions = 0
    with ExitStack() as stack:
        manager: LeaseManager | SqliteLeaseStore
        if backend == "file":
            manager = stack.enter_context(LeaseManager(path, clock=clock))
        else:
            manager = stack.enter_context(SqliteLeaseStore(path, clock=clock))
        lease = manager.acquire("run", owners[0], 60)
        with store(path, clock=clock) as first:
            try:
                workflow(
                    DurableAgentRunner(
                        first, "run", lease=lease, injector=injector, sleep=clock.advance
                    )
                )
            except InjectedCrash:
                pass
        for owner in owners[1:]:
            if owner != lease.worker_id:
                try:
                    manager.acquire("run", owner, 60)
                except LeaseHeldError:
                    contentions += 1
            previous = lease
            clock.advance(60)
            lease = manager.acquire("run", owner, 60)
            with store(path, lease=previous, clock=clock) as zombie:
                head = zombie.head("run")
                try:
                    zombie.append("run", "main", "stale-write")
                except StaleLeaseError:
                    stale += int(
                        zombie.head("run") == head and lease.fencing_token > previous.fencing_token
                    )
        with store(path, lease=lease, clock=clock) as current:
            workflow(DurableAgentRunner(current, "run", sleep=clock.advance))
            state = current.reconstruct_state("run")
            chain = current.verify_chain("run")
        manager.release(lease)

    key = IdempotencyKey.derive("run", "main", "reserve", "reserve", args, keyed=True).value
    observed = receiver.observe()
    duplicate = sum(max(0, count - 1) for count in observed.applications.values())
    matches = (
        state == {"read": value, "reserve": {"receipt": key, "value": value}}
        and observed.applications == {key: 1}
        and observed.live == (key,)
    )
    expected = len(owners) - 1
    valid = (
        injector.fired
        and attempts == failures + 1
        and not duplicate
        and matches
        and chain.valid
        and stale >= expected
        and contentions == len(set(owners)) - 1
    )
    return ChaosTrialResult(
        trial=index,
        backend=backend,
        phase=phase,
        owners=tuple(owners),
        crash_observed=injector.fired,
        retry_count=attempts - 1,
        lease_contentions=contentions,
        duplicate_side_effects=duplicate,
        expected_stale_writes=expected,
        stale_writes_rejected=stale,
        chain_valid=chain.valid,
        head_sha256=chain.head_sha256,
        final_state_matches_oracle=matches,
        valid=valid,
    )


def run_chaos_soak(profile: ChaosProfile) -> ChaosRunReport:
    """Pair schedules across backends and exhaust each shuffled phase deck before repeating."""
    rng = random.Random(profile.seed)
    backends: tuple[Backend, ...] = (
        ("file", "sqlite") if profile.backend == "both" else (profile.backend,)
    )
    results: list[ChaosTrialResult] = []
    deck: list[CrashPhase] = []
    with TemporaryDirectory() as tmp:
        while len(results) < profile.trials:
            if not deck:
                deck = list(CrashPhase)
                rng.shuffle(deck)
            phase = deck.pop()
            owners = [f"worker-{i}" for i in range(profile.workers)]
            rng.shuffle(owners)
            if len(owners) == 1:
                owners *= 2
            value = rng.randrange(1, 1_000_000)
            failures = rng.randint(1, 2)
            seed = rng.getrandbits(32)
            for backend in backends:
                index = len(results) + 1
                results.append(
                    _trial(
                        Path(tmp) / str(index), index, backend, phase, owners, value, failures, seed
                    )
                )
                if index == profile.trials:
                    break
    return ChaosRunReport(
        profile=profile, trials=tuple(results), valid=all(r.valid for r in results)
    )
