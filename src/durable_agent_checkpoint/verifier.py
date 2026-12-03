"""Enumerate single-crash schedules using a new journal and independent receiver for each."""

from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

from ._core import CheckpointError, CheckpointModel, SideEffectKind, StepStatus, sha256_canonical
from .executor import DurableAgentRunner
from .idempotency import CrashInjector, CrashPoint, InjectedCrash
from .journal import ExecutionJournal


class VerificationError(CheckpointError):
    pass


class EffectAudit(CheckpointModel):
    """Receiver observations: physical applications per key and currently live forward keys."""

    applications: dict[str, int]
    live: tuple[str, ...]


@dataclass(frozen=True)
class VerificationCase:
    workflow: Callable[[DurableAgentRunner], object]
    observe: Callable[[], EffectAudit]


class RecoveryRow(CheckpointModel):
    crash: CrashPoint | None
    state_sha256: str
    output_sha256: str
    effects_sha256: str
    head_sha256: str
    chain_valid: bool
    applications: int
    live_effects: int
    replay_hits: int
    dispatches: int


class VerificationReport(CheckpointModel):
    baseline: RecoveryRow
    recoveries: tuple[RecoveryRow, ...]


class RecoveryVerifier:
    """The factory reopens the same receiver directory after a crash."""

    def __init__(self, run_id: str = "verification"):
        self.run_id = run_id

    def _trial(
        self, directory: Path, factory: Callable[[Path], VerificationCase], injector: CrashInjector
    ) -> RecoveryRow:
        path = directory / "journal.sqlite"
        replay = dispatches = 0
        resumed = False
        while True:
            case = factory(directory)
            with ExecutionJournal(path) as journal:
                runner = DurableAgentRunner(journal, self.run_id, injector=injector)
                try:
                    result = case.workflow(runner)
                except InjectedCrash:
                    if not injector.fired or resumed:
                        raise
                    resumed = True
                    replay += runner.ledger.counts.replay_hits
                    dispatches += runner.ledger.counts.fresh_executions
                    continue
                if injector.target is not None and not injector.fired:
                    raise VerificationError("target crash point was unreachable")
                if injector.fired and not resumed:
                    raise VerificationError("workflow swallowed the injected crash")
                chain = journal.verify_chain(self.run_id)
                if not chain.valid:
                    raise VerificationError(f"invalid journal at {chain.at_seq}")
                rows = journal.entries(self.run_id)
                final_status = {(e.branch_id, e.step_key): e.status for e in rows}
                if any(
                    s in (StepStatus.PENDING, StepStatus.RUNNING) for s in final_status.values()
                ):
                    raise VerificationError("workflow returned with an unresolved call")
                mutations = [
                    e
                    for e in rows
                    if e.kind != SideEffectKind.READ_ONLY
                    and e.status in (StepStatus.COMMITTED, StepStatus.COMPENSATED)
                ]
                expected = {e.idempotency_key: 1 for e in mutations}
                observed = case.observe()
                if len(expected) != len(mutations) or observed.applications != expected:
                    raise VerificationError(
                        "receiver application counts disagree with committed calls"
                    )
                refs = journal.references(self.run_id, "main")
                visible = set(refs.values())
                live = sorted(e.idempotency_key for e in mutations if e.seq in visible)
                if live != sorted(observed.live):
                    raise VerificationError("receiver live effects disagree with main branch")
                branches = {e.branch_id for e in rows if e.step_key == "@fork"}
                for branch in branches:
                    end = journal.latest(self.run_id, branch, "@closed")
                    if end is None:
                        raise VerificationError("speculative branch still open")
                    if end.output == "abandoned":
                        fork = journal.latest(self.run_id, branch, "@fork")
                        assert fork is not None
                        if journal.references(self.run_id, branch) != fork.output["refs"]:
                            raise VerificationError("abandoned branch retained local steps")
                        if any(e.branch_id == branch and e.seq in visible for e in rows):
                            raise VerificationError("abandoned commit visible on main")
                return RecoveryRow(
                    crash=injector.target,
                    state_sha256=sha256_canonical(runner.state()),
                    effects_sha256=sha256_canonical([observed.applications, sorted(live)]),
                    output_sha256=sha256_canonical(result),
                    head_sha256=chain.head_sha256,
                    chain_valid=True,
                    applications=sum(observed.applications.values()),
                    live_effects=len(live),
                    replay_hits=replay + runner.ledger.counts.replay_hits,
                    dispatches=dispatches + runner.ledger.counts.fresh_executions,
                )

    def verify(self, factory: Callable[[Path], VerificationCase]) -> VerificationReport:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            baseline_dir = root / "baseline"
            baseline_dir.mkdir()
            trace = CrashInjector()
            base = self._trial(baseline_dir, factory, trace)
            recovered = []
            for index, point in enumerate(dict.fromkeys(trace.seen)):
                directory = root / str(index)
                directory.mkdir()
                row = self._trial(directory, factory, CrashInjector(point))
                if (row.state_sha256, row.output_sha256, row.effects_sha256) != (
                    base.state_sha256,
                    base.output_sha256,
                    base.effects_sha256,
                ):
                    raise VerificationError(f"crash changed final outcome: {point}")
                recovered.append(row)
        return VerificationReport(baseline=base, recoveries=tuple(recovered))
