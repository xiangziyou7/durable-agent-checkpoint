from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from durable_agent_checkpoint import (
    BranchConflict,
    CrashInjector,
    CrashPhase,
    CrashPoint,
    DurableAgentRunner,
    ExecutionJournal,
    IndeterminateEffect,
    InjectedCrash,
    KeyedTool,
    ReplayDivergenceError,
    SideEffectKind,
    StepStatus,
    ToolReceipt,
    canonical_json,
)


@pytest.mark.parametrize("kind", list(SideEffectKind))
@pytest.mark.parametrize("branch", ["main", "trial"])
@pytest.mark.parametrize("result", [None, False, {"z": [2, 3], "a": "水"}, []])
@pytest.mark.parametrize("phase", list(CrashPhase))
def test_reopen_at_each_boundary(tmp_path, phase, kind, branch, result):
    path = tmp_path / "workflow.sqlite"
    receipts = {}
    invocations = []

    def apply(key, args):
        invocations.append(key)
        assert args == {"payload": "request"}
        receipts.setdefault(key, result)
        return receipts[key]

    tool = KeyedTool("save", apply, lambda k: ToolReceipt(receipts[k]) if k in receipts else None)
    point = CrashPoint(branch_id=branch, step_key="s", phase=phase)

    def execute(j, injector):
        root = DurableAgentRunner(j, "r", injector=injector)
        r = root if branch == "main" else root.fork_branch(branch)
        output = r.run_step(
            "s", tool, {"payload": "request"}, kind=kind, compensate=lambda output: None
        )
        return r, output

    with ExecutionJournal(path) as journal, pytest.raises(InjectedCrash):
        execute(journal, CrashInjector(point))
    with ExecutionJournal(path) as journal:
        runner, output = execute(journal, CrashInjector())
        assert canonical_json(output) == canonical_json(result)
        assert len(receipts) == len(invocations) == 1
        if phase in (
            CrashPhase.DURING_EXECUTION,
            CrashPhase.BEFORE_COMMIT,
            CrashPhase.AFTER_COMMIT,
        ):
            assert runner.ledger.counts.replay_hits == 1
        assert runner.state() == {"s": result}
        assert journal.verify_chain("r").valid
        assert (
            len(
                [
                    e
                    for e in journal.entries("r", branch)
                    if e.step_key == "s" and e.status == StepStatus.COMMITTED
                ]
            )
            == 1
        )
        assert journal.reconstruct_state("r") == ({"s": result} if branch == "main" else {})


@pytest.mark.parametrize("phase", list(CrashPhase))
@pytest.mark.parametrize(
    "kind", [SideEffectKind.IDEMPOTENT_WRITE, SideEffectKind.EXTERNAL_MUTATION]
)
def test_opaque_write_never_redispatched(tmp_path, kind, phase):
    path = tmp_path / "opaque.sqlite"
    calls = []

    def fn():
        calls.append(True)

    point = CrashPoint(branch_id="main", step_key="opaque", phase=phase)
    with ExecutionJournal(path) as j, pytest.raises(InjectedCrash):
        DurableAgentRunner(j, "r", injector=CrashInjector(point)).run_step(
            "opaque", fn, {}, kind=kind
        )
    with ExecutionJournal(path) as j:
        r = DurableAgentRunner(j, "r")
        if phase in (CrashPhase.AFTER_INTENT, CrashPhase.DURING_EXECUTION):
            with pytest.raises(IndeterminateEffect):
                r.run_step("opaque", fn, {}, kind=kind)
            assert len(calls) == int(phase == CrashPhase.DURING_EXECUTION)
        else:
            assert r.run_step("opaque", fn, {}, kind=kind) is None
            assert len(calls) == 1
        assert j.verify_chain("r").valid


@pytest.mark.parametrize("kind", list(SideEffectKind))
@pytest.mark.parametrize("inherited", [True, False])
@pytest.mark.parametrize("change", ["value", "shape", "type", "name", "kind"])
def test_divergence_before_dispatch(kind, inherited, change):
    with ExecutionJournal() as j:
        r = DurableAgentRunner(j, "r")
        args = {"n": 1}
        r.run_step("k", lambda **kw: kw, args, kind=kind, tool_name="v1")
        if inherited:
            r = r.fork_branch("test")
        args = {"value": {"n": 2}, "shape": {"n": [1]}, "type": {"n": 1.0}}.get(change, args)
        new_kind = next(k for k in SideEffectKind if k != kind) if change == "kind" else kind
        before = j.head("r")
        with pytest.raises(ReplayDivergenceError):
            r.run_step(
                "k",
                lambda **kw: pytest.fail("unexpected call"),
                args,
                kind=new_kind,
                tool_name="v2" if change == "name" else "v1",
            )
        assert before == j.head("r")


def test_input_and_replayed_result_are_detached():
    def mutate(items):
        items.append(2)
        return items

    with ExecutionJournal() as j:
        r = DurableAgentRunner(j, "r")
        args = {"items": [1]}
        r.run_step("k", mutate, args).append(3)
        assert args == {"items": [1]}
        assert r.run_step("k", mutate, args) == [1, 2]


def test_outer_transaction_cannot_erase_dispatch_intent():
    with ExecutionJournal() as j:
        r = DurableAgentRunner(j, "r")
        with j.transaction(), pytest.raises(RuntimeError, match="independent durable"):
            r.run_step("k", lambda: pytest.fail(), {})
        assert j.entries("r") == []


def test_ambiguous_plain_write_cannot_be_reclassified_as_recoverable():
    effects = []
    target = CrashPoint(branch_id="main", step_key="write", phase=CrashPhase.DURING_EXECUTION)
    kind = SideEffectKind.EXTERNAL_MUTATION
    with ExecutionJournal() as j:
        r = DurableAgentRunner(j, "r", injector=CrashInjector(target))
        with pytest.raises(InjectedCrash):
            r.run_step("write", lambda: effects.append(1), {}, kind=kind, tool_name="delivery")
        changed = KeyedTool("delivery", lambda key, args: effects.append(2))
        with pytest.raises(ReplayDivergenceError):
            DurableAgentRunner(j, "r").run_step("write", changed, {}, kind=kind)
        assert effects == [1]


def test_confirmed_external_receipt_resumes_opaque_callback_once():
    applied = []

    def transfer():
        applied.append("receipt")
        return {"amount": 7}

    with ExecutionJournal() as j:
        target = CrashPoint(branch_id="main", step_key="pay", phase=CrashPhase.DURING_EXECUTION)
        r = DurableAgentRunner(j, "r", injector=CrashInjector(target))
        with pytest.raises(InjectedCrash):
            r.run_step("pay", transfer, {}, kind=SideEffectKind.EXTERNAL_MUTATION)
        key = j.latest("r", "main", "pay").idempotency_key
        with pytest.raises(ReplayDivergenceError):
            r.ledger.confirm_result("main", "pay", idempotency_key="wrong", output={"amount": 7})
        r.ledger.confirm_result("main", "pay", idempotency_key=key, output={"amount": 7})
        r.ledger.confirm_result("main", "pay", idempotency_key=key, output={"amount": 7})
        with pytest.raises(ReplayDivergenceError):
            r.ledger.confirm_result("main", "pay", idempotency_key=key, output={"amount": 9})
        assert r.run_step("pay", transfer, {}, kind=SideEffectKind.EXTERNAL_MUTATION) == {
            "amount": 7
        }
        assert applied == ["receipt"]
        assert j.verify_chain("r").valid


def test_competing_worker_and_rollback_cannot_steal_opaque_claim(tmp_path):
    path = tmp_path / "workers.sqlite"
    started, finish = Event(), Event()

    def slow():
        started.set()
        assert finish.wait(10)
        return 5

    def invoke():
        with ExecutionJournal(path) as j:
            return DurableAgentRunner(j, "r").run_step(
                "k", slow, {}, kind=SideEffectKind.EXTERNAL_MUTATION
            )

    with ThreadPoolExecutor(max_workers=1) as pool:
        work = pool.submit(invoke)
        try:
            assert started.wait(10)
            with pytest.raises(IndeterminateEffect):
                invoke()
            with ExecutionJournal(path) as j:
                r = DurableAgentRunner(j, "r")
                with pytest.raises(IndeterminateEffect):
                    r.rollback()
                with pytest.raises(BranchConflict):
                    r.fork_branch("bad")
        finally:
            finish.set()
        assert work.result() == 5
    assert invoke() == 5
