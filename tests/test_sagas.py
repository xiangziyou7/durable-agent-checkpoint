import pytest

from durable_agent_checkpoint import (
    BranchConflict,
    CheckpointError,
    DurableAgentRunner,
    ExecutionJournal,
    SideEffectKind,
    StepFailed,
    StepStatus,
    ToolRejected,
)

WRITE = SideEffectKind.EXTERNAL_MUTATION


def test_definitive_failure_automatically_unwinds_and_remains_terminal():
    calls = []

    def reserve(value):
        calls.append(value)
        return value

    def release(output):
        calls.append(-output)

    def reject():
        raise ToolRejected("out of stock")

    with ExecutionJournal() as j:
        r = DurableAgentRunner(j, "run")
        for n in (3, 5, 9):
            r.run_step(str(n), reserve, {"value": n}, kind=WRITE, compensate=release)
        for _ in range(2):
            with pytest.raises(StepFailed):
                r.run_step("reject", reject, {}, kind=WRITE)
        assert r.state() == {}
        assert calls == [3, 5, 9, -9, -5, -3]
        assert len([e for e in j.entries("run") if e.status == StepStatus.FAILED]) == 1


def test_nested_promotions_transfer_compensation_ownership():
    removed = []
    with ExecutionJournal() as j:
        root = DurableAgentRunner(j, "r")
        child = root.fork_branch("child")
        grandchild = child.fork_branch("grandchild")
        grandchild.run_step(
            "external", lambda: 3, {}, kind=WRITE, compensate=lambda output: removed.append(output)
        )
        with pytest.raises(BranchConflict):
            child.commit_branch()
        with pytest.raises(BranchConflict):
            root.rollback()
        grandchild.commit_branch()
        child.commit_branch()
        assert root.state() == {"external": 3}
        root.rollback()
        root.rollback()
        assert removed == [3]
        assert root.state() == {}


def test_historical_fork_conflict_preserves_both_views():
    with ExecutionJournal() as j:
        r = DurableAgentRunner(j, "r")
        r.run_step("one", lambda: 1, {})
        pivot = j.head("r")[0]
        r.run_step("two", lambda: 2, {})
        child = r.fork_branch("old", pivot)
        assert child.state() == {"one": 1}
        child.run_step("three", lambda: 3, {})
        with pytest.raises(BranchConflict):
            r.commit_branch("old")
        r.abandon_branch("old")
        assert child.state() == {"one": 1}
        assert r.state() == {"one": 1, "two": 2}
        with pytest.raises(BranchConflict):
            r.commit_branch("old")


def test_compensator_reregistration_after_restart(tmp_path):
    path = tmp_path / "saga.sqlite"
    with ExecutionJournal(path) as j:
        DurableAgentRunner(j, "r").run_step("write", lambda: {"receipt": 1}, {}, kind=WRITE)
    undone = []
    with ExecutionJournal(path) as j:
        r = DurableAgentRunner(j, "r")
        with pytest.raises(CheckpointError, match="register compensator"):
            r.rollback()
        with pytest.raises(BranchConflict):
            r.run_step("later", lambda: 8, {})
        r.register_compensation("write", lambda output: undone.append(output))
        r.rollback()
        assert undone == [{"receipt": 1}]


def test_speculative_mutation_requires_reversible_contract():
    with ExecutionJournal() as j:
        child = DurableAgentRunner(j, "r").fork_branch("trial")
        with pytest.raises(BranchConflict):
            child.run_step("write", lambda: pytest.fail(), {}, kind=WRITE)
        assert child.state() == {}


@pytest.mark.parametrize("key", ["", "@rollback", "@undo/step", "@fork", "@closed"])
def test_control_namespace_is_reserved(key):
    with ExecutionJournal() as j, pytest.raises(ValueError):
        DurableAgentRunner(j, "r").run_step(key, lambda: pytest.fail(), {})
