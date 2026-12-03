import sqlite3
from contextlib import closing

import pytest

from durable_agent_checkpoint import (
    CrashInjector,
    CrashPhase,
    CrashPoint,
    DurableAgentRunner,
    ExecutionJournal,
    InjectedCrash,
    IntegrityError,
    ReplayDivergenceError,
    SideEffectKind,
    StepStatus,
    SubRunLink,
    canonical_json,
    compact_run,
    export_run_archive,
    import_run_archive,
    spawn_subrun,
    verify_subrun_tree,
)


@pytest.mark.parametrize("phase", list(CrashPhase))
@pytest.mark.parametrize("target", ["delegate", "child-work"])
def test_delegation_crash_reuses_child_and_pins_output(tmp_path, phase, target):
    path = tmp_path / "journal.sqlite"
    calls = []

    def workflow(child):
        calls.append(child.run_id)
        return child.run_step("child-work", lambda: {"child": child.run_id}, {})

    point = CrashPoint(branch_id="main", step_key=target, phase=phase)
    with ExecutionJournal(path) as j, pytest.raises(InjectedCrash):
        spawn_subrun(
            DurableAgentRunner(j, "r", injector=CrashInjector(point)), "delegate", workflow
        )
    with ExecutionJournal(path) as j:
        root = DurableAgentRunner(j, "r")
        result = spawn_subrun(root, "delegate", workflow)
        count = len(calls)
        assert spawn_subrun(root, "delegate", workflow) == result
        assert len(calls) == count and len(set(calls)) == 1
        child = result["child"]
        assert root.state() == {"delegate": result}
        tree = verify_subrun_tree(j, "r")
        assert tree.valid and tree.runs == ("r", child)
        assert tree.links[0].child_run_id == child
        receipt = j.latest("r", "main", "@receipt/delegate")
        assert receipt.output["output_sha256"] == j.latest(child, "main", "@result").output_sha256
        assert len([e for e in j.entries(child) if e.step_key == "@result"]) == 1
        if target == "delegate":
            assert count == 1


def test_multilevel_archive_restores_tree_and_allows_compacted_replay(tmp_path):
    with ExecutionJournal() as source, ExecutionJournal() as target:
        parent = DurableAgentRunner(source, "root")

        def child(r):
            return spawn_subrun(r, "grand", lambda g: g.run_step("v", list, {}))

        root_result = spawn_subrun(parent, "d", child, child_idempotency_key="receiver-v1")
        tree = verify_subrun_tree(source, "root")
        assert tree.valid and len(tree.runs) == 3
        for run in tree.runs:
            compact_run(source, run, source.head(run)[0])
        path = tmp_path / "tree.jsonl"
        manifest = export_run_archive(source, "root", path)
        assert import_run_archive(target, path) == manifest
        assert verify_subrun_tree(target, "root") == tree
        assert (
            spawn_subrun(
                DurableAgentRunner(target, "root"),
                "d",
                lambda r: pytest.fail("duplicate child"),
                child_idempotency_key="receiver-v1",
            )
            == root_result
        )
        with pytest.raises(ReplayDivergenceError):
            spawn_subrun(parent, "d", child, child_idempotency_key="changed")


def test_replay_checks_child_integrity_even_after_parent_commit(tmp_path):
    path = tmp_path / "run.sqlite"
    with ExecutionJournal(path) as j:
        spawn_subrun(DurableAgentRunner(j, "root"), "d", lambda r: 42, child_run_id="child")
    with closing(sqlite3.connect(path)) as db, db:
        db.execute(
            "UPDATE entries SET output_json='43' WHERE run_id='child' AND step_key='@result'"
        )
    with ExecutionJournal(path) as j:
        assert not verify_subrun_tree(j, "root").valid
        with pytest.raises(IntegrityError):
            spawn_subrun(DurableAgentRunner(j, "root"), "d", lambda r: 43, child_run_id="child")


@pytest.mark.parametrize(
    "fault",
    [
        "cycle",
        "dangling",
        "incorrect-origin",
        "orphan-receipt",
        "inconsistent-receipt",
        "uncompensated",
    ],
)
def test_tree_detects_semantic_fault_with_intact_hash_chains(fault):
    with ExecutionJournal() as j:
        j.start("a")

        def link(parent, child):
            edge = SubRunLink(
                parent_run_id=parent,
                parent_branch_id="main",
                parent_step_key="d",
                child_run_id=child,
                child_idempotency_key="k",
            )
            j.append(parent, "main", "@subrun/d", output_json=canonical_json(edge.model_dump()))
            return edge

        if fault == "orphan-receipt":
            j.append("a", "main", "@receipt/d", output_json="null")
        else:
            edge = link("a", "b")
            if fault != "dangling":
                origin = (
                    edge.model_copy(update={"parent_run_id": "wrong"})
                    if fault == "incorrect-origin"
                    else edge
                )
                j.append("b", "main", "@parent", output_json=canonical_json(origin.model_dump()))
                if fault == "cycle":
                    back = link("b", "a")
                    j.append("a", "main", "@parent", output_json=canonical_json(back.model_dump()))
                if fault == "inconsistent-receipt":
                    j.append("b", "main", "@result", output_json="true")
                    j.append("a", "main", "@receipt/d", output_json="false")
                if fault == "uncompensated":
                    j.append(
                        "b", "main", "paid", kind=SideEffectKind.EXTERNAL_MUTATION, output_json="1"
                    )
                    j.append("b", "main", "failed", status=StepStatus.FAILED)
        assert j.verify_chain("a").valid
        tree = verify_subrun_tree(j, "a")
        assert not tree.valid and tree.errors
