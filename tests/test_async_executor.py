import asyncio
from contextlib import suppress

import pytest

from durable_agent_checkpoint import (
    AsyncDurableAgentRunner,
    CrashInjector,
    CrashPhase,
    CrashPoint,
    ExecutionJournal,
    IndeterminateEffect,
    InjectedCrash,
    KeyedTool,
    SideEffectKind,
    StepFailed,
    StepStatus,
    ToolReceipt,
    ToolRejected,
    export_run_otlp,
)


@pytest.mark.parametrize("phase", list(CrashPhase))
@pytest.mark.parametrize("kind", list(SideEffectKind))
@pytest.mark.parametrize("branch", ["main", "candidate"])
@pytest.mark.parametrize("async_receiver", [True, False])
def test_async_forward_crash_reopens(tmp_path, phase, kind, branch, async_receiver):
    path = tmp_path / "journal.sqlite"
    applied = {}
    lookups = []

    def put(key, args):
        assert key not in applied
        applied[key] = args["value"]
        return applied[key]

    def lookup(key):
        lookups.append(key)
        return ToolReceipt(applied[key]) if key in applied else None

    async def aput(key, args):
        await asyncio.sleep(0)
        return put(key, args)

    async def alookup(key):
        await asyncio.sleep(0)
        return lookup(key)

    tool = KeyedTool(
        "store", aput if async_receiver else put, alookup if async_receiver else lookup
    )
    point = CrashPoint(branch_id=branch, step_key="x", phase=phase)

    async def run(j, injector):
        root = AsyncDurableAgentRunner(j, "r", injector=injector)
        runner = root if branch == "main" else root.fork_branch(branch)
        result = await runner.arun_step(
            "x", tool, {"value": None}, kind=kind, compensate=lambda output: None
        )
        if branch != "main":
            await runner.acommit_branch()
        return result

    with ExecutionJournal(path) as journal, pytest.raises(InjectedCrash):
        asyncio.run(run(journal, CrashInjector(point)))
    with ExecutionJournal(path) as journal:
        assert asyncio.run(run(journal, None)) is None
        assert journal.verify_chain("r").valid
        assert journal.reconstruct_state("r") == {"x": None}
    assert len(applied) == 1
    assert len(lookups) == int(phase in (CrashPhase.AFTER_INTENT, CrashPhase.DURING_EXECUTION))


@pytest.mark.parametrize("phase", list(CrashPhase))
@pytest.mark.parametrize("child", [True, False])
@pytest.mark.parametrize(
    "kind", [SideEffectKind.IDEMPOTENT_WRITE, SideEffectKind.EXTERNAL_MUTATION]
)
def test_async_compensation_crash(tmp_path, phase, child, kind):
    path = tmp_path / "journal.sqlite"
    undos = {}

    async def undo(key, args):
        assert key not in undos
        undos[key] = args["output"]

    async def lookup(key):
        return ToolReceipt(None) if key in undos else None

    target = CrashPoint(branch_id="trial" if child else "main", step_key="@undo/x", phase=phase)
    compensator = KeyedTool("undo", undo, lookup)

    async def run(j, injector):
        root = AsyncDurableAgentRunner(j, "r", injector=injector)
        runner = root.fork_branch("trial") if child else root
        await runner.arun_step("x", lambda: 7, {}, kind=kind, compensate=compensator)
        if child:
            await root.aabandon_branch("trial")
        else:
            await root.arollback()

    with ExecutionJournal(path) as journal, pytest.raises(InjectedCrash):
        asyncio.run(run(journal, CrashInjector(target)))
    with ExecutionJournal(path) as journal:
        asyncio.run(run(journal, None))
        assert journal.verify_chain("r").valid
        assert journal.reconstruct_state("r") == {}
        assert list(undos.values()) == [7]


@pytest.mark.parametrize("kind", list(SideEffectKind))
@pytest.mark.parametrize("keyed", [True, False])
@pytest.mark.parametrize("result", [None, {"ok": False}])
def test_task_cancel_during_dispatch(tmp_path, kind, keyed, result):
    path = tmp_path / "cancel.sqlite"
    effects = []
    receipts = {}

    async def trial():
        entered = asyncio.Event()

        async def apply(key=None, args=None):
            effects.append(result)
            if key is not None:
                receipts[key] = result
            if len(effects) == 1:
                entered.set()
                await asyncio.Future()
            return result

        async def lookup(key):
            return ToolReceipt(receipts[key]) if key in receipts else None

        tool = KeyedTool("service", apply, lookup) if keyed else apply
        with ExecutionJournal(path) as j:
            runner = AsyncDurableAgentRunner(j, "r")
            task = asyncio.create_task(runner.arun_step("x", tool, {}, kind=kind))
            await entered.wait()
            with ExecutionJournal(path) as peer:
                peer.append("independent", "main", "concurrent-writer")
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert j.latest("r", "main", "x").status == StepStatus.RUNNING
        with ExecutionJournal(path) as j:
            runner = AsyncDurableAgentRunner(j, "r")
            if not keyed and kind != SideEffectKind.READ_ONLY:
                with pytest.raises(IndeterminateEffect):
                    await runner.arun_step("x", tool, {}, kind=kind)
                key = j.latest("r", "main", "x").idempotency_key
                runner.ledger.confirm_result("main", "x", idempotency_key=key, output=result)
            assert await runner.arun_step("x", tool, {}, kind=kind) == result
            assert runner.state() == {"x": result}
            assert j.verify_chain("r").valid
            spans = export_run_otlp(j, "r")["resourceSpans"][0]["scopeSpans"][0]["spans"]
            retry = any(
                {"key": "dac.category", "value": {"stringValue": "retry"}} in s["attributes"]
                for s in spans
            )
            assert retry == (keyed or kind == SideEffectKind.READ_ONLY)

    asyncio.run(trial())
    assert len(effects) == (2 if not keyed and kind == SideEffectKind.READ_ONLY else 1)


def test_cancel_during_async_lookup_leaves_original_receipt_resumable():
    async def trial():
        with ExecutionJournal() as journal:
            root = AsyncDurableAgentRunner(
                journal,
                "r",
                injector=CrashInjector(
                    CrashPoint(branch_id="main", step_key="pay", phase=CrashPhase.DURING_EXECUTION)
                ),
            )
            applied = []
            looking = asyncio.Event()

            async def apply(key, args):
                applied.append(key)
                return False

            async def lookup(key):
                looking.set()
                await asyncio.Future()

            tool = KeyedTool("pay", apply, lookup)
            with pytest.raises(InjectedCrash):
                await root.arun_step("pay", tool, {}, kind=SideEffectKind.EXTERNAL_MUTATION)
            work = asyncio.create_task(
                root.arun_step("pay", tool, {}, kind=SideEffectKind.EXTERNAL_MUTATION)
            )
            await looking.wait()
            work.cancel()
            with suppress(asyncio.CancelledError):
                await work
            tool = KeyedTool("pay", apply, lambda key: ToolReceipt(False))
            assert (
                await root.arun_step("pay", tool, {}, kind=SideEffectKind.EXTERNAL_MUTATION)
                is False
            )
            assert len(applied) == 1

    asyncio.run(trial())


def test_definitive_async_failure_awaits_reverse_compensation():
    async def trial():
        calls = []

        async def undo(output):
            await asyncio.sleep(0)
            calls.append(output)

        async def reject():
            raise ToolRejected("rejected")

        with ExecutionJournal() as journal:
            runner = AsyncDurableAgentRunner(journal, "r")
            for value in ("one", "two"):
                await runner.arun_step(
                    value,
                    lambda v: v,
                    {"v": value},
                    kind=SideEffectKind.EXTERNAL_MUTATION,
                    compensate=undo,
                )
            with pytest.raises(StepFailed):
                await runner.arun_step("reject", reject, {})
            assert calls == ["two", "one"]
            assert runner.state() == {}

    asyncio.run(trial())


def test_cancelled_plain_compensation_requires_receipt_even_after_compaction(tmp_path):
    from durable_agent_checkpoint import compact_run

    path = tmp_path / "undo.sqlite"
    released = []

    async def trial():
        entered = asyncio.Event()

        async def undo(output):
            released.append(output)
            entered.set()
            await asyncio.Future()

        with ExecutionJournal(path) as j:
            child = AsyncDurableAgentRunner(j, "r").fork_branch("trial")
            await child.arun_step(
                "seat", lambda: 5, {}, kind=SideEffectKind.EXTERNAL_MUTATION, compensate=undo
            )
            task = asyncio.create_task(child.aabandon_branch())
            await entered.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            # Pack the unreceipted undo intent into the prefix.
            snap = j.snapshot("r")
            compact_run(j, "r", snap.at_seq)
        with ExecutionJournal(path) as j:
            child = AsyncDurableAgentRunner(j, "r", "trial")
            child.register_compensation("seat", undo)
            with pytest.raises(IndeterminateEffect):
                await child.aabandon_branch()
            receipt = j.latest("r", "trial", "@undo/seat")
            child.ledger.confirm_result(
                "trial", "@undo/seat", idempotency_key=receipt.idempotency_key, output=None
            )
            await child.aabandon_branch()
            assert released == [5] and child.state() == {}
            assert j.verify_chain("r").valid

    asyncio.run(trial())
