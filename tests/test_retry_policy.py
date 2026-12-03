import asyncio
import hashlib
import json
from itertools import pairwise
from xml.etree import ElementTree

import pytest

from durable_agent_checkpoint import (
    AsyncDurableAgentRunner,
    DurableAgentRunner,
    ExecutionJournal,
    FakeClock,
    IndeterminateEffect,
    KeyedTool,
    LeaseManager,
    ReplayDivergenceError,
    RetryAttempt,
    RetryExhaustedError,
    RetryPolicy,
    SideEffectKind,
    StaleLeaseError,
    StepFailed,
    ToolReceipt,
    ToolRejected,
    TransientStepError,
    canonical_json,
    compact_run,
    export_run_archive,
    import_run_archive,
    write_schema_bundle,
)
from durable_agent_checkpoint._benchmark import V1_SHA256, run_benchmarks
from durable_agent_checkpoint.html_report import render_report


def execute(runner, tool, kind):
    kwargs = {"kind": kind, "tool_name": "service"}
    if isinstance(runner, AsyncDurableAgentRunner):
        return asyncio.run(runner.arun_step("step", tool, {}, **kwargs))
    return runner.run_step("step", tool, {}, **kwargs)


def attempts(journal):
    return [
        RetryAttempt.model_validate(e.output)
        for e in journal.entries("r")
        if e.step_key == "@retry/step"
    ]


@pytest.mark.parametrize("runner_type", [DurableAgentRunner, AsyncDurableAgentRunner])
@pytest.mark.parametrize("kind", list(SideEffectKind))
@pytest.mark.parametrize("keyed", [False, True])
@pytest.mark.parametrize(
    "exception",
    [ToolRejected, ReplayDivergenceError, IndeterminateEffect, TransientStepError, OSError],
)
def test_dispatch_error_matrix(runner_type, kind, keyed, exception):
    clock = FakeClock()
    policy = RetryPolicy(max_attempts=2, retryable_exceptions=(Exception,))
    with ExecutionJournal(clock=clock) as j:
        r = runner_type(j, "r", retry_policy=policy, sleep=clock.advance)
        calls = []

        def fail(*args):
            calls.append(args)
            raise exception("receiver failure")

        retryable = exception in (TransientStepError, OSError)
        safe = keyed or kind == SideEffectKind.READ_ONLY
        if exception is ToolRejected:
            expected = StepFailed
        elif retryable:
            expected = RetryExhaustedError if safe else IndeterminateEffect
        else:
            expected = exception
        with pytest.raises(expected):
            execute(r, KeyedTool("service", fail) if keyed else fail, kind)
        count = 2 if retryable and safe else 1
        assert len(calls) == count and clock() == count - 1
        if keyed:
            assert len({args[0] for args in calls}) == 1
        starts = [a.attempt for a in attempts(j) if a.error_code is None]
        assert starts == list(range(1, count + 1)) and j.verify_chain("r").valid


@pytest.mark.parametrize("runner_type", [DurableAgentRunner, AsyncDurableAgentRunner])
@pytest.mark.parametrize("budget", [1, 2, 4])
@pytest.mark.parametrize("success_at", [1, 2, 4, 5])
@pytest.mark.parametrize("seed", [None, 73])
def test_budget_backoff_cap_and_idempotent_replay(runner_type, budget, success_at, seed):
    policy = RetryPolicy(
        max_attempts=budget, initial_delay_seconds=1, max_delay_seconds=3, seed=seed
    )
    clock = FakeClock()
    timestamps = []

    def read():
        timestamps.append(clock())
        if len(timestamps) < success_at:
            raise TransientStepError()
        return {"ok": True}

    with ExecutionJournal(clock=clock) as j:
        r = runner_type(j, "r", retry_policy=policy, sleep=clock.advance)
        for _ in range(2):
            if success_at <= budget:
                assert execute(r, read, SideEffectKind.READ_ONLY) == {"ok": True}
            else:
                with pytest.raises(RetryExhaustedError):
                    execute(r, read, SideEffectKind.READ_ONLY)
        count = min(success_at, budget)
        assert len(timestamps) == count
        start = [a for a in attempts(j) if a.error_code is None]
        assert [a.started_at for a in start] == timestamps
        for i, (t, u) in enumerate(pairwise(timestamps), start=1):
            delay = u - t
            limit = min(2 ** (i - 1), 3)
            assert delay == pytest.approx(policy.delay_for(i))
            if seed is None:
                assert delay == limit
            else:
                assert limit / 2 <= delay <= limit
        assert j.verify_chain("r").valid


def test_remaining_backoff_and_budget_survive_archive_restore(tmp_path):
    clock = FakeClock(10)
    policy = RetryPolicy(max_attempts=2, initial_delay_seconds=4)

    def interrupt(delay):
        assert delay == 4
        clock.advance(1)
        raise KeyboardInterrupt

    def unavailable():
        raise TransientStepError()

    archive = tmp_path / "retry.jsonl"
    with ExecutionJournal(clock=clock) as j:
        runner = DurableAgentRunner(j, "r", retry_policy=policy, sleep=interrupt)
        with pytest.raises(KeyboardInterrupt):
            execute(runner, unavailable, SideEffectKind.READ_ONLY)
        compact_run(j, "r", j.head("r")[0])
        export_run_archive(j, "r", archive)
    with ExecutionJournal(clock=clock) as j:
        import_run_archive(j, archive)
        head = j.head("r")
        for changed in (None, RetryPolicy(max_attempts=9)):
            with pytest.raises(ReplayDivergenceError):
                execute(
                    DurableAgentRunner(j, "r", retry_policy=changed),
                    unavailable,
                    SideEffectKind.READ_ONLY,
                )
            assert head == j.head("r")
        r = DurableAgentRunner(j, "r", retry_policy=policy, sleep=clock.advance)
        with pytest.raises(RetryExhaustedError):
            execute(r, unavailable, SideEffectKind.READ_ONLY)
        assert clock() == 14
        assert [(a.attempt, a.started_at) for a in attempts(j) if a.error_code is None] == [
            (1, 10),
            (2, 14),
        ]


def test_keyed_timeout_reconciles_before_another_apply():
    clock = FakeClock()
    receipts = {}

    async def apply(key, args):
        assert key not in receipts
        receipts[key] = ToolReceipt(None)
        raise TimeoutError()

    async def lookup(key):
        return receipts.get(key)

    async def sleep(delay):
        await asyncio.sleep(0)
        clock.advance(delay)

    with ExecutionJournal(clock=clock) as j:
        runner = AsyncDurableAgentRunner(j, "r", sleep=sleep)
        tool = KeyedTool("service", apply, lookup)
        policy = RetryPolicy(retryable_exceptions=(TimeoutError,))
        assert (
            asyncio.run(
                runner.arun_step(
                    "step", tool, {}, kind=SideEffectKind.IDEMPOTENT_WRITE, retry_policy=policy
                )
            )
            is None
        )
        assert (len(receipts), runner.ledger.counts.replay_hits, clock()) == (1, 1, 1)


def test_worker_fenced_during_backoff():
    clock = FakeClock()
    with ExecutionJournal(clock=clock) as j:
        manager = LeaseManager(j)
        lease = manager.acquire("r", "a", 1)

        def takeover(delay):
            clock.advance(delay)
            manager.acquire("r", "b", 5)

        r = DurableAgentRunner(j, "r", lease=lease, retry_policy=RetryPolicy(), sleep=takeover)

        def fail():
            raise TransientStepError()

        with pytest.raises(StaleLeaseError):
            execute(r, fail, SideEffectKind.READ_ONLY)
        assert r.ledger.counts.fresh_executions == 1 and len(attempts(j)) == 2


def test_final_interrupted_attempt_reconciles_without_spending_more_budget():
    receipts = {}
    policy = RetryPolicy(max_attempts=1)

    async def apply(key, args):
        receipts[key] = ToolReceipt(17)
        raise asyncio.CancelledError()

    with ExecutionJournal(clock=FakeClock()) as j:
        r = AsyncDurableAgentRunner(j, "r", retry_policy=policy)
        tool = KeyedTool("service", apply, receipts.get)
        with pytest.raises(asyncio.CancelledError):
            execute(r, tool, SideEffectKind.EXTERNAL_MUTATION)
        assert execute(r, tool, SideEffectKind.EXTERNAL_MUTATION) == 17
        assert r.ledger.counts.fresh_executions == 1 and len(attempts(j)) == 1


def test_late_failure_cannot_rewind_concurrent_attempt_budget():
    async def interleave(j):
        entered = asyncio.Event()
        finish = asyncio.Event()
        calls = []

        async def read():
            calls.append(len(calls) + 1)
            if len(calls) == 1:
                entered.set()
                await finish.wait()
                raise TransientStepError()
            if len(calls) == 2:
                raise TransientStepError()
            return 8

        r = AsyncDurableAgentRunner(j, "r", retry_policy=RetryPolicy(initial_delay_seconds=0))
        late = asyncio.create_task(r.arun_step("step", read, {}))
        await entered.wait()
        try:
            assert await r.arun_step("step", read, {}) == 8
        finally:
            finish.set()
        assert await late == 8 and len(calls) == 3

    with ExecutionJournal(clock=FakeClock()) as j:
        asyncio.run(interleave(j))
        assert [a.attempt for a in attempts(j)] == [1, 2, 2, 3]
        assert j.verify_chain("r").valid


def test_unlisted_error_stops_and_seeded_jitter_is_local():
    with ExecutionJournal(clock=FakeClock()) as j:
        r = DurableAgentRunner(
            j, "r", retry_policy=RetryPolicy(), sleep=lambda _: pytest.fail("slept")
        )
        with pytest.raises(StepFailed):
            r.run_step("step", lambda: 1 / 0, {})
        assert len(attempts(j)) == 1
    policies = [RetryPolicy(seed=seed) for seed in (0, 1, 0)]
    schedules = [[p.delay_for(i) for i in range(1, 7)] for p in policies]
    assert schedules[0] == schedules[2] and schedules[1] != schedules[2]
    assert RetryPolicy().delay_for(10000) == 60


@pytest.mark.parametrize("exception", [ReplayDivergenceError, IndeterminateEffect, ValueError])
def test_permanent_write_failure_survives_restart(tmp_path, exception):
    path = tmp_path / "retry.sqlite"
    calls = []

    def fail(key, args):
        calls.append(key)
        raise exception()

    for _ in range(2):
        with ExecutionJournal(path, clock=FakeClock()) as j:
            r = DurableAgentRunner(
                j, "r", retry_policy=RetryPolicy(), sleep=lambda _: pytest.fail("slept")
            )
            with pytest.raises(
                ReplayDivergenceError if exception is ReplayDivergenceError else IndeterminateEffect
            ):
                execute(r, KeyedTool("service", fail), SideEffectKind.IDEMPOTENT_WRITE)
    assert len(calls) == 1


@pytest.mark.parametrize(
    "field,value",
    [
        ("max_attempts", 0),
        ("max_attempts", True),
        ("initial_delay_seconds", -1),
        ("initial_delay_seconds", float("nan")),
        ("max_delay_seconds", float("inf")),
        ("backoff_multiplier", 0.5),
        ("retryable_exceptions", (BaseException,)),
    ],
)
def test_invalid_policy(field, value):
    with pytest.raises(ValueError):
        RetryPolicy(**{field: value})


def test_v1_schemas_and_ten_scenario_report(tmp_path):
    index = write_schema_bundle(tmp_path)
    assert (
        len(index) == 8 and {"WorkerLease.schema.json", "RetryPolicy.schema.json"} <= index.keys()
    )
    assert (tmp_path / "index.json").read_bytes() == (canonical_json(index) + "\n").encode()
    for name, digest in index.items():
        assert hashlib.sha256((tmp_path / name).read_bytes()).hexdigest() == digest
    policy = RetryPolicy(retryable_exceptions=(TransientStepError, TimeoutError))
    assert RetryPolicy.model_validate(json.loads(policy.model_dump_json())) == policy
    report = run_benchmarks(include_v1=True)
    assert len(report["scenarios"]) == 10 and report["sha256"] == V1_SHA256
    html = render_report(report)
    assert "<script" not in html and "://" not in html
    assert html.count("<svg") == 10
    for fragment in html.split("<svg")[1:]:
        ElementTree.fromstring("<svg" + fragment.split("</svg>")[0] + "</svg>")
