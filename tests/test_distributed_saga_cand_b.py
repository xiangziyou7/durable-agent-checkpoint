"""Public API recovery and integrity checks, including out-of-band SQLite damage."""

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier
from typing import Any

import pytest

from durable_agent_checkpoint import IntegrityError
from durable_agent_checkpoint.distributed_saga_coordinator import (
    DistributedSagaCoordinator,
    SagaCrashInjected,
    SagaHandlers,
    SagaLogEntry,
    SagaReceipt,
    SagaStepSpec,
    verify_saga_receipt,
)


def digest(fields: dict[str, Any], omit: str) -> str:
    covered = {k: v for k, v in fields.items() if k != omit}
    encoded = json.dumps(
        covered, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    )
    return hashlib.sha256(encoded.encode()).hexdigest()


def check_wire(receipt: SagaReceipt) -> None:
    previous = "0" * 64
    for seq, entry in enumerate(receipt.log_entries, 1):
        assert (entry.saga_id, entry.seq, entry.prev_hash) == (receipt.saga_id, seq, previous)
        assert entry.entry_hash == digest(entry.model_dump(mode="json"), "entry_hash")
        previous = entry.entry_hash
    assert receipt.chain_head_hash == previous
    assert receipt.receipt_hash == digest(receipt.model_dump(mode="json"), "receipt_hash")
    assert verify_saga_receipt(receipt)


def step(key: str, service: str = "svc", retries: int = 3) -> SagaStepSpec:
    return SagaStepSpec(
        step_id=key,
        service=service,
        payload={"key": key},
        idempotency_key=f"key/{key}",
        max_compensation_retries=retries,
    )


def plan() -> list[SagaStepSpec]:
    return [step("z"), step("m", retries=2), step("a"), step("stop"), step("later")]


class Service:
    def __init__(self, failures: dict[str, int] | None = None) -> None:
        self.executed: list[str] = []
        self.undone: list[str] = []
        self.received: list[Any] = []
        self.failures = dict(failures or {})

    def execute(self, spec: SagaStepSpec) -> Any:
        self.executed.append(spec.step_id)
        if spec.step_id == "stop":
            raise RuntimeError("forward rejected")
        return {"receipt": [spec.idempotency_key, None, False, 1.25], "payload": spec.payload}

    def compensate(self, spec: SagaStepSpec, result: Any) -> Any:
        self.undone.append(spec.step_id)
        self.received.append(result)
        if self.failures.get(spec.step_id, 0) > 0:
            self.failures[spec.step_id] -= 1
            raise RuntimeError(f"cannot undo {spec.step_id}")
        return {"released": spec.step_id}

    def handlers(self) -> dict[str, SagaHandlers]:
        return {"svc": SagaHandlers(self.execute, self.compensate)}


@pytest.fixture
def path(tmp_path: Path) -> Path:
    return tmp_path / "sagas.sqlite"


@pytest.fixture
def exhausted(path: Path) -> SagaReceipt:
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", plan())
        return c.run_saga("r", Service({"m": 2}).handlers())


@pytest.fixture
def success(path: Path) -> SagaReceipt:
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", [step("z"), step("a")])
        return c.run_saga("r", Service().handlers())


def after(
    event: str, key: str | None = None, attempt: int = 1
) -> Callable[[str, str | None, int], bool]:
    return lambda e, k, n: (e, k, n) == (event, key, attempt)


@pytest.mark.parametrize("field", ["step_id", "service", "idempotency_key"])
def test_names_are_stripped(field: str) -> None:
    fields = step("x").model_dump()
    fields[field] = " \t Δ name\n"
    assert getattr(SagaStepSpec.model_validate(fields), field) == "Δ name"


@pytest.mark.parametrize("field", ["step_id", "service", "idempotency_key"])
@pytest.mark.parametrize("bad", ["", " \t\r\n", None])
def test_invalid_name(field: str, bad: Any) -> None:
    with pytest.raises(ValueError):
        SagaStepSpec.model_validate({**step("x").model_dump(), field: bad})


@pytest.mark.parametrize("bad", [True, False, "1", 1.0, 1.5, 0, -2, None])
def test_strict_retry_limit(bad: Any) -> None:
    with pytest.raises(ValueError):
        SagaStepSpec.model_validate({**step("x").model_dump(), "max_compensation_retries": bad})


def test_default_retry_limit() -> None:
    assert (
        SagaStepSpec(
            step_id="x", service="x", idempotency_key="x", payload={}
        ).max_compensation_retries
        == 3
    )


@pytest.mark.parametrize("field", ["seq", "attempt"])
@pytest.mark.parametrize("bad", [0, -1, False, True, "1", 1.0])
def test_invalid_log_counter(field: str, bad: Any, success: SagaReceipt) -> None:
    with pytest.raises(ValueError):
        SagaLogEntry.model_validate({**success.log_entries[0].model_dump(), field: bad})


def test_file_store_uses_wal(path: Path) -> None:
    with DistributedSagaCoordinator(path), closing(sqlite3.connect(path)) as db:
        assert db.execute("PRAGMA journal_mode").fetchone() == ("wal",)


def test_concurrent_first_open_and_start(path: Path) -> None:
    barrier = Barrier(4, timeout=10)

    def run(i: int) -> SagaReceipt:
        barrier.wait()
        with DistributedSagaCoordinator(path) as c:
            c.start_saga(str(i), [step("common")])
            return c.run_saga(str(i), Service().handlers())

    with ThreadPoolExecutor(4) as workers:
        receipts = list(workers.map(run, range(4)))
    with DistributedSagaCoordinator(path) as reopened:
        for i, receipt in enumerate(receipts):
            assert reopened.get_receipt(str(i)) == receipt
            assert receipt.committed_order == ("common",)
            check_wire(receipt)


def test_initial_receipt_binds_pending_plan(path: Path) -> None:
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", plan())
        r = c.get_receipt("r")
    assert r.status == "running"
    assert r.step_statuses == {s.step_id: "pending" for s in plan()}
    assert r.committed_order == r.compensated_order == ()
    assert not any(r.forward_attempts.values()) and not any(r.compensation_attempts.values())
    # TEX #15: the first run durably emits saga_started.
    assert r.log_entries == ()
    check_wire(r)


def test_empty_plan_commits_atomically(path: Path) -> None:
    with DistributedSagaCoordinator(path) as c:
        # TEX #15: registration rejects empty plans atomically.
        with pytest.raises(ValueError):
            c.start_saga("r", [])
        with pytest.raises(KeyError):
            c.get_receipt("r")


def test_duplicate_normalized_step_leaves_no_partial_saga(path: Path) -> None:
    with DistributedSagaCoordinator(path) as c:
        with pytest.raises(ValueError):
            c.start_saga("r", [step("a"), step(" a ")])
        c.start_saga("r", [step("new")])
        assert c.get_receipt("r").step_statuses == {"new": "pending"}


def test_start_retry_keeps_completed_history(path: Path, success: SagaReceipt) -> None:
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", [step("z"), step("a")])
        assert c.get_receipt("r") == success


@pytest.mark.parametrize(
    "change", ["order", "payload", "service", "idempotency_key", "max_compensation_retries"]
)
def test_changed_plan_cannot_replace_existing_saga(
    path: Path, success: SagaReceipt, change: str
) -> None:
    specs = [step("z"), step("a")]
    if change == "order":
        specs.reverse()
    else:
        replacements: dict[str, Any] = {"payload": {"different": 1}, "max_compensation_retries": 4}
        replacement = replacements.get(change, "different")
        specs[0] = specs[0].model_copy(update={change: replacement})
    with DistributedSagaCoordinator(path) as c:
        with pytest.raises(ValueError):
            c.start_saga("r", specs)
        assert c.get_receipt("r") == success


def test_unknown_saga_does_not_create_history(path: Path) -> None:
    with DistributedSagaCoordinator(path) as c:
        with pytest.raises((KeyError, ValueError)):
            c.run_saga("absent", {})
        with pytest.raises((KeyError, ValueError)):
            c.get_receipt("absent")


def test_separate_services_with_same_step_shape(path: Path) -> None:
    a, b = Service(), Service()
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", [step("first", "b"), step("second", "a")])
        r = c.run_saga("r", {"a": a.handlers()["svc"], "b": b.handlers()["svc"]})
    assert a.executed == ["second"] and b.executed == ["first"]
    assert r.committed_order == ("first", "second")
    assert not a.undone and not b.undone
    check_wire(r)


def test_missing_last_handler_fails_before_first_execute(path: Path) -> None:
    svc = Service()
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", [step("one"), step("two", "missing")])
        original = c.get_receipt("r")
        with pytest.raises((KeyError, ValueError)):
            c.run_saga("r", svc.handlers())
        assert c.get_receipt("r") == original and svc.executed == []


def test_preflight_includes_unreachable_steps_after_restart(path: Path) -> None:
    svc = Service()
    handlers = {**svc.handlers(), "later": svc.handlers()["svc"]}
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", [step("first"), step("stop"), step("skip", "later")])
        with pytest.raises(SagaCrashInjected):
            c.run_saga("r", handlers, crash_on=after("step_failed", "stop"))
        prefix = c.get_receipt("r")
    with DistributedSagaCoordinator(path) as c:
        with pytest.raises((KeyError, ValueError)):
            c.run_saga("r", svc.handlers())
        assert c.get_receipt("r") == prefix and svc.undone == []
        assert c.run_saga("r", handlers).compensated_order == ("first",)


def test_terminal_preflight_is_read_only(path: Path, success: SagaReceipt) -> None:
    with DistributedSagaCoordinator(path) as c:
        # TEX #15: terminal reads require no handlers.
        assert c.run_saga("r", {}) == success
        assert c.get_receipt("r") == success


def test_success_has_exact_dispatch_pairs(success: SagaReceipt) -> None:
    assert success.status == "committed"
    assert [(e.event, e.step_id) for e in success.log_entries] == [
        ("saga_started", None),
        ("step_prepare", "z"),
        ("step_committed", "z"),
        ("step_prepare", "a"),
        ("step_committed", "a"),
        ("saga_committed", None),
    ]
    check_wire(success)


def test_failure_of_first_step_keeps_suffix_pending(path: Path) -> None:
    svc = Service()
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", [step("stop"), step("later")])
        r = c.run_saga("r", svc.handlers())
    assert r.status == "compensated" and r.step_statuses == {"stop": "failed", "later": "pending"}
    assert svc.executed == ["stop"] and svc.undone == []
    assert r.committed_order == r.compensated_order == ()
    check_wire(r)


def test_middle_exhaustion_preserves_order_and_earlier_work(exhausted: SagaReceipt) -> None:
    assert exhausted.status == "failed_compensation"
    assert exhausted.committed_order == ("z", "m", "a")
    assert exhausted.compensated_order == ("a", "z")
    assert exhausted.step_statuses == {
        "z": "compensated",
        "m": "compensation_failed",
        "a": "compensated",
        "stop": "failed",
        "later": "pending",
    }
    check_wire(exhausted)


def test_attempt_counts_match_dispatches(exhausted: SagaReceipt) -> None:
    for s in plan():
        records = [e for e in exhausted.log_entries if e.step_id == s.step_id]
        assert exhausted.forward_attempts.get(s.step_id, 0) == sum(
            e.event == "step_prepare" for e in records
        )
        attempts = [e.attempt for e in records if e.event == "comp_started"]
        assert attempts == list(range(1, exhausted.compensation_attempts.get(s.step_id, 0) + 1))
    assert exhausted.compensation_attempts["m"] == 2


def test_multiple_exhausted_steps_still_unwind(path: Path) -> None:
    svc = Service({"a": 9, "m": 9})
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", plan())
        r = c.run_saga("r", svc.handlers())
    assert svc.undone == ["a", "a", "a", "m", "m", "z"]
    assert r.compensated_order == ("z",)
    assert r.status == "failed_compensation"
    check_wire(r)


def test_last_permitted_attempt_can_succeed(path: Path) -> None:
    svc = Service({"m": 1})
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", plan())
        r = c.run_saga("r", svc.handlers())
    assert svc.undone == ["a", "m", "m", "z"]
    assert r.status == "compensated" and r.compensated_order == ("a", "m", "z")
    check_wire(r)


def test_terminal_failure_rerun_is_byte_stable(path: Path, exhausted: SagaReceipt) -> None:
    svc = Service()
    with DistributedSagaCoordinator(path) as c:
        assert c.run_saga("r", svc.handlers()).model_dump_json() == exhausted.model_dump_json()
    assert not svc.executed and not svc.undone


def test_terminal_success_rerun_skips_callbacks(path: Path, success: SagaReceipt) -> None:
    svc = Service()
    with DistributedSagaCoordinator(path) as c:
        assert c.run_saga("r", svc.handlers()) == success
    assert not svc.executed and not svc.undone


@pytest.mark.parametrize(
    ("event", "key", "attempt"),
    [
        ("step_prepare", "z", 1),
        ("step_committed", "z", 1),
        ("step_prepare", "stop", 1),
        ("step_failed", "stop", 1),
        ("comp_started", "a", 1),
        ("comp_succeeded", "a", 1),
        ("comp_started", "m", 1),
        ("comp_failed", "m", 1),
        ("comp_started", "m", 2),
        ("comp_failed", "m", 2),
        ("comp_started", "z", 1),
        ("comp_succeeded", "z", 1),
        ("saga_failed_compensation", None, 1),
    ],
)
def test_restart_each_durable_boundary(
    path: Path, event: str, key: str | None, attempt: int
) -> None:
    svc = Service({"m": 2})
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", plan())
        with pytest.raises(SagaCrashInjected):
            c.run_saga("r", svc.handlers(), crash_on=after(event, key, attempt))
        prefix = c.get_receipt("r")
        last = prefix.log_entries[-1]
        assert (last.event, last.step_id, last.attempt) == (event, key, attempt)
        check_wire(prefix)
    with DistributedSagaCoordinator(path) as reopened:
        assert reopened.get_receipt("r") == prefix
        final = reopened.run_saga("r", svc.handlers())
    assert final.log_entries[: len(prefix.log_entries)] == prefix.log_entries
    assert svc.executed == ["z", "m", "a", "stop"] and svc.undone == ["a", "m", "m", "z"]
    assert final.compensated_order == ("a", "z") and final.status == "failed_compensation"
    check_wire(final)


@pytest.mark.parametrize("event", ["saga_committed", "saga_compensated"])
def test_terminal_crash_is_already_durable(path: Path, event: str) -> None:
    svc = Service()
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", [step("z")] if event == "saga_committed" else plan())
        with pytest.raises(SagaCrashInjected):
            c.run_saga("r", svc.handlers(), crash_on=after(event))
        before = c.get_receipt("r")
    with DistributedSagaCoordinator(path) as c:
        other = Service()
        assert (
            c.run_saga("r", other.handlers()) == before and not other.executed and not other.undone
        )


def test_retry_boundary_crash_cannot_reset_budget(path: Path) -> None:
    svc = Service({"m": 99})
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", plan())
    for attempt in (1, 2):
        with DistributedSagaCoordinator(path) as c, pytest.raises(SagaCrashInjected):
            c.run_saga("r", svc.handlers(), crash_on=after("comp_failed", "m", attempt))
    with DistributedSagaCoordinator(path) as c:
        assert c.run_saga("r", svc.handlers()).status == "failed_compensation"
    assert svc.undone == ["a", "m", "m", "z"]


@pytest.mark.parametrize(
    "value",
    [None, True, 0, -0.0, 2**72, "", "雪\x00", [], {}, [["α"], {"items": [None, False, 1]}]],
)
def test_persisted_result_roundtrips_exact_json_type(path: Path, value: Any) -> None:
    svc = Service()
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", [step("one", "special"), step("stop")])
        handlers = {**svc.handlers(), "special": SagaHandlers(lambda _: value, svc.compensate)}
        with pytest.raises(SagaCrashInjected):
            c.run_saga("r", handlers, crash_on=after("step_committed", "one"))
    with DistributedSagaCoordinator(path) as c:
        r = c.run_saga("r", handlers)
    stored = next(e.result for e in r.log_entries if e.event == "step_committed")
    assert [json.dumps(v, sort_keys=True) for v in [value, stored]] == [
        json.dumps(svc.received[0], sort_keys=True)
    ] * 2
    assert len(svc.received) == 1
    check_wire(r)


def test_mutating_compensator_cannot_change_retry_input(path: Path) -> None:
    svc = Service()
    seen: list[list[int]] = []

    def mutate(_: SagaStepSpec, result: Any) -> None:
        seen.append(list(result["items"]))
        result["items"].clear()
        if len(seen) == 1:
            raise RuntimeError("retry")

    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", [step("x", "mutate"), step("stop")])
        r = c.run_saga(
            "r", {**svc.handlers(), "mutate": SagaHandlers(lambda _: {"items": [1, 2]}, mutate)}
        )
        assert c.get_receipt("r") == r
    assert seen == [[1, 2], [1, 2]]
    check_wire(r)


def test_mutating_handler_payload_cannot_change_plan(path: Path) -> None:
    svc = Service()

    def execute(spec: SagaStepSpec) -> Any:
        return spec.payload.pop("key")

    def compensate(spec: SagaStepSpec, value: Any) -> None:
        svc.received.append((dict(spec.payload), value))

    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", [step("x", "mutate"), step("stop")])
        r = c.run_saga("r", {**svc.handlers(), "mutate": SagaHandlers(execute, compensate)})
    assert svc.received == [({"key": "x"}, "x")]
    check_wire(r)


def test_plan_is_detached_from_callers_mutable_payload(path: Path) -> None:
    spec = step("original")
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", [spec])
        spec.payload.clear()
        r = c.run_saga("r", Service().handlers())
    assert next(e.result["payload"] for e in r.log_entries if e.event == "step_committed") == {
        "key": "original"
    }


def test_hook_observes_committed_events_on_independent_connection(path: Path) -> None:
    observed: list[str] = []
    with DistributedSagaCoordinator(path) as writer, DistributedSagaCoordinator(path) as reader:
        writer.start_saga("r", plan())

        def hook(event: str, key: str | None, attempt: int) -> bool:
            snapshot = reader.get_receipt("r")
            check_wire(snapshot)
            entry = snapshot.log_entries[-1]
            assert (entry.event, entry.step_id, entry.attempt) == (event, key, attempt)
            observed.append(event)
            return False

        final = writer.run_saga("r", Service().handlers(), crash_on=hook)
    # TEX #15: the hook observes the start event as well.
    assert observed == [e.event for e in final.log_entries]


def test_unconditional_crash_hook_advances_one_durable_event_at_a_time(path: Path) -> None:
    svc = Service()
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("single", [step("one")])
    # TEX #15: saga_started is the first crash boundary; resuming an interrupted
    # step_prepare records a fresh numbered prepare attempt before executing.
    crashed_events: set[str] = set()

    def crash_first_per_event(event: str, _step: str | None, _attempt: int) -> bool:
        if event not in crashed_events:
            crashed_events.add(event)
            return True
        return False

    for expected in ("saga_started", "step_prepare", "step_committed", "saga_committed"):
        with DistributedSagaCoordinator(path) as c:
            with pytest.raises(SagaCrashInjected):
                c.run_saga("single", svc.handlers(), crash_on=crash_first_per_event)
            current = c.get_receipt("single")
            assert current.log_entries[-1].event == expected
            check_wire(current)
    assert current.forward_attempts == {"one": 2}
    with DistributedSagaCoordinator(path) as c:
        assert c.run_saga("single", svc.handlers(), crash_on=lambda *_: True) == current
    assert svc.executed == ["one"]


def test_identical_step_ids_are_isolated_across_interleaved_sagas(path: Path) -> None:
    a, b = Service(), Service({"m": 2})
    with DistributedSagaCoordinator(path) as c:
        for name in ("left", "right"):
            c.start_saga(name, plan())
        with pytest.raises(SagaCrashInjected):
            c.run_saga("left", a.handlers(), crash_on=after("comp_started", "a"))
        left = c.get_receipt("left")
        with pytest.raises(SagaCrashInjected):
            c.run_saga("right", b.handlers(), crash_on=after("step_committed", "m"))
        right = c.get_receipt("right")
        assert c.get_receipt("left") == left
    with DistributedSagaCoordinator(path) as c:
        l_final = c.run_saga("left", a.handlers())
        assert c.get_receipt("right") == right
        r_final = c.run_saga("right", b.handlers())
        assert c.get_receipt("left") == l_final
    assert l_final.status == "compensated" and r_final.status == "failed_compensation"
    check_wire(l_final)
    check_wire(r_final)
    assert {e.entry_hash for e in l_final.log_entries}.isdisjoint(
        e.entry_hash for e in r_final.log_entries
    )


def test_concurrent_writers_interleave_independent_chains(path: Path) -> None:
    names = ["alpha", "β", "q'uote"]
    rendezvous = Barrier(len(names), timeout=10)
    with DistributedSagaCoordinator(path) as c:
        for name in names:
            c.start_saga(name, plan())

    def worker(name: str) -> SagaReceipt:
        def hook(event: str, key: str | None, attempt: int) -> bool:
            if event in ("step_prepare", "comp_started"):
                rendezvous.wait()
            return False

        with DistributedSagaCoordinator(path) as c:
            return c.run_saga(name, Service().handlers(), crash_on=hook)

    with ThreadPoolExecutor(len(names)) as pool:
        results = list(pool.map(worker, names))
    with DistributedSagaCoordinator(path) as c:
        for name, result in zip(names, results, strict=True):
            assert c.get_receipt(name) == result and result.compensated_order == ("a", "m", "z")
            check_wire(result)


def test_two_runners_same_saga_dispatch_each_effect_once(path: Path) -> None:
    svc = Service({"m": 1})
    barrier = Barrier(2, timeout=10)
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", plan())

    def run(worker: int) -> SagaReceipt:
        def hook(event: str, key: str | None, attempt: int) -> bool:
            if (event, key, attempt) == ("comp_started", "m", 1):
                barrier.wait()
                barrier.wait()
            return False

        with DistributedSagaCoordinator(path) as c:
            if worker == 0:
                return c.run_saga("r", svc.handlers(), crash_on=hook)
            barrier.wait()
            try:
                return c.run_saga("r", svc.handlers())
            finally:
                barrier.wait()

    with ThreadPoolExecutor(2) as pool:
        a, b = pool.map(run, range(2))
    assert a == b and svc.executed == ["z", "m", "a", "stop"] and svc.undone == ["a", "m", "m", "z"]
    check_wire(a)


def test_json_receipt_is_verifiable_offline(exhausted: SagaReceipt) -> None:
    restored = SagaReceipt.model_validate_json(exhausted.model_dump_json())
    assert verify_saga_receipt(restored) and restored == exhausted


def test_mutating_nested_return_value_cannot_damage_database(
    path: Path, success: SagaReceipt
) -> None:
    success.log_entries[2].result["receipt"].clear()
    assert not verify_saga_receipt(success)
    with DistributedSagaCoordinator(path) as c:
        check_wire(c.get_receipt("r"))


def reseal(fields: dict[str, Any], *, chain: bool = False) -> SagaReceipt:
    if chain:
        previous = "0" * 64
        for seq, e in enumerate(fields["log_entries"], 1):
            e.update(seq=seq, prev_hash=previous)
            previous = e["entry_hash"] = digest(e, "entry_hash")
        fields["chain_head_hash"] = previous
    fields["receipt_hash"] = digest(fields, "receipt_hash")
    return SagaReceipt.model_validate(fields)


@pytest.mark.parametrize("status", ["committed", "compensated", "running", "compensating"])
def test_rehashed_false_terminal_status(exhausted: SagaReceipt, status: str) -> None:
    assert not verify_saga_receipt(reseal({**exhausted.model_dump(mode="json"), "status": status}))


def test_failed_compensation_requires_exhausted_step(success: SagaReceipt) -> None:
    fields = success.model_dump(mode="json")
    fields["status"] = "failed_compensation"
    fields["log_entries"][-1]["event"] = "saga_failed_compensation"
    assert not verify_saga_receipt(reseal(fields, chain=True))


@pytest.mark.parametrize("field", ["committed_order", "compensated_order"])
@pytest.mark.parametrize("change", ["reverse", "omit", "duplicate", "phantom"])
def test_rehashed_order_forgery(exhausted: SagaReceipt, field: str, change: str) -> None:
    fields = exhausted.model_dump(mode="json")
    order = fields[field]
    if change == "reverse":
        order.reverse()
    elif change == "omit":
        order.pop()
    else:
        order.append(order[0] if change == "duplicate" else "unknown")
    assert not verify_saga_receipt(reseal(fields))


@pytest.mark.parametrize("field", ["forward_attempts", "compensation_attempts"])
@pytest.mark.parametrize("change", ["inflate", "missing", "extra"])
def test_rehashed_counter_forgery(exhausted: SagaReceipt, field: str, change: str) -> None:
    fields = exhausted.model_dump(mode="json")
    counts = fields[field]
    if change == "inflate":
        counts["z"] += 1
    elif change == "missing":
        counts.pop("z")
    else:
        counts["phantom"] = 0
    assert not verify_saga_receipt(reseal(fields))


@pytest.mark.parametrize(
    ("key", "status"),
    [("later", "committed"), ("z", "committed"), ("m", "compensated"), ("phantom", "pending")],
)
def test_rehashed_step_status_forgery(exhausted: SagaReceipt, key: str, status: str) -> None:
    fields = exhausted.model_dump(mode="json")
    fields["step_statuses"][key] = status
    assert not verify_saga_receipt(reseal(fields))


def test_rehashed_wrong_chain_head(success: SagaReceipt) -> None:
    fields = success.model_dump(mode="json")
    fields["chain_head_hash"] = fields["log_entries"][-2]["entry_hash"]
    assert not verify_saga_receipt(reseal(fields))


def test_receipt_digest_itself_is_verified(success: SagaReceipt) -> None:
    assert not verify_saga_receipt(success.model_copy(update={"receipt_hash": "0" * 64}))


@pytest.mark.parametrize("field", ["entry_hash", "prev_hash", "seq", "result"])
def test_rehashed_receipt_cannot_mask_broken_entry(success: SagaReceipt, field: str) -> None:
    fields = success.model_dump(mode="json")
    entry = fields["log_entries"][2]
    entry[field] = {"entry_hash": "1" * 64, "prev_hash": "0" * 64, "seq": 2, "result": "altered"}[
        field
    ]
    assert not verify_saga_receipt(reseal(fields))


def test_swapped_seq_with_individually_valid_entry_hashes(success: SagaReceipt) -> None:
    fields = success.model_dump(mode="json")
    entries = fields["log_entries"]
    entries[1]["seq"], entries[2]["seq"] = entries[2]["seq"], entries[1]["seq"]
    for i, entry in enumerate(entries):
        if i:
            entry["prev_hash"] = entries[i - 1]["entry_hash"]
        entry["entry_hash"] = digest(entry, "entry_hash")
    fields["chain_head_hash"] = entries[-1]["entry_hash"]
    assert not verify_saga_receipt(reseal(fields))


def test_other_saga_entry_cannot_be_spliced(success: SagaReceipt) -> None:
    fields = success.model_dump(mode="json")
    fields["log_entries"][2]["saga_id"] = "other"
    assert not verify_saga_receipt(reseal(fields, chain=True))


def test_receipt_id_must_match_the_log(success: SagaReceipt) -> None:
    fields = success.model_dump(mode="json")
    fields["saga_id"] = "other"
    assert not verify_saga_receipt(reseal(fields))


def test_empty_chain_cannot_establish_saga(success: SagaReceipt) -> None:
    fields = success.model_dump(mode="json")
    fields["log_entries"] = []
    assert not verify_saga_receipt(reseal(fields, chain=True))


def test_missing_genesis_cannot_be_resealed(success: SagaReceipt) -> None:
    fields = success.model_dump(mode="json")
    del fields["log_entries"][0]
    assert not verify_saga_receipt(reseal(fields, chain=True))


def test_terminal_prefix_cannot_be_extended(success: SagaReceipt) -> None:
    fields = success.model_dump(mode="json")
    fields["log_entries"].append(dict(fields["log_entries"][-1]))
    assert not verify_saga_receipt(reseal(fields, chain=True))


def test_success_without_prepare_cannot_be_resealed(success: SagaReceipt) -> None:
    fields = success.model_dump(mode="json")
    del fields["log_entries"][1]
    assert not verify_saga_receipt(reseal(fields, chain=True))


def test_forward_events_cannot_reorder_planned_steps(success: SagaReceipt) -> None:
    fields = success.model_dump(mode="json")
    rows = fields["log_entries"]
    rows[1:5] = rows[3:5] + rows[1:3]
    fields["committed_order"].reverse()
    assert not verify_saga_receipt(reseal(fields, chain=True))


def test_cannot_commit_before_final_step_even_with_matching_summary(success: SagaReceipt) -> None:
    fields = success.model_dump(mode="json")
    del fields["log_entries"][3:5]
    fields["committed_order"].pop()
    fields["step_statuses"]["a"] = "pending"
    fields["forward_attempts"]["a"] = 0
    assert not verify_saga_receipt(reseal(fields, chain=True))


def test_compensated_terminal_requires_all_commits_resolved(exhausted: SagaReceipt) -> None:
    fields = exhausted.model_dump(mode="json")
    rows = fields["log_entries"]
    del rows[next(i for i, e in enumerate(rows) if e["event"] == "comp_started") : -1]
    fields.update(status="compensated", compensated_order=[])
    rows[-1]["event"] = "saga_compensated"
    for key in fields["committed_order"]:
        fields["step_statuses"][key] = "committed"
        fields["compensation_attempts"][key] = 0
    assert not verify_saga_receipt(reseal(fields, chain=True))


def test_reverse_order_is_verified_against_log_and_plan(exhausted: SagaReceipt) -> None:
    fields = exhausted.model_dump(mode="json")
    rows = fields["log_entries"]
    undo = [i for i, e in enumerate(rows) if e["event"] == "comp_started"]
    first, last = undo[0], undo[-1]
    rows[first : first + 2], rows[last : last + 2] = rows[last : last + 2], rows[first : first + 2]
    fields["compensated_order"].reverse()
    assert not verify_saga_receipt(reseal(fields, chain=True))


def test_one_failure_cannot_exhaust_two_attempt_budget(exhausted: SagaReceipt) -> None:
    fields = exhausted.model_dump(mode="json")
    fields["log_entries"] = [
        e for e in fields["log_entries"] if not (e["step_id"] == "m" and e["attempt"] == 2)
    ]
    fields["compensation_attempts"]["m"] = 1
    assert not verify_saga_receipt(reseal(fields, chain=True))


def test_extra_retry_after_exhaustion_is_invalid(exhausted: SagaReceipt) -> None:
    fields = exhausted.model_dump(mode="json")
    rows = fields["log_entries"]
    last = next(i for i, e in enumerate(rows) if e["event"] == "comp_failed" and e["attempt"] == 2)
    rows[last + 1 : last + 1] = [{**r, "attempt": 3} for r in rows[last - 1 : last + 1]]
    fields["compensation_attempts"]["m"] = 3
    assert not verify_saga_receipt(reseal(fields, chain=True))


@pytest.mark.parametrize(
    ("event", "field", "value"),
    [
        ("saga_started", "step_id", "z"),
        ("saga_committed", "attempt", 2),
        ("step_prepare", "result", False),
        ("step_prepare", "error", "unexpected"),
        ("step_committed", "error", ""),
        ("step_committed", "attempt", 2),
        ("step_committed", "step_id", None),
    ],
)
def test_resealed_event_field_semantics(
    success: SagaReceipt, event: str, field: str, value: Any
) -> None:
    fields = success.model_dump(mode="json")
    next(e for e in fields["log_entries"] if e["event"] == event)[field] = value
    assert not verify_saga_receipt(reseal(fields, chain=True))


@pytest.mark.parametrize("event", ["step_failed", "comp_failed"])
def test_failed_event_requires_an_error(exhausted: SagaReceipt, event: str) -> None:
    fields = exhausted.model_dump(mode="json")
    next(e for e in fields["log_entries"] if e["event"] == event)["error"] = None
    assert not verify_saga_receipt(reseal(fields, chain=True))


def damage(path: Path, entry: SagaLogEntry, field: str, value: str) -> None:
    """Locate the public entry by digest using SQLite metadata, without coordinator internals."""

    def ident(name: str) -> str:
        return '"' + name.replace('"', '""') + '"'

    with closing(sqlite3.connect(path)) as db, db:
        db.row_factory = sqlite3.Row
        for (table,) in db.execute("SELECT name FROM sqlite_schema WHERE type='table'"):
            target = ident(table)
            for record in db.execute(f"SELECT * FROM {target}"):
                row = dict(record)
                for name, raw in row.items():
                    if raw == entry.entry_hash and entry.event in row.values():
                        column = field if field in row else field + "_json"
                        replacement = value
                    elif isinstance(raw, str) and raw.startswith("{"):
                        obj = json.loads(raw)
                        if obj.get("entry_hash") != entry.entry_hash:
                            continue
                        obj[field] = value
                        column, replacement = name, json.dumps(obj)
                    else:
                        continue
                    where = f"WHERE {ident(name)}=?"
                    if field == "delete":
                        changed = db.execute(f"DELETE FROM {target} {where}", (raw,))
                    else:
                        changed = db.execute(
                            f"UPDATE {target} SET {ident(column)}=? {where}", (replacement, raw)
                        )
                    assert changed.rowcount == 1
                    return
    pytest.fail("could not locate persisted event by its public digest")


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("result", '{"replaced":true}'),
        ("result", "{truncated"),
        ("event", "comp_succeeded"),
        ("entry_hash", "a" * 64),
        ("prev_hash", "0" * 64),
        ("attempt", "2"),
        ("delete", ""),
    ],
)
def test_sql_edits_after_crash_fail_closed_and_leave_neighbor_usable(
    path: Path, field: str, value: str
) -> None:
    svc = Service()
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("victim", plan())
        c.start_saga("neighbor", [step("z")])
        with pytest.raises(SagaCrashInjected):
            c.run_saga("victim", svc.handlers(), crash_on=after("comp_started", "a"))
        entry = next(e for e in c.get_receipt("victim").log_entries if e.event == "step_committed")
    damage(path, entry, field, value)
    with DistributedSagaCoordinator(path) as c:
        with pytest.raises((ValueError, IntegrityError)):
            c.get_receipt("victim")
        with pytest.raises((ValueError, IntegrityError)):
            c.run_saga("victim", svc.handlers())
        assert not svc.undone and svc.executed == ["z", "m", "a", "stop"]
        check_wire(c.run_saga("neighbor", svc.handlers()))


def test_deleted_terminal_record_detected_even_if_prefix_is_valid(
    path: Path, success: SagaReceipt
) -> None:
    damage(path, success.log_entries[-1], "delete", "")
    with DistributedSagaCoordinator(path) as c:
        with pytest.raises((ValueError, IntegrityError)):
            c.get_receipt("r")
        with pytest.raises((ValueError, IntegrityError)):
            c.run_saga("r", Service().handlers())


@pytest.mark.parametrize("event", ["comp_started", "comp_succeeded"])
def test_abrupt_process_exit_during_compensation(path: Path, event: str) -> None:
    with DistributedSagaCoordinator(path) as c:
        c.start_saga("r", plan())
    worker = """
import os, sys
from durable_agent_checkpoint.distributed_saga_coordinator import DistributedSagaCoordinator, SagaHandlers
def execute(spec):
    if spec.step_id == 'stop':
        raise RuntimeError('stop')
    return [spec.step_id, spec.payload]
def interrupt(event, key, attempt):
    if (event, key) == (sys.argv[2], 'm'):
        os._exit(73)
    return False
with DistributedSagaCoordinator(sys.argv[1]) as c:
    c.run_saga('r', {'svc': SagaHandlers(execute, lambda spec, value: None)}, crash_on=interrupt)
"""
    proc = subprocess.run(
        [sys.executable, "-B", "-c", worker, str(path), event],
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "src")},
        capture_output=True,
        text=True,
        check=False,
        timeout=20,
    )
    assert proc.returncode == 73, proc.stderr
    svc = Service()
    with DistributedSagaCoordinator(path) as c:
        check_wire(c.get_receipt("r"))
        r = c.run_saga("r", svc.handlers())
    expected = ["m", "z"] if event == "comp_started" else ["z"]
    assert svc.executed == [] and svc.undone == expected
    assert svc.received == [[key, {"key": key}] for key in expected]
    assert r.compensated_order == ("a", "m", "z")
    check_wire(r)
