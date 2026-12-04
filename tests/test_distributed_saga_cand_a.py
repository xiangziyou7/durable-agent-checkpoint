"""Exercise only the public coordinator, its wire receipts, and observable service calls."""

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from collections import Counter
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Event
from typing import Any

import pytest
from pydantic import ValidationError

from durable_agent_checkpoint.distributed_saga_coordinator import (
    DistributedSagaCoordinator,
    SagaCrashInjected,
    SagaHandlers,
    SagaReceipt,
    SagaStepSpec,
    verify_saga_receipt,
)

Point = tuple[str, str | None, int]
ZERO = "0" * 64


def digest(value: object) -> str:
    wire = json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    )
    return hashlib.sha256(wire.encode("utf-8")).hexdigest()


def spec(step: str, **changes: Any) -> SagaStepSpec:
    data = {
        "step_id": step,
        "service": "book",
        "idempotency_key": f"key-{step}",
        "payload": {"item": step},
    }
    return SagaStepSpec.model_validate({**data, **changes})


def reservation(step: str) -> dict[str, Any]:
    return {"reservation": [step, f"key-{step}", None, "東京"]}


class Services:
    def __init__(self, fail_at: str = "", failures: dict[str, int] | None = None):
        self.fail_at = fail_at
        self.failures = failures or {}
        self.forward: list[str] = []
        self.undo: list[str] = []
        self.received: list[Any] = []
        self.handlers = {"book": SagaHandlers(self.execute, self.compensate)}

    def execute(self, step: SagaStepSpec) -> Any:
        self.forward.append(step.idempotency_key)
        if step.step_id == self.fail_at:
            raise ValueError("booking rejected")
        return reservation(step.step_id)

    def compensate(self, step: SagaStepSpec, saved: Any) -> Any:
        self.undo.append(step.step_id)
        self.received.append(saved)
        if self.undo.count(step.step_id) <= self.failures.get(step.step_id, 0):
            raise RuntimeError("cancellation rejected")
        return {"cancelled": saved}


@pytest.fixture
def store() -> Iterator[DistributedSagaCoordinator]:
    with DistributedSagaCoordinator(":memory:") as coordinator:
        yield coordinator


def check_wire(receipt: SagaReceipt) -> None:
    previous = ZERO
    for seq, entry in enumerate(receipt.log_entries, 1):
        assert (entry.saga_id, entry.seq, entry.prev_hash) == (receipt.saga_id, seq, previous)
        previous = digest(entry.model_dump(mode="json", exclude={"entry_hash"}))
        assert entry.entry_hash == previous
    assert receipt.chain_head_hash == previous
    assert receipt.receipt_hash == digest(receipt.model_dump(mode="json", exclude={"receipt_hash"}))
    assert verify_saga_receipt(SagaReceipt.model_validate_json(receipt.model_dump_json()))


@pytest.mark.parametrize("field", ["step_id", "service", "idempotency_key"])
def test_identifiers_strip(field: str) -> None:
    assert getattr(spec("a", **{field: "  abc\t"}), field) == "abc"


@pytest.mark.parametrize("field", ["step_id", "service", "idempotency_key"])
@pytest.mark.parametrize("bad", ["", " \t ", 42, None])
def test_invalid_identifiers(field: str, bad: object) -> None:
    with pytest.raises(ValidationError):
        spec("a", **{field: bad})


@pytest.mark.parametrize("bad", [0, -2, True, False, 2.0, "3", None])
def test_retry_budget_is_positive_strict_int(bad: object) -> None:
    with pytest.raises(ValidationError):
        spec("a", max_compensation_retries=bad)


@pytest.mark.parametrize(
    "bad", [None, [], {1: "s"}, {"k": object()}, {"k": [float("nan")]}, {"k": float("inf")}]
)
def test_payload_is_canonical_json_object(bad: object) -> None:
    with pytest.raises(ValidationError):
        spec("a", payload=bad)


def test_spec_contract() -> None:
    initial = spec("a")
    assert initial.max_compensation_retries == 3
    with pytest.raises(ValidationError):
        initial.service = "changed"
    with pytest.raises(ValidationError):
        spec("a", unexpected=True)
    cycle: dict[str, Any] = {}
    cycle["k"] = cycle
    with pytest.raises(ValidationError):
        spec("a", payload=cycle)


@pytest.mark.parametrize(
    "steps",
    [
        [],
        [spec("a"), spec(" a ", idempotency_key="other")],
        [spec("a"), spec("b", idempotency_key=" key-a ")],
    ],
)
def test_invalid_plan_does_not_reserve_id(
    store: DistributedSagaCoordinator, steps: list[SagaStepSpec]
) -> None:
    with pytest.raises(ValueError):
        store.start_saga("s", steps)
    store.start_saga("s", [spec("b")])
    assert store.get_receipt("s").step_statuses == {"b": "pending"}


@pytest.mark.parametrize(
    "steps",
    [
        [spec("b"), spec("a")],
        [spec("b")],
        [spec("a"), spec("b", service="other")],
        [spec("a"), spec("b", idempotency_key="other")],
        [spec("a"), spec("b", payload={"x": True})],
        [spec("a"), spec("b", max_compensation_retries=7)],
    ],
)
def test_start_conflict_preserves_definition(
    store: DistributedSagaCoordinator, steps: list[SagaStepSpec]
) -> None:
    store.start_saga("s", [spec("a"), spec("b")])
    before = store.get_receipt("s")
    with pytest.raises(ValueError):
        store.start_saga("s", steps)
    assert store.get_receipt("s") == before
    assert store.run_saga("s", Services().handlers).committed_order == ("a", "b")


def test_canonical_registration_and_mutable_inputs(tmp_path: Path) -> None:
    path = tmp_path / "saga.db"
    step = spec("a", payload={"á": [None, 3], "b": False})
    with DistributedSagaCoordinator(path) as first:
        first.start_saga("s", [step])
        step.payload["á"].clear()
    with DistributedSagaCoordinator(path) as second:
        second.start_saga("s", [spec("a", payload={"b": False, "á": [None, 3]})])
        check_wire(second.get_receipt("s"))
        with pytest.raises(ValueError):
            second.start_saga("s", [step])
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("PRAGMA journal_mode").fetchone() == ("wal",)


@pytest.mark.parametrize("size", [1, 2, 7])
def test_successful_forward_execution(store: DistributedSagaCoordinator, size: int) -> None:
    ids = [str(i) for i in reversed(range(size))]
    service = Services()
    store.start_saga("s", [spec(s) for s in ids])
    result = store.run_saga("s", service.handlers)
    check_wire(result)
    assert result.status == "committed"
    assert result.step_statuses == dict.fromkeys(ids, "committed")
    assert result.committed_order == tuple(ids)
    assert result.compensated_order == ()
    assert result.forward_attempts == dict.fromkeys(ids, 1)
    assert result.compensation_attempts == dict.fromkeys(ids, 0)
    assert service.forward == [f"key-{s}" for s in ids]
    assert service.undo == []


@pytest.mark.parametrize("fail", range(5))
def test_failure_at_each_position(store: DistributedSagaCoordinator, fail: int) -> None:
    ids = list("zaxby")
    service = Services(ids[fail])
    store.start_saga("s", [spec(s) for s in ids])
    result = store.run_saga("s", service.handlers)
    check_wire(result)
    committed = ids[:fail]
    assert result.status == "compensated"
    assert result.committed_order == tuple(committed)
    assert result.compensated_order == tuple(reversed(committed))
    assert service.undo == list(reversed(committed))
    assert service.received == [reservation(s) for s in service.undo]
    assert service.forward == [f"key-{s}" for s in ids[: fail + 1]]
    assert result.step_statuses == {
        **dict.fromkeys(committed, "compensated"),
        ids[fail]: "failed",
        **dict.fromkeys(ids[fail + 1 :], "pending"),
    }


@pytest.mark.parametrize(("limit", "failures"), [(1, 0), (1, 1), (2, 1), (2, 2), (3, 2), (3, 30)])
def test_retry_budget_and_best_effort(
    store: DistributedSagaCoordinator, limit: int, failures: int
) -> None:
    ids = list("abcd")
    service = Services("d", {"c": failures, "b": failures})
    store.start_saga("s", [spec(s, max_compensation_retries=limit) for s in ids])
    result = store.run_saga("s", service.handlers)
    check_wire(result)
    n = min(limit, failures + 1)
    assert service.undo == ["c"] * n + ["b"] * n + ["a"]
    assert service.received == [reservation(s) for s in service.undo]
    assert result.compensation_attempts == {"a": 1, "b": n, "c": n, "d": 0}
    if failures >= limit:
        assert result.status == "failed_compensation"
        assert result.compensated_order == ("a",)
        assert result.step_statuses["b"] == result.step_statuses["c"] == "compensation_failed"
    else:
        assert result.status == "compensated"
        assert result.compensated_order == ("c", "b", "a")


def test_exhausted_middle_step_preserves_reverse_success_order(
    store: DistributedSagaCoordinator,
) -> None:
    service = Services("d", {"b": 9})
    store.start_saga(
        "s",
        [spec(s, max_compensation_retries=n) for s, n in zip("abcd", (3, 2, 1, 4), strict=True)],
    )
    receipt = store.run_saga("s", service.handlers)
    assert service.undo == ["c", "b", "b", "a"]
    assert receipt.status == "failed_compensation"
    assert receipt.compensated_order == ("c", "a")
    assert receipt.step_statuses == {
        "a": "compensated",
        "b": "compensation_failed",
        "c": "compensated",
        "d": "failed",
    }
    check_wire(receipt)


# Exercise repeated event types at different positions and attempt numbers.
FORWARD: list[Point] = [("saga_started", None, 1)]
for ordinal in "zca":
    FORWARD.extend([("step_prepare", ordinal, 1), ("step_committed", ordinal, 1)])
HAPPY = [*FORWARD, ("saga_committed", None, 1)]
ROLLBACK: list[Point] = [
    *FORWARD[:-1],
    ("step_failed", "a", 1),
    ("comp_started", "c", 1),
    ("comp_failed", "c", 1),
    ("comp_started", "c", 2),
]
PARTIAL: list[Point] = [
    *ROLLBACK,
    ("comp_failed", "c", 2),
    ("comp_started", "z", 1),
    ("comp_succeeded", "z", 1),
    ("saga_failed_compensation", None, 1),
]
RECOVERED: list[Point] = [
    *ROLLBACK,
    ("comp_succeeded", "c", 2),
    ("comp_started", "z", 1),
    ("comp_succeeded", "z", 1),
    ("saga_compensated", None, 1),
]


@pytest.mark.parametrize(
    ("scenario", "index"),
    [
        (name, i)
        for name, trace in [("commit", HAPPY), ("partial", PARTIAL), ("recover", RECOVERED)]
        for i in range(len(trace))
    ],
)
def test_crash_after_each_durable_event(tmp_path: Path, scenario: str, index: int) -> None:
    trace = {"commit": HAPPY, "partial": PARTIAL, "recover": RECOVERED}[scenario]
    expected = trace[index]
    service = Services(
        "" if scenario == "commit" else "a", {"c": 2 if scenario == "partial" else 1}
    )
    path = tmp_path / "saga.db"
    steps = [spec(s, max_compensation_retries=2) for s in "zca"]
    seen: list[Point] = []

    def stop(event: str, step: str | None, attempt: int) -> bool:
        seen.append((event, step, attempt))
        last = observer.get_receipt("s").log_entries[-1]
        assert (last.seq, last.event, last.step_id, last.attempt) == (
            len(seen),
            event,
            step,
            attempt,
        )
        return seen[-1] == expected

    with DistributedSagaCoordinator(path) as before, DistributedSagaCoordinator(path) as observer:
        before.start_saga("s", steps)
        with pytest.raises(SagaCrashInjected):
            before.run_saga("s", service.handlers, crash_on=stop)
    with DistributedSagaCoordinator(path) as after:
        partial = after.get_receipt("s")
        check_wire(partial)
        assert (
            [(e.event, e.step_id, e.attempt) for e in partial.log_entries]
            == seen
            == trace[: index + 1]
        )
        after.start_saga("s", steps)
        receipt = after.run_saga("s", service.handlers)
        assert receipt.log_entries[: len(seen)] == partial.log_entries
        check_wire(receipt)
    assert service.forward == ["key-z", "key-c", "key-a"]
    assert receipt.forward_attempts == {
        s: 2 if expected[:2] == ("step_prepare", s) else 1 for s in "zca"
    }
    assert service.undo == ([] if scenario == "commit" else ["c", "c", "z"])
    assert service.received == [reservation(s) for s in service.undo]
    assert (
        receipt.status
        == {"commit": "committed", "recover": "compensated", "partial": "failed_compensation"}[
            scenario
        ]
    )
    assert (
        receipt.compensated_order
        == {"commit": (), "recover": ("c", "z"), "partial": ("z",)}[scenario]
    )
    with DistributedSagaCoordinator(path) as terminal:
        assert (
            terminal.run_saga("s", {}, crash_on=lambda *_: pytest.fail("terminal hook")) == receipt
        )


def test_final_compensation_start_can_resume_through_repeated_crashes(tmp_path: Path) -> None:
    path = tmp_path / "saga.db"
    service = Services("b")
    with DistributedSagaCoordinator(path) as store:
        store.start_saga("s", [spec("a", max_compensation_retries=1), spec("b")])
        with pytest.raises(SagaCrashInjected):
            store.run_saga("s", service.handlers, crash_on=lambda e, *_: e == "comp_started")
    observed: list[Any] = []

    def uncertain(step: SagaStepSpec, result: Any) -> None:
        observed.append((step.idempotency_key, digest(result), step.payload.copy()))
        result.clear()
        step.payload.clear()
        raise SagaCrashInjected()

    for _ in range(2):
        with DistributedSagaCoordinator(path) as runner, pytest.raises(SagaCrashInjected):
            runner.run_saga("s", {"book": SagaHandlers(service.execute, uncertain)})
    with DistributedSagaCoordinator(path) as runner:
        receipt = runner.run_saga("s", service.handlers)
    assert observed == [("key-a", digest(reservation("a")), {"item": "a"})] * 2
    assert service.received == [reservation("a")]
    assert receipt.status == "compensated"
    assert receipt.compensation_attempts["a"] == 1
    assert receipt.forward_attempts == {"a": 1, "b": 1}
    check_wire(receipt)


@pytest.mark.parametrize("value", [None, False, 0, "", [], {}, {"nested": [0, None, False]}])
def test_exact_result_survives_reopen(tmp_path: Path, value: Any) -> None:
    path = tmp_path / "saga.db"
    steps = [spec("a"), spec("b", service="reject")]
    service = Services("b")
    handlers = {
        "book": SagaHandlers(lambda _: value, service.compensate),
        "reject": service.handlers["book"],
    }
    with DistributedSagaCoordinator(path) as before:
        before.start_saga("s", steps)
        with pytest.raises(SagaCrashInjected):
            before.run_saga("s", handlers, crash_on=lambda e, *_: e == "step_committed")
    with DistributedSagaCoordinator(path) as after:
        receipt = after.run_saga("s", handlers)
    assert receipt.status == "compensated"
    assert len(service.received) == 1
    assert digest(service.received[0]) == digest(value)
    check_wire(receipt)


def test_real_process_death_between_receiver_commit_and_ack(tmp_path: Path) -> None:
    path = tmp_path / "saga.db"
    receiver = tmp_path / "service.db"
    with DistributedSagaCoordinator(path) as store:
        store.start_saga("s", [spec("a")])
    with closing(sqlite3.connect(receiver)) as db:
        db.execute("CREATE TABLE reservations (key TEXT PRIMARY KEY)")
    code = """
import os, sqlite3, sys
from durable_agent_checkpoint.distributed_saga_coordinator import DistributedSagaCoordinator, SagaHandlers
def execute(step):
    with sqlite3.connect(sys.argv[2]) as db:
        db.execute("INSERT INTO reservations VALUES (?)", (step.idempotency_key,))
    os._exit(71)
with DistributedSagaCoordinator(sys.argv[1]) as runner:
    runner.run_saga("s", {"book": SagaHandlers(execute, lambda *_: None)})
"""
    child = subprocess.run(
        [sys.executable, "-B", "-c", code, str(path), str(receiver)],
        timeout=20,
        check=False,
        capture_output=True,
        env={**os.environ, "PYTHONPATH": os.pathsep.join(sys.path)},
    )
    assert child.returncode == 71, child.stderr

    def reserve(step: SagaStepSpec) -> str:
        with closing(sqlite3.connect(receiver)) as db, db:
            db.execute("INSERT OR IGNORE INTO reservations VALUES (?)", (step.idempotency_key,))
            assert db.execute("SELECT key FROM reservations").fetchall() == [("key-a",)]
        return step.idempotency_key

    with DistributedSagaCoordinator(path) as runner:
        assert runner.get_receipt("s").log_entries[-1].event == "step_prepare"
        receipt = runner.run_saga("s", {"book": SagaHandlers(reserve, lambda *_: None)})
    assert receipt.status == "committed"
    assert receipt.forward_attempts == {"a": 2}
    assert receipt.log_entries[-2].result == "key-a"
    check_wire(receipt)


def test_competing_coordinators_only_dispatch_once(tmp_path: Path) -> None:
    path = tmp_path / "saga.db"
    with DistributedSagaCoordinator(path) as setup:
        setup.start_saga("s", [spec(s) for s in "ab"])
    paused, resume = Event(), Event()
    service = Services()

    def wait_after_prepare(event: str, step: str | None, attempt: int) -> bool:
        if (event, step, attempt) == ("step_prepare", "a", 1):
            paused.set()
            assert resume.wait(10)
        return False

    def run_paused() -> SagaReceipt:
        with DistributedSagaCoordinator(path) as runner:
            return runner.run_saga("s", service.handlers, crash_on=wait_after_prepare)

    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(run_paused)
        try:
            assert paused.wait(10)
            with DistributedSagaCoordinator(path) as other:
                receipt = other.run_saga("s", service.handlers)
        finally:
            resume.set()
        assert future.result(timeout=10) == receipt
    assert service.forward == ["key-a", "key-b"]
    assert receipt.forward_attempts == {"a": 2, "b": 1}
    check_wire(receipt)


@pytest.fixture
def receipt(store: DistributedSagaCoordinator) -> SagaReceipt:
    store.start_saga("s", [spec(s) for s in "abcz"])
    return store.run_saga("s", Services("z", {"c": 3}).handlers)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("saga_id", "other"),
        ("status", "running"),
        ("step_statuses", {"a": "committed"}),
        ("committed_order", ["b", "a", "c"]),
        ("compensated_order", ["a", "b"]),
        ("forward_attempts", {}),
        ("compensation_attempts", {}),
        ("log_entries", []),
        ("chain_head_hash", ZERO),
        ("receipt_hash", ZERO),
    ],
)
def test_tamper_every_receipt_field(receipt: SagaReceipt, field: str, value: Any) -> None:
    data = receipt.model_dump(mode="json")
    data[field] = value
    assert not verify_saga_receipt(SagaReceipt.model_validate(data))
    if field != "receipt_hash":
        data["receipt_hash"] = digest({k: v for k, v in data.items() if k != "receipt_hash"})
        assert not verify_saga_receipt(SagaReceipt.model_validate(data))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("seq", 99),
        ("saga_id", "other"),
        ("step_id", "b"),
        ("event", "comp_started"),
        ("attempt", 10),
        ("result", "another reservation"),
        ("error", "edited"),
        ("prev_hash", ZERO),
        ("entry_hash", ZERO),
    ],
)
def test_tamper_every_entry_field_and_reseal_outer_hash(
    receipt: SagaReceipt, field: str, value: Any
) -> None:
    data = receipt.model_dump(mode="json", exclude={"receipt_hash"})
    data["log_entries"][2][field] = value
    data["receipt_hash"] = digest(data)
    assert not verify_saga_receipt(SagaReceipt.model_validate(data))


@pytest.mark.parametrize(
    "attack",
    [
        "gap",
        "foreign",
        "wrong_attempt",
        "wrong_undo",
        "early_terminal",
        "extra_terminal",
        "drop_failure",
    ],
)
def test_rehashed_impossible_histories(receipt: SagaReceipt, attack: str) -> None:
    data = receipt.model_dump(mode="json", exclude={"receipt_hash"})
    events = data["log_entries"]
    if attack == "gap":
        events[2]["seq"] = 8
    elif attack == "foreign":
        events[2]["saga_id"] = "alien"
    elif attack == "wrong_attempt":
        events[2]["attempt"] += 1
    elif attack == "wrong_undo":
        next(e for e in events if e["event"] == "comp_started")["step_id"] = "a"
    elif attack == "early_terminal":
        events[-1]["event"] = "saga_compensated"
        data["status"] = "compensated"
    elif attack == "extra_terminal":
        events.append({**events[-1], "seq": len(events) + 1})
    else:
        del events[next(i for i, e in enumerate(events) if e["event"] == "step_failed")]
        for seq, entry in enumerate(events, 1):
            entry["seq"] = seq
    head = ZERO
    for entry in events:
        entry["prev_hash"] = head
        head = entry["entry_hash"] = digest({k: v for k, v in entry.items() if k != "entry_hash"})
    data["chain_head_hash"] = head
    data["receipt_hash"] = digest(data)
    assert not verify_saga_receipt(SagaReceipt.model_validate(data))


@pytest.mark.parametrize("field", ["seq", "attempt", "result", "extra"])
def test_verifier_fails_closed_on_bypassed_validation(receipt: SagaReceipt, field: str) -> None:
    entry = receipt.log_entries[0].model_copy(update={field: object()})
    assert not verify_saga_receipt(
        receipt.model_copy(update={"log_entries": (entry, *receipt.log_entries[1:])})
    )


def test_distinct_sagas_share_service_keys_without_sharing_history(
    store: DistributedSagaCoordinator,
) -> None:
    service = Services()
    for saga_id in ("s", "t"):
        store.start_saga(saga_id, [spec("a")])
        store.run_saga(saga_id, service.handlers)
    assert Counter(service.forward) == {"key-a": 2}
    assert store.get_receipt("s").chain_head_hash != store.get_receipt("t").chain_head_hash
