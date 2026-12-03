import asyncio
import json
from concurrent.futures import ThreadPoolExecutor
from io import StringIO
from threading import Barrier

import pytest

from durable_agent_checkpoint import (
    AsyncDurableAgentRunner,
    DurableAgentRunner,
    ExecutionJournal,
    FakeClock,
    LeaseHeldError,
    LeaseManager,
    StaleLeaseError,
    compact_run,
    spawn_subrun,
)
from durable_agent_checkpoint.cli import main


@pytest.mark.parametrize("actor", ["journal", "runner"])
@pytest.mark.parametrize("state", ["expired", "released", "taken_over", "same_worker_reacquired"])
@pytest.mark.parametrize(
    "operation", ["start", "append", "snapshot", "compact", "step", "fork", "rollback"]
)
def test_every_writer_fences_before_commit(tmp_path, actor, state, operation):
    clock = FakeClock(8)
    db = tmp_path / "workers.sqlite"
    with LeaseManager(db, clock=clock) as manager:
        lease = manager.acquire("r", "first", 2)
        with ExecutionJournal(
            db, lease=lease if actor == "journal" else None, clock=clock
        ) as journal:
            runner = DurableAgentRunner(journal, "r", lease=lease if actor == "runner" else None)
            bound = runner.journal
            runner.run_step("existing", int, {})
            if state == "released":
                manager.release(lease)
            elif state == "same_worker_reacquired":
                assert manager.acquire("r", "first", 5).fencing_token == 2
            else:
                clock.advance(2)
                if state == "taken_over":
                    assert manager.acquire("r", "new", 5).fencing_token == 2
            before = bound.head("r")
            writes = {
                "start": lambda: bound.start("r"),
                "append": lambda: bound.append("r", "main", "late"),
                "snapshot": lambda: bound.snapshot("r"),
                "compact": lambda: compact_run(bound, "r", 2),
                "step": lambda: runner.run_step("late", lambda: pytest.fail("stale dispatch"), {}),
                "fork": lambda: runner.fork_branch("trial"),
                "rollback": runner.rollback,
            }
            with pytest.raises(StaleLeaseError):
                writes[operation]()
            assert bound.head("r") == before and runner.state() == {"existing": 0}
            assert bound.verify_chain("r").valid
    db.rename(tmp_path / "closed.sqlite")


def test_competing_connections_grant_one_token_per_generation(tmp_path):
    db = tmp_path / "workers.sqlite"
    clock = FakeClock()
    barrier = Barrier(2)
    with LeaseManager(db, clock=clock):
        pass

    def compete(worker):
        with LeaseManager(db, clock=clock) as manager:
            barrier.wait(timeout=10)
            try:
                return manager.acquire("run", worker, 1)
            except LeaseHeldError:
                return None

    with ThreadPoolExecutor(2) as pool:
        for generation in range(1, 5):
            winners = [lease for lease in pool.map(compete, ["a", "b"]) if lease]
            assert len(winners) == 1 and winners[0].fencing_token == generation
            clock.advance(1)


def test_outer_transaction_checks_expiry_on_return(tmp_path):
    db = tmp_path / "lease.sqlite"
    clock = FakeClock()
    with LeaseManager(db, clock=clock) as manager:
        lease = manager.acquire("r", "w", 1)
        with ExecutionJournal(db, clock=clock) as j:
            r = DurableAgentRunner(j, "r", lease=lease)
            with pytest.raises(StaleLeaseError), j.transaction(write=False):
                r.journal.append("r", "main", "staged")
                clock.advance(1)
            assert j.head("r")[0] == 0


@pytest.mark.parametrize("field", ["run_id", "worker_id", "fencing_token"])
@pytest.mark.parametrize("method", ["renew", "release"])
def test_stale_credentials_cannot_change_owner(field, method):
    clock = FakeClock()
    with LeaseManager(":memory:", clock=clock) as manager:
        lease = manager.acquire("run", "writer", 3)
        forged = lease.model_copy(update={field: 7 if field == "fencing_token" else "other"})
        with pytest.raises(StaleLeaseError):
            if method == "renew":
                manager.renew(forged, 8)
            else:
                manager.release(forged)
        clock.advance(2)
        renewed = manager.renew(lease, 4)
        assert renewed.expires_at == 6 and renewed.fencing_token == lease.fencing_token
        clock.advance(1)
        DurableAgentRunner(manager.journal, "run", lease=lease).run_step("ok", int, {})
        manager.release(renewed)
        assert manager.acquire("run", "writer", 1).fencing_token == 2


@pytest.mark.parametrize("ttl", [0, -1, float("nan"), float("inf"), float("-inf")])
def test_invalid_ttl_preserves_lease(ttl):
    with LeaseManager(":memory:", clock=FakeClock()) as manager:
        with pytest.raises(ValueError):
            manager.acquire("run", "worker", ttl)
        lease = manager.acquire("run", "worker", 1)
        with pytest.raises(ValueError):
            manager.renew(lease, ttl)
        assert manager.inspect()[0]["expires_at"] == 1


def test_lease_cli_and_legacy_inspection(tmp_path):
    db = tmp_path / "journal.sqlite"
    with LeaseManager(db) as manager:
        first = manager.acquire("a", "worker", 60)
        manager.acquire("b", "worker", 60)
    args = ["--db", str(db), "--run-id", "a"]
    out = StringIO()
    assert main(["leases", *args, "--json"], stdout=out) == 0
    assert json.loads(out.getvalue()) == {"leases": [{**first.model_dump(), "status": "active"}]}
    assert main(["release-lease", *args, "--worker-id", "worker", "--token", "2"]) == 2
    assert main(["release-lease", *args, "--worker-id", "worker", "--token", "1"]) == 0
    with LeaseManager(db) as manager:
        assert [row["status"] for row in manager.inspect()] == ["released", "active"]
        assert manager.acquire("a", "other", 1).fencing_token == 2
        with pytest.raises(StaleLeaseError):
            manager.journal.start("a")
    db.rename(tmp_path / "closed.sqlite")


def test_async_receiver_finishes_after_takeover(tmp_path):
    clock = FakeClock()
    db = tmp_path / "workers.sqlite"
    with LeaseManager(db, clock=clock) as manager, ExecutionJournal(db, clock=clock) as j:
        r = AsyncDurableAgentRunner(j, "r", lease=manager.acquire("r", "old", 1))

        async def read():
            clock.advance(1)
            lease = manager.acquire("r", "new", 5)
            other = DurableAgentRunner(manager.journal, "r", lease=lease)
            assert other.run_step("s", lambda: 1, {}, tool_name="service") == 1
            return 2

        with pytest.raises(StaleLeaseError):
            asyncio.run(r.arun_step("s", read, {}, tool_name="service"))
        assert r.state() == {"s": 1} and j.verify_chain("r").valid


def test_delegation_checks_parent_and_child_credentials():
    clock = FakeClock()
    with ExecutionJournal(clock=clock) as j:
        manager = LeaseManager(j)
        parent = DurableAgentRunner(j, "r", lease=manager.acquire("r", "w", 1))
        lease = manager.acquire("c", "w", 5)

        def workflow(child):
            clock.advance(1)
            return child.run_step("late", int, {})

        with pytest.raises(StaleLeaseError):
            spawn_subrun(parent, "child", workflow, child_run_id="c", child_lease=lease)
        assert j.latest("c", "main", "late") is None
        parent = DurableAgentRunner(j, "r", lease=manager.acquire("r", "w2", 5))
        assert (
            spawn_subrun(parent, "child", lambda child: 7, child_run_id="c", child_lease=lease) == 7
        )
