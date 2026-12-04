# durable-agent-checkpoint

[中文说明](README.zh-CN.md)

Resume a multi-step agent after a process crash, inspect its history, compact bounded cold prefixes with Merkle epoch receipts, and undo speculative tool calls. Version 1.4.0 runs offline on Python 3.11+ with Pydantic v2 and SQLite. It provides the durable execution component alongside `agent-eval-harness` for evaluation and `mcp-sandbox-guard` for runtime isolation.

## Distributed sagas (v1.4.0)

Register an ordered, nonempty plan with `DistributedSagaCoordinator.start_saga`. Pass a `SagaHandlers` pair for each service to `run_saga`. Each service should deduplicate calls by operation and idempotency key. After a failed step the coordinator compensates committed steps in reverse order. Reopening a terminal saga returns its recorded receipt.

```sh
dac saga-inspect --store orders.sqlite --saga-id order-42 > receipt.json
dac saga-verify --receipt receipt.json
dac export-schemas --version 1.4.0 --out-dir contracts
dac benchmark --check
```

Inspection opens the store read-only. Verification checks the event chain and replays it against the receipt summary. The release includes 17 schemas and 18 benchmark scenarios.

## Lease-protected compaction GC and Merkle epoch receipts (v1.3.0)

Plan and execute deterministic multi-run compaction without disturbing active worker leases, pending HITL approvals, or unfinished sub-runs:

```sh
dac plan-gc --store orders.sqlite --run-id order-42 --keep-last-events 4 --min-events 8 --now 20.0
dac run-gc --store orders.sqlite --run-id order-42 --now 20.0 --leases leases.json --out gc-report.json
dac verify-gc-receipt --receipt receipt.json --pre-events pre-events.json --expected-pre-root <sha256>
dac export-schemas --version 1.3.0 --out-dir contracts
dac benchmark --version 1.3.0 --check
```

`compaction_gc.py` was selected via Best-of-2 + TEX 2x2 cross-evaluation (`293/293` combined adversarial tests). The v1.3.0 bundle exports 14 Draft 2020-12 schemas (retaining all 12 prior contracts byte-identical) and verifies 16 deterministic scenarios (`SHA-256 f0bd4028531a232eb26e6a8989d0d60a2fe8d5b97c64b87b14b89ebab4d17850`).

## Pause a write for approval

Create the request before dispatch. Give each reviewer a separate secret of at least 32 random bytes and load the trusted identity-to-role mapping into the gate. The example assumes the reservation service supplies a `KeyedTool` named `reserve` and atomically records each physical write with its idempotency key.

```python
from durable_agent_checkpoint import (
    ApprovalDecision, ApprovalGate, ApprovalPolicy, SqliteJournalStore, sha256_canonical,
)

args = {"seats": 2}
reviewers = {"alice": ("operator", operator_key), "bob": ("security", security_key)}
with SqliteJournalStore("orders.sqlite") as store:
    gate = ApprovalGate(store, "order-42", approvers=reviewers)
    request = gate.request_approval(
        "seat-review", step_id="book", action_summary="Reserve two seats",
        payload_sha256=sha256_canonical({"tool": reserve.name, "args": args}),
        now_ms=1000, policy=ApprovalPolicy(required_approvals=2),
    )

# Each reviewer signs independently. Deliver each decision to the run owner.
decision = ApprovalDecision.sign(
    request, decision_id="alice-1", approver_id="alice", role="operator",
    verdict="approve", decided_at_ms=1010, key=operator_key,
)
with SqliteJournalStore("orders.sqlite") as store:
    gate = ApprovalGate(store, "order-42", approvers=reviewers)
    gate.record_decision(decision, now_ms=1011)
    # After Bob's signed decision has also been recorded:
    if gate.can_resume("seat-review", expected_payload_sha256=request.payload_sha256, now_ms=1030).valid:
        gate.resume_step("seat-review", reserve, args, now_ms=1030)
```

`dac verify-approval` reads the reviewer map from `--keys` or the file named by `DAC_APPROVAL_KEYS`. Each identity maps to an object with a `role` string and a hex-encoded secret in `key_hex`. Keep this file with the trusted verifier. Supply `--expected-payload-sha256` to check an independently supplied payload. The CLI defaults to Unix epoch milliseconds. Pass `--now-ms` when the workflow uses a logical clock.

```sh
dac verify-approval --store orders.sqlite --run-id order-42 --request-id seat-review --now-ms 1030 --keys reviewers.json
dac prove-checkpoint --store orders.sqlite --run-id order-42 --seq 1 --verify --out proof.json
dac export-schemas --version 1.2.0 --out-dir contracts
```

The proof CLI uses one-based journal sequences. Python proof indices start at zero. To authenticate a checkpoint offline, call `verify_inclusion_proof(proof, event=entry, expected_root=root, expected_size=size, expected_index=index)` with independently retained audit coordinates. The v1.2.0 suite checks 14 scenarios. Its canonical SHA-256 is `dd699a8694f80e448539b25d6dce718e1587dcbc05404058848338ce3755abdc`.

## SQLite stores and repeatable chaos trials

Open a separate connection in each worker. Supply the acquired lease to guard journal, snapshot and receipt writes in the same database.

```python
from durable_agent_checkpoint import SqliteJournalStore, SqliteLeaseStore, ToolReceipt

with SqliteLeaseStore("orders.sqlite") as leases:
    lease = leases.acquire("order-42", "worker-a", 30)
    try:
        with SqliteJournalStore("orders.sqlite", lease=lease) as store:
            with store.transaction():
                store.append_entry("order-42", "main", "total", output_json="42")
                store.record_receipt("order-42", "order-42/total", ToolReceipt(42))
                store.save_snapshot("order-42")
    finally:
        leases.release(lease)
```

```sh
dac sqlite-verify orders.sqlite --json
dac chaos-soak --seed 7 --trials 12 --workers 3 --backend both --json
python benchmarks/run_suite.py --check
dac report --from-benchmark --version 1.2.0 --out audit.html
```

The twelve-trial default covers each of the six crash phases on both storage interfaces. Paired trials use the same worker order, injected failures and virtual time. Each trial reports duplicate physical applications, rejected stale writes, chain validity and agreement with the expected final state. The offline report includes these observations and the SQLite migration audit.

The v1.1.0 suite checks twelve scenarios against the canonical fixture. Benchmark SHA-256 `a39836960a9292c1b683a6fcf991e6d13abc3e81e8dc62066fc826d7c829c2ab`.

## First run

```sh
python -m pip install .
python examples/durable_workflow.py --directory demo
python examples/durable_workflow.py --directory demo
dac inspect --db demo/workflow.sqlite --run-id booking --json
dac verify-chain --db demo/workflow.sqlite --run-id booking
```

The example uses two SQLite databases. One belongs to the runner and the other to a reservation service. It reserves two seats, speculatively reserves a third and releases the extra seat. Running it again retrieves the committed results. The example exposes both the service's transaction and the runner's replay count.

```python
from durable_agent_checkpoint import DurableAgentRunner, ExecutionJournal

def plan(quantity: int) -> dict[str, int]:
    return {"quantity": quantity}

with ExecutionJournal("agent.sqlite") as journal:
    runner = DurableAgentRunner(journal, "order-42")
    runner.run_step("plan", plan, {"quantity": 2}, tool_name="plan-v1")
    snapshot = journal.snapshot("order-42")
    historical = journal.reconstruct_state("order-42", snapshot.at_seq)
```

## Tool contract

### Worker ownership and retry budgets

Acquire a lease before resuming a run from a worker pool. All workers for the run use the same SQLite file and clock domain. Each new acquisition issues a larger fencing token. A renewal keeps the current token. If an old callback completes after takeover, its receipt fails the journal's commit check.

```python
from durable_agent_checkpoint import DurableAgentRunner, ExecutionJournal, LeaseManager, RetryPolicy

with ExecutionJournal("agent.sqlite") as journal:
    manager = LeaseManager(journal)
    lease = manager.acquire("order-42", "worker-a", ttl_seconds=30)
    runner = DurableAgentRunner(journal, "order-42", lease=lease)
    runner.run_step("quote", int, {}, retry_policy=RetryPolicy(max_attempts=3))
    manager.release(lease)
```

Set `retry_policy` on the runner or on an individual step. The default policy retries `TransientStepError` on reads and receiver-deduplicated writes. Each attempt consumes budget before dispatch. After a restart, supply the same policy to resume a pending retry. Use `ExecutionJournal(clock=clock)` with `FakeClock()` and pass `sleep=clock.advance` to the runner for deterministic tests. The async runner accepts an awaitable sleep hook.

```sh
dac leases --db agent.sqlite --run-id order-42 --json
dac release-lease --db agent.sqlite --run-id order-42 --worker-id worker-a --token 1
```

### Step identity

A step owns its key within a branch. Its input digest covers the stable tool name and keyword arguments. Changing a committed input, name or effect kind raises `ReplayDivergenceError` before dispatch. Choose a versioned tool name when implementation changes affect semantics. Inputs and outputs must be JSON values with string object keys and finite numbers. The wire format sorts keys, escapes Unicode and preserves numeric distinctions such as `1` and `1.0`.

| Durable phase at restart | Runner action |
| --- | --- |
| Pending intent | Claim the call and dispatch |
| Running, outcome unknown, read only | Repeat the read |
| Running, outcome unknown, keyed write | Query the optional receiver receipt, then invoke with the same key if necessary |
| Running, outcome unknown, plain write | Raise `IndeterminateEffect` and retain the intent for reconciliation |
| Running, receipt saved | Commit the saved result |
| Committed | Return a freshly decoded copy of the result |

The journal also binds the dispatch protocol to the step. Switching an ambiguous plain write to a keyed callback raises a divergence error. If the receiver independently confirms that the plain write succeeded, stage its authoritative result with `runner.ledger.confirm_result(branch, step, idempotency_key=key, output=result)` and resume the original workflow. The dispatch key is available in the journal entry and in the indeterminate-outcome error.

For exactly-once external effects, pass `KeyedTool(name, apply, lookup)`. The receiver must atomically apply the mutation and save the key and canonical result. The optional lookup returns `ToolReceipt(output)` or `None`. Retain receipts for the full replay lifetime. SQLite cannot determine on its own whether another system applied a call before the process died. For a plain callback the runner guarantees at-most-once dispatch. Resolving its ambiguous outcome requires evidence from the receiver. The same contract applies to compensation. `ToolRejected` attests that a failed request had no effect.

`runner.ledger.counts.replay_hits` counts cache and receiver receipt hits. `fresh_executions` counts invocations in this runner session. Physical writes are measured by the independent receiver during verification. Use one journal connection per worker thread, keep local SQLite files on a filesystem that supports SQLite locking, and give the executor ownership of its transaction boundaries.

## Branches and recovery

`child = runner.fork_branch("candidate", at_seq=seq)` pins a committed parent checkpoint. Reads inherit its state. New step keys on the child stay private to its journal view. A speculative write requires a compensator. Real external effects are visible to their receiver until compensation completes. Call `child.commit_branch()` to atomically promote its state. A parent that advanced past the fork causes `BranchConflict`. Call `child.abandon_branch()` to undo the branch-local delta in reverse commit order. Promoted writes transfer to the parent's saga.

Run the same workflow from its entry point after a restart. Use the same run ID, stable step keys and deterministic control flow. Supply compensators again or call `register_compensation` on the originating branch before resuming a rollback. A compensator receives the committed result as the keyword argument `output`. A definitive step failure starts rollback automatically. For an ambiguous mutation, resolve the original dispatch before closing the branch. Each undo has a separate durable key and receipt. Inspect a historical branch using `journal.reconstruct_state(run_id, at_seq, branch_id)`. Snapshots store canonical state and commit references, allowing reconstruction to start at a checkpoint.

Every event includes the previous run-global event digest and the branch predecessor sequence. `verify_chain` checks contiguous sequence numbers, linkage, event and output digests, and the separately stored head. Detecting replacement of the entire database with an older valid copy requires retaining a trusted head digest outside the database.

## Recovery verifier and benchmark

`RecoveryVerifier().verify(factory)` runs a baseline and injects one crash per observed boundary in both forward and undo calls. The factory receives a fresh directory for each schedule and reopens that same directory on resume. Return a `VerificationCase(workflow, observe)`. The observer supplies independently measured application counts and the keys of currently live effects. The verifier checks the state, workflow output, chain, application identities and branch cleanup. Coverage applies to the supplied deterministic workflow and its observed branches.

| Scenario | Crash schedules | Receiver applications per completed run |
| --- | ---: | ---: |
| single-crash-recovery | 18 | 2 |
| saga-rollback | 24 | 4 |
| branch-isolation | 24 | 4 |

The first six scenarios also check hash-chain tampering, replay divergence and the offline HTML/CLI roundtrip. The v0.1.0 compatibility fixture retains its original six-scenario result.

v0.1.0 Benchmark SHA-256 `07bb8317c86a919c850a35717824b60d241a53327cf954269ac6618ccbff88e9`

The v0.2.0 release benchmark adds two scenarios. The first cancels a task after its receiver has applied a write, reopens the journal, reconciles the receipt and replays a committed child delegation. The second compacts the parent, roundtrips the complete tree through an archive and checks the restored state, trace spans and schema bundle.

v0.2.0 Benchmark SHA-256 `3e2578dc71aed111616fda38bd80b40e741ef0e0fa59a64d1798e217e4c9f0ed`

The v1.0.0 benchmark runs ten scenarios. Scenario 9 exercises simultaneous ownership claims, takeover at expiry and rejection of a stale writer. Scenario 10 verifies three virtual-time dispatches at 0, 2 and 5 seconds and checks that a rejected or ambiguous plain write executes once.

v1.0.0 Benchmark SHA-256 `349d08d173dda0ce23338d36864fece9209531fc973274bfa254ba43a299a09b`

```sh
python benchmarks/run_bench.py --check
dac benchmark --check --json
dac report --from-benchmark --out audit.html
dac replay-diff --db agent.sqlite --run-a order-42 --run-b order-43 --json
```

The report embeds its SVG and styles. The CLI returns 0 on success, 1 for a failed chain or benchmark digest check and 2 for input or storage errors. Install `.[dev]` to run `python -m pytest -q`, `ruff check src tests benchmarks` and `mypy --strict src`. The composite GitHub Action installs the local release and checks its benchmark. CI runs checks on Linux and Windows for Python 3.11, 3.12 and 3.13.

## Async execution, delegation and archives

Use `await runner.arun_step(...)` with an `AsyncDurableAgentRunner`. Both sync and async callbacks can supply keyed apply, lookup and compensation. Fork a child branch with `runner.fork_branch(...)` and finish with `await child.acommit_branch()` or `await child.aabandon_branch()`. Cancellation leaves a durable intent available for the same reconciliation rules as a crash.

```python
from durable_agent_checkpoint import (
    DurableAgentRunner, ExecutionJournal, compact_run, export_run_archive, spawn_subrun,
)

with ExecutionJournal("agent.sqlite") as journal:
    parent = DurableAgentRunner(journal, "order-42")
    result = spawn_subrun(parent, "quote", lambda child: child.run_step("price", int, {}))
    compact_run(journal, parent.run_id, journal.head(parent.run_id)[0])
    manifest = export_run_archive(journal, parent.run_id, "order.jsonl")
```

Keep `manifest.manifest_sha256` independently to authenticate a future restore. The Python importer accepts this pin as `expected_manifest_sha256`. The CLI verifies archive structure, checksums, journal chains and descendant links before restoring.

```sh
dac export-archive --db agent.sqlite --run-id order-42 --out order.jsonl
dac import-archive --db restored.sqlite --input order.jsonl
dac verify-tree --db restored.sqlite --run-id order-42 --json
dac export-otlp --db restored.sqlite --run-id order-42 --out spans.json --base-time-ns 1000
dac export-schemas --out-dir schemas
```

The architecture guide describes the delegation receipt, compaction proof, JSONL wire format and synthetic OTLP timestamps. [Architecture](docs/ARCHITECTURE.md)

Licensed under [Apache-2.0](LICENSE).
