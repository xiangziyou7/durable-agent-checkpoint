# Durable execution and recovery

## Worker leases in v1.0.0

Each run that opts into leasing owns one row in `worker_leases`. Acquisition takes SQLite's writer lock before reading the current owner, deadline and generation. An unexpired lease rejects a different worker. Every successful acquisition increments the persistent integer, including reacquisition by the same worker. Renewal validates the owner and generation and updates the deadline. Release retains the row and generation. At exact equality with the deadline, the lease has expired.

Suppose A holds token **n** and B acquires **n + 1**. SQLite serializes the two writers. If A commits first, its write precedes B's takeover. If B acquires first, A's transaction observes the newer token and raises `StaleLeaseError`. A guarded journal validates the run, owner, generation and stored deadline while holding the write lock, and checks expiry again just before the outer transaction commits. A failed check rolls back staged events and the head update together. After enrollment, an uncredentialed connection also fails closed for that run. Read-only inspection remains available. Runner views share the connection's transaction checks and retain their own credentials. Delegation checks the parent lease on child writes and accepts a separate `child_lease` for an enrolled child.

Use one worker identity per process and renew before the deadline. All connections to a database must use a shared monotonic time domain. The default is the host's `time.monotonic`. Lease deadlines and pending retry deadlines are meaningful within that clock epoch. For recovery across host reboots or migration, supply a clock with a stable epoch across those transitions. Restore archives into a fresh journal and acquire fresh leases there. Lease ownership stays local to the database. A tool call already in flight can finish after its worker loses the lease. A receiver that needs to fence physical mutations must validate the token at its own write boundary or enforce its idempotency contract.

## Retryability matrix

| Receiver outcome | Read | Keyed write | Plain write |
| --- | --- | --- | --- |
| Configured transient exception | Retry within budget | Look up the receipt, then reapply with the same key if needed | Raise `IndeterminateEffect` |
| `ToolRejected` | Record failure and roll back | Record failure and roll back | Record failure and roll back |
| `ReplayDivergenceError` or `IndeterminateEffect` from a policy-enabled receiver | Stop | Stop | Stop |
| Other unlisted receiver exception | Record failure | Retain unresolved intent | Retain unresolved intent |
| Cancellation or process death | Resume from durable intent within budget | Reconcile the receipt and remaining budget | Require independent confirmation |

Retries are opt-in. A failure of attempt **i** schedules a delay of `min(max_delay_seconds, initial_delay_seconds * backoff_multiplier ** (i - 1))`. With an integer seed, 52 bits of SHA-256 over the canonical pair `[seed, i]` scale the delay by a factor in `[0.5, 1)`. Each attempt writes a hash-linked `@retry/<step>` event before receiver dispatch. A transient failure adds the error, delay and next eligible time. A permanent ambiguous outcome leaves a `@retry-stop/<step>` marker. Archive and compaction preserve these events. The policy fingerprint binds limits, timing, seed and exception classes. Policy JSON represents classes by qualified name. Built-in exceptions and `TransientStepError` can be decoded directly. Supply application-defined classes as Python types.

After interruption, resume waits the remaining delay and counts already claimed attempts toward `max_attempts`. Exhaustion raises `RetryExhaustedError`. A keyed receiver can still supply a receipt for an interrupted final attempt. Provide a synchronous sleep hook to the synchronous runner, or a synchronous or awaitable hook to the asynchronous runner. The production defaults are `time.sleep` and `asyncio.sleep` respectively.

## Dispatch and receipt

A logical step is identified by its run, branch and step key. The dispatch key also binds the stable tool name and canonical arguments. A separate input digest binds the plain or keyed calling convention. The runner checks this contract and the effect kind on replay, including inherited branch results. Canonical JSON sorts object keys, escapes Unicode, preserves numeric types and rejects non-finite numbers.

| Durable event | What can happen next |
| --- | --- |
| No entry | Check the branch and append `PENDING`. |
| `PENDING` | Claim the dispatch by committing `RUNNING` with no output. |
| `RUNNING` without a receipt | Reconcile according to the receiver contract below. |
| `RUNNING` with a receipt | Commit the saved JSON result, including JSON null. |
| `COMMITTED` | Return a freshly decoded result. |
| `FAILED` | Resume rollback of the branch-local committed steps. |

Each intent, receipt and terminal transition has a short SQLite transaction. A writer uses `BEGIN IMMEDIATE` to check the latest durable status and record its claim. User code runs outside the transaction. A second worker can observe that a call is already in flight. Concurrent acknowledgements must agree on the canonical output.

Both runners use the same dispatch state machine. The async runner awaits awaitable results from plain tools, keyed apply and lookup, and compensators. Synchronous callbacks execute on the event-loop thread. Use an async adapter for blocking I/O when cooperative cancellation during that I/O is required. Cancellation propagates to the caller. The last committed phase and any receiver receipt determine the next action. The crash injector visits the same six boundaries on forward steps and undo steps.

## External-effect reconciliation

A read with unknown outcome may run again. For a keyed mutation, the receiver must atomically apply the effect and persist the dispatch key and result. On recovery, lookup can return `ToolReceipt(output)`. A missing receipt permits another apply with the original key. Concurrent applies must also deduplicate at the receiver. Keep receipts for the entire replay lifetime.

An opaque write with a durable intent and no receipt raises `IndeterminateEffect`. Obtain the result from the external receiver and call `runner.ledger.confirm_result(branch, step, idempotency_key=key, output=result)`. The next invocation commits the staged receipt. `ToolRejected` is a receiver assertion that the request had no effect. An ordinary exception from a write leaves the outcome indeterminate.

A fork stores the parent's visible commit references. Promotion checks that the parent still has the forked state, then records promotion and closure atomically. Abandonment records rollback intent and undoes the branch-local delta in reverse commit order. Each write compensation has its own `@undo/` key, intent and receipt. A read is removed with a `ROLLED_BACK` event. After a restart, register any required compensators on their originating branches.

## Hash chain and external pins

The sequence is global within each run. Every event includes the previous entry digest, a branch predecessor sequence, and the digest of its canonical output. The entry digest covers every serialized field except the entry digest itself. Inserting the event and updating `heads(run_id, seq, digest)` commit together. Verification starts at 64 zeroes, checks sequence continuity, predecessor bounds, linkage and content digests, and compares the final pair with the stored head.

An operator who needs rollback or replacement detection should retain the run identifier, sequence and head digest in a separate trusted store. For a tree archive, retain the manifest digest there. Someone who can replace the entire journal or archive can also replace its internal checksums. Supply the external digest to `import_run_archive(..., expected_manifest_sha256=pin)` when restoring.

## Parent and child runs

`spawn_subrun(parent, step_key, workflow)` is a keyed write on the parent. By default the child idempotency key is the SHA-256 of the canonical parent identity tuple. The child run ID also incorporates that key. Callers may supply stable explicit values. Creation of the parent edge and the reciprocal child origin is one SQLite transaction. An existing run ID cannot be claimed by a new edge.

A child workflow receives a runner with its own run-global sequence and may delegate again. Until the child returns, recovery can re-enter the child workflow, whose durable steps replay independently. Put external work inside durable steps. The child terminal entry and the parent's receipt are committed together after checking for unresolved steps and open branches. The receipt pins the child run ID, terminal entry digest and output digest. A terminal child permits snapshots and compaction. Replaying a committed delegation verifies the child chain and receipt before returning the parent result.

A failed child can require compensation before the parent can resolve its outstanding call. Use the child's run ID to re-register missing compensators and resume rollback. A successful child that performed external writes needs an application-supplied compensator if its parent later rolls back the delegation.

`verify_subrun_tree` reads one consistent snapshot. It walks all reachable edges, checks every chain and receipt, and reports repeated children, cycles, missing origins and incomplete failure compensation. An open child whose parent dispatch is still in flight can have a valid chain and no terminal receipt. An archive can preserve such an in-flight run or a failed saga for recovery.

## Compaction proof and archive format

For a retained sequence **k**, the anchor is the digest of event **k - 1**, or the genesis digest for **k = 1**. Compaction verifies the source chain, materializes each existing branch's state at **k**, and appends a hashed `@compact` entry containing the boundary, anchor and snapshots. In the same transaction it packs events **1..k - 1** into a compressed canonical JSON array in the additive `prefixes` table, deletes those rows from the hot `entries` table and verifies the result. Repeating a boundary returns the existing anchor.

Verification decodes the prefix, checks its count and last digest, then verifies the full event chain across the storage boundary. Event **k** must name the anchor as its previous digest. The separately stored boundary and anchor must match the hashed checkpoint entry. Existing sequence numbers and reference targets survive packing. Historical reads, outstanding writes and branch compensation can still resolve pre-boundary events. SQLite may retain freed database pages for reuse. Compaction advances the head by one checkpoint event.

An archive contains canonical UTF-8 JSON objects terminated by LF, ordered by run ID and sequence. Entry records contain one `entry` member. The final `manifest` record stores the format, root, every run's trusted head, the SHA-256 of the exact preceding bytes, and the digest of the canonical manifest fields preceding the digest calculation. Snapshots, delegation receipts and compaction anchors travel as journal events. Compression bytes and filesystem paths are absent from the format.

Import validates canonical bytes, manifest, all chains and tree linkage in a staging journal. The target transaction restores all reachable runs together. An identical valid run can be imported again. A conflicting run aborts the import, preserving the target. A read-only v0.1.0 database can be inspected directly. Opening it for writing adds the prefix table and retains the original entry and head columns.

## Portable artifacts

`write_schema_bundle` and `dac export-schemas` write eight Draft 2020-12 schemas in v1.0.0, including `WorkerLease` and `RetryPolicy`. The canonical UTF-8 `index.json` maps filenames to SHA-256 digests of the complete files, including their final LF. Select `version="0.2.0"` or CLI option `--version 0.2.0` for the original six contracts. The in-memory API `export_artifact_schemas()` retains its six-contract default for existing callers. Pass `version="1.0.0"` to retrieve all eight.

`export_run_otlp(journal, run_id, base_time_ns=...)` returns OTLP/JSON resource spans. One trace contains a run span and an event span for each sequence. Event links identify branch predecessors. Attributes distinguish retries, compensation, branch control and ordinary steps. Repeated unreceipted running intents identify observed retries. Older journals only expose the events they recorded. IDs derive from the run and sequence. Synthetic nanosecond intervals derive from the supplied base and sequence order. They encode ordering and carry no measurement of wall-clock latency.

## SQLite WAL storage and fencing

`SqliteJournalStore` extends the disk-backed `ExecutionJournal`. Both use the same canonical JSON encoder, SHA-256 chain, compaction anchors and per-run head. A connection enables foreign keys, WAL, full synchronous commits and a 5-second busy timeout. Readers can inspect a consistent snapshot while another process appends. Each worker owns and closes its connection.

The store writes a snapshot event and its queryable snapshot row atomically. A snapshot row carries the branch, sequence, canonical state and digest. A receipt binds a globally unique idempotency key to the run and canonical output. The same receipt can be recorded repeatedly, including a JSON null result. A conflicting result aborts the write. An external receiver must commit its own physical effect and receipt together. The database audit performs SQLite structural and foreign-key checks, verifies run chains against their heads, cross-checks indexed snapshots against the journal and recomputes receipt digests.

Export reads the root and reachable children in one read transaction. Import accepts an open journal, an exported directory or a database path. The destination verifies chains, restores entries and compaction boundaries, indexes snapshot events, verifies receipts and copies lease records in one transaction. A divergent destination head or receipt rolls the import back. The exported database opens in v1.0.0. Live lease deadlines require the original monotonic clock domain. A migrated copy and its source have independent ownership tables after migration.

`SqliteLeaseStore.acquire` serializes competing claims with `BEGIN IMMEDIATE`. Renew and release require the active owner and token. Expiration marks the row released and retains its token high-water mark. The journal validates its bound lease inside the write transaction and again at commit, so a delayed worker cannot publish after expiry. `validate_fencing_token` reports authority at the instant of the read. Pass the lease to the writer for atomic enforcement.

## Deterministic chaos trials

A local `random.Random(seed)` shuffles a deck of the six public `CrashPhase` values. Each draw selects the worker order, input, number of transient read failures and retry jitter seed. With `backend="both"`, adjacent trials execute the same draw on the original file journal and the extended SQLite store. Twelve trials exercise the complete deck on both. A shorter run executes the requested prefix. A single worker recovers under a new lease generation.

Each trial gives its receiver an independent durable database. The runner retries the transient read through `RetryPolicy`, then injects a crash in the keyed write. The trial closes the journal, tries a claim while the lease is active, advances `FakeClock` to expiry and hands the run to the next owner. Each displaced credential attempts a write. The observer counts a rejection only when the token advanced and the head stayed fixed. The final owner reopens the journal and resumes the workflow.

The report compares reconstructed state, physical application counts and live receiver keys with the expected result derived from the trial input. It records the verified chain head, observed retries and rejection counts for each trial. Reports use logical worker IDs and omit wall-clock times and temporary filenames, so identical profiles yield identical canonical JSON bytes.

## Versioned release artifacts

The v1.1.0 schema export adds `ChaosRunReport` and `SqliteAuditReport`. The combined JSON files use sorted canonical keys and one trailing LF. The v1.0.0 tag published individual schemas through its exporter. The combined eight-model baseline in this release reproduces that exporter and pins its exact bytes in the compatibility tests.

## Durable approval of a main-branch step

`ApprovalGate` accepts the file-backed `ExecutionJournal` (also exported as `JournalStore`) or `SqliteJournalStore`. Each request reserves its main-branch step before the first dispatch. The event uses a reserved step key, the request ID and an `APPROVAL_REQUESTED` payload. The caller may close the database immediately after the method returns. Repeating the same request returns its recorded state. Reusing its identifiers with a different contract fails.

A reviewer authenticates a decision with HMAC-SHA-256 over canonical JSON containing a domain tag, the immutable request contract, and every decision field except the MAC itself. This binds the payload digest, run, step, policy, time window, decision ID, reviewer, role, verdict, reason and decision time. The host supplies its trusted identity-to-role mapping and an independent secret for each reviewer. The symmetric verifier has signing authority and needs the same secret material when auditing historical decisions. Journal entries contain only the decisions and their MACs.

Recording a decision verifies the journal chain and replays the request inside one write transaction. Each accepted decision has a unique ID within its request. The policy controls whether an identity may contribute multiple decisions. A rejection closes a pending request immediately. Reaching quorum also closes voting. The host supplies monotonically advancing logical milliseconds. The interval includes creation and excludes expiry. A late submission durably expires a pending request by default. With `fail_closed_on_expiry=False`, the late submission raises and preserves the pending record. Both policies deny resume at or after the deadline. Read-only audits evaluate the stored state at the supplied instant.

The main-branch runner checks the reservation while acquiring the step intent. `resume_step` verifies the exact tool name and detached arguments and dispatches through the existing journal and receipt protocol. Concurrent or repeated resumes use the same receiver idempotency key. The receiver owns atomic application of the physical effect and publication of its receipt. The authorization check uses the host's time at admission. The receiver can finish later.

## Checkpoint inclusion and prefix consistency

The Merkle tree uses journal order and the complete canonical event bytes, including the linear chain digests. A leaf hashes a zero byte followed by those bytes. An interior node hashes a byte of value one followed by its two raw 32-byte child hashes. At each level an unpaired rightmost node advances unchanged. The empty tree root is SHA-256 of the empty byte string.

Building the tree costs O(N) time and space. Retaining its levels lets `tree.inclusion_proof(index)` generate each subsequent proof in O(log N). The verifier derives the expected sibling positions from the index and tree size and checks each level, the root and the canonical proof checksum. An independent auditor supplies its trusted root, size, index and original checkpoint to authenticate the claimed membership. The CLI validates the journal in a read transaction before constructing a proof.

`verify_append_only_extension(old_size, old_root, events)` recomputes the proposed prefix from the extended journal and returns both sizes and roots with the comparison result. This operation reads the extended journal in O(N) time. The v1.2.0 schema selector adds `approval_verification_result` and `merkle_inclusion_proof` to the ten v1.1.0 contracts.

## Lease-protected compaction GC and Merkle epoch receipts (v1.3.0)

`compaction_gc.py` builds a deterministic multi-run retention planner (`plan_compaction`) and transactional executor (`execute_compaction_gc`) on top of `compact_run`, `LeaseManager`, `ApprovalGate` event records, `SubRunLink` receipts, and `CheckpointMerkleTree`.

Evaluation follows a strict fail-closed precedence per deduplicated, sorted run ID: `unknown_run` -> `integrity_error` -> `stale_lease` / `active_lease_held` -> `below_min_events` -> `already_compacted` -> `pinned_by_pending_approval` / `pinned_by_active_subrun` -> `eligible`. Active worker leases block compaction unless the caller supplies a matching, unexpired `WorkerLease` whose fencing token is re-verified inside the atomic write boundary and recorded in the emitted `MerkleEpochReceipt`. If a lease expires mid-write, only that run's compaction rolls back while healthy runs in the same batch commit cleanly.

Pending HITL approval requests and unresolved sub-run spawns pin `retain_from_seq <= pin_seq` so unresolved governance records remain in hot `entries`. Before packing each eligible prefix, the executor seals `pre_merkle_root` over the full pre-compaction event stream, `pruned_prefix_root` over `pre_events[:retain_from_seq - 1]`, and `anchor_prev_sha256` into `MerkleEpochReceipt`. `verify_merkle_epoch_receipt` validates arithmetic invariants, canonical digest integrity, internal entry hashes (including raw dict evidence), and Merkle roots fail-closed. The v1.3.0 schema selector adds `CompactionGcReport` and `MerkleEpochReceipt` (14 schemas total) and extends the deterministic benchmark to 16 scenarios (`V130_SHA256`).
