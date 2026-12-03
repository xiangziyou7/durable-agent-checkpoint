# Durable execution and recovery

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

`write_schema_bundle` writes the six Pydantic artifact contracts as Draft 2020-12 schemas and an `index.json` mapping filenames to SHA-256 digests of the complete files, including their final LF.

`export_run_otlp(journal, run_id, base_time_ns=...)` returns OTLP/JSON resource spans. One trace contains a run span and an event span for each sequence. Event links identify branch predecessors. Attributes distinguish retries, compensation, branch control and ordinary steps. Repeated unreceipted running intents identify observed retries. Older journals only expose the events they recorded. IDs derive from the run and sequence. Synthetic nanosecond intervals derive from the supplied base and sequence order. They encode ordering and carry no measurement of wall-clock latency.
