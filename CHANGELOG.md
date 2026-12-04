# Changelog

## [1.4.0]

- Added `DistributedSagaCoordinator` with SQLite WAL recovery, service-handler preflight, reverse compensation, and byte-stable terminal receipts.
- Added `dac saga-inspect` for read-only replay and `dac saga-verify` for offline hash-chain and transition verification.
- Added three saga artifacts to the 17-schema bundle. The 18-scenario release benchmark covers 24 crash boundaries and partial compensation exhaustion.

## [1.3.0]

- Added `compaction_gc` (selected via Best-of-2 + TEX 2x2 cross-evaluation across 293 combined adversarial tests): deterministic multi-run retention planner (`plan_compaction`), atomic lease-protected compaction GC (`execute_compaction_gc`), pending HITL approval & active subrun pinning, and fail-closed `MerkleEpochReceipt` verification (`verify_merkle_epoch_receipt`).
- Added `dac plan-gc`, `dac run-gc`, and `dac verify-gc-receipt` CLI commands with atomic output writing and read-only dry-run enforcement.
- Added the 14-contract `v1.3.0` schema bundle (`schemas/artifact-schemas-1.3.0.json`, adding `CompactionGcReport` and `MerkleEpochReceipt`) and the 16-scenario deterministic benchmark (`V130_SHA256`). All `v0.2.0`–`v1.2.0` schema selectors and benchmark digests remain unchanged.

## [1.2.0]

- Added durable main-branch approval requests with authenticated reviewer decisions, logical expiry, quorum verification, and keyed dispatch after restart.
- Added checkpoint trees, logarithmic inclusion proofs, and append-only prefix verification. The CLI exports proofs with `prove-checkpoint` and audits approvals with `verify-approval`.
- Added the 12-contract schema bundle and the 14-scenario benchmark. Existing schema selectors and benchmark versions retain their previous outputs.

## [1.1.0]

- Added `SqliteJournalStore` for atomic journal, snapshot and receipt storage, read-only database audits and bidirectional migration of run trees.
- Added `SqliteLeaseStore` with run-scoped fencing tokens, renewal, explicit release and deterministic expiration.
- Added seeded chaos trials that reopen journals at crash boundaries, retry transient reads and test takeover using an independent durable receiver.
- Added `dac sqlite-verify`, `dac chaos-soak`, two report schemas and two benchmark scenarios. Select `--version 1.1.0` for the new schema bundle and benchmark report.
- Published the combined eight-model baseline from the v1.0.0 schema exporter alongside the ten-model v1.1.0 bundle.
