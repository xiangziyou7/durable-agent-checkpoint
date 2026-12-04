# Changelog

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
