"""Console entry points. Inspection opens existing databases read-only."""

import argparse
import json
import os
import sqlite3
import sys
import time
from collections.abc import Callable, Sequence
from contextlib import nullcontext
from dataclasses import asdict
from pathlib import Path
from typing import Any, TextIO

from pydantic import TypeAdapter

from ._benchmark import (
    V1_SHA256,
    V110_SHA256,
    V120_SHA256,
    V130_SHA256,
    V140_SHA256,
    run_benchmarks,
    run_release_suite,
    run_v120_suite,
    run_v130_suite,
    run_v140_suite,
)
from ._core import CheckpointError, canonical_json
from .approval import ApprovalGate
from .archive import _output, _restore, _validated_archive, export_run_archive
from .chaos import ChaosProfile, run_chaos_soak
from .compaction_gc import (
    MerkleEpochReceipt,
    RetentionPolicy,
    execute_compaction_gc,
    plan_compaction,
    verify_merkle_epoch_receipt,
)
from .distributed_saga_coordinator import (
    DistributedSagaCoordinator,
    SagaReceipt,
    verify_saga_receipt,
)
from .html_report import render_report
from .journal import ExecutionJournal
from .lease import FakeClock, LeaseManager, WorkerLease
from .merkle import generate_inclusion_proof, verify_inclusion_proof
from .otlp import export_run_otlp
from .schemas import write_schema_bundle
from .sqlite_store import SqliteJournalStore
from .subruns import verify_subrun_tree


def _json_arg(value: str) -> tuple[Any, Path | None]:
    """Read a JSON object or array, supplied inline or as a UTF-8 file."""

    def unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        fields = dict(pairs)
        if len(fields) != len(pairs):
            raise ValueError("duplicate JSON field")
        return fields

    path = None if value.lstrip().startswith(("{", "[")) else Path(value)
    return json.loads(path.read_bytes() if path else value, object_pairs_hook=unique_fields), path


def _gc(args: argparse.Namespace, stdout: TextIO | None) -> int:
    path = args.store / "journal.sqlite" if args.store.is_dir() else args.store
    if not path.is_file():
        raise ValueError("journal does not exist")
    preview = args.command == "plan-gc" or args.dry_run
    policy = RetentionPolicy(
        keep_last_events=args.keep_last_events,
        min_events_to_compact=args.min_events,
        require_merkle_epoch_seal=not args.no_seal,
    )
    leases = None
    if args.leases is not None:
        raw, source = _json_arg(args.leases)
        leases = TypeAdapter(dict[str, WorkerLease]).validate_python(raw, strict=True)
        if source and args.out and args.out.exists() and args.out.samefile(source):
            raise ValueError("output overlaps lease credentials")
    clock = time.monotonic if args.now is None else FakeClock(args.now)
    with ExecutionJournal(path, readonly=preview, clock=clock) as journal:
        if args.out:
            journal.check_output_path(args.out)
            if args.out.is_dir():
                raise ValueError("output must be a file")
        with _output(args.out) if args.out else nullcontext(None) as stream:
            artifact = (
                plan_compaction(journal, args.run_id, policy, leases=leases)
                if args.command == "plan-gc"
                else execute_compaction_gc(
                    journal, args.run_id, policy, leases=leases, dry_run=preview
                )
            )
            encoded = canonical_json(artifact.model_dump(mode="json"))
            if stream is None:
                print(encoded, file=stdout)
            else:
                stream.write((encoded + "\n").encode("utf-8"))
    return 0


def _verify_gc(args: argparse.Namespace, stdout: TextIO | None) -> int:
    raw, _ = _json_arg(args.receipt)
    receipt = MerkleEpochReceipt.model_validate(raw, strict=True)
    events = None
    if args.pre_events is not None:
        events, _ = _json_arg(args.pre_events)
        if not isinstance(events, list) or not all(isinstance(e, dict) for e in events):
            raise ValueError("expected an array of pre-compaction journal entries")
    valid = receipt.model_fields_set == MerkleEpochReceipt.model_fields.keys() and (
        verify_merkle_epoch_receipt(
            receipt, pre_events=events, expected_pre_root=args.expected_pre_root
        )
    )
    print(canonical_json({"valid": valid}), file=stdout)
    return int(not valid)


def main(argv: Sequence[str] | None = None, *, stdout: TextIO | None = None) -> int:
    parser = argparse.ArgumentParser(prog="dac")
    subs = parser.add_subparsers(dest="command", required=True)
    schemas = subs.add_parser("export-schemas")
    schemas.add_argument("--out-dir", type=Path, required=True)
    versions = ("1.0.0", "1.1.0", "1.2.0", "1.3.0", "1.4.0")
    schemas.add_argument("--version", choices=("0.2.0", *versions), default="1.0.0")
    saga_verify = subs.add_parser("saga-verify")
    saga_verify.add_argument("--receipt", required=True, help="receipt JSON, inline or by path")
    saga_inspect = subs.add_parser("saga-inspect")
    saga_inspect.add_argument("--store", type=Path, required=True)
    saga_inspect.add_argument("--saga-id", required=True)
    defaults = RetentionPolicy()
    for name in ("plan-gc", "run-gc"):
        gc = subs.add_parser(name)
        gc.add_argument("--store", type=Path, required=True)
        gc.add_argument("--run-id", action="append", required=True)
        gc.add_argument("--keep-last-events", type=int, default=defaults.keep_last_events)
        gc.add_argument("--min-events", type=int, default=defaults.min_events_to_compact)
        gc.add_argument("--now", type=float, help="fixed time in the journal's lease clock domain")
        gc.add_argument("--leases", help="JSON map from run ID to WorkerLease, inline or by path")
        gc.add_argument("--out", type=Path)
        if name == "run-gc":
            gc.add_argument("--dry-run", action="store_true")
            gc.add_argument("--no-seal", action="store_true")
        else:
            gc.set_defaults(dry_run=False, no_seal=False)
    receipt = subs.add_parser("verify-gc-receipt")
    receipt.add_argument("--receipt", required=True, help="receipt JSON, inline or by path")
    receipt.add_argument("--pre-events", help="pre-compaction event array, inline or by path")
    receipt.add_argument("--expected-pre-root")
    for name in ("verify-approval", "prove-checkpoint"):
        check = subs.add_parser(name)
        check.add_argument("--store", type=Path, required=True)
        check.add_argument("--run-id", required=True)
        check.add_argument("--out", type=Path)
        if name == "verify-approval":
            check.add_argument("--request-id", required=True)
            check.add_argument("--now-ms", type=int)
            check.add_argument(
                "--keys",
                type=Path,
                default=os.environ.get("DAC_APPROVAL_KEYS"),
                help="trusted reviewer credentials JSON",
            )
            check.add_argument("--expected-payload-sha256")
        else:
            check.add_argument("--seq", type=int, required=True)
            check.add_argument("--verify", action="store_true")
    audit = subs.add_parser("sqlite-verify")
    audit.add_argument("db", type=Path)
    audit.add_argument("--json", action="store_true")
    chaos = subs.add_parser("chaos-soak")
    chaos.add_argument("--seed", type=int, default=7)
    chaos.add_argument("--trials", type=int, default=12)
    chaos.add_argument("--workers", type=int, default=3)
    chaos.add_argument("--backend", choices=("both", "file", "sqlite"), default="both")
    chaos.add_argument("--json", action="store_true")
    restore = subs.add_parser("import-archive")
    restore.add_argument("--db", type=Path, required=True)
    restore.add_argument("--input", type=Path, required=True)
    for name in (
        "inspect",
        "verify-chain",
        "replay-diff",
        "benchmark",
        "report",
        "verify-tree",
        "export-archive",
        "export-otlp",
        "leases",
        "release-lease",
    ):
        sub = subs.add_parser(name)
        if name in ("benchmark", "report"):
            sub.add_argument(
                "--version",
                choices=versions,
                default=versions[-1] if name == "benchmark" else "1.0.0",
            )
        if name == "report":
            sub.add_argument("--from-benchmark", action="store_true", required=True)
            sub.add_argument("--out", type=Path, required=True)
            continue
        if name in ("export-otlp", "export-archive"):
            sub.add_argument("--out", type=Path, required=True)
        if name == "export-otlp":
            sub.add_argument("--base-time-ns", type=int, default=0)
        sub.add_argument("--json", action="store_true")
        if name == "benchmark":
            sub.add_argument("--check", action="store_true")
        else:
            sub.add_argument("--db", type=Path, required=True)
            if name == "replay-diff":
                sub.add_argument("--run-a", required=True)
                sub.add_argument("--run-b", required=True)
            else:
                sub.add_argument("--run-id", required=name != "leases")
            if name == "release-lease":
                sub.add_argument("--worker-id", required=True)
                sub.add_argument("--token", type=int, required=True)
    args = parser.parse_args(argv)
    rc = 0
    try:
        result: dict[str, Any]
        if args.command == "saga-verify":
            try:
                raw, _ = _json_arg(args.receipt)
                saga_receipt = SagaReceipt.model_validate_json(canonical_json(raw), strict=True)
                valid = verify_saga_receipt(saga_receipt)
            except (OSError, TypeError, ValueError):
                valid = False
            print(canonical_json({"valid": valid}), file=stdout)
            return int(not valid)
        if args.command == "saga-inspect":
            with DistributedSagaCoordinator(args.store, readonly=True) as coordinator:
                saga_receipt = coordinator.get_receipt(args.saga_id)
            print(canonical_json(saga_receipt.model_dump(mode="json")), file=stdout)
            return 0
        if args.command in ("plan-gc", "run-gc"):
            return _gc(args, stdout)
        if args.command == "verify-gc-receipt":
            return _verify_gc(args, stdout)
        if args.command == "export-schemas":
            write_schema_bundle(args.out_dir, version=args.version)
            return 0
        if args.command in ("verify-approval", "prove-checkpoint"):
            path = args.store / "journal.sqlite" if args.store.is_dir() else args.store
            with ExecutionJournal(path, readonly=True) as journal, journal.transaction(write=False):
                if args.out:
                    journal.check_output_path(args.out)
                if args.command == "verify-approval":
                    credentials = {}
                    if args.keys:
                        if args.out and args.out.exists() and args.out.samefile(args.keys):
                            raise ValueError("output overlaps reviewer credentials")
                        keyring = json.loads(args.keys.read_bytes())
                        if not isinstance(keyring, dict):
                            raise TypeError("expected reviewer credential map")
                        for identity, item in keyring.items():
                            if (
                                not isinstance(item, dict)
                                or not isinstance(item.get("role"), str)
                                or not isinstance(item.get("key_hex"), str)
                            ):
                                raise TypeError("invalid reviewer credential")
                            credentials[identity] = (item["role"], bytes.fromhex(item["key_hex"]))
                    gate = ApprovalGate(journal, args.run_id, approvers=credentials)
                    now_ms = time.time_ns() // 1_000_000 if args.now_ms is None else args.now_ms
                    if args.expected_payload_sha256 is None:
                        verified = gate.verify_recorded_approval(args.request_id, now_ms=now_ms)
                    else:
                        verified = gate.can_resume(
                            args.request_id,
                            now_ms=now_ms,
                            expected_payload_sha256=args.expected_payload_sha256,
                        )
                    result = asdict(verified)
                    rc = int(not verified.valid)
                else:
                    chain = journal.verify_chain(args.run_id)
                    if not chain.valid:
                        raise ValueError(chain.reason)
                    events = journal.entries(args.run_id)
                    proof = generate_inclusion_proof(events, args.seq - 1)
                    if args.verify and not verify_inclusion_proof(
                        proof, event=events[args.seq - 1]
                    ):
                        raise ValueError("inclusion proof verification failed")
                    result = asdict(proof)
                    result["steps"] = list(result["steps"])
                encoded = canonical_json(result)
                if args.out:
                    args.out.write_bytes((encoded + "\n").encode())
                else:
                    print(encoded, file=stdout)
                return rc
        if args.command == "release-lease":
            if not args.db.is_file():
                raise ValueError("journal does not exist")
            with LeaseManager(args.db) as manager:
                manager.release(
                    WorkerLease(
                        run_id=args.run_id,
                        worker_id=args.worker_id,
                        fencing_token=args.token,
                        expires_at=0,
                    )
                )
            return 0
        if args.command == "import-archive":
            with (
                _validated_archive(args.input) as (stage, manifest),
                ExecutionJournal(args.db) as target,
            ):
                _restore(target, stage, manifest)
            return 0
        if args.command == "sqlite-verify":
            with SqliteJournalStore(args.db, readonly=True) as store:
                audit_report = store.audit_database()
            result = audit_report.model_dump(mode="json")
            rc = int(not audit_report.valid)
        elif args.command == "chaos-soak":
            soak = run_chaos_soak(
                ChaosProfile(
                    seed=args.seed, trials=args.trials, workers=args.workers, backend=args.backend
                )
            )
            result = soak.model_dump(mode="json")
            rc = int(not soak.valid)
        elif args.command in ("benchmark", "report"):
            suites: dict[str, tuple[Callable[[], dict[str, Any]], str]] = {
                "1.0.0": (lambda: run_benchmarks(include_v1=True), V1_SHA256),
                "1.1.0": (run_release_suite, V110_SHA256),
                "1.2.0": (run_v120_suite, V120_SHA256),
                "1.3.0": (run_v130_suite, V130_SHA256),
                "1.4.0": (run_v140_suite, V140_SHA256),
            }
            suite, digest = suites[args.version]
            result = suite()
            if args.command == "report":
                args.out.write_bytes(render_report(result).encode("utf-8"))
                return 0
            if args.check and result["sha256"] != digest:
                rc = 1
            if not args.json:
                print(result["sha256"], file=stdout)
                return rc
        else:
            with ExecutionJournal(args.db, readonly=True) as j, j.transaction(write=False):
                if args.command == "export-archive":
                    export_run_archive(j, args.run_id, args.out)
                    return 0
                if args.command == "export-otlp":
                    j.check_output_path(args.out)
                    spans = export_run_otlp(j, args.run_id, base_time_ns=args.base_time_ns)
                    args.out.write_bytes((canonical_json(spans) + "\n").encode("utf-8"))
                    return 0
                if args.command == "leases":
                    result = {"leases": LeaseManager(j).inspect(args.run_id)}
                elif args.command == "verify-tree":
                    tree = verify_subrun_tree(j, args.run_id)
                    result = tree.model_dump(mode="json")
                    rc = int(not tree.valid)
                elif args.command == "inspect":
                    result = {
                        "run_id": args.run_id,
                        "state": j.reconstruct_state(args.run_id),
                        "entries": [e.model_dump() for e in j.entries(args.run_id)],
                    }
                elif args.command == "verify-chain":
                    report = j.verify_chain(args.run_id)
                    result = report.model_dump()
                    rc = int(not report.valid)
                else:
                    a, b = (j.reconstruct_state(run) for run in (args.run_a, args.run_b))
                    result = {
                        "added": {k: b[k] for k in b.keys() - a.keys()},
                        "removed": {k: a[k] for k in a.keys() - b.keys()},
                        "changed": {
                            k: [a[k], b[k]]
                            for k in a.keys() & b.keys()
                            if canonical_json(a[k]) != canonical_json(b[k])
                        },
                    }
        print(
            canonical_json(result) if args.json else json.dumps(result, indent=2, sort_keys=True),
            file=stdout,
        )
        return rc
    except (CheckpointError, sqlite3.Error, KeyError, TypeError, ValueError, OSError) as exc:
        print(f"dac: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
