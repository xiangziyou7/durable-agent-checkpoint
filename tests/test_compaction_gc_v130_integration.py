"""End-to-end v1.3.0 integration tests for compaction GC, CLI, schemas, and benchmarks."""

from __future__ import annotations

import io
import json
import subprocess
import sys
from pathlib import Path

from durable_agent_checkpoint import (
    CompactionGcReport,
    CompactionPlan,
    CompactionPlanEntry,
    ExecutionJournal,
    FakeClock,
    LeaseManager,
    MerkleEpochReceipt,
    RetentionPolicy,
    __version__,
    build_checkpoint_merkle_tree,
    canonical_json,
    execute_compaction_gc,
    export_artifact_schemas,
    plan_compaction,
    verify_merkle_epoch_receipt,
    write_schema_bundle,
)
from durable_agent_checkpoint._benchmark import (
    V1_SHA256,
    V110_SHA256,
    V120_SHA256,
    V130_SHA256,
    run_benchmarks,
    run_release_suite,
    run_v120_suite,
    run_v130_suite,
)
from durable_agent_checkpoint.cli import main
from durable_agent_checkpoint.html_report import render_report


def _seed_run(db_path: Path, run_id: str, steps: int, *, clock: FakeClock | None = None) -> None:
    with ExecutionJournal(db_path, clock=clock or FakeClock(0.0)) as journal:
        journal.start(run_id)
        for idx in range(steps):
            journal.append(run_id, "main", f"step-{idx}", output_json=json.dumps({"i": idx}))


def test_v130_top_level_exports_and_version() -> None:
    assert tuple(int(part) for part in __version__.split(".")[:2]) >= (1, 3)
    for sym in (
        RetentionPolicy,
        MerkleEpochReceipt,
        CompactionPlanEntry,
        CompactionPlan,
        CompactionGcReport,
        plan_compaction,
        execute_compaction_gc,
        verify_merkle_epoch_receipt,
    ):
        assert sym is not None


def test_cli_plan_gc_run_gc_and_verify_receipt_roundtrip(tmp_path: Path) -> None:
    db_path = tmp_path / "journal.sqlite"
    clock = FakeClock(10.0)
    _seed_run(db_path, "run-a", 10, clock=clock)
    _seed_run(db_path, "run-b", 3, clock=clock)

    with ExecutionJournal(db_path, clock=clock) as journal:
        pre_events = [e.model_dump(mode="json") for e in journal.entries("run-a")]
        pre_root = build_checkpoint_merkle_tree(pre_events).root_hash
        with LeaseManager(journal, clock=clock) as leases:
            lease = leases.acquire("run-a", "gc-worker", 60.0)

    lease_file = tmp_path / "leases.json"
    lease_file.write_text(
        canonical_json({"run-a": lease.model_dump(mode="json")}) + "\n", encoding="utf-8"
    )
    plan_out = tmp_path / "plan.json"
    buf = io.StringIO()
    rc = main(
        [
            "plan-gc",
            "--store",
            str(db_path),
            "--run-id",
            "run-a",
            "--run-id",
            "run-b",
            "--keep-last-events",
            "4",
            "--min-events",
            "8",
            "--now",
            "20.0",
            "--leases",
            str(lease_file),
            "--out",
            str(plan_out),
        ],
        stdout=buf,
    )
    assert rc == 0
    plan = CompactionPlan.model_validate_json(plan_out.read_text(encoding="utf-8"))
    assert plan.compactable_runs == 1
    assert plan.skipped_runs == 1
    assert [e.reason for e in plan.entries] == ["eligible", "below_min_events"]

    # Dry-run leaves journal head untouched.
    dry_buf = io.StringIO()
    assert (
        main(
            [
                "run-gc",
                "--store",
                str(db_path),
                "--run-id",
                "run-a",
                "--now",
                "20.0",
                "--leases",
                str(lease_file),
                "--dry-run",
            ],
            stdout=dry_buf,
        )
        == 0
    )
    dry_report = CompactionGcReport.model_validate_json(dry_buf.getvalue())
    assert dry_report.dry_run is True
    assert dry_report.compacted_run_ids == []
    assert dry_report.receipts == []

    # Execute actual GC and verify sealed MerkleEpochReceipt via CLI.
    run_out = tmp_path / "gc_report.json"
    assert (
        main(
            [
                "run-gc",
                "--store",
                str(db_path),
                "--run-id",
                "run-a",
                "--run-id",
                "run-b",
                "--now",
                "20.0",
                "--leases",
                str(lease_file),
                "--out",
                str(run_out),
            ],
            stdout=io.StringIO(),
        )
        == 0
    )
    gc_report = CompactionGcReport.model_validate_json(run_out.read_text(encoding="utf-8"))
    assert gc_report.dry_run is False
    assert gc_report.compacted_run_ids == ["run-a"]
    assert gc_report.skipped_run_ids == ["run-b"]
    assert len(gc_report.receipts) == 1
    receipt = gc_report.receipts[0]
    assert receipt.fencing_token == lease.fencing_token

    receipt_path = tmp_path / "receipt.json"
    events_path = tmp_path / "pre_events.json"
    receipt_path.write_text(
        canonical_json(receipt.model_dump(mode="json")) + "\n", encoding="utf-8"
    )
    events_path.write_text(canonical_json(pre_events) + "\n", encoding="utf-8")

    ok_buf = io.StringIO()
    assert (
        main(
            [
                "verify-gc-receipt",
                "--receipt",
                str(receipt_path),
                "--pre-events",
                str(events_path),
                "--expected-pre-root",
                pre_root,
            ],
            stdout=ok_buf,
        )
        == 0
    )
    assert json.loads(ok_buf.getvalue()) == {"valid": True}

    # Tampering expected root or receipt fails closed with exit code 1.
    bad_root_buf = io.StringIO()
    assert (
        main(
            [
                "verify-gc-receipt",
                "--receipt",
                str(receipt_path),
                "--pre-events",
                str(events_path),
                "--expected-pre-root",
                "0" * 64,
            ],
            stdout=bad_root_buf,
        )
        == 1
    )
    assert json.loads(bad_root_buf.getvalue()) == {"valid": False}

    # Mutating pre-events fails cryptographic Merkle verification (exit code 1).
    bad_events = list(pre_events)
    bad_events[0] = {**bad_events[0], "step_key": "tampered-step"}
    bad_events_path = tmp_path / "bad_events.json"
    bad_events_path.write_text(canonical_json(bad_events) + "\n", encoding="utf-8")
    bad_events_buf = io.StringIO()
    assert (
        main(
            [
                "verify-gc-receipt",
                "--receipt",
                str(receipt_path),
                "--pre-events",
                str(bad_events_path),
            ],
            stdout=bad_events_buf,
        )
        == 1
    )
    assert json.loads(bad_events_buf.getvalue()) == {"valid": False}

    # Tampering receipt_sha256 or pruned_event_count fails closed at model validation (exit code 2).
    bad_digest = receipt.model_dump(mode="json")
    bad_digest["receipt_sha256"] = ("0" if bad_digest["receipt_sha256"][0] != "0" else "1") + (
        bad_digest["receipt_sha256"][1:]
    )
    bad_digest_path = tmp_path / "bad_digest.json"
    bad_digest_path.write_text(canonical_json(bad_digest) + "\n", encoding="utf-8")
    assert main(["verify-gc-receipt", "--receipt", str(bad_digest_path)], stdout=io.StringIO()) == 2

    tampered = receipt.model_dump(mode="json")
    tampered["pruned_event_count"] = int(tampered["pruned_event_count"]) + 1
    tampered_path = tmp_path / "tampered.json"
    tampered_path.write_text(canonical_json(tampered) + "\n", encoding="utf-8")
    assert main(["verify-gc-receipt", "--receipt", str(tampered_path)], stdout=io.StringIO()) == 2


def test_v130_schema_bundle_and_prior_versions_preserved(tmp_path: Path) -> None:
    s120 = export_artifact_schemas(version="1.2.0")
    s130 = export_artifact_schemas(version="1.3.0")
    assert len(s120) == 12
    assert len(s130) == 14
    for name, schema in s120.items():
        assert canonical_json(s130[name]) == canonical_json(schema)
    assert "CompactionGcReport" in s130
    assert "MerkleEpochReceipt" in s130

    out_dir = tmp_path / "schemas_130"
    idx = write_schema_bundle(out_dir, version="1.3.0")
    assert len(idx) == 14
    assert main(["export-schemas", "--version", "1.3.0", "--out-dir", str(tmp_path / "cli_s")]) == 0
    assert (out_dir / "index.json").read_bytes() == (tmp_path / "cli_s" / "index.json").read_bytes()

    combined = Path(__file__).resolve().parents[1] / "schemas" / "artifact-schemas-1.3.0.json"
    assert combined.is_file()
    loaded = json.loads(combined.read_text(encoding="utf-8"))
    assert len(loaded) == 14


def test_v130_benchmark_and_offline_html_report(tmp_path: Path) -> None:
    assert run_benchmarks(include_v1=True)["sha256"] == V1_SHA256
    assert run_release_suite()["sha256"] == V110_SHA256
    assert run_v120_suite()["sha256"] == V120_SHA256

    suite = run_v130_suite()
    assert suite["sha256"] == V130_SHA256
    assert len(suite["scenarios"]) == 16

    bench_buf = io.StringIO()
    assert main(["benchmark", "--version", "1.3.0", "--check"], stdout=bench_buf) == 0
    assert bench_buf.getvalue().strip() == V130_SHA256

    script = Path(__file__).resolve().parents[1] / "benchmarks" / "run_benchmarks.py"
    proc = subprocess.run(
        [sys.executable, str(script), "--check"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert proc.stdout.strip() == V130_SHA256

    html_path = tmp_path / "report_130.html"
    assert main(["report", "--from-benchmark", "--version", "1.3.0", "--out", str(html_path)]) == 0
    html = html_path.read_text(encoding="utf-8")
    assert html == render_report(suite)
    assert V130_SHA256 in html
    assert "://" not in html
    assert "<script" not in html.lower()
