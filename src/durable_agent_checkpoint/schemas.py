"""Portable artifact contracts and checksums over exact UTF-8 file bytes."""

import hashlib
from pathlib import Path
from typing import Any

from pydantic import TypeAdapter

from ._core import canonical_json
from .approval import ApprovalVerificationResult
from .archive import RunArchiveManifest
from .chaos import ChaosRunReport
from .compaction_gc import CompactionGcReport, MerkleEpochReceipt
from .distributed_saga_coordinator import SagaLogEntry, SagaReceipt, SagaStepSpec
from .journal import ChainVerificationReport, JournalEntry, StateSnapshot
from .lease import WorkerLease
from .merkle import MerkleInclusionProof
from .retry import RetryPolicy
from .sqlite_store import SqliteAuditReport
from .subruns import SubRunTreeReport
from .verifier import VerificationReport


def export_artifact_schemas(*, version: str = "0.2.0") -> dict[str, dict[str, Any]]:
    if version not in ("0.2.0", "1.0.0", "1.1.0", "1.2.0", "1.3.0", "1.4.0"):
        raise ValueError("unknown schema bundle version")
    schemas = {
        model.__name__: {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            **model.model_json_schema(),
        }
        for model in (
            JournalEntry,
            ChainVerificationReport,
            StateSnapshot,
            VerificationReport,
            SubRunTreeReport,
            RunArchiveManifest,
            *((WorkerLease, RetryPolicy) if version != "0.2.0" else ()),
            *((SqliteAuditReport, ChaosRunReport) if version not in ("0.2.0", "1.0.0") else ()),
            *((CompactionGcReport, MerkleEpochReceipt) if version in ("1.3.0", "1.4.0") else ()),
            *((SagaStepSpec, SagaLogEntry, SagaReceipt) if version == "1.4.0" else ()),
        )
    }

    if version in ("1.2.0", "1.3.0", "1.4.0"):
        for name, model in (
            ("approval_verification_result", ApprovalVerificationResult),
            ("merkle_inclusion_proof", MerkleInclusionProof),
        ):
            schemas[name] = {
                "$schema": "https://json-schema.org/draft/2020-12/schema",
                **TypeAdapter(model).json_schema(),
            }
    return schemas


def write_schema_bundle(out_dir: str | Path, *, version: str = "1.0.0") -> dict[str, str]:
    path = Path(out_dir)
    path.mkdir(parents=True, exist_ok=True)
    index = {}
    for name, schema in sorted(export_artifact_schemas(version=version).items()):
        filename = name + ".schema.json"
        data = (canonical_json(schema) + "\n").encode("utf-8")
        (path / filename).write_bytes(data)
        index[filename] = hashlib.sha256(data).hexdigest()
    (path / "index.json").write_bytes((canonical_json(index) + "\n").encode("utf-8"))
    return index
