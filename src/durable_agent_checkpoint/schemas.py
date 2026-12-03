"""Portable artifact contracts and checksums over exact UTF-8 file bytes."""

import hashlib
from pathlib import Path
from typing import Any

from ._core import canonical_json
from .archive import RunArchiveManifest
from .journal import ChainVerificationReport, JournalEntry, StateSnapshot
from .subruns import SubRunTreeReport
from .verifier import VerificationReport


def export_artifact_schemas() -> dict[str, dict[str, Any]]:
    return {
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
        )
    }


def write_schema_bundle(out_dir: str | Path) -> dict[str, str]:
    path = Path(out_dir)
    path.mkdir(parents=True, exist_ok=True)
    index = {}
    for name, schema in sorted(export_artifact_schemas().items()):
        filename = name + ".schema.json"
        data = (canonical_json(schema) + "\n").encode("utf-8")
        (path / filename).write_bytes(data)
        index[filename] = hashlib.sha256(data).hexdigest()
    (path / "index.json").write_bytes((canonical_json(index) + "\n").encode("utf-8"))
    return index
