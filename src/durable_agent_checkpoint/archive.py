"""Canonical JSONL transport and lossless cold storage for journal prefixes."""

import hashlib
import json
import os
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import IO, Literal

from ._core import CheckpointModel, IntegrityError, canonical_json, sha256_canonical
from .journal import ExecutionJournal, JournalEntry, StateSnapshot
from .subruns import _inspect_tree


class ArchiveHead(CheckpointModel):
    seq: int
    head_sha256: str


class RunArchiveManifest(CheckpointModel):
    format: Literal["dac.archive.v1"] = "dac.archive.v1"
    root_run_id: str
    heads: dict[str, ArchiveHead]
    payload_sha256: str
    manifest_sha256: str


class CompactionAnchor(CheckpointModel):
    run_id: str
    retain_from_seq: int
    anchor_prev_sha256: str
    snapshots: dict[str, StateSnapshot]


def _check_chain(journal: ExecutionJournal, run: str) -> None:
    chain = journal.verify_chain(run)
    if not chain.valid:
        raise IntegrityError(f"{run}: {chain.reason}")


def compact_run(journal: ExecutionJournal, run_id: str, retain_from_seq: int) -> CompactionAnchor:
    with journal._atomic_write():
        _check_chain(journal, run_id)
        if type(retain_from_seq) is not int or not 1 <= retain_from_seq <= journal.head(run_id)[0]:
            raise ValueError("retain_from_seq must identify an existing event")
        previous = journal.latest(run_id, "main", "@compact")
        if previous:
            prior = CompactionAnchor.model_validate(previous.output)
            if retain_from_seq < prior.retain_from_seq:
                raise ValueError("compaction boundary cannot move backwards")
            if retain_from_seq == prior.retain_from_seq:
                return prior
        branches = {"main"} | {
            e.branch_id
            for e in journal.entries(run_id)
            if e.seq <= retain_from_seq and e.step_key == "@fork"
        }
        snapshots = {}
        for branch in sorted(branches):
            state = journal.reconstruct_state(run_id, retain_from_seq, branch)
            snapshots[branch] = StateSnapshot(
                run_id=run_id,
                branch_id=branch,
                at_seq=retain_from_seq,
                state_json=canonical_json(state),
                state_sha256=sha256_canonical(state),
            )
        anchor = CompactionAnchor(
            run_id=run_id,
            retain_from_seq=retain_from_seq,
            snapshots=snapshots,
            anchor_prev_sha256=journal.get(run_id, retain_from_seq).prev_entry_sha256,
        )
        journal.append(run_id, "main", "@compact", output_json=canonical_json(anchor.model_dump()))
        journal._pack_prefix(run_id, retain_from_seq)
        _check_chain(journal, run_id)
        return anchor


def _line(value: object) -> bytes:
    return (canonical_json(value) + "\n").encode("ascii")


@contextmanager
def _output(path: Path) -> Iterator[IO[bytes]]:
    with NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            yield stream.file
            stream.close()
            os.replace(temporary, path)
        finally:
            stream.close()
            temporary.unlink(missing_ok=True)


def _manifest(root: str, heads: dict[str, ArchiveHead], payload: str) -> RunArchiveManifest:
    fields = {
        "format": "dac.archive.v1",
        "root_run_id": root,
        "heads": {k: v.model_dump() for k, v in heads.items()},
        "payload_sha256": payload,
    }
    return RunArchiveManifest.model_validate(
        {**fields, "manifest_sha256": sha256_canonical(fields)}
    )


def export_run_archive(
    journal: ExecutionJournal, run_id: str, out_path: str | Path
) -> RunArchiveManifest:
    journal.check_output_path(Path(out_path))
    with journal.transaction(write=False), _output(Path(out_path)) as stream:
        tree = _inspect_tree(journal, run_id, require_compensation=False)
        if not tree.valid:
            raise IntegrityError(", ".join(tree.errors))
        digest = hashlib.sha256()
        heads = {}
        for run in sorted(tree.runs):
            seq, head = journal.head(run)
            heads[run] = ArchiveHead(seq=seq, head_sha256=head)
            for event in journal.entries(run):
                data = _line({"entry": event.model_dump()})
                stream.write(data)
                digest.update(data)
        manifest = _manifest(run_id, heads, digest.hexdigest())
        stream.write(_line({"manifest": manifest.model_dump()}))
    return manifest


def _validate_stream(stage: ExecutionJournal, archive_path: Path) -> RunArchiveManifest:
    digest = hashlib.sha256()
    manifest = None
    last: tuple[str, int] | None = None
    with archive_path.open("rb") as stream:
        for raw in stream:
            row = json.loads(raw)
            if not isinstance(row, dict) or len(row) != 1 or raw != _line(row) or manifest:
                raise IntegrityError("invalid archive record or trailing bytes")
            if "manifest" in row:
                manifest = RunArchiveManifest.model_validate(row["manifest"])
                if canonical_json(row["manifest"]) != canonical_json(manifest.model_dump()):
                    raise IntegrityError("noncanonical manifest fields")
                continue
            event = JournalEntry.model_validate(row["entry"])
            if canonical_json(row["entry"]) != canonical_json(event.model_dump()):
                raise IntegrityError("noncanonical entry fields")
            if last is not None and last >= (event.run_id, event.seq):
                raise IntegrityError("archive entries out of order")
            last = event.run_id, event.seq
            stage.start(event.run_id)
            stage._insert_entry(event)
            digest.update(raw)
    if manifest is None or manifest != _manifest(
        manifest.root_run_id, manifest.heads, digest.hexdigest()
    ):
        raise IntegrityError("missing or invalid archive manifest digest")
    for run, head in manifest.heads.items():
        stage.start(run)
        stage._db.execute(
            "UPDATE heads SET seq=?, digest=? WHERE run_id=?", (head.seq, head.head_sha256, run)
        )
        anchor = stage.latest(run, "main", "@compact")
        if anchor:
            cut = CompactionAnchor.model_validate(anchor.output)
            if cut.run_id != run or not 1 <= cut.retain_from_seq <= head.seq:
                raise IntegrityError("invalid archived compaction boundary")
            stage._pack_prefix(run, cut.retain_from_seq)
    tree = _inspect_tree(stage, manifest.root_run_id, require_compensation=False)
    staged = {r[0] for r in stage._db.execute("SELECT run_id FROM heads")}
    if not tree.valid or staged != set(tree.runs) or staged != set(manifest.heads):
        raise IntegrityError("archive tree or head mismatch: " + ", ".join(tree.errors))
    return manifest


@contextmanager
def _validated_archive(path: Path) -> Iterator[tuple[ExecutionJournal, RunArchiveManifest]]:
    with ExecutionJournal() as stage:
        try:
            with stage.transaction():
                manifest = _validate_stream(stage, path)
        except (
            ValueError,
            KeyError,
            TypeError,
            sqlite3.Error,
            OverflowError,
            RecursionError,
        ) as exc:
            raise IntegrityError("invalid archive contents") from exc
        yield stage, manifest


def _restore(
    journal: ExecutionJournal, stage: ExecutionJournal, manifest: RunArchiveManifest
) -> None:
    _restore_runs(journal, stage, manifest.heads)


def _restore_runs(
    journal: ExecutionJournal, stage: ExecutionJournal, heads: dict[str, ArchiveHead]
) -> None:
    with journal._atomic_write():
        for run, head in heads.items():
            try:
                existing = journal.head(run)
            except KeyError:
                journal.start(run)
            else:
                if existing != (head.seq, head.head_sha256):
                    raise IntegrityError("import conflicts with existing run")
                _check_chain(journal, run)
                continue
            for e in stage.entries(run):
                journal._insert_entry(e)
            journal._db.execute(
                "UPDATE heads SET seq=?, digest=? WHERE run_id=?", (head.seq, head.head_sha256, run)
            )
            anchor = stage.latest(run, "main", "@compact")
            if anchor:
                journal._pack_prefix(run, anchor.output["retain_from_seq"])
            _check_chain(journal, run)


def import_run_archive(
    journal: ExecutionJournal,
    archive_path: str | Path,
    *,
    expected_manifest_sha256: str | None = None,
) -> RunArchiveManifest:
    with _validated_archive(Path(archive_path)) as (stage, manifest):
        if (
            expected_manifest_sha256 is not None
            and expected_manifest_sha256 != manifest.manifest_sha256
        ):
            raise IntegrityError("external manifest pin mismatch")
        _restore(journal, stage, manifest)
        return manifest
