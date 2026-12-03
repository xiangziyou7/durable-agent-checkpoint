import hashlib
import json
import sqlite3
from contextlib import closing

import pytest

from durable_agent_checkpoint import (
    DurableAgentRunner,
    ExecutionJournal,
    IntegrityError,
    canonical_json,
    compact_run,
    export_run_archive,
    export_run_otlp,
    import_run_archive,
    sha256_canonical,
    spawn_subrun,
    verify_subrun_tree,
)
from durable_agent_checkpoint.cli import main


@pytest.mark.parametrize("cut", range(1, 17))
@pytest.mark.parametrize("promote", [True, False])
def test_compaction_preserves_branch_history_and_archive(tmp_path, cut, promote):
    path = tmp_path / "source.sqlite"
    with ExecutionJournal(path) as journal:
        root = DurableAgentRunner(journal, "r")

        def base():
            return None

        root.run_step("base", base, {})
        journal.snapshot("r")
        child = root.fork_branch("trial")
        child.run_step("first", lambda: False, {})
        child.run_step("second", lambda: [2, 3], {})
        (child.commit_branch if promote else child.abandon_branch)()
        rows = journal.entries("r")
        branches = [
            (seq, branch)
            for seq in range(len(rows) + 1)
            for branch in ("main", "trial")
            if branch == "main" or seq >= 6
        ]
        historical = {(s, b): journal.reconstruct_state("r", s, b) for s, b in branches}
        anchor = compact_run(journal, "r", cut)
        assert anchor.anchor_prev_sha256 == rows[cut - 1].prev_entry_sha256
        for b, snap in anchor.snapshots.items():
            assert json.loads(snap.state_json) == historical[cut, b]
        head = journal.head("r")
        assert compact_run(journal, "r", cut) == anchor and journal.head("r") == head
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT MIN(seq) FROM entries").fetchone()[0] == cut
    archive = tmp_path / "source.jsonl"
    with ExecutionJournal(path, readonly=True) as journal:
        manifest = export_run_archive(journal, "r", archive)
    with ExecutionJournal(tmp_path / "target.sqlite") as journal:
        assert (
            import_run_archive(journal, archive, expected_manifest_sha256=manifest.manifest_sha256)
            == manifest
        )
        assert import_run_archive(journal, archive) == manifest
        assert journal.verify_chain("r").valid and journal.head("r") == head
        assert journal.entries("r")[:-1] == rows
        assert {(s, b): journal.reconstruct_state("r", s, b) for s, b in branches} == historical
        copy = tmp_path / "copy.jsonl"
        export_run_archive(journal, "r", copy)
        assert copy.read_bytes() == archive.read_bytes()
        assert DurableAgentRunner(journal, "r").run_step("base", base, {}) is None
        journal.append("r", "main", "continued")
        compact_run(journal, "r", journal.head("r")[0])
        assert journal.verify_chain("r").valid


@pytest.mark.parametrize(
    "field",
    [
        "step_key",
        "branch_id",
        "output_json",
        "output_sha256",
        "prev_entry_sha256",
        "input_sha256",
        "entry_sha256",
        "seq",
    ],
)
@pytest.mark.parametrize("position", [0, 1, 2])
def test_resealed_manifest_cannot_hide_tampered_chain(tmp_path, field, position):
    path = tmp_path / "run.jsonl"
    with ExecutionJournal() as j:
        for value in range(3):
            j.append("r", "main", str(value), output_json=str(value))
        export_run_archive(j, "r", path)
    lines = path.read_bytes().splitlines(keepends=True)
    item = json.loads(lines[position])
    item["entry"][field] = 999 if field == "seq" else "different"
    lines[position] = (canonical_json(item) + "\n").encode()
    manifest = json.loads(lines[-1])["manifest"]
    manifest["payload_sha256"] = hashlib.sha256(b"".join(lines[:-1])).hexdigest()
    del manifest["manifest_sha256"]
    manifest["manifest_sha256"] = sha256_canonical(manifest)
    lines[-1] = (canonical_json({"manifest": manifest}) + "\n").encode()
    path.write_bytes(b"".join(lines))
    with ExecutionJournal() as j, pytest.raises(IntegrityError):
        try:
            import_run_archive(j, path)
        finally:
            with pytest.raises(KeyError):
                j.head("r")


@pytest.mark.parametrize(
    "damage",
    [
        "empty",
        "truncated",
        "no-footer",
        "newline",
        "trailing",
        "duplicate",
        "no-entry",
        "shuffle",
        "crlf",
        "invalid-utf8",
    ],
)
def test_import_rejects_malformed_archive_before_creating_db(tmp_path, damage):
    path = tmp_path / "original.jsonl"
    with ExecutionJournal() as j:
        DurableAgentRunner(j, "r").run_step("input", lambda: 1, {})
        export_run_archive(j, "r", path)
    data = path.read_bytes()
    lines = data.splitlines(keepends=True)
    bad = {
        "empty": b"",
        "truncated": data[:-20],
        "no-footer": b"".join(lines[:-1]),
        "newline": data[:-1],
        "trailing": data + b"{}\n",
        "duplicate": lines[0] + data,
        "no-entry": b"".join(lines[1:]),
        "shuffle": lines[1] + lines[0] + b"".join(lines[2:]),
        "crlf": data.replace(b"\n", b"\r\n"),
        "invalid-utf8": b"\xff" + data,
    }[damage]
    path.write_bytes(bad)
    target = tmp_path / "new.sqlite"
    assert main(["import-archive", "--input", str(path), "--db", str(target)]) == 2
    assert not target.exists()


@pytest.mark.parametrize("field", ["retain_from_seq", "anchor_prev_sha256", "history"])
def test_compaction_anchor_detects_damage(tmp_path, field):
    path = tmp_path / "journal.sqlite"
    with ExecutionJournal(path) as j:
        DurableAgentRunner(j, "r").run_step("sample", lambda: 9, {})
        compact_run(j, "r", 3)
    with closing(sqlite3.connect(path)) as db, db:
        value = {"retain_from_seq": 1, "anchor_prev_sha256": "bad", "history": b"invalid"}[field]
        db.execute(f"UPDATE prefixes SET {field}=?", (value,))
    with ExecutionJournal(path, readonly=True) as j:
        assert not j.verify_chain("r").valid
        out = tmp_path / "existing.jsonl"
        out.write_bytes(b"original")
        with pytest.raises(IntegrityError):
            export_run_archive(j, "r", out)
        assert out.read_bytes() == b"original"


def test_atomic_restore_on_conflicting_descendant_and_wrong_pin(tmp_path):
    path = tmp_path / "tree.jsonl"
    with ExecutionJournal() as source:
        root = DurableAgentRunner(source, "a")
        spawn_subrun(root, "delegate", lambda r: 1, child_run_id="z")
        export_run_archive(source, "a", path)
    with ExecutionJournal() as j:
        j.append("z", "main", "keep")
        before = j.entries("z")
        for kwargs in ({"expected_manifest_sha256": "wrong"}, {}):
            with pytest.raises(IntegrityError):
                import_run_archive(j, path, **kwargs)
            assert j.entries("z") == before
            with pytest.raises(KeyError):
                j.head("a")


def test_empty_archive_and_trace(tmp_path):
    path = tmp_path / "empty.jsonl"
    with ExecutionJournal() as source, ExecutionJournal() as target:
        source.start("empty")
        export_run_archive(source, "empty", path)
        import_run_archive(target, path)
        assert verify_subrun_tree(target, "empty").valid
        assert export_run_otlp(source, "empty") == export_run_otlp(target, "empty")
        assert target.head("empty") == source.head("empty")


@pytest.mark.parametrize("seq", [0, -1, 5, False, 2.0])
def test_invalid_compaction_keeps_head(seq):
    with ExecutionJournal() as j:
        DurableAgentRunner(j, "r").run_step("x", lambda: 2, {})
        head = j.head("r")
        with pytest.raises(ValueError):
            compact_run(j, "r", seq)
        assert j.head("r") == head
