import hashlib
import json
from dataclasses import asdict, replace
from io import StringIO
from pathlib import Path

import pytest
from pydantic import TypeAdapter

from durable_agent_checkpoint import (
    ExecutionJournal,
    MerkleInclusionProof,
    build_checkpoint_merkle_tree,
    canonical_json,
    compact_run,
    export_artifact_schemas,
    generate_inclusion_proof,
    sha256_canonical,
    verify_append_only_extension,
    verify_inclusion_proof,
)
from durable_agent_checkpoint.cli import main


def events(n):
    return [{"seq": i + 1, "run_id": "run", "output": {"b": "批准", "a": None}} for i in range(n)]


def reference_root(rows):
    # Independent recursive split at the largest power of two strictly below the width.
    if not rows:
        return hashlib.sha256(b"").digest()
    if len(rows) == 1:
        blob = json.dumps(rows[0], sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(b"\0" + blob).digest()
    split = 1 << ((len(rows) - 1).bit_length() - 1)
    return hashlib.sha256(
        b"\1" + reference_root(rows[:split]) + reference_root(rows[split:])
    ).digest()


@pytest.mark.parametrize(
    ("size", "index"),
    [
        (size, index)
        for size in (1, 2, 3, 4, 5, 7, 8, 9, 16, 17, 31, 32, 33)
        for index in range(size)
    ],
)
def test_every_path_matches_independent_root(size, index):
    rows = events(size)
    tree = build_checkpoint_merkle_tree(iter(rows))
    proof = tree.inclusion_proof(index)
    trusted = reference_root(rows).hex()
    assert proof == generate_inclusion_proof(rows, index)
    assert proof.root_hash == tree.root_hash == trusted
    assert len(proof.steps) <= (size - 1).bit_length()
    assert verify_inclusion_proof(
        proof, expected_root=trusted, event=rows[index], expected_size=size, expected_index=index
    )
    assert proof == TypeAdapter(MerkleInclusionProof).validate_json(json.dumps(asdict(proof)))


@pytest.mark.parametrize("size", [0, 1, 3, 4, 9, 16])
def test_consistency_at_every_prefix(size):
    rows = events(size)
    for split in range(size + 1):
        old = reference_root(rows[:split]).hex()
        summary = verify_append_only_extension(split, old, iter(rows))
        assert summary.valid and summary.new_size == size and summary.old_size == split
        assert summary.old_root == old and summary.new_root == reference_root(rows).hex()
        assert not verify_append_only_extension(split, "0" * 64, rows).valid


@pytest.mark.parametrize("change", ["truncate", "reorder", "replace", "insert", "negative", "bool"])
def test_prefix_changes(change):
    rows = events(9)
    root = reference_root(rows[:7]).hex()
    size = 7
    if change == "truncate":
        rows = rows[:6]
    elif change == "reorder":
        rows[2], rows[3] = rows[3], rows[2]
    elif change == "replace":
        rows[3]["seq"] = 8
    elif change == "insert":
        rows.insert(1, rows[4])
    elif change == "negative":
        size = -1
    else:
        size = True
    assert not verify_append_only_extension(size, root, rows).valid


def resign(proof):
    body = asdict(proof)
    del body["proof_sha256"]
    body["steps"] = list(body["steps"])
    return replace(proof, proof_sha256=sha256_canonical(body))


@pytest.mark.parametrize(
    "change",
    [
        "version",
        "root",
        "leaf",
        "index",
        "negative",
        "bool",
        "width",
        "empty",
        "extra",
        "omit",
        "reorder",
        "flip",
        "sibling",
        "invalid_hex",
        "uppercase",
        "short",
        "direction",
    ],
)
def test_malformed_path_rejected_even_after_recomputing_checksum(change):
    proof = generate_inclusion_proof(events(7), 2)
    first = proof.steps[0]
    overrides = {
        "version": {"schema_version": "1.1.0"},
        "root": {"root_hash": "0" * 64},
        "leaf": {"leaf_hash": "f" * 64},
        "index": {"leaf_index": 3},
        "negative": {"leaf_index": -1},
        "bool": {"leaf_index": True},
        "width": {"total_leaves": 2},
        "empty": {"total_leaves": 0},
        "extra": {"steps": (*proof.steps, first)},
        "omit": {"steps": proof.steps[:-1]},
        "reorder": {"steps": proof.steps[::-1]},
    }
    alterations = {
        "flip": {"position": "left"},
        "sibling": {"sibling_hash": "1" * 64},
        "invalid_hex": {"sibling_hash": "z" * 64},
        "uppercase": {"sibling_hash": first.sibling_hash.upper()},
        "short": {"sibling_hash": "0"},
        "direction": {"position": "other"},
    }
    if change in alterations:
        override = {"steps": (replace(first, **alterations[change]), *proof.steps[1:])}
    else:
        override = overrides[change]
    assert not verify_inclusion_proof(resign(replace(proof, **override)))


def test_trusted_context_and_checksum():
    rows = events(5)
    proof = generate_inclusion_proof(rows, 1)
    assert not verify_inclusion_proof(replace(proof, proof_sha256="0" * 64))
    assert not verify_inclusion_proof(proof, expected_root="0" * 64)
    assert not verify_inclusion_proof(proof, expected_size=6)
    assert not verify_inclusion_proof(proof, expected_index=2)
    assert not verify_inclusion_proof(proof, event=rows[0])
    assert not verify_inclusion_proof(resign(replace(proof, run_id="other")), event=rows[1])


@pytest.mark.parametrize("index", [-1, 3, False, 1.5])
def test_out_of_range_index(index):
    with pytest.raises(ValueError):
        generate_inclusion_proof(events(3), index)


def test_empty_tree_and_mixed_runs():
    assert build_checkpoint_merkle_tree([]).root_hash == hashlib.sha256(b"").hexdigest()
    with pytest.raises(ValueError):
        generate_inclusion_proof([], 0)
    for row in ({}, {"run_id": ""}, {"run_id": "other"}):
        with pytest.raises(ValueError):
            build_checkpoint_merkle_tree([*events(1), row])


def test_prove_checkpoint_cli_and_compacted_history(tmp_path):
    path = tmp_path / "journal.sqlite"
    with ExecutionJournal(path) as j:
        for i in range(8):
            j.append("run", "main", str(i))
        compact_run(j, "run", 4)
        rows = j.entries("run")
    args = [
        "prove-checkpoint",
        "--store",
        str(tmp_path),
        "--run-id",
        "run",
        "--seq",
        "2",
        "--verify",
    ]
    artifact = tmp_path / "proof.json"
    assert main([*args, "--out", str(artifact)]) == 0
    stream = StringIO()
    assert main(args, stdout=stream) == 0
    assert artifact.read_bytes() == stream.getvalue().encode()
    proof = TypeAdapter(MerkleInclusionProof).validate_json(artifact.read_bytes())
    assert verify_inclusion_proof(proof, event=rows[1])
    assert main([*args, "--out", str(path)]) == 2
    assert main([*args, "--seq", "0"]) == 2
    assert main([*args, "--seq", str(len(rows) + 1)]) == 2
    with ExecutionJournal(path) as j:
        j._db.execute("UPDATE entries SET output_json='0' WHERE seq=6")
    assert main(args) == 2


def test_v120_bundle_is_additive_and_reproducible():
    old = export_artifact_schemas(version="1.1.0")
    latest = export_artifact_schemas(version="1.2.0")
    assert {name: latest[name] for name in old} == old
    assert latest.keys() - old.keys() == {"approval_verification_result", "merkle_inclusion_proof"}
    path = Path(__file__).resolve().parents[1] / "schemas/artifact-schemas-1.2.0.json"
    assert path.read_bytes() == (canonical_json(latest) + "\n").encode()
