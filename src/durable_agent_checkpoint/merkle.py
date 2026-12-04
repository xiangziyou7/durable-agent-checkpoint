"""Binary checkpoint trees with promoted odd nodes and domain-separated SHA-256."""

import hashlib
import re
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass, field, replace
from typing import Annotated, Literal

from pydantic import Field

from ._core import canonical_json, sha256_canonical
from .journal import JournalEntry

Digest = Annotated[str, Field(pattern="^[0-9a-f]{64}$")]
Event = JournalEntry | Mapping[str, object]


def _node(left: bytes, right: bytes) -> bytes:
    return hashlib.sha256(b"\x01" + left + right).digest()


def _event(event: Event) -> tuple[str, bytes]:
    value = event.model_dump(mode="json") if isinstance(event, JournalEntry) else dict(event)
    run = value.get("run_id")
    if not isinstance(run, str) or not run:
        raise ValueError("event requires a run_id")
    return run, hashlib.sha256(b"\x00" + canonical_json(value).encode()).digest()


@dataclass(frozen=True)
class MerkleProofStep:
    sibling_hash: Digest
    position: Literal["left", "right"]


@dataclass(frozen=True)
class MerkleInclusionProof:
    run_id: str
    leaf_index: Annotated[int, Field(ge=0)]
    total_leaves: Annotated[int, Field(gt=0)]
    leaf_hash: Digest
    root_hash: Digest
    steps: tuple[MerkleProofStep, ...]
    proof_sha256: Digest
    schema_version: Literal["1.2.0"] = "1.2.0"

    def _digest(self) -> str:
        data = asdict(self)
        del data["proof_sha256"]
        data["steps"] = list(data["steps"])
        return sha256_canonical(data)


@dataclass(frozen=True)
class CheckpointMerkleTree:
    run_id: str
    levels: tuple[tuple[bytes, ...], ...] = field(repr=False)

    @property
    def root_hash(self) -> str:
        return self.levels[-1][0].hex() if self.levels[0] else hashlib.sha256(b"").hexdigest()

    def inclusion_proof(self, index: int) -> MerkleInclusionProof:
        leaves = self.levels[0]
        if type(index) is not int or not 0 <= index < len(leaves):
            raise ValueError("leaf index outside tree")
        pos = index
        steps = []
        for level in self.levels[:-1]:
            sibling = pos ^ 1
            if sibling < len(level):
                steps.append(MerkleProofStep(level[sibling].hex(), "left" if pos % 2 else "right"))
            pos //= 2
        proof = MerkleInclusionProof(
            self.run_id, index, len(leaves), leaves[index].hex(), self.root_hash, tuple(steps), ""
        )
        return replace(proof, proof_sha256=proof._digest())


def build_checkpoint_merkle_tree(events: Iterable[Event]) -> CheckpointMerkleTree:
    run_id = ""
    leaves = []
    for event in events:
        run, leaf = _event(event)
        if run_id and run_id != run:
            raise ValueError("mixed runs in checkpoint tree")
        run_id = run
        leaves.append(leaf)
    level = tuple(leaves)
    levels = [level]
    while len(level) > 1:
        level = tuple(_node(level[i], level[i + 1]) for i in range(0, len(level) - 1, 2)) + (
            level[-1:] if len(level) % 2 else ()
        )
        levels.append(level)
    return CheckpointMerkleTree(run_id, tuple(levels))


def generate_inclusion_proof(events: Iterable[Event], index: int) -> MerkleInclusionProof:
    return build_checkpoint_merkle_tree(events).inclusion_proof(index)


def verify_inclusion_proof(
    proof: MerkleInclusionProof,
    *,
    expected_root: str | None = None,
    event: Event | None = None,
    expected_size: int | None = None,
    expected_index: int | None = None,
) -> bool:
    """Check the path and, when supplied, its trusted root and original checkpoint."""
    pos, width = proof.leaf_index, proof.total_leaves
    if (
        type(pos) is not int
        or type(width) is not int
        or not 0 <= pos < width
        or (expected_size is not None and width != expected_size)
        or (expected_index is not None and pos != expected_index)
        or not isinstance(proof.steps, tuple)
        or not isinstance(proof.run_id, str)
        or not proof.run_id
        or proof.schema_version != "1.2.0"
        or (expected_root is not None and expected_root != proof.root_hash)
        or not isinstance(proof.leaf_hash, str)
        or not re.fullmatch("[0-9a-f]{64}", proof.leaf_hash)
    ):
        return False
    digest = bytes.fromhex(proof.leaf_hash)
    if event is not None and _event(event) != (proof.run_id, digest):
        return False
    steps = iter(proof.steps)
    while width > 1:
        if (pos ^ 1) < width:
            step = next(steps, None)
            if (
                not isinstance(step, MerkleProofStep)
                or not isinstance(step.sibling_hash, str)
                or step.position != ("left" if pos % 2 else "right")
                or not re.fullmatch("[0-9a-f]{64}", step.sibling_hash)
            ):
                return False
            sibling = bytes.fromhex(step.sibling_hash)
            digest = _node(sibling, digest) if pos % 2 else _node(digest, sibling)
        pos //= 2
        width = (width + 1) // 2
    return (
        not any(True for _ in steps)
        and digest.hex() == proof.root_hash
        and proof._digest() == proof.proof_sha256
    )


@dataclass(frozen=True)
class MerkleConsistencySummary:
    old_size: int
    old_root: str
    new_size: int
    new_root: str
    valid: bool


def verify_append_only_extension(
    old_size: int, old_root: str, events: Iterable[Event]
) -> MerkleConsistencySummary:
    """Rebuild the claimed prefix from the extended snapshot and compare its trusted root."""
    snapshot = list(events)
    tree = build_checkpoint_merkle_tree(snapshot)
    valid = (
        type(old_size) is int
        and 0 <= old_size <= len(snapshot)
        and build_checkpoint_merkle_tree(snapshot[:old_size]).root_hash == old_root
    )
    return MerkleConsistencySummary(old_size, old_root, len(snapshot), tree.root_hash, valid)
