"""Shared wire format. Digests always cover canonical UTF-8 JSON bytes."""

import hashlib
import json
import math
from enum import StrEnum

from pydantic import BaseModel, ConfigDict


class CheckpointModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


def _validate(value: object, parents: set[int]) -> None:
    if value is None or isinstance(value, (str, bool, int)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("non-finite JSON number")
        return
    if not isinstance(value, (list, dict)):
        raise TypeError("expected a JSON value")
    if id(value) in parents:
        raise ValueError("cyclic JSON value")
    parents.add(id(value))
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise TypeError("JSON object keys must be strings")
            _validate(item, parents)
    else:
        for item in value:
            _validate(item, parents)
    parents.remove(id(value))


def canonical_json(value: object) -> str:
    _validate(value, set())
    return json.dumps(
        value, sort_keys=True, ensure_ascii=True, allow_nan=False, separators=(",", ":")
    )


def sha256_canonical(value: object) -> str:
    return hashlib.sha256(canonical_json(value).encode("utf-8")).hexdigest()


class StepStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMMITTED = "committed"
    FAILED = "failed"
    COMPENSATED = "compensated"
    ROLLED_BACK = "rolled_back"


class SideEffectKind(StrEnum):
    READ_ONLY = "read_only"
    IDEMPOTENT_WRITE = "idempotent_write"
    EXTERNAL_MUTATION = "external_mutation"


class CheckpointError(RuntimeError):
    """Base class for durable workflow errors."""


class ReplayDivergenceError(CheckpointError):
    """A logical step was reused with a different contract."""


class IndeterminateEffect(CheckpointError):
    """A plain callback was dispatched and its outcome is unknown."""


class BranchConflict(CheckpointError):
    """A branch lifecycle or merge precondition failed."""


class IntegrityError(CheckpointError):
    """A journal or snapshot failed its integrity checks."""


class ToolRejected(CheckpointError):
    """A tool guarantees that this request failed without applying an effect."""


class StepFailed(CheckpointError):
    """A definitive tool failure was durably recorded."""
