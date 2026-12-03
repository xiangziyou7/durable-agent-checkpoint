import hashlib
import json
from decimal import Decimal

import pytest
from pydantic import ValidationError

from durable_agent_checkpoint import (
    CrashPhase,
    CrashPoint,
    IdempotencyKey,
    canonical_json,
    sha256_canonical,
)


@pytest.mark.parametrize(
    "value",
    [
        None,
        False,
        True,
        0,
        -1,
        2**100,
        1.0,
        -0.0,
        1e-300,
        1e300,
        "",
        "a\nb",
        "水",
        "\\",
        '"',
        [],
        {},
        [None, True],
        {"z": 0, "a": [1]},
        "\ud800",
    ],
)
@pytest.mark.parametrize("container", [lambda x: x, lambda x: [x], lambda x: {"b": x, "a": 0}])
def test_json_wire_format(value, container):
    item = container(value)
    expected = json.dumps(item, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    assert canonical_json(item) == expected
    assert sha256_canonical(item) == hashlib.sha256(expected.encode("ascii")).hexdigest()
    assert canonical_json(json.loads(expected)) == expected


@pytest.mark.parametrize(
    "invalid",
    [
        float("inf"),
        float("-inf"),
        float("nan"),
        Decimal(1),
        b"bytes",
        (1, 2),
        {None: 1},
        {1: "value"},
        set(),
        object(),
    ],
)
@pytest.mark.parametrize("wrap", [lambda x: x, lambda x: [x], lambda x: {"nested": [x]}])
def test_non_json_never_acquires_key(invalid, wrap):
    with pytest.raises((TypeError, ValueError)):
        IdempotencyKey.derive("r", "main", "k", "tool", wrap(invalid))


def test_cycle_and_shared_substructure():
    shared = []
    assert canonical_json([shared, shared]) == "[[],[]]"
    shared.append(shared)
    with pytest.raises(ValueError, match="cyclic"):
        canonical_json(shared)


@pytest.mark.parametrize("index", range(5))
def test_key_partitions_each_identity_component(index):
    parts = ["run", "branch", "step", "tool", {"b": 1, "a": 2}]
    first = IdempotencyKey.derive(*parts)
    parts[4] = {"a": 2, "b": 1}
    assert IdempotencyKey.derive(*parts) == first
    parts[index] = {"a": 3} if index == 4 else "changed"
    assert IdempotencyKey.derive(*parts).value != first.value


def test_models_are_frozen_and_reject_extra_fields():
    fields = {"branch_id": "main", "step_key": "x", "phase": CrashPhase.AFTER_COMMIT}
    point = CrashPoint(**fields)
    with pytest.raises(ValidationError):
        point.step_key = "other"
    with pytest.raises(ValidationError):
        CrashPoint(**fields, extra=5)
