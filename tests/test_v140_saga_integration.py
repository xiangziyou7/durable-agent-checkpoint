"""Exercise the distributed saga release through its public package and CLI."""

import hashlib
import io
import json
import sqlite3
import tomllib
from contextlib import closing
from pathlib import Path

import pytest

import durable_agent_checkpoint as dac
from durable_agent_checkpoint import distributed_saga_coordinator as saga
from durable_agent_checkpoint._benchmark import V140_SHA256, run_v140_suite
from durable_agent_checkpoint.cli import main
from durable_agent_checkpoint.html_report import render_report

ROOT = Path(__file__).resolve().parents[1]
SAGA_EXPORTS = (
    "DistributedSagaCoordinator",
    "SagaCrashInjected",
    "SagaHandlers",
    "SagaLogEntry",
    "SagaReceipt",
    "SagaStatus",
    "SagaStepHandler",
    "SagaStepSpec",
    "SagaStepStatus",
    "verify_saga_receipt",
)
SCHEMA_HASHES = {
    "0.2.0": "6eb65e2bbc363ca8fd66488963f4345936df414158e70492667e90b17ade9074",
    "1.0.0": "a880bf92f7d4cd30dd01d0ae39e8b7a574ec379dccda57faedfc6ede3ceaa759",
    "1.1.0": "c21269276df02e9c3e49c2913c6107ee4b871a5dcd569190b3786046f2d578d5",
    "1.2.0": "2d6a6c7dbf5a3cdf5696312f6a92d2a4123d22aec80d3346adeb1f82396a9c62",
    "1.3.0": "95f345aed61e67d7ca1319e0eccaa78526b6d84d1fa54cbd9e7c8711ab262a9d",
}


def cli(*args: str) -> tuple[int, str]:
    output = io.StringIO()
    status = main(args, stdout=output)
    return status, output.getvalue()


def step(name: str) -> dac.SagaStepSpec:
    return dac.SagaStepSpec(step_id=name, service=name, payload={}, idempotency_key=name)


@pytest.fixture
def completed(tmp_path: Path) -> tuple[Path, dac.SagaReceipt]:
    path = tmp_path / "orders #1.sqlite"
    with dac.DistributedSagaCoordinator(path) as coordinator:
        coordinator.start_saga("order", [step("reserve")])
        receipt = coordinator.run_saga(
            "order", {"reserve": dac.SagaHandlers(lambda spec: spec.payload, lambda *_: None)}
        )
    return path, receipt


@pytest.mark.parametrize("name", SAGA_EXPORTS)
def test_public_export(name):
    assert name in dac.__all__
    assert getattr(dac, name) is getattr(saga, name)


def test_release_version_and_export_order():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert project["project"]["version"] == dac.__version__ == "1.4.0"
    assert dac.__all__ == sorted(set(dac.__all__))
    assert set(saga.__all__) == set(SAGA_EXPORTS)


@pytest.mark.parametrize(("version", "digest"), SCHEMA_HASHES.items())
def test_previous_schemas_are_byte_stable(version, digest):
    encoded = (dac.canonical_json(dac.export_artifact_schemas(version=version)) + "\n").encode()
    assert hashlib.sha256(encoded).hexdigest() == digest
    if version != "0.2.0":
        assert (ROOT / "schemas" / f"artifact-schemas-{version}.json").read_bytes() == encoded


def test_v140_bundle_is_additive_and_canonical():
    before = dac.export_artifact_schemas(version="1.3.0")
    after = dac.export_artifact_schemas(version="1.4.0")
    assert after.keys() - before.keys() == {"SagaStepSpec", "SagaReceipt", "SagaLogEntry"}
    assert {k: after[k] for k in before} == before
    for key in after.keys() - before.keys():
        assert after[key] == {
            "$schema": "https://json-schema.org/draft/2020-12/schema",
            **getattr(dac, key).model_json_schema(),
        }
    data = (ROOT / "schemas/artifact-schemas-1.4.0.json").read_bytes()
    assert data == (dac.canonical_json(after) + "\n").encode()


@pytest.mark.parametrize("version", [None, "1.4.0"])
def test_cli_schema_index(tmp_path, version):
    selector = ["--version", version] if version else []
    assert cli("export-schemas", "--out-dir", str(tmp_path), *selector) == (0, "")
    index = json.loads((tmp_path / "index.json").read_bytes())
    schemas = dac.export_artifact_schemas(version=version or "1.0.0")
    assert set(index) == {f"{name}.schema.json" for name in schemas}
    for name, digest in index.items():
        data = (tmp_path / name).read_bytes()
        assert hashlib.sha256(data).hexdigest() == digest
        assert json.loads(data) == schemas[name.removesuffix(".schema.json")]


@pytest.mark.parametrize("use_path", [False, True])
def test_cli_verifies_complete_receipt(tmp_path, completed, use_path):
    _, receipt = completed
    raw = receipt.model_dump_json()
    if use_path:
        path = tmp_path / "receipt.json"
        path.write_text(raw, encoding="utf-8")
        raw = str(path)
    assert cli("saga-verify", "--receipt", raw) == (0, '{"valid":true}\n')


@pytest.mark.parametrize("damage", ["summary", "event", "type", "extra", "missing", "duplicate"])
def test_cli_rejects_damaged_receipt(completed, damage):
    _, receipt = completed
    fields = receipt.model_dump(mode="json")
    if damage == "summary":
        fields["committed_order"] = []
        fields["receipt_hash"] = dac.sha256_canonical(
            {k: v for k, v in fields.items() if k != "receipt_hash"}
        )
    elif damage == "event":
        fields["log_entries"][2]["result"] = "altered"
    elif damage == "type":
        fields["forward_attempts"]["reserve"] = "1"
    elif damage == "extra":
        fields["extra"] = 1
    elif damage == "missing":
        del fields["chain_head_hash"]
    raw = dac.canonical_json(fields)
    if damage == "duplicate":
        raw = '{"status":"running",' + raw[1:]
    assert cli("saga-verify", "--receipt", raw) == (1, '{"valid":false}\n')


@pytest.mark.parametrize("raw", ["{", "[]", "{}"])
def test_cli_rejects_invalid_receipt_json(raw):
    assert cli("saga-verify", "--receipt", raw) == (1, '{"valid":false}\n')


def test_inspect_uses_readonly_uri_and_preserves_database(completed, monkeypatch):
    path, receipt = completed
    before = path.read_bytes()
    connections = []
    connect = sqlite3.connect

    def observe(target, **kwargs):
        connections.append((target, kwargs.get("uri")))
        return connect(target, **kwargs)

    monkeypatch.setattr(sqlite3, "connect", observe)
    assert cli("saga-inspect", "--store", str(path), "--saga-id", "order") == (
        0,
        dac.canonical_json(receipt.model_dump(mode="json")) + "\n",
    )
    assert connections == [(path.as_uri() + "?mode=ro", True)]
    assert path.read_bytes() == before


def test_inspect_pending_and_live_wal(tmp_path):
    path = tmp_path / "live.sqlite"
    with dac.DistributedSagaCoordinator(path) as writer:
        writer.start_saga("pending", [step("reserve")])
        args = ("saga-inspect", "--store", str(path), "--saga-id", "pending")
        status, raw = cli(*args)
        assert status == 0 and dac.SagaReceipt.model_validate_json(raw).log_entries == ()
        with pytest.raises(dac.SagaCrashInjected):
            writer.run_saga(
                "pending",
                {"reserve": dac.SagaHandlers(lambda _: 1, lambda *_: None)},
                crash_on=lambda *_: True,
            )
        status, raw = cli(*args)
        assert status == 0 and dac.SagaReceipt.model_validate_json(raw) == writer.get_receipt(
            "pending"
        )
        assert cli("saga-verify", "--receipt", raw) == (0, '{"valid":true}\n')


def test_inspect_missing_database_creates_nothing(tmp_path, capsys):
    path = tmp_path / "absent.sqlite"
    assert cli("saga-inspect", "--store", str(path), "--saga-id", "order") == (2, "")
    assert "dac:" in capsys.readouterr().err and list(tmp_path.iterdir()) == []


def test_inspect_missing_saga(completed, capsys):
    path, _ = completed
    assert cli("saga-inspect", "--store", str(path), "--saga-id", "absent") == (2, "")
    assert "absent" in capsys.readouterr().err


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE saga_definitions SET head='altered'",
        "DELETE FROM saga_events WHERE seq=3",
        "UPDATE saga_events SET entry='{}' WHERE seq=2",
        "UPDATE saga_definitions SET steps='[]'",
    ],
)
def test_inspect_rejects_damaged_database(completed, sql, capsys):
    path, _ = completed
    with closing(sqlite3.connect(path)) as db, db:
        db.execute(sql)
    before = path.read_bytes()
    assert cli("saga-inspect", "--store", str(path), "--saga-id", "order") == (2, "")
    assert "dac:" in capsys.readouterr().err and path.read_bytes() == before


@pytest.mark.parametrize(
    "invalid", [object(), dac.SagaHandlers(None, print), dac.SagaHandlers(print, 0)]
)
def test_preflight_rejects_invalid_handler_before_any_event(tmp_path, invalid):
    calls = []
    with dac.DistributedSagaCoordinator(tmp_path / "plan.sqlite") as coordinator:
        coordinator.start_saga("order", [step("reserve"), step("charge")])
        pending = coordinator.get_receipt("order")
        handlers = {"reserve": dac.SagaHandlers(calls.append, print), "charge": invalid}
        with pytest.raises(TypeError, match="charge"):
            coordinator.run_saga("order", handlers)
        assert calls == [] and coordinator.get_receipt("order") == pending


def test_v140_benchmark_digest_and_scenarios():
    suite = run_v140_suite()
    digest = suite.pop("sha256")
    assert digest == dac.sha256_canonical(suite) == V140_SHA256
    assert len(suite["scenarios"]) == 18
    crash, compensation = suite["scenarios"][-2:]
    assert crash["crash_boundaries"] == 24
    assert compensation["rollback_attempts"] == ["pack", "charge", "charge", "reserve"]
    assert run_v140_suite()["sha256"] == digest
    html = render_report(suite)
    assert crash["name"] in html and compensation["name"] in html


def test_cli_benchmark_checks_v140_by_default():
    assert cli("benchmark", "--check") == (0, V140_SHA256 + "\n")
