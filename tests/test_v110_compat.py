import hashlib
import json
from io import StringIO
from pathlib import Path
from xml.etree import ElementTree

import pytest

import durable_agent_checkpoint as dac
from durable_agent_checkpoint.cli import main
from durable_agent_checkpoint.html_report import render_report

ROOT = Path(__file__).resolve().parents[1]
LEGACY_SHA256 = "a880bf92f7d4cd30dd01d0ae39e8b7a574ec379dccda57faedfc6ede3ceaa759"


def test_frozen_schema_bytes_and_additive_release(tmp_path):
    legacy = (ROOT / "schemas/artifact-schemas-1.0.0.json").read_bytes()
    assert hashlib.sha256(legacy).hexdigest() == LEGACY_SHA256
    frozen = json.loads(legacy)
    assert frozen == dac.export_artifact_schemas(version="1.0.0")
    schemas = dac.export_artifact_schemas(version="1.1.0")
    data = (ROOT / "schemas/artifact-schemas-1.1.0.json").read_bytes()
    assert data == (dac.canonical_json(schemas) + "\n").encode()
    assert len(schemas) == 10 and schemas.keys() - frozen.keys() == {
        "ChaosRunReport",
        "SqliteAuditReport",
    }
    assert {k: schemas[k] for k in frozen} == frozen
    assert main(["export-schemas", "--version", "1.1.0", "--out-dir", str(tmp_path)]) == 0
    assert len(json.loads((tmp_path / "index.json").read_bytes())) == 10


def test_readonly_verification_detects_missing_or_corrupt_database(tmp_path):
    path = tmp_path / "missing.sqlite"
    assert main(["sqlite-verify", str(path)]) == 2
    assert not path.exists()
    with dac.ExecutionJournal(path) as legacy:
        legacy.append("r", "main", "x", output_json="1")
    buf = StringIO()
    assert main(["sqlite-verify", str(path), "--json"], stdout=buf) == 0
    assert json.loads(buf.getvalue())["runs"]["r"]["checked"] == 1
    with dac.SqliteJournalStore(path) as store:
        store._db.execute("DELETE FROM entries")
    buf = StringIO()
    assert main(["sqlite-verify", str(path), "--json"], stdout=buf) == 1
    assert not json.loads(buf.getvalue())["valid"]


def test_release_report_has_two_additional_offline_svg_panels():
    rows = json.loads((ROOT / "benchmarks/expected_results.json").read_bytes())
    html = render_report(rows)
    assert "<script" not in html and "://" not in html
    svgs = [
        ElementTree.fromstring("<svg" + s.split("</svg>")[0] + "</svg>")
        for s in html.split("<svg")[1:]
    ]
    assert len(svgs) == 12
    panels = {s.attrib["aria-label"]: list(s.itertext()) for s in svgs}
    assert "Detected alterations" in panels["SQLite WAL audit"]
    assert panels["Chaos soak invariant matrix"].count("Pass") == 24


@pytest.mark.parametrize(
    "name",
    [
        "SqliteAuditReport",
        "SqliteJournalStore",
        "SqliteLeaseStore",
        "ChaosProfile",
        "ChaosRunReport",
        "ChaosTrialResult",
        "run_chaos_soak",
    ],
)
def test_release_exports(name):
    major_minor = tuple(int(part) for part in dac.__version__.split(".")[:2])
    assert major_minor >= (1, 1) and name in dac.__all__ and hasattr(dac, name)
