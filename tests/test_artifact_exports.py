import hashlib
import json
import sqlite3
from contextlib import closing
from io import StringIO
from pathlib import Path
from xml.etree import ElementTree

import pytest

from durable_agent_checkpoint import (
    DurableAgentRunner,
    ExecutionJournal,
    IntegrityError,
    SideEffectKind,
    compact_run,
    export_artifact_schemas,
    export_run_archive,
    export_run_otlp,
    import_run_archive,
    spawn_subrun,
    verify_subrun_tree,
    write_schema_bundle,
)
from durable_agent_checkpoint._benchmark import RELEASE_SHA256, run_benchmarks
from durable_agent_checkpoint.cli import main
from durable_agent_checkpoint.html_report import render_report


def test_release_benchmark_agrees_with_report_and_both_readmes():
    report = run_benchmarks(include_v02=True)
    assert len(report["scenarios"]) == 8 and report["sha256"] == RELEASE_SHA256
    html = render_report(report)
    for scenario in report["scenarios"]:
        assert scenario["name"] in html
    assert "<script" not in html and "https://" not in html and "http://" not in html
    svgs = html.split("<svg")[1:]
    assert len(svgs) == 7
    for fragment in svgs:
        ElementTree.fromstring("<svg" + fragment.split("</svg>")[0] + "</svg>")
    for name in ("README.md", "README_zh.md"):
        assert RELEASE_SHA256 in (Path(__file__).resolve().parents[1] / name).read_text(
            encoding="utf-8"
        )


def test_bundle_index_matches_exact_file_bytes_and_resolves_refs(tmp_path):
    assert main(["export-schemas", "--out-dir", str(tmp_path)]) == 0
    index = json.loads((tmp_path / "index.json").read_bytes())
    assert write_schema_bundle(tmp_path) == index
    schemas = export_artifact_schemas()
    assert set(schemas) == {
        "JournalEntry",
        "ChainVerificationReport",
        "VerificationReport",
        "StateSnapshot",
        "RunArchiveManifest",
        "SubRunTreeReport",
    }
    for name, schema in schemas.items():
        filename = name + ".schema.json"
        data = (tmp_path / filename).read_bytes()
        assert hashlib.sha256(data).hexdigest() == index[filename]
        assert json.loads(data) == schema
        assert schema["$schema"] == "https://json-schema.org/draft/2020-12/schema"
        assert data.endswith(b"\n") and b"\r" not in data
        pending = [schema]
        while pending:
            obj = pending.pop()
            if isinstance(obj, dict):
                if "$ref" in obj:
                    target = schema
                    for part in obj["$ref"].removeprefix("#/").split("/"):
                        target = target[part]
                pending.extend(obj.values())
            elif isinstance(obj, list):
                pending.extend(obj)


@pytest.mark.parametrize("base", [0, 1, 2**53 + 1, 2**64 - 64])
def test_otlp_time_id_links_and_saga_projection(base):
    with ExecutionJournal() as j:
        r = DurableAgentRunner(j, "r")
        child = r.fork_branch("trial")
        child.run_step(
            "reserve",
            int,
            {},
            kind=SideEffectKind.EXTERNAL_MUTATION,
            compensate=lambda output: None,
        )
        child.abandon_branch()
        trace = export_run_otlp(j, "r", base_time_ns=base)
        repeated = export_run_otlp(j, "r", base_time_ns=base)
        assert json.dumps(trace) == json.dumps(repeated)
        spans = trace["resourceSpans"][0]["scopeSpans"][0]["spans"]
        assert len(spans) == len(j.entries("r")) + 1
        root = spans[0]
        assert root["startTimeUnixNano"] == str(base)
        ids = {s["spanId"] for s in spans}
        assert len(ids) == len(spans) and all(len(i) == 16 and int(i, 16) for i in ids)
        assert len(root["traceId"]) == 32 and int(root["traceId"], 16)
        categories = set()
        for event, span in zip(j.entries("r"), spans[1:], strict=True):
            assert span["traceId"] == root["traceId"] and span["parentSpanId"] == root["spanId"]
            assert span["startTimeUnixNano"] == str(base + event.seq * 2 - 1)
            assert int(span["endTimeUnixNano"]) < int(root["endTimeUnixNano"])
            if event.parent_seq:
                assert span["links"][0]["spanId"] == spans[event.parent_seq]["spanId"]
            categories.update(
                a["value"]["stringValue"] for a in span["attributes"] if a["key"] == "dac.category"
            )
        assert {"compensation", "branch", "step"} <= categories


@pytest.mark.parametrize("base", [-1, 2**64, False, 0.5])
def test_bad_span_time(base):
    with ExecutionJournal() as j:
        j.start("r")
        with pytest.raises(ValueError):
            export_run_otlp(j, "r", base_time_ns=base)


def test_public_cli_archive_tree_and_otlp(tmp_path):
    db, restored = (tmp_path / name for name in ("a.sqlite", "b.sqlite"))
    archive, otlp = tmp_path / "tree.jsonl", tmp_path / "trace.json"
    with ExecutionJournal(db) as j:
        spawn_subrun(DurableAgentRunner(j, "parent"), "delegate", lambda child: None)
        expected = export_run_otlp(j, "parent", base_time_ns=17)
    assert (
        main(["export-archive", "--db", str(db), "--run-id", "parent", "--out", str(archive)]) == 0
    )
    assert main(["import-archive", "--db", str(restored), "--input", str(archive)]) == 0
    out = StringIO()
    assert (
        main(["verify-tree", "--db", str(restored), "--run-id", "parent", "--json"], stdout=out)
        == 0
    )
    assert json.loads(out.getvalue())["valid"]
    assert (
        main(
            [
                "export-otlp",
                "--db",
                str(restored),
                "--run-id",
                "parent",
                "--out",
                str(otlp),
                "--base-time-ns",
                "17",
            ]
        )
        == 0
    )
    assert json.loads(otlp.read_bytes()) == expected
    assert (
        main(["export-otlp", "--db", str(restored), "--run-id", "parent", "--out", str(restored)])
        == 2
    )
    with closing(sqlite3.connect(restored)) as conn, conn:
        conn.execute("DELETE FROM entries WHERE step_key='@result'")
    assert main(["verify-tree", "--db", str(restored), "--run-id", "parent"]) == 1
    restored.rename(tmp_path / "closed.sqlite")


def test_readonly_legacy_database_survives_concurrent_upgrade(tmp_path):
    path = tmp_path / "v1.sqlite"
    with ExecutionJournal(path) as j:
        r = DurableAgentRunner(j, "r")
        r.run_step("x", int, {})
        before = j.head("r")
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("DROP TABLE prefixes")
    with ExecutionJournal(path, readonly=True) as reader:
        assert reader.verify_chain("r").head_sha256 == before[1]
        with ExecutionJournal(path) as upgraded:
            assert DurableAgentRunner(upgraded, "r").run_step("x", int, {}) == 0
            assert before == upgraded.head("r")
            compact_run(upgraded, "r", 4)
        assert reader.verify_chain("r").valid
        assert reader.reconstruct_state("r") == {"x": 0}


def test_import_failure_in_caller_transaction_rolls_back_only_import(tmp_path):
    path = tmp_path / "tree.jsonl"
    with ExecutionJournal() as source, ExecutionJournal() as target:
        spawn_subrun(DurableAgentRunner(source, "a"), "child", lambda r: 4, child_run_id="z")
        export_run_archive(source, "a", path)
        with target.transaction():
            target.append("z", "main", "preexisting")
            with pytest.raises(IntegrityError):
                import_run_archive(target, path)
            with pytest.raises(KeyError):
                target.head("a")
        assert target.verify_chain("z").valid


def test_archive_can_recover_failed_child_requiring_operator_compensation(tmp_path):
    from durable_agent_checkpoint import IndeterminateEffect, StepFailed

    def fail(child):
        child.run_step("write", int, {}, kind=SideEffectKind.EXTERNAL_MUTATION)
        raise ValueError("workflow failed before registering the compensator")

    archive = tmp_path / "failed.jsonl"
    with ExecutionJournal() as j:
        with pytest.raises(IndeterminateEffect):
            spawn_subrun(DurableAgentRunner(j, "r"), "d", fail, child_run_id="c")
        assert not verify_subrun_tree(j, "r").valid
        export_run_archive(j, "r", archive)
    with ExecutionJournal() as j:
        import_run_archive(j, archive)
        child = DurableAgentRunner(j, "c")
        child.register_compensation("write", lambda output: None)
        child.rollback()
        with pytest.raises(StepFailed):
            spawn_subrun(DurableAgentRunner(j, "r"), "d", fail, child_run_id="c")
        assert verify_subrun_tree(j, "r").valid
