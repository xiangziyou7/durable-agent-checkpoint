import json
import sqlite3
from contextlib import closing
from html.parser import HTMLParser
from io import StringIO
from pathlib import Path
from xml.etree import ElementTree

import pytest

from durable_agent_checkpoint import (
    DurableAgentRunner,
    EffectAudit,
    ExecutionJournal,
    InjectedCrash,
    RecoveryVerifier,
    VerificationCase,
    VerificationError,
    sha256_canonical,
)
from durable_agent_checkpoint._benchmark import EXPECTED_SHA256, receiver_case, run_benchmarks
from durable_agent_checkpoint.cli import main
from durable_agent_checkpoint.html_report import render_report


@pytest.fixture(scope="module")
def benchmark():
    return run_benchmarks()


def test_bilingual_summary_agrees_with_measured_benchmark(benchmark):
    root = Path(__file__).resolve().parents[1]
    assert len(benchmark["scenarios"]) == 6
    fields = {k: v for k, v in benchmark.items() if k != "sha256"}
    assert sha256_canonical(fields) == benchmark["sha256"] == EXPECTED_SHA256
    for filename in ["README.md", "README_zh.md"]:
        doc = (root / filename).read_text(encoding="utf-8")
        assert f"Benchmark SHA-256 `{benchmark['sha256']}`" in doc
        for s in benchmark["scenarios"]:
            if "baseline" in s:
                assert (
                    f"| {s['name']} | {len(s['recoveries'])} | {s['baseline']['applications']} |"
                    in doc
                )
                assert all(
                    row["effects_sha256"] == s["baseline"]["effects_sha256"]
                    for row in s["recoveries"]
                )


class Elements(HTMLParser):
    def __init__(self):
        super().__init__()
        self.tags = []
        self.urls = []

    def handle_starttag(self, tag, attrs):
        self.tags.append(tag)
        self.urls.extend(value for key, value in attrs if key in {"href", "src", "action"})


def test_report_is_offline_safe_and_deterministic(benchmark):
    html = render_report(benchmark)
    parser = Elements()
    parser.feed(html)
    assert parser.tags.count("svg") == 5
    assert "script" not in parser.tags and not parser.urls
    assert html == render_report(benchmark)
    for fragment in html.split("<svg")[1:]:
        ElementTree.fromstring("<svg" + fragment.split("</svg>")[0] + "</svg>")
    changed = {
        **benchmark,
        "timeline": [{"branch": "<script>", "seq": 1, "step": "a&b", "status": "ok"}],
    }
    assert "&lt;script&gt;" in render_report(changed)


@pytest.mark.parametrize("defect", ["duplicate", "lost", "leak"])
def test_verifier_detects_receiver_disagreement(defect):
    def factory(directory):
        case = receiver_case(directory, "saga")

        def broken_observer():
            audit = case.observe()
            counts = dict(audit.applications)
            key = next(iter(counts))
            if defect == "duplicate":
                counts[key] += 1
            if defect == "lost":
                del counts[key]
            return EffectAudit(applications=counts, live=(key,) if defect == "leak" else ())

        return VerificationCase(case.workflow, broken_observer)

    with pytest.raises(VerificationError):
        RecoveryVerifier().verify(factory)


def test_verifier_rejects_changed_workflow_output_on_restart():
    def factory(directory):
        marker = directory / "opened"
        resumed = marker.exists()
        marker.touch()

        def workflow(r):
            r.run_step("read", lambda: 2, {})
            return {"resumed": resumed}

        return VerificationCase(workflow, lambda: EffectAudit(applications={}, live=()))

    with pytest.raises(VerificationError, match="changed final outcome"):
        RecoveryVerifier().verify(factory)


def test_verifier_requires_process_reopen_after_injection():
    def factory(directory):
        def workflow(r):
            try:
                return r.run_step("read", lambda: 1, {})
            except InjectedCrash:
                return r.run_step("read", lambda: 1, {})

        return VerificationCase(workflow, lambda: EffectAudit(applications={}, live=()))

    with pytest.raises(VerificationError, match="swallowed"):
        RecoveryVerifier().verify(factory)


def test_cli_diff_preserves_missing_null_and_numeric_types(tmp_path):
    path = tmp_path / "runs.sqlite"
    with ExecutionJournal(path) as j:
        a, b = DurableAgentRunner(j, "a"), DurableAgentRunner(j, "b")
        for runner, vals in [(a, {"x": 1, "old": None}), (b, {"x": True, "new": None})]:
            for k, v in vals.items():
                runner.run_step(k, lambda value: value, {"value": v})
    out = StringIO()
    assert (
        main(
            ["replay-diff", "--db", str(path), "--run-a", "a", "--run-b", "b", "--json"], stdout=out
        )
        == 0
    )
    assert json.loads(out.getvalue()) == {
        "added": {"new": None},
        "removed": {"old": None},
        "changed": {"x": [1, True]},
    }
    out = StringIO()
    assert main(["inspect", "--db", str(path), "--run-id", "a", "--json"], stdout=out) == 0
    assert json.loads(out.getvalue())["state"] == {"x": 1, "old": None}


def test_cli_readonly_errors_and_tamper_exit_codes(tmp_path):
    path = tmp_path / "missing.sqlite"
    cmd = ["verify-chain", "--db", str(path), "--run-id", "run", "--json"]
    assert main(cmd) == 2 and not path.exists()
    with ExecutionJournal(path) as j:
        j.append("run", "main", "a")
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("DELETE FROM entries")
    out = StringIO()
    assert main(cmd, stdout=out) == 1
    assert json.loads(out.getvalue())["at_seq"] == 1
