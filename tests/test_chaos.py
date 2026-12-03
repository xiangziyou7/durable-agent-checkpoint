import json
from io import StringIO

import pytest
from pydantic import ValidationError

from durable_agent_checkpoint import (
    ChaosProfile,
    ChaosRunReport,
    CrashPhase,
    canonical_json,
    run_chaos_soak,
)
from durable_agent_checkpoint.cli import main


@pytest.mark.parametrize("backend", ["file", "sqlite", "both"])
@pytest.mark.parametrize("workers", [1, 2, 4])
@pytest.mark.parametrize("seed", [-19, 0, 2**64 + 37])
def test_seeded_crash_schedule_repeats_exact_bytes(backend, workers, seed):
    profile = ChaosProfile(seed=seed, workers=workers, trials=3, backend=backend)
    report = run_chaos_soak(profile)
    data = canonical_json(report.model_dump(mode="json")).encode()
    repeated = run_chaos_soak(profile)
    assert data == canonical_json(repeated.model_dump(mode="json")).encode()
    assert ChaosRunReport.model_validate_json(data) == report
    assert len(report.trials) == profile.trials and report.valid
    for trial in report.trials:
        assert trial.crash_observed and trial.chain_valid and trial.final_state_matches_oracle
        assert trial.duplicate_side_effects == 0 and trial.retry_count in (1, 2)
        assert trial.stale_writes_rejected == trial.expected_stale_writes == max(1, workers - 1)
        assert trial.lease_contentions == workers - 1 and len(set(trial.owners)) == workers
        assert len(trial.head_sha256) == 64


def test_default_deck_covers_every_phase_on_each_backend():
    trials = run_chaos_soak(ChaosProfile()).trials
    for backend in ("file", "sqlite"):
        assert {t.phase for t in trials if t.backend == backend} == set(CrashPhase)
    for first, second in zip(trials[::2], trials[1::2], strict=True):
        assert (first.phase, first.owners, first.head_sha256) == (
            second.phase,
            second.owners,
            second.head_sha256,
        )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"trials": 0},
        {"trials": True},
        {"workers": -1},
        {"workers": 0},
        {"seed": False},
        {"backend": "other"},
    ],
)
def test_invalid_profile(kwargs):
    with pytest.raises(ValidationError):
        ChaosProfile(**kwargs)


@pytest.mark.parametrize("backend", ["file", "sqlite", "both"])
def test_cli_uses_same_protocol(backend):
    output = StringIO()
    assert (
        main(
            [
                "chaos-soak",
                "--seed",
                "31",
                "--trials",
                "2",
                "--backend",
                backend,
                "--workers",
                "2",
                "--json",
            ],
            stdout=output,
        )
        == 0
    )
    profile = ChaosProfile(seed=31, trials=2, backend=backend, workers=2)
    assert json.loads(output.getvalue()) == run_chaos_soak(profile).model_dump(mode="json")


def test_receiver_observation_can_fail_invariant(monkeypatch):
    from durable_agent_checkpoint._receiver import ReceiptStore

    original = ReceiptStore.observe

    def doubled(self):
        audit = original(self)
        return audit.model_copy(
            update={"applications": {k: v * 2 for k, v in audit.applications.items()}}
        )

    monkeypatch.setattr(ReceiptStore, "observe", doubled)
    trial = run_chaos_soak(ChaosProfile(trials=1)).trials[0]
    assert trial.duplicate_side_effects == 1 and not trial.valid
    assert not trial.final_state_matches_oracle and trial.chain_valid
