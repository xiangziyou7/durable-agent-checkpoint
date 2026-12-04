"""Deterministic, standalone audit report with escaped content and accessible SVG."""

from html import escape
from typing import Any


def render_report(report: dict[str, Any]) -> str:
    scenarios = report["scenarios"]
    chain = next(s for s in scenarios if s["name"] == "chain-integrity")
    clean = chain["clean"]
    altered = chain["tampered"]
    lines = [
        "<!doctype html>",
        '<html lang="en"><meta charset="utf-8">',
        '<meta name="viewport" content="width=device-width, initial-scale=1">',
        "<title>Durable execution audit</title>",
        (
            "<style>body{max-width:76rem;margin:2rem auto;padding:0 1rem;font:1rem system-ui;color:#152f45}"
            "table{border-collapse:collapse;width:100%}td,th{text-align:left;padding:.4rem;border-bottom:1px solid #bccbd2}"
            "code{overflow-wrap:anywhere}svg{width:100%;height:auto}caption{text-align:left;font-weight:bold}</style>"
        ),
        "<main><h1>Durable execution audit</h1>",
        f"<p>Benchmark SHA-256 <code>{escape(report.get('sha256', 'preview'))}</code></p>",
        "<h2>Hash chain</h2>",
        f"<p>Verified {int(clean['checked'])} entries. Altered output detected at sequence {int(altered['at_seq'])}.</p>",
        f"<p>Verified head <code>{escape(clean['head_sha256'])}</code></p>",
        '<svg viewBox="0 0 600 44" role="img" aria-label="Verified journal sequence">',
    ]
    for i in range(clean["checked"]):
        x = 20 + i * 70
        if i:
            lines.append(f'<path d="M{x - 56} 22h42" stroke="#17475e"/>')
        lines.append(
            f'<circle cx="{x}" cy="22" r="14" fill="#176950"/>'
            f'<text x="{x}" y="27" text-anchor="middle" fill="white">{i + 1}</text>'
        )
    lines.extend(["</svg>", "<h2>Crash recovery matrix</h2>"])
    for scenario in scenarios:
        if "recoveries" not in scenario:
            continue
        base = scenario["baseline"]
        rows = scenario["recoveries"]
        phases = list(dict.fromkeys(row["crash"]["phase"] for row in rows))
        steps = list(
            dict.fromkeys((row["crash"]["branch_id"], row["crash"]["step_key"]) for row in rows)
        )
        lines.extend(
            [
                f"<h3>{escape(scenario['name'])}</h3>",
                f"<p>Baseline state <code>{escape(base['state_sha256'])}</code></p>",
                "<p>Each cell shows physical receiver applications across crash and resume.</p>",
                (
                    f'<svg viewBox="0 0 {185 + 110 * len(phases)} {36 + 30 * len(steps)}" role="img" '
                    'aria-label="Observed applications by step and crash phase">'
                ),
            ]
        )
        for index, phase in enumerate(phases):
            lines.append(
                f'<text x="{182 + 110 * index}" y="16" font-size="11">{escape(phase)}</text>'
            )
        for index, (branch, step) in enumerate(steps):
            lines.append(
                f'<text x="2" y="{45 + 30 * index}" font-size="13">{escape(branch)} / {escape(step)}</text>'
            )
        for row in rows:
            crash = row["crash"]
            x = 180 + 110 * phases.index(crash["phase"])
            y = 24 + 30 * steps.index((crash["branch_id"], crash["step_key"]))
            ok = row["chain_valid"] and row["effects_sha256"] == base["effects_sha256"]
            color = "#176950" if ok else "#963610"
            lines.append(
                f'<rect x="{x}" y="{y}" width="98" height="26" fill="{color}"/>'
                f'<text x="{x + 49}" y="{y + 18}" text-anchor="middle" fill="white">{int(row["applications"])}</text>'
            )
        lines.extend(
            [
                "</svg>",
                (
                    "<table><caption>Receiver applications and recovery outcomes</caption>"
                    "<thead><tr><th>Branch / step</th><th>Crash phase</th><th>Applications</th>"
                    "<th>Live effects</th><th>Replay hits</th><th>Verification</th></tr></thead><tbody>"
                ),
            ]
        )
        for row in scenario["recoveries"]:
            point = row["crash"]
            valid = (
                row["chain_valid"]
                and row["state_sha256"] == base["state_sha256"]
                and (
                    row["output_sha256"] == base["output_sha256"]
                    and row["applications"] == base["applications"]
                )
            )
            lines.append(
                f"<tr><td>{escape(point['branch_id'])} / {escape(point['step_key'])}</td>"
                f"<td>{escape(point['phase'])}</td><td>{int(row['applications'])}</td>"
                f"<td>{int(row['live_effects'])}</td><td>{int(row['replay_hits'])}</td>"
                f"<td>{'Passed' if valid else 'Failed'}</td></tr>"
            )
        lines.append("</tbody></table>")
    timeline = report["timeline"]
    lines.extend(
        [
            "<h2>Branch timeline</h2>",
            f'<svg viewBox="0 0 680 {len(timeline) * 28 + 8}" role="img" aria-label="Branch event timeline">',
        ]
    )
    for i, e in enumerate(timeline):
        y = i * 28 + 20
        label = escape(f"{e['seq']}   {e['branch']} / {e['step']}   {e['status']}")
        lines.append(
            f'<circle cx="10" cy="{y - 4}" r="4" fill="#176950"/>'
            f'<text x="24" y="{y}">{label}</text>'
        )
    if any(s["name"] == "async-cancellation-subrun-tree" for s in scenarios):
        lines.extend(
            [
                "</svg>",
                "<h2>Benchmark scenarios</h2>",
                "<table><thead><tr><th>Scenario</th><th>Observed result</th></tr></thead><tbody>",
            ]
        )
        for scenario in scenarios:
            name = scenario["name"]
            if "recoveries" in scenario:
                detail = f"{len(scenario['recoveries'])} verified crash schedules"
            elif name == "chain-integrity":
                detail = f"Altered event detected at sequence {altered['at_seq']}"
            elif name == "replay-divergence":
                detail = f"Conflicting input rejected after {scenario['dispatches']} dispatch"
            elif name == "offline-report-cli":
                detail = f"{scenario['verified_events']} entries verified by the CLI"
            elif name == "async-cancellation-subrun-tree":
                detail = (
                    f"{scenario['applications']} physical application after cancellation, "
                    f"{scenario['child_workflows']} child workflow, {scenario['runs']} verified runs"
                )
            elif name == "split-brain-lease-fencing":
                detail = (
                    f"Token {scenario['takeover_token']} took over from {scenario['first_token']}, "
                    f"{scenario['zombie_dispatches']} stale dispatches"
                )
            elif name == "deterministic-retry-guards":
                detail = (
                    f"Attempts at {scenario['dispatch_times']} seconds. "
                    f"Stopped on {', '.join(scenario['stopped'])}"
                )
            elif name == "S13_hitl_approval_quorum_crash_resume":
                detail = f"{scenario['approvals']} approvals, {scenario['applications']} physical application"
            elif name == "S14_merkle_inclusion_and_tamper_detection":
                detail = f"{scenario['verified']} inclusion proofs, {scenario['rejected']} altered leaves rejected"
            elif name == "S15_lease_protected_compaction_gc":
                detail = (
                    f"Approval pinned at sequence {scenario['approval_pin']}, "
                    f"active subrun pinned at {scenario['subrun_pin']}. "
                    f"Fencing token {scenario['fencing_token']}, "
                    f"{scenario['verified_receipts']} verified receipts"
                )
            elif name == "S16_mixed_compaction_gc":
                reasons = ", ".join(
                    f"{run} ({why})" for run, why in sorted(scenario["skipped"].items())
                )
                detail = (
                    f"Compacted {', '.join(scenario['compacted'])}. Skipped {reasons}. "
                    f"Rejected {scenario['tamper_rejections']} altered receipts"
                )
            elif name == "S17_saga_crash_resume":
                detail = (
                    f"Verified recovery at {scenario['crash_boundaries']} durable event boundaries"
                )
            elif name == "S18_saga_compensation_exhaustion":
                detail = (
                    f"Compensation attempts in order: {', '.join(scenario['rollback_attempts'])}"
                )
            elif name == "chaos_soak_multi_worker_fencing":
                detail = f"{len(scenario['trials'])} trials with seed {scenario['profile']['seed']}"
            elif name == "sqlite_wal_tamper_and_migration":
                detail = f"{len(scenario['clean']['runs'])} migrated run checked before and after tampering"
            else:
                detail = (
                    f"{scenario['spans']} restored spans, {len(scenario['schema_files'])} schemas, "
                    f"manifest {scenario['manifest_sha256']}"
                )
            lines.append(f"<tr><td>{escape(name)}</td><td>{escape(detail)}</td></tr>")
        lines.append("</tbody></table>")
        for scenario in scenarios:
            if scenario["name"] == "chaos_soak_multi_worker_fencing":
                lines.extend(_chaos_matrix(scenario["trials"]))
                continue
            elif scenario["name"] == "sqlite_wal_tamper_and_migration":
                title = "SQLite WAL audit"
                clean_audit, damaged = scenario["clean"], scenario["tampered"]
                measures = [
                    ("Valid migrated runs", sum(r["valid"] for r in clean_audit["runs"].values())),
                    ("Snapshot rows", clean_audit["snapshots"]),
                    ("Receipt rows", clean_audit["receipts"]),
                    ("Detected alterations", len(damaged["errors"])),
                ]
            elif scenario["name"] == "replay-divergence" and any(
                s["name"] == "split-brain-lease-fencing" for s in scenarios
            ):
                title = "Dispatches before replay rejection"
                measures = [("Dispatches", scenario["dispatches"])]
            elif scenario["name"] == "split-brain-lease-fencing":
                title = "Worker takeover"
                measures = [
                    ("First token", scenario["first_token"]),
                    ("Takeover token", scenario["takeover_token"]),
                    ("Stale dispatches", scenario["zombie_dispatches"]),
                ]
            elif scenario["name"] == "deterministic-retry-guards":
                title = "Retry dispatch time in seconds"
                measures = [
                    (f"Attempt {i}", t) for i, t in enumerate(scenario["dispatch_times"], 1)
                ]
            elif scenario["name"] == "async-cancellation-subrun-tree":
                title = "Cancellation recovery and delegation"
                measures = [
                    ("Physical writes", scenario["applications"]),
                    ("Child workflows", scenario["child_workflows"]),
                    ("Verified runs", scenario["runs"]),
                ]
            elif scenario["name"] == "archive-compaction-otlp-schemas":
                title = "Restored artifacts"
                measures = [
                    ("Trace spans", scenario["spans"]),
                    ("Schema files", len(scenario["schema_files"])),
                ]
            else:
                continue
            lines.append(f"<h3>{title}</h3>")
            lines.append(
                f'<svg viewBox="0 0 640 {len(measures) * 30}" role="img" aria-label="{title}">'
            )
            largest = max(value for _, value in measures)
            for index, (label, value) in enumerate(measures):
                y = 30 * index
                width = 350 * int(value) // max(1, largest)
                lines.append(
                    f'<text x="0" y="{y + 18}">{label}</text>'
                    f'<rect x="160" y="{y + 2}" width="{width}" height="19" fill="#176950"/>'
                    f'<text x="{170 + width}" y="{y + 18}">{int(value)}</text>'
                )
            lines.append("</svg>")
        return "\n".join([*lines, "</main></html>", ""])
    return "\n".join([*lines, "</svg></main></html>", ""])


def _chaos_matrix(trials: list[dict[str, Any]]) -> list[str]:
    title = "Chaos soak invariant matrix"
    lines = [
        f"<h3>{title}</h3>",
        f'<svg viewBox="0 0 780 {32 + 26 * len(trials)}" role="img" aria-label="{title}">',
    ]
    for x, label in (
        (4, "Trial / backend / crash phase"),
        (330, "Duplicates"),
        (440, "Fenced / expected"),
        (600, "Chain"),
        (689, "Oracle"),
    ):
        lines.append(f'<text x="{x}" y="18" font-size="14">{label}</text>')
    for i, trial in enumerate(trials):
        y = 43 + 26 * i
        label = escape(f"{trial['trial']} / {trial['backend']} / {trial['phase']}")
        lines.append(f'<text x="4" y="{y}" font-size="14">{label}</text>')
        observed, expected = (
            int(trial["stale_writes_rejected"]),
            int(trial["expected_stale_writes"]),
        )
        duplicates = int(trial["duplicate_side_effects"])
        for x, value, ok in (
            (330, str(duplicates), duplicates == 0),
            (440, f"{observed} / {expected}", observed >= expected),
            (600, "Pass" if trial["chain_valid"] else "Fail", trial["chain_valid"]),
            (
                689,
                "Pass" if trial["final_state_matches_oracle"] else "Fail",
                trial["final_state_matches_oracle"],
            ),
        ):
            color = "#176950" if ok else "#963610"
            lines.append(
                f'<rect x="{x}" y="{y - 16}" width="74" height="21" fill="{color}"/>'
                f'<text x="{x + 37}" y="{y}" text-anchor="middle" fill="white">{value}</text>'
            )
    return [*lines, "</svg>"]
