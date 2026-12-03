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
    return "\n".join([*lines, "</svg></main></html>", ""])
