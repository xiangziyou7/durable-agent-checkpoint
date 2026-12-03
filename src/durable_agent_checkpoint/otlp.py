"""Deterministic OTLP/JSON projection of durable journal events."""

from typing import Any

from ._core import IntegrityError, StepStatus, sha256_canonical
from .journal import ExecutionJournal


def export_run_otlp(
    journal: ExecutionJournal, run_id: str, *, base_time_ns: int = 0
) -> dict[str, Any]:
    with journal.transaction(write=False):
        chain = journal.verify_chain(run_id)
        if not chain.valid:
            raise IntegrityError(chain.reason)
        entries = journal.entries(run_id)
    end = base_time_ns + 2 * len(entries) + 1
    if type(base_time_ns) is not int or base_time_ns < 0 or end >= 2**64:
        raise ValueError("span timestamps must fit unsigned 64-bit nanoseconds")
    trace = sha256_canonical(["trace", run_id])[:32]

    def span_id(seq: int) -> str:
        return sha256_canonical(["span", run_id, seq])[:16]

    def attr(key: str, value: str) -> dict[str, Any]:
        return {"key": key, "value": {"stringValue": value}}

    spans: list[dict[str, Any]] = [
        {
            "traceId": trace,
            "spanId": span_id(0),
            "name": run_id,
            "kind": 1,
            "startTimeUnixNano": str(base_time_ns),
            "endTimeUnixNano": str(end),
            "attributes": [attr("dac.run_id", run_id), attr("dac.head_sha256", chain.head_sha256)],
        }
    ]
    attempts: dict[tuple[str, str], int] = {}
    for e in entries:
        key = e.branch_id, e.step_key
        category = "step"
        if e.step_key.startswith("@undo/"):
            category = "compensation"
        elif e.step_key in ("@fork", "@promote", "@closed", "@rollback"):
            category = "branch"
        elif e.step_key.startswith("@"):
            category = "checkpoint"
        if e.status == StepStatus.RUNNING and e.output_json is None:
            attempts[key] = attempts.get(key, 0) + 1
            if attempts[key] > 1:
                category = "retry"
        start = base_time_ns + 2 * e.seq - 1
        spans.append(
            {
                "traceId": trace,
                "spanId": span_id(e.seq),
                "parentSpanId": span_id(0),
                "name": f"{e.branch_id}/{e.step_key} {e.status.value}",
                "kind": 1,
                "startTimeUnixNano": str(start),
                "endTimeUnixNano": str(start + 1),
                "attributes": [
                    attr("dac.branch", e.branch_id),
                    attr("dac.step", e.step_key),
                    attr("dac.status", e.status.value),
                    attr("dac.category", category),
                    attr("dac.effect_kind", e.kind.value),
                    {"key": "dac.attempt", "value": {"intValue": str(attempts.get(key, 0))}},
                ],
                "links": [{"traceId": trace, "spanId": span_id(e.parent_seq)}]
                if e.parent_seq
                else [],
                "status": {"code": 2 if e.status == StepStatus.FAILED else 0},
            }
        )
    return {
        "resourceSpans": [
            {
                "resource": {"attributes": [attr("service.name", "durable-agent-checkpoint")]},
                "scopeSpans": [{"scope": {"name": "durable_agent_checkpoint"}, "spans": spans}],
            }
        ]
    }
