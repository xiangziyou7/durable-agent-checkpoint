"""Run-scoped approval checkpoints with authenticated decisions and a caller-owned clock."""

import hmac
import json
import re
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field, replace
from typing import Any, Literal

from pydantic import TypeAdapter

from ._core import IntegrityError, SideEffectKind, canonical_json, sha256_canonical
from .executor import DurableAgentRunner
from .idempotency import KeyedTool
from .journal import ExecutionJournal

Status = Literal["pending", "approved", "rejected", "expired", "cancelled"]
Verdict = Literal["approve", "reject"]


def _time(value: int) -> None:
    if type(value) is not int or value < 0:
        raise ValueError("expected nonnegative logical milliseconds")


def _digest(value: str) -> None:
    if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError("expected lowercase SHA-256 hex")


@dataclass(frozen=True)
class ApprovalPolicy:
    required_approvals: int = 1
    allowed_roles: tuple[str, ...] = ("operator", "security")
    distinct_approvers: bool = True
    ttl_ms: int = 3600_000
    require_reason_on_reject: bool = True
    fail_closed_on_expiry: bool = True

    def __post_init__(self) -> None:
        if (
            type(self.required_approvals) is not int
            or self.required_approvals < 1
            or type(self.ttl_ms) is not int
            or self.ttl_ms < 1
            or not isinstance(self.allowed_roles, tuple)
            or not self.allowed_roles
            or any(not isinstance(r, str) or not r.strip() for r in self.allowed_roles)
            or any(
                type(flag) is not bool
                for flag in (
                    self.distinct_approvers,
                    self.require_reason_on_reject,
                    self.fail_closed_on_expiry,
                )
            )
        ):
            raise ValueError("invalid approval policy")


_DEFAULT_POLICY = ApprovalPolicy()


@dataclass(frozen=True)
class ApprovalRequest:
    request_id: str
    run_id: str
    step_id: str
    action_summary: str
    payload_sha256: str
    created_at_ms: int
    expires_at_ms: int
    policy: ApprovalPolicy
    status: Status = "pending"


def _contract(request: ApprovalRequest) -> dict[str, Any]:
    data = asdict(request)
    del data["status"]
    data["policy"]["allowed_roles"] = list(request.policy.allowed_roles)
    return data


@dataclass(frozen=True)
class ApprovalDecision:
    decision_id: str
    request_id: str
    run_id: str
    approver_id: str
    role: str
    verdict: Verdict
    decided_at_ms: int
    reason: str
    decision_sha256: str

    def _mac(self, request: ApprovalRequest, key: bytes) -> str:
        fields = asdict(self)
        del fields["decision_sha256"]
        data = canonical_json(["dac.approval.v1", _contract(request), fields])
        return hmac.digest(key, data.encode(), "sha256").hex()

    @classmethod
    def sign(
        cls,
        request: ApprovalRequest,
        *,
        decision_id: str,
        approver_id: str,
        role: str,
        verdict: Verdict,
        decided_at_ms: int,
        key: bytes,
        reason: str = "",
    ) -> "ApprovalDecision":
        decision = cls(
            decision_id,
            request.request_id,
            request.run_id,
            approver_id,
            role,
            verdict,
            decided_at_ms,
            reason,
            "",
        )
        return replace(decision, decision_sha256=decision._mac(request, key))


@dataclass(frozen=True)
class ApprovalVerificationResult:
    request_id: str
    run_id: str
    valid: bool
    reason: str
    approvals: int
    status: Status | None
    schema_version: Literal["1.2.0"] = "1.2.0"


_REQUEST = TypeAdapter(ApprovalRequest)
_DECISION = TypeAdapter(ApprovalDecision)


@dataclass
class _History:
    request: ApprovalRequest
    last_ms: int
    decision_ids: set[str] = field(default_factory=set)
    approvers: set[str] = field(default_factory=set)
    approvals: int = 0


class ApprovalGate:
    """Review one run. Credentials map each authenticated identity to its role and HMAC key."""

    def __init__(
        self,
        store: ExecutionJournal,
        run_id: str,
        *,
        approvers: Mapping[str, tuple[str, bytes]] | None = None,
    ):
        if not run_id.strip():
            raise ValueError("empty run_id")
        self.store = store
        self.run_id = run_id
        self._approvers = dict(approvers or {})
        keys = [key for _, key in self._approvers.values()]
        if any(
            not identity.strip() or not role.strip()
            for identity, (role, _) in self._approvers.items()
        ):
            raise ValueError("empty reviewer identity or role")
        if any(not isinstance(key, bytes) or len(key) < 32 for key in keys) or len(
            set(keys)
        ) != len(keys):
            raise ValueError("each approver requires an independent key of at least 32 bytes")

    def _apply(self, state: _History, decision: ApprovalDecision, now_ms: int) -> None:
        req = state.request
        _time(now_ms)
        _time(decision.decided_at_ms)
        if req.status != "pending" or not state.last_ms <= now_ms < req.expires_at_ms:
            raise ValueError("request is closed or outside its time window")
        if (
            decision.run_id != self.run_id
            or decision.request_id != req.request_id
            or not req.created_at_ms <= decision.decided_at_ms <= now_ms
        ):
            raise ValueError("decision does not match request or clock")
        credential = self._approvers.get(decision.approver_id)
        if (
            not credential
            or credential[0] != decision.role
            or decision.role not in req.policy.allowed_roles
        ):
            raise ValueError("unauthorized approver or role")
        _digest(decision.decision_sha256)
        if not hmac.compare_digest(decision._mac(req, credential[1]), decision.decision_sha256):
            raise ValueError("invalid decision authentication")
        if (
            not decision.decision_id.strip()
            or decision.decision_id in state.decision_ids
            or (req.policy.distinct_approvers and decision.approver_id in state.approvers)
        ):
            raise ValueError("empty or reused decision identity")
        if decision.verdict == "reject":
            if req.policy.require_reason_on_reject and not decision.reason.strip():
                raise ValueError("rejection requires a reason")
            state.request = replace(req, status="rejected")
        elif decision.verdict == "approve":
            state.approvals += 1
            if state.approvals >= req.policy.required_approvals:
                state.request = replace(req, status="approved")
        else:
            raise ValueError("unknown verdict")
        state.decision_ids.add(decision.decision_id)
        state.approvers.add(decision.approver_id)
        state.last_ms = now_ms

    def _load(self, request_id: str) -> _History | None:
        chain = self.store.verify_chain(self.run_id)
        if not chain.valid:
            raise IntegrityError(chain.reason or "invalid approval journal")
        state = None
        for event in self.store.entries(self.run_id, "main"):
            if not event.step_key.startswith("@approval/") or event.idempotency_key != request_id:
                continue
            record = event.output
            kind = record["type"]
            if kind == "APPROVAL_REQUESTED" and state is None:
                req = _REQUEST.validate_json(canonical_json(record["request"]), strict=True)
                _time(req.created_at_ms)
                _digest(req.payload_sha256)
                if (
                    req.status != "pending"
                    or req.run_id != self.run_id
                    or req.request_id != request_id
                    or event.step_key != "@approval/" + req.step_id
                    or req.expires_at_ms != req.created_at_ms + req.policy.ttl_ms
                ):
                    raise IntegrityError("invalid approval checkpoint")
                state = _History(req, req.created_at_ms)
            elif kind == "APPROVAL_DECIDED" and state is not None:
                decision = _DECISION.validate_json(canonical_json(record["decision"]), strict=True)
                self._apply(state, decision, record["now_ms"])
            elif kind == "APPROVAL_EXPIRED" and state is not None:
                _time(record["now_ms"])
                if (
                    state.request.status != "pending"
                    or record["now_ms"] < state.request.expires_at_ms
                ):
                    raise IntegrityError("invalid expiry transition")
                state.request = replace(state.request, status="expired")
            else:
                raise IntegrityError("unexpected approval transition")
        return state

    def _append(self, req: ApprovalRequest, record: object) -> None:
        self.store.append(
            self.run_id,
            "main",
            "@approval/" + req.step_id,
            idempotency_key=req.request_id,
            output_json=canonical_json(record),
        )

    def get_request(self, request_id: str) -> ApprovalRequest:
        with self.store.transaction(write=False):
            state = self._load(request_id)
            if state is None:
                raise ValueError("unknown approval request")
            return state.request

    def request_approval(
        self,
        request_id: str,
        *,
        step_id: str,
        action_summary: str,
        payload_sha256: str,
        now_ms: int,
        policy: ApprovalPolicy = _DEFAULT_POLICY,
    ) -> ApprovalRequest:
        if not all(s.strip() for s in (request_id, step_id, action_summary)) or step_id.startswith(
            "@"
        ):
            raise ValueError("request requires an id, step and action summary")
        _time(now_ms)
        _digest(payload_sha256)
        self.store.require_dispatch_boundary()
        with self.store.transaction():
            self.store.start(self.run_id)
            state = self._load(request_id)
            if state:
                req = state.request
                if (req.step_id, req.action_summary, req.payload_sha256, req.policy) != (
                    step_id,
                    action_summary,
                    payload_sha256,
                    policy,
                ):
                    raise ValueError("request identifier already bound to another contract")
                return req
            if self.store.latest(self.run_id, "main", "@approval/" + step_id) or self.store.latest(
                self.run_id, "main", step_id
            ):
                raise ValueError("step already reviewed or started")
            req = ApprovalRequest(
                request_id,
                self.run_id,
                step_id,
                action_summary,
                payload_sha256,
                now_ms,
                now_ms + policy.ttl_ms,
                policy,
            )
            self._append(
                req,
                {"type": "APPROVAL_REQUESTED", "request": {**_contract(req), "status": req.status}},
            )
            return req

    def record_decision(self, decision: ApprovalDecision, *, now_ms: int) -> ApprovalRequest:
        _time(now_ms)
        if decision.run_id != self.run_id:
            raise ValueError("decision belongs to another run")
        self.store.require_dispatch_boundary()
        with self.store.transaction():
            state = self._load(decision.request_id)
            if state is None:
                raise ValueError("unknown approval request")
            req = state.request
            if (
                req.status == "pending"
                and now_ms >= req.expires_at_ms
                and req.policy.fail_closed_on_expiry
            ):
                self._append(req, {"type": "APPROVAL_EXPIRED", "now_ms": now_ms})
                return replace(req, status="expired")
            self._apply(state, decision, now_ms)
            self._append(
                req,
                {"type": "APPROVAL_DECIDED", "now_ms": now_ms, "decision": asdict(decision)},
            )
            return state.request

    def can_resume(
        self, request_id: str, *, expected_payload_sha256: str, now_ms: int
    ) -> ApprovalVerificationResult:
        result, _ = self._verify(request_id, now_ms, expected_payload_sha256 or "")
        return result

    def verify_recorded_approval(
        self, request_id: str, *, now_ms: int
    ) -> ApprovalVerificationResult:
        """Audit the payload committed in the journal at a specified logical instant."""
        result, _ = self._verify(request_id, now_ms, None)
        return result

    def _verify(
        self, request_id: str, now_ms: int, expected_payload_sha256: str | None
    ) -> tuple[ApprovalVerificationResult, ApprovalRequest | None]:
        state = None
        try:
            _time(now_ms)
            if expected_payload_sha256 is not None:
                _digest(expected_payload_sha256)
            with self.store.transaction(write=False):
                state = self._load(request_id)
            if state is None:
                raise ValueError("unknown approval request")
            req = state.request
            if (
                expected_payload_sha256 is not None
                and expected_payload_sha256 != req.payload_sha256
            ):
                raise ValueError("payload digest mismatch")
            if now_ms < state.last_ms or now_ms >= req.expires_at_ms:
                raise ValueError("outside approval time window")
            if req.status != "approved":
                raise ValueError("approval " + req.status)
        except (ValueError, IntegrityError, TypeError, KeyError) as exc:
            return ApprovalVerificationResult(
                request_id,
                self.run_id,
                False,
                str(exc),
                state.approvals if state else 0,
                state.request.status if state else None,
            ), None
        return ApprovalVerificationResult(
            request_id, self.run_id, True, "quorum verified", state.approvals, req.status
        ), req

    def resume_step(
        self, request_id: str, tool: KeyedTool, args: dict[str, Any], *, now_ms: int
    ) -> object:
        """Dispatch the reviewed tool contract through the runner's durable receipt ledger."""
        detached = json.loads(canonical_json(args))
        digest = sha256_canonical({"tool": tool.name, "args": detached})
        result, req = self._verify(request_id, now_ms, digest)
        if req is None:
            raise ValueError(result.reason)
        runner = DurableAgentRunner(self.store, self.run_id)
        runner._approval_request_id = request_id
        return runner.run_step(req.step_id, tool, detached, kind=SideEffectKind.EXTERNAL_MUTATION)
