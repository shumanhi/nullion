"""Shared approval decision helpers for chat and web surfaces."""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime
from functools import wraps
import threading
from typing import Any, Callable, Iterable

from nullion.agent_turn_limits import (
    AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND,
    CONTINUE_MULTIPLIER,
    multiplier_for_limit_extension_mode,
)
from nullion.approvals import (
    ApprovalDecisionBusy,
    ApprovalDecisionConflict,
    ApprovalRequest,
    ApprovalStatus,
    TERMINAL_DESTRUCTIVE_ACTION_REQUEST_KIND,
    TERMINAL_DESTRUCTIVE_PERMISSION_PREFIX,
)
from nullion.policy import BoundaryKind


ApprovalMode = str
_reviewed_approval: ContextVar[ApprovalRequest | None] = ContextVar("reviewed_approval", default=None)


@contextmanager
def reviewed_approval_scope(approval: ApprovalRequest | None):
    token = _reviewed_approval.set(approval)
    try:
        yield
    finally:
        _reviewed_approval.reset(token)


def require_matching_approval_review(approval: ApprovalRequest) -> ApprovalRequest:
    reviewed = _reviewed_approval.get()
    if reviewed is None or reviewed.approval_id != approval.approval_id:
        return approval
    if approval != reviewed:
        raise ApprovalDecisionConflict("This request changed. Refresh the approval review and choose again.")
    return reviewed


@dataclass(frozen=True, slots=True)
class ApprovalDecisionResult:
    approval: ApprovalRequest
    mode: ApprovalMode
    auto_approved_ids: tuple[str, ...] = ()


def approval_status_value(approval: ApprovalRequest) -> str:
    status = getattr(approval, "status", None)
    return str(getattr(status, "value", status)).lower()


def normalize_approval_mode(mode: object, *, allowed: Iterable[str] = ("once", "always", "run", "service")) -> str:
    normalized = str(mode or "once").strip().lower()
    allowed_set = set(allowed)
    if normalized not in allowed_set:
        raise ValueError(f"mode must be {', '.join(repr(value) for value in sorted(allowed_set))}")
    return normalized


def approval_context(approval: ApprovalRequest) -> dict[str, object]:
    return approval.context if isinstance(approval.context, dict) else {}


def approval_tool_permissions(approval: ApprovalRequest) -> list[str]:
    if approval.request_kind == AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND:
        return []
    if approval.request_kind == TERMINAL_DESTRUCTIVE_ACTION_REQUEST_KIND:
        ctx = approval_context(approval)
        token = ctx.get("destructive_permission_token")
        if isinstance(token, str) and token.strip():
            return [f"{TERMINAL_DESTRUCTIVE_PERMISSION_PREFIX}{token.strip()}"]
        return []
    if approval.request_kind == "boundary_policy" or approval.action == "allow_boundary":
        return []
    ctx = approval_context(approval)
    tool_name = ctx.get("tool_name")
    if isinstance(tool_name, str) and tool_name:
        return [f"tool:{tool_name}"]
    if approval.action == "use_tool":
        return [f"tool:{approval.resource}"]
    if approval.action != "allow_boundary":
        return [f"{approval.action}:{approval.resource}"]
    return []


def approval_boundary_kind(approval: ApprovalRequest) -> BoundaryKind | None:
    ctx = approval_context(approval)
    raw_value = ctx.get("boundary_kind")
    if raw_value is None and (approval.request_kind == "boundary_policy" or approval.action == "allow_boundary"):
        raw_value = "outbound_network"
    if not isinstance(raw_value, str) or not raw_value:
        return None
    try:
        return BoundaryKind(raw_value)
    except ValueError:
        return None


def approval_selector(approval: ApprovalRequest, name: str) -> str | None:
    ctx = approval_context(approval)
    selectors = ctx.get("selector_candidates") if isinstance(ctx.get("selector_candidates"), dict) else {}
    value = selectors.get(name)
    if isinstance(value, str) and value:
        return value
    if name == "always_allow":
        return approval_selector(approval, "allow_once")
    if name == "allow_once" and approval.request_kind == "boundary_policy":
        return approval.resource
    return None


def standing_selector(approval: ApprovalRequest) -> str | None:
    """What a lasting answer on this card covers: the choice that was made, otherwise what "Always allow" would cover."""
    chosen = "service" if approval_context(approval).get("decision_mode") == "service" else "always_allow"
    ctx = approval_context(approval)
    selectors = ctx.get("selector_candidates") if isinstance(ctx.get("selector_candidates"), dict) else {}
    value = selectors.get(chosen)
    return value if isinstance(value, str) and value else None


def card_modes(approval: ApprovalRequest) -> tuple[str, ...]:
    """The decision behind each number on a card with named choices. The last one is always no."""
    return ("once", "always", *(("service",) if approval_selector(approval, "service") else ()), "deny")


def is_outbound_boundary_approval(approval: ApprovalRequest) -> bool:
    return (
        (approval.request_kind == "boundary_policy" or approval.action == "allow_boundary")
        and approval_boundary_kind(approval) is BoundaryKind.OUTBOUND_NETWORK
    )


def approval_decision_reason(*, mode: str, source: str) -> str:
    source_label = str(source or "operator").strip() or "operator"
    multiplier = multiplier_for_limit_extension_mode(mode)
    if multiplier == CONTINUE_MULTIPLIER:
        return f"Continue chosen from {source_label}"
    if multiplier is not None:
        return f"Approved {multiplier}x tool budget from {source_label}"
    if mode == "run":
        return f"Allowed all web domains from {source_label}"
    if mode == "always":
        return f"Always allowed from {source_label}"
    if mode == "service":
        return f"Every tool of the connection always allowed from {source_label}"
    return f"Allowed once from {source_label}"


REPLACED_BY = "runtime"
REPLACED_REASON = "Replaced by your changed request. Nothing was run from this card."


TASK_DELETED_REASON = "This was already deleted, so there was nothing left to do. Nothing was run from this card."


def closing_reason(approval: Any) -> str | None:
    """Why Nullion closed this card for good. No later answer may run it."""
    reason = getattr(approval, "decision_reason", None)
    return reason if (reason in {REPLACED_REASON, TASK_DELETED_REASON} and getattr(approval, "decided_by", None) == REPLACED_BY
                      and approval_status_value(approval) == ApprovalStatus.DENIED.value) else None


def approval_was_replaced(approval: Any) -> bool:
    return closing_reason(approval) == REPLACED_REASON


CHANGING_REASON = "This request is being changed. Use the new card when it appears, or press this one again if the change fails."
_CHANGE_LOCK = threading.Lock()
_CHANGE: ContextVar[object | None] = ContextVar("nullion_request_change", default=None)


class ApprovalBeingChanged(ApprovalDecisionConflict):
    """Nothing was decided. The same card works again if the change fails."""


def holds_changed_cards(turn):
    """Release the cards that a turn holds when it ends, also when it breaks."""
    @wraps(turn)
    def run(runtime, *args, **kwargs):
        owner = object()
        token = _CHANGE.set(owner)
        try:
            return turn(runtime, *args, **kwargs)
        finally:
            _CHANGE.reset(token)
            with _CHANGE_LOCK:
                held = getattr(getattr(runtime, "store", None), "approvals_being_changed", None) or {}
                for approval_id in [key for key, value in held.items() if value is owner]:
                    del held[approval_id]
    return run


def hold_changed_cards(store, approval_ids) -> None:
    """Only the version the user asked for last may run while the change is worked out."""
    owner = _CHANGE.get()
    if owner is not None and approval_ids:
        with _CHANGE_LOCK:
            store.approvals_being_changed.update(dict.fromkeys(approval_ids, owner))


def approval_is_being_changed(store, approval_id: str) -> bool:
    with _CHANGE_LOCK:
        return approval_id in (getattr(store, "approvals_being_changed", None) or {})


def approve_request_with_mode(
    runtime: Any,
    approval_id: str,
    *,
    mode: str = "once",
    source: str,
    expires_at: datetime | None = None,
    run_expires_at: datetime | None = None,
    auto_approve_run_boundaries: bool = False,
    allow_redecide_denied: bool = False,
    run_expiry_factory: Callable[[], datetime | None] | None = None,
) -> ApprovalDecisionResult:
    store = runtime.store
    approval = store.get_approval_request(approval_id)
    if approval is None:
        raise KeyError(approval_id)
    if reason := closing_reason(approval):
        # Not even "Allow once" in the decision history may bring the old version back.
        raise ApprovalDecisionConflict(reason)
    if approval_status_value(approval) != ApprovalStatus.APPROVED.value and approval_is_being_changed(store, approval_id):
        raise ApprovalBeingChanged(CHANGING_REASON)
    from nullion.approval_resume import active_report_destination_matches
    from nullion.member_approvals import require_own_answer

    require_own_answer(approval)
    if not active_report_destination_matches(approval):
        raise ApprovalDecisionConflict("Open this approval in the original scheduled chat.")
    approval = require_matching_approval_review(approval)
    from nullion.admin_settings import SETTINGS_REQUEST_KIND, validate_settings_decision
    if approval.request_kind == SETTINGS_REQUEST_KIND:
        mode = normalize_approval_mode(mode, allowed=("once",))
        validate_settings_decision(approval, mode=mode)
        allow_redecide_denied = False
    if approval.action == "use_tool" and approval.resource in {"delete_live_tracker", "memory_forget"}:
        mode = normalize_approval_mode(mode, allowed=("once",))
        allow_redecide_denied = False
    if approval_context(approval).get("asks_each_time") is True:
        mode = normalize_approval_mode(mode, allowed=("once",))
    from nullion.approvals import is_calendar_change_approval, is_mcp_tool_approval
    if is_calendar_change_approval(approval):
        mode = normalize_approval_mode(mode, allowed=("once", "always"))
        # A standing calendar permission lasts until revoked. An expiry
        # would silently pause the scheduled jobs that depend on it.
        expires_at = None
    if is_mcp_tool_approval(approval):
        if "@" not in str(approval_context(approval).get("target") or ""):
            # Its permission would name no saved connection, so it could never count.
            raise ApprovalDecisionConflict("This card is from before an update. Please ask again.")
        # Only what the card offers. A lasting yes holds until it is taken back or the connection changes.
        mode = normalize_approval_mode(mode, allowed=card_modes(approval)[:-1])
        expires_at = None
    research_budget = (approval.request_kind == AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND
                       and isinstance(approval_context(approval).get("research_budget"), dict))
    from nullion.agent_turn_limits import is_bound_hard_limit

    exact_budget = research_budget or is_bound_hard_limit(approval, None)
    if exact_budget:
        allow_redecide_denied = False
    if approval.request_kind == AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND:
        from nullion.agent_turn_limits import limit_extension_mode_for_request
        mode = limit_extension_mode_for_request(approval, mode)
    normalized_mode = normalize_approval_mode(
        mode,
        allowed=(
            ("once", "always", "run", *(("service",) if approval_selector(approval, "service") else ()))
            if approval.request_kind != AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND
            else ("limit_1x", "limit_2x", "limit_5x", "limit_10x")
        ),
    )

    status = approval_status_value(approval)
    if status == ApprovalStatus.DENIED.value:
        if not allow_redecide_denied:
            raise ApprovalDecisionConflict("This request was already denied.")
    if status == ApprovalStatus.APPROVED.value:
        committed_mode = approval_context(approval).get("decision_mode")
        if exact_budget and committed_mode and committed_mode != normalized_mode:
            raise ApprovalDecisionConflict("This request already has a different decision.")
        return ApprovalDecisionResult(approval=approval, mode=str(committed_mode or normalized_mode))

    boundary_kind = approval_boundary_kind(approval)
    is_run_wide_web = normalized_mode == "run" and boundary_kind is BoundaryKind.OUTBOUND_NETWORK
    decision_expires_at = run_expires_at if is_run_wide_web else expires_at
    if is_run_wide_web and decision_expires_at is None and run_expiry_factory is not None:
        decision_expires_at = run_expiry_factory()

    approved = runtime.approve_approval_request(
        approval.approval_id,
        principal_id=approval.requested_by,
        permissions=approval_tool_permissions(approval),
        boundary_allow_once_selector=(
            approval_selector(approval, "allow_once")
            if normalized_mode == "once"
            else None
        ),
        boundary_allow_once_uses=None,
        boundary_always_allow_selector=(
            "*"
            if is_run_wide_web
            else approval_selector(approval, "always_allow")
            if normalized_mode == "always"
            else approval_selector(approval, "service")
            if normalized_mode == "service"
            else None
        ),
        boundary_kind=boundary_kind,
        expires_at=decision_expires_at,
        actor="operator",
        reason=approval_decision_reason(mode=normalized_mode, source=source),
        decision_mode=normalized_mode,
        expected_approval=approval,
        reconsider_denied=allow_redecide_denied,
    )

    committed_mode = str(approval_context(approved).get("decision_mode") or normalized_mode)
    if committed_mode != normalized_mode:
        if exact_budget:
            raise ApprovalDecisionConflict("This request already has a different decision.")
        return ApprovalDecisionResult(approval=approved, mode=committed_mode)

    auto_approved_ids: list[str] = []
    if is_run_wide_web and auto_approve_run_boundaries:
        for other in store.list_approval_requests():
            if other.approval_id == approved.approval_id:
                continue
            if approval_status_value(other) != ApprovalStatus.PENDING.value:
                continue
            if approval_is_being_changed(store, other.approval_id):
                continue
            if not is_outbound_boundary_approval(other):
                continue
            other_boundary_kind = approval_boundary_kind(other)
            try:
                secondary = runtime.approve_approval_request(
                    other.approval_id,
                    principal_id=other.requested_by,
                    permissions=approval_tool_permissions(other),
                    boundary_always_allow_selector="*",
                    boundary_kind=other_boundary_kind,
                    expires_at=decision_expires_at,
                    actor="operator",
                    reason=approval_decision_reason(mode="run", source=f"{source} global web access"),
                    decision_mode="run",
                    expected_approval=other,
                )
            except (ApprovalDecisionConflict, ApprovalDecisionBusy):
                # The primary wildcard is already durable. A secondary card
                # owned by another decision or temporarily locked stays independent.
                continue
            if approval_context(secondary).get("decision_mode") in {None, "run"}:
                auto_approved_ids.append(other.approval_id)

    return ApprovalDecisionResult(
        approval=approved,
        mode=normalized_mode,
        auto_approved_ids=tuple(auto_approved_ids),
    )
