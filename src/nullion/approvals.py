"""Approval flow primitives for Project Nullion."""

import copy
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from enum import Enum
from uuid import uuid4

from nullion.policy import BoundaryKind, BoundaryPolicyRule, PolicyMode


TERMINAL_DESTRUCTIVE_ACTION_REQUEST_KIND = "terminal_destructive_action"
TERMINAL_DESTRUCTIVE_PERMISSION_PREFIX = "terminal_destructive:"


class ApprovalStatus(str, Enum):
    PENDING = "pending"
    APPROVED = "approved"
    DENIED = "denied"


class ApprovalDecisionBusy(ValueError):
    """Storage did not commit a decision, so the same review can be retried."""

    def __init__(self):
        super().__init__("The decision could not be saved because storage is busy. Try the same decision again.")


class ApprovalDecisionConflict(ValueError):
    """The saved review differs from the one the operator chose."""


@dataclass(slots=True)
class ApprovalRequest:
    approval_id: str
    requested_by: str
    action: str
    resource: str
    status: ApprovalStatus
    created_at: datetime
    request_kind: str = "capability_grant"
    context: dict[str, object] | None = None
    decided_by: str | None = None
    decided_at: datetime | None = None
    decision_reason: str | None = None


# Each tool keeps its own standing permission. "Always allow" never spans two of them.
CALENDAR_CHANGE_TOOLS = frozenset({"calendar_create", "calendar_update", "calendar_respond", "calendar_delete"})


def is_calendar_change_approval(approval: ApprovalRequest | None) -> bool:
    return approval is not None and approval.action == "use_tool" and approval.resource in CALENDAR_CHANGE_TOOLS


def is_mcp_tool_approval(approval: ApprovalRequest | None) -> bool:
    """A card about running one tool of a connected MCP server."""
    from nullion.policy import MCP_TOOL_PREFIX

    context = getattr(approval, "context", None)
    return (isinstance(context, dict) and context.get("boundary_kind") == "account_access"
            and str(context.get("target") or "").startswith(MCP_TOOL_PREFIX))


def boundary_operation(approval: ApprovalRequest | None) -> str | None:
    """What a card asked to do with its target, such as "read" or "write"."""
    value = (getattr(approval, "context", None) or {}).get("operation")
    return value if isinstance(value, str) else None


def is_strict_approval(approval: ApprovalRequest | None) -> bool:
    """A card that only Strict asks for. Its lasting yes covers one exact command or one file."""
    context = getattr(approval, "context", None)
    return (isinstance(context, dict) and context.get("security_level") == "strict"
            and context.get("asks_each_time") is not True)


def has_numbered_choices(approval: ApprovalRequest | None) -> bool:
    """These cards name what each lasting answer covers, so every chat shows the choices and takes their number."""
    return is_calendar_change_approval(approval) or is_mcp_tool_approval(approval) or is_strict_approval(approval)


def requires_exact_tool_review(approval: ApprovalRequest | None) -> bool:
    if approval is None or approval.action != "use_tool":
        return False
    context = approval.context or {}
    adapter = context.get("adapter_approval_context")
    arguments = context.get("tool_arguments")
    return (
        approval.resource == "email_send"
        or (isinstance(arguments, dict) and isinstance(arguments.get("saved_tool"), dict))
        or context.get("decision_mode") == "once"
        or context.get("tool_permission_scope") == "exact_invocation"
        or isinstance(adapter, dict) and adapter.get("tool_permission_scope") == "exact_invocation"
    )


@dataclass(slots=True)
class PermissionGrant:
    grant_id: str
    approval_id: str
    principal_id: str
    permission: str
    granted_by: str
    granted_at: datetime
    expires_at: datetime | None = None
    revoked_by: str | None = None
    revoked_at: datetime | None = None
    revoked_reason: str | None = None

    @property
    def capability(self) -> str:
        return self.permission


@dataclass(slots=True)
class BoundaryPermit:
    permit_id: str
    approval_id: str
    principal_id: str
    boundary_kind: BoundaryKind
    selector: str
    granted_by: str
    granted_at: datetime
    uses_remaining: int = 1
    expires_at: datetime | None = None
    revoked_by: str | None = None
    revoked_at: datetime | None = None
    revoked_reason: str | None = None


def create_approval_request(
    requested_by: str,
    action: str,
    resource: str,
    *,
    request_kind: str = "capability_grant",
    context: dict[str, object] | None = None,
) -> ApprovalRequest:
    return ApprovalRequest(
        approval_id=str(uuid4()),
        requested_by=requested_by,
        action=action,
        resource=resource,
        status=ApprovalStatus.PENDING,
        created_at=datetime.now(UTC),
        request_kind=request_kind,
        context=copy.deepcopy(context) if context is not None else None,
    )


def create_permission_grant(
    *,
    approval_id: str,
    principal_id: str,
    permission: str,
    granted_by: str,
    grant_id: str | None = None,
    granted_at: datetime | None = None,
    expires_at: datetime | None = None,
    revoked_by: str | None = None,
    revoked_at: datetime | None = None,
    revoked_reason: str | None = None,
) -> PermissionGrant:
    return PermissionGrant(
        grant_id=grant_id or str(uuid4()),
        approval_id=approval_id,
        principal_id=principal_id,
        permission=permission,
        granted_by=granted_by,
        granted_at=granted_at or datetime.now(UTC),
        expires_at=expires_at,
        revoked_by=revoked_by,
        revoked_at=revoked_at,
        revoked_reason=revoked_reason,
    )


def create_boundary_permit(
    *,
    approval_id: str,
    principal_id: str,
    boundary_kind: BoundaryKind,
    selector: str,
    granted_by: str,
    permit_id: str | None = None,
    granted_at: datetime | None = None,
    uses_remaining: int = 1,
    expires_at: datetime | None = None,
    revoked_by: str | None = None,
    revoked_at: datetime | None = None,
    revoked_reason: str | None = None,
) -> BoundaryPermit:
    return BoundaryPermit(
        permit_id=permit_id or str(uuid4()),
        approval_id=approval_id,
        principal_id=principal_id,
        boundary_kind=boundary_kind,
        selector=selector,
        granted_by=granted_by,
        granted_at=granted_at or datetime.now(UTC),
        uses_remaining=uses_remaining,
        expires_at=expires_at,
        revoked_by=revoked_by,
        revoked_at=revoked_at,
        revoked_reason=revoked_reason,
    )


def permit_as_rule(store, permit: BoundaryPermit, principal_id: str) -> BoundaryPolicyRule:
    """A yes for one time, in the form in which saved rules are compared. Its card says what it was for."""
    return BoundaryPolicyRule(
        rule_id=f"permit:{permit.permit_id}", principal_id=principal_id, kind=permit.boundary_kind, mode=PolicyMode.ALLOW,
        selector=permit.selector, created_by=permit.granted_by, created_at=permit.granted_at, expires_at=permit.expires_at,
        revoked_at=permit.revoked_at, reason="boundary_permit",
        operation=boundary_operation(store.get_approval_request(permit.approval_id)))


def _require_pending(request: ApprovalRequest) -> None:
    if request.status != ApprovalStatus.PENDING:
        raise ValueError("approval request must be pending before decision")


def revoke_permission_grant(
    grant: PermissionGrant,
    *,
    revoked_by: str,
    revoked_at: datetime | None = None,
    reason: str | None = None,
) -> PermissionGrant:
    if grant.revoked_at is not None:
        raise ValueError("permission grant is already revoked")
    return replace(
        grant,
        revoked_by=revoked_by,
        revoked_at=revoked_at or datetime.now(UTC),
        revoked_reason=reason,
    )


def is_permission_grant_active(
    grant: PermissionGrant,
    *,
    now: datetime | None = None,
) -> bool:
    check_time = now or datetime.now(UTC)
    if grant.revoked_at is not None and grant.revoked_at <= check_time:
        return False
    if grant.expires_at is not None and grant.expires_at <= check_time:
        return False
    return True


def is_boundary_permit_active(
    permit: BoundaryPermit,
    *,
    now: datetime | None = None,
) -> bool:
    check_time = now or datetime.now(UTC)
    if permit.revoked_at is not None and permit.revoked_at <= check_time:
        return False
    if permit.expires_at is not None and permit.expires_at <= check_time:
        return False
    if permit.uses_remaining <= 0:
        return False
    return True


def consume_boundary_permit(
    permit: BoundaryPermit,
    *,
    consumed_by: str | None = None,
    consumed_at: datetime | None = None,
) -> BoundaryPermit:
    del consumed_by, consumed_at
    if permit.uses_remaining <= 0:
        raise ValueError("boundary permit has no remaining uses")
    return replace(permit, uses_remaining=0)


def approve(
    request: ApprovalRequest,
    *,
    decided_by: str | None = None,
    decided_at: datetime | None = None,
    reason: str | None = None,
) -> ApprovalRequest:
    _require_pending(request)
    return replace(
        request,
        status=ApprovalStatus.APPROVED,
        decided_by=decided_by,
        decided_at=decided_at or datetime.now(UTC),
        decision_reason=reason,
    )


def deny(
    request: ApprovalRequest,
    *,
    decided_by: str | None = None,
    decided_at: datetime | None = None,
    reason: str | None = None,
) -> ApprovalRequest:
    _require_pending(request)
    return replace(
        request,
        status=ApprovalStatus.DENIED,
        decided_by=decided_by,
        decided_at=decided_at or datetime.now(UTC),
        decision_reason=reason,
    )
