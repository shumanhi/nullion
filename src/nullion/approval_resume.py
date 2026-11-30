"""Durable, at-most-once ownership of an approved continuation.

A repeated tap, another surface, or a restarted adapter must not replay a
mutation. A crash leaves the claim in place: a new request is needed rather
than silently executing an action whose outcome is unknown.
"""
from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
import sqlite3
import threading
from typing import Mapping

from nullion.sqlite_connections import sqlite_connection

_LOCK = threading.Lock()
_BROWSER_CHECKPOINT = "_browser_approval_checkpoint"
_NATIVE_CLAIM_INITIAL_WAIT_SECONDS = 0.1
_CLAIM_WAIT_SECONDS = 10.0


class NativeApprovalClaimBusy(RuntimeError):
    """An exact approval could not claim ownership before reaching its handler."""


def _sqlite_claim_busy(error: sqlite3.Error) -> bool:
    code = getattr(error, "sqlite_errorcode", None)
    return type(code) is int and (code & 255) in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}


def _approval_browser_checkpoint(rows):
    first = rows[0] if rows else None
    return first.get(_BROWSER_CHECKPOINT) if isinstance(first, dict) else None


def retain_approval_browser(state, registry, cleanup_scope):
    """Pin live request-owned tabs only for a pending graph continuation."""
    from nullion.agent_orchestrator import _browser_resource
    from nullion.approvals import ApprovalStatus
    from nullion.code_mode_sessions import checkpoint_reference
    from nullion.tools import ToolSideEffectClass

    result = state.get("result")
    flow = state.get("tool_flow_context") or {}
    store = state.get("runtime_store")
    scope = flow.get("browser_session_scope")
    if not (scope and store and getattr(result, "suspended_for_approval", False) and result.approval_id):
        return
    registry = state.get("tool_registry") or registry
    browser = _browser_resource(registry)
    expired = sorted(state.get("expired_browser_receipts") or ())
    if browser is None and not expired:
        return
    suspended = store.get_suspended_turn(result.approval_id)
    approval = store.get_approval_request(result.approval_id)
    if (suspended is None or not suspended.pending_tool_calls or approval is None
            or approval.status is not ApprovalStatus.PENDING
            or approval.requested_by != state.get("principal_id")
            or suspended.conversation_id != state.get("conversation_id")):
        return
    rows = suspended.pending_tool_calls
    if not (checkpoint_reference(rows) or (approval.context or {}).get("delegated_resume")):
        # Direct action approvals return their exact receipt. Only the normal
        # read continuation comes back through this graph.
        if approval.action != "use_tool":
            return
        try:
            if registry.get_spec(approval.resource).side_effect_class is not ToolSideEffectClass.READ:
                return
        except (AttributeError, KeyError):
            return

    lease = browser.retain_paused_sessions(source_scope=cleanup_scope, browser_scope=scope,
        request_owner=flow.get("browser_session_owner")) if browser is not None else None
    if lease or expired:
        rows[0][_BROWSER_CHECKPOINT] = {"approval_id": approval.approval_id, "lease_id": lease,
            "scope": scope, "expired_receipts": expired}


def approved_browser_checkpoint(store, rows, *, conversation_id, principal_id):
    """Validate the browser binding against the exact approved saved turn."""
    from nullion.approvals import ApprovalStatus

    checkpoint = _approval_browser_checkpoint(rows)
    if not isinstance(checkpoint, dict) or store is None:
        return {}
    approval_id = checkpoint.get("approval_id")
    if not isinstance(approval_id, str) or not approval_id:
        return {}
    approval = store.get_approval_request(approval_id)
    suspended = store.get_suspended_turn(approval_id)
    if (approval is None or approval.status is not ApprovalStatus.APPROVED or approval.requested_by != principal_id
            or suspended is None or suspended.conversation_id != conversation_id
            or checkpoint != _approval_browser_checkpoint(suspended.pending_tool_calls)):
        return {}
    return checkpoint


def release_denied_approval_browser(store, approval_id, registry):
    from nullion.agent_orchestrator import _browser_resource

    suspended = store.get_suspended_turn(approval_id)
    checkpoint = _approval_browser_checkpoint(suspended.pending_tool_calls) if suspended else None
    if (isinstance(checkpoint, dict) and checkpoint.get("approval_id") == approval_id
            and (lease := checkpoint.get("lease_id")) and (browser := _browser_resource(registry)) is not None):
        browser.close_paused_lease(lease)


def scheduled_approval_history_message(approval, *, conversation_id: str) -> str | None:
    """Represent a scheduled approval without replaying its execution prompt."""
    from nullion.approvals import ApprovalStatus

    if not conversation_id or approval is None or approval.status is not ApprovalStatus.APPROVED:
        return None
    context = approval.context or {}
    flow = context.get("trigger_flow")
    if (not isinstance(flow, Mapping) or flow.get("scheduled_task_run") is not True
            or flow.get("conversation_id") != conversation_id):
        return None
    title = flow.get("cron_name")
    if not isinstance(title, str) or not title.strip():
        return "Scheduled task approval"
    return "Scheduled task approval — " + " ".join(title.split())[:160]


def scheduled_email_confirmation_receipt(approval, *, conversation_id: str, tool_results):
    """Return the exact successful native send for a confirmation-only scheduled run."""
    from nullion.approvals import ApprovalStatus
    from nullion.tools import normalize_tool_status

    if (approval is None or approval.status is not ApprovalStatus.APPROVED
            or approval.action != "use_tool" or approval.resource != "email_send"):
        return None
    context = approval.context or {}
    flow = context.get("trigger_flow")
    invocation_id = context.get("approval_invocation_id")
    if (not isinstance(invocation_id, str) or not invocation_id
            or not isinstance(flow, Mapping)
            or flow.get("scheduled_task_run") is not True
            or flow.get("conversation_id") != conversation_id
            or flow.get("planned_action_tool_names") != ["email_send"]
            or flow.get("requires_artifact_delivery") is not False
            or flow.get("scheduled_chat_delivery_mode") != "confirmation_only"
            or any(flow.get(key) for key in ("scheduled_artifact_deliverables", "scheduled_single_html_report",
                "artifact_extensions", "required_artifact_extensions", "requested_artifact_extensions",
                "required_embedded_media_extensions"))):
        return None
    results = tuple(tool_results)
    receipt = next((result for result in results
                    if result.tool_name == "email_send" and result.invocation_id == invocation_id
                    and normalize_tool_status(result.status) == "completed" and not result.error), None)
    if receipt is None:
        return None
    # Older approvals may have recorded the output contract only in the
    # retained tool scope. Reuse the same evidence resolver as the graph.
    from nullion.agent_orchestrator import (
        _required_attachment_extensions_from_turn_state,
        _required_embedded_media_extensions_from_turn_state,
    )
    delivery_state = {"tool_flow_context": dict(flow), "tool_results": results}
    if (_required_attachment_extensions_from_turn_state(delivery_state)
            or _required_embedded_media_extensions_from_turn_state(delivery_state)):
        return None
    return receipt


def claim_approval_resume(runtime, approval_id: str) -> bool:
    return _claim_approved_execution(runtime.store, getattr(runtime, "checkpoint_path", None), approval_id)


def claim_approved_tool_use(store, approval_id: str) -> bool:
    """Consume exact action authority separately from continuation ownership."""
    path = getattr(store, "_memory_checkpoint_path", None)
    claim_id = "tool-use:" + approval_id
    # Reopen the transaction after contention. A failed transaction never
    # reaches the action handler or marks the claim used in the local cache.
    try:
        return _claim_approved_execution(store, path, claim_id, timeout_seconds=_NATIVE_CLAIM_INITIAL_WAIT_SECONDS)
    except sqlite3.OperationalError as error:
        if not _sqlite_claim_busy(error):
            raise
    try:
        return _claim_approved_execution(store, path, claim_id)
    except sqlite3.OperationalError as error:
        if not _sqlite_claim_busy(error):
            raise
        raise NativeApprovalClaimBusy(
            "The approved action did not start because storage was busy. Request a fresh review to try again."
        ) from error


def _claim_database(checkpoint_path) -> Path | None:
    if not checkpoint_path:
        return None
    path = Path(checkpoint_path)
    if path.suffix.lower() in {".db", ".sqlite", ".sqlite3"}:
        return path
    # JSON checkpoints are replaced atomically. Keep claims in a separate
    # database so an older in-flight snapshot cannot erase ownership.
    return path.with_name(path.name + ".approval-claims.sqlite3")


def _claim_approved_execution(store, checkpoint_path, approval_id: str, *, timeout_seconds: float | None = None) -> bool:
    path = _claim_database(checkpoint_path)
    with _LOCK:
        claimed = getattr(store, "approval_resume_claims", None)
        if claimed is None:
            claimed = set()
            store.approval_resume_claims = claimed
        if approval_id in claimed:
            return False
        if path is None:
            claimed.add(approval_id)
            return True
    path.parent.mkdir(parents=True, exist_ok=True)
    # The unique key arbitrates both threads and adapter processes. Waiting
    # for SQLite must not hold the cache lock for unrelated approvals.
    timeout = _CLAIM_WAIT_SECONDS if timeout_seconds is None else timeout_seconds
    with sqlite_connection(str(path), timeout=timeout) as conn:
        conn.execute("""CREATE TABLE IF NOT EXISTS approval_resume_claims (
            approval_id TEXT PRIMARY KEY, claimed_at TEXT NOT NULL)""")
        inserted = conn.execute(
            "INSERT OR IGNORE INTO approval_resume_claims VALUES (?, ?)",
            (approval_id, datetime.now(UTC).isoformat()),
        ).rowcount == 1
    with _LOCK:
        claimed.add(approval_id)
    return inserted


def approval_resume_claimed(runtime, approval_id: str) -> bool:
    if approval_id in getattr(runtime.store, "approval_resume_claims", ()):
        return True
    path = _claim_database(getattr(runtime, "checkpoint_path", None))
    if path is None or not path.is_file():
        return False
    with sqlite_connection(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10) as conn:
        if not conn.execute("SELECT 1 FROM sqlite_master WHERE name='approval_resume_claims'").fetchone():
            return False
        return conn.execute("SELECT 1 FROM approval_resume_claims WHERE approval_id=?", (approval_id,)).fetchone() is not None
