"""Durable, at-most-once ownership of an approved continuation.

A repeated tap, another surface, or a restarted adapter must not replay a
mutation. A crash leaves the claim in place: a new request is needed rather
than silently executing an action whose outcome is unknown.
"""
from __future__ import annotations

import asyncio
from contextvars import ContextVar
from dataclasses import dataclass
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


def delegated_approval(approval):
    flow = (getattr(approval, "context", None) or {}).get("trigger_flow")
    return isinstance(flow, Mapping) and bool(flow.get("delegated_task_id"))


def delegated_decisions(runtime, surface):
    """Only the originating dispatcher can finish a delegated approval.

    An approval can be made from a different process. Read only the pending
    task IDs on this surface, then use the normal commit path to import a
    decision and its matching grants together. Never grant access here.
    """
    from nullion.approvals import ApprovalStatus
    from nullion.runtime_persistence import RUNTIME_SQLITE_SUFFIXES, checkpoint_ordinary_approval_decision

    store = getattr(runtime, "store", None)
    if not store:
        return []
    path = getattr(runtime, "checkpoint_path", None)
    resolved = []
    for held in store.list_suspended_turns():
        if (not held.task_id or not held.group_id or held.conversation_id.partition(":")[0] != surface
                or (held.resume_token or {}).get("approval_id") != held.approval_id):
            continue
        key = held.approval_id
        approval = store.get_approval_request(key)
        if not delegated_approval(approval):
            continue
        flow = approval.context["trigger_flow"]
        if (flow.get("delegated_task_id"), flow.get("delegated_group_id")) != (held.task_id, held.group_id):
            continue
        if approval.status == ApprovalStatus.PENDING and path and Path(path).suffix.lower() in RUNTIME_SQLITE_SUFFIXES:
            with sqlite_connection(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=0.1) as conn:
                found = conn.execute(
                    "SELECT 1 FROM approvals WHERE collection='approval_requests' AND item_key=? "
                    "AND json_extract(payload, '$.status') IN (?,?)",
                    (key, ApprovalStatus.APPROVED.value, ApprovalStatus.DENIED.value)).fetchone()
            if not found or approval_resume_claimed(runtime, key):
                continue
            approval, _ = checkpoint_ordinary_approval_decision(
                store, Path(path), approval, lambda existing: existing.get_approval_request(key))
        if (approval.status in {ApprovalStatus.APPROVED, ApprovalStatus.DENIED}
                and store.get_suspended_turn(key) == held and not approval_resume_claimed(runtime, key)):
            resolved.append((held, approval.status))
    return resolved


def cancel_delegated_approval(store, suspension):
    """Withdraw this task’s outstanding decisions, including unpromoted native siblings."""
    _cancel_one_delegated_approval(store, suspension)
    retire_delegated_siblings(store, suspension)


def retire_delegated_siblings(store, suspension):
    from nullion.agent_turn.approvals import delegated_pauses
    from nullion.code_mode_sessions import checkpoint_reference

    rows = getattr(suspension, "pending_tool_calls", None)
    if not rows or checkpoint_reference(rows):
        return
    for held in delegated_pauses(store, suspension, rows):
        if held.approval_id != suspension.approval_id and not held.resume_token:
            _cancel_one_delegated_approval(store, held)
            store.remove_suspended_turn(held.approval_id, expected=held)


def _cancel_one_delegated_approval(store, suspension):
    from dataclasses import replace
    from nullion.approvals import ApprovalStatus, deny, revoke_permission_grant, requires_exact_tool_review

    key = suspension.approval_id
    request = store.get_approval_request(key) if hasattr(store, "get_approval_request") else None
    if not delegated_approval(request):
        return
    flow = request.context["trigger_flow"]
    if (flow["delegated_task_id"], flow.get("delegated_group_id")) != (suspension.task_id, suspension.group_id):
        return
    reason = "The task was cancelled."
    if request.status == ApprovalStatus.PENDING:
        store.add_approval_request(deny(request, decided_by="runtime", reason=reason))
    elif request.status == ApprovalStatus.APPROVED:
        if requires_exact_tool_review(request):
            for grant in store.list_permission_grants():
                if grant.approval_id == key and grant.revoked_at is None:
                    store.add_permission_grant(revoke_permission_grant(grant, revoked_by="runtime", reason=reason))
        for permit in store.list_boundary_permits():
            if permit.approval_id == key and permit.uses_remaining == 1 and permit.revoked_at is None:
                store.add_boundary_permit(replace(permit, revoked_by="runtime", revoked_at=datetime.now(UTC),
                                                  revoked_reason=reason))


def awaiting_choice(result):
    return ((getattr(result, "response_presentation", None) or {}).get("needs_input") is True
            and not getattr(result, "suspended_for_approval", False))


def update_resumed_task_frame(store, suspension, *, needs_input, complete):
    """Only advance the approval's own frame. A question keeps its active pointer."""
    from dataclasses import replace
    from nullion.task_frames import TaskFrameStatus

    conversation_id = suspension.conversation_id
    if not conversation_id or not hasattr(store, "get_active_task_frame_id"):
        return
    frame_id = store.get_active_task_frame_id(conversation_id)
    frame = store.get_task_frame(frame_id) if frame_id else None
    if not frame or frame.status != TaskFrameStatus.WAITING_APPROVAL:
        return
    source = (getattr(suspension, "resume_token", None) or {}).get("conversation_turn_id")
    if not source or source not in (frame.source_turn_id, frame.last_activity_turn_id):
        return
    if needs_input:
        status = TaskFrameStatus.WAITING_INPUT
    elif complete:
        status = TaskFrameStatus.COMPLETED
    else:
        status = TaskFrameStatus.ACTIVE
    completion = None
    if status == TaskFrameStatus.COMPLETED:
        completion = frame.completion_turn_id or frame.last_activity_turn_id or frame.source_turn_id
    store.add_task_frame(replace(frame, status=status, updated_at=datetime.now(UTC), completion_turn_id=completion))
    if status == TaskFrameStatus.COMPLETED:
        store.set_active_task_frame_id(conversation_id, None)


class StaleScheduledApproval(RuntimeError):
    """The scheduled execution has been replaced, edited or removed."""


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
    from nullion.agent_turn.resources import _browser_resource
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
    from nullion.agent_turn.resources import _browser_resource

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


def scheduled_destination_matches(approval, channel, target):
    """Bind scheduled continuations to the saved destination, including the chat ID."""
    flow = (getattr(approval, "context", None) or {}).get("trigger_flow")
    if not isinstance(flow, Mapping) or flow.get("scheduled_task_run") is not True:
        return True
    expected = flow.get("scheduled_delivery_conversation_id") or flow.get("conversation_id")
    return bool(channel and target and expected == (target if channel == "web" else f"{channel}:{target}"))


def scheduled_email_flow(approval, conversation_id, *, mode=None):
    from nullion.approvals import ApprovalStatus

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
            or mode is not None and flow.get("scheduled_chat_delivery_mode") != mode):
        return None
    return flow


def _report_requires_files(flow):
    if slots := flow.get("scheduled_artifact_deliverables"):
        return any(row.get("required", True) for row in slots)
    return flow.get("requires_artifact_delivery") is True or any(flow.get(key) for key in (
        "scheduled_single_html_report", "artifact_extensions",
        "required_artifact_extensions", "requested_artifact_extensions", "required_embedded_media_extensions",
    ))


def _confirmed_approved_send(approval, results):
    """Pending and resumed rows share an invocation. Only a successful send is a receipt."""
    from nullion.execution_outcome import normalized_tool_result_status, tool_result_error, tool_result_name

    invocation_id = approval.context["approval_invocation_id"]
    return next((row for row in results
                 if tool_result_name(row) == approval.resource
                 and (row.get("invocation_id") if isinstance(row, Mapping) else row.invocation_id) == invocation_id
                 and normalized_tool_result_status(row) == "completed" and not tool_result_error(row)), None)


def scheduled_email_confirmation_receipt(approval, *, conversation_id: str, tool_results):
    """Return the exact successful native send for a confirmation-only scheduled run."""
    flow = scheduled_email_flow(approval, conversation_id, mode="confirmation_only")
    if not flow or flow.get("requires_artifact_delivery") is not False or _report_requires_files(flow):
        return None
    results = tuple(tool_results)
    receipt = _confirmed_approved_send(approval, results)
    if receipt is None:
        return None
    # Older approvals may have recorded the output contract only in the
    # retained tool scope. Reuse the same evidence resolver as the graph.
    from nullion.agent_turn.artifacts import (_required_attachment_extensions_from_turn_state, _required_embedded_media_extensions_from_turn_state)
    delivery_state = {"tool_flow_context": dict(flow), "tool_results": results}
    if (_required_attachment_extensions_from_turn_state(delivery_state)
            or _required_embedded_media_extensions_from_turn_state(delivery_state)):
        return None
    return receipt


def confirm_scheduled_send(runtime, approval, *, conversation_id, tool_results, prior=()):
    """Project a newly acknowledged send once. A retained send is not a new receipt."""
    current = tuple(tool_results)
    receipt = scheduled_email_confirmation_receipt(
        approval, conversation_id=conversation_id, tool_results=(*current, *prior))
    if receipt is None or not any(row is receipt for row in current):
        return None
    return receipt


def settle_scheduled_action(store, approval, result, *, report_fulfilled=None):
    """A send-only job settles at its receipt. A mixed job also needs its published report."""
    from nullion.execution_outcome import normalized_tool_result_status, tool_result_name, tool_result_error

    context = approval.context or {}
    trigger = context.get("trigger_flow")
    if not isinstance(trigger, Mapping) or not trigger.get("scheduled_job_binding"):
        return
    mode = trigger.get("scheduled_chat_delivery_mode")
    flow = scheduled_email_flow(approval, trigger.get("conversation_id"))
    invocation_id = result.get("invocation_id") if isinstance(result, Mapping) else result.invocation_id
    if (not flow or not flow.get("cron_id") or tool_result_name(result) != approval.resource
            or invocation_id != context["approval_invocation_id"]):
        return
    status = normalized_tool_result_status(result)
    sent = status == "completed" and not tool_result_error(result)
    if not sent and status not in ("failed", "denied", "completed"):
        return
    # Only a known mixed delivery can still be awaiting publication.
    # A consumed action cannot be sent again to recover a missing plan.
    if sent:
        if mode not in ("confirmation_only", "report"):
            report_fulfilled = False
        elif report_fulfilled is None and (mode == "report" or _report_requires_files(flow)):
            return
    path = getattr(store, "_memory_checkpoint_path", None)
    if path:
        from nullion.cron_scheduler_state import checkpoint_approved_run

        checkpoint_approved_run(path, flow["cron_id"], flow["scheduled_job_binding"],
                                run_id=flow.get("scheduled_check_id"),
                                succeeded=sent and report_fulfilled is not False,
                                report_missing=sent and report_fulfilled is False)


_report_publication = ContextVar("scheduled_report_publication", default=None)


class ScheduledReportPublication:
    """One transport turn. A send receipt cannot acknowledge a separate report."""

    def __init__(self, channel, target_id):
        self.channel = channel
        self.target_id = str(target_id) if target_id is not None else None
        self.pending = []
        self.files = None
        self.complete = True

    def run(self, handler, /, *args, **kwargs):
        token = _report_publication.set(self)
        try:
            return handler(*args, **kwargs)
        finally:
            _report_publication.reset(token)

    @property
    def upload_options(self):
        if self.files is None:
            return {}
        return {"exact_artifact_paths": tuple(self.files), "verified_artifact_digests": self.files}

    def delivery_contract(self, current):
        """The scheduled report owns its files, independently of the approval message."""
        if self.files is None:
            return current
        from nullion.messaging_adapters import DeliveryContract

        return (DeliveryContract.attachment_required(source="scheduled_report")
                if self.files else DeliveryContract.message_only())

    def _acknowledged(self, receipt, accepted):
        if receipt is None:
            return accepted is True and not self.files
        if (accepted is False or receipt.status != "succeeded" or (not self.files and not receipt.text_delivered)
                or receipt.channel != self.channel or str(receipt.target_id) != self.target_id):
            return False
        if not self.files:
            return True
        # Upload proofs are made from the immutable snapshots the adapter sent.
        proof = (receipt.delivery_progress or {}).get("attachment_sha256") or ()
        return (receipt.attachment_count == len(self.files)
                and tuple(receipt.attachment_names) == tuple(Path(path).name for path in self.files)
                and tuple(proof) == tuple(self.files.values()))

    async def finish(self, receipt=None, *, accepted=None):
        while self.pending:
            confirmed = self.complete and self._acknowledged(receipt, accepted)
            await asyncio.to_thread(self.pending.pop(), report_fulfilled=confirmed)


def active_report_destination_matches(approval):
    publication = _report_publication.get()
    return publication is None or scheduled_destination_matches(approval, publication.channel, publication.target_id)


@dataclass(frozen=True, slots=True)
class ScheduledApprovalReport:
    """The approved email and the requested chat report are distinct outputs."""

    sent: object
    flow: Mapping
    results: tuple
    selected: tuple[str, ...] | None

    @property
    def slots(self):
        from nullion.scheduled_artifact_contract import scoped_deliverables
        return scoped_deliverables({"tool_flow_context": self.flow, "tool_results": self.results})

    @property
    def required_extensions(self):
        from nullion.agent_turn.artifacts import _required_attachment_extensions_from_turn_state

        return _required_attachment_extensions_from_turn_state(
            {"tool_flow_context": dict(self.flow), "tool_results": self.results})

    @property
    def requires_files(self):
        if self.slots:
            return bool(self.selected) or any(slot["required"] for slot in self.slots)
        return bool(self.selected) or _report_requires_files(self.flow) or bool(self.required_extensions)

    def paths(self, artifacts):
        from nullion.artifact_lifecycle import filter_delivery_paths, manifest_delivery_paths

        if self.selected is not None:
            return manifest_delivery_paths(self.selected, self.results)
        return tuple(filter_delivery_paths(artifacts or (), self.results)) if self.requires_files else ()

    def files_complete(self, paths):
        from nullion.artifact_lifecycle import identity

        if not self.requires_files:
            return True
        expected = {identity(p) for p in (paths if self.selected is None else self.selected)}
        if not paths or {identity(p) for p in paths} != expected:
            return False
        if self.slots:
            from nullion.scheduled_artifact_contract import missing_deliverables
            return not missing_deliverables(self.slots, paths, self.results, registry=None)
        return set(self.required_extensions).issubset({Path(p).suffix.lower() for p in paths})

    def present(self, result, paths, *, user_message=None, candidate_paths=()):
        from nullion.response_fulfillment_contract import artifact_paths_from_tool_results, strip_unselected_artifact_references
        from nullion.response_sanitizer import sanitize_user_visible_reply
        from nullion.chat_operator import _completed_email_send_summaries, _strip_media_directives_from_context
        from nullion.chat_text import render_report_reply

        receipt, = _completed_email_send_summaries((self.sent,))
        complete = (getattr(result, "response_fulfilled", None) is True
                    and not getattr(result, "model_timed_out", False))
        text = result.final_text if complete else getattr(result, "completion_failure_reply", None)
        findings = _strip_media_directives_from_context(render_report_reply(text or "") or "").strip()
        if findings and user_message is not None:
            findings = sanitize_user_visible_reply(user_message=user_message, reply=findings,
                                                   tool_results=self.results, source="agent")
        findings = strip_unselected_artifact_references(findings, selected_paths=paths,
            candidate_paths=(*candidate_paths, *artifact_paths_from_tool_results(self.results), *(self.selected or ())))
        # Compute completion after filtering and before adding the email receipt.
        if not findings or not findings.strip() or findings.strip() == receipt:
            findings, complete = "The separate chat report was unavailable.", False
        parts = [findings]
        if not self.files_complete(paths):
            parts.append("Some requested report files were unavailable.")
            complete = False
        if receipt not in findings:
            parts.append(receipt)
        return "\n\n".join(parts), complete


def scheduled_report_flow(approval, conversation_id):
    flow = scheduled_email_flow(approval, conversation_id)
    if flow and (flow.get("scheduled_chat_delivery_mode") == "report" or _report_requires_files(flow)):
        return flow
    return None


def scheduled_approval_report(approval, *, conversation_id, tool_results):
    from nullion.artifact_lifecycle import delivery_manifest

    flow = scheduled_report_flow(approval, conversation_id)
    if not flow:
        return None
    from nullion.execution_outcome import stored_tool_results

    results = tuple(stored_tool_results(tuple(tool_results)))
    sent = _confirmed_approved_send(approval, results)
    if sent is None:
        return None
    from copy import deepcopy
    return ScheduledApprovalReport(sent, deepcopy(flow), results, delivery_manifest(results))


def settle_scheduled_report(store, approval, *, conversation_id, tool_results, fulfilled,
                            artifact_paths=(), web_published=False):
    """Tie the approved send to its report on the intended surface, exactly once."""
    report = scheduled_approval_report(approval, conversation_id=conversation_id, tool_results=tool_results)
    return settle_prepared_report(store, approval, report, conversation_id=conversation_id,
        fulfilled=fulfilled, artifact_paths=artifact_paths, web_published=web_published)


def settle_prepared_report(store, approval, report: ScheduledApprovalReport | None, *,
                           conversation_id, fulfilled, artifact_paths=(), web_published=False):
    """Reuse the approved send selected for presentation. Check the actual published bytes here."""
    if (report is None or scheduled_report_flow(approval, conversation_id) != report.flow
            or approval.context["approval_invocation_id"] != report.sent.invocation_id):
        return False
    sent = report.sent
    publication = _report_publication.get()
    if report.requires_files:
        from nullion.artifact_lifecycle import publication_file_digests

        files = publication_file_digests(artifact_paths or (), report.results)
        if publication is not None:
            # An empty selection explicitly prohibits rediscovery from message text.
            publication.files = files
        fulfilled = fulfilled and len(files) == len(artifact_paths) and report.files_complete(files)
    if publication is not None and active_report_destination_matches(approval):
        publication.complete = bool(fulfilled)
        from functools import partial

        publication.pending.append(partial(settle_scheduled_action, store, approval, sent))
    else:
        if publication is not None:
            publication.files = {}
        # A Web-native response publishes its artifact descriptors directly.
        confirmed = bool(fulfilled and publication is None and web_published
                         and scheduled_destination_matches(approval, "web", conversation_id))
        settle_scheduled_action(store, approval, sent, report_fulfilled=confirmed)
    return True


def direct_approved_reply(store, approval, result, text):
    """A direct recovery can acknowledge the email but has no separate report."""
    flow = ((approval.context or {}).get("trigger_flow") or {}) if approval else {}
    if isinstance(flow, Mapping) and settle_scheduled_report(
        store, approval, conversation_id=flow.get("conversation_id"), tool_results=(result,), fulfilled=False,
    ):
        return text + "\n\nThe separate chat report was unavailable."
    return text


def claim_approval_resume(runtime, approval_id: str) -> bool:
    return _claim_approved_execution(runtime.store, getattr(runtime, "checkpoint_path", None), approval_id)


def claim_approved_tool_use(store, approval_id: str) -> bool:
    """Consume exact action authority separately from continuation ownership."""
    path = getattr(store, "_memory_checkpoint_path", None)
    claim_id = "tool-use:" + approval_id
    approval = store.get_approval_request(approval_id)
    flow = (getattr(approval, "context", None) or {}).get("trigger_flow")
    checkpoint = None
    if isinstance(flow, Mapping) and flow.get("scheduled_job_binding") and flow.get("scheduled_task_run") is True:
        if not path or not flow.get("cron_id"):
            raise StaleScheduledApproval("The saved task is unavailable. The action was not run.")
        checkpoint = (flow["cron_id"], flow["scheduled_job_binding"], flow.get("scheduled_check_id"))
    # Reopen the transaction after contention. A failed transaction never
    # reaches the action handler or marks the claim used in the local cache.
    try:
        return _claim_approved_execution(store, path, claim_id, checkpoint=checkpoint, timeout_seconds=_NATIVE_CLAIM_INITIAL_WAIT_SECONDS)
    except sqlite3.OperationalError as error:
        if not _sqlite_claim_busy(error):
            raise
    try:
        return _claim_approved_execution(store, path, claim_id, checkpoint=checkpoint)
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


def _claim_approved_execution(store, checkpoint_path, approval_id: str, *, checkpoint=None, timeout_seconds: float | None = None) -> bool:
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
        if checkpoint:
            from nullion.cron_scheduler_state import pending_approved_run

            # Check the approved revision and consume authority in one write transaction.
            conn.execute("BEGIN IMMEDIATE")
            if pending_approved_run(conn, *checkpoint) is None:
                raise StaleScheduledApproval("This scheduled task changed or ended. The action was not run.")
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
