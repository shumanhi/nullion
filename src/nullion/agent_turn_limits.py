"""Typed helpers for agent turn budget continuation approvals."""

from __future__ import annotations

import json
import logging
import os
from typing import Any


AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND = "agent_turn_limit_extension"
AGENT_TURN_LIMIT_EXTENSION_ACTION = "extend_agent_turn_limit"
AGENT_TURN_LIMIT_EXTENSION_TOOL_NAME = "doctor_extend_agent_turn_limit"
# Continue on a person's own request allows one more portion of the same size.
# Scheduled runs keep their own choices. Both are one list of accepted values.
CONTINUE_MULTIPLIER = 1
SCHEDULED_LIMIT_MULTIPLIERS = (2, 5, 10)
AGENT_TURN_LIMIT_EXTENSION_MULTIPLIERS = (CONTINUE_MULTIPLIER, *SCHEDULED_LIMIT_MULTIPLIERS)
CONTINUE_CHOICES = ("Continue", "Stop")
DEFAULT_AGENT_TURN_MAX_ITERATIONS = 48


def default_agent_turn_max_iterations() -> int:
    raw_value = os.environ.get("NULLION_AGENT_TURN_MAX_ITERATIONS", str(DEFAULT_AGENT_TURN_MAX_ITERATIONS)).strip()
    try:
        limit = int(raw_value)
    except ValueError:
        return DEFAULT_AGENT_TURN_MAX_ITERATIONS
    return min(96, max(1, limit))


def limit_extension_mode_for_multiplier(multiplier: int) -> str:
    value = int(multiplier)
    if value not in AGENT_TURN_LIMIT_EXTENSION_MULTIPLIERS:
        raise ValueError(f"unsupported limit extension multiplier: {multiplier}")
    return f"limit_{value}x"


def multiplier_for_limit_extension_mode(mode: object) -> int | None:
    normalized = str(mode or "").strip().lower()
    for multiplier in AGENT_TURN_LIMIT_EXTENSION_MULTIPLIERS:
        if normalized == limit_extension_mode_for_multiplier(multiplier):
            return multiplier
    return None


def multiplier_for_limit_extension_action(action: object) -> int | None:
    normalized = str(action or "").strip().lower()
    for multiplier in AGENT_TURN_LIMIT_EXTENSION_MULTIPLIERS:
        if normalized == f"extend_limit_{multiplier}x":
            return multiplier
    return None


def is_scheduled_limit_request(approval: Any) -> bool:
    return (getattr(approval, "context", None) or {}).get("execution_scope") == "scheduled_run"


def is_older_scheduled_card(approval: Any) -> bool:
    """A job card saved before Continue meant one more portion. It keeps its 2x, 5x and 10x choices."""
    return is_scheduled_limit_request(approval) and not approval.context.get("one_portion")


def is_research_pause(approval: Any) -> bool:
    return isinstance((getattr(approval, "context", None) or {}).get("research_budget"), dict)


def limit_extension_mode_for_request(approval: Any, mode: object) -> object:
    """A chat card from before this rule may still offer more. It gets one portion too. An older job card keeps its choices."""
    if is_older_scheduled_card(approval) or multiplier_for_limit_extension_mode(mode) is None:
        return mode
    return limit_extension_mode_for_multiplier(CONTINUE_MULTIPLIER)


def is_agent_turn_limit_extension_request(approval: Any) -> bool:
    if approval is None:
        return False
    if str(getattr(approval, "request_kind", "") or "") == AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND:
        return True
    context = getattr(approval, "context", None)
    return isinstance(context, dict) and context.get("tool_name") == AGENT_TURN_LIMIT_EXTENSION_TOOL_NAME


def build_agent_turn_limit_extension_context(
    *,
    current_max_iterations: int | None,
    tool_result_count: int,
    conversation_id: str | None,
    requested_extensions: tuple[str, ...] = (),
) -> dict[str, object]:
    base_limit = current_max_iterations or default_agent_turn_max_iterations()
    return {
        "tool_name": AGENT_TURN_LIMIT_EXTENSION_TOOL_NAME,
        "presented_by": "doctor",
        "current_max_iterations": max(1, int(base_limit)),
        "tool_result_count": max(0, int(tool_result_count)),
        "requested_extensions": [str(ext) for ext in requested_extensions if str(ext)],
        "conversation_id": conversation_id or "",
    }


def build_agent_turn_limit_resume_token(*, current_max_iterations: int | None) -> dict[str, object]:
    base_limit = current_max_iterations or default_agent_turn_max_iterations()
    return {
        "reason": AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND,
        "current_max_iterations": max(1, int(base_limit)),
    }


def set_agent_turn_limit_resume_multiplier(suspended_turn: Any, multiplier: int) -> int:
    value = int(multiplier)
    if value not in AGENT_TURN_LIMIT_EXTENSION_MULTIPLIERS:
        raise ValueError(f"unsupported limit extension multiplier: {multiplier}")
    token = getattr(suspended_turn, "resume_token", None)
    if not isinstance(token, dict):
        token = build_agent_turn_limit_resume_token(current_max_iterations=None)
    base_limit = token.get("current_max_iterations")
    try:
        current_max_iterations = int(base_limit)
    except (TypeError, ValueError):
        current_max_iterations = default_agent_turn_max_iterations()
    max_iterations = max(1, current_max_iterations) * (1 if has_research_budget_checkpoint(suspended_turn) else value)
    token.update(
        {
            "reason": AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND,
            "approved_multiplier": value,
            "max_iterations": max_iterations,
        }
    )
    suspended_turn.resume_token = token
    return max_iterations


def max_iterations_from_resume_token(resume_token: object) -> int | None:
    if not isinstance(resume_token, dict):
        return None
    if resume_token.get("reason") != AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND:
        return None
    raw_value = resume_token.get("max_iterations")
    try:
        value = int(raw_value)
    except (TypeError, ValueError):
        return None
    return max(1, value)


def chosen_multiplier_from_resume_token(resume_token: object) -> int | None:
    if not isinstance(resume_token, dict):
        return None
    raw_value = resume_token.get("approved_multiplier")
    try:
        value = int(raw_value)
    except (TypeError, ValueError):
        return None
    return value if value in AGENT_TURN_LIMIT_EXTENSION_MULTIPLIERS else None


def tool_limit_evidence_context(result):
    """Carry the orchestrator's verified evidence into an owned budget card."""
    evidence = (getattr(result, 'response_presentation', None) or {}).get('tool_limit_evidence')
    return {'tool_limit_evidence': evidence} if isinstance(evidence, str) and evidence.strip() else {}


def store_budget_approval(runtime, *, conversation_id, message, messages_snapshot,
        current_max_iterations, tool_result_count, chat_id=None, request_id=None,
        message_id=None, requested_extensions=(), context=None, resume_state=None, doctor_reason=None, approval_id=None):
    """One persistence/approval mechanism for chat and scheduled continuations.

    Execution-specific state is opaque here. It grants budget only, never tool
    or boundary permissions. Publish choices only after the checkpoint commits.
    """
    from dataclasses import replace
    from datetime import UTC, datetime
    from nullion.approvals import create_approval_request, ApprovalStatus
    from nullion.suspended_turns import SuspendedTurn
    approval = create_approval_request(requested_by=conversation_id,
        action=AGENT_TURN_LIMIT_EXTENSION_ACTION, resource=(context or {}).get('cron_id', conversation_id),
        request_kind=AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND,
        context={**build_agent_turn_limit_extension_context(current_max_iterations=current_max_iterations,
            tool_result_count=tool_result_count, conversation_id=conversation_id,
            requested_extensions=requested_extensions), **(context or {})})
    if approval_id is not None:
        approval = replace(approval, approval_id=approval_id)
    token = {**build_agent_turn_limit_resume_token(current_max_iterations=current_max_iterations), **(resume_state or {})}
    suspended = SuspendedTurn(approval_id=approval.approval_id, conversation_id=conversation_id,
        chat_id=chat_id, message=message, request_id=request_id, message_id=message_id,
        created_at=datetime.now(UTC), messages_snapshot=messages_snapshot or [
            {'role': 'user', 'content': [{'type': 'text', 'text': str(message).removeprefix('/chat ')}]}],
        pending_tool_calls=[], resume_token=token)
    runtime.store.add_approval_request(approval)
    runtime.store.add_suspended_turn(suspended)
    try:
        if doctor_reason:
            doctor_records = _report_research_pause(runtime, approval.approval_id, doctor_reason)
        from nullion.runtime import PersistentRuntime
        if doctor_reason and isinstance(runtime, PersistentRuntime):
            from nullion.runtime_persistence import checkpoint_research_budget_pause
            checkpoint_research_budget_pause(runtime.store, runtime.checkpoint_path, approval.approval_id, doctor_records)
        else:
            runtime.checkpoint()
    except Exception as error:
        if doctor_reason:
            try:
                finish_research_budget_notice(runtime.store, approval, stopped=True)
            except Exception:
                logging.getLogger(__name__).warning("Unable to retire failed research pause resources", exc_info=True)
            failure = {'error_type': type(error).__name__}
            if sqlite_code := getattr(error, 'sqlite_errorname', None):
                failure['sqlite_errorname'] = sqlite_code
            approval = replace(approval, context={**approval.context, 'budget_checkpoint_failure': failure})
        runtime.store.remove_suspended_turn(approval.approval_id)
        runtime.store.add_approval_request(replace(approval, status=ApprovalStatus.DENIED,
            decision_reason='budget_checkpoint_unavailable'))
        raise
    return approval.approval_id

def _tool_rows(result):
    from nullion.agent_turn.state import _serialize_pending_tool_calls
    return _serialize_pending_tool_calls(result.tool_results, result.invocation_metadata,
        workflow_checkpoint=result.workflow_checkpoint, work_usage=result.work_usage)


def serialize_budget_result(result, artifacts=()):
    from dataclasses import asdict
    from nullion.tools import ToolResult
    fields = ('turn_id', 'final_text', 'artifacts', 'completed_invocation_signatures',
        'workflow_checkpoint', 'work_usage', 'invocation_metadata')
    value = {key: getattr(result, key) for key in fields}
    value['artifacts'] = list(dict.fromkeys([*value['artifacts'], *artifacts]))
    value['tool_results'] = _tool_rows(result)
    if getattr(result, 'research_budget_pause', None) or getattr(result, 'budget_continuation_scope', None):
        value['code_mode_session_id'] = result.code_mode_session_id
        value['required_artifact_extensions'] = list(result.required_artifact_extensions)
    for key in ('completed_read_results', 'completed_action_results'):
        value[key] = {name: asdict(row) for name, row in getattr(result, key).items()
                      if isinstance(row, ToolResult)}
    from nullion.agent_turn.state import _CompletionReviewHandoff
    from nullion.completion_pipeline import RecoveryCheckpoint
    handoff = getattr(result, 'completion_review_handoff', None)
    if isinstance(handoff, _CompletionReviewHandoff) and isinstance(handoff.recovery_checkpoint, RecoveryCheckpoint):
        value['recovery_checkpoint'] = asdict(handoff.recovery_checkpoint)
    from nullion.execution_outcome import PreparedAnswer, owned_prepared_answer
    answer = getattr(result, 'prepared_answer', None)
    request = answer.outcome.requested_outcome if isinstance(answer, PreparedAnswer) else ''
    if owned_prepared_answer(result, request) is not None:
        value['prepared_answer'] = {'request': request, 'text': answer.outcome.user_visible_message,
            'binding': answer.binding, 'complete': answer.outcome.status.value == 'succeeded',
            'remaining_work': list(answer.outcome.missing_requirements), 'finalized': answer.finalized}
    # Reject non-persistable receipts rather than publishing an unusable button.
    return json.loads(json.dumps(value, ensure_ascii=False))


def restore_budget_result(value, snapshot):
    from nullion.agent_orchestrator import TurnResult
    from nullion.tools import ToolResult
    def tool(row):
        return ToolResult(row['invocation_id'], row['tool_name'], row['status'], row['output'],
            row.get('error'), recovered_by=tuple(row.get('recovered_by') or ()),
            response_requirements=row.get('response_requirements'))
    result = TurnResult(value['turn_id'], value.get('final_text'), response_fulfilled=False,
        messages_snapshot=list(snapshot), artifacts=list(value['artifacts']),
        tool_results=[tool(row) for row in value['tool_results']],
        completed_invocation_signatures=list(value['completed_invocation_signatures']),
        workflow_checkpoint=dict(value['workflow_checkpoint']), work_usage=dict(value['work_usage']),
        invocation_metadata=dict(value['invocation_metadata']),
        code_mode_session_id=value.get('code_mode_session_id'),
        required_artifact_extensions=list(value.get('required_artifact_extensions', ())))
    for key in ('completed_read_results', 'completed_action_results'):
        setattr(result, key, {name: tool(row) for name, row in value[key].items()})
    recovery = value.get('recovery_checkpoint')
    if isinstance(recovery, dict):
        from nullion.agent_turn.state import _CompletionReviewHandoff
        from nullion.completion_pipeline import RecoveryCheckpoint
        try:
            checkpoint = RecoveryCheckpoint(tuple(recovery['identity']), recovery['attempts'],
                tuple(recovery['progress']), tuple(recovery['tool_names']), recovery.get('compositions', 0))
            result.completion_review_handoff = _CompletionReviewHandoff({}, recovery_checkpoint=checkpoint)
        except (KeyError, TypeError, ValueError):
            pass
    saved_answer = value.get('prepared_answer')
    if isinstance(saved_answer, dict):
        from nullion.execution_outcome import prepare_answer
        try:
            answer = prepare_answer(saved_answer['request'], saved_answer['text'], result.tool_results,
                result.artifacts, complete=saved_answer['complete'] is True,
                remaining_work=tuple(saved_answer['remaining_work']), finalized=saved_answer.get('finalized') is True)
            if answer.binding == saved_answer['binding'] and saved_answer['text'] == result.final_text:
                result.prepared_answer = answer
        except (KeyError, TypeError, ValueError):
            pass
    return result


RESEARCH_BUDGET_CHECKPOINT = "research_execution"
HARD_LIMIT_CHECKPOINT = "hard_limit_execution"


def _hard_limit_checkpoint(turn):
    token = getattr(turn, "resume_token", None)
    return token.get(HARD_LIMIT_CHECKPOINT) if isinstance(token, dict) else None


def has_hard_limit_checkpoint(turn):
    return isinstance(_hard_limit_checkpoint(turn), dict)


def is_bound_hard_limit(approval, turn):
    return bool((getattr(approval, "context", None) or {}).get("hard_limit_checkpoint_binding")
                or has_hard_limit_checkpoint(turn))


def store_hard_limit_approval(runtime, *, result, principal_id=None, **kwargs):
    """Bind the approval to the exhausted turn, its native receipts and its tool scope."""
    from nullion.workflow_recovery import fingerprint

    context = tool_limit_evidence_context(result)
    resume_state = dict(kwargs.pop("resume_state", {}) or {})
    scope = getattr(result, "budget_continuation_scope", None)
    if scope:
        checkpoint = {"version": 1, "conversation_id": kwargs["conversation_id"],
            "principal_id": principal_id or kwargs["conversation_id"],
            "request_id": kwargs.get("request_id"), "message_id": kwargs.get("message_id"),
            "result": serialize_budget_result(result), "scope": scope,
            "snapshot_binding": fingerprint(kwargs["messages_snapshot"]),
            "request_binding": fingerprint(kwargs["message"]),
            "execution_request": result.budget_continuation_request,
            "conversation_turn_id": resume_state.get("conversation_turn_id"),
            "base_iterations": kwargs.get("current_max_iterations") or default_agent_turn_max_iterations(),
        }
        checkpoint = json.loads(json.dumps(checkpoint, ensure_ascii=False))
        context["hard_limit_checkpoint_binding"] = fingerprint(checkpoint)
        resume_state[HARD_LIMIT_CHECKPOINT] = checkpoint
    return store_budget_approval(runtime, **kwargs, context=context, resume_state=resume_state)


def hard_limit_checkpoint_matches(approval, turn):
    from nullion.workflow_recovery import fingerprint

    checkpoint = _hard_limit_checkpoint(turn)
    if not isinstance(checkpoint, dict) or approval is None:
        return False
    context = approval.context or {}
    return (approval.request_kind == AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND
            and approval.action == AGENT_TURN_LIMIT_EXTENSION_ACTION
            and approval.approval_id == turn.approval_id
            and approval.requested_by == turn.conversation_id == approval.resource == checkpoint.get("conversation_id")
            and isinstance(checkpoint.get("principal_id"), str) and bool(checkpoint["principal_id"])
            and isinstance(checkpoint.get("execution_request"), str) and bool(checkpoint["execution_request"].strip())
            and checkpoint.get("request_id") == turn.request_id and checkpoint.get("message_id") == turn.message_id
            and checkpoint.get("version") == 1 and context.get("hard_limit_checkpoint_binding") == fingerprint(checkpoint)
            and checkpoint.get("snapshot_binding") == fingerprint(turn.messages_snapshot)
            and checkpoint.get("request_binding") == fingerprint(turn.message)
            and turn.resume_token.get("current_max_iterations") == checkpoint.get("base_iterations")
            and (checkpoint.get("conversation_turn_id") is None
                 or turn.resume_token.get("conversation_turn_id") == checkpoint["conversation_turn_id"]))


def resumed_personal_tools(registry, runtime, turn):
    """Give a paused request back its history, memory and own-page tools, with the limits its saved copy shows."""
    from nullion.conversation_history_tools import with_conversation_history_tool

    return with_conversation_history_tool(registry, runtime=runtime, conversation_id=turn.conversation_id,
                                          user_message=str(turn.message or "").removeprefix("/chat "), resumed_turn=turn)


def _with_personal_tools(registry, runtime, turn, scope):
    """Only a request that had them gets them back."""
    return resumed_personal_tools(registry, runtime, turn) if scope.get("personal_data") is True else registry


def restore_hard_limit_approval(runtime, turn, registry):
    from nullion.approvals import ApprovalStatus
    from nullion.research_budget import restore_research_scope

    approval = runtime.store.get_approval_request(turn.approval_id)
    if not hard_limit_checkpoint_matches(approval, turn) or approval.status is not ApprovalStatus.APPROVED:
        raise ValueError("Hard limit checkpoint unavailable")
    checkpoint = _hard_limit_checkpoint(turn)
    context = approval.context or {}
    multiplier = chosen_multiplier_from_resume_token(turn.resume_token)
    approved_iterations = checkpoint["base_iterations"] * multiplier if multiplier is not None else None
    if (multiplier is None or context.get("approved_multiplier") != multiplier
            or context.get("decision_mode") != limit_extension_mode_for_multiplier(multiplier)
            or context.get("approved_max_iterations") != approved_iterations
            or max_iterations_from_resume_token(turn.resume_token) != approved_iterations):
        raise ValueError("Hard limit checkpoint binding failed")
    result = restore_budget_result(checkpoint["result"], turn.messages_snapshot)
    registry = _with_personal_tools(registry, runtime, turn, checkpoint["scope"])
    return (result, restore_research_scope(registry, checkpoint["scope"]), checkpoint["principal_id"],
            checkpoint["execution_request"])


def release_denied_hard_limit_session(store, approval, turn):
    import sqlite3
    from nullion.approvals import ApprovalStatus
    from nullion.code_mode_sessions import CodeModeSessionMissing, SessionJournal

    if (approval.status is not ApprovalStatus.DENIED or not hard_limit_checkpoint_matches(approval, turn)):
        return
    checkpoint = _hard_limit_checkpoint(turn)
    if session_id := checkpoint["result"].get("code_mode_session_id"):
        try:
            SessionJournal({"runtime_store": store, "conversation_id": turn.conversation_id,
                "principal_id": checkpoint["principal_id"], "user_message": checkpoint["execution_request"]}).close(session_id)
        except (CodeModeSessionMissing, ValueError):
            pass
        except (sqlite3.Error, RuntimeError):
            logging.getLogger(__name__).warning("Could not retire stopped tool-limit session", exc_info=True)


def _research_checkpoint(turn):
    token = getattr(turn, "resume_token", None)
    return token.get(RESEARCH_BUDGET_CHECKPOINT) if isinstance(token, dict) else None


def has_research_budget_checkpoint(turn):
    return isinstance(_research_checkpoint(turn), dict)


def research_budget_source_turn_id(approval, turn):
    """Read the source identity sealed with the research checkpoint."""
    from nullion.workflow_recovery import fingerprint

    checkpoint = _research_checkpoint(turn)
    if (isinstance(checkpoint, dict) and checkpoint.get("conversation_id") == turn.conversation_id
            and (approval.context or {}).get("research_checkpoint_binding") == fingerprint(checkpoint)):
        return checkpoint.get("conversation_turn_id")
    return None


def _report_research_pause(runtime, approval_id, reason):
    from nullion.health import HealthIssueType
    from nullion.runtime import report_health_issue

    records = {}
    report_health_issue(runtime.store, HealthIssueType.STALLED, 'research_budget',
        'A request reached its limit with required work pending. The saved request is waiting for Continue or Stop.',
        {'recommendation_code': 'research_budget_paused', 'approval_id': approval_id, 'budget_reason': reason},
        recorded=records)
    return records


def store_research_budget_approval(runtime, *, result, conversation_id, principal_id, message,
        current_max_iterations, chat_id=None, request_id=None, message_id=None, conversation_turn_id=None):
    from nullion.workflow_recovery import fingerprint

    pause = getattr(result, "research_budget_pause", None)
    if not pause or not result.messages_snapshot:
        return None
    try:
        checkpoint = {"version": 1, "conversation_id": conversation_id, "principal_id": principal_id,
            "pause": pause, "result": serialize_budget_result(result),
            "snapshot_binding": fingerprint(result.messages_snapshot), "request_binding": fingerprint(message)}
        if conversation_turn_id:
            checkpoint["conversation_turn_id"] = conversation_turn_id
        context = {
            "research_budget": {"reason": pause["reason"], "limits": pause["limits"],
                "remaining": pause["remaining"], "findings": pause.get("findings", []),
                **{key: pause[key] for key in ("answer", "warnings") if pause.get(key)}},
            "research_checkpoint_binding": fingerprint(checkpoint),
        }
        resume_state = {RESEARCH_BUDGET_CHECKPOINT: checkpoint}
        if conversation_turn_id:
            resume_state["conversation_turn_id"] = conversation_turn_id
        approval_id = store_budget_approval(runtime, conversation_id=conversation_id, message=message,
            chat_id=chat_id, request_id=request_id, message_id=message_id, messages_snapshot=result.messages_snapshot,
            current_max_iterations=current_max_iterations, tool_result_count=len(result.tool_results),
            requested_extensions=tuple(result.required_artifact_extensions), context=context, resume_state=resume_state,
            doctor_reason=pause["reason"])
    except Exception:
        logging.getLogger(__name__).warning("Unable to save research continuation", exc_info=True)
        return None
    return approval_id


def restore_research_budget_approval(runtime, turn, registry):
    """Load the same receipts and scope, with only the approved budget increased."""
    from nullion.research_budget import approved_research_usage, restore_research_scope
    from nullion.workflow_recovery import fingerprint

    checkpoint = _research_checkpoint(turn)
    approval = runtime.store.get_approval_request(turn.approval_id)
    if not isinstance(checkpoint, dict) or approval is None:
        raise ValueError("Research checkpoint unavailable")
    context = approval.context or {}
    multiplier = chosen_multiplier_from_resume_token(turn.resume_token)
    bindings = {
        "approval": approval.status.value == "approved" and is_agent_turn_limit_extension_request(approval),
        "conversation": approval.requested_by == turn.conversation_id == checkpoint.get("conversation_id"),
        "principal": isinstance(checkpoint.get("principal_id"), str) and bool(checkpoint["principal_id"]),
        "allowance": multiplier is not None and context.get("approved_multiplier") == multiplier,
        "checkpoint": checkpoint.get("version") == 1 and context.get("research_checkpoint_binding") == fingerprint(checkpoint),
        "snapshot": checkpoint.get("snapshot_binding") == fingerprint(turn.messages_snapshot),
        "request": checkpoint.get("request_binding") == fingerprint(turn.message),
    }
    if invalid := [name for name, valid in bindings.items() if not valid]:
        raise ValueError("Research checkpoint binding failed: " + ", ".join(invalid))

    pause = checkpoint["pause"]
    result = restore_budget_result(checkpoint["result"], turn.messages_snapshot)
    result.work_usage = approved_research_usage(result.work_usage, pause, multiplier)
    if browser_session := pause.get("browser_session"):
        result.research_browser_resume = (browser_session["lease_id"], browser_session["scope"])
    result.expired_browser_receipts = tuple(pause.get("expired_browser_receipts") or ())
    registry = _with_personal_tools(registry, runtime, turn, pause)
    return result, restore_research_scope(registry, pause), checkpoint["principal_id"]


def attach_research_budget_approval(runtime, result, *, conversation_id, principal_id, message,
        current_max_iterations, chat_id=None, request_id=None, message_id=None, conversation_turn_id=None):
    if not getattr(result, "research_budget_pause", None) or result.suspended_for_approval:
        return
    approval_id = store_research_budget_approval(runtime, result=result, conversation_id=conversation_id,
        principal_id=principal_id, message=message, current_max_iterations=current_max_iterations,
        chat_id=chat_id, request_id=request_id, message_id=message_id, conversation_turn_id=conversation_turn_id)
    if approval_id:
        result.suspended_for_approval = True
        result.approval_id = approval_id
        from nullion.completion_pipeline import publish_completion
        publish_completion(result, str(message).removeprefix("/chat "),
            conversation_id=conversation_id, principal_id=principal_id)
    else:
        _release_research_browser(runtime.active_tool_registry, result.research_budget_pause)
    if not approval_id and result.code_mode_session_id:
        from nullion.code_mode_sessions import CodeModeSessionMissing, SessionJournal
        try:
            SessionJournal({"runtime_store": runtime.store, "conversation_id": conversation_id,
                "principal_id": principal_id, "user_message": str(message).removeprefix("/chat ")}).close(
                    result.code_mode_session_id)
        except (CodeModeSessionMissing, ValueError):
            pass


def _release_research_browser(registry, pause):
    session = (pause or {}).get("browser_session") or {}
    if lease_id := session.get("lease_id"):
        from nullion.agent_turn.resources import _browser_resource
        if (browser := _browser_resource(registry)) is not None:
            browser.close_paused_lease(lease_id)


def finish_research_budget_notice(store, approval, *, stopped=False, registry=None):
    if not isinstance((approval.context or {}).get("research_budget"), dict):
        return
    from nullion.doctor_actions import CANCELLED, COMPLETED
    marker = f";approval_id={approval.approval_id};"
    for notice in store.list_doctor_actions():
        if (notice.get("recommendation_code") == "research_budget_paused"
                and marker in (notice.get("source_reason") or "") and notice.get("status") in {"pending", "in_progress"}):
            store.update_doctor_action({**notice, "status": CANCELLED if stopped else COMPLETED,
                "reason": "Research stopped" if stopped else "Research continuation approved"})
    if stopped and (turn := store.get_suspended_turn(approval.approval_id)) is not None:
        saved = _research_checkpoint(turn) or {}
        from nullion.workflow_recovery import fingerprint
        if (approval.context or {}).get("research_checkpoint_binding") == fingerprint(saved):
            _release_research_browser(registry, saved.get("pause"))
        if session_id := (saved.get("result") or {}).get("code_mode_session_id"):
            from nullion.code_mode_sessions import CodeModeSessionMissing, SessionJournal
            try:
                SessionJournal({"runtime_store": store, "conversation_id": turn.conversation_id,
                    "principal_id": saved.get("principal_id"), "user_message": turn.message.removeprefix("/chat ")}).close(session_id)
            except (CodeModeSessionMissing, ValueError):
                pass
        store.remove_suspended_turn(approval.approval_id)
