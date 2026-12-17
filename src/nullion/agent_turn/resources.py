"""Own and release scoped browser sessions and tool resources."""

from __future__ import annotations

import logging
from typing import Mapping

from nullion.agent_turn.policy import (
    _completion_review_original_request,
    _tool_invocation_signature,
)
from nullion.agent_turn.recovery import (
    _BlockedToolRegistry,
    _FocusedRecoveryToolRegistry,
)
from nullion.tools import ToolRegistry

logger = logging.getLogger(__name__)


def _tool_resource_registry(tool_registry):
    while isinstance(tool_registry, (_BlockedToolRegistry, _FocusedRecoveryToolRegistry)):
        tool_registry = tool_registry._delegate
    return tool_registry


def _run_tool_cleanup_hooks(tool_registry: ToolRegistry, scope_id: str) -> None:
    tool_registry = _tool_resource_registry(tool_registry)
    cleanup = getattr(tool_registry, "run_cleanup_hooks", None)
    if cleanup is None:
        return
    try:
        cleanup(scope_id=scope_id)
    except Exception:
        logger.debug("Tool cleanup failed for scope %s", scope_id, exc_info=True)


def _browser_resource(tool_registry):
    get_resource = getattr(_tool_resource_registry(tool_registry), "get_resumable_resource", None)
    return get_resource("browser_plugin") if callable(get_resource) else None


def _prepared_browser_confirmation(state, tool_registry, tool_results, choice):
    """Pause between a verified form edit and a separately authorized submission."""
    if not isinstance(choice, Mapping):
        return None
    question, label = choice.get("question"), choice.get("continue_label")
    if not (
        isinstance(question, str)
        and 0 < len(question.strip()) <= 500
        and isinstance(label, str)
        and 0 < len(label.strip()) <= 180
    ):
        return None
    flow = state.get("tool_flow_context") or {}
    scope = flow.get("browser_session_scope")
    browser = _browser_resource(tool_registry) if scope else None
    if browser is None or flow.get("scheduled_task_run"):
        return None
    preparation = next(
        (
            row
            for row in reversed(tool_results)
            if row.status == "completed"
            and not row.error
            and row.tool_name
            in {"browser_type", "browser_type_field", "browser_type_id", "browser_select_combobox"}
            and row.output.get("session_id")
        ),
        None,
    )
    if preparation is None:
        return None
    session_id = preparation.output["session_id"]
    page_url = next(
        (
            row.output["page_url"]
            for row in reversed(tool_results)
            if row.status == "completed"
            and row.tool_name in {"browser_navigate", "browser_snapshot"}
            and row.output.get("session_id") == session_id
            and row.output.get("page_url")
        ),
        None,
    )
    if not page_url:
        return None
    lease_id = browser.retain_paused_sessions(
        source_scope=state["cleanup_scope"],
        browser_scope=scope,
        request_owner=flow.get("browser_session_owner"),
        session_id=session_id,
    )
    if not lease_id:
        return None
    from nullion.chat_text import UserMessage
    from nullion.redaction import redact_text

    return UserMessage(
        paragraphs=(redact_text(question.strip()),), choices=(redact_text(label.strip()), "Stop")
    ), {
        "original_request": _completion_review_original_request(state),
        "browser_confirmation": {"lease_id": lease_id, "scope": scope, "session_id": session_id, "url": page_url},
    }


def _adopt_browser_confirmation(state, tool_registry, invocation):
    from nullion.turn_context_policy import _normalize_scope_capability

    flow = state.get("tool_flow_context") or {}
    confirmation = flow.get("browser_confirmation")
    if not confirmation:
        return None
    capabilities = invocation.arguments.get("capabilities")
    outcomes = invocation.arguments.get("required_outcomes")
    if (
        not isinstance(capabilities, list)
        or not isinstance(outcomes, list)
        or not any(_normalize_scope_capability(value) == "web" for value in capabilities)
        or not any(
            isinstance(row, dict) and row.get("kind") == "action" and row.get("required", True) for row in outcomes
        )
    ):
        return None
    flow = dict(flow)
    flow.pop("browser_confirmation")
    browser = _browser_resource(tool_registry)
    if browser is not None and browser.adopt_paused_sessions(
        confirmation["lease_id"], browser_scope=confirmation["scope"], destination_scope=state["cleanup_scope"]
    ):
        flow.update(
            browser_session_scope=confirmation["scope"],
            browser_session_id=confirmation["session_id"],
            resumed_browser_page=confirmation["url"],
        )
        message = (
            "The exact prepared tab is still open. Inspect its current controls before acting. Keep the "
            "verified terms and consent scope. Use native browser controls. When an observed control has no "
            "snapshot ID, use its verified role and accessible name. Submit at most once and check for the "
            "site's confirmation before any retry. If the hold expired, recheck the terms."
        )
    else:
        message = (
            "The previously prepared tab is unavailable. Check the site's existing confirmations before "
            "trying a submission. Reopen the exact source and recheck the terms and controls. Ask before "
            "submitting if the terms changed or an earlier submission cannot be resolved."
        )
    state["tool_flow_context"] = flow
    return message


def _finish_scoped_tools(state, tool_registry, cleanup_scope):
    from nullion.approval_resume import retain_approval_browser

    registry = state.get("tool_registry") or tool_registry
    try:
        retain_approval_browser(state, registry, cleanup_scope)
    finally:
        _run_tool_cleanup_hooks(registry, cleanup_scope)


def _restore_live_observation_preparations(state, results, registry):
    from nullion.live_tracking import (
        is_observation_setup_read,
        observation_preparation,
        repeatable_observation_spec,
    )

    metadata = state.get("invocation_metadata") or {}
    current_preparations = state.get("observation_preparations") or {}
    current_observations = state.get("prepared_observations") or {}
    preparations, observations = {}, {}
    seen = set(current_preparations)
    for result in reversed(results):
        if (
            result.status != "completed"
            or result.error
            or (result.response_requirements or {}).get("_retained_observation")
        ):
            continue
        details = metadata.get(result.invocation_id)
        recorded = details.get("observation_preparation") if isinstance(details, Mapping) else None
        step = recorded.get("probe") if isinstance(recorded, Mapping) else None
        if (
            not isinstance(step, dict)
            or step.get("tool_name") != result.tool_name
            or not isinstance(step.get("arguments"), dict)
        ):
            continue
        signature = _tool_invocation_signature(tool_name=result.tool_name, tool_input=step["arguments"])
        if signature in seen:
            continue
        seen.add(signature)
        opened_source = recorded.get("status") == "needs_dedicated_read" and is_observation_setup_read(
            result.output
        )
        if not opened_source and (
            recorded.get("status") != "ready" or recorded.get("probe_ref") != result.invocation_id
        ):
            continue
        try:
            spec = registry.get_spec(result.tool_name)
        except KeyError:
            continue
        if not repeatable_observation_spec(spec):
            continue
        verified = observation_preparation(step, result.output, registry)
        if verified["status"] == "ready":
            verified["probe_ref"] = result.invocation_id
        elif not opened_source:
            continue
        preparations[signature] = verified
        observations[signature] = result.output
        if len(preparations) + len(current_preparations) >= 6:
            break
    if preparations:
        ordered = dict(reversed(list(preparations.items())))
        ordered.update(current_preparations)
        state["observation_preparations"] = dict(list(ordered.items())[-6:])
        state["prepared_observations"] = {
            key: value
            for key, value in {**observations, **current_observations}.items()
            if key in state["observation_preparations"]
        }


def _restore_browser(initial_state, previous_result, suspended_tool_calls):
    """Adopt only the saved lease. A missing lease expires tabs, not the captured facts."""
    resume_flow = dict(initial_state.get("tool_flow_context") or {})
    cleanup_scope = initial_state["cleanup_scope"]
    tool_registry = initial_state["tool_registry"]
    runtime_store = initial_state.get("runtime_store")
    conversation_id = initial_state["conversation_id"]
    principal_id = initial_state["principal_id"]
    retained_results = initial_state["tool_results"]
    messages = initial_state["messages"]
    from nullion.approval_resume import approved_browser_checkpoint

    doctor_resume = previous_result is not None and resume_flow.get("allow_research_budget_pause") is True
    expired = set(getattr(previous_result, "expired_browser_receipts", ()) or ())
    if doctor_resume or suspended_tool_calls:
        resume_flow.setdefault("browser_session_scope", cleanup_scope)
        if doctor_resume:
            lease = getattr(previous_result, "research_browser_resume", None)
        else:
            checkpoint = approved_browser_checkpoint(
                runtime_store,
                suspended_tool_calls,
                conversation_id=conversation_id,
                principal_id=principal_id,
            )
            expired.update(checkpoint.get("expired_receipts") or ())
            lease = (checkpoint["lease_id"], checkpoint["scope"]) if checkpoint.get("lease_id") else None
        browser = _browser_resource(tool_registry) if lease else None
        if browser is not None and browser.adopt_paused_sessions(
            lease[0], browser_scope=lease[1], destination_scope=cleanup_scope
        ):
            resume_flow["browser_session_scope"] = lease[1]
        else:
            old_browser_receipts = {
                row.invocation_id
                for row in retained_results
                if row.tool_name.startswith("browser_")
                and isinstance(row.output, Mapping)
                and row.output.get("session_id")
            }
            if old_browser_receipts:
                expired.update(old_browser_receipts)
                messages.append(
                    {
                        "role": "system",
                        "content": [
                            {
                                "type": "text",
                                "text": "The previously open browser tabs are no longer available. Keep their verified receipts. "
                                "If an unfinished step needs the browser, reopen an exact source from those receipts "
                                "and inspect its current controls before taking any action.",
                            }
                        ],
                    }
                )
    if resume_flow:
        initial_state["tool_flow_context"] = resume_flow
    if expired:
        initial_state["expired_browser_receipts"] = expired
