"""Read tool scope, enforce permissions and identify equivalent operations."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Iterable, Mapping

from nullion.agent_turn.approvals import (
    _tool_spec_for_name,
    _tool_spec_requires_approval,
    _tool_spec_side_effect_value,
)
from nullion.browser_capture_contract import capture_only_scope
from nullion.response_fulfillment_contract import (
    SCHEDULER_MUTATION_TOOLS,
    normalize_artifact_media_required_extensions,
)
from nullion.response_sanitizer import (
    _browser_page_epoch_for_state_workflow_index,
    _latest_browser_page_state_observation,
)
from nullion.search_coverage import browser_page_collection, public_source_url
from nullion.tool_repair_contract import (
    terminally_unavailable_tool_names as _terminally_unavailable_tool_names,
)
from nullion.tools import (
    ToolInvocation,
    ToolResult,
    ToolSideEffectClass,
    normalize_tool_status,
)

_SCHEDULER_CREATION_TOOLS = frozenset({"create_cron", "set_reminder"})


_INTENTIONAL_POLICY_GUARD_FAILURE_REASONS = frozenset(
    {
        "active_browser_workflow_preserved",
        "multiple_scheduler_creation_tools_in_turn",
        "scheduler_run_after_mutation_in_turn",
        "scheduler_delete_target_missing",
        "scheduler_delete_target_unverified",
        "scheduler_delete_authorization_unavailable",
        "scheduler_delete_not_user_authorized",
        "live_tracking_needs_details",
        "live_tracker_invalid_plan",
    }
)


_DEDUPED_READ_ONLY_COMPLETION_TOOLS = frozenset({"calendar_list", "email_search"})


_WEB_SOURCE_TOOLS = frozenset(
    {
        "browser_open",
        "browser_navigate",
        "browser_snapshot",
        "browser_extract_detail",
        "browser_extract_items",
        "browser_extract_text",
        "browser_scroll",
        "browser_find",
        "browser_click_element",
        "browser_wait_for",
        "browser_image_collect",
        "browser_run_js",
        "web_fetch",
    }
)


_BROWSER_FORM_ACTION_TOOLS = frozenset(
    {
        "browser_click_element",
        "browser_click_id",
        "browser_type_field",
        "browser_type_id",
        "browser_select_combobox",
    }
)


_BROWSER_ACTIVE_WORKFLOW_RESET_TOOLS = frozenset({"browser_close"})


def _scheduler_creation_guard_result(
    invocation: ToolInvocation,
    tool_results: Iterable[ToolResult],
) -> ToolResult | None:
    flow_context = invocation.flow_context if isinstance(invocation.flow_context, dict) else {}
    if invocation.tool_name == "run_cron":
        if flow_context.get("allow_scheduler_run_after_mutation") is True:
            return None
        for result in tool_results:
            if result.tool_name not in SCHEDULER_MUTATION_TOOLS:
                continue
            if normalize_tool_status(result.status) != "completed":
                continue
            return ToolResult(
                invocation_id=invocation.invocation_id,
                tool_name=invocation.tool_name,
                status="failed",
                output={
                    "reason": "scheduler_run_after_mutation_in_turn",
                    "existing_scheduler_mutation_tool": result.tool_name,
                    "requested_scheduler_run_tool": invocation.tool_name,
                    "suppress_activity": True,
                },
                error=(
                    "This turn already changed a scheduler object. Do not run a newly created or "
                    "updated scheduled task immediately unless structured flow state explicitly "
                    "allows a run after mutation."
                ),
            )
    if invocation.tool_name not in _SCHEDULER_CREATION_TOOLS:
        return None
    if flow_context.get("allow_multiple_scheduler_creations") is True:
        return None
    for result in tool_results:
        if result.tool_name not in _SCHEDULER_CREATION_TOOLS:
            continue
        if normalize_tool_status(result.status) != "completed":
            continue
        return ToolResult(
            invocation_id=invocation.invocation_id,
            tool_name=invocation.tool_name,
            status="failed",
            output={
                "reason": "multiple_scheduler_creation_tools_in_turn",
                "existing_scheduler_creation_tool": result.tool_name,
                "requested_scheduler_creation_tool": invocation.tool_name,
                "suppress_activity": True,
            },
            error=(
                "This turn already created a scheduler object. Do not create another "
                "cron/reminder unless structured flow state explicitly allows multiple "
                "scheduler creations."
            ),
        )
    return None


@dataclass(frozen=True, slots=True)
class _CompletionRequirementContractRow:
    requirement_id: str
    requirement: str
    requirement_kind: str
    eligible_evidence_tool_names: tuple[str, ...] = ()
    evidence_subject_id: str = ""
    artifact_member_subject_ids: tuple[str, ...] = ()
    delivery_required: bool = True


def _completion_review_scope_contract(
    tool_registry: object | None,
    tool_results: Iterable[ToolResult],
    *,
    requirement_contract: Iterable[_CompletionRequirementContractRow] = (),
) -> dict[str, object]:
    results = list(tool_results)
    from nullion.tools import registry_metadata_layers

    latest_scope_output = next(_scope_outputs(reversed(results)), None)
    if latest_scope_output is None:
        latest_scope_output = next(
            (
                scope
                for layer in registry_metadata_layers(tool_registry)
                if isinstance(scope := getattr(layer, "scheduled_source_scope", None), Mapping) and scope
            ),
            {},
        )

    def _normalized_names(value: object) -> tuple[str, ...]:
        if not isinstance(value, (list, tuple, set)):
            return ()
        return tuple(dict.fromkeys(str(item or "").strip() for item in value if str(item or "").strip()))

    callable_required = _normalized_names(latest_scope_output.get("required_tool_names"))
    if not callable_required:
        callable_required = tuple(sorted(_scope_required_tool_names(tool_registry, results)))
    requested_required = _normalized_names(latest_scope_output.get("requested_required_tool_names"))
    if not requested_required:
        requested_required = tuple(
            dict.fromkeys([*callable_required, *_required_tool_names_from_turn_scope(tool_registry)])
        )
    terminal_unavailable = _terminally_unavailable_tool_names(results)
    unavailable_required = tuple(
        dict.fromkeys(
            [
                *_normalized_names(latest_scope_output.get("unavailable_required_tool_names")),
                *(name for name in requested_required if name in terminal_unavailable),
            ]
        )
    )
    callable_required = tuple(name for name in callable_required if name not in terminal_unavailable)
    material_requirements = tuple(requirement_contract)
    material_tools = {name for row in material_requirements for name in row.eligible_evidence_tool_names}
    rejected_unrequested = {
        result.tool_name
        for result in results
        if material_requirements
        and result.tool_name not in material_tools
        and normalize_tool_status(result.status) == "failed"
        and isinstance(result.output, Mapping)
        and result.output.get("executed") is False
        and result.output.get("reason") == "request_plan_conflict"
        and result.output.get("review_decision") in ("revise", "deny")
    }
    # A scope suggestion cannot require an action that the independent material
    # contract excludes and the action reviewer has explicitly rejected. Real
    # requested actions remain required even when their first plan was rejected.
    callable_required = tuple(name for name in callable_required if name not in rejected_unrequested)
    requested_required = tuple(name for name in requested_required if name not in rejected_unrequested)
    unavailable_required = tuple(name for name in unavailable_required if name not in rejected_unrequested)
    successful = _completed_tool_names(results)
    attempted_statuses: dict[str, list[str]] = {}
    for result in results:
        tool_name = str(getattr(result, "tool_name", "") or "").strip()
        if not tool_name or tool_name not in set(requested_required):
            continue
        attempted_statuses.setdefault(tool_name, []).append(
            normalize_tool_status(getattr(result, "status", None)) or "unknown"
        )
    missing_callable = tuple(tool_name for tool_name in callable_required if tool_name not in successful)
    return {
        "requested_required_tool_names": list(requested_required),
        "callable_required_tool_names": list(callable_required),
        "unavailable_required_tool_names": list(unavailable_required),
        "missing_callable_required_tool_names": list(missing_callable),
        "required_tool_attempt_statuses": attempted_statuses,
        **({"retired_rejected_unrequested_tools": sorted(rejected_unrequested)} if rejected_unrequested else {}),
        "retired_preparatory_read_tools": list(latest_scope_output.get("retired_preparatory_read_tools") or ()),
        "active_connector_providers": latest_scope_output.get("active_connector_providers", []),
        "available_sources": latest_scope_output.get("available_sources", []),
        "unavailable_tools": latest_scope_output.get("unavailable_tools", []),
        "unavailable_capabilities": latest_scope_output.get("unavailable_capabilities", []),
        "connector_source_unavailable": bool(latest_scope_output.get("connector_source_unavailable")),
        "missing_connector_app_scope": bool(latest_scope_output.get("missing_connector_app_scope")),
        "source_selection_required": bool(latest_scope_output.get("source_selection_required")),
        "source_evidence_verified": latest_scope_output.get("source_evidence_verified") is True,
        "connector_source_user_requested": latest_scope_output.get("connector_source_user_requested") is True,
        "source_resolution_required": latest_scope_output.get("source_resolution_required") is True,
    }


def _completion_review_original_request(state: Mapping[str, Any]) -> str:
    context = state.get("tool_flow_context") or {}
    if isinstance(context, Mapping) and context.get("scheduled_task_run") is True:
        request = context.get("scheduled_task_request")
        if isinstance(request, str) and request.strip():
            return request
    from nullion.request_lineage import execution_request

    return execution_request(context, str(state.get("user_message") or ""))


def _attempted_tool_names(tool_results: Iterable[ToolResult] | None) -> set[str]:
    return {
        str(getattr(result, "tool_name", "") or "")
        for result in (tool_results or ())
        if str(getattr(result, "tool_name", "") or "")
    }


def _required_tool_names_from_turn_scope(tool_registry: object | None) -> tuple[str, ...]:
    decision = getattr(tool_registry, "turn_tool_scope_decision", None)
    if decision is None:
        return ()
    return tuple(
        dict.fromkeys(
            str(tool_name or "").strip()
            for tool_name in (getattr(decision, "required_tool_names", ()) or ())
            if str(tool_name or "").strip()
        )
    )


def _required_attachment_extensions_from_turn_scope(tool_registry: object | None) -> tuple[str, ...]:
    decision = getattr(tool_registry, "turn_tool_scope_decision", None)
    if decision is None:
        return ()
    scheduler_action = str(getattr(decision, "scheduler_action", "") or "").strip().lower()
    if scheduler_action == "mutate":
        return ()
    if capture_only_scope(decision):
        return (".png",)
    return tuple(
        dict.fromkeys(
            str(extension or "").strip().lower()
            for extension in (getattr(decision, "requested_artifact_extensions", ()) or ())
            if str(extension or "").strip().startswith(".")
        )
    )


def _required_embedded_media_extensions_from_turn_scope(tool_registry: object | None) -> tuple[str, ...]:
    decision = getattr(tool_registry, "turn_tool_scope_decision", None)
    if decision is None:
        return ()
    scheduler_action = str(getattr(decision, "scheduler_action", "") or "").strip().lower()
    if scheduler_action == "mutate":
        return ()
    return normalize_artifact_media_required_extensions(
        getattr(decision, "required_embedded_media_extensions", ()) or ()
    )


_SCHEDULER_RUN_ACTION_TOOLS = frozenset({"run_cron"})


_SCHEDULER_READ_ACTION_TOOLS = frozenset({"list_crons", "list_reminders"})


def _scheduler_scope_guard_result(invocation: ToolInvocation, tool_registry: object | None) -> ToolResult | None:
    tool_name = str(getattr(invocation, "tool_name", "") or "").strip()
    if tool_name not in _SCHEDULER_RUN_ACTION_TOOLS | SCHEDULER_MUTATION_TOOLS:
        return None
    decision = getattr(tool_registry, "turn_tool_scope_decision", None)
    if decision is None:
        return None
    scheduler_action = str(getattr(decision, "scheduler_action", "") or "").strip().lower()
    allowed = (
        tool_name in _SCHEDULER_RUN_ACTION_TOOLS
        and scheduler_action == "run"
        or tool_name in SCHEDULER_MUTATION_TOOLS
        and scheduler_action == "mutate"
    )
    if allowed:
        return None
    return ToolResult(
        invocation.invocation_id,
        tool_name,
        "failed",
        {
            "reason": "scheduler_tool_not_allowed_for_scope",
            "scheduler_action": scheduler_action or "none",
            "allowed_tools": sorted(_SCHEDULER_READ_ACTION_TOOLS),
        },
        "This scheduler tool is not available in the current read-only scheduler scope.",
    )


def _current_scope_guard_result(invocation: ToolInvocation, tool_registry: object | None) -> ToolResult | None:
    tool_name = str(getattr(invocation, "tool_name", "") or "").strip()
    if not tool_name or tool_name == "request_tool_scope":
        return None
    can_invoke = getattr(tool_registry, "can_invoke_tool", None)
    if not callable(can_invoke):
        return None
    try:
        allowed = bool(can_invoke(tool_name))
    except Exception:
        return None
    if allowed:
        return None
    return ToolResult(
        invocation.invocation_id,
        tool_name,
        "failed",
        {
            "reason": "tool_not_allowed_for_current_scope",
            "requested_tool_name": tool_name,
            "suppress_activity": True,
        },
        "This tool is not available in the current scoped tool set.",
    )


def _should_hide_guarded_tool_result(result: ToolResult) -> bool:
    output = result.output if isinstance(result.output, dict) else {}
    reason = str(output.get("reason") or "").strip()
    if reason == "scheduler_tool_not_allowed_for_scope":
        return True
    if reason == "tool_not_allowed_for_current_scope" and str(getattr(result, "tool_name", "") or "") in {
        "file_write",
        "file_edit",
        "terminal_exec",
    }:
        return True
    return False


def _completed_tool_names(tool_results: Iterable[ToolResult] | None) -> set[str]:
    from nullion.tools import completed_runtime_tool_names

    return completed_runtime_tool_names(tool_results)


def _scope_outputs(results):
    """Yield completed scope decisions only, in receipt order."""
    return (
        result.output
        for result in results or ()
        if getattr(result, "tool_name", None) == "request_tool_scope"
        and normalize_tool_status(getattr(result, "status", None)) == "completed"
        and isinstance(result.output, Mapping)
    )


def _scope_names(value):
    return {name for raw in value if (name := str(raw or "").strip())} if isinstance(value, list) else set()


def _scope_requested_capabilities(tool_results: Iterable[ToolResult] | None) -> set[str]:
    return {
        name.lower() for scope in _scope_outputs(tool_results) for name in _scope_names(scope.get("capabilities"))
    }


def _last_scope_names(tool_results, field):
    # An explicit empty selection overrides the registry. An omitted field
    # leaves the earlier selection intact, including on an outcomes-only call.
    return next(
        (
            _scope_names(scope[field])
            for scope in _scope_outputs(reversed(tuple(tool_results or ())))
            if isinstance(scope.get(field), list)
        ),
        None,
    )


def _latest_scope_available_tool_names(tool_results: Iterable[ToolResult] | None) -> set[str] | None:
    return _last_scope_names(tool_results, "available_tools")


def research_answer_complete(checkpoint, results, source_completed, registry):
    """One completion decision for ordinary, retained and inline research replies."""
    from nullion.request_outcomes import research_outcomes_supported

    return (_scope_required_tool_names(registry, results) <= _completed_tool_names(results)
            and research_outcomes_supported(checkpoint, results, source_completed, registry=registry))


def _scope_required_tool_names(
    tool_registry: object | None,
    tool_results: Iterable[ToolResult] | None,
) -> set[str]:
    required = _last_scope_names(tool_results, "required_tool_names")
    return required if required is not None else set(_required_tool_names_from_turn_scope(tool_registry))


def _scheduler_action_contract(tool_registry: object | None, tool_results: Iterable[ToolResult] | None) -> str:
    for scope in _scope_outputs(reversed(tuple(tool_results or ()))):
        action = str(scope.get("scheduler_action") or "").strip().lower()
        capabilities = {name.lower() for name in _scope_names(scope.get("capabilities"))}
        if action == "mutate" or "scheduler_mutate" in capabilities:
            return "mutate"
        if action == "run" or "scheduler_run" in capabilities:
            return "run"
        if action or capabilities.intersection({"scheduler_read", "scheduler_inspect"}):
            return ""
    decision = getattr(tool_registry, "turn_tool_scope_decision", None)
    action = str(getattr(decision, "scheduler_action", "") or "").strip().lower()
    return action if action in {"run", "mutate"} else ""


def _scheduler_action_contract_missing(
    *,
    tool_registry: object | None,
    tool_results: Iterable[ToolResult] | None,
) -> str:
    action = _scheduler_action_contract(tool_registry, tool_results)
    if not action:
        return ""
    completed = _completed_tool_names(tool_results)
    if action == "mutate" and not completed.intersection(SCHEDULER_MUTATION_TOOLS):
        return "scheduler mutation"
    if action == "run" and not completed.intersection(_SCHEDULER_RUN_ACTION_TOOLS):
        required = _scope_required_tool_names(tool_registry, tool_results)
        if "run_cron" in required:
            return "scheduler run"
        if not completed.intersection(_SCHEDULER_READ_ACTION_TOOLS | SCHEDULER_MUTATION_TOOLS):
            return "scheduler action"
    return ""


def _missing_scope_action_nudge(missing: str) -> str:
    if missing == "scheduler mutation":
        return (
            "The current tool scope is for changing a scheduled task or reminder, but only read tools "
            "have completed. Continue the same user request by running the appropriate registered "
            "scheduler mutation tool, or ask the user for the missing schedule/detail with exactly one "
            "numbered options list that allows a numeric reply. Do not finish by listing scheduled tasks or with a "
            "generic failure."
        )
    if missing == "scheduler run":
        return (
            "The current tool scope is for starting a scheduled task run, but no run tool has completed. "
            "Continue the same user request by running the selected scheduled task, or ask the user which "
            "scheduled task to run. Do not finish by listing scheduled tasks."
        )
    if missing == "scheduler action":
        return (
            "Scheduler tools were exposed, but no scheduler action has completed. Continue the same user "
            "request using the appropriate registered scheduler tool. If the request is changing a reminder "
            "or scheduled task, request scheduler_mutate and use set_reminder, create_cron, update_cron, "
            "update_reminder, delete_reminder, delete_cron, or toggle_cron with the verified details. If "
            "the request is running an existing scheduled task, use run_cron with a verified target or ask "
            "for exactly one numbered selection list."
        )
    return (
        "The requested action has not completed yet. Continue the same user request using the registered "
        "tool required for the action, or ask the user for the missing detail."
    )


def _missing_scope_action_final_reply(missing: str, *, tool_results=None) -> str:
    from nullion.scheduler_deletion_contract import scheduler_deletion_failure_reply

    deletion_failure = scheduler_deletion_failure_reply(tool_results)
    if deletion_failure is not None:
        return deletion_failure
    if missing == "scheduler mutation":
        return (
            "I can set that up, but I need the missing schedule or task detail first.\n\n"
            "Reply with one option:\n"
            "1. The exact schedule and what I should check.\n"
            "2. The frequency, such as hourly, daily, weekdays, or weekly.\n"
            "3. Any missing source details, like the site, URL, account, or tracking reference."
        )
    if missing == "scheduler run":
        for result in reversed(tuple(tool_results or ())):
            if result.tool_name == "run_cron":
                output = result.output
                if isinstance(output, dict) and output.get("reason") == "cron_selection_required":
                    if isinstance(message := output.get("message"), str):
                        return message
                break
        return (
            "I can run it, but I need the specific scheduled task first.\n\n"
            "Reply with one option:\n"
            "1. The number from the cron list.\n"
            "2. The exact scheduled task name.\n"
            "3. Ask me to list the available scheduled tasks."
        )
    if missing == "scheduler action":
        return (
            "I can do that, but I need one more scheduler detail first.\n\n"
            "Reply with one option:\n"
            "1. The schedule and task details.\n"
            "2. The scheduled task number or exact name.\n"
            "3. Ask me to list the available scheduled tasks."
        )
    return "I did not complete the requested action yet. I need one more detail before I can finish it."


def _tool_invocation_signature(*, tool_name: str, tool_input: dict[str, Any]) -> str:
    return json.dumps(
        {"tool_name": tool_name, "arguments": tool_input},
        ensure_ascii=False,
        sort_keys=True,
        default=str,
    )


def _is_deduped_read_only_completion_tool(tool_name: object) -> bool:
    return str(tool_name or "").strip() in _DEDUPED_READ_ONLY_COMPLETION_TOOLS


def _state_is_scheduled_task_run(state: Mapping[str, Any]) -> bool:
    flow_context = state.get("tool_flow_context")
    return isinstance(flow_context, dict) and bool(flow_context.get("scheduled_task_run"))


def _scheduled_source_write_guard(
    state,
    invocation,
    tool_registry,
    tool_results,
    *,
    model_visible_count,
) -> ToolResult | None:
    """Give a scheduled account draft a bounded chance to finish its source lookup."""
    if not _state_is_scheduled_task_run(state):
        return None
    spec = _tool_spec_for_name(tool_registry, invocation.tool_name)
    if _tool_spec_side_effect_value(spec) != "account_write" or not _tool_spec_requires_approval(spec):
        return None
    from nullion.source_observation_contract import source_continuation_state

    session_id = state["tool_flow_context"].get("browser_session_id")
    continuation, source_index = source_continuation_state(
        tool_results, require_source_read=True, session_id=session_id
    )
    seen_count = len(tool_results) if model_visible_count is None else model_visible_count
    recovered_inside_batch = False
    if continuation is None and seen_count != len(tool_results):
        # A provider batch already contains its draft by the time a preceding
        # source call runs. Let it see the new evidence before drafting again.
        continuation, _ = source_continuation_state(
            tool_results[:seen_count], require_source_read=True, session_id=session_id
        )
        if continuation is None:
            for row in reversed(tool_results[seen_count:]):
                continuation, _ = source_continuation_state([row], require_source_read=True, session_id=session_id)
                if continuation is not None:
                    break
        recovered_inside_batch = continuation is not None
    if continuation is None:
        return None
    names = continuation.get("tool_names")
    options = {name for name in names if isinstance(name, str)} if isinstance(names, (list, tuple)) else set()
    tools = tuple(
        spec.name
        for spec in tool_registry.list_specs()
        if spec.name in options
        and (
            spec.side_effect_class is ToolSideEffectClass.READ
            or (
                spec.side_effect_class is ToolSideEffectClass.WRITE
                and "source_step_context" in spec.capability_tags
            )
        )
    )

    iteration = int(state.get("iterations") or 0)
    rounds = {
        row.output["iteration"]
        for row in tool_results
        if row.status == "nonterminal"
        and isinstance(row.output, Mapping)
        and row.output.get("reason") == "scheduled_source_continuation_required"
        and type(row.output.get("iteration")) is int
    }
    if source_index is not None:
        # Only a real terminal read after this continuation may justify the
        # requested fallback. A deferral does not move that evidence cutoff.
        terminal_reads = [
            index
            for index, row in enumerate(tool_results[source_index + 1 :], source_index + 1)
            if row.tool_name in options and _scheduled_source_read_exhausted(row)
        ]
        if any(index < seen_count for index in terminal_reads):
            return None
        recovered_inside_batch = bool(terminal_reads)
    if not recovered_inside_batch and (not tools or iteration not in rounds and len(rounds) >= 2):
        return ToolResult(
            invocation.invocation_id,
            invocation.tool_name,
            "failed",
            {
                "reason": "scheduled_source_continuation_exhausted",
                "executed": False,
                "final_text": "I couldn’t finish verifying the source results for the scheduled task. "
                "The account action did not run.",
            },
        )

    instruction = (
        "Use the source result from this batch to prepare a new draft for normal approval."
        if recovered_inside_batch
        else "This draft was deferred before approval or execution. Continue the requested source lookup "
        "with the available source tools. Finish outstanding controls or use a different permitted entry point. "
        "Verify actual results before drafting again. If the source still fails, use the requested fallback. "
        "Any later account action must pass its normal approval checks."
    )
    return ToolResult(
        invocation.invocation_id,
        invocation.tool_name,
        "nonterminal",
        {
            "reason": "scheduled_source_continuation_required",
            "executed": False,
            "iteration": iteration,
            "continuation": {**continuation, "tool_names": list(tools)},
            "instruction": instruction,
        },
    )


def _scheduled_source_read_exhausted(result: ToolResult) -> bool:
    output = result.output if isinstance(result.output, Mapping) else {}
    if result.status == "completed":
        return (
            output.get("result_kind") == "source_observations"
            and output.get("report_status") == "blocked"
            and output.get("next_action") == "report"
            and not output.get("continuation")
            and bool(output.get("blocker"))
        )
    if result.status == "failed":
        return (
            output.get("terminal_user_action_required") is True
            or output.get("failure_scope") == "source"
            and output.get("retryable") is False
        )
    return False


def _completed_tool_result_for_signature(
    tool_results: Iterable[ToolResult],
    *,
    invocation_signature: str,
    completed_invocation_signatures: Iterable[str],
    invocation_metadata: Mapping[str, dict[str, Any]] | None = None,
) -> ToolResult | None:
    deduped_results: list[ToolResult] = []
    for result in tool_results or ():
        if normalize_tool_status(getattr(result, "status", None)) != "completed":
            continue
        if not _is_deduped_read_only_completion_tool(getattr(result, "tool_name", None)):
            continue
        deduped_results.append(result)
    signatures = list(completed_invocation_signatures or ())
    if invocation_signature not in signatures:
        return None
    if invocation_metadata is not None:
        # Invalidation leaves older receipts in history. Bind a fresh cached
        # result to its own arguments, never to an unrelated list position.
        for result in reversed(deduped_results):
            arguments = (invocation_metadata.get(result.invocation_id) or {}).get("arguments")
            if (
                isinstance(arguments, dict)
                and _tool_invocation_signature(tool_name=result.tool_name, tool_input=arguments)
                == invocation_signature
            ):
                return result
        return None
    if len(signatures) != len(deduped_results):
        return None
    for signature, result in reversed(list(zip(signatures, deduped_results))):
        if signature == invocation_signature:
            return result
    return None


def _unavailable_public_page(page):
    # A failed source may be replaced with a different, unopened search result.
    return (
        isinstance(page, Mapping)
        and page.get("status") == "failed"
        and not page.get("reused_from")
        and page.get("failure_reason") in {"source_empty", "source_error", "source_timeout"}
    )


def _tool_source_failure_urls(result: ToolResult) -> tuple[str, ...]:
    """A source failure does not establish that the tool itself is unavailable."""
    output = result.output if isinstance(result.output, dict) else {}
    urls = output.get("source_urls")
    if browser_page_collection(result):
        pages = output.get("pages")
        if (
            isinstance(pages, (list, tuple))
            and pages
            and output.get("executed") is not False
            and all(
                isinstance(page, Mapping)
                and page.get("status") == "failed"
                and not page.get("reused_from")
                and (
                    page.get("failure_scope") in {"source", "invocation"}
                    or (not page.get("failure_scope") and _unavailable_public_page(page))
                )
                for page in pages
            )
        ):
            urls = tuple(page.get("requested_url") or page.get("page_url") for page in pages)
            return tuple(sorted(set(urls))) if all(public_source_url(url) for url in urls) else ()
    if output.get("failure_scope") != "source" or not isinstance(urls, list) or not urls:
        return ()
    if not all(isinstance(url, str) and url.startswith(("https://", "http://")) for url in urls):
        return ()
    return tuple(sorted(set(urls)))


def _tool_failure_source_context(result: ToolResult, tool_results: Iterable[ToolResult]) -> str | None:
    """Bind a precondition to the most recent actual page receipt in its session."""
    output = result.output if isinstance(result.output, Mapping) else {}
    session = output.get("session_id")
    if not isinstance(session, str) or not session:
        return None
    for row in reversed(list(tool_results)):
        receipt = row.output if isinstance(row.output, Mapping) else {}
        if row.status != "completed" or receipt.get("session_id") != session:
            continue
        url = receipt.get("page_url")
        if isinstance(url, str) and url.startswith(("https://", "http://")):
            return url
    return None


def _tool_failure_fingerprint(
    *, result: ToolResult, invocation_signature: str, source_context: str | None = None
) -> str | None:
    if result.status == "completed":
        return None
    output = result.output if isinstance(result.output, dict) else {}
    from nullion.tool_repair_contract import tool_repair_kind

    if repair_kind := tool_repair_kind(result):
        # Schema/precondition repairs share a bounded category. A rejected
        # semantic proposal is keyed by its arguments so a revised plan gets
        # reviewed independently; translating diagnostics never resets it.
        return json.dumps(
            {
                "tool_name": result.tool_name,
                "reason": output["reason"],
                "repair_kind": repair_kind,
                "session_id": output.get("session_id"),
                **({"source_context": source_context} if source_context else {}),
                **({"invocation": invocation_signature} if repair_kind == "revise_plan" else {}),
                # Distinct adapter-declared validation categories can represent
                # progress (for example a corrected index followed by a missing
                # prepared observation). Changing prose or argument values cannot.
                **(
                    {"validation_code": output["validation"]["code"]}
                    if repair_kind == "correct_arguments"
                    and isinstance(output.get("validation"), Mapping)
                    and isinstance(output["validation"].get("code"), str)
                    else {}
                ),
            },
            sort_keys=True,
            default=str,
        )
    failure_shape: dict[str, Any] = {
        "invocation": invocation_signature,
        "status": result.status,
    }
    failure_scope = str(output.get("failure_scope") or "").strip().lower()
    if source_urls := _tool_source_failure_urls(result):
        return json.dumps(
            {
                "tool_name": result.tool_name,
                "source_urls": source_urls,
                "failure_scope": "source",
                "status": result.status,
            },
            sort_keys=True,
        )
    if result.tool_name == "connector_request" or failure_scope == "tool":
        # Connector retries often vary URL/operation while failing for the same
        # capability/provider reason. Count those together so recovery can move
        # to another available tool family before the agent loops.
        failure_shape = {
            "tool_name": result.tool_name,
            "status": result.status,
            "failure_scope": failure_scope or None,
            "provider_id": output.get("provider_id"),
            "status_code": output.get("status_code"),
        }
    for key in ("reason", "network_mode", "requires_approval"):
        value = output.get(key)
        if value is not None:
            failure_shape[key] = value
    if result.error:
        failure_shape["error"] = result.error
    return json.dumps(failure_shape, ensure_ascii=False, sort_keys=True, default=str)


def _reset_repaired_precondition_streaks(fingerprints, result):
    """A successful read repairs this tool/session's consecutive precondition streak.

    Success by another tool or browser session proves nothing about the failed
    precondition. Other failure budgets (including source transport) stay intact.
    """
    if normalize_tool_status(result.status) != "completed":
        return fingerprints
    session = result.output.get("session_id") if isinstance(result.output, dict) else None
    if not isinstance(session, str) or not session:
        return fingerprints
    kept = {}
    for key, count in fingerprints.items():
        try:
            facts = json.loads(key)
        except (TypeError, ValueError):
            facts = {}
        if (
            isinstance(facts, dict)
            and facts.get("tool_name") == result.tool_name
            and facts.get("repair_kind") in {"repair_precondition", "inspect_page", "correct_arguments"}
            and facts.get("session_id") == session
        ):
            continue
        kept[key] = count
    return kept


def _recoverable_tool_contract_failure(result: ToolResult) -> bool:
    if normalize_tool_status(getattr(result, "status", None)) == "completed":
        return False
    output = result.output if isinstance(result.output, Mapping) else {}
    return str(output.get("reason") or "").strip() in {
        "artifact_required_content_missing",
        "email_attachment_artifacts_missing_current_turn",
        "email_attachment_requires_embedded_media",
        "html_embedded_raster_image_required",
        "incomplete_html_document",
    }


def _connector_failure_has_public_url_evidence(tool_results: list[ToolResult]) -> bool:
    for result in tool_results:
        if result.tool_name != "connector_request" or result.status == "completed":
            continue
        error_text = str(result.error or "")
        if "Blocked URL for connector_request:" not in error_text:
            continue
        if "http://" in error_text or "https://" in error_text:
            return True
    return False


def _failed_tool_result_count(tool_results: list[ToolResult], *, tool_name: str) -> int:
    return sum(1 for result in tool_results if result.tool_name == tool_name and result.status != "completed")


def _scope_request_stalled_after_completed_tool(tool_results: Iterable[ToolResult] | None) -> bool:
    results = tuple(tool_results or ())
    latest = results[-2:]
    if len(latest) != 2 or not all(
        row.tool_name == "request_tool_scope" and normalize_tool_status(row.status) == "completed"
        for row in latest
    ):
        return False
    # Compare the current pair. An earlier failed selection cannot disable
    # progress detection for every subsequent pair in the turn.
    last_read = next((r for r in reversed(results) if r.tool_name != "request_tool_scope"), None)
    if last_read is None or normalize_tool_status(last_read.status) != "completed":
        return False
    # Evidence updates and rejected outcome amendments don't count as repeated selections.
    if any(
        isinstance(result.output, Mapping)
        and (
            result.output.get("scope_changed") is False
            or result.output.get("outcome_validation_error")
            or result.output.get("outcome_validation_errors")
        )
        for result in latest
    ):
        return False
    # Distinct validated scopes can be legitimate phase transitions.
    return _scope_execution_contract(latest[0]) == _scope_execution_contract(latest[1])


def _scope_execution_contract(result):
    keys = (
        "available_tools",
        "required_tool_names",
        "artifact_extensions",
        "embedded_media_artifact_extensions",
        "excluded_artifact_extensions",
        "capabilities",
        "connector_app_ids",
        "scheduler_action",
        "scheduler_target_scope",
        "scheduler_selection_policy",
        "scheduler_toggle_enabled",
        "tracking_mode",
        "requested_outcome",
        "source_resolution_required",
        "source_selection_required",
    )
    output = result.output if isinstance(result.output, Mapping) else {}
    return {
        key: sorted(value) if isinstance(value, list) and all(isinstance(item, str) for item in value) else value
        for key in keys
        if (value := output.get(key)) is not None
    }


def _tool_registry_names(tool_registry: object) -> set[str]:
    try:
        names = {str(definition.get("name") or "") for definition in tool_registry.list_tool_definitions()}
    except Exception:
        try:
            names = {str(getattr(spec, "name", "") or "") for spec in tool_registry.list_specs()}
        except Exception:
            return set()
    names = {name for name in names if name}
    can_invoke = getattr(tool_registry, "can_invoke_tool", None)
    if callable(can_invoke):
        names = {name for name in names if can_invoke(name)}
    return names


def _latest_unverified_browser_page_state_index(tool_results: Iterable[ToolResult] | None) -> int | None:
    materialized = list(tool_results or ())
    observation = _latest_browser_page_state_observation(materialized)
    if observation is None:
        return _browser_page_epoch_for_state_workflow_index(materialized)
    if observation[2]:
        return None
    return observation[0]


def _browser_item_payload_has_substantive_evidence(output: object) -> bool:
    from nullion.source_observation_contract import browser_capture_proves_ready_read

    return browser_capture_proves_ready_read(output, "browser_item_collection")


def _browser_extract_text_has_substantive_evidence(output: object) -> bool:
    from nullion.source_observation_contract import browser_capture_proves_ready_read

    return browser_capture_proves_ready_read(output, "browser_rendered_text")


def _browser_page_state_evidence_after_failure(
    tool_results: Iterable[ToolResult] | None,
    *,
    failure_index: int,
) -> bool:
    for index, result in enumerate(tool_results or ()):
        if index <= failure_index or normalize_tool_status(result.status) != "completed":
            continue
        if result.tool_name == "browser_extract_items":
            if _browser_item_payload_has_substantive_evidence(result.output):
                return True
            continue
        if result.tool_name == "browser_extract_text":
            if _browser_extract_text_has_substantive_evidence(result.output):
                return True
            continue
        if result.tool_name in {"browser_extract_detail", "browser_run_js", "web_fetch"}:
            return True
    return False


def _has_completed_browser_form_action_before(
    tool_results: Iterable[ToolResult] | None,
    *,
    before_index: int,
) -> bool:
    for index, result in enumerate(tool_results or ()):
        if index >= before_index:
            break
        if result.tool_name in _BROWSER_FORM_ACTION_TOOLS and normalize_tool_status(result.status) == "completed":
            return True
    return False


def _active_browser_form_workflow_is_unfinished(tool_results: Iterable[ToolResult] | None) -> bool:
    failure_index = _latest_unverified_browser_page_state_index(tool_results)
    if failure_index is None:
        return False
    if not _has_completed_browser_form_action_before(tool_results, before_index=failure_index):
        return False
    return not _browser_page_state_evidence_after_failure(tool_results, failure_index=failure_index)


def _completed_browser_form_action_attempted(tool_results: Iterable[ToolResult] | None) -> bool:
    return any(
        str(getattr(result, "tool_name", "") or "") in _BROWSER_FORM_ACTION_TOOLS
        and normalize_tool_status(getattr(result, "status", None)) == "completed"
        for result in tool_results or ()
    )


def _browser_active_workflow_reset_guard_result(
    invocation: ToolInvocation,
    tool_results: Iterable[ToolResult] | None,
) -> ToolResult | None:
    if invocation.tool_name not in _BROWSER_ACTIVE_WORKFLOW_RESET_TOOLS:
        return None
    if not _active_browser_form_workflow_is_unfinished(tool_results):
        return None
    return ToolResult(
        invocation_id=invocation.invocation_id,
        tool_name=invocation.tool_name,
        status="failed",
        output={
            "reason": "active_browser_workflow_preserved",
            "message": (
                "The current browser page has an unfinished form workflow. "
                "Do not close or reset it yet; inspect the current page and continue from the existing controls."
            ),
            "next_tools": [
                "browser_extract_detail",
                "browser_run_js",
                "browser_snapshot",
                "browser_click_id",
                "browser_type_id",
                "browser_select_combobox",
                "browser_wait_for",
            ],
            "suppress_activity": True,
        },
        error=(
            "Browser close skipped because a prior form action succeeded and the current "
            "page-state/result verification has not completed. Continue on the existing browser page."
        ),
    )


def _filtered_scope_result(
    scope_result: ToolResult,
    *,
    unavailable_tool_names: Iterable[str],
    retired_read_tool_names: Iterable[str] = (),
) -> ToolResult:
    blocked = {str(name or "").strip() for name in unavailable_tool_names if str(name or "").strip()}
    if not blocked or not isinstance(scope_result.output, dict):
        return scope_result
    output = dict(scope_result.output)
    changed = False
    for key in ("available_tools", "required_tool_names", "selected_tool_names"):
        raw_tools = output.get(key)
        if not isinstance(raw_tools, list):
            continue
        filtered = [tool for tool in raw_tools if str(tool or "").strip() not in blocked]
        if filtered != raw_tools:
            output[key] = filtered
            changed = True
    retired_reads = blocked.intersection(retired_read_tool_names) | set(
        output.get("retired_preparatory_read_tools") or ()
    )
    if retired_reads:
        output["retired_preparatory_read_tools"] = sorted(retired_reads)
        for key in ("unavailable_tools", "unavailable_required_tool_names"):
            if key in output:
                output[key] = sorted(set(output[key] or ()) - retired_reads)
        changed = True
    unavailable = blocked - retired_reads
    if unavailable:
        output["unavailable_tools"] = sorted(set(output.get("unavailable_tools") or ()) | unavailable)
        requested = set(output.get("requested_required_tool_names") or ())
        output["unavailable_required_tool_names"] = sorted(
            set(output.get("unavailable_required_tool_names") or ()) | (requested & unavailable)
        )
        if not output.get("available_tools"):
            output["message"] = (
                "The requested tools are unavailable for this request. Reopening scope does not repair them. "
                "Use an available alternative or report the retained failure; do not repeat failed calls."
            )
        changed = True
    if not changed:
        return scope_result
    return ToolResult(
        invocation_id=scope_result.invocation_id,
        tool_name=scope_result.tool_name,
        status=scope_result.status,
        output=output,
        error=scope_result.error,
    )
