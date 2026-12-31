"""Prepare the exact invocation and reviewed files that an approval authorizes."""

from __future__ import annotations

import logging
from dataclasses import replace
from typing import Any, Iterable, Mapping

from nullion.approval_context import (
    FLOW_TRIGGER_CONTEXT_KEY,
    build_trigger_flow_context,
)
from nullion.approvals import ApprovalStatus, create_approval_request
from nullion.redaction import redact_value
from nullion.reviewed_arguments import (
    requested_arguments,
    reviewed_arguments_context,
    same_requested_arguments,
    same_reviewed_arguments,
)
from nullion.tools import ToolInvocation, ToolResult, normalize_tool_status

logger = logging.getLogger(__name__)


_GENERIC_ACCOUNT_WRITE_CAPABILITY_TAGS = frozenset(
    {
        "account",
        "account_access",
        "account_write",
        "connector",
        "mutation",
        "write",
    }
)


def _store_supports_approval_persistence(store: object | None) -> bool:
    if store is None:
        return False
    return all(
        callable(getattr(store, method_name, None))
        for method_name in ("get_approval_request", "add_approval_request", "add_suspended_turn")
    )


def _resolve_runtime_store(*, policy_store, approval_store):
    if policy_store is not None and approval_store is not None and policy_store is not approval_store:
        if _store_supports_approval_persistence(policy_store):
            return policy_store
        if _store_supports_approval_persistence(approval_store):
            return approval_store
        return None
    return policy_store if policy_store is not None else approval_store


def _workspace_id_for_principal(principal_id: str | None) -> str:
    try:
        from nullion.connections import workspace_id_for_principal

        return workspace_id_for_principal(principal_id)
    except Exception:
        return "workspace_admin"


def _approval_subject(invocation, tool_registry, result_output):
    outer_spec = _tool_spec_for_name(tool_registry, invocation.tool_name)
    delegated = result_output.get("delegated_approval")
    if (
        isinstance(delegated, Mapping)
        and isinstance(delegated.get("tool_name"), str)
        and isinstance(delegated.get("tool_arguments"), dict)
    ):
        delegated_name = delegated["tool_name"]
        if delegated_name != invocation.tool_name and delegated_name in (
            getattr(outer_spec, "delegated_tools", ()) or ()
        ):
            return replace(invocation, tool_name=delegated_name, arguments=dict(delegated["tool_arguments"]))
    return invocation


def _reviewed_invocation(store, invocation: ToolInvocation, output: Mapping[str, Any]) -> ToolInvocation:
    """The version the executor reviewed. The original request can lack settings that policy added."""
    reviewed = output.get("tool_arguments")
    if (
        invocation.tool_name == "terminal_exec"
        and output.get("approval_id")
        and output.get("tool_name") == invocation.tool_name
        and isinstance(reviewed, Mapping)
        and requested_arguments(invocation.tool_name, reviewed)
        == redact_value(requested_arguments(invocation.tool_name, invocation.arguments))
    ):
        # Policy can change after the review, so prefer the setting that was reviewed.
        requested = requested_arguments(invocation.tool_name, invocation.arguments)
        settings = {key: value for key, value in reviewed.items() if key not in requested}
        return replace(invocation, arguments={**requested, **settings})
    if invocation.tool_name != "terminal_exec" or not callable(getattr(store, "list_boundary_permits", None)):
        return invocation
    from nullion.runtime import effective_tool_invocation

    return effective_tool_invocation(store, invocation)


def _tool_approval_context_from_invocation(
    invocation: ToolInvocation,
    *,
    tool_registry: object | None,
    result_output: Mapping[str, Any],
) -> dict[str, object]:
    spec = _tool_spec_for_name(tool_registry, invocation.tool_name)
    context: dict[str, object] = {
        "workspace_id": _workspace_id_for_principal(invocation.principal_id),
        FLOW_TRIGGER_CONTEXT_KEY: dict(invocation.flow_context)
        if isinstance(invocation.flow_context, dict)
        else build_trigger_flow_context(
            principal_id=invocation.principal_id,
            invocation_id=invocation.invocation_id,
            capsule_id=invocation.capsule_id,
            flow_kind="tool_invocation",
        ),
        "tool_name": invocation.tool_name,
        "approval_invocation_id": invocation.invocation_id,
        "requires_approval": True,
        **reviewed_arguments_context(invocation.tool_name, invocation.arguments, salt=invocation.invocation_id),
    }
    if spec is not None:
        context.update(
            {
                "tool_description": str(getattr(spec, "description", "") or ""),
                "tool_risk_level": str(
                    getattr(getattr(spec, "risk_level", None), "value", getattr(spec, "risk_level", ""))
                ),
                "tool_side_effect_class": str(
                    getattr(
                        getattr(spec, "side_effect_class", None),
                        "value",
                        getattr(spec, "side_effect_class", ""),
                    )
                ),
                "requires_approval": bool(getattr(spec, "requires_approval", True)),
                "tool_permission_scope": str(getattr(spec, "permission_scope", "") or ""),
            }
        )
    if invocation.tool_name == "delete_cron":
        from nullion.crons import cron_deletion_target, get_cron

        job = get_cron(str(invocation.arguments.get("id") or ""))
        if job is not None and job.workspace_id == context["workspace_id"]:
            context["scheduler_target"] = cron_deletion_target(job)
    if invocation.tool_name == "email_send":
        try:
            from nullion.tools import _email_html_preview_path_for_invocation

            preview_path = _email_html_preview_path_for_invocation(invocation)
        except Exception:
            preview_path = None
        if preview_path:
            context["html_preview_path"] = preview_path
    adapter_context = {
        key: value
        for key, value in result_output.items()
        if key not in {"approval_id", "reason", "requires_approval"}
    }
    if adapter_context:
        context["adapter_approval_context"] = redact_value(adapter_context)
    return context


def _boundary_approval_context_from_result(
    invocation: ToolInvocation,
    *,
    result_output: Mapping[str, Any],
) -> dict[str, object] | None:
    target = result_output.get("target")
    boundary_kind = result_output.get("boundary_kind")
    if not isinstance(target, str) or not target.strip():
        return None
    if not isinstance(boundary_kind, str) or not boundary_kind.strip():
        return None
    context = {key: redact_value(value) for key, value in result_output.items() if key not in {"approval_id"}}
    context.setdefault("tool_name", invocation.tool_name)
    context.setdefault("operation", invocation.tool_name)
    context["approval_invocation_id"] = invocation.invocation_id
    context["workspace_id"] = _workspace_id_for_principal(invocation.principal_id)
    context.setdefault(
        FLOW_TRIGGER_CONTEXT_KEY,
        dict(invocation.flow_context)
        if isinstance(invocation.flow_context, dict)
        else build_trigger_flow_context(
            principal_id=invocation.principal_id,
            invocation_id=invocation.invocation_id,
            capsule_id=invocation.capsule_id,
            flow_kind="boundary_policy",
        ),
    )
    return context


def _requires_approval(result: ToolResult) -> bool:
    data = result.output if isinstance(result.output, Mapping) else {}
    return normalize_tool_status(result.status) in {
        "denied",
        "approval_required",
        "requires_approval",
        "suspended",
    } and (data.get("reason") == "approval_required" or data.get("requires_approval") is True)


def _ensure_runtime_approval_for_required_result(
    runtime_store: object | None,
    *,
    invocation: ToolInvocation,
    result: ToolResult,
    tool_registry: object | None,
) -> str | None:
    output = result.output if isinstance(result.output, Mapping) else {}
    if runtime_store is None or not _requires_approval(result):
        return None
    get_approval = getattr(runtime_store, "get_approval_request", None)
    add_approval = getattr(runtime_store, "add_approval_request", None)
    if not callable(get_approval) or not callable(add_approval):
        return None
    from nullion.tools import pending_approval_owned_by, pending_tool_approval_matches

    approval_id = output.get("approval_id") if isinstance(output.get("approval_id"), str) else None
    subject = _approval_subject(invocation, tool_registry, output)
    nested = subject is not invocation
    subject = _reviewed_invocation(runtime_store, subject, output)
    boundary = _boundary_approval_context_from_result(subject, result_output=output)
    context = boundary or _tool_approval_context_from_invocation(
        subject,
        tool_registry=tool_registry,
        result_output=output,
    )
    if nested:
        context["delegated_resume"] = {
            "tool_name": invocation.tool_name,
            **reviewed_arguments_context(invocation.tool_name, invocation.arguments, salt=invocation.invocation_id),
            "invocation_id": invocation.invocation_id,
        }
    files = getattr(subject, "reviewed_email_files", None)
    if (
        subject.tool_name == "email_send"
        and files is None
        and isinstance(output.get("reviewed_email_files"), dict)
    ):
        files = output["reviewed_email_files"]
    if files is not None:
        context["reviewed_email_files"] = files
    target = str(boundary["target"]) if boundary else subject.tool_name
    action = "allow_boundary" if boundary else "use_tool"
    try:
        if approval_id:
            existing = get_approval(approval_id)
            candidates = [existing] if existing is not None else []
        else:
            candidates = reversed(list(getattr(runtime_store, "list_approval_requests", list)()))
    except Exception:
        # A read failure does not prove that a supplied ID is unclaimed.
        logger.warning("Could not resolve pending approval", exc_info=True)
        return None
    for existing in candidates:
        stored = existing.context if isinstance(getattr(existing, "context", None), Mapping) else {}
        if getattr(existing, "action", None) != action:
            continue
        if boundary:
            if (
                not pending_approval_owned_by(existing, subject, store=runtime_store)
                or stored.get("target", existing.resource) != target
                or stored.get("boundary_kind", boundary["boundary_kind"]) != boundary["boundary_kind"]
            ):
                continue
        elif not pending_tool_approval_matches(
            existing, subject, reviewed_email_files=files, store=runtime_store, executor_matched=approval_id is not None
        ):
            continue
        if stored.get("delegated_resume") and stored["delegated_resume"] != context.get("delegated_resume"):
            continue
        # Never replace a prior draft, trigger, or file binding with a later call.
        # Only add missing presentation and wrapper-resume metadata.
        additions = {
            key: value
            for key, value in context.items()
            if key not in stored
            and key
            in {
                "approval_invocation_id",
                "tool_description",
                "tool_risk_level",
                "tool_side_effect_class",
                "tool_permission_scope",
                "scheduler_target",
                "html_preview_path",
                "delegated_resume",
                FLOW_TRIGGER_CONTEXT_KEY,
            }
        }
        if additions:
            try:
                add_approval(replace(existing, context={**stored, **additions}))
            except Exception:
                logger.warning("Could not supplement approval metadata", exc_info=True)
                if "delegated_resume" in additions:
                    return None
        return existing.approval_id
    if approval_id and candidates:
        return None
    approval = create_approval_request(
        requested_by=subject.principal_id,
        action=action,
        resource=target,
        context=context,
        **({"request_kind": "boundary_policy"} if boundary else {}),
    )
    if approval_id:
        approval = replace(approval, approval_id=approval_id)
    try:
        add_approval(approval)
    except Exception:
        logger.debug(
            "Could not materialize missing approval request %s", approval_id or approval.approval_id, exc_info=True
        )
        return None
    return approval.approval_id


def capture_delegated_approval(store, registry, invocation, result):
    """Bind the actual scoped invocation before callbacks can observe a pause."""
    flow = invocation.flow_context or {}
    if (
        not flow.get("delegated_task_id")
        or not _requires_approval(result)
        or not _store_supports_approval_persistence(store)
    ):
        return
    from datetime import UTC, datetime
    from nullion.agent_turn.state import _serialize_pending_tool_calls
    from nullion.suspended_turns import SuspendedTurn

    key = _ensure_runtime_approval_for_required_result(
        store, invocation=invocation, result=result, tool_registry=registry
    )
    if not key:
        raise RuntimeError("Could not bind approval to this task.")
    result.output = {**result.output, "requires_approval": True, "approval_id": key}
    metadata = {
        invocation.invocation_id: {
            "tool_use_id": invocation.invocation_id,
            "arguments": dict(invocation.arguments),
        }
    }
    store.add_suspended_turn(
        SuspendedTurn(
            key,
            flow["conversation_id"],
            None,
            flow["original_user_message"],
            None,
            None,
            datetime.now(UTC),
            pending_tool_calls=_serialize_pending_tool_calls([result], metadata),
            task_id=flow["delegated_task_id"],
            group_id=flow["delegated_group_id"],
        )
    )


def delegated_pauses(store, owner, rows):
    """Only a task's own exact checkpoints can participate in its native batch."""
    from nullion.execution_outcome import latest_invocation_receipts

    for row in latest_invocation_receipts(rows):
        output = row.get("output")
        key = output.get("approval_id") if isinstance(output, dict) else None
        if not key or not output.get("requires_approval") or row.get("recovered_by"):
            continue
        held = store.get_suspended_turn(key)
        if (
            held
            and held.task_id == owner.task_id
            and held.group_id == owner.group_id
            and held.conversation_id == owner.conversation_id
        ):
            yield held


def delegated_action_ids(suspension):
    """Only checkpointed successes and the selected action can yield receipts."""
    if not suspension:
        return {}
    return {
        (row["tool_name"], row["invocation_id"]): key
        for row in suspension.pending_tool_calls or ()
        if row.get("tool_name")
        and row.get("invocation_id")
        and (
            key := (
                row.get("executed_approval_id")
                if row.get("status") == "completed"
                else (row.get("output") or {}).get("approval_id")
            )
        )
        and (row.get("status") == "completed" or key == suspension.approval_id)
    }


def delegated_pause_rows(store, held, receipts, previous):
    """Join native sibling pauses once, after all concurrent calls settle."""
    from nullion.agent_turn.state import _serialize_pending_tool_calls
    from nullion.code_mode_sessions import checkpoint_reference
    from nullion.execution_outcome import latest_invocation_receipts

    rows = held.pending_tool_calls if held else None
    if not rows or not receipts:
        return rows
    # Code Mode already owns its ordered journal and session ID. Attach
    # successful approval IDs to that journal without rebuilding its arguments.
    journal = checkpoint_reference(rows)
    settled = (
        [dict(row) for row in rows]
        if journal
        else latest_invocation_receipts(_serialize_pending_tool_calls(receipts))
    )
    # Only the argument record saved by the original tool adapter is authoritative.
    exact = {
        (paused.approval_id, row["tool_name"], row["invocation_id"]): row
        for paused in (() if journal else delegated_pauses(store, held, settled))
        for row in paused.pending_tool_calls or ()
        if (row.get("output") or {}).get("approval_id") == paused.approval_id
        and row.get("tool_name")
        and row.get("invocation_id")
        and isinstance(row.get("arguments"), dict)
    }
    actions = delegated_action_ids(previous)
    for row in settled:
        if row["status"] == "completed":
            if action := actions.get((row["tool_name"], row["invocation_id"])):
                row["executed_approval_id"] = action
            continue
        output = row.get("output")
        if (
            not journal
            and isinstance(output, dict)
            and output.get("requires_approval")
            and not row.get("recovered_by")
        ):
            identity = (output.get("approval_id"), row["tool_name"], row["invocation_id"])
            if identity not in exact:
                raise ValueError("The original approval for this task is unavailable.")
            row.update(exact[identity])
    return settled


def _tool_spec_for_name(tool_registry: object | None, tool_name: object) -> object | None:
    name = str(tool_name or "").strip()
    if not name or tool_registry is None:
        return None
    get_spec = getattr(tool_registry, "get_spec", None)
    if not callable(get_spec):
        return None
    try:
        return get_spec(name)
    except Exception:
        return None


def _tool_spec_side_effect_value(spec: object | None) -> str:
    side_effect = getattr(spec, "side_effect_class", None)
    value = getattr(side_effect, "value", side_effect)
    return str(value or "").strip().lower()


def _tool_spec_requires_approval(spec: object | None) -> bool:
    return bool(getattr(spec, "requires_approval", False))


def _account_write_domain_tags_for_spec(spec: object | None) -> frozenset[str]:
    if _tool_spec_side_effect_value(spec) != "account_write":
        return frozenset()
    tags = {
        str(tag or "").strip().lower()
        for tag in (getattr(spec, "capability_tags", ()) or ())
        if str(tag or "").strip()
    }
    return frozenset(tag for tag in tags if tag not in _GENERIC_ACCOUNT_WRITE_CAPABILITY_TAGS)


def _completed_account_write_tool_counts_for_domains(
    tool_results: Iterable[ToolResult],
    *,
    tool_registry: object | None,
    domain_tags: frozenset[str],
    excluded_tool_name: str,
) -> dict[str, int]:
    counts: dict[str, int] = {}
    if not domain_tags:
        return counts
    for result in tool_results or ():
        if normalize_tool_status(getattr(result, "status", None)) != "completed":
            continue
        tool_name = str(getattr(result, "tool_name", "") or "").strip()
        if not tool_name or tool_name == excluded_tool_name:
            continue
        spec = _tool_spec_for_name(tool_registry, tool_name)
        result_domains = _account_write_domain_tags_for_spec(spec)
        if not result_domains.intersection(domain_tags):
            continue
        counts[tool_name] = counts.get(tool_name, 0) + 1
    return counts


def _tool_action_label(tool_name: object) -> str:
    return str(tool_name or "tool").strip().replace("_", " ") or "tool"


def _same_domain_mixed_account_write_guard_text(
    *,
    blocked_tool_name: str,
    completed_counts: Mapping[str, int],
) -> str:
    completed_parts = [
        f"{_tool_action_label(tool_name)} x{count}" if count > 1 else _tool_action_label(tool_name)
        for tool_name, count in completed_counts.items()
    ]
    completed_text = ", ".join(completed_parts) if completed_parts else "the previous account write"
    return (
        f"Done: completed {completed_text}. "
        f"I stopped before a separate {_tool_action_label(blocked_tool_name)} action because it needs "
        "a new explicit request after those writes."
    )


def _calendar_mix_always_allowed(
    invocation: ToolInvocation,
    completed_tools: Iterable[str],
    *,
    tool_registry: object | None,
    tool_results: Iterable[ToolResult],
    policy_store: object | None,
) -> bool:
    """Whether standing permissions cover this calendar change and every different one before it."""
    from nullion.approvals import CALENDAR_CHANGE_TOOLS, is_calendar_change_approval
    from nullion.tools import ToolExecutor, _tool_blocked_for_principal

    earlier = set(completed_tools)
    tools = {invocation.tool_name, *earlier}
    if policy_store is None or not tools <= CALENDAR_CHANGE_TOOLS:
        return False
    # An Allow once change stays a one-off, even if its tool is always allowed later.
    allowed_once = {
        (approval.context or {}).get("approval_invocation_id")
        for approval in policy_store.list_approval_requests()
        if is_calendar_change_approval(approval) and (approval.context or {}).get("decision_mode") == "once"
    }
    if any(result.tool_name in earlier and result.invocation_id in allowed_once for result in tool_results):
        return False
    executor = ToolExecutor(store=policy_store, registry=tool_registry)
    return all(
        not _tool_blocked_for_principal(invocation.principal_id, name)
        and executor._has_active_grant(
            principal_id=invocation.principal_id, permissions=(f"tool:{name}", f"tool.{name}", name)
        )
        for name in tools
    )


def _same_domain_mixed_account_write_guard_result(
    invocation: ToolInvocation,
    *,
    tool_registry: object | None,
    tool_results: Iterable[ToolResult],
    policy_store: object | None = None,
) -> ToolResult | None:
    spec = _tool_spec_for_name(tool_registry, invocation.tool_name)
    if not _tool_spec_requires_approval(spec):
        return None
    current_domains = _account_write_domain_tags_for_spec(spec)
    if not current_domains:
        return None
    completed_counts = _completed_account_write_tool_counts_for_domains(
        tool_results,
        tool_registry=tool_registry,
        domain_tags=current_domains,
        excluded_tool_name=invocation.tool_name,
    )
    if not completed_counts:
        return None
    if _calendar_mix_always_allowed(
        invocation,
        completed_counts,
        tool_registry=tool_registry,
        tool_results=tool_results,
        policy_store=policy_store,
    ):
        return None
    final_text = _same_domain_mixed_account_write_guard_text(
        blocked_tool_name=invocation.tool_name,
        completed_counts=completed_counts,
    )
    return ToolResult(
        invocation_id=invocation.invocation_id,
        tool_name=invocation.tool_name,
        status="blocked",
        output={
            "reason": "same_domain_mixed_account_write_after_completed_write",
            "blocked_tool_name": invocation.tool_name,
            "blocked_domain_tags": sorted(current_domains),
            "completed_account_write_tools": dict(completed_counts),
            "final_text": final_text,
            "message": final_text,
        },
        error="Blocked speculative account-write action after completed account writes in the same domain.",
    )


def _restore_suspended_receipts(state, rows, selected_approval_id):
    """Recover completed work and only those invocation IDs bound to an approved action."""
    from nullion.approvals import requires_exact_tool_review
    from nullion.execution_outcome import stored_tool_results
    from nullion.agent_turn.policy import _tool_invocation_signature
    from nullion.workflow_reasoning import durable_action_receipt

    pending_tool_receipts = state["pending_tool_receipts"] = {}
    pending_approval_invocations = state["pending_approval_invocations"] = {}
    retained_results = state["tool_results"]
    invocation_metadata = state["invocation_metadata"]
    runtime_store = state.get("runtime_store")
    principal_id = state["principal_id"]
    conversation_id = state["conversation_id"]
    report_selection = None
    known = {r.invocation_id for r in retained_results}
    from nullion.execution_outcome import latest_invocation_receipts

    pending = latest_invocation_receipts(item for item in rows or () if isinstance(item, dict))
    for item, result in zip(pending, stored_tool_results(pending), strict=True):
        status = normalize_tool_status(result.status)
        if status not in {"completed", "failed", "denied"}:
            continue
        if status != result.status:
            result = replace(result, status=status)
        if result.invocation_id not in known:
            known.add(result.invocation_id)
            retained_results.append(result)
        identity = item.get("tool_use_id")
        arguments = item.get("arguments")
        if not isinstance(identity, str) or not isinstance(arguments, dict):
            continue
        previous_metadata = invocation_metadata.get(result.invocation_id) or {}
        preparation = item.get("observation_preparation")
        invocation_metadata[result.invocation_id] = {
            **previous_metadata,
            "tool_use_id": identity,
            "arguments": arguments,
            **({"model_iteration": item["model_iteration"]} if type(item.get("model_iteration")) is int else {}),
            **({"observation_preparation": preparation} if isinstance(preparation, dict) else {}),
            "reused_tool_use_ids": [
                value for value in item.get("reused_tool_use_ids", ()) if isinstance(value, str)
            ]
            if isinstance(item.get("reused_tool_use_ids"), (list, tuple))
            else [],
        }
        # A different provider call ID after resuming does not authorize a
        # second dispatch. Only receipt-backed actions from this step qualify.
        spec = _tool_spec_for_name(state.get("tool_registry"), result.tool_name)
        if durable_action_receipt(spec, result):
            signature = _tool_invocation_signature(tool_name=result.tool_name, tool_input=arguments)
            state.setdefault("completed_action_results", {})[signature] = result
        if result.status == "completed":
            pending_tool_receipts[identity] = {
                "tool_name": result.tool_name,
                "arguments": arguments,
                "result": result,
            }
            continue
        if (
            result.status != "denied"
            or result.output.get("requires_approval") is not True
            or runtime_store is None
        ):
            continue
        approval_id = result.output.get("approval_id")
        approval = runtime_store.get_approval_request(approval_id) if isinstance(approval_id, str) else None
        flow = state.get("tool_flow_context") or {}
        owner_keys = ("mission_id", "mission_step_id", "delegated_group_id", "delegated_task_id")
        owned_selection = bool(
            (flow.get("mission_id") or flow.get("delegated_task_id")) and selected_approval_id == approval_id
        )
        if (
            approval is not None
            and (owned_selection or requires_exact_tool_review(approval))
            and approval.status is ApprovalStatus.APPROVED
            and approval.requested_by == principal_id
        ):
            context = approval.context or {}
            delegated = context.get("delegated_resume")
            native_matches = (
                approval.resource == result.tool_name
                and context.get("approval_invocation_id") == result.invocation_id
            )
            wrapper_matches = (
                isinstance(delegated, dict)
                and delegated.get("tool_name") == result.tool_name
                and delegated.get("invocation_id") == result.invocation_id
                and same_reviewed_arguments(delegated, result.tool_name, arguments)
            )
            same_request = same_requested_arguments(context, result.tool_name, arguments)
            trigger = context.get(FLOW_TRIGGER_CONTEXT_KEY) or {}
            if owned_selection and any(trigger.get(k) != flow.get(k) for k in owner_keys):
                continue
            boundary_matches = (
                owned_selection
                and approval.action == "allow_boundary"
                and context.get("approval_invocation_id") == result.invocation_id
                and context.get("tool_name") == result.tool_name
            )
            if native_matches or wrapper_matches or boundary_matches:
                pending_approval_invocations[identity] = {
                    "tool_name": result.tool_name,
                    "arguments": arguments,
                    "invocation_id": result.invocation_id,
                    "approval_id": approval_id,
                    "exact_arguments": wrapper_matches or same_request,
                }
                if selected_approval_id != approval_id:
                    continue
                from nullion.approval_resume import scheduled_report_flow

                exact = wrapper_matches or same_request
                if flow.get("delegated_task_id") and trigger.get("conversation_id") != conversation_id:
                    continue
                if owned_selection and boundary_matches and "tool_arguments" not in context:
                    exact = True
                if exact and (
                    owned_selection or native_matches and scheduled_report_flow(approval, conversation_id)
                ):
                    # Only the owner-bound selected call is executable. Other
                    # calls in the saved transcript are context, not consent.
                    report_selection = {
                        "type": "tool_use",
                        "id": identity,
                        "name": result.tool_name,
                        "input": arguments,
                    }

    return report_selection


def _restore_approved_selection(initial_state, report_selection, approval_session_id, selected_approval_id):
    from nullion.agent_turn.selection import _approved_selection_messages
    from nullion.agent_turn.state import TurnResult
    from nullion.code_mode_sessions import CodeModeSessionMissing, SessionJournal

    runtime_store = initial_state.get("runtime_store")
    principal_id = initial_state["principal_id"]
    cleanup_scope = initial_state["cleanup_scope"]

    def failed_restore(reason: str, message: str):
        # A failed restore executed no tools. Earlier receipts still
        # belong to the original turn, never to this delivery.
        return TurnResult(
            cleanup_scope,
            message,
            response_fulfilled=False,
            completion_failure_reply=message,
            approval_checkpoint_error=reason,
        )

    selection = report_selection
    if selected_approval_id and not approval_session_id and selection is None:
        failure_text = "I couldn’t restore the reviewed report. No new action was run."
        return failed_restore("invalid", failure_text)
    if approval_session_id:
        failure_text = "I couldn’t resume the saved program for this approval. No new action was run."
        try:
            saved = SessionJournal(initial_state).read(approval_session_id)
        except CodeModeSessionMissing:
            return failed_restore("missing", failure_text)
        except (ValueError, KeyError, TypeError):
            saved = {}
        approved = (
            runtime_store.get_approval_request(saved.get("approval_id"))
            if runtime_store and saved.get("approval_id")
            else None
        )
        selection = saved.get("selected")
        if (
            saved.get("phase") != "approval"
            or not isinstance(selection, dict)
            or not selection.get("id")
            or approved is None
            or approved.status is not ApprovalStatus.APPROVED
            or approved.requested_by != principal_id
            or selected_approval_id
            and approved.approval_id != selected_approval_id
        ):
            return failed_restore("invalid", failure_text)
        # History can shorten programs. Resume the journal's selection
        # only after checking the exact owner and reviewed approval.
        initial_state["resumed_program_approval_id"] = approved.approval_id
    if selection is not None:
        initial_state["initial_tool_content"] = [selection]
        initial_state["messages"] = _approved_selection_messages(initial_state, selection)
    return None
