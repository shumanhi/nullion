"""Complete verified native actions without another model request."""

from __future__ import annotations

from nullion.agent_turn.artifacts import _turn_has_artifact_delivery_contract
from nullion.agent_turn.completion import _complete_agent_turn
from nullion.agent_turn.destinations import _same_read_approval_denial
from nullion.agent_turn.listings import _bind_listing_outcomes, _listing_reply_text
from nullion.agent_turn.policy import (
    _completed_tool_names,
    _scope_required_tool_names,
    _state_is_scheduled_task_run,
)
from nullion.agent_turn.receipts import (
    _deferred_background_tool_completion_text,
    _manual_cron_has_foreground_scope,
    _manual_cron_has_foreground_work,
)
from nullion.agent_turn.state import _agent_turn_was_cancelled
from nullion.source_selection import pending_source_resolution, pending_source_selection


def _complete_verified_manual_cron_handoff(state, checkpoint, new_results):
    """Close the foreground request after all its required work has proof."""
    from nullion.request_outcomes import accepted_manual_cron_handoff, satisfied

    if (
        checkpoint is None
        or not checkpoint.outcomes
        or not satisfied(checkpoint.outcomes)
        or _agent_turn_was_cancelled(state)
        or (state.get("response_presentation") or {}).get("needs_input")
        or _state_is_scheduled_task_run(state)
    ):
        return None
    required = [row for row in checkpoint.outcomes.values() if row["required"]]
    actions = [row for row in required if row["kind"] == "action"]
    if len(actions) != 1 or any(
        row["kind"] not in {"action", "scheduled_delivery", "schedule_disabled"} for row in required
    ):
        return None
    results = state.get("tool_results") or ()
    receipt = accepted_manual_cron_handoff(results)
    if (
        receipt is None
        or receipt not in new_results
        or not actions[0]["evidence"]
        or any(ref["invocation_id"] != receipt.invocation_id for ref in actions[0]["evidence"])
        or _manual_cron_has_foreground_work(receipt, results, state.get("invocation_metadata") or {})
        or _manual_cron_has_foreground_scope(results)
        or _scope_required_tool_names(state["tool_registry"], results) - _completed_tool_names(results)
        or pending_source_selection(results)
        or pending_source_resolution(results)
    ):
        return None
    return _complete_agent_turn(
        {**state, "workflow_checkpoint": checkpoint},
        final_text=_deferred_background_tool_completion_text(receipt),
        response_fulfilled=True,
        preparation_applied=True,
        native_confirmation_only=True,
    )


def _complete_verified_cron_edit(state, checkpoint, new_results):
    """Close a standalone saved-schedule edit from its committed native receipt."""
    from nullion.request_outcomes import apply_scope, cron_receipt_fields
    from nullion.response_sanitizer import _format_action_receipt

    if (
        checkpoint is None
        or state.get("artifacts")
        or _state_is_scheduled_task_run(state)
        or _agent_turn_was_cancelled(state)
        or (state.get("response_presentation") or {}).get("needs_input")
        or _turn_has_artifact_delivery_contract(state)
    ):
        return None
    required = [(key, row) for key, row in checkpoint.outcomes.items() if row["required"]]
    if len(required) != 1 or required[0][1]["kind"] != "action":
        return None
    expected = required[0][1].get("cron_write")
    if not expected or required[0][1].get("new_jobs", 1) > 1:
        return None
    results = state.get("tool_results") or ()
    scope = next(
        (
            row.output
            for row in reversed(results)
            if row.tool_name == "request_tool_scope" and row.status == "completed"
        ),
        {},
    )
    if (
        scope.get("scheduler_action") != "mutate"
        or _manual_cron_has_foreground_scope(results)
        or pending_source_selection(results)
        or pending_source_resolution(results)
    ):
        return None
    edits = [row for row in results if row.tool_name not in {"request_tool_scope", "list_crons"}]
    if len(edits) != 1:
        return None
    receipt = edits[0]
    output = receipt.output
    if (
        receipt not in new_results
        or receipt.tool_name not in {"create_cron", "update_cron"}
        or receipt.status != "completed"
        or receipt.error
        or not output.get("workspace_id")
        or (output.get("enabled") and not output.get("next_run"))
        or receipt.tool_name not in (tools := _scope_required_tool_names(state["tool_registry"], results))
        or tools - _completed_tool_names(results)
    ):
        return None
    confirmation = _format_action_receipt(output)
    if not confirmation:
        return None
    try:
        checkpoint.outcomes = apply_scope(
            checkpoint.outcomes,
            {
                "outcome_updates": [
                    {
                        "id": required[0][0],
                        "status": "verified",
                        "evidence": [
                            {
                                "invocation_id": receipt.invocation_id,
                                "json_pointer": "/action_receipt/object_id",
                                "value": output["id"],
                            },
                            *(
                                {"invocation_id": receipt.invocation_id, "json_pointer": f"/{key}", "value": value}
                                for key, value in cron_receipt_fields(expected, output).items()
                            ),
                        ],
                    }
                ]
            },
            results,
            registry=state["tool_registry"],
        )
    except (ValueError, TypeError, KeyError, IndexError):
        return None
    return _complete_agent_turn(
        {**state, "workflow_checkpoint": checkpoint},
        final_text=confirmation,
        response_fulfilled=True,
        preparation_applied=True,
        native_confirmation_only=True,
    )


def _tracker_confirmation_results(results, missing, required):
    from nullion.agent_turn.policy import _filtered_scope_result
    from nullion.turn_context_policy import TRACKER_PROBE_READERS

    if not missing:
        return results
    if not missing <= TRACKER_PROBE_READERS or not any(row["kind"] == "setup_preparation" for row in required):
        return None
    failed = {row.tool_name for row in results if row.status in {"failed", "denied"}}
    if not missing <= failed:
        return None
    # Project the existing retired-read contract only into this confirmation.
    # Keep the original receipts and selection for every other workflow.
    projected = []
    for row in results:
        if row.tool_name == "request_tool_scope" and row.status == "completed" and isinstance(row.output, dict):
            row = _filtered_scope_result(row, unavailable_tool_names=missing, retired_read_tool_names=missing)
            requested = row.output.get("requested_required_tool_names")
            if isinstance(requested, list):
                row.output["requested_required_tool_names"] = [name for name in requested if name not in missing]
        projected.append(row)
    return projected


def _complete_verified_tracker_setup(state, checkpoint):
    """Deliver a setup-only receipt before the model can reopen completed work."""
    from nullion.request_outcomes import _accepted_tracker_preparation, satisfied
    from nullion.response_sanitizer import _format_action_receipt

    results = state.get("tool_results") or ()
    if (
        checkpoint is None
        or not satisfied(checkpoint.outcomes)
        or _agent_turn_was_cancelled(state)
        or (state.get("response_presentation") or {}).get("needs_input")
        or state.get("artifacts")
        or _turn_has_artifact_delivery_contract(state)
        or _state_is_scheduled_task_run(state)
    ):
        return None
    required = [row for row in checkpoint.outcomes.values() if row["required"]]
    actions = [row for row in required if row["kind"] == "action"]
    if (
        len(actions) != 1
        or any(row["kind"] not in {"action", "setup_preparation"} for row in required)
    ):
        return None
    preparation = _accepted_tracker_preparation(results)
    if not preparation:
        return None
    invocation_id = preparation[0]["invocation_id"]
    if not actions[0]["evidence"] or any(ref["invocation_id"] != invocation_id for ref in actions[0]["evidence"]):
        return None
    if pending_source_selection(results) or pending_source_resolution(results):
        return None
    output = next(result.output for result in results if result.invocation_id == invocation_id)
    missing = _scope_required_tool_names(state["tool_registry"], results) - _completed_tool_names(results)
    results = _tracker_confirmation_results(results, missing, required)
    if results is None or not _scope_required_tool_names(state["tool_registry"], results) <= _completed_tool_names(results):
        return None
    confirmation = _format_action_receipt(output)
    if not confirmation:
        return None
    if output["state"] == "already_met":
        if not output.get("current_result"):
            return None
        confirmation = f"{output['current_result']}\n\n{confirmation}"
    return _complete_agent_turn(
        {**state, "workflow_checkpoint": checkpoint, "tool_results": results},
        final_text=confirmation,
        response_fulfilled=True,
        preparation_applied=True,
        native_confirmation_only=True,
    )


def _complete_native_read_presentation(state, checkpoint, *, recovery_reason=None, verified_findings=()):
    """Publish supported projections without reopening a completed read."""
    results = state.get("tool_results") or ()
    if (
        _state_is_scheduled_task_run(state)
        or not results
        or state.get("artifacts")
        or _agent_turn_was_cancelled(state)
        or (state.get("response_presentation") or {}).get("needs_input")
        or _turn_has_artifact_delivery_contract(state)
    ):
        return None
    scope = next(
        (
            row.output
            for row in reversed(results)
            if row.tool_name == "request_tool_scope" and row.status == "completed"
        ),
        {},
    )
    # A first-call weather receipt carries its own explicit whole-request
    # decision. A scope selection, additional operation, or requested outcome
    # takes precedence over this shortcut.
    decision = getattr(state["tool_registry"], "turn_tool_scope_decision", None)
    standalone = (
        len(results) == 1
        and results[0].tool_name == "weather_forecast"
        and isinstance(results[0].output, dict)
        and results[0].output.get("show_current_summary") is True
        and not (checkpoint and checkpoint.outcomes)
    )
    if (
        standalone
        and decision is not None
        and (
            getattr(decision, "tracking_mode", "unspecified") != "unspecified"
            or getattr(decision, "scheduler_action", "none") != "none"
            or (
                set(getattr(decision, "requested_tool_names", ()))
                | set(getattr(decision, "required_tool_names", ()))
            )
            - {"weather_forecast"}
            or any(
                getattr(decision, attr, None)
                for attr in (
                    "scheduler_effect_actions",
                    "source_artifact_delivery_requested",
                    "requested_artifact_extensions",
                    "required_embedded_media_extensions",
                    "connector_app_ids",
                    "allow_web_tools",
                    "research_questions",
                )
            )
        )
    ):
        return None
    direct = standalone or scope.get("direct_read_complete_request") is True
    if (not direct and recovery_reason is None) or any(
        scope.get(key)
        for key in (
            "source_selection_required",
            "source_resolution_required",
            "source_artifact_delivery_requested",
            "unavailable_required_tool_names",
            "unavailable_tools",
        )
    ):
        return None
    effects = set(scope.get("scheduler_effect_actions") or ())
    if scope.get("tracking_mode", "unspecified") != "unspecified" or effects - {"inspect"}:
        return None
    registry = state["tool_registry"]
    native = [
        row
        for row in results
        if row.status == "completed" and row.tool_name not in {"request_tool_scope", "code_mode"}
    ]
    if len(native) != 1:
        return None
    result = native[0]
    # A complete time window proves coverage. Only an explicit request for rows
    # skips agenda synthesis. Keep the native fallback for writer failure.
    if (
        result.tool_name == "calendar_list"
        and recovery_reason is None
        and scope.get("inline_source_table") is not True
        and result.output.get("results")
    ):
        return None
    approved_resume = (
        (state.get("invocation_metadata") or {}).get(result.invocation_id, {}).get("resumed_read_approval_id")
    )
    # A resumed read keeps its original denied receipt for audit. Only the
    # runtime-bound, granted invocation can supersede that specific denial.
    denials = [row for row in results if row.status != "completed"]
    if denials and (
        not approved_resume
        or len(denials) != 1
        or not _same_read_approval_denial(denials[0], result, approved_resume)
    ):
        return None
    selected = _scope_required_tool_names(registry, results)
    if (
        (selected or not standalone)
        and selected != {result.tool_name}
        or result.status != "completed"
        or result.error
        or any(
            (result.response_requirements or {}).get(key)
            for key in ("_retained_observation", "_native_reused_observation")
        )
        or pending_source_selection(results)
        or pending_source_resolution(results)
    ):
        return None
    try:
        spec = registry.get_spec(result.tool_name)
    except KeyError:
        return None
    projector = getattr(spec, "read_presentation", None)
    if getattr(spec.side_effect_class, "value", None) != "read" or projector is None:
        return None
    outcomes = checkpoint.outcomes if checkpoint is not None else {}
    required = {key: row for key, row in outcomes.items() if row["required"]}
    if any(row["kind"] != "fact" for row in required.values()) or (
        len(required) > 1 and recovery_reason != "citation"
    ):
        return None
    presentation = projector(result)
    if presentation is None or (presentation.requires_direct_scope and not direct):
        return None
    if recovery_reason == "citation" and not direct and not presentation.citation_partial_without_direct_scope:
        return None
    complete = direct and len(required) <= 1 and bool(presentation.complete_evidence)
    if not complete and recovery_reason is None:
        return None
    if complete and required:
        from nullion.live_tracking import json_pointer
        from nullion.request_outcomes import apply_scope

        refs = [
            {
                "invocation_id": result.invocation_id,
                "json_pointer": pointer,
                "value": json_pointer(result.output, pointer),
            }
            for pointer in presentation.complete_evidence
        ]
        checkpoint.outcomes = apply_scope(
            outcomes,
            {"outcome_updates": [{"id": next(iter(required)), "status": "verified", "evidence": refs}]},
            results,
            registry=registry,
        )
    text = presentation.retained_text or presentation.text if recovery_reason == "citation" else presentation.text
    if not complete and recovery_reason == "citation":
        from nullion.request_outcomes import incomplete_research_reply, pending

        additional_findings = [finding for finding in verified_findings if finding not in text]
        if additional_findings or (checkpoint is not None and pending(checkpoint.outcomes)):
            notes = incomplete_research_reply(
                checkpoint, additional_findings, unresolved_heading="What I couldn’t verify in the draft"
            )
            text = f"{text}\n\n{notes}"
    if not complete and recovery_reason == "timeout":
        text += "\n\nThe follow-up timed out. These are the results retrieved so far."
    return _complete_agent_turn(
        {
            **state,
            "workflow_checkpoint": checkpoint,
            "response_presentation": {
                **(state.get("response_presentation") or {}),
                "kind": "native_read_result",
                "fulfillment_satisfied": complete,
            },
        },
        final_text=text,
        response_fulfilled=complete,
        model_timed_out=not complete and recovery_reason == "timeout",
        preparation_applied=True,
        native_confirmation_only=True,
    )


def _complete_listing_selection(state, listing, selected=None):
    source, outcome_spec, limit, _, headings, _ = listing
    rows, requested_count = (
        selected
        if selected is not None
        else ([], (source[2].get("listing_selection") or {}).get("requested_count"))
    )
    if selected is None and not listing.optional:
        # A page with native headings can satisfy an explicit listing request
        # even if the provider failed. Optional selectors never imply intent.
        rows = sorted(headings.values())[: requested_count or limit]
    final_text = _listing_reply_text(source, rows)
    updated = (
        _bind_listing_outcomes(state, source, outcome_spec, rows)
        if rows and (requested_count is None or len(rows) == requested_count)
        else None
    )
    if updated is not None and outcome_spec[1]:
        state["workflow_checkpoint"].outcomes = updated
    if rows and updated is None:
        total = f" of {requested_count}" if requested_count else ""
        final_text += f"\n\nI could verify {len(rows)}{total} linked titles from this capture."
    return _complete_agent_turn(
        {
            **state,
            "response_presentation": {
                **(state.get("response_presentation") or {}),
                "kind": "source_listing",
                "fulfillment_satisfied": updated is not None,
                "native_source_listing": True,
            },
        },
        final_text=final_text,
        response_fulfilled=updated is not None,
        preparation_applied=True,
    )
