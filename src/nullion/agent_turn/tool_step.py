"""Schedule tool batches and feed their receipts back to the turn graph."""

from __future__ import annotations

import inspect
import json
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Mapping
from uuid import uuid4

from nullion.agent_turn.artifacts import (
    _ARTIFACT_PRODUCER_TOOLS,
    _artifact_verification_roots,
    _completed_required_artifact_paths_for_turn,
    _completed_required_artifact_reply,
    _required_attachment_extensions_from_turn_state,
    _required_embedded_media_extensions_from_turn_state,
    _scheduled_verified_report_paths,
)
from nullion.agent_turn.completion import (
    _cancelled_agent_turn_update,
    _complete_agent_turn,
    _finish_itemized_research,
)
from nullion.agent_turn.context import _conversation_visible_content
from nullion.agent_turn.destinations import (
    _planned_explicit_read_batches,
    _planned_initial_public_search,
    _planned_empty_comparison_source_read,
)
from nullion.agent_turn.discovery import (
    _blocked_itemized_search,
    _itemized_lookup_transition,
    _planned_itemized_fact_read,
)
from nullion.agent_turn.execution import _execute_agent_turn_tool_uses
from nullion.agent_turn.listings import _planned_native_listing
from nullion.agent_turn.native import (
    _complete_native_read_presentation,
    _complete_verified_cron_edit,
    _complete_verified_manual_cron_handoff,
    _complete_verified_tracker_setup,
)
from nullion.agent_turn.policy import (
    _unavailable_public_page,
    _completed_tool_names,
    _completion_review_original_request,
    _scope_required_tool_names,
    _state_is_scheduled_task_run,
)
from nullion.agent_turn.receipts import _bind_deferred_setup_action
from nullion.agent_turn.reports import _selected_artifact_tool_results
from nullion.agent_turn.selection import _select_turn_delivery_paths
from nullion.agent_turn.state import _agent_turn_was_cancelled, _AgentTurnGraphState
from nullion.agent_turn.telemetry import _notify_long_running_tool_loop
from nullion.artifacts import artifact_format_extension
from nullion.response_fulfillment_contract import evaluate_response_fulfillment
from nullion.search_coverage import browser_page_collection
from nullion.tools import ToolSideEffectClass, normalize_tool_status


def _resumed_program_receipt(state, new_results):
    """Complete only the exact authorized program's new native send."""
    approval_id = state.get("resumed_program_approval_id")
    if not approval_id or _agent_turn_was_cancelled(state):
        return None
    from nullion.approval_resume import scheduled_email_confirmation_receipt
    from nullion.chat_operator import _completed_email_send_summaries

    receipt = scheduled_email_confirmation_receipt(
        state["runtime_store"].get_approval_request(approval_id),
        conversation_id=state["conversation_id"],
        tool_results=state["tool_results"],
    )
    if receipt is None or not any(row is receipt for row in new_results):
        return None
    return _complete_agent_turn(
        {**state, "artifacts": []},
        final_text=_completed_email_send_summaries([receipt])[0],
        response_fulfilled=True,
        preparation_applied=True,
        native_confirmation_only=True,
    )


def _prepare_fresh_batch(state):
    messages = list(state.get("messages") or [])
    content = list(state.get("pending_tool_batch") or state.get("content") or [])
    source_choice = next(
        (
            block
            for block in content
            if isinstance(block, dict)
            and block.get("type") == "tool_use"
            and block.get("name") == "request_tool_scope"
            and isinstance(block.get("input"), dict)
            and block["input"].get("source_choice_requested") is True
        ),
        None,
    )
    if source_choice is not None:
        # An ask-first proposal owns this model batch. Keep its provider tool
        # pair intact and defer all competing calls until the next decision.
        content = [source_choice]
    from nullion.tool_batching import coalesce_independent_reads

    content, batch_plans = coalesce_independent_reads(
        content, state["tool_registry"], principal_id=state["principal_id"]
    )
    if batch_plans and state.get("runtime_store") is not None:
        state["runtime_store"].add_conversation_event(
            {
                "event_type": "conversation.tool_batch_plan",
                "conversation_id": state["conversation_id"],
                "created_at": datetime.now(UTC).isoformat(),
                "feed_visible": False,
                "plans": batch_plans,
            }
        )
    messages.append({"role": "assistant", "content": _conversation_visible_content(content)})
    return {**state, "messages": messages, "content": content, "pending_tool_batch": None}


def _agent_turn_tools_node(state: _AgentTurnGraphState) -> dict[str, object]:
    if _agent_turn_was_cancelled(state):
        return _cancelled_agent_turn_update(state)
    # An approved assistant message is already in the journal. Its IDs,
    # order and arguments must reach the executor without being coalesced.
    initial = state.get("initial_tool_content")
    updated_state = state if initial else _prepare_fresh_batch(state)
    messages = updated_state["messages"]
    start = len(state.get("tool_results") or ())
    update = _execute_agent_turn_tool_uses(updated_state, list(initial or updated_state["content"]))
    if initial:
        update.update(initial_tool_content=None, pending_tool_receipts={}, pending_approval_invocations={})
    update.setdefault("pending_tool_batch", None)
    update.setdefault("scheduler_selection_receipt", None)
    update.setdefault("invocation_metadata", dict(updated_state.get("invocation_metadata") or {}))
    if "undecided_parent_results" in updated_state:
        update.setdefault("undecided_parent_results", updated_state["undecided_parent_results"])
    update.setdefault("work_usage", dict(updated_state.get("work_usage") or {}))
    update.setdefault("completed_read_results", dict(updated_state.get("completed_read_results") or {}))
    update.setdefault(
        "completion_requirement_contract_cache",
        dict(updated_state.get("completion_requirement_contract_cache") or {}),
    )
    tool_results = list(update.get("tool_results") or state.get("tool_results") or [])
    if "result" in update or update.get("artifact_selection_pending") or update.get("pending_tool_batch"):
        # Terminal shortcuts already observed and finalized their checkpoint.
        return update
    candidate_state = {**state, **update, "tool_results": tool_results}
    from nullion.workflow_recovery import observe_state, persist_state

    workflow = observe_state(candidate_state)
    new_results = tool_results[start:]
    _bind_deferred_setup_action(candidate_state, workflow, tool_results)
    if not initial:
        _reconcile_artifacts(candidate_state, workflow, new_results, messages, update)
        step = _next_read_step(candidate_state, workflow, new_results)
        update.update(step)
        if step.get("pending_tool_batch") or "result" in step:
            return {**update, "workflow_checkpoint": workflow}
        candidate_state.update(step)
    terminal = (
        _complete_verified_tracker_setup(candidate_state, workflow)
        or _complete_verified_manual_cron_handoff(candidate_state, workflow, new_results)
        or _complete_verified_cron_edit(candidate_state, workflow, new_results)
        or _complete_native_read_presentation(candidate_state, workflow)
        or (initial and _resumed_program_receipt(candidate_state, new_results))
    )
    if terminal:
        return {**update, **terminal}
    if initial:
        if workflow is not None:
            update["workflow_checkpoint"] = workflow
            persist_state(candidate_state)
        return update

    return _continue_after_batch(state, candidate_state, update, workflow, messages, new_results)


def _reconcile_artifacts(candidate_state, workflow, new_results, messages, update):
    if (
        workflow is not None
        and not candidate_state.get("artifacts")
        and any(row.tool_name == "chat_history_search" and row.status == "completed" for row in new_results)
    ):
        if linked := _bind_linked_history_artifact(candidate_state, workflow):
            candidate_state["artifacts"] = update["artifacts"] = linked
            update["messages"] = [
                *(update.get("messages") or messages),
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "text",
                            "text": "The runtime matched and selected the original attachment from the linked turn. "
                            "It verified the original bytes. Keep the attachment and include the answer to any "
                            "separately requested facts in your reply. Use the saved native evidence when it "
                            "already answers them. The artifact outcome is already verified. Only submit outcome updates "
                            "for facts that still need verification. Do not regenerate or reread the file just to verify its identity.",
                        }
                    ],
                },
            ]
    if ready := _current_attachment_for_summary(candidate_state, workflow, new_results):
        update["messages"] = [
            *(update.get("messages") or messages),
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": "Runtime attachment candidate (current producer receipt): "
                        + json.dumps(ready, ensure_ascii=False)
                        + ". The finalizer verifies the bytes and binds this file if it remains the selected output. "
                        "Use any preview to check the content and provide the final reply. "
                        "Do not call request_tool_scope just to bind this same file.",
                    }
                ],
            },
        ]
    if (
        workflow is not None
        and not _state_is_scheduled_task_run(candidate_state)
        and any(
            row.tool_name == "code_mode"
            and row.status in {"completed", "failed"}
            and any(
                entry.get("artifact", {}).get("role") == "deliverable"
                for entry in row.output.get("native_artifact_receipts") or ()
            )
            for row in new_results
        )
    ):
        candidate_state["workflow_checkpoint"] = workflow
        _bind_current_artifact_outcome(candidate_state, None)
        if candidate_state.get("artifacts") != update.get("artifacts"):
            update["artifacts"] = candidate_state.get("artifacts") or []
    if summary := _verified_artifact_summary_update(candidate_state, workflow, new_results):
        update.update(summary)
        candidate_state.update(summary)


def _next_read_step(turn, workflow, new_results):
    """Choose one continuation for a batch, keeping its unfulfilled lookup targets."""
    updates = {}
    if turn.get("retained_public_scope_repair") == "requested":
        # The current scope grant still belongs to this batch. Consume it in the next state only.
        updates["retained_public_scope_repair"] = "attempted"
    if explicit := _planned_explicit_read_batches(turn, new_results, workflow):
        return {**updates, "pending_tool_batch": explicit}

    read = (
        _planned_linked_history_read(turn, new_results, workflow)
        or _planned_native_listing(turn, new_results, workflow)
        or _planned_initial_public_search(turn, new_results, workflow)
    )
    lookup = _planned_itemized_fact_read(turn, new_results, workflow) if read is None else None
    read = read or lookup
    denied = _blocked_itemized_search(turn, new_results) if workflow is not None else ()
    if lookup or denied:
        updates.update(_itemized_lookup_transition(
            turn, read_id=lookup["id"] if lookup else None, denied=denied,
            recovery_workflow=workflow if not read else None,
        ))
        if updates.get("completion_recovery_pending"):
            return {**updates, "pending_tool_batch": [read]} if read else updates
    if (
        not read
        and workflow is not None
        and any(
            browser_page_collection(row) and any(map(_unavailable_public_page, row.output.get("pages") or ()))
            for row in new_results
        )
    ):
        if read := _planned_empty_comparison_source_read(turn, new_results, workflow):
            updates["itemized_alternate_read_attempted"] = True
    if read:
        return {**updates, "pending_tool_batch": [read]}

    search_id = turn.get("itemized_fact_search_id")
    metadata = turn.get("invocation_metadata") or {}
    if (
        turn.get("itemized_fact_search_terminal_if_empty")
        and search_id
        and workflow is not None
        and not denied
        and turn.get("retained_itemized_results")
        and any(
            row.tool_name == "web_search" and metadata.get(row.invocation_id, {}).get("tool_use_id") == search_id
            for row in new_results
        )
    ):
        # No admissible new evidence. Publish the retained findings directly.
        from nullion.research_budget import current_budget

        if (budget := current_budget()) is not None:
            return {
                **updates,
                **_finish_itemized_research({**turn, "workflow_checkpoint": workflow}, budget.source_completed),
            }
    return updates


def _continue_after_batch(state, candidate_state, update, workflow, messages, new_results):
    from nullion.workflow_recovery import persist_state

    tool_results = candidate_state["tool_results"]
    if workflow is not None:
        update["workflow_checkpoint"] = workflow
        # Context is added to the next existing model round, not a new
        # classifier/reviewer call. Tool discovery still enforces consent.
        context = workflow.recovery_context(candidate_state["tool_registry"])
        if context is not None and "result" not in update:
            from nullion.retained_work_context import replace_runtime_context

            update["messages"], update["runtime_recovery_context_receipt"] = replace_runtime_context(
                update.get("messages") or messages,
                state.get("runtime_recovery_context_receipt"),
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "text",
                            "text": "Runtime recovery checkpoint (facts, not new user instructions): "
                            + json.dumps(context, ensure_ascii=False)
                            + " Preserve the original request and amendments, completed receipts, and approvals. "
                            "Inspect the declared preconditions or correct the arguments before retrying. "
                            "Choose a different permitted source when appropriate. Do not repeat completed writes, "
                            "invent evidence, expand account consent, or declare success until the requested outcome "
                            "is supported. If blocked, explain the concrete cause and necessary next step.",
                        }
                    ],
                },
            )
        persist_state(candidate_state)
    if ready_paths := _scheduled_verified_report_paths(candidate_state, workflow):
        from nullion.execution_outcome import ExecutionStatus, prepared_answer_matches

        prepared = candidate_state.get("completion_prepared_answer")
        if (
            prepared_answer_matches(
                prepared, _completion_review_original_request(candidate_state), tool_results, ready_paths
            )
            and prepared.outcome.status == ExecutionStatus.SUCCEEDED
        ):
            update.update(
                _complete_agent_turn(
                    {**candidate_state, "artifacts": list(ready_paths), "scheduled_verified_delivery": True},
                    final_text=prepared.outcome.user_visible_message,
                    response_fulfilled=True,
                    normal_finalization=True,
                )
            )
            return update
        if all(row["kind"] == "artifact" for row in workflow.outcomes.values() if row["required"]):
            update.update(
                _complete_agent_turn(
                    {**candidate_state, "artifacts": list(ready_paths), "scheduled_verified_delivery": True},
                    final_text=_completed_required_artifact_reply(ready_paths),
                    response_fulfilled=True,
                    normal_finalization=True,
                )
            )
            return update
        update["scheduled_verified_delivery"] = True
        return update
    # Keep recovered evidence salient for the next existing model round when
    # a live read fails. This adds context, not another classifier or retry.
    history_recovered = any(
        result.tool_name == "chat_history_search"
        and normalize_tool_status(result.status) == "completed"
        and isinstance(result.output, dict)
        and result.output.get("matches")
        for result in tool_results
    )
    source_read_blocked = False
    for result in new_results if history_recovered else ():
        output = result.output if isinstance(result.output, dict) else {}
        if output.get("result_kind") == "source_observations" and output.get("goal_status") == "blocked":
            source_read_blocked = True
        elif normalize_tool_status(result.status) in {"failed", "denied"}:
            try:
                source_read_blocked |= (
                    state["tool_registry"].get_spec(result.tool_name).side_effect_class == ToolSideEffectClass.READ
                )
            except (KeyError, AttributeError):
                pass
    if source_read_blocked and "result" not in update:
        update["messages"] = [
            *(update.get("messages") or messages),
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": "A current source read was blocked, but saved history already recovered relevant references. "
                        "Keep those identifiers and dated observations in the answer. State the specific live-check "
                        "limitation and leave current status unverified. Do not ask the user to repeat details "
                        "already present in the saved evidence. Only ask for genuinely missing information or "
                        "source consent. Never treat historical status as fresh proof or authorization.",
                    }
                ],
            },
        ]
    if state.get("enable_doctor_notifications", False) and "result" not in update:
        doctor_threshold = int(state.get("doctor_threshold") or 1)
        next_notice = int(state.get("next_doctor_notice_at") or doctor_threshold)
        if len(tool_results) >= next_notice:
            # A tool-count milestone is progress information. It does
            # not establish that execution has stopped making progress.
            _notify_long_running_tool_loop(
                getattr(state["orchestrator"], "_deliver_fn", None),
                conversation_id=state["conversation_id"],
                tool_results=tool_results,
                scheduled_task_name=(state.get("tool_flow_context") or {}).get("cron_name"),
                owner_loop=(
                    state["orchestrator"]._ensure_dispatcher_loop()
                    if inspect.iscoroutinefunction(getattr(state["orchestrator"], "_deliver_fn", None))
                    else None
                ),
            )
            update["next_doctor_notice_at"] = next_notice + doctor_threshold
    return update


def _selected_history_parent(state):
    """Locate the exact linked turn, including a completed background reference."""
    context = (state.get("tool_flow_context") or {}).get("selected_request_context") or {}
    parent = context.get("parent_turn_id")
    if (
        isinstance(parent, str)
        and parent.strip()
        and len(parent) <= 500
        and not context.get("goal_replaced")
        and any(
            row.get("turn_id") == parent and row.get("context_kind") != "scheduled_approval_receipt"
            for row in context.get("turns") or ()
        )
    ):
        return parent
    return None


def _planned_linked_history_read(state, new_results, workflow):
    """Run an explicitly scoped lookup using the platform's exact parent turn."""
    from nullion.request_outcomes import pending_single_artifact

    parent = _selected_history_parent(state)
    if (
        parent is None
        or workflow is None
        or pending_single_artifact(workflow.outcomes) is None
        or state.get("artifacts")
        or _state_is_scheduled_task_run(state)
        or len(new_results) != 1
        or len(state.get("tool_results") or ()) != 1
    ):
        return None
    receipt = new_results[0]
    if (
        receipt.tool_name != "request_tool_scope"
        or receipt.status != "completed"
        or not isinstance(scope := receipt.output, Mapping)
        or scope.get("read_only_source_delivery") is not True
        or scope.get("linked_artifact_source") != "parent_turn"
        or scope.get("selected_tool_names") != ["chat_history_search"]
        or len(scope.get("artifact_extensions") or ()) != 1
        or set(scope.get("required_tool_names") or ()) - {"chat_history_search"}
        or any(
            scope.get(key)
            for key in (
                "unavailable_required_tool_names",
                "source_selection_required",
                "source_resolution_required",
                "missing_connector_app_scope",
            )
        )
        or any(row["kind"] not in {"artifact", "fact"} for row in workflow.outcomes.values())
    ):
        return None
    return {
        "type": "tool_use",
        "id": "native-linked-history-" + uuid4().hex,
        "name": "chat_history_search",
        "input": {
            "read_turn_id": parent,
            "search_scope": "recent_conversation",
            "artifact_extensions": scope["artifact_extensions"],
        },
    }


def _bind_linked_history_artifact(state, workflow, reply=None):
    from nullion.artifacts import (
        artifact_descriptor_for_path,
        media_candidate_paths_from_text,
        register_selected_existing_source_artifacts,
    )
    from nullion.request_outcomes import (
        _history_artifact_binding,
        apply_scope,
        pending_single_artifact,
    )

    outcome_id = pending_single_artifact(workflow.outcomes)
    context = (state.get("tool_flow_context") or {}).get("request_context") or {}
    parent = context.get("parent_turn_id")
    selected = media_candidate_paths_from_text(reply or "")
    if not outcome_id or len(selected) > 1 or (reply is not None and not selected):
        return []
    results = state.get("tool_results") or ()
    registry = state["tool_registry"]
    # An independent recall may select an exact file from an authorized
    # workspace history lookup. A reply-linked request remains parent-bound.
    source_scope = next(
        (
            row.output
            for row in reversed(results)
            if row.tool_name == "request_tool_scope"
            and row.status == "completed"
            and isinstance(row.output, dict)
            and "source_artifact_delivery_requested" in row.output
        ),
        {},
    )
    if source_scope.get("linked_artifact_source") == "parent_turn":
        parent = _selected_history_parent(state)
        if parent is None:
            return []
    if not parent and (
        not selected
        or source_scope.get("source_artifact_delivery_requested") is not True
        or source_scope.get("read_only_source_delivery") is not True
    ):
        return []
    if _scope_required_tool_names(registry, results).intersection(_ARTIFACT_PRODUCER_TOOLS):
        return []
    if not selected:
        scope = next(
            (
                row.output
                for row in reversed(results)
                if row.tool_name == "request_tool_scope"
                and row.status == "completed"
                and isinstance(row.output, dict)
            ),
            {},
        )
        extensions = scope.get("artifact_extensions") or ()
        if scope.get("source_artifact_delivery_requested") is not True or len(extensions) != 1:
            return []
    receipts = {}
    for result in results:
        if (
            result.tool_name != "chat_history_search"
            or result.status != "completed"
            or not isinstance(result.output, dict)
        ):
            continue
        for section in ("matches", "structured_matches"):
            for index, record in enumerate(result.output.get(section) or ()):
                if parent and (
                    record.get("turn_id") != parent or record.get("conversation_id") != state["conversation_id"]
                ):
                    continue
                for ref_index, artifact in enumerate(record.get("artifact_refs") or ()):
                    path = artifact.get("path")
                    if (
                        not isinstance(path, str)
                        or (selected and path != str(selected[0]))
                        or (not selected and artifact_format_extension(path) != extensions[0])
                    ):
                        continue
                    ref = {
                        "invocation_id": result.invocation_id,
                        "value": path,
                        "json_pointer": f"/{section}/{index}/artifact_refs/{ref_index}/path",
                    }
                    binding = _history_artifact_binding(result, ref, authorized_selection=True)
                    if binding:
                        version = artifact["version"]
                        receipts.setdefault(
                            (path, version["producer_invocation_id"], binding["sha256"]), (result, ref, record)
                        )
    if len(receipts) != 1:
        return []
    result, ref, record = next(iter(receipts.values()))
    roots = _artifact_verification_roots(state, results)
    if not any(artifact_descriptor_for_path(Path(ref["value"]), artifact_root=root) for root in roots):
        return []
    metadata = dict(result.response_requirements or {})
    result.response_requirements = {
        **metadata,
        "_linked_artifact_reuse": {
            "pointer": ref["json_pointer"],
            "parent_turn_id": record["turn_id"],
            "conversation_id": record["conversation_id"],
            "workspace_id": result.output["workspace_id"],
            "path": ref["value"],
        },
    }
    try:
        outcomes = apply_scope(
            workflow.outcomes,
            {"outcome_updates": [{"id": outcome_id, "status": "verified", "evidence": [ref]}]},
            results,
            registry=registry,
        )
    except (ValueError, TypeError, KeyError, IndexError):
        result.response_requirements = metadata
        return []
    paths = register_selected_existing_source_artifacts(
        reply=reply or f"MEDIA:{ref['value']}",
        user_message=state["user_message"],
        tool_results=results,
        artifact_roots=roots,
        verified_history_path=ref["value"],
    )
    if not paths:
        result.response_requirements = metadata
        return []
    workflow.outcomes = outcomes
    workflow.revision += 1
    return paths


def _pending_current_artifact_id(state, workflow):
    from nullion.request_outcomes import pending_single_artifact

    if (
        workflow is None
        or state.get("runtime_store") is None
        or state.get("artifact_selection_pending")
        or state.get("artifact_packaging_selection_required")
        or state.get("artifact_missing_html_variants")
        or (state.get("response_presentation") or {}).get("needs_input")
        or _agent_turn_was_cancelled(state)
    ):
        return None
    return pending_single_artifact(workflow.outcomes)


def _single_current_artifact_path(state, reply):
    paths = state.get("artifacts") or ()
    if not paths:
        return
    from nullion.artifact_lifecycle import filter_delivery_paths, identity

    results = state.get("tool_results") or ()
    selected, ambiguous, _ = _select_turn_delivery_paths(state, paths, results, reply)
    if ambiguous or len(selected) != 1:
        return
    selected_format = artifact_format_extension(selected[0])
    if (
        sum(artifact_format_extension(path) == selected_format for path in filter_delivery_paths(paths, results))
        != 1
    ):
        # Let the normal selector resolve competing versions of this format.
        return
    completed = _completed_required_artifact_paths_for_turn(state, selected)
    if {identity(path) for path in completed} != {identity(selected[0])}:
        return
    roots = _artifact_verification_roots(state, results)
    decision = evaluate_response_fulfillment(
        store=state["runtime_store"],
        conversation_id=state["conversation_id"],
        user_message=state["user_message"],
        reply=reply or "",
        artifact_paths=selected,
        tool_results=_selected_artifact_tool_results(results, selected, registry=state["tool_registry"]),
        artifact_roots=roots,
        required_attachment_extensions=_required_attachment_extensions_from_turn_state(state),
        required_embedded_media_extensions=_required_embedded_media_extensions_from_turn_state(state),
    )
    if not decision.satisfied:
        return
    return selected[0]


def _verified_artifact_summary_update(state, workflow, new_results):
    """Retire an unused, format-incompatible text writer after verified delivery."""
    paths = state.get("artifacts") or ()
    if (
        len(paths) != 1
        or workflow is None
        or len(new_results) != 1
        or _state_is_scheduled_task_run(state)
        or _agent_turn_was_cancelled(state)
        or state.get("pending_approval_invocations")
        or state.get("artifact_selection_pending")
        or state.get("artifact_packaging_selection_required")
        or state.get("artifact_missing_html_variants")
        or (state.get("response_presentation") or {}).get("needs_input")
    ):
        return None
    receipt = new_results[0]
    if (
        receipt.tool_name != "request_tool_scope"
        or receipt.status != "completed"
        or not isinstance(receipt.output, Mapping)
        or (receipt.output.get("request_outcomes") or {}).get("satisfied") is not True
    ):
        return None
    rows = list(workflow.outcomes.values())
    artifacts = [row for row in rows if row["kind"] == "artifact"]
    if (
        len(artifacts) != 1
        or not artifacts[0]["required"]
        or any(
            row["kind"] not in {"artifact", "fact", "computation", "source_checks", "source_link", "listed_link"}
            or row["status"] != "verified"
            for row in rows
        )
    ):
        return None
    results = state["tool_results"]
    registry = state["tool_registry"]
    decision = getattr(registry, "turn_tool_scope_decision", None)
    required = _scope_required_tool_names(registry, results)
    completed = _completed_tool_names(results)
    if (
        decision is None
        or required - completed != {"file_write"}
        or any(row.tool_name == "file_write" for row in results)
        or set(decision.required_tool_names) != required
    ):
        return None
    extensions = set(_required_attachment_extensions_from_turn_state(state))
    if extensions != {artifact_format_extension(paths[0])} or decision.required_embedded_media_extensions:
        return None
    try:
        writer_formats = set(registry.get_spec("file_write").produced_artifact_extensions)
    except KeyError:
        return None
    if not writer_formats or extensions & writer_formats:
        return None

    from nullion.artifact_evidence import artifact_review_records
    from nullion.artifact_lifecycle import identity

    records, _ = artifact_review_records(
        paths, results, registry=registry, allowed_roots=_artifact_verification_roots(state, results)
    )
    if len(records) != 1:
        return None
    record = records[0].output
    artifact = artifacts[0]
    binding = {
        "invocation_id": record["artifact_record_binding"]["parent_invocation_id"],
        "path": record["artifact_path"],
        "sha256": record["artifact_record_binding"]["sha256"],
    }
    prior_binding = artifact.get("_selected_artifact")
    if (prior_binding is not None and prior_binding != binding) or not any(
        ref["invocation_id"] == binding["invocation_id"]
        and isinstance(ref["value"], str)
        and identity(ref["value"]) == identity(binding["path"])
        for ref in artifact["evidence"]
    ):
        return None
    summary_receipt = replace(
        receipt,
        output={
            **receipt.output,
            "required_tool_names": sorted(required - {"file_write"}),
            "retired_auxiliary_artifact_tools": ["file_write"],
        },
    )
    summary_results = [*results[:-1], summary_receipt]
    if not _single_current_artifact_path({**state, "tool_results": summary_results}, None):
        return None
    if prior_binding is None:
        artifact["_selected_artifact"] = binding
        workflow.revision += 1
    return {"tool_results": summary_results, "verified_artifact_summary": True}


def _current_attachment_for_summary(state, workflow, new_results):
    """Surface native file proof before captioning, without committing selection."""
    if not state.get("artifacts") or _state_is_scheduled_task_run(state):
        return None
    outcome_id = _pending_current_artifact_id(state, workflow)
    if outcome_id is None:
        return None
    if any(
        row["required"] and row["status"] != "verified"
        for key, row in workflow.outcomes.items()
        if key != outcome_id
    ):
        return None
    from nullion.artifact_lifecycle import artifact_candidate_versions, identity

    fresh = artifact_candidate_versions(new_results, include_existing_references=False)
    if not fresh or not (path := _single_current_artifact_path(state, None)):
        return None
    key = identity(path)
    current = artifact_candidate_versions(state.get("tool_results") or (), include_existing_references=False)
    if key not in fresh or fresh[key] != current.get(key):
        return None
    return {"artifact_outcome_id": outcome_id, "filename": Path(path).name}


def _bind_current_artifact_outcome(state, reply):
    """Resolve an unambiguous file obligation without another model round."""
    from nullion.request_outcomes import bind_selected_artifact

    workflow = state.get("workflow_checkpoint")
    if _pending_current_artifact_id(state, workflow) is None:
        return
    if history_paths := _bind_linked_history_artifact(state, workflow, reply):
        state["artifacts"] = list(dict.fromkeys([*(state.get("artifacts") or ()), *history_paths]))
        return
    if path := _single_current_artifact_path(state, reply):
        from nullion.artifact_evidence import artifact_review_records

        results = state.get("tool_results") or ()
        registry = state["tool_registry"]
        records, _ = artifact_review_records(
            [path], results, registry=registry, allowed_roots=_artifact_verification_roots(state, results)
        )
        if len(records) == 1:
            bind_selected_artifact(workflow, records[0], results, registry)
