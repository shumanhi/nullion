"""Execute one batch of proposals through policy, approvals, tools and receipts."""

from __future__ import annotations

import json
import logging
import time
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from typing import Any, Iterable, Mapping
from urllib.parse import urlparse
from uuid import uuid4

from nullion.agent_turn.approvals import (
    _requires_approval,
    _ensure_runtime_approval_for_required_result,
    _same_domain_mixed_account_write_guard_result,
    _tool_spec_for_name,
    _tool_spec_side_effect_value,
)
from nullion.agent_turn.artifacts import (
    _artifact_paths_from_tool_result,
    _artifact_root_snapshot,
    _artifact_roots_for_agent_turn,
    _capture_producer_bytes,
    _completed_required_artifact_paths_for_turn,
    _completed_required_artifact_reply,
    _email_attachment_artifact_guard_result,
    _email_attachment_artifact_preflight_guard_result,
    _new_artifact_paths_since,
    _refresh_scoped_delivery_context,
    _required_attachment_extensions_from_turn_state,
    _required_embedded_media_extensions_from_turn_state,
    _turn_has_artifact_delivery_contract,
    _with_structured_output_path_from_turn,
)
from nullion.agent_turn.completion import (
    _cancelled_agent_turn_update,
    _complete_agent_turn,
)
from nullion.agent_turn.context import (
    _continuation_model_evidence_message,
    _tool_result_message_payload,
)
from nullion.agent_turn.destinations import (
    _current_completed_receipts,
    _empty_destination_batch,
    _uncaptured_destination_batch,
    _has_retained_read_evidence,
)
from nullion.agent_turn.images import _rendered_browser_image_collect_recovery
from nullion.agent_turn.limits import (
    _model_create_accepts_timeout,
    _repeated_tool_failure_limit,
)
from nullion.agent_turn.listings import (
    _browser_extract_evidence_completion_text,
    _focused_listing_outcome_ids,
)
from nullion.agent_turn.policy import (
    _SCHEDULER_READ_ACTION_TOOLS,
    _SCHEDULER_RUN_ACTION_TOOLS,
    _browser_active_workflow_reset_guard_result,
    _completed_tool_result_for_signature,
    _current_scope_guard_result,
    _filtered_scope_result,
    _is_deduped_read_only_completion_tool,
    _recoverable_tool_contract_failure,
    _reset_repaired_precondition_streaks,
    _scheduled_source_write_guard,
    _planned_scheduler_creation,
    _planned_start_after_change,
    _scheduler_creation_guard_result,
    _scheduler_scope_guard_result,
    _scope_outputs,
    _scope_required_tool_names,
    _should_hide_guarded_tool_result,
    _state_is_scheduled_task_run,
    _tool_failure_fingerprint,
    _tool_failure_source_context,
    _tool_invocation_signature,
    _tool_source_failure_urls,
)
from nullion.agent_turn.receipts import (
    _deferred_background_tool_completion_text,
    _delegated_scheduler_run_arguments_from_list_result,
    _foreground_suppressed_tool_completion_text,
    _last_useful_tool_message,
    _malformed_tool_call_result,
    _manual_cron_has_foreground_scope,
    _manual_cron_has_foreground_work,
    _repeated_tool_failure_message,
    _required_source_recovery_note,
    _scheduler_read_completion_text,
    _terminal_tool_failure_text,
    _tool_result_completion_text,
)
from nullion.agent_turn.recovery import (
    _artifact_file_search_budget_guard_result,
    _block_tools_for_recovery,
    _maybe_widen_scope_after_missing_connector_app_scope,
    _maybe_widen_scope_after_repeated_tool_failure,
    _maybe_widen_scope_after_required_source_tool_failure,
    _maybe_widen_scope_after_scope_denial,
    _PdfPageRepairToolRegistry,
    _scheduled_artifact_recovery_update,
    _scheduled_report_pending_outcomes,
    _should_block_failed_tool_during_recovery,
)
from nullion.agent_turn.reports import (
    _completion_review_request_timeout,
    _completion_structured_token_budget,
    _tool_result_visual_reference_blocks,
)
from nullion.agent_turn.resources import (
    _adopt_browser_confirmation,
    _held_press_confirmation,
    _prepared_browser_confirmation,
    _restore_live_observation_preparations,
)
from nullion.agent_turn.saved_items import unclear_saved_item
from nullion.agent_turn.selection import (
    _artifact_selection_update,
    _retained_artifact_reproposal_paths,
    _tool_batch_review_messages,
)
from nullion.agent_turn.state import (
    _agent_turn_was_cancelled,
    _AgentTurnGraphState,
    _messaging_target_from_conversation_id,
    _serialize_pending_tool_calls,
    _workflow_model_client,
)
from nullion.model_clients import TOOL_NOT_IN_STEP
from nullion.agent_turn.telemetry import (
    _record_agent_tool_timing,
    _tool_output_shape,
    _tool_source_domain,
)
from nullion.browser_capture_contract import capture_only_scope, conversation_navigation
from nullion.latency_phases import threshold_ms as _latency_threshold_ms
from nullion.redaction import redact_value
from nullion.response_fulfillment_contract import (
    SCHEDULER_MUTATION_TOOLS,
    artifact_media_plain_replacement_guard_result,
    artifact_paths_from_tool_results,
)
from nullion.search_coverage import BROWSER_PAGE_READERS
from nullion.source_selection import pending_source_selection
from nullion.suspended_turns import SuspendedTurn
from nullion.tool_repair_contract import (
    terminally_unavailable_tool_names as _terminally_unavailable_tool_names,
)
from nullion.tools import (
    ToolInvocation,
    ToolResult,
    ToolSideEffectClass,
    normalize_tool_status,
)
from nullion.workflow_reasoning import (
    REVIEW_INSPECTION_CHAR_BUDGET,
    durable_action_receipt,
)

logger = logging.getLogger(__name__)
# Doing one of these twice leaves two results, so a continued request reuses the first receipt.
ACTIONS_THAT_ADD_UP = frozenset({"set_reminder", "personal_task_save"}) | _SCHEDULER_RUN_ACTION_TOOLS


def _execute_agent_turn_tool_uses(
    state: _AgentTurnGraphState,
    content: list[dict[str, Any]],
) -> dict[str, object]:
    from nullion.code_mode import execute_if_selected

    registry = state["tool_registry"]
    code_update = execute_if_selected(state, content, execute=_execute_agent_turn_direct_tool_uses, grouped_reads=True)
    update = code_update if code_update is not None else _execute_agent_turn_direct_tool_uses(state, content)
    # Apply only after the VM yields, preserving its selected registry while
    # native calls and approvals are in flight. Both execution layers then
    # expose the same request-local availability to discovery and recovery.
    if isinstance(registry, _PdfPageRepairToolRegistry):
        update["tool_registry"] = registry._delegate
    unavailable = _terminally_unavailable_tool_names(update.get("tool_results", state.get("tool_results")))
    if unavailable:
        update["tool_registry"] = _block_tools_for_recovery(
            update.get("tool_registry", state["tool_registry"]), unavailable
        )
        # A successful discovery receipt can still represent zero progress:
        # the producer is reopening only tools with a retained terminal failure.
        # Bound consecutive identical empty scopes, while allowing alternatives,
        # corrected arguments and useful native work to continue normally.
        repeats = 0
        selected = None
        for result in reversed(update.get("tool_results", state.get("tool_results")) or ()):
            if result.tool_name == "code_mode":
                continue
            output = result.output if isinstance(result.output, Mapping) else {}
            requested = frozenset(
                output.get("requested_required_tool_names") or output.get("explicit_tool_names") or ()
            )
            if (
                result.tool_name != "request_tool_scope"
                or normalize_tool_status(result.status) != "completed"
                or output.get("available_tools")
                or not requested
                or not requested.issubset(unavailable)
                or (selected is not None and selected != requested)
            ):
                break
            selected = requested
            repeats += 1
        if repeats >= _repeated_tool_failure_limit() and update.get("result") is None:
            from nullion.response_fulfillment_contract import (
                artifact_delivery_failure_reply,
                operation_failure_reply,
            )

            results = list(update.get("tool_results", state.get("tool_results")) or ())
            failures = [result for result in results if result.tool_name in selected]
            failure = artifact_delivery_failure_reply(
                failures, default=operation_failure_reply(failures, required_tool_names=selected)
            )
            updated = {**state, **update}
            update.update(
                _complete_agent_turn(
                    updated, final_text=failure, response_fulfilled=False, completion_failure_reply=failure
                )
            )
    stalled_reads = update.pop("_stalled_read_tools", None)
    if stalled_reads is not None and "result" not in update:
        registry = _block_tools_for_recovery(update.get("tool_registry", registry), stalled_reads)
        update["tool_registry"] = registry
        if recovery := _scheduled_artifact_recovery_update({**state, **update}):
            update.update(recovery)
        else:
            update["messages"] = [
                *update.get("messages", state.get("messages", ())),
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "text",
                            "text": "A read stopped after repeated failures. Use the retained verified evidence to finish "
                            "the requested output. Continue with available alternatives only where needed. "
                            "Report useful findings and disclose anything that remains unverified or undelivered.",
                        }
                    ],
                },
            ]
    return update


class _ToolBatch:
    """Mutable receipts for one assistant proposal, shared by direct and code-mode execution."""

    def __init__(self, state: _AgentTurnGraphState, content: list[dict]):
        self.state = state
        self.content = content
        self.calls = [item for item in content if isinstance(item, dict) and item.get("type") == "tool_use"]
        self._observed_receipts = None
        self._pending = False
        self.source_progress_active = False
        from nullion.request_outcomes import RESEARCH_ANSWER_OUTCOME_KINDS
        from nullion.scheduled_artifact_contract import sourced_scheduled_report

        checkpoint = self.state.get("workflow_checkpoint")
        self.public_search_evidence = sourced_scheduled_report(self.state) or bool(
            checkpoint
            and any(
                row["required"] and row["kind"] in RESEARCH_ANSWER_OUTCOME_KINDS
                for row in checkpoint.outcomes.values()
            )
        )
        self.principal_id = self.state["principal_id"]
        self.conversation_id = self.state["conversation_id"]
        self.user_message = self.state["user_message"]
        self.registry = self.state["tool_registry"]
        self.store = self.state.get("runtime_store")
        self.cleanup_scope = self.state["cleanup_scope"]
        self.tool_result_callback = self.state.get("tool_result_callback")
        self.messages = list(self.state.get("messages") or [])
        self.results = list(self.state.get("tool_results") or [])
        self.model_visible_count = None if self.state.get("code_mode_active") else len(self.results)
        self.artifacts = list(self.state.get("artifacts") or [])
        self.failure_fingerprints = dict(self.state.get("failure_fingerprints") or {})
        self.recovery_scopes = list(self.state.get("tool_recovery_scopes_attempted") or [])
        self.read_signatures = list(self.state.get("completed_invocation_signatures") or [])
        self.blocks: list[dict[str, object]] = []
        self.stalled_read_tools: set[str] = set()
        self.stalled_read_signatures = set(self.state.get("stalled_read_signatures") or ())
        self.stalled_read = False
        self.inspection_demand = None
        self.inspection_remaining = self.state.get("code_mode_inspection_remaining", REVIEW_INSPECTION_CHAR_BUDGET)

    def render_receipt(self, result: ToolResult):
        # Code Mode receives the typed receipt and publishes its own result
        # message. Native blocks still drive the direct executor's bookkeeping.
        from nullion.tools import native_tool_metadata

        if self.state.get("code_mode_active"):
            return ""
        spec = native_tool_metadata(self.registry, result.tool_name)
        return _tool_result_message_payload(
            result,
            request_clock=(self.state.get("tool_flow_context") or {}).get("request_time_context"),
            public_search_evidence=self.public_search_evidence,
            verified_action=durable_action_receipt(spec, result),
            research_read=self.public_search_evidence
            and getattr(getattr(spec, "side_effect_class", None), "value", None) == "read",
        )

    def bind_reused_receipt(self, result, call_id, arguments):
        info = self.state.setdefault("invocation_metadata", {}).setdefault(
            result.invocation_id, {"tool_use_id": call_id, "arguments": dict(arguments)}
        )
        reused = info.get("reused_tool_use_ids", ())
        if call_id not in reused:
            info["reused_tool_use_ids"] = [*reused, call_id]
        if not any(row.invocation_id == result.invocation_id for row in self.results):
            self.results.append(result)

    def acknowledge(self, has_valid_call):
        if self.state.get("foreground_tool_ack_emitted"):
            return
        callback = self.state.get("foreground_event_callback")
        if callback is None or not has_valid_call:
            return
        self.state["foreground_tool_ack_emitted"] = True
        try:
            callback({"id": "foreground-working-ack", "label": "Preparing work", "status": "running"})
        except Exception:
            logger.debug("Foreground tool-use acknowledgement callback failed", exc_info=True)

    def activity(self, result: ToolResult):
        callback = self.state.get("foreground_event_callback")
        if callback is not None and not _agent_turn_was_cancelled(self.state):
            from nullion.request_progress import tool_operation_progress
            from nullion.run_activity import loaded_skills, skill_activity_event

            try:
                spec = _tool_spec_for_name(self.registry, result.tool_name)
                if (
                    spec is None
                    and result.tool_name == "inspect_retained_evidence"
                    and self.state.get("retained_inspection_available")
                ):
                    from nullion.retained_work_context import inspection_progress_spec

                    spec = inspection_progress_spec()
                operation = tool_operation_progress(result, spec)
                if operation is not None:
                    callback(operation)
                if skills := loaded_skills((result,)):
                    callback(skill_activity_event(skills))
            except Exception:
                logger.debug("Tool lifecycle progress failed; execution continues", exc_info=True)
        if self.source_progress_active and not _agent_turn_was_cancelled(self.state):
            self.source_progress_active = False
            try:
                self.state["foreground_event_callback"](
                    {
                        "id": "source-progress",
                        "label": "Checking sources",
                        "status": "done" if result.status == "completed" else "failed",
                    }
                )
            except Exception:
                logger.debug("Tool progress finalization failed", exc_info=True)
        if self.tool_result_callback is None:
            return
        try:
            self.tool_result_callback(result)
        except Exception:
            logger.debug("Tool result callback failed", exc_info=True)

    def progress(self, counts: dict[str, object], operation_id: str):
        callback = self.state.get("foreground_event_callback")
        if callback is None or _agent_turn_was_cancelled(self.state):
            return
        pages, findings = counts.get("pages_checked"), counts.get("findings_found")
        if type(pages) is not int or type(findings) is not int or min(pages, findings) < 0:
            return
        try:
            self.source_progress_active = True
            callback(
                {
                    "id": "source-progress",
                    "label": "Checking sources",
                    "status": "running",
                    "detail": f"Pages checked: {pages} · Findings: {findings}",
                    "operation_id": operation_id,
                    "source_progress": counts.get("source_progress"),
                    "current_sources": counts.get("current_sources"),
                    "activity_phase": counts.get("activity_phase"),
                    "observed_progress": {
                        "pages_checked": pages,
                        "findings_found": findings,
                        "browser_step": counts.get("browser_step"),
                        "waiting_seconds": counts.get("waiting_seconds"),
                    },
                }
            )
        except Exception:
            logger.debug("Tool progress callback failed", exc_info=True)

    def append(self, call_id: str, text: str) -> None:
        self.blocks.append(
            {"type": "tool_result", "tool_use_id": call_id, "content": [{"type": "text", "text": text}]}
        )

    def invalidate_reads(self) -> None:
        self.state.setdefault("completed_read_results", {}).clear()
        self.read_signatures.clear()
        self.state["completed_invocation_signatures"] = self.read_signatures

    def outcomes_pending(self) -> bool:
        """Whether the model still owes work or an answer, so that no receipt may end the request."""
        from nullion.request_outcomes import asks_for_a_calculation, pending
        from nullion.workflow_recovery import observe_state

        checkpoint = self.state.get("workflow_checkpoint")
        if checkpoint is None or not checkpoint.outcomes:
            return False
        # No second ledger rebuild until the batch has another receipt.
        last = self.results[-1].invocation_id if self.results else None
        current = (len(self.results), last, id(self.registry), getattr(checkpoint, "revision", None))
        if current != self._observed_receipts:
            observe_state({**self.state, "tool_results": self.results, "tool_registry": self.registry})
            self._observed_receipts = (
                len(self.results),
                last,
                id(self.registry),
                getattr(checkpoint, "revision", None),
            )
            self._pending = bool(pending(checkpoint.outcomes)) or asks_for_a_calculation(
                {key: row for key, row in checkpoint.outcomes.items() if row["status"] == "pending"})
        return self._pending

    def cancellation(self, *, executed=None):
        if _agent_turn_was_cancelled(self.state):
            if executed is not None:
                _collect_receipt_artifacts(self, executed)
            return _cancelled_agent_turn_update(
                {**self.state, "tool_results": self.results, "artifacts": self.artifacts}
            )
        return None

    def finish_artifacts(self):
        if self.outcomes_pending():
            return None  # The primary still owns evidence binding and the complete answer.
        checkpoint = self.state.get("workflow_checkpoint")
        if (
            checkpoint is not None
            and any(row["required"] and row["kind"] == "fact" for row in checkpoint.outcomes.values())
            and any((row.response_requirements or {}).get("_linked_artifact_reuse") for row in self.results)
        ):
            return None  # A saved attachment does not replace an explicitly requested answer.
        from nullion.artifact_lifecycle import delivery_manifest

        if any(
            normalize_tool_status(result.status) == "completed"
            and _tool_spec_side_effect_value(_tool_spec_for_name(self.registry, result.tool_name))
            == "account_write"
            for result in self.results
        ):
            # A file receipt cannot replace the outcome of an account action.
            # Let the primary producer compose that outcome from the native
            # receipt; keep all created files for the same final handoff.
            return None
        if delivery_manifest(self.results) is None and not capture_only_scope(
            getattr(self.registry, "turn_tool_scope_decision", None), self.results
        ):
            # Format presence does not prove the requested file count or that
            # this producer was the final step. Let the model finish its plan
            # and select final outputs before publishing.
            return None
        # Source observations may include evidence images. Delivering those
        # bytes does not replace the requested answer/comparison.
        if any(
            normalize_tool_status(result.status) == "completed"
            and isinstance(result.output, Mapping)
            and result.output.get("result_kind") == "source_observations"
            for result in self.results
        ):
            return None
        decision = getattr(self.registry, "turn_tool_scope_decision", None)
        if (
            getattr(decision, "valid", False)
            and any(r.tool_name == "browser_screenshot" and r.status == "completed" for r in self.results)
            and not capture_only_scope(decision, self.results)
        ):
            # A capture may be evidence for other requested work. Let the model
            # answer that work from the collected evidence before finalizing.
            return None
        artifact_completion_state = dict(self.state)
        artifact_completion_state.update(
            {"user_message": self.user_message, "tool_results": self.results, "artifacts": self.artifacts}
        )
        artifact_completion_candidates = list(
            dict.fromkeys(
                str(path)
                for path in (
                    *self.artifacts,
                    *artifact_paths_from_tool_results(self.results),
                )
                if str(path or "").strip()
            )
        )
        if capture_only_scope(decision, self.results):
            from nullion.artifacts import requested_source_artifact_candidates
            from nullion.producer_completion import source_delivery_contract

            contract, formats = source_delivery_contract(artifact_completion_state, self.results)
            promoted = (
                requested_source_artifact_candidates(
                    self.results,
                    artifact_roots=_artifact_roots_for_agent_turn(
                        self.state["runtime_store"], self.state["principal_id"]
                    ),
                    requirement_contract=contract,
                    required_extensions=formats,
                    promote=True,
                )
                if self.state.get("runtime_store") is not None
                else []
            )
            if not promoted and not artifact_completion_candidates:
                return None
            artifact_completion_candidates = list(dict.fromkeys([*artifact_completion_candidates, *promoted]))
        if self.state.get("artifact_selection_nudged"):
            from nullion.artifact_lifecycle import artifact_candidate_versions, identity

            versions = artifact_candidate_versions(self.results)
            previous = self.state.get("artifact_selection_versions") or {}
            if any(
                versions.get(identity(path)) != previous.get(identity(path))
                for path in artifact_completion_candidates
            ):
                # A repaired member invalidates the prior choice, including
                # siblings retained alongside a packaged format. Let the
                # ordinary selection boundary review the complete package.
                return None
        completed_required_artifacts = _completed_required_artifact_paths_for_turn(
            artifact_completion_state,
            artifact_completion_candidates,
        )
        if not completed_required_artifacts:
            return None
        completed_artifacts = list(dict.fromkeys(completed_required_artifacts))
        # Pause queued production while the common gate checks the files and
        # original goal. Account for every call in the provider batch without
        # executing unneeded helpers or turning skipped work into a failure.
        review_messages = _tool_batch_review_messages(
            self.state, self.content, self.messages, self.blocks, self.results
        )
        return self.complete(
            _completed_required_artifact_reply(completed_required_artifacts),
            changes={"messages": review_messages, "artifacts": completed_artifacts},
        )

    def receipts(self) -> dict:
        """One snapshot for both the next graph step and every terminal exit."""
        return {
            "tool_registry": self.registry,
            "tool_results": self.results,
            "artifacts": list(dict.fromkeys(self.artifacts)),
            "failure_fingerprints": self.failure_fingerprints,
            "tool_recovery_scopes_attempted": self.recovery_scopes,
            "completed_invocation_signatures": self.read_signatures,
        }

    def complete(self, text: str | None, *, changes: dict | None = None, **outcome) -> dict:
        update = self.receipts()
        return {
            **update,
            **_complete_agent_turn({**self.state, **update, **(changes or {})}, final_text=text, **outcome),
        }

    def failed(self, text: str | None, *, changes: dict | None = None) -> dict:
        return self.complete(text, changes=changes, response_fulfilled=False, completion_failure_reply=text)

    def clarify(self, menu, *, pending=None) -> dict:
        from nullion.chat_text import render_user_message

        presentation = {"kind": "clarification", "needs_input": True, "numbered_choices": menu.choices}
        if pending is not None:
            presentation["pending_request"] = pending
        return self.complete(
            render_user_message(menu),
            response_fulfilled=False, changes={"response_presentation": presentation}
        )

    def _answer_comes_first(self, result) -> bool:
        """Whether this request still has something to answer. Then the tracking question waits below that answer.

        This is the one place where a tool's tracking question could end a request before it is answered. It holds the
        question back once: from then on the turn only reads, and completion puts the question under the answer.
        """
        from nullion.search_coverage import browser_page_collection
        from nullion.turn_context_policy import TRACKING_QUESTION_WAITS, answer_before_tracking

        checkpoint = self.state.get("workflow_checkpoint")
        goals = (checkpoint.outcomes if checkpoint else None) or {}
        open_answer = any(row["kind"] != "action" and row["required"] and row["status"] == "pending" for row in goals.values())
        if (not (open_answer or any(browser_page_collection(row) for row in self.results))
                or _state_is_scheduled_task_run(self.state)
                or (held := answer_before_tracking(self.registry, goals)) is None):
            return False
        self.registry = held
        self.state["tool_registry"] = self.registry
        result.output["message"] = TRACKING_QUESTION_WAITS
        return True

    def requested_input(self, call: _ToolCall) -> dict | None:
        from nullion.chat_text import tool_user_choice

        output = call.result.output
        tracking = (
            call.name
            in {"request_tool_scope", "create_live_tracker", "resume_live_tracker", "update_live_tracker"}
            and isinstance(output, Mapping)
            and output.get("reason") == "live_tracking_needs_details"
        )
        # Completion owns the pending tracking menu and any current findings.
        # Extension offers retain their exact renewal binding.
        if tracking and not output.get("extension_choice_id"):
            if call.name != "request_tool_scope":
                self.activity(call.result)
            if self._answer_comes_first(call.result):
                return None
            return self.complete(output.get("clarification"), response_fulfilled=False)
        choice = tool_user_choice(output)
        if choice is None and not tracking:
            return None
        if call.name != "request_tool_scope":
            self.activity(call.result)
        return (
            self.clarify(choice)
            if choice is not None
            else self.complete(output.get("clarification"), response_fulfilled=False)
        )

    def recovered_scope(self, call: _ToolCall, recovery, *, retire=False) -> ToolResult:
        """A recovery replaces the active registry and pairs both receipts to the original call."""
        registry, result, scope = recovery
        if retire:
            registry = _block_tools_for_recovery(registry, {call.result.tool_name})
            result = _filtered_scope_result(
                result,
                unavailable_tool_names=(call.result.tool_name,),
                retired_read_tool_names=getattr(registry, "retired_read_tool_names", ()),
            )
        self.registry = registry
        self.state["tool_registry"] = registry
        _refresh_scoped_delivery_context(self.state, registry)
        self.results.append(result)
        self.recovery_scopes.append(scope)
        self.append(call.call_id, self.render_receipt(call.result) + "\n\n" + self.render_receipt(result))
        return result

    def finish(self):
        if not self.blocks:
            return self.complete(_last_useful_tool_message(self.results))

        if not self.state.get("code_mode_active"):
            self.messages.append({"role": "user", "content": self.blocks})
        return {
            **({"_stalled_read_tools": self.stalled_read_tools} if self.stalled_read else {}),
            "stalled_read_signatures": self.stalled_read_signatures,
            "tool_visual_reference_blocks": list(self.state.get("tool_visual_reference_blocks") or ()),
            "messages": self.messages,
            **self.receipts(),
            "completed_action_results": dict(self.state.get("completed_action_results") or {}),
            "prepared_observations": dict(self.state.get("prepared_observations") or {}),
            "observation_preparations": dict(self.state.get("observation_preparations") or {}),
            "tool_flow_context": self.state.get("tool_flow_context"),
        }


@dataclass(slots=True)
class _ToolCall:
    """A single, validated assistant block and its native execution receipt."""

    call_id: str
    name: str
    arguments: dict
    signature: str = field(init=False)
    spec: Any = None
    invocation: ToolInvocation = field(init=False)
    result: ToolResult = field(init=False)
    pending_approval: dict | None = None
    exact_approval_resume: bool = False
    exact_delete_resume: bool = False
    tracking_mode: str | None = None
    prior_navigation: Any = None
    duration_ms: float = 0
    artifact_snapshot: Any = None
    guarded_result: ToolResult | None = None
    preparation_receipt: dict | None = None
    completed_spec: Any = None
    requires_artifacts: bool = False
    original_artifacts: list[str] = field(default_factory=list)
    defer: bool = False
    source_note: str | None = None
    safe_read_failure: bool = False

    @property
    def cacheable_read(self):
        return (
            getattr(self.spec, "side_effect_class", None) == ToolSideEffectClass.READ
            and getattr(self.spec, "same_request_read_cache", False)
            and self.spec.read_batch_reuse is None
        )


def _proposal(block: dict) -> _ToolCall | str:
    name, call_id, arguments = block.get("name"), block.get("id"), block.get("input")
    if not isinstance(call_id, str) or not call_id.strip():
        return "Model returned a tool call without a valid tool call id."
    if not isinstance(name, str) or not name.strip():
        return "Model returned a tool call without a valid tool name."
    if not isinstance(arguments, dict):
        return f"Model returned invalid arguments for `{name}`."
    return _ToolCall(call_id, name, arguments)


def _reuse_proposal(batch: _ToolBatch, call: _ToolCall):
    from nullion.retained_work_context import INSPECT_TOOL, inspect_retained, inspection_demand, look_counts

    usage = batch.state.setdefault("work_usage", {})
    if call.name == INSPECT_TOOL and batch.state.get("retained_inspection_available"):
        from jsonschema import ValidationError
        from nullion.research_budget import current_budget

        budget = current_budget()
        usage["inspections"] = usage.get("inspections", 0) + 1
        started = time.monotonic()
        demand = batch.inspection_demand
        if demand is not None:
            batch.inspection_demand -= inspection_demand(call.arguments)
        try:
            output = inspect_retained(
                call.arguments,
                batch.results,
                max_chars=batch.inspection_remaining,
                batch_demand=demand,
                source_completed=budget.source_completed if budget is not None else None,
            )
            batch.inspection_remaining -= sum(window.get("shown_chars", 0) for window in output["windows"])
            from nullion.workflow_reasoning import remember_review_inspections

            remember_review_inspections(
                batch.state.setdefault("completion_requirement_contract_cache", {}),
                output["windows"],
                results=batch.results,
                references={},
            )
            inspection = ToolResult("retained-" + uuid4().hex, call.name, "completed", output)
        except (ValueError, TypeError, KeyError, ValidationError):
            from nullion.retained_work_context import inspection_failure_output

            inspection = ToolResult(
                "retained-" + uuid4().hex,
                call.name,
                "failed",
                inspection_failure_output(call.arguments, batch.results),
                "Use a retained current-request invocation id and a valid output JSON pointer/window.",
            )
        batch.state.setdefault("invocation_metadata", {})[inspection.invocation_id] = {
            "tool_use_id": call.call_id,
            "arguments": dict(call.arguments),
            "model_iteration": batch.state.get("iterations"),
        }
        # The record gets counts only. The arguments hold search words and IDs.
        _record_agent_tool_timing(
            batch.store, conversation_id=batch.conversation_id, execution_id=batch.state.get("cleanup_scope"),
            iteration=int(batch.state.get("iterations") or 0),
            invocation=ToolInvocation(inspection.invocation_id, call.name, "", {}), result=inspection,
            duration_ms=(time.monotonic() - started) * 1000, artifact_count=0,
            look=look_counts(call.arguments, inspection.output, batch.results))
        batch.results.append(inspection)
        batch.activity(
            ToolResult(
                inspection.invocation_id,
                call.name,
                inspection.status,
                {"window_count": len(inspection.output.get("windows", ()))},
                inspection.error,
            )
        )
        batch.append(call.call_id, batch.render_receipt(inspection))
        return None
    call.signature = _tool_invocation_signature(tool_name=call.name, tool_input=call.arguments)
    try:
        call.spec = batch.registry.get_spec(call.name)
    except (AttributeError, KeyError):
        call.spec = None
    cached = (batch.state.get("completed_read_results") or {}).get(call.signature)
    if call.cacheable_read and cached is not None:
        batch.bind_reused_receipt(cached, call.call_id, call.arguments)
        batch.append(call.call_id, batch.render_receipt(cached))
        return None
    usage["tool_calls"] = usage.get("tool_calls", 0) + 1
    if (
        call.spec is None
        or call.spec.side_effect_class != ToolSideEffectClass.READ
        or getattr(call.spec, "invalidates_read_cache", False)
    ):
        batch.invalidate_reads()
    # Only replay stored receipts for the exact pending batch being resumed.
    # A later model call, even with the same arguments, uses normal policy.
    receipt = (batch.state.get("pending_tool_receipts") or {}).get(call.call_id)
    if (
        isinstance(receipt, dict)
        and receipt.get("tool_name") == call.name
        and receipt.get("arguments") == call.arguments
    ):
        stored_result = receipt["result"]
        if batch.state.get("code_mode_active"):
            batch.bind_reused_receipt(stored_result, call.call_id, call.arguments)
        batch.append(call.call_id, batch.render_receipt(stored_result))
        return None
    return call


def _has_pending_action(state) -> bool:
    """The request has to do something, such as book. The browser worker may only read and search."""
    checkpoint = state.get("workflow_checkpoint")
    return any(row["kind"] == "action" and row["required"] and row["status"] == "pending"
               for row in (checkpoint.outcomes if checkpoint else {}).values())


def _delivery_tool_context(batch: _ToolBatch, call: _ToolCall) -> dict:
    """Project the current typed delivery state once, including prior calls in this batch."""
    context = dict(batch.state.get("tool_flow_context") or {})
    context.pop("_retained_public_scope_repair", None)
    context["conversation_id"] = batch.conversation_id
    state = {**batch.state, "tool_results": batch.results, "tool_registry": batch.registry}
    requested = _required_attachment_extensions_from_turn_state(state)
    context["requested_artifact_extensions"] = requested
    context["required_embedded_media_extensions"] = _required_embedded_media_extensions_from_turn_state(state)
    for key in ("artifact_extensions", "required_artifact_extensions"):
        if key in context:
            context[key] = requested
    if isinstance(packaging := state.get("artifact_packaging_request"), dict):
        context["artifact_packaging_request"] = packaging
    if context.get("scheduled_task_run"):
        from nullion.scheduled_artifact_contract import scoped_deliverables

        context["saved_scheduled_artifact_deliverables"] = context.get("scheduled_artifact_deliverables")
        context["scheduled_artifact_deliverables"] = list(scoped_deliverables(state))
        if call.name == "email_send" and requested:
            context["required_artifact_extensions"] = requested
    return context


def _unavailable_producers(batch):
    """A failed write method can be replaced, never the requested action or consent."""
    from nullion.tools import native_tool_metadata

    for previous in batch.results:
        facts = previous.output
        if (
            normalize_tool_status(previous.status) == "failed"
            and isinstance(facts, Mapping)
            and facts.get("failure_scope") == "tool"
            and facts.get("terminal_user_action_required") is True
        ):
            spec = native_tool_metadata(batch.registry, previous.tool_name)
            if (
                getattr(spec, "side_effect_class", None) is ToolSideEffectClass.WRITE
                and getattr(spec, "produced_artifact_extensions", ())
                and not getattr(spec, "source_artifact_only", False)
            ):
                yield previous.tool_name


def _package_scope_arguments(arguments, workflow):
    """A local packaging repair cannot declare a second delivery obligation."""
    from collections import Counter

    def identity(row):
        return row["id"] if isinstance(row, dict) and isinstance(row.get("id"), str) else None

    declarations = arguments.get("required_outcomes")
    if not isinstance(declarations, list):
        return arguments
    known = workflow.outcomes if workflow is not None else {}
    ids = Counter(map(identity, declarations))
    redundant = {
        key
        for row in declarations
        if (key := identity(row)) is not None
        and key not in known
        and ids[key] == 1
        and row.get("kind") == "artifact"
        and row.get("required", True) is True
    }
    return {
        **arguments,
        **{
            field: [row for row in rows if identity(row) not in redundant]
            for field in ("required_outcomes", "outcome_updates")
            if isinstance(rows := arguments.get(field), list)
        },
    }


def _recover_local_output_scope(batch, context, arguments, *, speculative=False):
    """A direct source read followed by an unspecified local step has no output plan yet."""
    if (arguments.get("capabilities") != ["local_files"]
            or any(arguments.get(k) for k in ("artifact_extensions", "excluded_artifact_extensions",
                "tool_names", "required_tool_names", "required_outcomes", "source_artifact_delivery_requested",
                "embedded_media_artifact_extensions", "linked_artifact_source", "direct_read_complete_request"))
            or arguments.get("required_embedded_media_extensions") or context.get("required_embedded_media_extensions")
            or context.get("requested_artifact_extensions") or context.get("scheduled_task_run")
            or batch.state.get("is_request_recovery") or getattr(batch.state.get("workflow_checkpoint"), "outcomes", None)
            or not batch.results or not callable(getattr(batch.registry, "artifact_production_tools", None))):
        return arguments
    first = batch.results[0]
    if (first.tool_name != "browser_read_pages" or first.status != "completed"
            or not isinstance(first.output, Mapping) or not first.output.get("documents")
            or any(row.tool_name != "file_read" or row.status != "failed" for row in batch.results[1:])):
        return arguments
    from nullion.attachment_format_graph import _model_attachment_format_plan
    from nullion.workflow_reasoning import structured_check_model_client

    evidence = getattr(batch.registry, "_evidence", None)
    request = getattr(evidence, "submitted_user_message", None) or batch.state.get("user_message")
    if not request or getattr(evidence, "context_linked", False):
        return arguments
    client = _workflow_model_client(batch.state.get("orchestrator"))
    budget = _completion_structured_token_budget(client, 1024)
    timeout = (_completion_review_request_timeout(budget, request_chars=len(request))
               if _model_create_accepts_timeout(getattr(client, "create", None)) else None)
    if speculative and timeout is not None:
        timeout = min(timeout, 15.0)
    plan = _model_attachment_format_plan(
        json.dumps({"current_request": request}, ensure_ascii=False),
        structured_check_model_client(client), max_tokens=budget, timeout=timeout, require_delivery=True)
    if not plan or not plan.extension or not batch.registry.artifact_production_tools((plan.extension,)):
        return arguments
    return {**arguments, "artifact_extensions": [plan.extension],
            **({"embedded_media_artifact_extensions": list(plan.embedded_media_extensions)}
               if plan.embedded_media_extensions else {})}


def _scope_invocation(batch, context, arguments):
    from nullion.retained_work_context import INSPECT_TOOL

    from nullion.turn_context_policy import correctable_action_goals

    state = batch.state
    if not (context.get("scheduled_task_run") or state.get("is_request_recovery")):  # Those keep their first choice.
        context["_correctable_action_goals"] = correctable_action_goals(batch.results, state.get("invocation_metadata") or {})
        context["_nothing_read_yet"] = all(row.tool_name == "request_tool_scope" for row in batch.results)
    context["_runtime_unavailable_artifact_producers"] = list(dict.fromkeys(_unavailable_producers(batch)))
    if state.get("scheduled_artifact_recovery"):
        from nullion.request_outcomes import with_grouped_proofs

        pending_ids = context["scheduled_report_pending_outcome_ids"] = sorted(_scheduled_report_pending_outcomes(state))
        if pending_ids:
            arguments = with_grouped_proofs(arguments, pending_ids, state["workflow_checkpoint"].outcomes)
    if state.get("retained_public_scope_repair") == "requested":
        context["_retained_public_scope_repair"] = True
    if state.get("artifact_packaging_selection_required") and (state.get("artifact_packaging_request") or {}).get(
        "linked_paths"
    ):
        arguments = _package_scope_arguments(arguments, state.get("workflow_checkpoint"))
    resolved = _recover_local_output_scope(batch, context, arguments)
    if resolved is not arguments:
        context["_page_output_plan"] = True
    arguments = resolved
    # The inspector is already offered locally. Only real tool names need discovery.
    removed = False
    if state.get("retained_inspection_available"):
        arguments = dict(arguments)
        for key in ("tool_names", "required_tool_names"):
            names = arguments.get(key)
            if isinstance(names, list) and INSPECT_TOOL in names:
                removed = True
                arguments[key] = [name for name in names if name != INSPECT_TOOL]
                if not arguments[key]:
                    arguments.pop(key)
    return arguments, (
        removed
        and arguments.keys() <= {"capabilities", "reason"}
        and isinstance(arguments.get("capabilities", []), list)
        and isinstance(arguments.get("reason", ""), str)
    )


def _public_page_capture(results, scope):
    """Keep the public capture profile on fresh web follow-ups without rescoping tools."""
    selection = next((row for row in _scope_outputs(reversed(results)) if "available_tools" in row), None)
    if selection is not None:
        # A job, a reminder, the weather or a file beside it changes nothing about reading a public page.
        # Account work can need the browser session that is signed in.
        families = set(selection.get("capabilities") or ())
        return ("web" in families and families.isdisjoint({"connector", "settings", "skill_pack"})
                and "browser_read_pages" in (selection.get("available_tools") or ()))
    if not (getattr(scope, "valid", False) and scope.evidence_policy == "fresh"
            and scope.web_action == "live_research" and not scope.connector_app_ids):
        return False
    tools = set(scope.requested_tool_names).union(scope.required_tool_names)
    return "browser_read_pages" in tools and tools <= BROWSER_PAGE_READERS | {"web_search"}


def read_pages_beside_writer(turn, urls, *, stopped, sites=None, lane=None):
    """Read public pages for an extra link while the answer is written.

    ``lane`` names a browser session of its own, for a read that must not wait for the others.
    The receipt never joins the turn's evidence, so it cannot reopen or widen
    research. Policy, approval and scope checks are unchanged.
    """
    from nullion.langchain_adapters import invoke_scoped_tool
    from nullion.research_budget import separate_allowance
    from nullion.tools import tool_execution_cancellation_scope

    invocation = ToolInvocation(
        invocation_id=f"extra-link-{uuid4().hex}", tool_name="browser_read_pages",
        principal_id=turn.state.get("principal_id") or "",
        arguments={"pages": [{"url": url, "read_kind": "text"} for url in urls],
                   **({"independent_pages": True} if len(urls) > 1 else {})},
        capsule_id=turn.state.get("cleanup_scope"),
        flow_context={"_public_research_page_read": True, **({"_search_result_sites": sites} if sites else {}),
                      **({"browser_session_scope": f"{turn.state.get('cleanup_scope') or uuid4().hex}:{lane}"} if lane else {})})
    started = time.monotonic()
    # Research closes when writing starts. These reads have their own limits.
    with separate_allowance(), tool_execution_cancellation_scope(stopped):
        result = invoke_scoped_tool(invocation, tool_registry=turn.registry,
                                    policy_store=turn.state.get("runtime_store"))
    _record_agent_tool_timing(
        turn.state.get("runtime_store"), conversation_id=str(turn.state.get("conversation_id") or ""),
        iteration=turn.iterations, invocation=invocation, result=result,
        duration_ms=(time.monotonic() - started) * 1000, artifact_count=0,
        execution_id=turn.state.get("cleanup_scope"), stage="extra_links")
    return result if result.status == "completed" and isinstance(result.output, dict) else {}


def _browser_invocation(batch, call, scope, invocation_context, invocation_arguments):
    """Use observed sessions and destinations, never tool-supplied authority."""
    if (
        call.name in BROWSER_PAGE_READERS
        and len(batch.results) == 1
        and _focused_listing_outcome_ids(batch.state, batch.results)
    ):
        invocation_context["_listing_candidate_capture"] = True
    if call.name == "browser_read_pages":
        # A URL-only follow-up can retain the document alongside the normal
        # listing. Pass only destinations the model actually chose to open.
        pages = invocation_arguments.get("pages")
        if (isinstance(pages, list) and not invocation_context.get("scheduled_task_run")
                and not invocation_context.get("prepare_live_observation")
                and invocation_context.get("flow_kind") != "live_tracker"
                and not batch.state.get("is_request_recovery")
                and all(r.tool_name in {"browser_navigate", "web_search", "browser_read_pages"} for r in batch.results)
                and any(r.tool_name == "browser_read_pages" for r in batch.results)):
            from nullion.agent_turn.destinations import _unattempted_public_listing_links

            bare = {p["url"] for p in pages if isinstance(p, dict) and p.keys() == {"url"}
                    and isinstance(p["url"], str)}
            if bare:
                reads = [r for r in batch.results if r.tool_name == "browser_read_pages"]
                pending = _unattempted_public_listing_links(reads, batch.state.get("invocation_metadata") or {})
                invocation_context["_linked_read_urls"] = sorted(bare.intersection(pending))
        if not invocation_context.get("browser_session_id") and invocation_arguments.get("session_id") in (
            None,
            "default",
        ):
            native_read = next(
                (
                    row.output
                    for row in reversed(_current_completed_receipts(batch.results))
                    if row.tool_name == "browser_run_task"
                    and isinstance(row.output, Mapping)
                    and isinstance(row.output.get("strategy"), Mapping)
                    and row.output["strategy"].get("adaptive_browser_started") is False
                    and isinstance(row.output.get("session_id"), str)
                    and row.output["session_id"]
                ),
                None,
            )
            if native_read is not None:
                invocation_context["browser_session_id"] = native_read["session_id"]
    if call.name in BROWSER_PAGE_READERS or call.name == "code_mode":
        invocation_context["_public_research_page_read"] = (
            not invocation_context.get("scheduled_task_run") and _public_page_capture(batch.results, scope)
        )
        if (invocation_context["_public_research_page_read"] and call.name == "browser_read_pages"
                and isinstance(pages, list) and len(pages) > 2):
            from nullion.search_coverage import search_result_sites

            invocation_context["_search_result_sites"] = search_result_sites(
                _current_completed_receipts(batch.results),
                (page.get("url") for page in pages if isinstance(page, dict)))
        if (invocation_context["_public_research_page_read"] and batch.state.get("public_read_batch")
                and batch.state["public_read_batch"][0] == "sources"):
            invocation_context["_listing_candidate_capture"] = True
        if (invocation_context["_public_research_page_read"] and call.name == "browser_read_pages"
                and isinstance(pages, list)):
            from nullion.agent_turn.discovery import _search_batch_coverage_need, pages_beside_results

            if beside := pages_beside_results(batch.state, call.call_id, pages):
                invocation_context["_pages_beside_results"] = beside
            if need := _search_batch_coverage_need(batch.state, batch.results, call.call_id, [
                    page for page in pages if not beside or page.get("url") not in beside]):
                invocation_context["_listing_coverage_need"] = need
        if (call.name == "browser_read_pages" and isinstance(pages, list) and len(pages) == 1
                and isinstance(pages[0], dict) and pages[0].keys() == {"url"}
                and not batch.state.get("is_request_recovery")
                and not invocation_context.get("scheduled_task_run")
                and not invocation_context.get("browser_session_id")
                and not getattr(scope, "connector_app_ids", ())
                and call.spec and call.spec.side_effect_class == ToolSideEffectClass.READ
                and not call.spec.requires_approval and set(call.spec.capability_tags) == {"web"}
                and (not batch.results or (invocation_context["_public_research_page_read"]
                     and all(row.tool_name == "request_tool_scope" for row in batch.results)))):
            from nullion.task_frames import extract_url_target

            # A direct registered web read can precede scope expansion. Bind this option
            # only to the current supplied target, never to evidence from a prior call.
            targets = (extract_url_target(token, preserve_fragment=True)
                       for token in str(batch.state.get("user_message") or "").split())
            if any(target and target.value == pages[0]["url"] for target in targets):
                invocation_context["_supplied_page_content"] = True
    browser_mode = call.arguments.get("execution_kind") if call.name == "browser_run_task" else None
    if browser_mode:
        from nullion.agent_turn.discovery import SITE_WORKER, SITE_WORKER_SECONDS

        if str(call.call_id).startswith(SITE_WORKER):
            invocation_context["_browser_task_seconds"] = SITE_WORKER_SECONDS
    if call.name == "browser_run_task" and browser_mode in (
        None,
        "read",
        "native_controls",
        "adaptive_interaction",
    ):
        from nullion.plugins.browser_plugin.browser_reads import (
            observed_interaction_url,
            opened_page_url,
        )

        discovered_entry = (
            call.name in _scope_required_tool_names(batch.registry, batch.results)
            and not getattr(scope, "source_artifact_delivery_requested", False)
            and not invocation_context["requested_artifact_extensions"]
            and not call.arguments.get("read_urls")
            and not call.arguments.get("independent_pages")
            and any(
                result.tool_name == "web_search"
                and result.status == "completed"
                and isinstance(result.output, dict)
                and result.output.get("result_kind") == "public_search_results"
                and result.output.get("results")
                for result in batch.results
            )
        )
        interaction_url = call.arguments.get("url")
        if interaction_url and interaction_url == invocation_context.get("resumed_browser_page"):
            invocation_arguments = {**invocation_arguments, "execution_kind": "native_controls"}
            browser_mode = "native_controls"
            invocation_context["_grounded_browser_interaction_url"] = interaction_url
        invocation_context["_browser_entry_after_discovery"] = discovered_entry
        if (
            (discovered_entry or browser_mode in ("native_controls", "adaptive_interaction"))
            and isinstance(interaction_url, str)
        ):
            grounded = observed_interaction_url(
                interaction_url,
                request=invocation_context.get("current_user_request") or batch.state.get("user_message"),
                results=batch.results,
            )
            if grounded:
                invocation_context["_grounded_browser_interaction_url"] = interaction_url
            # The plan's step count settles the route here, once. Only the worker
            # takes several actions in one call. The tool follows this decision.
            # An address the model chose itself counts only once this call's own
            # page read has opened it. After a search, it must be a search result.
            steps = invocation_arguments.get("max_steps")
            if ((grounded or not discovered_entry) and type(steps) is int and steps > 1
                    and not (browser_mode == "native_controls" and _has_pending_action(batch.state))
                    and browser_mode in ("native_controls", "adaptive_interaction")
                    and interaction_url != invocation_context.get("resumed_browser_page")):
                invocation_context["_planned_browser_steps"] = "supplied" if grounded else "when_read"
                if browser_mode == "native_controls":
                    invocation_arguments = {key: value for key, value in invocation_arguments.items()
                                            if key not in {"ready_text", "ready_selector"}}
                    invocation_arguments["execution_kind"] = "adaptive_interaction"
                    invocation_arguments.setdefault("interaction_reason", f"The plan allows {steps} actions on this page.")
            elif grounded and discovered_entry and (browser_mode is None or browser_mode == "adaptive_interaction" and (
                    not str(invocation_arguments.get("interaction_reason") or "").strip()
                    or not opened_page_url(interaction_url, results=batch.results))):
                # A search found this page and nothing has opened it yet, or no
                # interaction is named. Show its controls before anything else.
                invocation_arguments = {**invocation_arguments, "execution_kind": "native_controls"}
    if call.name in {"browser_open", "browser_screenshot", "browser_close"} and not any(
        result.tool_name.startswith("browser_") for result in batch.results
    ):
        from nullion.task_frames import extract_url_target

        if extract_url_target(batch.user_message) is None:
            previous = conversation_navigation(batch.store, batch.conversation_id)
            raw_session = invocation_arguments.get("session_id")
            if previous is not None and raw_session in (None, "", "default", previous.output["session_id"]):
                call.prior_navigation = previous
                invocation_context["browser_session_id"] = previous.output["session_id"]
    return invocation_arguments


def _prepare_invocation(batch: _ToolBatch, call: _ToolCall, block: dict):
    invocation_arguments = _with_structured_output_path_from_turn(
        call.name,
        call.arguments,
        user_message=batch.state.get("user_message") or batch.user_message,
    )
    invocation_context = _delivery_tool_context(batch, call)
    scope = getattr(batch.registry, "turn_tool_scope_decision", None)
    if "source_step_context" in getattr(call.spec, "capability_tags", ()):
        invocation_context["prior_source_steps"] = _prior_source_step_context(batch.results)
    if batch.state.get("code_mode_active") and batch.state.get("code_mode_session_id"):
        invocation_context["_active_code_mode_session_id"] = batch.state["code_mode_session_id"]
    scope_inspection_only = False
    if call.name == "request_tool_scope":
        from nullion.agent_turn.discovery import without_saved_details

        invocation_arguments, scope_inspection_only = _scope_invocation(
            batch, invocation_context, without_saved_details(batch.state, invocation_arguments)
        )
    elif call.name in BROWSER_PAGE_READERS or call.name in {
        "code_mode",
        "browser_run_task",
        "browser_open",
        "browser_screenshot",
        "browser_close",
    }:
        invocation_arguments = _browser_invocation(batch, call, scope, invocation_context, invocation_arguments)
    call.tracking_mode = getattr(scope, "tracking_mode", None)
    if call.tracking_mode == "live":
        invocation_context["prepare_live_observation"] = True
    if getattr(call.spec, "source_artifact_extensions", ()):
        invocation_context["source_artifact_delivery_requested"] = bool(
            getattr(scope, "source_artifact_delivery_requested", False) or capture_only_scope(scope, batch.results)
        )
    if call.name == "create_live_tracker":
        _restore_live_observation_preparations(batch.state, batch.results, batch.registry)
        invocation_context["prepared_observations"] = dict(batch.state.get("prepared_observations") or {})
        invocation_context["observation_preparations"] = dict(batch.state.get("observation_preparations") or {})
    _bind_invocation(batch, call, invocation_context, invocation_arguments)
    return _preflight_invocation(batch, call, block.get("input_error"), scope_inspection_only)


def _bind_invocation(batch, call, invocation_context, invocation_arguments):
    native_invocation_id = f"orchestrator-{uuid4().hex}"
    call.pending_approval = (batch.state.get("pending_approval_invocations") or {}).get(call.call_id)
    call.exact_approval_resume = (
        call.pending_approval is not None
        and call.pending_approval["tool_name"] == call.name
        and call.pending_approval["arguments"] == call.arguments
    )
    if call.exact_approval_resume:
        native_invocation_id = call.pending_approval["invocation_id"]
    call.exact_delete_resume = (
        call.name == "delete_cron"
        and call.exact_approval_resume
        and call.pending_approval.get("exact_arguments") is True
        and invocation_arguments == call.pending_approval["arguments"]
    )
    invocation_context.pop("_exact_delete_resume_approval_id", None)
    if call.exact_delete_resume:
        invocation_context["_exact_delete_resume_approval_id"] = call.pending_approval["approval_id"]
    call.invocation = ToolInvocation(
        invocation_id=native_invocation_id,
        tool_name=call.name,
        principal_id=batch.principal_id,
        arguments=invocation_arguments,
        capsule_id=batch.cleanup_scope,
        flow_context=invocation_context or None,
        progress_callback=(lambda counts, operation_id=native_invocation_id: batch.progress(counts, operation_id))
        if batch.state.get("foreground_event_callback") is not None
        else None,
    )
    from nullion.tools import with_observed_artifact_reference_urls

    call.invocation = with_observed_artifact_reference_urls(
        call.invocation, batch.results, registry=batch.registry
    )
    batch.state.setdefault("invocation_metadata", {})[call.invocation.invocation_id] = {
        "tool_use_id": call.call_id,
        "arguments": dict(
            invocation_arguments
            if call.name == "request_tool_scope" and (invocation_context.get("artifact_packaging_request")
                or "proofs" in call.arguments)
            else call.arguments
        ),
        "model_iteration": batch.state.get("iterations"),
    }


def _preflight_invocation(batch, call, argument_error, scope_inspection_only):
    # Provider protocol errors are not planning/quality verdicts. Reject
    # them before scope, approval, semantic review, or execution, then let
    # the existing model round repair the call from its registered schema.
    argument_failure = None
    if isinstance(argument_error, Mapping) and argument_error.get("code") == TOOL_NOT_IN_STEP:
        argument_failure = ToolResult(
            call.invocation.invocation_id,
            call.name,
            "failed",
            {"reason": TOOL_NOT_IN_STEP, "executed": False},
            "This tool is not available in this step. Use one of the available tools, or answer.",
        )
    elif isinstance(argument_error, Mapping):
        diagnostics = {
            key: argument_error[key]
            for key in ("code", "argument_chars", "argument_digest", "offset", "completion_reason")
            if key in argument_error
        }
        argument_failure = ToolResult(
            call.invocation.invocation_id,
            call.name,
            "failed",
            {
                "reason": "invalid_tool_arguments",
                "executed": False,
                "validation": diagnostics,
                "recovery": {
                    "kind": "correct_arguments",
                    "retry_tool_name": call.name,
                    "argument_constraints": {"type": "object"},
                    "instruction": "Return complete JSON matching the registered tool schema. "
                    "Use a shorter complete implementation or split long work into complete, schema-valid calls. "
                    "Reuse completed source reads; do not restart research.",
                },
            },
            "The model returned an incomplete or malformed tool call; no action was executed.",
        )
    elif scope_inspection_only:
        call.result = ToolResult(
            call.invocation.invocation_id,
            call.name,
            "completed",
            {
                "scope_changed": False,
                "suppress_activity": True,
                "message": "The retained evidence inspector is already available. Use it through the offered tool interface.",
            },
        )
        batch.results.append(call.result)
        batch.append(call.call_id, batch.render_receipt(call.result))
        return None
    else:
        checker = getattr(batch.registry, "preflight_arguments", None)
        if callable(checker):
            try:
                argument_failure = checker(call.invocation)
            except KeyError:
                pass  # Unknown tools retain the existing scope recovery.
    if argument_failure is not None:
        batch.results.append(argument_failure)
        batch.activity(argument_failure)
        if batch.store is not None:
            _record_agent_tool_timing(
                batch.store,
                conversation_id=batch.conversation_id,
                execution_id=batch.state.get("cleanup_scope"),
                iteration=int(batch.state.get("iterations") or 0),
                invocation=call.invocation,
                result=argument_failure,
                duration_ms=0.0,
                artifact_count=0,
            )
        batch.append(call.call_id, batch.render_receipt(argument_failure))
        return None
    return call


def _apply_proposed_scope(batch: _ToolBatch, call: _ToolCall, apply_scope_request):
    from nullion.turn_context_policy import start_waits_for_change

    batch.activity(
        ToolResult(
            invocation_id=call.invocation.invocation_id,
            tool_name=call.name,
            status="running",
            output={"suppress_activity": True},
        )
    )
    confirmation_notice = _adopt_browser_confirmation(batch.state, batch.registry, call.invocation)
    if confirmation_notice:
        flow = batch.state.get("tool_flow_context") or {}
        call.invocation = replace(
            call.invocation,
            flow_context={
                **(call.invocation.flow_context or {}),
                **{key: flow[key] for key in ("browser_session_id", "resumed_browser_page", "browser_action_confirmed",
                                          "browser_action_repeats")
                   if key in flow},
            },
        )
        batch.messages.append({"role": "system", "content": [{"type": "text", "text": confirmation_notice}]})
    tool_started_at = time.perf_counter()
    call.result, widened_registry = apply_scope_request(call.invocation)
    if start_waits_for_change(widened_registry, batch.results):
        widened_registry = batch.registry
        call.result = ToolResult(call.invocation.invocation_id, call.name, "denied",
                                 {"reason": "change_not_completed", "executed": False, "suppress_activity": True},
                                 "Make the planned change to the job first. It can be started after that change has completed.")
    if call.result.status == "completed" and (call.invocation.flow_context or {}).get("_page_output_plan"):
        batch.recovery_scopes.append(f"page-output-plan:{call.result.invocation_id}")
    evidence = getattr(batch.registry, "_evidence", None)
    submitted_request = getattr(evidence, "submitted_user_message", None)
    if (
        call.result.status == "completed"
        and isinstance(call.result.output, dict)
        and (
            call.result.output.get("source_choice_requested") is True
            or (
                call.result.output.get("source_selection_required") is True
                and call.result.output.get("connector_source_evidence_required") is True
                and isinstance(submitted_request, str)
                and bool(submitted_request.strip())
            )
        )
    ):
        from nullion.source_selection import (
            SOURCE_CHOICE_CHECK_TOKENS,
            selected_read_sources,
        )
        from nullion.turn_context_policy import quoted_other_chat_request

        sources = call.result.output.get("available_sources") or ()
        prior = next(
            (
                row.output
                for row in reversed(batch.results)
                if row.tool_name == call.name
                and isinstance(row.output, dict)
                and row.output.get("reason")
                in {"source_choice_already_selected", "source_choice_check_unavailable"}
            ),
            None,
        )
        original_request = (
            submitted_request if isinstance(submitted_request, str) else str(batch.state.get("user_message") or "")
        )
        check_client = _workflow_model_client(batch.state.get("orchestrator"))
        budget = _completion_structured_token_budget(check_client, SOURCE_CHOICE_CHECK_TOKENS)
        timeout = (
            _completion_review_request_timeout(budget, request_chars=len(original_request))
            if _model_create_accepts_timeout(getattr(check_client, "create", None))
            else None
        )
        repeated_unavailable_check = bool(prior and prior.get("reason") == "source_choice_check_unavailable")
        selected = (
            None
            if repeated_unavailable_check
            else tuple(prior["selected_read_tools"])
            if prior is not None
            else selected_read_sources(
                check_client, original_request, sources, registry=batch.registry, timeout=timeout, max_tokens=budget,
                earlier_request=quoted_other_chat_request(evidence, call.invocation.arguments.get("source_evidence")),
            )
        )
        if selected is None:
            call.result = ToolResult(
                call.invocation.invocation_id,
                call.name,
                "failed",
                {
                    "reason": "source_choice_check_unavailable",
                    "executed": False,
                    "suppress_activity": True,
                    "recovery": {
                        "kind": "correct_arguments",
                        "retry_tool_name": call.name,
                        "approval_bypass": False,
                        "instruction": "Recheck the current request. If the user selected several account "
                        "reads, request each exact read with the user's quoted source evidence. "
                        "Request a change the user asked for, such as sending, the same way with its exact tool. "
                        "Use a metadata-only choice only if the user asks to choose first.",
                    },
                },
                error="The account source-choice check did not return a decision.",
            )
            if repeated_unavailable_check:
                batch.results.append(call.result)
                if batch.store is not None:
                    _record_agent_tool_timing(
                        batch.store,
                        conversation_id=batch.conversation_id,
                        execution_id=batch.state.get("cleanup_scope"),
                        iteration=int(batch.state.get("iterations") or 0),
                        invocation=call.invocation,
                        result=call.result,
                        duration_ms=(time.perf_counter() - tool_started_at) * 1000,
                        artifact_count=0,
                    )
                return batch.failed("The account source check couldn't complete. The lookup is still pending.")
        elif selected:
            # Reuse the verified read route through the normal scope gate.
            # The rejected choice cannot carry outcome, refresh, or write arguments.
            read_scope = replace(
                call.invocation,
                arguments={
                    "capabilities": ["connector"],
                    "tool_names": list(selected),
                    "required_tool_names": list(selected),
                    "source_user_requested": True,
                    "source_evidence": submitted_request,
                },
            )
            scoped_result, read_registry = (
                apply_scope_request(read_scope)
                if isinstance(submitted_request, str) and submitted_request.strip()
                else (call.result, widened_registry)
            )
            if (
                scoped_result.status == "completed"
                and isinstance(scoped_result.output, dict)
                and scoped_result.output.get("source_evidence_verified") is True
                and scoped_result.output.get("connector_source_user_requested") is True
                and set(selected).issubset(scoped_result.output.get("selected_tool_names") or ())
                and set(selected).issubset(scoped_result.output.get("required_tool_names") or ())
            ):
                call.result = replace(
                    scoped_result,
                    output={
                        **scoped_result.output,
                        "recovered_source_choice": True,
                    },
                )
                widened_registry = read_registry
            else:
                call.result = ToolResult(
                    call.invocation.invocation_id,
                    call.name,
                    "failed",
                    {
                        "reason": "source_choice_already_selected",
                        "executed": False,
                        "suppress_activity": True,
                        "selected_read_tools": list(selected),
                        "recovery": {
                            "kind": "correct_arguments",
                            "retry_tool_name": call.name,
                            "approval_bypass": False,
                            "instruction": "The request already identifies its account source by function. "
                            "Request the listed exact read routes with source_user_requested=true "
                            "and source_evidence quoting the user's request.",
                        },
                    },
                    error="The current request already selects its account read source.",
                )
        else:
            batch.results.append(call.result)
            if batch.store is not None:
                _record_agent_tool_timing(
                    batch.store,
                    conversation_id=batch.conversation_id,
                    execution_id=batch.state.get("cleanup_scope"),
                    iteration=int(batch.state.get("iterations") or 0),
                    invocation=call.invocation,
                    result=call.result,
                    duration_ms=(time.perf_counter() - tool_started_at) * 1000,
                    artifact_count=0,
                )
            if selection := pending_source_selection([call.result]):
                return batch.complete(selection.reply)
    if (
        call.result.status == "completed"
        and call.invocation.arguments.get("research_refresh") is True
        and call.invocation.arguments.get("source_choice_requested") is not True
    ):
        from nullion.research_budget import current_budget

        if (budget := current_budget()) is not None:
            budget.reads.clear()
        batch.invalidate_reads()
    call.duration_ms = (time.perf_counter() - tool_started_at) * 1000
    batch.registry = widened_registry
    batch.state["tool_registry"] = widened_registry
    _refresh_scoped_delivery_context(batch.state, widened_registry)
    new_policy = getattr(getattr(widened_registry, "turn_tool_scope_decision", None), "evidence_policy", None)
    flow_context = batch.state.get("tool_flow_context") or {}
    if (call.result.status == "completed" and new_policy == "fresh"
            and (flow_context.get("retained_read_context") or {}).get("evidence_policy") in ("retained", "mixed")):
        # The plan replaced the earlier pages, so a retry or a review must not count on them.
        batch.state["tool_flow_context"] = {
            key: value for key, value in flow_context.items() if key != "retained_read_context"}
    if call.result.status == "completed" and new_policy in ("retained", "mixed"):
        selected_ids = set(call.result.output.get("selected_retained_receipt_ids", ()))
        selected_parent_results = [
            receipt
            for receipt in batch.state.get("undecided_parent_results", ())
            if receipt.invocation_id in selected_ids
        ]
        if selected_parent_results:
            batch.results.extend(selected_parent_results)
            batch.state["undecided_parent_results"] = []
            flow_context = dict(batch.state.get("tool_flow_context") or {})
            provenance = flow_context["retained_read_context"]["records"]
            flow_context["retained_read_context"] = {
                "evidence_policy": new_policy,
                "records": {
                    receipt.invocation_id: provenance[receipt.invocation_id] for receipt in selected_parent_results
                },
            }
            batch.state["tool_flow_context"] = flow_context
            selection_message = batch.state.get("parent_observation_selection_message")
            if selection_message is not None and selection_message in batch.messages:
                full_evidence = _continuation_model_evidence_message(
                    selected_parent_results,
                    provenance=flow_context["retained_read_context"],
                    registry=batch.registry,
                )
                if full_evidence is not None:
                    batch.messages[batch.messages.index(selection_message)] = full_evidence
    batch.results.append(call.result)
    checkpoint = batch.state.get("workflow_checkpoint")
    if (checkpoint is not None and checkpoint.outcomes) or any(
        key in call.invocation.arguments for key in ("required_outcomes", "outcome_updates")
    ):
        from nullion.workflow_recovery import observe_state, persist_state

        outcome_state = {**batch.state, "tool_results": batch.results}
        if call.result.status == "completed" and not _state_is_scheduled_task_run(batch.state):
            from nullion.agent_turn.tool_step import _SAVED_FILE_SELECTED, bind_cited_saved_file

            goal, saved, sent_at = bind_cited_saved_file(outcome_state, checkpoint, call.invocation.arguments)
            if saved:
                batch.artifacts = list(dict.fromkeys([*batch.artifacts, *saved]))
                call.result.output["message"] = " ".join(filter(None, (
                    call.result.output.get("message"), _SAVED_FILE_SELECTED, sent_at and f"It was sent at {sent_at}.")))
                call.result.response_requirements = {
                    **(call.result.response_requirements or {}), "_saved_file_goal": goal}
        if (checkpoint := observe_state(outcome_state)) is not None:
            batch.state["workflow_checkpoint"] = checkpoint
            persist_state(outcome_state)
            from nullion.research_budget import current_budget

            if (budget := current_budget()) is not None:
                budget.configure(widened_registry, getattr(widened_registry, "turn_tool_scope_decision", None))
    batch.activity(call.result)
    if batch.store is not None:
        _record_agent_tool_timing(
            batch.store,
            conversation_id=batch.conversation_id,
            execution_id=batch.state.get("cleanup_scope"),
            iteration=int(batch.state.get("iterations") or 0),
            invocation=call.invocation,
            result=call.result,
            duration_ms=call.duration_ms,
            artifact_count=0,
        )
    decision = getattr(batch.registry, "turn_tool_scope_decision", None)
    if call.result.status == "completed":
        if getattr(decision, "allow_web_tools", False) and (
            confirmation := _prepared_browser_confirmation(
                batch.state,
                batch.registry,
                batch.results,
                call.invocation.arguments.get("browser_action_confirmation"),
            )
        ):
            if not isinstance(confirmation, str):
                menu, pending = confirmation
                return batch.clarify(menu, pending=pending)
            batch.append(call.call_id, confirmation)
            return None
        question = call.invocation.arguments.get("browser_details_question")
        if (getattr(decision, "allow_web_tools", False) and isinstance(question, str) and question.strip()
                and not _state_is_scheduled_task_run(batch.state) and _has_pending_action(batch.state)):
            from nullion.redaction import redact_text

            return batch.complete(redact_text(question.strip()), response_fulfilled=False, changes={
                "response_presentation": {"kind": "clarification", "needs_input": True}})
    if choice := batch.requested_input(call):
        return choice
    recovery_started_at = time.perf_counter()
    scope_recovery_update = (
        None
        if batch.state.get("code_mode_active")
        else _maybe_widen_scope_after_missing_connector_app_scope(
            batch.state,
            result=call.result,
            tool_registry=batch.registry,
            tool_recovery_scopes_attempted=batch.recovery_scopes,
        )
    )
    if scope_recovery_update is not None:
        recovery_duration_ms = (time.perf_counter() - recovery_started_at) * 1000
        scope_result = batch.recovered_scope(call, scope_recovery_update)
        recovery_scope = scope_recovery_update[2]
        batch.activity(scope_result)
        if batch.store is not None:
            _record_agent_tool_timing(
                batch.store,
                conversation_id=batch.conversation_id,
                execution_id=batch.state.get("cleanup_scope"),
                iteration=int(batch.state.get("iterations") or 0),
                invocation=ToolInvocation(
                    invocation_id=str(scope_result.invocation_id),
                    tool_name=str(scope_result.tool_name),
                    principal_id=batch.principal_id,
                    arguments={"capabilities": [part for part in recovery_scope.split("+") if part]},
                    capsule_id=batch.cleanup_scope,
                ),
                result=scope_result,
                duration_ms=recovery_duration_ms,
                artifact_count=0,
            )
        return None
    batch.append(call.call_id, batch.render_receipt(call.result))
    return None


def _guard_proposal(batch: _ToolBatch, call: _ToolCall):
    if call.signature in batch.stalled_read_signatures:
        skipped = ToolResult(
            call.invocation.invocation_id,
            call.name,
            "failed",
            {"reason": "repeated_read_skipped", "executed": False},
            "This read with the same arguments already failed repeatedly. Use retained findings or another source.",
        )
        batch.results.append(skipped)
        batch.activity(skipped)
        batch.append(call.call_id, batch.render_receipt(skipped))
        return None
    from nullion.code_mode import enabled as code_mode_enabled
    from nullion.code_mode import unconfirmed_write_retry

    if code_mode_enabled() and (
        replay_block := unconfirmed_write_retry(call.invocation, call.arguments, batch.results)
    ):
        batch.results.append(replay_block)
        batch.activity(replay_block)
        batch.append(call.call_id, batch.render_receipt(replay_block))
        return None
    completed_action = (batch.state.get("completed_action_results") or {}).get(call.signature)
    if completed_action is not None and (
        _state_is_scheduled_task_run(batch.state)
        or batch.state.get("is_request_recovery")
        or getattr(call.spec, "replay_safe_after_completion", False)
    ):
        # Reuse a runtime action receipt when continuing this
        # same run. New arguments still pass through normal policy and
        # approval checks. Actions without structured receipts are excluded.
        if batch.state.get("code_mode_active"):
            batch.bind_reused_receipt(completed_action, call.call_id, call.arguments)
        batch.append(call.call_id, batch.render_receipt(completed_action))
        return None
    artifact_search_guarded_result = _artifact_file_search_budget_guard_result(
        call.invocation,
        state={**batch.state, "tool_registry": batch.registry, "tool_results": batch.results},
        tool_results=batch.results,
    )
    if artifact_search_guarded_result is not None:
        batch.results.append(artifact_search_guarded_result)
        batch.activity(artifact_search_guarded_result)
        batch.registry = _block_tools_for_recovery(batch.registry, {"file_search"})
        batch.state["tool_registry"] = batch.registry
        if batch.store is not None:
            _record_agent_tool_timing(
                batch.store,
                conversation_id=batch.conversation_id,
                execution_id=batch.state.get("cleanup_scope"),
                iteration=int(batch.state.get("iterations") or 0),
                invocation=call.invocation,
                result=artifact_search_guarded_result,
                duration_ms=0.0,
                artifact_count=0,
            )
        batch.append(call.call_id, batch.render_receipt(artifact_search_guarded_result))
        return None
    if _planned_scheduler_creation(call.invocation, batch.results, batch.state.get("workflow_checkpoint")):
        call.invocation = replace(call.invocation, flow_context={
            **(call.invocation.flow_context or {}), "allow_multiple_scheduler_creations": True})
    if _planned_start_after_change(call.invocation, batch.results, batch.state.get("workflow_checkpoint"), batch.registry):
        call.invocation = replace(call.invocation, flow_context={
            **(call.invocation.flow_context or {}), "allow_scheduler_run_after_mutation": True})
    scheduler_mutation_guarded_result = _scheduler_creation_guard_result(call.invocation, batch.results)
    if scheduler_mutation_guarded_result is not None:
        batch.results.append(scheduler_mutation_guarded_result)
        batch.activity(scheduler_mutation_guarded_result)
        if batch.store is not None:
            _record_agent_tool_timing(
                batch.store,
                conversation_id=batch.conversation_id,
                execution_id=batch.state.get("cleanup_scope"),
                iteration=int(batch.state.get("iterations") or 0),
                invocation=call.invocation,
                result=scheduler_mutation_guarded_result,
                duration_ms=0.0,
                artifact_count=0,
            )
        batch.append(call.call_id, batch.render_receipt(scheduler_mutation_guarded_result))
        return None
    scheduler_scope_guarded_result = _scheduler_scope_guard_result(call.invocation, batch.registry)
    if scheduler_scope_guarded_result is not None:
        if batch.state.get("code_mode_active") or not _should_hide_guarded_tool_result(
            scheduler_scope_guarded_result
        ):
            batch.results.append(scheduler_scope_guarded_result)
            batch.activity(scheduler_scope_guarded_result)
        batch.append(call.call_id, batch.render_receipt(scheduler_scope_guarded_result))
        return None
    if not call.exact_approval_resume and not _state_is_scheduled_task_run(batch.state):
        unclear = unclear_saved_item(call.invocation, batch.registry, batch.results, batch.store)
        if unclear is not None:
            batch.results.append(unclear)
            batch.activity(unclear)
            batch.append(call.call_id, batch.render_receipt(unclear))
            return None
    current_scope_guarded_result = _current_scope_guard_result(call.invocation, batch.registry)
    if current_scope_guarded_result is not None:
        if batch.state.get("code_mode_active") or not _should_hide_guarded_tool_result(
            current_scope_guarded_result
        ):
            batch.results.append(current_scope_guarded_result)
            batch.activity(current_scope_guarded_result)
        batch.append(call.call_id, batch.render_receipt(current_scope_guarded_result))
        return None
    if not call.exact_approval_resume:
        deferred = _scheduled_source_write_guard(
            batch.state,
            call.invocation,
            batch.registry,
            batch.results,
            model_visible_count=batch.model_visible_count,
        )
        if deferred is not None:
            batch.results.append(deferred)
            if deferred.status == "failed":
                return batch.failed(deferred.output["final_text"])
            batch.append(call.call_id, batch.render_receipt(deferred))
            return None
    mixed_account_write_guarded_result = _same_domain_mixed_account_write_guard_result(
        call.invocation,
        tool_registry=batch.registry,
        tool_results=batch.results,
        policy_store=batch.store,
    )
    if mixed_account_write_guarded_result is not None:
        batch.results.append(mixed_account_write_guarded_result)
        batch.activity(mixed_account_write_guarded_result)
        output = (
            mixed_account_write_guarded_result.output
            if isinstance(mixed_account_write_guarded_result.output, Mapping)
            else {}
        )
        return batch.complete(str(output.get("final_text") or "Done."))

    if _is_deduped_read_only_completion_tool(call.name) and call.signature in batch.read_signatures:
        cached = _completed_tool_result_for_signature(
            batch.results,
            invocation_signature=call.signature,
            completed_invocation_signatures=batch.read_signatures,
            invocation_metadata=batch.state.get("invocation_metadata") or {},
        )
        if cached is not None:
            if batch.state.get("code_mode_active"):
                batch.bind_reused_receipt(cached, call.call_id, call.arguments)
            note = (
                "Use this existing scheduled-task evidence to write the final scheduled-task result. "
                "Do not repeat the same read-only tool call and do not deliver a generic list of raw source rows."
                if _state_is_scheduled_task_run(batch.state)
                else "Use this existing connected-account evidence to answer the original request. "
                "Do not repeat the same read-only tool call, and do not treat the source listing itself "
                "as the final answer unless it directly resolves the user request."
            )
            batch.append(call.call_id, batch.render_receipt(cached) + "\n\n" + note)
            return None
    return call


def _begin_invocation(batch: _ToolBatch, call: _ToolCall):
    """Announce one admitted call and let the runtime answer it before dispatch."""
    call.artifact_snapshot = (
        _artifact_root_snapshot(batch.store, principal_id=batch.principal_id)
        if call.name == "terminal_exec" and batch.store is not None
        else None
    )
    batch.activity(
        ToolResult(
            invocation_id=call.invocation.invocation_id,
            tool_name=call.name,
            status="running",
            output={},
        )
    )
    from nullion.runtime_source_retention import retained_runtime_source_cleanup_result

    retained_cleanup = retained_runtime_source_cleanup_result(
        call.invocation, batch.results, registry=batch.registry
    )
    scoped_delivery = getattr(batch.registry, "turn_tool_scope_decision", None)
    guarded_result = retained_cleanup or artifact_media_plain_replacement_guard_result(
        call.invocation,
        batch.results,
        required_embedded_media_extensions=_required_embedded_media_extensions_from_turn_state(batch.state),
        declared_artifact_extensions=_required_attachment_extensions_from_turn_state(batch.state),
        source_artifact_delivery_requested=(
            getattr(scoped_delivery, "source_artifact_delivery_requested", None)
            if getattr(scoped_delivery, "valid", False)
            else None
        ),
    )
    if guarded_result is None:
        from nullion.artifact_lifecycle import local_artifact_download_recovery

        guarded_result = local_artifact_download_recovery(call.invocation, batch.results)
    if guarded_result is None:
        from nullion.artifact_lifecycle import artifact_read_reference_recovery

        guarded_result = artifact_read_reference_recovery(call.invocation, batch.results, registry=batch.registry)
    if guarded_result is None:
        from nullion.artifact_lifecycle import artifact_deletion_recovery

        guarded_result = artifact_deletion_recovery(call.invocation, batch.results, registry=batch.registry)
    if guarded_result is None:
        guarded_result = _email_attachment_artifact_preflight_guard_result(
            batch.state,
            invocation=call.invocation,
            artifacts=batch.artifacts,
        )
    if guarded_result is None and call.name == "delete_cron":
        from nullion.scheduler_deletion_contract import scheduler_deletion_guard_result

        guarded_result = scheduler_deletion_guard_result(
            call.invocation,
            user_message=str(batch.state.get("user_message") or batch.user_message),
            model_client=_workflow_model_client(batch.state.get("orchestrator")),
            runtime_store=batch.store,
            conversation_id=batch.state.get("conversation_id"),
            exact_approval_resume=call.exact_delete_resume,
        )
    if guarded_result is None and not call.exact_approval_resume:
        from nullion.agent_turn.discovery import held_address_result

        guarded_result = held_address_result({**batch.state, "tool_results": batch.results}, call.invocation)
    if guarded_result is None:
        guarded_result = _browser_active_workflow_reset_guard_result(call.invocation, batch.results)
    call.guarded_result = guarded_result
    return batch.cancellation()


def _dispatch_invocation(call: _ToolCall, registry, store):
    """Run one admitted call. Touches only this call, never the shared batch."""
    started_at = time.perf_counter()
    if call.guarded_result is not None:
        call.result = call.guarded_result
    else:
        try:
            from nullion.langchain_adapters import invoke_scoped_tool

            call.result = invoke_scoped_tool(call.invocation, tool_registry=registry, policy_store=store)
        except KeyError as exc:
            call.result = ToolResult(
                invocation_id=call.invocation.invocation_id,
                tool_name=call.invocation.tool_name,
                status="failed",
                output={
                    "reason": "unknown_tool",
                    "requested_tool_name": call.invocation.tool_name,
                    "suppress_activity": True,
                },
                error=str(exc),
            )
    call.duration_ms = (time.perf_counter() - started_at) * 1000


def _keep_pages_of_blocked_visit(batch, call):
    """Give the pages of a blocked site visit a receipt of their own, before the visit's, which stays the latest step.

    A program pairs its receipts with its steps one by one, so it gets none. Neither does a request for an action,
    because no page read may look like a step of it.
    """
    from nullion.source_observation_contract import pages_of_blocked_visit

    checkpoint = batch.state.get("workflow_checkpoint")
    if (batch.state.get("code_mode_active") or call.guarded_result is not None
            or any(row["kind"] == "action" for row in (checkpoint.outcomes if checkpoint else {}).values())):
        return
    if pages := pages_of_blocked_visit(call.result, f"visit-pages-{uuid4().hex}"):
        batch.state.setdefault("invocation_metadata", {})[pages.invocation_id] = {
            "tool_use_id": pages.invocation_id, "arguments": {"pages": [
                {"url": page["requested_url"], "read_kind": "text"} for page in pages.output["pages"]]},
            "model_iteration": batch.state.get("iterations"),
        }
        batch.results.append(pages)


def _receive_invocation(batch: _ToolBatch, call: _ToolCall):
    """Record one returned receipt in the shared batch, in proposal order."""
    from nullion.code_mode import enabled as code_mode_enabled
    from nullion.code_mode import remember_unconfirmed_write

    guarded_result = call.guarded_result
    selection_receipt = (batch.state.get("scheduler_selection_receipt") or {}).get(call.call_id)
    if call.name == "run_cron" and isinstance(selection_receipt, Mapping) and isinstance(call.result.output, dict):
        call.result.output.update(selection_receipt)
    if (
        call.prior_navigation is not None
        and call.result.status == "completed"
        and isinstance(call.result.output, dict)
    ):
        call.result.output["navigation_receipt"] = dict(call.prior_navigation.output)
    _keep_pages_of_blocked_visit(batch, call)
    batch.results.append(call.result)
    _capture_producer_bytes(batch.state, call.result, batch.registry)
    call.preparation_receipt = None
    if call.tracking_mode == "live" and call.result.status == "completed":
        observed_spec = batch.registry.get_spec(call.name)
        from nullion.live_tracking import (
            is_observation_setup_read,
            observation_preparation,
            repeatable_observation_spec,
        )

        eligible_probe = repeatable_observation_spec(observed_spec)
        if eligible_probe or observed_spec.delegated_tools or observed_spec.continuation_tools:
            step = {"tool_name": call.name, "arguments": dict(call.invocation.arguments)}
            call.preparation_receipt = observation_preparation(step, call.result.output, batch.registry)
            if call.preparation_receipt["status"] == "ready":
                call.preparation_receipt["probe_ref"] = call.invocation.invocation_id
            batch.state["invocation_metadata"][call.invocation.invocation_id]["observation_preparation"] = (
                call.preparation_receipt
            )
            if eligible_probe:
                prepared_signature = _tool_invocation_signature(tool_name=call.name, tool_input=step["arguments"])
                receipts = dict(batch.state.get("observation_preparations") or {})
                receipts.pop(prepared_signature, None)
                receipts[prepared_signature] = call.preparation_receipt
                batch.state["observation_preparations"] = dict(list(receipts.items())[-6:])
                snapshots = dict(batch.state.get("prepared_observations") or {})
                snapshots.pop(prepared_signature, None)
                if call.preparation_receipt["status"] == "ready" or is_observation_setup_read(call.result.output):
                    snapshots[prepared_signature] = call.result.output
                batch.state["prepared_observations"] = {
                    key: value
                    for key, value in snapshots.items()
                    if key in batch.state["observation_preparations"]
                }
    try:
        call.completed_spec = batch.registry.get_spec(call.name)
    except (KeyError, AttributeError):
        call.completed_spec = None
    resumed_read_approval_id = call.pending_approval.get("approval_id") if call.exact_approval_resume else None
    if (
        resumed_read_approval_id
        and guarded_result is None
        and call.completed_spec is not None
        and call.completed_spec.side_effect_class is ToolSideEffectClass.READ
        and call.result.status == "completed"
        and not call.result.error
        and call.pending_approval.get("exact_arguments") is True
    ):
        batch.state["invocation_metadata"][call.result.invocation_id]["resumed_read_approval_id"] = (
            resumed_read_approval_id
        )
    if (
        batch.stalled_read_signatures
        and call.result.status == "completed"
        and call.completed_spec is not None
        and (
            call.completed_spec.invalidates_read_cache
            or call.completed_spec.side_effect_class != ToolSideEffectClass.READ
        )
    ):
        batch.stalled_read_signatures.clear()
    if code_mode_enabled() and not batch.state.get("code_mode_active") and guarded_result is None:
        remember_unconfirmed_write(call.result, call.completed_spec, call.arguments)
    if durable_action_receipt(call.completed_spec, call.result) or (
        call.result.status == "completed"
        and call.name in ACTIONS_THAT_ADD_UP
        and not _state_is_scheduled_task_run(batch.state)
    ):
        # A dispatch receipt survives downstream verification/delivery failure.
        # Repair that result without dispatching the same side effect again.
        batch.state.setdefault("completed_action_results", {})[call.signature] = call.result
    # Resource exhaustion is terminal for this run. Do not ask the model
    # to invent filesystem cleanup or widen tool scope to repair the host.
    if (
        call.result.status == "failed"
        and isinstance(call.result.output, dict)
        and call.result.output.get("reason") == "storage_exhausted"
    ):
        batch.activity(call.result)
        return batch.failed(_terminal_tool_failure_text(call.result))
    if choice := batch.requested_input(call):
        return choice
    email_attachment_guard_result = _email_attachment_artifact_guard_result(
        batch.state,
        invocation=call.invocation,
        result=call.result,
        artifacts=batch.artifacts,
    )
    if email_attachment_guard_result is not None:
        call.result = email_attachment_guard_result
        batch.results[-1] = call.result
    if call.cacheable_read and call.result.status == "completed":
        batch.state.setdefault("completed_read_results", {})[call.signature] = call.result
    if normalize_tool_status(
        getattr(call.result, "status", None)
    ) == "completed" and _is_deduped_read_only_completion_tool(call.result.tool_name):
        batch.read_signatures.append(call.signature)
    batch.activity(call.result)


def _suspend_proposal(batch: _ToolBatch, call: _ToolCall):
    approval_id = _ensure_runtime_approval_for_required_result(
        batch.store,
        invocation=call.invocation,
        result=call.result,
        tool_registry=batch.registry,
    )
    if approval_id is not None:
        # An adapter can request approval without allocating its identifier.
        # Save the same canonical denial in the turn and the resume snapshot.
        call.result.status = "denied"
        call.result.output = {**call.result.output, "requires_approval": True, "approval_id": approval_id}
        if batch.store is not None:
            try:
                batch.store.add_suspended_turn(
                    SuspendedTurn(
                        approval_id=approval_id,
                        conversation_id=batch.conversation_id,
                        chat_id=_messaging_target_from_conversation_id(batch.conversation_id),
                        message=f"/chat {batch.user_message}",
                        request_id=None,
                        message_id=None,
                        created_at=datetime.now(UTC),
                        mission_id=None,
                        pending_step_idx=None,
                        messages_snapshot=list(batch.messages),
                        pending_tool_calls=_serialize_pending_tool_calls(
                            batch.results,
                            batch.state.get("invocation_metadata"),
                            work_usage=batch.state.get("work_usage"),
                            workflow_checkpoint=batch.state["workflow_checkpoint"].to_dict()
                            if batch.state.get("workflow_checkpoint")
                            else None,
                            tool_registry=batch.registry,
                            capture_step_scope=bool(
                                (batch.state.get("tool_flow_context") or {}).get("mission_id")
                            ),
                        ),
                    )
                )
            except Exception:
                logger.debug("Could not persist suspended turn", exc_info=True)
        return batch.complete(None, suspended_for_approval=True, approval_id=approval_id)


def _collect_receipt_artifacts(batch: _ToolBatch, call: _ToolCall):
    artifact_contract_state = dict(batch.state)
    artifact_contract_state.update({"tool_results": batch.results, "artifacts": batch.artifacts})
    call.requires_artifacts = _turn_has_artifact_delivery_contract(artifact_contract_state)
    call.original_artifacts = _artifact_paths_from_tool_result(
        call.result,
        runtime_store=batch.store,
        include_file_write_path=call.requires_artifacts,
        include_browser_screenshot_path=call.requires_artifacts,
    )
    batch.artifacts.extend(call.original_artifacts)
    if batch.store is not None:
        _record_agent_tool_timing(
            batch.store,
            conversation_id=batch.conversation_id,
            execution_id=batch.state.get("cleanup_scope"),
            iteration=int(batch.state.get("iterations") or 0),
            invocation=call.invocation,
            result=call.result,
            duration_ms=call.duration_ms,
            artifact_count=len(call.original_artifacts),
        )


def _consume_scheduler_receipt(batch: _ToolBatch, call: _ToolCall):
    if batch.state.get("code_mode_active") or len(batch.calls) != 1:
        call.defer = True
        return None
    delegated_run = _delegated_scheduler_run_arguments_from_list_result(
        call.result,
        state=batch.state,
        tool_registry=batch.registry,
        tool_results=batch.results,
    )
    if delegated_run is not None:
        delegated_arguments, delegated_selection_policy = delegated_run
        # Automatic selection uses the same executor as model-selected
        # actions: preflight, policy, cancellation, receipts and recovery.
        delegated_block = {
            "type": "tool_use",
            "id": "selected-" + uuid4().hex,
            "name": "run_cron",
            "input": delegated_arguments,
        }
        delegated_state = {
            **batch.state,
            "tool_results": batch.results,
            "artifacts": batch.artifacts,
            "scheduler_selection_receipt": {
                delegated_block["id"]: {
                    "selection_policy": delegated_selection_policy,
                    "selected_from_tool": call.result.tool_name,
                },
            },
            "messages": [
                *batch.messages,
                {
                    "role": "user",
                    "content": batch.blocks
                    + [
                        {
                            "type": "tool_result",
                            "tool_use_id": call.call_id,
                            "content": [{"type": "text", "text": batch.render_receipt(call.result)}],
                        }
                    ],
                },
            ],
            "pending_tool_batch": [delegated_block],
        }
        return delegated_state
    scheduler_read_completion_text = (
        None
        if call.name not in _SCHEDULER_READ_ACTION_TOOLS
        or batch.state.get("user_message")
        or batch.outcomes_pending()
        else _scheduler_read_completion_text(
            call.result,
            tool_registry=batch.registry,
            tool_results=batch.results,
            user_message=str(batch.state.get("user_message") or ""),
        )
    )
    if scheduler_read_completion_text:
        return batch.complete(scheduler_read_completion_text)
    checkpoint = batch.state.get("workflow_checkpoint")
    call.defer = (
        call.result.tool_name == "run_cron"
        and _deferred_background_tool_completion_text(call.result) is not None
        and (
            batch.state.get("code_mode_active")
            or (checkpoint is not None and bool(checkpoint.outcomes))
            or _manual_cron_has_foreground_scope(batch.results)
            or _manual_cron_has_foreground_work(
                call.result, batch.results, batch.state.get("invocation_metadata") or {}
            )
        )
    )
    if (
        normalize_tool_status(getattr(call.result, "status", None)) == "completed"
        and call.result.tool_name in _SCHEDULER_RUN_ACTION_TOOLS | SCHEDULER_MUTATION_TOOLS
        and not call.defer
        and not batch.outcomes_pending()
    ):
        completion_text = (
            _foreground_suppressed_tool_completion_text(call.result)
            or _deferred_background_tool_completion_text(call.result)
            or (
                _tool_result_completion_text([call.result])
                if call.result.tool_name in _SCHEDULER_RUN_ACTION_TOOLS
                else None
            )
            or (
                _last_useful_tool_message([call.result])
                if call.result.tool_name in _SCHEDULER_RUN_ACTION_TOOLS
                else None
            )
        )
        if completion_text:
            return batch.complete(completion_text)


def _recover_rendered_images(batch: _ToolBatch, call: _ToolCall):
    recovery_records, recovered_result = _rendered_browser_image_collect_recovery(
        invocation=call.invocation,
        result=call.result,
        tool_registry=batch.registry,
        runtime_store=batch.store,
        principal_id=batch.principal_id,
        emit_tool_activity=batch.activity,
    )
    for recovery_invocation, recovery_result, recovery_duration_ms in recovery_records:
        batch.results.append(recovery_result)
        recovery_artifacts = _artifact_paths_from_tool_result(
            recovery_result,
            runtime_store=batch.store,
            include_file_write_path=call.requires_artifacts,
            include_browser_screenshot_path=call.requires_artifacts,
        )
        batch.artifacts.extend(recovery_artifacts)
        if batch.store is not None:
            _record_agent_tool_timing(
                batch.store,
                conversation_id=batch.conversation_id,
                execution_id=batch.state.get("cleanup_scope"),
                iteration=int(batch.state.get("iterations") or 0),
                invocation=recovery_invocation,
                result=recovery_result,
                duration_ms=recovery_duration_ms,
                artifact_count=len(recovery_artifacts),
            )

        if not _agent_turn_was_cancelled(batch.state) and _requires_approval(recovery_result):
            # The recovery action replaces only this proposal in the paused
            # batch. Retain all already-executed siblings and their receipts.
            identity = recovery_invocation.invocation_id
            arguments = dict(recovery_invocation.arguments)
            batch.state.setdefault("invocation_metadata", {})[identity] = {
                "tool_use_id": identity,
                "arguments": arguments,
                "model_iteration": batch.state.get("iterations"),
            }
            pending = {
                "id": identity,
                "type": "tool_use",
                "name": recovery_invocation.tool_name,
                "input": arguments,
            }
            prior = batch.messages[-1] if batch.messages else {}
            content = prior.get("content") if prior.get("role") == "assistant" else None
            if isinstance(content, list) and any(
                isinstance(block, dict) and block.get("id") == call.call_id for block in content
            ):
                batch.messages[-1] = {
                    **prior,
                    "content": [
                        pending if isinstance(block, dict) and block.get("id") == call.call_id else block
                        for block in content
                    ],
                }
            else:
                batch.messages.append({"role": "assistant", "content": [pending]})
            call.invocation, call.result = recovery_invocation, recovery_result
            return _suspend_proposal(batch, call)
    if recovered_result is not None:
        call.result = recovered_result
    return None


def _record_tool_completion(batch: _ToolBatch, call: _ToolCall):
    logger.info(
        "agent tool timing conversation_id=%s iteration=%s tool=%s status=%s duration_ms=%.1f artifacts=%s",
        batch.conversation_id,
        int(batch.state.get("iterations") or 0),
        call.name,
        call.result.status,
        call.duration_ms,
        len(call.original_artifacts),
    )
    if call.duration_ms >= _latency_threshold_ms("NULLION_SLOW_TOOL_LOG_MS", 2000.0):
        logger.warning(
            "agent slow tool conversation_id=%s iteration=%s tool=%s status=%s duration_ms=%.1f source_domain=%s output_shape=%s",
            batch.conversation_id,
            int(batch.state.get("iterations") or 0),
            call.name,
            call.result.status,
            call.duration_ms,
            _tool_source_domain(getattr(call.result, "output", None)),
            _tool_output_shape(getattr(call.result, "output", None)),
        )
    if (cancelled := batch.cancellation()) is not None:
        return cancelled
    if call.result.status == "completed" and call.artifact_snapshot is not None and call.requires_artifacts:
        batch.artifacts.extend(
            _new_artifact_paths_since(
                call.artifact_snapshot,
                runtime_store=batch.store,
                principal_id=batch.principal_id,
            )
        )
        batch.artifacts = list(dict.fromkeys(batch.artifacts))
    completed_artifact_update = None if batch.state.get("code_mode_active") else batch.finish_artifacts()
    if completed_artifact_update is not None:
        return completed_artifact_update

    retained_package = _retained_artifact_reproposal_paths(
        batch.state, call.invocation, call.result, batch.results
    )
    if retained_package:
        # A rejected overwrite of an already produced package is a reason
        # to review the retained work, not to restart production. Selection
        # and the common outcome review still verify count and contents.
        updated_state = {**batch.state, **batch.receipts()}
        review_messages = _tool_batch_review_messages(
            updated_state, batch.content, batch.messages, batch.blocks, batch.results
        )
        return {
            **batch.receipts(),
            **_artifact_selection_update(
                updated_state,
                retained_package,
                _completed_required_artifact_reply(retained_package),
                messages=review_messages,
            ),
        }

    # Reading all requested data is not the same as answering the request.
    # The primary producer selects dates, fields and comparisons from the
    # receipt. A native current-value template cannot establish that match.
    browser_evidence_completion_text = (
        None
        if batch.state.get("code_mode_active") or batch.outcomes_pending()
        else _browser_extract_evidence_completion_text(
            state=batch.state,
            tool_results=batch.results,
            artifacts=batch.artifacts,
        )
    )
    if browser_evidence_completion_text is not None:
        return batch.complete(browser_evidence_completion_text)


MAX_LOOKUP_TRIES = 3


def _handle_tool_failure(batch: _ToolBatch, call: _ToolCall):
    # A composed program owns its selected scope until it yields. Native
    # policy still enforces each action, but legacy recovery must not retire
    # a selected tool or replace the registry underneath the running VM.
    scope_recovery_update = (
        None
        if batch.state.get("code_mode_active")
        else _maybe_widen_scope_after_scope_denial(
            batch.state,
            result=call.result,
            tool_registry=batch.registry,
            tool_results=batch.results,
            tool_recovery_scopes_attempted=batch.recovery_scopes,
        )
    )
    if scope_recovery_update is not None:
        output = call.result.output if isinstance(call.result.output, Mapping) else {}
        retire = (
            call.result.tool_name == "connector_request" and scope_recovery_update[2] in {"web", "local_shell"}
        ) or output.get("reason") == "unknown_tool"
        batch.recovered_scope(call, scope_recovery_update, retire=retire)
        return None

    call.source_note = _required_source_recovery_note(call.result, batch.results)
    source_recovery_update = (
        None
        if call.source_note or batch.state.get("code_mode_active")
        else _maybe_widen_scope_after_required_source_tool_failure(
            batch.state,
            result=call.result,
            tool_registry=batch.registry,
            tool_recovery_scopes_attempted=batch.recovery_scopes,
        )
    )
    if source_recovery_update is not None:
        batch.recovered_scope(call, source_recovery_update)
        return None

    terminal_failure_text = None if call.source_note else _terminal_tool_failure_text(call.result)
    call.safe_read_failure = (
        call.result.status == "failed"
        and call.completed_spec is not None
        and call.completed_spec.side_effect_class is ToolSideEffectClass.READ
    )
    if (
        terminal_failure_text is not None
        and call.safe_read_failure
        and (
            batch.state.get("code_mode_handles_failure")
            or _has_retained_read_evidence(batch.state, batch.results, batch.registry)
        )
    ):
        terminal_failure_text = None
    metadata = batch.state.get("invocation_metadata") or {}
    if (
        terminal_failure_text is not None
        and call.safe_read_failure
        and (call.result.output or {}).get("reason") != "storage_exhausted"
    ):
        # Calls made together are one try.
        earlier = {tried for row in batch.results
                   if row.tool_name == call.result.tool_name and row.status == "failed"
                   and row.invocation_id != call.result.invocation_id
                   and (tried := (metadata.get(row.invocation_id) or {}).get("model_iteration")) != batch.state.get("iterations")}
        # The model may repeat or correct a first failed read, such as a place that the weather service does not know.
        # Once a page is open, the rest of the request can be answered, and the answer names what is missing.
        if not earlier or _can_answer_without(batch):
            terminal_failure_text = None
        if terminal_failure_text is None and len(earlier) + 1 >= MAX_LOOKUP_TRIES:
            # This lookup is not offered again. Everything else goes on.
            batch.stalled_read = True
            batch.stalled_read_tools.add(call.result.tool_name)
    if terminal_failure_text is not None:
        return batch.failed(terminal_failure_text)
    if not call.defer:
        text = _foreground_suppressed_tool_completion_text(
            call.result
        ) or _deferred_background_tool_completion_text(call.result)
        if text is not None and not batch.outcomes_pending():
            return batch.complete(text)
    return call


def _can_answer_without(batch):
    """Whether a chat answer can name a lookup that failed. A job says that it failed, so Doctor hears of it."""
    return not _state_is_scheduled_task_run(batch.state) and _opened_a_page(batch.results)


def _opened_a_page(results):
    """Whether this request has read a public page. The results of a search engine alone answer nothing."""
    from nullion.search_coverage import browser_page_collection, is_results_page

    return any(page.get("status") == "completed" and not is_results_page(page.get("page_url") or "")
               for row in results if browser_page_collection(row) for page in row.output.get("pages") or ())


def _missed_a_redrawn_control(results, failed):
    """Whether a control was gone again although the page was read anew for it. Then the page redraws itself.

    Nothing was pressed or typed, so this is not the same step failing twice. It still ends after a few tries."""
    def miss(row):
        output = row.output if isinstance(row.output, Mapping) else {}
        validation = output.get("validation")
        if (row.tool_name != failed.tool_name or output.get("executed") is not False
                or not isinstance(validation, Mapping) or validation.get("code") != "element_not_found"):
            return None
        target = output.get("target")
        return output.get("session_id"), target.get("element_id") if isinstance(target, Mapping) else None

    now = miss(failed)
    if now is None or not all(now):
        return False
    read_again = False
    for row in reversed(results):
        if row.invocation_id == failed.invocation_id:
            continue
        if before := miss(row):
            return read_again and before[0] == now[0] and before[1] != now[1]
        output = row.output if isinstance(row.output, Mapping) else {}
        read_again |= (row.tool_name == "browser_snapshot" and normalize_tool_status(row.status) == "completed"
                       and output.get("session_id") == now[0])
    return False


def _record_repeated_tool_failure(batch: _ToolBatch, call: _ToolCall):
    if batch.state.get("enable_repeated_failure_guard", False):
        batch.failure_fingerprints = _reset_repaired_precondition_streaks(batch.failure_fingerprints, call.result)
    from nullion.tool_repair_contract import (
        MAX_UNEXECUTED_PLAN_REVISIONS,
        tool_repair_kind,
        unresolved_plan_revision_count,
    )

    repair_kind = tool_repair_kind(call.result)
    from nullion.public_search_batch import empty_search_queries

    # An empty parent tab is a missing read prerequisite, never a failed
    # destination. Code Mode can handle the miss and correct it in-program,
    # but the same unresolved read still counts toward its normal limit.
    blank_session = (
        repair_kind == "correct_arguments" and call.name == "browser_read_pages"
        and isinstance(precondition := call.result.output["recovery"].get("precondition"), Mapping)
        and precondition.get("kind") == "loaded_page"
    )
    empty_planned_destination = (
        batch.state.get("public_destination_recovery_attempted") and _empty_destination_batch(call.result)
    ) or (
        call.call_id in (batch.state.get("itemized_fact_read_ids") or ())
        and bool(batch.state.get("itemized_search_plan"))
        and _uncaptured_destination_batch(call.result)
    )
    if (
        (
            (
                batch.state.get("enable_repeated_failure_guard", False)
                and (blank_session or not batch.state.get("code_mode_handles_failure"))
            )
            or repair_kind == "revise_plan"
        )
        and (blank_session or not empty_planned_destination)
        and not _recoverable_tool_contract_failure(call.result)
    ):
        failure_fingerprint = _tool_failure_fingerprint(
            result=call.result,
            invocation_signature=call.signature,
            source_context=_tool_failure_source_context(call.result, batch.results),
        )
        if failure_fingerprint is not None:
            batch.failure_fingerprints[failure_fingerprint] = (
                batch.failure_fingerprints.get(failure_fingerprint, 0) + 1
            )
            repeated_count = batch.failure_fingerprints[failure_fingerprint]
            # Empty results belong to a query, just as a missing link
            # belongs to a source. Count repeats without retiring either
            # tool or replacing the research scope on the first miss.
            scoped_miss = bool(_tool_source_failure_urls(call.result) or empty_search_queries(call.result))
            failure_limit = max(2 if scoped_miss else 1, int(batch.state.get("repeated_failure_limit") or 1))
            if _missed_a_redrawn_control(batch.results, call.result):
                failure_limit += 2
            if repair_kind == "revise_plan":
                revisions = unresolved_plan_revision_count(batch.results, call.result.tool_name)
                if revisions >= MAX_UNEXECUTED_PLAN_REVISIONS:
                    repeated_count = max(repeated_count, failure_limit, revisions)
            repair_budget_exhausted = repair_kind == "inspect_page" and repeated_count >= int(
                batch.state.get("repeated_failure_limit") or 1
            )
            # Honor the tool's repair contract first. Once that repair has
            # exhausted its page-inspection budget, retire the failed tool
            # and try the existing safe fallback chain with the same state.
            recovery_update = (
                None
                if batch.state.get("code_mode_active")
                or (repair_kind and not repair_budget_exhausted)
                or (scoped_miss and repeated_count < failure_limit)
                else _maybe_widen_scope_after_repeated_tool_failure(
                    batch.state,
                    result=call.result,
                    tool_registry=batch.registry,
                    tool_results=batch.results,
                    tool_recovery_scopes_attempted=batch.recovery_scopes,
                )
            )
            if recovery_update is not None:
                batch.recovered_scope(
                    call,
                    recovery_update,
                    retire=repair_budget_exhausted or _should_block_failed_tool_during_recovery(call.result),
                )
                if not scoped_miss:
                    batch.failure_fingerprints = {}
                return None
            if repeated_count >= failure_limit:
                held = _held_press_confirmation(batch.state, batch.registry, call.result)
                if held and not isinstance(held, str):
                    # A press that waits for the person did not fail. The model only did not ask.
                    menu, pending = held
                    return batch.clarify(menu, pending=pending)
                if call.safe_read_failure and (blank_session or _has_retained_read_evidence(
                    batch.state, batch.results, batch.registry
                ) or _terminal_tool_failure_text(call.result) and _can_answer_without(batch)):
                    batch.stalled_read = True
                    batch.stalled_read_signatures.add(call.signature)
                    if (
                        repair_budget_exhausted
                        or isinstance(call.result.output, Mapping)
                        and call.result.output.get("failure_scope") == "tool"
                    ):
                        batch.stalled_read_tools.add(call.result.tool_name)
                else:
                    changes = {
                        "response_presentation": {
                            **(batch.state.get("response_presentation") or {}),
                            "recovery_exhausted": True,
                        }
                    }
                    if repair_kind == "revise_plan":
                        changes["terminal_recovery_code"] = "preflight_revision_stalled"
                    return batch.failed(
                        held or _repeated_tool_failure_message(result=call.result, repeated_count=repeated_count),
                        changes=changes,
                    )
    return call


def _plan_supplied_page_output(batch, call):
    """Resolve the remaining output before a direct page read becomes a final answer."""
    if (call.name != "browser_read_pages" or len(batch.calls) != 1 or len(batch.results) != 1
            or batch.state.get("code_mode_active") or call.source_note or call.preparation_receipt is not None
            or batch.artifacts or call.result.status != "completed" or not call.invocation
            or not (call.invocation.flow_context or {}).get("_supplied_page_content")
            or not callable(getattr(batch.registry, "apply_scope_request", None))):
        return False
    output = call.result.output
    if not isinstance(output, Mapping) or not any(
        isinstance(doc, Mapping) and doc.get("atomic_text_capture") and doc.get("text")
        for doc in output.get("documents") or ()
    ):
        return False
    decision = getattr(batch.registry, "turn_tool_scope_decision", None)
    if getattr(decision, "source_artifact_delivery_requested", False) or getattr(decision, "requested_artifact_extensions", ()):
        return False
    context = dict(call.invocation.flow_context)
    context.pop("_supplied_page_content", None)
    args = _recover_local_output_scope(batch, context, {"capabilities": ["local_files"]}, speculative=True)
    if not args.get("artifact_extensions"):
        return False
    scope = ToolInvocation("orchestrator-" + uuid4().hex, "request_tool_scope", batch.principal_id,
                           args, capsule_id=call.invocation.capsule_id, flow_context=context)
    try:
        result, registry = batch.registry.apply_scope_request(scope)
    except Exception:
        logger.debug("Page output scope unavailable", exc_info=True)
        return False
    if result.status != "completed":
        return False
    batch.recovered_scope(call, (registry, result, f"page-output-plan:{result.invocation_id}"))
    return True


def _append_tool_receipt(batch: _ToolBatch, call: _ToolCall):
    visual_blocks = (
        [] if batch.state.get("code_mode_active") else _tool_result_visual_reference_blocks(call.result)
    )
    if visual_blocks:
        call.result.output["visual_preview_delivered"] = True
    tool_result_payload_text = batch.render_receipt(call.result)
    if call.preparation_receipt is not None:
        # Runtime facts stay outside source-output compaction. A successful
        # page read does not imply it was admitted as a repeatable probe.
        tool_result_payload_text += "\n\nLive tracking source preparation (runtime-verified):\n" + json.dumps(
            call.preparation_receipt, ensure_ascii=False, sort_keys=True
        )
    if call.source_note:
        tool_result_payload_text = tool_result_payload_text + "\n\n" + call.source_note
    batch.append(call.call_id, tool_result_payload_text)
    if visual_blocks:
        batch.blocks.extend(visual_blocks)
        batch.state["tool_visual_reference_blocks"] = [
            *(batch.state.get("tool_visual_reference_blocks") or ()),
            *visual_blocks,
        ][-16:]


def _admit_tool_proposal(batch: _ToolBatch, block: dict, call: _ToolCall):
    """Return the call when it must be dispatched, otherwise its finished outcome."""
    if _reuse_proposal(batch, call) is None or _prepare_invocation(batch, call, block) is None:
        return None
    if call.name == "request_tool_scope":
        apply = getattr(batch.registry, "apply_scope_request", None)
        if callable(apply):
            return _apply_proposed_scope(batch, call, apply)
    guarded = _guard_proposal(batch, call)
    if guarded is not call:
        return guarded
    if (cancelled := _begin_invocation(batch, call)) is not None:
        return cancelled
    return call


def _run_tool_proposal(batch: _ToolBatch, block: dict, call: _ToolCall):
    if (outcome := _admit_tool_proposal(batch, block, call)) is not call:
        return outcome
    _dispatch_invocation(call, batch.registry, batch.store)
    return _settle_tool_proposal(batch, call)


def _settle_tool_proposal(batch: _ToolBatch, call: _ToolCall):
    if (outcome := _receive_invocation(batch, call)) is not None:
        return outcome
    if (cancelled := batch.cancellation(executed=call)) is not None:
        return cancelled
    if (pause := _suspend_proposal(batch, call)) is not None:
        return pause
    _collect_receipt_artifacts(batch, call)
    if (scheduler := _consume_scheduler_receipt(batch, call)) is not None:
        return scheduler
    if (recovered := _recover_rendered_images(batch, call)) is not None:
        return recovered
    if (terminal := _record_tool_completion(batch, call)) is not None:
        return terminal
    for handle in (_handle_tool_failure, _record_repeated_tool_failure):
        outcome = handle(batch, call)
        if outcome is not call:
            return outcome
    if not _plan_supplied_page_output(batch, call):
        _append_tool_receipt(batch, call)
    return None


# One mail search or group of messages already opens several requests to the same account.
MAX_CONCURRENT_READS = 2


def _batch_entries(batch: _ToolBatch, call: _ToolCall):
    """The single entries of a lookup that reads several at once, such as message IDs."""
    contract = getattr(batch.registry.get_spec(call.name), "independent_batch", ())
    entries = call.arguments.get(contract[0]) if contract else None
    return entries if isinstance(entries, list) else ()


def _concurrent_read_group(batch: _ToolBatch, proposals, start: int):
    """Adjacent, distinct lookups whose adapters declared overlapping safe."""
    from nullion.tools import allows_concurrent_read

    group, seen, entries = [], set(), set()
    for block, call in proposals[start:]:
        if not isinstance(call, _ToolCall) or not allows_concurrent_read(batch.registry, call.name):
            break
        signature = _tool_invocation_signature(tool_name=call.name, tool_input=call.arguments)
        if signature in seen:
            break  # The repeat reuses the first receipt, so it must wait for it.
        listed = {(call.name, json.dumps(entry, sort_keys=True, default=str)) for entry in _batch_entries(batch, call)}
        if entries & listed:
            break  # Entries that an earlier group reads are reused as well.
        seen.add(signature)
        entries |= listed
        group.append((block, call))
    return group


def _run_concurrent_reads(batch: _ToolBatch, group):
    """Overlap only the outside waits. Admission, the count of lookups and receipts stay in proposal order.

    A lookup that may still ask for permission runs alone, so a person never
    gets more than one open request from the same group.
    """
    from concurrent.futures import ThreadPoolExecutor
    from contextvars import copy_context
    from threading import Event

    from nullion.research_budget import dispatch_and_tell_when_counted
    from nullion.runtime import tool_runs_without_asking

    def settle_waiting():
        for _, future in waiting:
            future.result()
        # A pause or stop saves the batch as it stands, so record finished work first.
        finished = sorted(
            (call for call, _ in waiting), key=lambda call: normalize_tool_status(call.result.status) != "completed"
        )
        waiting.clear()
        for call in finished:
            if (update := _settle_tool_proposal(batch, call)) is not None:
                return update
        return None

    waiting, outcome = [], None
    pool = ThreadPoolExecutor(MAX_CONCURRENT_READS, thread_name_prefix="nullion-read")
    try:
        for block, call in group:
            admitted = _admit_tool_proposal(batch, block, call)
            if admitted is call and not (
                batch.store is None or tool_runs_without_asking(batch.store, call.invocation, registry=batch.registry)
            ):
                if (update := settle_waiting()) is not None:
                    return update
                _dispatch_invocation(call, batch.registry, batch.store)
                if (update := _settle_tool_proposal(batch, call)) is not None:
                    return update
            elif admitted is call:
                counted = Event()
                waiting.append((call, pool.submit(
                    copy_context().run, dispatch_and_tell_when_counted, counted, _dispatch_invocation, call,
                    batch.registry, batch.store)))
                # A group of messages takes the reads that the lookups before it left over.
                counted.wait()
            elif admitted is not None:
                outcome = admitted
                break
        update = settle_waiting()
        return update if update is not None else outcome
    finally:
        pool.shutdown(wait=True, cancel_futures=True)


def _execute_agent_turn_direct_tool_uses(state, content):
    batch = _ToolBatch(state, content)
    proposals = [(block, _proposal(block)) for block in batch.calls]
    valid = any(isinstance(row, _ToolCall) for _, row in proposals)
    if proposals and state.get("retained_inspection_available"):
        from nullion.retained_work_context import INSPECT_TOOL, inspection_demand, opens_whole_sources

        inspections = [call for _, call in proposals if isinstance(call, _ToolCall) and call.name == INSPECT_TOOL]
        if len(inspections) > 1:
            batch.inspection_demand = sum(inspection_demand(call.arguments) for call in inspections)
        if "code_mode_inspection_remaining" not in state and any(opens_whole_sources(call.arguments) for call in inspections):
            from nullion.workflow_reasoning import RETAINED_INSPECTION_CHAR_BUDGET

            batch.inspection_remaining = RETAINED_INSPECTION_CHAR_BUDGET
    batch.acknowledge(valid)
    if not valid and content and not _agent_turn_was_cancelled(state):
        if (terminal := batch.finish_artifacts()) is not None:
            return terminal
    index = 0
    while index < len(proposals):
        block, proposal = proposals[index]
        if (cancelled := batch.cancellation()) is not None:
            return cancelled
        group = _concurrent_read_group(batch, proposals, index)
        index += max(1, len(group))
        if isinstance(proposal, str):
            failed = _malformed_tool_call_result(principal_id=batch.principal_id, reason=proposal, block=block)
            batch.results.append(failed)
            if isinstance(block.get("id"), str) and block["id"].strip():
                batch.append(block["id"], batch.render_receipt(failed))
            continue
        from nullion.tools import tool_execution_cancellation_scope

        with tool_execution_cancellation_scope(state.get("cancellation_checker")):
            update = (
                _run_concurrent_reads(batch, group)
                if len(group) > 1
                else _run_tool_proposal(batch, block, proposal)
            )
            if update is not None:
                return update
    return batch.finish()


def _prior_source_step_context(results: Iterable[ToolResult]) -> list[dict[str, object]]:
    """Bounded source handoff; exclude paths, credentials and arbitrary tool state."""

    def public_url(value):
        if not isinstance(value, str) or len(value) > 2000 or not value.startswith(("https://", "http://")):
            return False
        try:
            parsed = urlparse(value)
            _ = parsed.port
            return (
                bool(parsed.hostname)
                and not parsed.username
                and not parsed.password
                and redact_value(value) == value
            )
        except ValueError:
            return False

    def rows(output, key):
        value = output.get(key)
        return value if isinstance(value, (list, tuple)) else ()

    steps, size = [], 0
    for result in reversed(list(results)[-24:]):
        output = result.output if isinstance(result.output, Mapping) else {}
        kind = output.get("result_kind")
        if result.status != "completed" or kind not in {"source_observations", "public_search_results"}:
            continue
        observations = [
            {key: str(row[key])[:700] for key in ("label", "value", "quote") if row.get(key)}
            for row in rows(output, "observations")[:3]
            if isinstance(row, Mapping)
        ]
        urls = [output.get("page_url")]
        urls.extend(
            row.get("url") or row.get("source_url") for row in rows(output, "sources") if isinstance(row, Mapping)
        )
        urls.extend(row.get("source_url") for row in rows(output, "observations") if isinstance(row, Mapping))
        row = {
            "invocation_id": result.invocation_id,
            "report_status": output.get("report_status"),
            "goal_status": output.get("goal_status"),
            "blocker": str(output.get("blocker") or "")[:1200],
            "unknowns": [str(value)[:500] for value in rows(output, "unknowns")[:5]],
            "source_urls": list(dict.fromkeys(url for url in urls if public_url(url)))[:5],
            "observations": observations,
        }
        if kind == "public_search_results":
            # Search snippets are discovery hints, not captured page facts.
            row.update(
                report_status="discovery",
                goal_status="discovery",
                source_candidates=[
                    {key: str(candidate[key])[:700] for key in ("title", "snippet") if candidate.get(key)}
                    | {"url": candidate["url"]}
                    for candidate in rows(output, "results")[:3]
                    if isinstance(candidate, Mapping) and public_url(candidate.get("url"))
                ],
            )
        row = redact_value(row)
        length = len(json.dumps(row, ensure_ascii=False))
        if size + length > 12000:
            continue
        steps.append(row)
        size += length
        if len(steps) == 6:
            break
    return list(reversed(steps))


def read_ahead(turn, invocation, stopped):
    """A page read that starts while its plan is still written (`early_search`). Its call counts it, so it has no share in the limits of the request."""
    from nullion.agent_turn.state import _agent_turn_was_cancelled
    from nullion.langchain_adapters import invoke_scoped_tool
    from nullion.research_budget import separate_allowance
    from nullion.tools import tool_execution_cancellation_scope

    with separate_allowance(), tool_execution_cancellation_scope(
            lambda: stopped.is_set() or _agent_turn_was_cancelled(turn.state)):
        return invoke_scoped_tool(invocation, tool_registry=turn.registry, policy_store=turn.state.get("runtime_store"))
