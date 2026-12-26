"""Public turn, resume and mission entry points, sharing one compiled LangGraph."""

from __future__ import annotations

import logging
import time
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime
from functools import lru_cache
from typing import Any, Callable, Mapping
from uuid import uuid4

from langgraph.graph import END, START, StateGraph

from nullion.agent_turn.approvals import (
    _resolve_runtime_store,
    _restore_approved_selection,
    _restore_suspended_receipts,
    _workspace_id_for_principal,
)
from nullion.agent_turn.artifacts import (
    _artifact_paths_from_tool_result,
    _turn_has_artifact_delivery_contract,
)
from nullion.agent_turn.context import (
    _continuation_model_evidence_message,
    _parent_observation_selection_message,
)
from nullion.agent_turn.dispatch import AgentDispatcher
from nullion.agent_turn.finalize import _agent_turn_finalize_node
from nullion.agent_turn.limits import (
    _agent_turn_graph_config,
    _default_agent_turn_max_iterations,
    _repeated_tool_failure_limit,
    _tool_loop_doctor_threshold,
)
from nullion.agent_turn.model_step import _agent_turn_model_node
from nullion.agent_turn.policy import _completion_review_original_request
from nullion.agent_turn.reports import (
    _REFERENCE_MEDIA_TYPES,
    _source_media_from_request_snapshot,
)
from nullion.agent_turn.resources import _finish_scoped_tools, _restore_browser, _return_to_browser_page
from nullion.agent_turn.state import (
    DispatchResult,
    MissionResult,
    TurnContinuationEvidence,
    TurnResult,
    _AgentTurnGraphState,
    _completed_history,
    _CompletionReviewHandoff,
    _messaging_target_from_conversation_id,
    _serialize_pending_tool_calls,
)
from nullion.agent_turn.tool_step import (
    _agent_turn_tools_node,
)
from nullion.live_model import one_model
from nullion.missions import MissionContinuationPolicy, MissionRecord, MissionStatus, MissionStep
from nullion.research_budget import research_scope
from nullion.runtime import (
    mark_mission_completed,
    mark_mission_failed,
    mark_mission_running,
    mark_mission_waiting_approval,
    mark_mission_waiting_user,
    transition_mission_status,
)
from nullion.suspended_turns import SuspendedTurn
from nullion.tools import ToolRegistry, ToolResult, normalize_tool_status

logger = logging.getLogger(__name__)


def _agent_turn_route_after_model(state: _AgentTurnGraphState) -> str:
    if state.get("result") is not None:
        return END
    if state.get("message_only_reply_repair") == "pending":
        return "finalize"
    if state.get("completion_recovery_pending"):
        return "model"
    if state.get("artifact_selection_pending"):
        return "finalize"
    return "tools" if state.get("stop_reason") == "tool_use" else "finalize"


def _agent_turn_route_after_step(state: _AgentTurnGraphState) -> str:
    if state.get("result") is not None:
        return END
    return "tools" if state.get("pending_tool_batch") else "model"


@lru_cache(maxsize=1)
def _compiled_agent_turn_graph():
    graph = StateGraph(_AgentTurnGraphState)
    graph.add_node("model", _agent_turn_model_node)
    graph.add_node("tools", _agent_turn_tools_node)
    graph.add_node("finalize", _agent_turn_finalize_node)
    graph.add_conditional_edges(
        START, lambda state: "tools" if state.get("initial_tool_content") else "model", ["tools", "model"]
    )
    for node in ("tools", "finalize"):
        graph.add_conditional_edges(
            node, _agent_turn_route_after_step, {"model": "model", "tools": "tools", END: END}
        )
    graph.add_conditional_edges(
        "model",
        _agent_turn_route_after_model,
        {"tools": "tools", "finalize": "finalize", "model": "model", END: END},
    )
    return graph.compile()


class AgentOrchestrator(AgentDispatcher):
    """Own client selection and the public interfaces for one agent."""

    def __init__(self, *, model_client, workflow_model_client=None) -> None:
        super().__init__()
        self._model_client = model_client
        self.workflow_model_client = workflow_model_client

    @property
    def model_client(self):
        from nullion.live_model import running_model

        return running_model(self, self._model_client)

    def use_model(self, model_client) -> None:
        """Connect the next question to another model. Running work and its helpers keep theirs."""
        self._model_client = model_client
        if self._result_aggregator is not None:
            self._result_aggregator._model_client = model_client

    def review_turn_result(
        self,
        result,
        *,
        conversation_id,
        principal_id,
        user_message,
        conversation_history,
        tool_registry,
        policy_store,
        approval_store,
        tool_flow_context=None,
        cancellation_checker=None,
        max_iterations=4,
        tool_result_callback=None,
        completion_preparer=None,
    ):
        """Publish the producer result without an extra model pass."""
        from nullion.completion_pipeline import publish_completion
        from nullion.producer_completion import clear_review_result

        clear_review_result(result)
        if not getattr(result, "suspended_for_approval", False):
            publish_completion(
                result,
                user_message,
                reason="producer_finalized",
                conversation_id=conversation_id,
                principal_id=principal_id,
            )
        return result

    @one_model
    def run_mission(
        self,
        *,
        mission: MissionRecord,
        conversation_id: str,
        principal_id: str,
        conversation_history: list[dict],
        tool_registry: ToolRegistry,
        policy_store,
        approval_store,
        runtime_store,
        conversation_turn_id: str | None = None,
        resume_from_step: int = 0,
        resume_messages: list[dict] | None = None,
        resume_evidence: dict[str, Any] | None = None,
        resume_step_snapshot: list[dict] | None = None,
        resume_step_registry: ToolRegistry | None = None,
        resume_pending_calls: list[dict] | None = None,
        resume_approval_id: str | None = None,
        max_iterations: int | None = None,
        progress_callback: Callable[[str, int, int], None] | None = None,
    ) -> MissionResult:
        """Run each step once. Resumption replaces only the interrupted step."""
        from nullion.execution_outcome import stored_tool_results

        runtime_store.add_mission(mission)
        mission = mark_mission_running(runtime_store, mission.mission_id)
        history = list(resume_messages) if resume_messages is not None else list(conversation_history)
        if resume_messages is None:
            history.append({"role": "user", "content": [{"type": "text", "text": mission.goal}]})
        saved = resume_evidence or {}
        actions = saved.get("completed_actions") or {}
        prior = TurnResult(
            turn_id="mission-" + mission.mission_id,
            final_text=None,
            tool_results=stored_tool_results(saved.get("tool_results")),
            artifacts=list(saved.get("artifacts") or ()),
            completed_invocation_signatures=list(saved.get("completed_signatures") or ()),
            completed_action_results=dict(zip(actions, stored_tool_results(list(actions.values())), strict=True)),
        )
        completed_replies = list(saved.get("completed_replies") or ())
        if completed_replies:
            prior.final_text = completed_replies[-1]
        progress = MissionResult(
            mission.mission_id,
            "running",
            resume_from_step,
            len(mission.steps),
            None,
            completed_replies=completed_replies,
            artifacts=prior.artifacts,
            tool_results=prior.tool_results,
        )
        # Mission history contains active steps even when the conversation has resumed.
        arguments = dict(
            principal_id=principal_id,
            tool_registry=tool_registry,
            policy_store=policy_store,
            approval_store=approval_store,
            tool_flow_context={"completed_history_end": 0, "mission_id": mission.mission_id},
            cancellation_checker=lambda: runtime_store.is_mission_cancelled(mission.mission_id),
            max_iterations=max_iterations,
        )

        def interrupted(result: TurnResult, evidence: TurnResult) -> MissionResult | None:
            if runtime_store.is_mission_cancelled(mission.mission_id):
                return _stop_mission(runtime_store, progress, cancelled=True)
            if result.suspended_for_approval:
                return _pause_mission(
                    runtime_store,
                    mission,
                    conversation_id,
                    principal_id,
                    progress,
                    evidence,
                    history,
                    result,
                    tool_registry,
                    conversation_turn_id=conversation_turn_id or saved.get("conversation_turn_id"),
                )
            presentation = result.response_presentation or {}
            if presentation.get("needs_input") is True:
                # A source selection is neither success nor consent to execute later steps.
                mark_mission_waiting_user(runtime_store, mission.mission_id, waiting_on=mission.active_step_id)
                return replace(
                    progress,
                    status="waiting_user",
                    final_summary=result.final_text,
                    response_presentation=presentation,
                )
            if result.response_fulfilled is False:
                return _stop_mission(runtime_store, progress, result.final_text)
            return None

        for index, step in enumerate(mission.steps[resume_from_step:], start=resume_from_step):
            resume = index == resume_from_step and resume_step_snapshot is not None
            if (
                not resume
                and step.delay_seconds > 0
                and not runtime_store.is_mission_cancelled(mission.mission_id)
            ):
                time.sleep(step.delay_seconds)
            if runtime_store.is_mission_cancelled(mission.mission_id):
                return _stop_mission(runtime_store, progress, cancelled=True)
            mission.active_step_id = step.step_id
            runtime_store.add_mission(mission)
            step_arguments = dict(
                arguments,
                conversation_id=conversation_id,
                user_message=_step_user_message(step),
                tool_flow_context={**arguments["tool_flow_context"], "mission_step_id": step.step_id},
            )
            if resume and resume_step_registry is not None:
                step_arguments["tool_registry"] = resume_step_registry
            try:
                result = (
                    self.resume_turn(
                        messages_snapshot=resume_step_snapshot,
                        suspended_tool_calls=resume_pending_calls,
                        selected_approval_id=resume_approval_id,
                        **step_arguments,
                    )
                    if resume
                    else self.run_turn(conversation_history=history, **step_arguments)
                )
            except Exception as exc:
                logger.warning(
                    "Mission step failed mission_id=%s step_index=%s error_type=%s",
                    mission.mission_id,
                    index,
                    type(exc).__name__,
                )
                return _stop_mission(runtime_store, progress)
            _collect_step_result(prior, result)
            if stop := interrupted(result, prior):
                return stop
            prior.final_text = result.final_text
            if result.final_text:
                completed_replies.append(result.final_text)
            history.append({"role": "assistant", "content": [{"type": "text", "text": result.final_text or ""}]})
            progress.completed_steps = index + 1
            if (
                mission.continuation_policy is MissionContinuationPolicy.APPROVAL_GATED
                and progress_callback is not None
            ):
                message = f"✓ Step {progress.completed_steps}/{progress.total_steps}: {step.title}"
                if result.final_text:
                    message += "\n" + result.final_text
                try:
                    progress_callback(message, progress.completed_steps, progress.total_steps)
                except Exception:
                    logger.debug("Mission progress callback failed")

        if runtime_store.is_mission_cancelled(mission.mission_id):
            return _stop_mission(runtime_store, progress, cancelled=True)
        if not mission.steps:
            return _stop_mission(runtime_store, progress)
        arguments.update(conversation_id=conversation_id, user_message=mission.goal)
        if resume_step_snapshot is not None and resume_from_step == progress.total_steps:
            if resume_step_registry is not None:
                arguments["tool_registry"] = resume_step_registry
            result = self.resume_turn(
                messages_snapshot=resume_step_snapshot,
                suspended_tool_calls=resume_pending_calls,
                previous_result=prior,
                selected_approval_id=resume_approval_id,
                **arguments,
            )
        else:
            # The aggregate is the publication. Preserve completed step answers
            # without repeating a step already contained in the final answer.
            prior.final_text = _mission_summary(completed_replies, prior.final_text)
            result = self.review_turn_result(prior, conversation_history=history, **arguments)
        progress.artifacts, progress.tool_results = result.artifacts, result.tool_results
        if stop := interrupted(result, result):
            return stop
        if not (result.final_text or result.artifacts):
            return _stop_mission(runtime_store, progress)
        mark_mission_completed(runtime_store, mission.mission_id, result_summary=result.final_text)
        return replace(progress, status="completed", final_summary=result.final_text)

    @one_model
    def resume_mission(
        self,
        *,
        mission_id: str,
        conversation_id: str,
        principal_id: str,
        tool_registry: ToolRegistry,
        policy_store,
        approval_store,
        runtime_store,
        max_iterations: int | None = None,
        progress_callback: Callable[[str, int, int], None] | None = None,
    ) -> MissionResult:
        mission = runtime_store.get_mission(mission_id)
        if mission is None or mission.mission_id != mission_id:
            raise KeyError(mission_id)
        suspended = runtime_store.get_suspended_turn(mission.waiting_on) if mission.waiting_on else None
        return self._continue_mission(
            mission, suspended, conversation_id=conversation_id, principal_id=principal_id,
            tool_registry=tool_registry, policy_store=policy_store, approval_store=approval_store,
            runtime_store=runtime_store, max_iterations=max_iterations, progress_callback=progress_callback,
        )

    def _continue_mission(self, mission, suspended_turn, *, conversation_id, principal_id, tool_registry,
                          policy_store, approval_store, runtime_store, max_iterations, progress_callback=None):
        """Validate the original suspension before restoring any scoped tools."""
        from nullion.approvals import ApprovalStatus
        from nullion.research_budget import restore_research_scope, suspended_research_scope

        if (suspended_turn is None or mission.status != MissionStatus.WAITING_APPROVAL
                or suspended_turn.approval_id != mission.waiting_on):
            raise ValueError("Mission is not waiting for approval")
        saved = suspended_turn.resume_token or {}
        approval = runtime_store.get_approval_request(suspended_turn.approval_id)
        index = suspended_turn.pending_step_idx
        if (
            approval is None
            or approval.status != ApprovalStatus.APPROVED
            or approval.requested_by != principal_id
            or mission.owner != principal_id
            or saved.get("schema") != "nullion.mission.continuation.v1"
            or saved.get("principal_id") != principal_id
            or saved.get("goal") != mission.goal
            or suspended_turn.conversation_id != conversation_id
            or suspended_turn.mission_id != mission.mission_id
            or type(index) is not int
            or not 0 <= index <= len(mission.steps)
            or (index < len(mission.steps) and mission.steps[index].step_id != mission.active_step_id)
            or saved.get("step_id") != mission.active_step_id
            or not isinstance(saved.get("tool_scope"), dict)
        ):
            raise ValueError("Mission continuation is missing matching request-owned evidence")
        # Restore the exact scope selected by the interrupted step over the
        # current catalog. Later steps retain the original mission scope.
        step_scope = suspended_research_scope(suspended_turn.pending_tool_calls)
        step_registry = (
            restore_research_scope(tool_registry, step_scope, store=runtime_store, principal_id=principal_id)
            if step_scope is not None and step_scope != saved["tool_scope"]
            else None
        )
        tool_registry = restore_research_scope(
            tool_registry, saved["tool_scope"], store=runtime_store, principal_id=principal_id
        )
        result = self.run_mission(
            mission=mission,
            conversation_id=conversation_id,
            principal_id=principal_id,
            conversation_history=[],
            tool_registry=tool_registry,
            policy_store=policy_store,
            approval_store=approval_store,
            runtime_store=runtime_store,
            resume_from_step=index,
            resume_approval_id=suspended_turn.approval_id,
            resume_messages=list(saved.get("history") or []),
            resume_evidence=saved,
            resume_step_registry=step_registry,
            resume_step_snapshot=list(suspended_turn.messages_snapshot or []),
            resume_pending_calls=list(suspended_turn.pending_tool_calls or []),
            progress_callback=progress_callback,
            max_iterations=max_iterations,
        )

        if runtime_store.get_suspended_turn(suspended_turn.approval_id) == suspended_turn:
            runtime_store.remove_suspended_turn(suspended_turn.approval_id)
        return result

    def _resume_mission_approval(
        self, approval_id, conversation_id, principal_id, runtime_store, tool_registry, max_iterations
    ) -> TurnResult:
        try:
            saved = runtime_store.get_suspended_turn(approval_id) if runtime_store is not None else None
            if not saved or saved.approval_id != approval_id or not saved.mission_id:
                raise ValueError("No matching approval")
            mission = runtime_store.get_mission(saved.mission_id)
            if mission is None:
                raise ValueError("No matching mission")
            progress = self._continue_mission(
                mission, saved, conversation_id=conversation_id, principal_id=principal_id,
                tool_registry=tool_registry, policy_store=runtime_store, approval_store=runtime_store,
                runtime_store=runtime_store, max_iterations=max_iterations,
            )
        except (ValueError, KeyError, TypeError):
            logger.warning("Mission checkpoint could not be resumed")
            summary = "I couldn’t restore this task from the saved approval."
            return TurnResult(
                f"turn-{uuid4().hex}",
                summary,
                response_fulfilled=False,
                completion_failure_reply=summary,
                approval_checkpoint_error="invalid",
            )
        return TurnResult(
            (saved.resume_token or {}).get("conversation_turn_id") or f"turn-{uuid4().hex}",
            progress.final_summary,
            tool_results=progress.tool_results,
            artifacts=progress.artifacts,
            suspended_for_approval=progress.status == "suspended",
            approval_id=progress.suspended_approval_id,
            response_fulfilled=None if progress.status == "waiting_user" else progress.status == "completed",
            response_presentation=progress.response_presentation,
            completion_failure_reply=progress.final_summary if progress.status == "failed" else None,
        )

    def run_turn(
        self,
        *,
        conversation_id: str,
        principal_id: str,
        user_message: str,
        user_content_blocks: list[dict[str, Any]] | None = None,
        conversation_history: list[dict],
        tool_registry: ToolRegistry,
        policy_store,
        approval_store,
        max_iterations: int | None = None,
        tool_result_callback: Callable[[ToolResult], None] | None = None,
        foreground_event_callback: Callable[[dict[str, object]], None] | None = None,
        text_delta_callback: Callable[[str], None] | None = None,
        cancellation_checker: Callable[[], bool] | None = None,
        tool_flow_context: dict[str, object] | None = None,
        completion_preparer: object | None = None,
    ) -> TurnResult:
        return self._execute_turn(
            conversation_id=conversation_id, principal_id=principal_id, user_message=user_message,
            tool_registry=tool_registry, policy_store=policy_store, approval_store=approval_store,
            max_iterations=max_iterations, tool_result_callback=tool_result_callback,
            foreground_event_callback=foreground_event_callback, cancellation_checker=cancellation_checker,
            completion_preparer=completion_preparer, tool_flow_context=tool_flow_context,
            conversation_history=conversation_history, user_content_blocks=user_content_blocks,
            text_delta_callback=text_delta_callback,
        )

    def resume_turn(
        self,
        *,
        conversation_id: str,
        principal_id: str,
        user_message: str,
        messages_snapshot: list[dict[str, Any]],
        tool_registry: ToolRegistry,
        policy_store,
        approval_store,
        max_iterations: int | None = None,
        tool_result_callback: Callable[[ToolResult], None] | None = None,
        foreground_event_callback: Callable[[dict[str, object]], None] | None = None,
        tool_flow_context: dict[str, object] | None = None,
        completion_preparer: object | None = None,
        previous_result: TurnResult | None = None,
        suspended_tool_calls: list[dict[str, Any]] | None = None,
        selected_approval_id: str | None = None,
        mission_approval_id: str | None = None,
        cancellation_checker: Callable[[], bool] | None = None,
    ) -> TurnResult:
        """Continue a suspended turn or unfinished scheduled run with its evidence."""
        if mission_approval_id:
            return self._resume_mission_approval(
                mission_approval_id,
                conversation_id,
                principal_id,
                _resolve_runtime_store(policy_store=policy_store, approval_store=approval_store),
                tool_registry,
                max_iterations,
            )
        return self._execute_turn(
            conversation_id=conversation_id, principal_id=principal_id, user_message=user_message,
            tool_registry=tool_registry, policy_store=policy_store, approval_store=approval_store,
            max_iterations=max_iterations, tool_result_callback=tool_result_callback,
            foreground_event_callback=foreground_event_callback, cancellation_checker=cancellation_checker,
            completion_preparer=completion_preparer, tool_flow_context=tool_flow_context,
            messages_snapshot=messages_snapshot, previous_result=previous_result,
            suspended_tool_calls=suspended_tool_calls, selected_approval_id=selected_approval_id,
        )

    @one_model
    @research_scope
    def _execute_turn(
        self,
        *,
        conversation_id: str,
        principal_id: str,
        user_message: str,
        tool_registry: ToolRegistry,
        policy_store, approval_store,
        max_iterations: int | None,
        tool_result_callback,
        foreground_event_callback,
        cancellation_checker,
        completion_preparer,
        tool_flow_context: Mapping[str, object] | None,
        conversation_history=(), user_content_blocks=None, text_delta_callback=None,
        messages_snapshot=None, previous_result: TurnResult | None = None,
        suspended_tool_calls=None, selected_approval_id=None,
    ) -> TurnResult:
        """One budget, one state and one graph invocation per actual turn."""
        from nullion.research_budget import ensure_research_scope

        resumed = bool(messages_snapshot or suspended_tool_calls or selected_approval_id or previous_result is not None)
        runtime_store = _resolve_runtime_store(policy_store=policy_store, approval_store=approval_store)
        if not resumed:
            tool_registry = ensure_research_scope(tool_registry)
        messages = list(messages_snapshot or conversation_history)
        if not resumed or not messages:
            messages.append({"role": "user", "content": user_content_blocks or [{"type": "text", "text": user_message}]})
        doctor_threshold = _tool_loop_doctor_threshold()
        state: _AgentTurnGraphState = {
            "request_started_utc": datetime.now(UTC).isoformat(),
            "workspace_id": _workspace_id_for_principal(principal_id),
            "orchestrator": self,
            "conversation_id": conversation_id,
            "principal_id": principal_id,
            "user_message": user_message,
            "messages": messages,
            "tool_registry": tool_registry,
            "runtime_store": runtime_store,
            "max_iterations": _default_agent_turn_max_iterations() if max_iterations is None else max_iterations,
            "tool_result_callback": tool_result_callback,
            "foreground_event_callback": foreground_event_callback,
            "cancellation_checker": cancellation_checker,
            "tool_flow_context": dict(tool_flow_context or {}) or None,
            "completion_preparer": completion_preparer,
            "cleanup_scope": f"turn-{uuid4().hex}",
            "foreground_tool_ack_emitted": False,
            "iterations": 0,
            "doctor_threshold": doctor_threshold,
            "next_doctor_notice_at": doctor_threshold,
            "post_tool_delivery_nudged": False,
            "artifact_tool_delivery_nudged": False,
            "raw_tool_payload_nudge_count": 0,
            "browser_terminal_revalidation_attempt_keys": [],
            "repeated_failure_limit": _repeated_tool_failure_limit(),
            "failure_fingerprints": {},
            "tool_recovery_scopes_attempted": [],
            "thinking_parts": [],
            "enable_repeated_failure_guard": not resumed,
            "enable_doctor_notifications": not resumed,
            "initial_tool_content": None,
        }
        if resumed:
            _inherit_execution(state, previous_result)
            return _resume_execution(state, previous_result, suspended_tool_calls, selected_approval_id)
        state.update(
            completed_history=_completed_history(conversation_history, tool_flow_context),
            source_reference_media_blocks=[
                dict(block) for block in user_content_blocks or ()
                if isinstance(block, Mapping) and block.get("type") in _REFERENCE_MEDIA_TYPES
            ],
            text_delta_callback=text_delta_callback,
        )
        _prepare_continuation(state)
        return _invoke_turn(state)


def _inherit_execution(state: _AgentTurnGraphState, prior: TurnResult | TurnContinuationEvidence | None):
    """Only an owned retry or resume inherits completed actions and delivery state."""
    state.update({
        "work_usage": dict(prior.work_usage) if prior else {},
        "completed_invocation_signatures": list(prior.completed_invocation_signatures) if prior else [],
        "completed_read_results": dict(prior.completed_read_results) if prior else {},
        "completed_action_results": dict(prior.completed_action_results) if prior else {},
        "workflow_checkpoint_snapshot": dict(prior.workflow_checkpoint) if prior else {},
        "invocation_metadata": dict(prior.invocation_metadata) if prior else {},
        "artifacts": list(prior.artifacts) if prior else [],
        "code_mode_session_id": prior.code_mode_session_id if prior else None,
    })


def _prepare_continuation(state):
    from nullion.tools import retained_observation_result

    tool_registry = state["tool_registry"]
    messages = state["messages"]
    tool_flow_context = state["tool_flow_context"]
    continuation = getattr(tool_registry, "turn_continuation_evidence", None)
    continuation_valid = (
        isinstance(continuation, TurnContinuationEvidence)
        and continuation.conversation_id == state["conversation_id"]
        and continuation.principal_id == state["principal_id"]
        and bool(continuation.parent_turn_ids)
        and (not continuation.same_request_retry or continuation.user_message == state["user_message"])
    )
    request_retry = bool(continuation_valid and continuation.same_request_retry)

    inherited_results = (
        [
            retained_observation_result(result)
            for result in continuation.tool_results
            if isinstance(result, ToolResult)
            and (request_retry or normalize_tool_status(result.status) == "completed")
        ]
        if continuation_valid
        else []
    )
    reference_only = (
        continuation_valid and continuation.retained_read_context.get("evidence_policy") == "undecided"
    )
    parent_selection_message = None
    if inherited_results:
        if reference_only and (tool_flow_context or {}).get("related_observation_scope_deferred"):
            parent_selection_message = _parent_observation_selection_message(inherited_results)
        retained_message = parent_selection_message or _continuation_model_evidence_message(
            inherited_results, provenance=continuation.retained_read_context, registry=tool_registry
        )
        if retained_message is not None:
            messages.insert(len(messages) - 1, retained_message)
    _inherit_execution(state, continuation if request_retry else None)
    state.update(
        tool_results=[] if reference_only else inherited_results,
        undecided_parent_results=inherited_results if reference_only else [],
        retained_context_expected=bool(inherited_results),
        use_authoritative_completion_text=not request_retry,
        is_request_recovery=request_retry,
    )
    if parent_selection_message is not None:
        state["parent_observation_selection_message"] = parent_selection_message
    if inherited_results and continuation.retained_read_context:
        state["tool_flow_context"] = {
            **dict(state.get("tool_flow_context") or {}),
            "retained_read_context": deepcopy(continuation.retained_read_context),
        }
    if request_retry:
        from nullion.execution_outcome import prepared_answer_matches

        _restore_completion_handoff(state, continuation)

        if prepared_answer_matches(
            continuation.prepared_answer,
            _completion_review_original_request(state),
            inherited_results,
            state["artifacts"],
        ):
            state["completion_prepared_answer"] = continuation.prepared_answer


def _resume_execution(state, previous_result, suspended_tool_calls, selected_approval_id):
    from nullion.code_mode_sessions import checkpoint_reference

    messages = state["messages"]
    runtime_store = state["runtime_store"]
    resume_flow = state["tool_flow_context"] or {}
    approval_session_id = checkpoint_reference(suspended_tool_calls)
    last = messages[-1]
    content = last.get("content") if isinstance(last, dict) and last.get("role") == "assistant" else None
    if isinstance(content, list) and any(isinstance(b, dict) and b.get("type") == "tool_use" for b in content):
        state["initial_tool_content"] = list(content)
    state.update(
        source_reference_media_blocks=_source_media_from_request_snapshot(messages, state["user_message"]),
        tool_results=list(previous_result.tool_results) if previous_result is not None else [],
        research_resume=True,
        is_request_recovery=bool(previous_result is not None or suspended_tool_calls),
        use_authoritative_completion_text=False,
    )
    if approval_session_id or resume_flow.get("_scheduled_alert_read_existing_permissions_only"):
        state["code_mode_session_id"] = approval_session_id
    retained_results = state["tool_results"]
    report_selection = _restore_suspended_receipts(state, suspended_tool_calls, selected_approval_id)
    if previous_result is None:
        state["workflow_checkpoint_snapshot"] = next(
            (
                dict(row["workflow_checkpoint"])
                for row in suspended_tool_calls or ()
                if isinstance(row, dict) and isinstance(row.get("workflow_checkpoint"), dict)
            ),
            {},
        )
    from nullion.research_budget import current_budget

    tool_registry, resumed_usage = _resume_research_scope(
        state, resume_flow, previous_result, suspended_tool_calls
    )
    state["tool_registry"] = tool_registry
    state["work_usage"] = resumed_usage
    state["tool_flow_context"] = resume_flow or None
    if error := _restore_approved_selection(
        state, report_selection, approval_session_id, selected_approval_id
    ):
        return error
    _restore_completion_handoff(state, previous_result)
    from nullion.execution_outcome import owned_prepared_answer

    retained_answer = owned_prepared_answer(
        previous_result, _completion_review_original_request(state)
    )
    if retained_answer is not None:
        state["completion_prepared_answer"] = retained_answer
    if retained_findings := getattr(previous_result, "research_findings", ()):
        state["research_findings"] = list(retained_findings)
    if suspended_tool_calls:
        has_artifact_contract = _turn_has_artifact_delivery_contract(state)
        retained_artifacts = list(state["artifacts"])
        for result in retained_results:
            retained_artifacts.extend(
                _artifact_paths_from_tool_result(
                    result,
                    runtime_store=runtime_store,
                    include_file_write_path=has_artifact_contract,
                    include_browser_screenshot_path=has_artifact_contract,
                )
            )
        state["artifacts"] = list(dict.fromkeys(retained_artifacts))
    if (budget := current_budget()) is not None:
        budget.restore(resumed_usage)
        budget.restore_sources(tool_registry, retained_results, principal=state["principal_id"])

    return _invoke_turn(
        state, restore=lambda: _restore_browser(state, previous_result, suspended_tool_calls)
    )


def _collect_step_result(prior: TurnResult, result: TurnResult) -> None:
    prior.artifacts[:] = dict.fromkeys([*prior.artifacts, *result.artifacts])
    # A completed approval replaces its earlier denied receipt under the same invocation ID.
    from nullion.execution_outcome import latest_invocation_receipts

    prior.tool_results[:] = latest_invocation_receipts([*prior.tool_results, *result.tool_results])
    prior.completed_action_results.update(result.completed_action_results)
    prior.completed_invocation_signatures.extend(result.completed_invocation_signatures)


def _mission_summary(completed: list[str], final: str | None) -> str:
    last = final or ""
    earlier = (text for text in completed if text and text not in last)
    return "\n\n".join(dict.fromkeys([*earlier, last])).strip()


def _stop_mission(
    store, progress: MissionResult, summary: str | None = None, *, cancelled: bool = False
) -> MissionResult:
    from nullion.artifact_lifecycle import (
        filter_delivery_paths,
        publication_file_digests,
    )

    if cancelled:
        store.clear_mission_cancel(progress.mission_id)
        summary = "Mission cancelled by user"
    summary = summary or "The task stopped before it finished."
    if cancelled:
        transition_mission_status(
            store, progress.mission_id, new_status=MissionStatus.CANCELLED, result_summary=summary
        )
    else:
        summary = _mission_summary(progress.completed_replies, summary)
        mark_mission_failed(store, progress.mission_id, result_summary=summary)
    paths = []
    if progress.artifacts and not cancelled:
        current = filter_delivery_paths(progress.artifacts, progress.tool_results)
        paths = list(publication_file_digests(current, progress.tool_results))
    return replace(
        progress,
        status="cancelled" if cancelled else "failed",
        final_summary=summary,
        artifacts=paths,
        interrupt_handled="cancel" if cancelled else None,
    )


def _pause_mission(
    store,
    mission,
    conversation_id,
    principal_id,
    progress,
    prior,
    history,
    result,
    tool_registry,
    *,
    conversation_turn_id,
):
    from nullion.research_budget import capture_research_scope

    existing = store.get_suspended_turn(result.approval_id)
    store.add_suspended_turn(
        SuspendedTurn(
            approval_id=result.approval_id,
            conversation_id=conversation_id,
            chat_id=_messaging_target_from_conversation_id(conversation_id),
            message=mission.goal,
            request_id=None,
            message_id=None,
            created_at=datetime.now(UTC),
            mission_id=mission.mission_id,
            pending_step_idx=progress.completed_steps,
            messages_snapshot=list((existing or result).messages_snapshot or []),
            pending_tool_calls=(
                list(existing.pending_tool_calls or [])
                if existing
                else _serialize_pending_tool_calls(result.tool_results, result.invocation_metadata)
            ),
            resume_token={
                "schema": "nullion.mission.continuation.v1",
                "conversation_turn_id": conversation_turn_id,
                "principal_id": principal_id,
                "goal": mission.goal,
                "history": history,
                "step_id": mission.active_step_id,
                "tool_scope": capture_research_scope(tool_registry),
                "completed_replies": progress.completed_replies,
                "artifacts": prior.artifacts,
                "tool_results": _serialize_pending_tool_calls(prior.tool_results),
                "completed_signatures": prior.completed_invocation_signatures,
                "completed_actions": {
                    key: row
                    for key, value in prior.completed_action_results.items()
                    for row in _serialize_pending_tool_calls([value])
                },
            },
        )
    )
    mark_mission_waiting_approval(store, mission.mission_id, waiting_on=result.approval_id)
    return replace(progress, status="suspended", suspended_approval_id=result.approval_id)


def _resume_research_scope(state, resume_flow, previous_result, suspended_tool_calls):
    principal_id = state["principal_id"]
    cleanup_scope = state["cleanup_scope"]
    retained_results = state["tool_results"]
    runtime_store = state["runtime_store"]
    tool_registry = state["tool_registry"]
    from nullion.research_budget import (
        approved_limits_from_usage,
        ensure_research_scope,
        restore_research_scope,
        suspended_research_scope,
        suspended_research_usage,
        without_legacy_research_deadline,
    )

    if previous_result is not None:
        resumed_usage = without_legacy_research_deadline(dict(previous_result.work_usage))
    else:
        saved_usage = next(
            (
                row["work_usage"]
                for row in suspended_tool_calls or ()
                if isinstance(row, dict) and isinstance(row.get("work_usage"), dict)
            ),
            {},
        )
        resumed_usage = {
            key: value
            for key, value in saved_usage.items()
            if key in {"tool_calls", "model_calls", "model_input_chars", "inspections"}
            and type(value) is int
            and value >= 0
        }
        resumed_usage.update(suspended_research_usage(saved_usage))
        if approved_limits_from_usage(resumed_usage):
            resume_flow.setdefault("allow_research_budget_pause", True)
            saved_scope = suspended_research_scope(suspended_tool_calls)
            if saved_scope is None:
                tool_registry = ensure_research_scope(tool_registry)
            else:
                tool_registry = restore_research_scope(
                    tool_registry, saved_scope, store=runtime_store, principal_id=principal_id
                )

    from nullion.public_search_batch import restore_provider_status

    restore_provider_status(principal_id, resume_flow, cleanup_scope, retained_results)
    if previous_result is None and resume_flow.get("scheduled_task_run"):
        from nullion.artifact_lifecycle import (
            delivery_manifest,
            publication_file_digests,
        )

        selected = delivery_manifest(retained_results)
        if selected:
            state["artifacts"] = list(publication_file_digests(selected, retained_results))
    return tool_registry, resumed_usage


def _restore_completion_handoff(
    initial_state: _AgentTurnGraphState, prior: TurnContinuationEvidence | TurnResult | None
) -> None:
    handoff = getattr(prior, "completion_review_handoff", None)
    if not isinstance(handoff, _CompletionReviewHandoff):
        return
    from nullion.completion_pipeline import restore_recovery

    initial_state.update(
        restore_recovery(
            handoff.recovery_checkpoint, initial_state, _completion_review_original_request(initial_state)
        )
        or {}
    )
    initial_state["completion_requirement_contract_cache"] = dict(handoff.requirement_contract_cache)


def _step_user_message(step: MissionStep) -> str:
    source_clause = step.metadata.get("source_clause") if isinstance(step.metadata, dict) else None
    if isinstance(source_clause, str) and source_clause.strip():
        return source_clause.strip()
    return step.title


def _invoke_turn(initial_state: _AgentTurnGraphState, *, restore: Callable[[], None] | None = None) -> TurnResult:
    """Run exactly one graph and release the turn-owned resources on every exit."""
    from nullion.code_mode import finish_request
    from nullion.producer_completion import without_quality_review

    final = initial_state
    try:
        _return_to_browser_page(initial_state)
        if restore is not None:
            restore()
        final = _compiled_agent_turn_graph().invoke(
            without_quality_review(initial_state),
            config=_agent_turn_graph_config(initial_state.get("max_iterations")),
        )
        result = final.get("result")
        if not isinstance(result, TurnResult):
            raise RuntimeError("Agent turn graph finished without a TurnResult")
        return result
    finally:
        try:
            finish_request(final)
        finally:
            _finish_scoped_tools(final, initial_state["tool_registry"], initial_state["cleanup_scope"])


__all__ = ["AgentOrchestrator", "DispatchResult", "MissionResult", "TurnContinuationEvidence", "TurnResult"]
