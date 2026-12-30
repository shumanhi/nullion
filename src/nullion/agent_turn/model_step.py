"""Run the prepare, execute and publish phases of a model step in LangGraph."""

from __future__ import annotations

import json
import logging
import time
from enum import Enum
from functools import lru_cache
from pathlib import Path
from typing import Mapping

from langgraph.graph import END, START, StateGraph
from nullion.agent_turn.artifacts import (
    _completed_required_artifact_paths_for_turn,
    _completed_required_artifact_reply,
    _normalized_path_extensions,
    _required_attachment_extensions_from_turn_state,
    _turn_has_artifact_delivery_contract,
)
from nullion.agent_turn.completion import (
    _cancelled_agent_turn_update,
    _complete_agent_turn,
    _complete_verified_scheduled_summary,
    _current_prepared_answer,
    _finish_itemized_research,
)
from nullion.agent_turn.context import _tool_result_message_payload
from nullion.agent_turn.destinations import (
    _supplied_pages,
    _fresh_public_link_research,
)
from nullion.agent_turn.limits import _agent_turn_graph_config
from nullion.agent_turn.listings import (
    _compact_listing_selection,
    _native_listing_reply,
)
from nullion.agent_turn.native import (
    _complete_listing_selection,
    _complete_native_read_presentation,
)
from nullion.agent_turn.policy import (
    _completion_review_original_request,
    _failed_tool_result_count,
    _missing_scope_action_final_reply,
    _scheduler_action_contract_missing,
    _scope_execution_contract,
    _goal_refusals,
    _scope_request_stalled,
    _state_is_scheduled_task_run,
)
from nullion.agent_turn.prepare import (
    _apply_model_instructions,
    _assess_public_reads,
    _configure_attempt,
    _configure_provider,
    _check_before_writing,
    _prepare_read_tools,
    _source_context,
)
from nullion.agent_turn.provider import (
    _can_retry_research_publication,
    _compact_timed_out_request,
    _record_model_failure,
    _requires_workflow_profile,
    _submit_attempt,
)
from nullion.agent_turn.receipts import _last_useful_tool_message
from nullion.agent_turn.recovery import (
    _block_tools_for_recovery,
    _connector_recovery_failure_limit,
    _FocusedRecoveryToolRegistry,
    _maybe_widen_scope_after_scope_denial,
    _pdf_page_repair_update,
    _scheduled_artifact_recovery_update,
    _scheduled_report_pending_outcomes,
)
from nullion.agent_turn.reply import (
    _consume_model_reply,
    _consume_research_reply,
    _model_result,
)
from nullion.agent_turn.reports import _completion_review_open_task_reply
from nullion.agent_turn.request import (
    _ModelAnswer,
    _ModelAttempt,
    _ModelPrompt,
    _ModelProvider,
    _ModelReply,
    _ModelRequest,
    _ModelStep,
    _PreparedModel,
    _ResumeModel,
    _WriterPlan,
)
from nullion.agent_turn.selection import (
    _artifact_packaging_recovery_active,
    _artifact_selection_update,
    _only_finished_file,
    _planned_delivery_paths,
    _select_turn_delivery_paths,
)
from nullion.agent_turn.state import (
    _agent_turn_was_cancelled,
    _AgentTurnGraphState,
    _CompletionReviewDecision,
)
from nullion.agent_turn.telemetry import _record_model_timing
from nullion.agent_turn.tool_step import _bind_current_artifact_outcome
from nullion.agent_turn.research_workflow import _route_research
from nullion.agent_turn.writer import (
    _inline_terminal_state,
    _plan_itemized_lookup,
    _plan_writer,
    _retained_research_failure,
)
from nullion.artifacts import artifact_format_extension
from nullion.model_clients import ModelClientResponseError, is_model_timeout_error, model_failure_notice
from nullion.research_budget import current_budget
from nullion.response_sanitizer import sanitize_user_visible_reply
from nullion.workflow_reasoning import completed_changes

logger = logging.getLogger(__name__)


def _model_transition(step, outcome):
    if isinstance(outcome, _ModelRequest):
        return {"request": outcome, "route": "execute"}
    if isinstance(outcome, _ModelReply):
        return {"reply": outcome, "route": "publish"}
    delta = step["delta"]
    if isinstance(outcome, _ResumeModel):
        return {
            "turn": {**step["turn"], **outcome.update},
            "delta": {**delta, **outcome.update},
            "route": "prepare",
            "request": None,
        }
    return {"delta": {**delta, **outcome}, "route": "done"}


@lru_cache(maxsize=1)
def _model_step_graph():
    graph = StateGraph(_ModelStep)
    graph.add_node("prepare", lambda step: _model_transition(step, _model_preflight(step["turn"])))
    graph.add_node("execute", lambda step: _model_transition(step, _execute_model_request(step["request"])))
    graph.add_node("publish", lambda step: _model_transition(step, _publish_model_reply(step["reply"])))
    graph.add_edge(START, "prepare")
    for node in ("prepare", "execute", "publish"):
        graph.add_conditional_edges(
            node,
            lambda step: step["route"],
            {"prepare": "prepare", "execute": "execute", "publish": "publish", "done": END},
        )
    return graph.compile()


def _agent_turn_model_node(state: _AgentTurnGraphState) -> dict[str, object]:
    return _model_step_graph().invoke(
        {"turn": state, "delta": {}}, config=_agent_turn_graph_config(state.get("max_iterations"))
    )["delta"]


_SEARCH_UNAVAILABLE = (
    "I couldn’t search the web just now. The search engines didn’t answer or returned unrelated results, "
    "so I stopped instead of guessing. This usually clears up after a while. You can also name a website "
    "for me to look on, or choose another search provider in Settings."
)


def _search_unavailable_reply(results):
    """Also names what was looked for. A detail from memory, such as which gym is meant, shows only there."""
    from nullion.redaction import redact_text

    asked = next((queries for row in reversed(tuple(results or ()))
                  if (queries := ((getattr(row, "response_requirements", None) or {}).get("_planned_reads") or {}).get("search"))), ())
    words = [str((row.get("query") or "") if isinstance(row, dict) else row).split() for row in asked]
    looked_for = list(dict.fromkeys(redact_text(" ".join(row))[:200] for row in words if row))[:3]
    return _SEARCH_UNAVAILABLE + ("\n\nI was looking for: " + "; ".join(looked_for) if looked_for else "")


# After this many programs that show nothing new, Nullion stops reading and writes.
# After twice as many, a report it still owes is written from what was read.
_UNCHANGED_PROGRAMS = 3
# A chat's writer gets public pages whole, up to 120,000 characters each, and of longer ones what programs looked at.
# So cutting them into ever new pieces ends after this many programs.
_CUTTING_PROGRAMS = 5


def _owes_more_than_an_answer(state, workflow):
    """Whether this chat still has a file or something else to make from what it read."""
    from nullion.request_outcomes import RESEARCH_ANSWER_OUTCOME_KINDS

    return _turn_has_artifact_delivery_contract(state) or any(
        row["required"] and row["kind"] not in RESEARCH_ANSWER_OUTCOME_KINDS | {"action"}
        for row in workflow.outcomes.values())


def _close_repeating_research(state):
    """End research that only repeats what it already showed. In a chat, a file still to be made keeps it open.

    An open change does not: closing research leaves its tools available.
    """
    from nullion.research_budget import current_budget
    from nullion.retained_work_context import programs_since_a_source, unchanged_program_rounds

    budget = current_budget()
    if budget is None or state.get("scheduled_artifact_recovery"):
        return 0
    if not _state_is_scheduled_task_run(state):
        workflow = state.get("workflow_checkpoint")
        if workflow is None or _owes_more_than_an_answer(state, workflow):
            return 0
    if not budget.active or not budget.completed_sources or budget.required_sources - budget.attempted_sources:
        # Research that has not happened yet can't have run dry.
        return 0
    results = state.get("tool_results") or ()
    repeats = unchanged_program_rounds(results)
    if repeats >= _UNCHANGED_PROGRAMS or (
            not _state_is_scheduled_task_run(state) and (programs_since_a_source(results) or 0) >= _CUTTING_PROGRAMS):
        budget.finish_research("no_new_evidence")
    return repeats


def _answer_sent_back(state):
    """The last answer written in this turn that a check sent back, with what is still open below it.

    A check can add to an answer or ask for a correction. When no step is left for that, the person still gets
    the answer. Jobs and files keep their own rules for what may be delivered.
    """
    from nullion.redaction import redact_text
    from nullion.request_outcomes import RESEARCH_ANSWER_OUTCOME_KINDS, pending

    if _state_is_scheduled_task_run(state) or _turn_has_artifact_delivery_contract(state):
        return None
    request = str(state.get("user_message") or "").strip()

    def text_of(message):
        content = message.get("content")
        if isinstance(content, str):
            return content
        return "\n".join(str(block.get("text") or "") for block in content or ()
                         if isinstance(block, Mapping) and block.get("type") == "text")

    messages = state.get("messages") or ()
    asked = next((position for position in range(len(messages) - 1, -1, -1) if messages[position].get("role") == "user"
                  and request and request in text_of(messages[position])), None)
    if asked is None:
        return None  # Without its place, an answer to an earlier question could pass for this one.
    for message in reversed(messages[asked + 1:]):
        text = text_of(message).strip()
        if message.get("role") != "assistant" or not text or any(
                isinstance(block, Mapping) and block.get("type") == "tool_use"
                for block in message["content"] if not isinstance(message["content"], str)):
            continue
        workflow = state.get("workflow_checkpoint")
        # The answer names missing facts itself. An open change must never pass as done.
        left = [" ".join(redact_text(row["description"]).split())[:240]
                for row in (pending(workflow.outcomes) if workflow is not None else {}).values()
                if row["kind"] not in RESEARCH_ANSWER_OUTCOME_KINDS]
        return "\n".join((text, "", "**Not done yet**", *(f"- {item}" for item in left))) if left else text
    return None


def _prepared_end(state, compact_listing=None):
    """End with the listing or the checked report that is already there when no further model call can run."""
    if compact_listing is not None:
        return _complete_listing_selection(state, compact_listing)
    if state.get("scheduled_verified_delivery") is True:
        return _complete_verified_scheduled_summary(state, None)
    return None


def _model_preflight(state: _AgentTurnGraphState):
    state = state.copy()
    from nullion.research_budget import prepare_model

    repeats = _close_repeating_research(state)
    research_budget = prepare_model(state)
    listing_selection = _compact_listing_selection(state)
    compact_listing = (
        listing_selection if listing_selection is not None and not listing_selection.optional else None
    )
    scheduled_verified_delivery = state.get("scheduled_verified_delivery") is True
    if (research_budget is not None and research_budget.exhausted_writer()
            and (done := _prepared_end(state)) is not None):
        return done
    scheduled_recovery = state.get("scheduled_artifact_recovery")
    pending_report_outcomes = _scheduled_report_pending_outcomes(state) if scheduled_recovery else set()
    if (
        not scheduled_recovery
        and not scheduled_verified_delivery
        and not state.get("artifact_selection_pending")
        and (state.get("tool_flow_context") or {}).get("artifact_focus_min_source_results")
    ):
        if production := _scheduled_artifact_recovery_update(state, after_source_target=True):
            return _ResumeModel(production)
    if (
        scheduled_recovery
        and not state.get("artifact_selection_pending")
        and int(state.get("iterations") or 0) >= scheduled_recovery["iteration_limit"]
    ):
        completed = _completed_required_artifact_paths_for_turn(state, state.get("artifacts") or ())
        if completed:
            from nullion.completion_pipeline import remaining_execution_calls

            checkpoint = state.get("workflow_checkpoint")
            if (
                not scheduled_recovery.get("final_evidence_update")
                and any(checkpoint.outcomes[key]["required"] for key in pending_report_outcomes)
                and not _agent_turn_was_cancelled(state)
                and remaining_execution_calls(state) != 0
            ):
                # The file is ready. Leave one bounded opportunity to bind
                # its remaining evidence without reopening reads or rewriting it.
                update = {
                    "scheduled_artifact_recovery": {
                        **scheduled_recovery,
                        "final_evidence_update": True,
                        "iteration_limit": int(state["iterations"]) + 1,
                    },
                    "tool_registry": _FocusedRecoveryToolRegistry(
                        state["tool_registry"], set(), fixed_scope=True, allow_outcome_updates=True
                    ),
                }
                return _ResumeModel(update)
            selected = {**state, "artifact_terminal_selection_only": True}
            selection = {
                "artifact_terminal_selection_only": True,
                **_artifact_selection_update(
                    selected, list(completed), _completed_required_artifact_reply(completed)
                ),
            }
            if chosen := _only_finished_file({**selected, **selection}):
                return {**selection, **chosen}
            return _ResumeModel(selection)
        state = {
            **state,
            "response_presentation": {
                **(state.get("response_presentation") or {}),
                "scheduled_artifact_writer_exhausted": True,
            },
        }
        return _complete_agent_turn(
            state, final_text="The scheduled run could not finish all required files.", response_fulfilled=False
        )
    pdf_repair = state.get("pdf_page_repair")
    pdf_repair_now = pdf_repair and pdf_repair["start_iteration"] == int(state.get("iterations") or 0)
    if (
        repeats >= 2 * _UNCHANGED_PROGRAMS
        and not state.get("artifact_selection_pending")
        and not pdf_repair_now
        and not _artifact_packaging_recovery_active(state)
        and (recovery := _scheduled_artifact_recovery_update(state, over_limit=True)) is not None
    ):
        return _ResumeModel(recovery)
    if (
        research_budget is not None
        and research_budget.exhausted_writer()
        and not state.get("artifact_selection_pending")
        and not scheduled_recovery
        and not pdf_repair_now
        and not _artifact_packaging_recovery_active(state)
    ):
        if repair := _pdf_page_repair_update(state):
            return _ResumeModel(repair)
        recovery = _scheduled_artifact_recovery_update(state, over_limit=True)
        if recovery is not None:
            return _ResumeModel(recovery)
        from nullion.artifact_lifecycle import filter_delivery_paths

        candidates = filter_delivery_paths(state.get("artifacts") or (), state.get("tool_results") or ())
        if (
            not state.get("artifact_selection_nudged")
            and not _agent_turn_was_cancelled(state)
            and sum(artifact_format_extension(path) == ".html" for path in candidates) > 1
            and _planned_delivery_paths(state, candidates, state.get("tool_results") or ()) is None
        ):
            # A completed package can need one local, typed packaging pass even
            # after the research writer has finished. Selection has no effect
            # tools, and any subsequent repair remains local and bounded.
            selection = _artifact_selection_update(state, candidates, "The prepared files are ready for delivery.")
            return _ResumeModel(selection)
        if not _agent_turn_was_cancelled(state) and (done := _prepared_end(state, compact_listing)) is not None:
            return done
        prepared = _current_prepared_answer(state)
        message = prepared.outcome.user_visible_message if prepared else None
        if message is None and (written := _answer_sent_back(state)):
            return _complete_agent_turn(
                state, final_text=written, response_fulfilled=False, completion_failure_reply=written,
                retain_verified_partial=True,
            )
        if _state_is_scheduled_task_run(state) and _turn_has_artifact_delivery_contract(state):
            state = {
                **state,
                "response_presentation": {
                    **(state.get("response_presentation") or {}),
                    "scheduled_artifact_writer_exhausted": True,
                },
            }
        if message is None and not _state_is_scheduled_task_run(state) and not _turn_has_artifact_delivery_contract(state):
            from nullion.request_outcomes import found_links_reply

            message = found_links_reply(state.get("tool_results")) or None
        return _complete_agent_turn(
            state,
            final_text=message
            or "I reached the research limit before I could finish a verified answer. The completed source checks were retained.",
            response_fulfilled=False,
        )
    if _agent_turn_was_cancelled(state):
        return _cancelled_agent_turn_update(state)
    if (research_budget is not None and research_budget.second_round_over()
            and state.get("retained_itemized_results")):
        return _finish_itemized_research(state, research_budget.source_completed)
    if (research_budget is not None and research_budget.reason == "public_search_unavailable"
            and not _state_is_scheduled_task_run(state) and not _turn_has_artifact_delivery_contract(state)):
        # Nothing was read, so another model call could only guess.
        reply = _search_unavailable_reply(state.get("tool_results"))
        return _complete_agent_turn(
            state, final_text=reply, response_fulfilled=False,
            completion_failure_reply=reply, retain_verified_partial=True,
        )
    if listing := _native_listing_reply(state):
        final_text, updated_outcomes = listing
        if updated_outcomes is not None:
            state["workflow_checkpoint"].outcomes = updated_outcomes
        presentation = {
            **(state.get("response_presentation") or {}),
            "kind": "source_listing",
            "fulfillment_satisfied": True,
            "native_source_listing": True,
        }
        return _complete_agent_turn(
            {**state, "response_presentation": presentation},
            final_text=final_text,
            response_fulfilled=True,
            preparation_applied=True,
        )
    if compact_listing is not None and not compact_listing.choices:
        return _prepared_end(state, compact_listing)
    iterations = int(state.get("iterations") or 0)
    max_iterations = state.get("max_iterations")
    turn_limit = max_iterations
    from nullion.completion_pipeline import remaining_execution_calls

    execution_remaining = remaining_execution_calls(state)
    if execution_remaining is not None:
        max_iterations = (
            min(max_iterations, iterations + execution_remaining)
            if max_iterations is not None
            else iterations + execution_remaining
        )
        turn_limit = max_iterations
    if max_iterations is not None and iterations >= max_iterations and not state.get("artifact_selection_pending"):
        if (done := _prepared_end(state, compact_listing)) is not None:
            return done
        logger.warning(
            "Agent orchestrator reached max_iterations (conversation_id=%s, tool_results=%s)",
            state.get("conversation_id"),
            len(state.get("tool_results") or []),
        )
        tool_results = list(state.get("tool_results") or [])
        missing_scope_action = _scheduler_action_contract_missing(
            tool_registry=state.get("tool_registry"),
            tool_results=tool_results,
        )
        final_text = sanitize_user_visible_reply(
            user_message=state.get("user_message"),
            reply=(
                _missing_scope_action_final_reply(missing_scope_action, tool_results=tool_results,
                                                  tool_registry=state.get("tool_registry"))
                if missing_scope_action
                else _last_useful_tool_message(tool_results)
            ),
            tool_results=tool_results,
            source="agent",
        )
        from nullion.artifact_lifecycle import artifact_candidate_versions

        artifact_candidates = list(state.get("artifacts") or ())
        selected, ambiguous, equivalent_reply = _select_turn_delivery_paths(
            state, artifact_candidates, tool_results, final_text
        )
        final_text = equivalent_reply or final_text
        current = artifact_candidate_versions(tool_results)
        previous = state.get("artifact_selection_versions") or {}
        changed = any(
            current.get(str(Path(path).resolve())) != previous.get(str(Path(path).resolve()))
            for path in artifact_candidates
        )
        selected_formats = [artifact_format_extension(path) for path in selected]
        duplicate_selection = len(selected_formats) > len(set(selected_formats)) and (
            not state.get("artifact_selection_nudged") or changed
        )
        missing_selected_formats = (
            set(_required_attachment_extensions_from_turn_state(state)) - set(selected_formats)
        ).intersection(_normalized_path_extensions(artifact_candidates))
        from nullion.artifact_lifecycle import identity

        retained = {
            identity(path)
            for path in (state.get("artifact_packaging_request") or {}).get("retained_paths", ())
            if isinstance(path, str)
        }
        retained_revised = any(
            identity(path) in retained and current.get(identity(path)) != previous.get(identity(path))
            for path in artifact_candidates
        )
        if (
            artifact_candidates
            and not missing_scope_action
            and (ambiguous or duplicate_selection or missing_selected_formats or retained_revised)
            and _planned_delivery_paths(state, artifact_candidates, tool_results) is None
            and int(state.get("artifact_selection_count") or 0) < 3
        ):
            # The execution budget stops production, not the one internal
            # selection needed to deliver files already produced. Its registry
            # exposes no executable actions; the normal review follows it.
            selection = _artifact_selection_update(
                state, artifact_candidates, "The prepared files are ready for final review."
            )
            return _ResumeModel(selection)
        state = {**state, "artifacts": selected, "selected_artifact_paths": selected}
        if not missing_scope_action:
            _bind_current_artifact_outcome(state, final_text)
        return _complete_agent_turn(
            state,
            final_text=final_text,
            reached_iteration_limit=turn_limit is not None and iterations >= turn_limit,
            response_fulfilled=False if missing_scope_action else None,
            completion_failure_reply=final_text if missing_scope_action else None,
            review_at_limit=not missing_scope_action,
        )
    return _ModelRequest(
        state,
        research_budget,
        listing_selection,
        scheduled_recovery,
        pending_report_outcomes,
        iterations,
        max_iterations,
    )


def _stop_refused_proof(turn: _ModelRequest) -> bool:
    """Answer from what was done once a goal's proof was refused too often.

    That is twice after a change and three times before any. A lookup gets one more try. The second refusal warns.
    """
    refused = _goal_refusals(turn.results)
    goal, refusals = max(refused.items(), key=lambda item: item[1], default=("", 0))
    if (refusals < 2 or turn.budget is None and current_budget() is None or turn.state.get("artifact_selection_pending")
            or _state_is_scheduled_task_run(turn.state) or _turn_has_artifact_delivery_contract(turn.state)):
        return False
    from nullion.request_outcomes import READ_GOALS, pending

    checkpoint = turn.state.get("workflow_checkpoint")
    outcomes = checkpoint.outcomes if checkpoint is not None else {}
    still_open = pending(outcomes)
    limit = 2 if completed_changes(turn.results, turn.state.get("tool_registry")) else 3
    stuck = {key for key, count in refused.items()
             if (key in still_open or key not in outcomes)
             and count >= limit + (outcomes.get(key, {}).get("kind") in READ_GOALS)}
    # Closing research would also end a lookup this request still needs. One refusal is normal.
    lookup_open = any(key not in stuck and row["kind"] in READ_GOALS and refused.get(key, 0) < 2
                      for key, row in still_open.items())
    if stuck and not lookup_open:
        budget = turn.budget = turn.budget or current_budget()
        budget.activate()
        budget.finish_research("proof_refused")
        # Recording goals is over. Any unfinished action keeps its own tools.
        turn.scope_correction = True
        return True
    if turn.state.get("refused_proof_warned") != goal:
        turn.state = {
            **turn.state,
            "refused_proof_warned": goal,
            "messages": [
                *(turn.state.get("messages") or []),
                {"role": "user", "content": [{"type": "text", "text":
                    f"The evidence for goal {json.dumps(goal)} was refused twice. Recording it changes nothing for the user. "
                    "Unless you can now cite the exact field, stop trying and answer: say what was done, what was not "
                    "and why. Never repeat a completed action to get better evidence."}]},
            ],
        }
    return False


def _can_end_in_answer(turn: _ModelRequest) -> bool:
    """Whether research can stop here with a written answer. A job and an owed file have to be finished instead."""
    return (turn.budget is not None and not _state_is_scheduled_task_run(turn.state)
            and not _turn_has_artifact_delivery_contract(turn.state))


def _recover_model_scope(turn: _ModelRequest):
    """Retry the scoped operation without replaying successful effects."""
    turn.iterations += 1
    proof_refused = _stop_refused_proof(turn)
    if (
        not proof_refused
        and not turn.state.get("artifact_selection_pending")
        and not turn.state.get("scheduled_artifact_recovery")
        and _scope_request_stalled(turn.results)
    ):
        from nullion.request_outcomes import research_recovery_documents
        from nullion.workflow_recovery import fingerprint

        # One correction for each real step. Asking for other tools again does not earn another. Looking into saved text
        # does not either, where the next stop is an answer. A job or a file would end unfinished there.
        ends_in_answer = _can_end_in_answer(turn)
        idle = {"request_tool_scope", *(("inspect_retained_evidence",) if ends_in_answer else ())}
        substantive = next((row for row in reversed(turn.results) if row.tool_name not in idle), None)
        key = fingerprint([substantive.invocation_id if substantive is not None else "", "scope"])
        if turn.state.get("scope_stall_repair_key") == key:
            if recovery := _scheduled_artifact_recovery_update(turn.state):
                return _ResumeModel(recovery)
            if ends_in_answer and not turn.budget.writing():
                turn.budget.finish_research("scope_selection_stalled")
                return None
            from nullion.review_publication import render_incomplete_review

            failure = render_incomplete_review(
                _CompletionReviewDecision("blocked", runtime_failure_code="scope_selection_stalled")
            )
            return _complete_agent_turn(
                {**turn.state, "terminal_recovery_code": "scope_selection_stalled"},
                final_text=failure,
                response_fulfilled=False,
                completion_failure_reply=failure,
            )
        turn.scope_correction = True
        from nullion.workflow_reasoning import pending_read_page_requests

        current_page_results = [
            row
            for row in turn.results
            if not row.error
            and not any(
                (row.response_requirements or {}).get(flag)
                for flag in ("_retained_observation", "_native_reused_observation")
            )
        ]
        page_reads = [
            {"tool_name": tool_name, "invocation_id": identity}
            for identity, (tool_name, _, _) in reversed(pending_read_page_requests(current_page_results).items())
        ][:8]
        checkpoint = turn.state.get("workflow_checkpoint")
        if (
            ends_in_answer
            and checkpoint is not None
            and not page_reads
            and not _supplied_pages(turn.state)
            and _fresh_public_link_research(turn.results, checkpoint.outcomes, include_listed_links=True)
            and research_recovery_documents(current_page_results, turn.budget.source_completed)
        ):
            # Publish from existing page text. A discovery-only capture still
            # needs the correction turn's read tools to open its destinations.
            turn.budget.finish_research("scope_selection_stalled")
            turn.scope_correction = False
        pagination_hint = (
            " For listings needed to satisfy the original request, call the existing read tool "
            "with the exact next_page_request from its native receipt. Preserve the query and "
            "provider, and do not restart completed listings or repeat any completed action. "
            "Pending native pages: " + json.dumps(page_reads)
            if page_reads
            else ""
        )
        if turn.scope_correction:
            turn.state = {
                **turn.state,
                "scope_stall_repair_key": key,
                "messages": [
                    *(turn.state.get("messages") or []),
                    {
                        "role": "user",
                        "content": [
                            {
                                "type": "text",
                                "text": "Runtime scope correction: the last tool request brought nothing new. The tools are already available. "
                                "Selecting tools does not execute the outstanding work. Use a currently available tool to "
                                "resolve a missing outcome, try a different source if the last one failed, or answer from "
                                "the completed evidence and say what is missing. "
                                "Tool discovery is paused for this response." + pagination_hint,
                            }
                        ],
                    },
                ],
            }
    if _failed_tool_result_count(turn.results, tool_name="connector_request") >= _connector_recovery_failure_limit(
        turn.state
    ):
        last_connector_failure = next(
            (
                result
                for result in reversed(turn.results)
                if result.tool_name == "connector_request" and result.status != "completed"
            ),
            None,
        )
        if last_connector_failure is not None:
            recovery_update = _maybe_widen_scope_after_scope_denial(
                turn.state,
                result=last_connector_failure,
                tool_registry=turn.registry,
                tool_results=turn.results,
                tool_recovery_scopes_attempted=turn.recovery_scopes,
            )
            if recovery_update is not None:
                widened_registry, scope_result, recovery_scope = recovery_update
                turn.registry = _block_tools_for_recovery(widened_registry, {"connector_request"})
                turn.results.append(scope_result)
                turn.recovery_scopes.append(recovery_scope)
                turn.state = dict(turn.state)
                turn.state.update(
                    {
                        "messages": [
                            *list(turn.state.get("messages") or []),
                            {
                                "role": "user",
                                "content": [
                                    {
                                        "type": "text",
                                        "text": _tool_result_message_payload(scope_result),
                                    }
                                ],
                            },
                        ],
                        "tool_registry": turn.registry,
                        "tool_results": turn.results,
                        "tool_recovery_scopes_attempted": turn.recovery_scopes,
                    }
                )


def _model_call_exhausted(
    prepared: _PreparedModel,
):
    turn = prepared.turn
    if (done := _prepared_end(turn.state, turn.compact_listing)) is not None:
        return done
    if retained := _retained_research_failure(prepared, timed_out=False, exhausted=True):
        return retained
    return _complete_agent_turn(
        turn.state,
        final_text=_last_useful_tool_message(turn.results),
        reached_iteration_limit=True,
        review_at_limit=True,
    )


def _complete_after_timeout(
    prepared: _PreparedModel,
):
    turn = prepared.turn
    recovery = _scheduled_artifact_recovery_update(turn.state)
    if recovery is not None:
        # This attempt reached the provider. Keep its usage and round number
        # when the graph returns to preparation, just as a normal reply does.
        return _ResumeModel({"iterations": turn.iterations, "work_usage": turn.usage, **recovery})
    if retained := _retained_research_failure(prepared, timed_out=True):
        return retained
    from nullion.execution_outcome import prepared_answer_matches

    request = _completion_review_original_request(turn.state)
    retained = turn.state.get("completion_prepared_answer")
    if (
        prepared_answer_matches(
            retained, request, turn.state.get("tool_results") or (), turn.state.get("artifacts") or ()
        )
        and retained.outcome.user_visible_message
    ):
        # Existing content is reusable only for these exact receipts and files.
        presentation = {
            **(turn.state.get("response_presentation") or {}),
            "producer_interruption": "model_timeout",
        }
        return _complete_agent_turn(
            {**turn.state, "response_presentation": presentation},
            final_text=retained.outcome.user_visible_message,
            model_timed_out=True,
            preparation_applied=True,
        )
    completed_required_artifacts = _completed_required_artifact_paths_for_turn(
        turn.state,
        list(turn.state.get("artifacts") or []),
    )
    if completed_required_artifacts:
        return _complete_agent_turn(
            turn.state,
            final_text=_completed_required_artifact_reply(completed_required_artifacts),
            response_fulfilled=True,
            model_timed_out=True,
        )
    unresolved = ("the model timed out while preparing the response",)
    timeout_failure_reply = _completion_review_open_task_reply(
        _CompletionReviewDecision("blocked", unresolved, runtime_failure_code="model_response_timeout")
    )
    return _complete_agent_turn(
        turn.state,
        final_text=timeout_failure_reply,
        response_fulfilled=False,
        model_timed_out=True,
        completion_failure_reply=timeout_failure_reply,
    )


def _provider_failure(plan: _PreparedModel, exc: Exception):
    turn = plan.turn
    if isinstance(exc, ModelClientResponseError):
        logger.warning(
            "agent model response failed conversation_id=%s iteration=%s code=%s",
            turn.state.get("conversation_id"),
            turn.iterations,
            exc.code,
        )
    elif not turn.results:
        raise exc
    if retained := _retained_research_failure(plan, timed_out=False):
        return retained
    # Keep authored work and native receipts even when the provider failed.
    failure = model_failure_notice(exc) or "I couldn't finish the response because the model request failed."
    return _complete_agent_turn(
        {**turn.state, "tool_results": turn.results, "tool_registry": turn.registry},
        final_text=failure,
        response_fulfilled=False,
        model_response_failed=True,
        completion_failure_reply=failure,
    )


def _ran_out_while_writing(attempt: _ModelAttempt, elapsed: float) -> bool:
    """Whether the answer was still arriving when its time ended. A silent call ends earlier."""
    return attempt.writing_limit is not None and elapsed >= attempt.writing_limit - .5 > attempt.timeout


def _retry_after_timeout(plan: _PreparedModel, attempt: _ModelAttempt, number: int, limit: int, elapsed: float):
    """Return the type of the next provider call, a finished native answer, or None when no other call fits."""
    turn = plan.turn
    logger.warning(
        "agent model timeout conversation_id=%s iteration=%s attempt=%s timeout_seconds=%s",
        turn.state.get("conversation_id"),
        turn.iterations,
        number,
        attempt.timeout if attempt.writing_limit is None else attempt.writing_limit,
    )
    if not (turn.checkpoint and turn.checkpoint.findings) and (
        native := _complete_native_read_presentation(turn.state, turn.checkpoint, recovery_reason="timeout")
    ):
        return native
    if _can_retry_research_publication(plan, attempt, number, limit):
        # Preserve the smaller packet on retry, even when this call must finish.
        compact = _compact_timed_out_request(plan)
        if (not plan.writer.required_action and not plan.prompt.production
                and turn.budget.writing(reserve_answer=True)):
            return _RetryModel.PUBLISH
        if compact:
            return _RetryModel.RESUME
    remaining = turn.budget.writing_remaining() if turn.budget is not None else None
    if remaining is not None and not plan.prompt.production:
        if _ran_out_while_writing(attempt, elapsed) and number < limit and not plan.writer.required_action:
            # The same answer would run out of time again.
            plan.prompt.options = {**plan.prompt.options, "system": str(plan.prompt.options.get("system") or "") + (
                "\nYour first answer was too long for the time there is. Write a much shorter one now, with the most important "
                "part of what was asked first. Say in one sentence what you left out.")}
        if attempt.phase == "writing" and remaining and number <= limit and not plan.prompt.message_only_repair:
            return _RetryModel.PUBLISH
        seconds = turn.budget.answer_seconds(plan.prompt.options.get("timeout"))
        if seconds is not None:
            if remaining < seconds:
                return None
            if (
                number == limit
                and attempt.phase in {"research", "writing"}
                and not plan.prompt.message_only_repair
            ):
                return _RetryModel.PUBLISH
            if turn.budget.exhausted_writer():
                return None
    return _RetryModel.RESUME if number < limit else None


class _RetryModel(Enum):
    RESUME = "resume"
    PUBLISH = "publish"


def _handle_attempt_failure(plan, attempt, exc, started, number, limit):
    turn = plan.turn
    turn.state = {**turn.state, "iterations": turn.iterations, "work_usage": turn.usage}
    if _agent_turn_was_cancelled(turn.state):
        return _cancelled_agent_turn_update(turn.state)
    _record_model_failure(plan, attempt, exc, started, number)
    if (done := _prepared_end(turn.state, turn.compact_listing)) is not None:
        return done
    if turn.budget is not None and turn.budget.second_round_over() and turn.state.get("retained_itemized_results"):
        return _finish_itemized_research(_inline_terminal_state(turn, plan.writer), turn.budget.source_completed)
    if is_model_timeout_error(exc) and not isinstance(exc, ModelClientResponseError):
        return (_retry_after_timeout(plan, attempt, number, limit, time.monotonic() - started)
                or _complete_after_timeout(plan))
    if number < limit and not isinstance(exc, ModelClientResponseError) and model_failure_notice(exc) is None:
        return _RetryModel.RESUME
    return _provider_failure(plan, exc)


def _run_provider(plan: _PreparedModel):
    """Retry only the provider call. Never restart the turn or execute a partial tool proposal."""
    from nullion.completion_pipeline import remaining_execution_calls

    turn, provider = plan.turn, plan.provider
    limit = 1 if turn.scheduled_recovery or plan.prompt.message_only_repair or turn.verified_delivery else 2
    number = 1
    action = _RetryModel.RESUME
    while True:
        if _agent_turn_was_cancelled(turn.state):
            return _cancelled_agent_turn_update(turn.state)
        remaining = remaining_execution_calls(turn.state)
        if remaining == 0:
            return _model_call_exhausted(plan)
        attempt = _ModelAttempt()
        _configure_attempt(plan, attempt, remaining, number, action is _RetryModel.PUBLISH)
        if attempt.planning_lookup:
            _plan_itemized_lookup(plan, attempt)
        if (terminal := _route_research(plan, attempt, number)) is not None:
            return terminal
        if provider.promoted:
            attempt.options.pop("text_delta_callback", None)
        started = time.monotonic()
        try:
            _submit_attempt(plan, attempt)
        except Exception as exc:
            action = _handle_attempt_failure(plan, attempt, exc, started, number, limit)
            if not isinstance(action, _RetryModel):
                return action
            number += 1
            continue
        if not _requires_workflow_profile(plan, attempt):
            return _ModelReply(plan, attempt)
        _record_model_timing(plan, attempt, attempt.response)
        turn.state["workflow_profile_required"] = True
        provider.promoted = True
        provider.client = provider.workflow


def _execute_model_request(turn: _ModelRequest):
    if (terminal := _recover_model_scope(turn)) is not None:
        return terminal
    source = _source_context(turn)
    _assess_public_reads(turn, source)
    prompt = _ModelPrompt()
    _prepare_read_tools(turn, source, prompt)
    _check_before_writing(turn, source, prompt)
    _apply_model_instructions(turn, source, prompt)
    plan = _PreparedModel(turn, source, prompt, _WriterPlan(), _ModelProvider())
    _configure_provider(plan)
    _plan_writer(plan)
    return _run_provider(plan)


def _publish_model_reply(reply: _ModelReply):
    """Interpret exactly one successful attempt against its own evidence index."""
    plan, attempt = reply.plan, reply.attempt
    parsed = _ModelAnswer()
    update = _consume_model_reply(plan, attempt, parsed)
    if update is None:
        update = _consume_research_reply(plan, attempt, parsed)
    if update is None:
        update = _model_result(plan, attempt, parsed)
    return update
