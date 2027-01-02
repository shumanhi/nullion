"""Close a turn once, preserving completed work and outstanding obligations."""

from __future__ import annotations

import logging
from copy import deepcopy
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Mapping
from uuid import uuid4

from nullion.agent_turn import held_answer
from nullion.agent_turn.artifacts import (
    _artifact_roots_for_agent_turn,
    _artifact_verification_roots,
    _bind_selected_package_artifacts,
    _completed_required_artifact_paths_for_turn,
    _completed_required_artifact_reply,
    _refresh_scoped_delivery_context,
    _required_attachment_extensions_from_turn_state,
    _required_delivery_tools,
    _required_embedded_media_extensions_from_turn_state,
    _scheduled_verified_report_paths,
    _turn_has_artifact_delivery_contract,
)
from nullion.agent_turn.destinations import (
    _checked_public_research_sources,
    _fresh_public_link_research,
)
from nullion.agent_turn.policy import (
    _completed_tool_names,
    _completion_review_original_request,
    _public_read_request,
    _missing_scope_action_final_reply,
    _scheduler_action_contract_missing,
    _scope_required_tool_names,
    research_answer_complete,
    _state_is_scheduled_task_run,
)
from nullion.agent_turn.receipts import _mixed_manual_cron_receipt
from nullion.agent_turn.resources import _browser_resource, _keep_browser_page
from nullion.agent_turn.selection import (
    VERSIONS_UNCLEAR,
    _answer_above_file_note,
    _artifact_selection_update,
    _introduced_files,
    _select_turn_delivery_paths,
    _verify_interrupted_delivery_paths,
)
from nullion.agent_turn.state import (
    TurnResult,
    _agent_turn_thinking_text,
    _agent_turn_was_cancelled,
    _AgentTurnGraphState,
    _CompletionReviewDecision,
    answer_headline,
)
from nullion.browser_capture_contract import (
    completed_capture_paths,
    delivered_capture_paths,
)
from nullion.research_budget import QUESTION_LIMIT, ResearchBudget
from nullion.response_fulfillment_contract import (
    artifact_paths_from_tool_results,
    evaluate_response_fulfillment,
)
from nullion.response_sanitizer import sanitize_user_visible_reply
from nullion.source_selection import SOURCE_CHECK_FAILURE, only_failed_source_check, pending_source_selection
from nullion.tool_repair_contract import (
    terminally_unavailable_tool_names as _terminally_unavailable_tool_names,
)
from nullion.tools import ToolRegistry, ToolResult, normalize_tool_status
from nullion.workflow_reasoning import deferred_execution_receipts

logger = logging.getLogger(__name__)
_FILE_WITHHELD = "A prepared file changed before delivery and was withheld."


def _cancelled_agent_turn_update(state: _AgentTurnGraphState) -> dict[str, object]:
    return _complete_agent_turn(state, final_text="Stopped by /stop.", response_fulfilled=False)


def _current_prepared_answer(state):
    """Bind the answer to the receipts it saw, including any earlier failures."""
    from nullion.browser_verified_records import verified_browser_pages
    from nullion.execution_outcome import PreparedAnswer, prepared_answer_matches

    answer = state.get("completion_prepared_answer")
    if not isinstance(answer, PreparedAnswer) or not answer.outcome.user_visible_message:
        return None
    results = state.get("tool_results") or ()
    later = results[answer.receipt_count :]
    # A failed batch may still contain fresh rows. Those must reach the
    # normal capture renderer, not be eclipsed by an earlier draft.
    if any(row.status != "failed" for row in later) or (later and verified_browser_pages(later)):
        return None
    if prepared_answer_matches(
        answer,
        _completion_review_original_request(state),
        results[: answer.receipt_count],
        state.get("artifacts") or (),
    ):
        return answer
    return None


def _preserved_source_answer_on_failure(state, failure_reply: str | None) -> tuple[str, dict] | None:
    if _state_is_scheduled_task_run(state):
        return None
    if (state.get("response_presentation") or {}).get("reviewed_source_recovery") is True:
        # The common reviewer already published its grounded, structured facts.
        # Literal source salvage must not replace that answer with raw excerpts.
        return None
    from nullion.browser_verified_records import captured_browser_reply

    results = state.get("tool_results") or ()
    artifacts = state.get("artifacts") or ()
    metadata = {
        **(state.get("response_presentation") or {}),
        "source_report_status": "partial",
        "fulfillment_satisfied": False,
    }
    if prepared := _current_prepared_answer(state):
        reply = prepared.outcome.user_visible_message
        # A resumed terminal error is already the chosen reply. It is not
        # a separate set of findings to annotate with a second file notice.
        if not prepared.finalized and _turn_has_artifact_delivery_contract(state) and not _completed_required_artifact_paths_for_turn(
            state, list(artifacts)
        ):
            from nullion.chat_text import UserMessage, render_user_message

            reply = render_user_message(
                UserMessage(
                    paragraphs=(reply,),
                    footer="The requested file could not be attached. The findings above are available in text.",
                )
            )
        return reply, {
            **metadata,
            "source_answer_preserved": True,
            "source_answer_terminal_failure": failure_reply,
        }
    if captured := captured_browser_reply(
        results,
        previous=getattr(state.get("workflow_checkpoint"), "browser_provider_snapshots", ()),
        request_invocation_ids=state.get("invocation_metadata") or {},
    ):
        reply, count = captured
        return reply, {
            **metadata,
            "verified_browser_results": bool(count),
            "verified_browser_page_count": count,
            "retained_research_findings": True,
        }
    return None


def _render_scheduled_report_presentation(state, final_text):
    if not (state.get("tool_flow_context") or {}).get("scheduled_task_run"):
        return state, final_text
    from nullion.chat_text import render_report_envelope

    layout = {}
    rendered = render_report_envelope(final_text, diagnostics=layout, include_title=False)
    if layout:
        state = {**state, "response_presentation": {**dict(state.get("response_presentation") or {}), **layout}}
    return state, rendered


def is_written_answer(text):
    """Whether text that ends a request is an answer, not broken form data or a written-out tool request."""
    from nullion.response_sanitizer import holds_written_tool_call

    return not text.startswith(("{", "[{", "```")) and not holds_written_tool_call(text)


def unconfirmed_answer(text):
    """An answer that nothing checked is shown, never dropped. The reader learns once what it is."""
    note = "This answer is not confirmed against the sources."
    return text if text.startswith(note) else f"{note}\n\n{text}"


def _finish_itemized_research(state, source_completed, *, reply=None, submitted=False, reviewed_items=None,
                              reached_call_limit=False, **failure):
    """Publish the committed items when tools or the writer reach a terminal result."""
    from nullion.request_outcomes import (
        apply_research_answer,
    )

    from .destinations import _publication_receipts, _publication_scope

    registry = state["tool_registry"]
    receipts = state["tool_results"]
    results = list(_publication_receipts(receipts, _publication_scope(receipts, registry=registry)))
    checkpoint = state["workflow_checkpoint"]
    retained = state.get("retained_itemized_results") or ()
    if reply is None:
        captions = (state.get("itemized_layout") or {}).get("captions", {})
        reply = apply_research_answer(
            {"items": [], "captions": captions},
            checkpoint,
            results,
            registry,
            source_completed,
            retained_items=retained,
            read_attempts=receipts,
            reached_call_limit=reached_call_limit,
            request_text=_public_read_request(state),
            picked_details=(state.get("tool_flow_context") or {}).get("picked_open_details"),
            headline=answer_headline(state, state.get("itemized_layout")),
        )
    fulfilled = (
        (submitted or bool(retained))
        and research_answer_complete(checkpoint, results, source_completed, registry)
    )
    reviewed = retained if reviewed_items is None else reviewed_items
    if reply and (submitted or retained) and not _state_is_scheduled_task_run(state):
        layout = state.get("itemized_layout") or {}
        # A draft menu can assume matches that did not qualify. Use the shared
        # partial-result continuation when no supported matches survived.
        if (layout.get("next_steps")
                and (fulfilled or any(item.supports_follow_up for item in reviewed))
                and not any(row.get("itemized", {}).get("exact_format_excerpt")
                            for row in checkpoint.outcomes.values())):
            from nullion.agent_turn.discovery import _only_public_results
            from nullion.next_steps import menu_below, with_open_details

            # A list from mails, files or accounts has nothing to get from a website.
            picked = (state.get("tool_flow_context") or {}).get("picked_open_details")
            public = _only_public_results([row for row in results if row.tool_name != "browser_run_task"])
            menu = with_open_details(layout["next_steps"], reviewed, tried=picked) if public else layout["next_steps"]
            state = {
                **state,
                "response_presentation": {**(state.get("response_presentation") or {}), "next_steps": menu_below(menu, reply)},
            }
    return _complete_agent_turn(
        state,
        final_text=reply,
        response_fulfilled=fulfilled,
        completion_failure_reply=None if fulfilled else reply,
        normal_finalization=fulfilled,
        retain_verified_partial=not fulfilled,
        **({} if fulfilled else failure),
    )


def _complete_agent_turn(
    state: _AgentTurnGraphState,
    *,
    final_text: str | None,
    suspended_for_approval: bool = False,
    approval_id: str | None = None,
    reached_iteration_limit: bool = False,
    raw_tool_payload_blocked: bool = False,
    response_fulfilled: bool | None = None,
    model_timed_out: bool = False,
    model_response_failed: bool = False,
    completion_failure_reply: str | None = None,
    normal_finalization: bool = False,
    review_at_limit: bool = False,
    preparation_applied: bool = False,
    native_confirmation_only: bool = False,
    research_fallback: bool = False,
    retain_verified_partial: bool = False,
    last_text_written: bool = False,
) -> dict[str, object]:
    return _TurnCompletion(
        state=state,
        final_text=final_text,
        suspended_for_approval=suspended_for_approval,
        approval_id=approval_id,
        reached_iteration_limit=reached_iteration_limit,
        raw_tool_payload_blocked=raw_tool_payload_blocked,
        response_fulfilled=response_fulfilled,
        model_timed_out=model_timed_out,
        model_response_failed=model_response_failed,
        completion_failure_reply=completion_failure_reply,
        normal_finalization=normal_finalization,
        review_at_limit=review_at_limit,
        preparation_applied=preparation_applied,
        native_confirmation_only=native_confirmation_only,
        research_fallback=research_fallback,
        retain_verified_partial=retain_verified_partial,
        last_text_written=last_text_written,
    ).resolve()


def _complete_empty_answer(state: _AgentTurnGraphState) -> dict[str, object]:
    """End a turn whose last answer was empty. A job reads the fact later: an alert job may have found nothing to say."""
    failure = "I couldn’t finish preparing an answer from the sources checked."
    presentation = {**(state.get("response_presentation") or {}), "empty_answer": True}
    return _complete_agent_turn(
        {**state, "response_presentation": presentation},
        final_text=failure,
        response_fulfilled=False,
        completion_failure_reply=failure,
    )


def _complete_verified_scheduled_summary(state: _AgentTurnGraphState, text: str | None) -> dict[str, object]:
    """Use a single summary, or retain independently verified file delivery."""
    from nullion.response_sanitizer import (
        is_raw_tool_payload_reply,
        is_safe_raw_tool_payload_replacement_reply,
    )

    state, text = _render_scheduled_report_presentation(state, text)
    results = state.get("tool_results") or ()
    unsafe = is_raw_tool_payload_reply(reply=text, tool_results=results) or (
        is_safe_raw_tool_payload_replacement_reply(reply=text, tool_results=results)
    )
    if text and not unsafe:
        text = sanitize_user_visible_reply(
            user_message=state.get("user_message"),
            reply=text,
            tool_results=results,
            presentation_metadata=state.setdefault("response_presentation", {}),
            defer_action_receipts=True,
        )
    unavailable = not text or unsafe or (state.get("response_presentation") or {}).get("fulfillment_satisfied") is False
    if unavailable:
        text = "Report attached. The chat summary could not be delivered."
        state = {
            **state,
            "response_presentation": {
                **(state.get("response_presentation") or {}),
                "report_summary_unavailable": True,
            },
        }
    return _complete_agent_turn(
        state, final_text=text, response_fulfilled=False if unavailable else None, normal_finalization=True)


@dataclass(slots=True)
class _TurnCompletion:
    """Apply native receipts and preserve useful work at every terminal exit."""

    state: _AgentTurnGraphState
    final_text: str | None
    suspended_for_approval: bool
    approval_id: str | None
    reached_iteration_limit: bool
    raw_tool_payload_blocked: bool
    response_fulfilled: bool | None
    model_timed_out: bool
    model_response_failed: bool
    completion_failure_reply: str | None
    normal_finalization: bool
    review_at_limit: bool
    preparation_applied: bool
    native_confirmation_only: bool
    research_fallback: bool
    retain_verified_partial: bool
    last_text_written: bool  # The model wrote it, although the request ended early.
    answer_brought_back: bool = field(init=False, default=False)
    composes_first: bool = field(init=False, default=False)  # A stopped report is composed before its kept answer counts.
    native_failure_reply: str | None = field(init=False)
    scheduled_verified: bool = field(init=False)
    ready_paths: tuple[str, ...] = field(init=False)
    scheduled_file_changed: bool = field(init=False)
    budget: ResearchBudget | None = field(init=False)
    retained_terminal_output: bool = field(init=False)
    workflow: Any = field(init=False)
    source_selection: Any = field(init=False)
    tool_registry: ToolRegistry = field(init=False)
    cleanup_scope: str = field(init=False)
    required_artifact_extensions: list[str] = field(init=False)
    artifact_delivery_required: bool = field(init=False)
    artifact_delivery_satisfied: bool = field(init=False)
    budget_continuation_scope: dict = field(init=False)
    stopped_with_open_work: bool = field(init=False, default=False)
    results: list[ToolResult] = field(init=False)
    research_submission: dict | None = field(init=False)

    @property
    def awaiting_input(self) -> bool:
        return (self.state.get("response_presentation") or {}).get("needs_input") is True

    def resolve(self):
        self._bring_back_held_answer()
        self._prepare_content()
        if self.composes_first:
            self._bring_back_held_answer()
        self._bring_back_unrepaired_draft()
        self._hold_back_found_files()
        self._apply_producer_status()
        self._apply_action_receipts()
        selection = self._select_deliverables()
        if selection is not None:
            return selection
        self._record_outcomes()
        self._preserve_research()
        self._name_unopened_pages()
        self._attach_tracking_question()
        self._prepare_continuation()
        self._publish()
        return self._result()

    def _bring_back_held_answer(self):
        """End with the answer that was handed in, if the request would otherwise end with less.

        From here on it counts as handed in now, so a limit or an error after it changes nothing about it. A stopped report
        with open goals is first composed from everything it read. It gets this answer only if no model wrote that text.
        """
        from nullion.read_delivery import has_current_account_reads
        from nullion.request_outcomes import RESEARCH_ANSWER_OUTCOME_KINDS, append_verified_source_links, satisfied

        held, workflow = self.state.get(held_answer.FIELD), self.state.get("workflow_checkpoint")
        presentation, results = self.state.get("response_presentation") or {}, self.state.get("tool_results") or ()
        if (
            not held or self.answer_brought_back or workflow is None or self.suspended_for_approval or self.awaiting_input
            or self.native_confirmation_only or self.state.get("scheduled_verified_delivery")
            or _agent_turn_was_cancelled(self.state)
            or pending_source_selection(results)
            or _turn_has_artifact_delivery_contract(self.state)
        ):
            return
        job = _state_is_scheduled_task_run(self.state)
        account_reads = job and has_current_account_reads(results, self.state["tool_registry"])
        if account_reads and held_answer.is_only_a_search(held["text"], results):
            return
        prepared = _current_prepared_answer(self.state)
        if not self.composes_first and prepared and prepared.outcome.user_visible_message == self.final_text and (
                prepared.binding != held["after"]):
            return  # It was composed after this answer.
        interrupted = bool(self.model_timed_out or self.model_response_failed or self.reached_iteration_limit
                           or self.raw_tool_payload_blocked or self.state.get("terminal_recovery_code"))
        # The last text is Nullion's own: a notice, or single findings in place of the answer.
        stopped = self.composes_first or interrupted or bool(presentation.get("empty_answer") or self.research_fallback or (
            self.retain_verified_partial and not self.last_text_written))
        # The text after a finished action tells of the action.
        only_findings = all(row["kind"] in RESEARCH_ANSWER_OUTCOME_KINDS for row in workflow.outcomes.values() if row["required"])
        if not stopped and (self.state.get("research_answer_applied") or not only_findings):
            return
        proven = satisfied(workflow.outcomes)
        alert = job and (self.state.get("tool_flow_context") or {}).get("scheduled_alert_delivery_mode") == "verified_matches_only"
        actions = presentation.get("report_actions_beside_findings")
        if self.composes_first:
            if self.normal_finalization and actions is None:
                return  # A model wrote the report.
        elif job and not alert and not proven and (interrupted or self.research_fallback and account_reads):
            self.composes_first, self.normal_finalization = True, False
            return
        ending = held_answer.at_the_end(held, self.final_text, workflow.outcomes, stopped=stopped, alert=alert)
        if ending is None:
            return
        text, below = ending
        text = append_verified_source_links(text, workflow, results)
        if not proven and not alert:  # An alert names its open parts itself.
            text = self._with_open_goals(text, workflow, heading="Not confirmed")
        text = "\n\n".join([text, *(line for line in actions or () if line not in text)])
        if presentation.get("report_file_conflict") and _FILE_WITHHELD in (self.final_text or ""):
            below = "\n\n".join(filter(None, (below, _FILE_WITHHELD)))
        logger.warning("The answer that was handed in took the place of the last text conversation_id=%s stopped=%s",
                       self.state.get("conversation_id"), stopped)
        self.final_text, self.answer_brought_back = "\n\n".join(filter(None, (text, below))), True
        # Every goal is proven, but the usual checks still look for a step that never ran.
        self.response_fulfilled = False if not proven else None if stopped else self.response_fulfilled
        self.completion_failure_reply = self.final_text if self.response_fulfilled is False else None
        self.model_timed_out = self.model_response_failed = self.reached_iteration_limit = self.raw_tool_payload_blocked = False
        self.research_fallback, self.retain_verified_partial, self.normal_finalization = False, not proven, proven
        self.native_failure_reply, self.retained_terminal_output = None, False
        dropped = {"empty_answer", "report_actions_beside_findings", "report_recovered_source_findings"}
        self.state = {**self.state, "research_answer_applied": True, "research_evidence_incomplete": False,
                      "terminal_recovery_code": None,
                      "response_presentation": {key: value for key, value in presentation.items() if key not in dropped}}
        if self.composes_first:
            self.state["completion_interruption"] = dict.fromkeys(self.state["completion_interruption"], False)

    def _bring_back_unrepaired_draft(self):
        """The one call that should word an answer without its files failed. The answer from before, without them, stands."""
        if self.state.get("message_only_reply_repair") == "pending" and not self.suspended_for_approval and (
                self.model_timed_out or self.model_response_failed or self.reached_iteration_limit):
            self.final_text = self.completion_failure_reply = self.state["message_only_reply_draft"]
            self.native_failure_reply = None
            self.response_fulfilled = False

    def _hold_back_found_files(self):
        """A turn that ends early skips the normal finish. A file it only found still stays where it is."""
        from nullion.artifacts import hold_back_found_files

        self.final_text, artifacts, _ = hold_back_found_files(
            self.final_text,
            self.state.get("artifacts"),
            user_message=self.state.get("user_message") or "",
            tool_results=self.state.get("tool_results") or [],
            source_scope_decision=getattr(self.state.get("tool_registry"), "turn_tool_scope_decision", None),
            started_utc=self.state.get("request_started_utc"),
        )
        self.state = {**self.state, "artifacts": artifacts}

    def _prepare_content(self):
        if self.research_fallback and _state_is_scheduled_task_run(self.state):
            from nullion.read_delivery import has_current_account_reads

            if has_current_account_reads(self.state.get("tool_results") or (), self.state["tool_registry"]):
                # The generic research fallback renders workflow descriptions and
                # proof values. A private scheduled report owns its presentation.
                self.final_text = self.completion_failure_reply = "Some scheduled checks remain incomplete."
                self.state = {
                    **self.state,
                    "response_presentation": {
                        **(self.state.get("response_presentation") or {}),
                        "scheduled_account_research_fallback": True,
                    },
                }
        self.native_failure_reply = (
            self.completion_failure_reply
            if self.model_response_failed
            and not (self.state.get("response_presentation") or {}).get("retained_research_findings")
            else None
        )
        self.scheduled_verified = self.state.get("scheduled_verified_delivery") is True
        self.ready_paths = (
            _scheduled_verified_report_paths(self.state, self.state.get("workflow_checkpoint"))
            if self.scheduled_verified
            else ()
        )
        self.scheduled_file_changed = self.scheduled_verified and not self.ready_paths
        if self.scheduled_verified:
            self.preparation_applied = True
        if self.ready_paths:
            self.state = {
                **self.state,
                "artifacts": list(self.ready_paths),
                "response_presentation": {
                    **(self.state.get("response_presentation") or {}),
                    "scheduled_report_files_verified": True,
                },
            }
        elif self.scheduled_file_changed:
            self.final_text = self.completion_failure_reply = (
                "A scheduled report file changed after verification and was withheld."
            )
            self.response_fulfilled = False
            self.state = {
                **self.state,
                "artifacts": [],
                "response_presentation": {
                    "kind": "scheduled_failure",
                    "fulfillment_satisfied": False,
                    "report_file_conflict": True,
                },
            }
        from nullion.research_budget import BROWSER_MODEL, DOCUMENT_READING, current_budget

        self.budget = current_budget()
        if self.budget is not None:
            self.state.setdefault("work_usage", {}).update(self.budget.usage())
            store = self.state.get("runtime_store")
            stages = self.budget.stage_usage()
            # A task that only used the browser or read a file never starts research, but its model calls are recorded too.
            recorded = self.budget.active or any((stages.get(name) or {}).get("calls") for name in (BROWSER_MODEL, DOCUMENT_READING))
            stages = stages if recorded else {}
            if over := {name: row for name, row in stages.items() if row["over"]}:
                logger.warning("research stage over its limit conversation_id=%s stages=%s",
                               self.state.get("conversation_id"), over)
            if recorded and callable(getattr(store, "add_conversation_event", None)):
                try:
                    store.add_conversation_event(
                        {
                            "event_type": "conversation.research_budget",
                            "conversation_id": self.state.get("conversation_id"),
                            "turn_id": self.state.get("turn_id"),
                            "execution_id": self.state.get("cleanup_scope"),
                            "created_at": datetime.now(UTC).isoformat(),
                            "phase": "writing" if self.budget.writing() else "research",
                            "effort": self.budget.effort,
                            "reason": self.budget.reason,
                            "usage": self.budget.usage(),
                            "limits": self.budget.limits(),
                            "stages": stages,
                        }
                    )
                except Exception:
                    logger.debug("Research usage could not be recorded", exc_info=True)
        self.state = {
            **self.state,
            "completion_interruption": {
                "model_timed_out": self.model_timed_out,
                "model_response_failed": self.model_response_failed,
                "reached_iteration_limit": self.reached_iteration_limit,
                "raw_tool_payload_blocked": self.raw_tool_payload_blocked,
            },
        }
        from nullion.completion_pipeline import current_preparation_failure

        self.state, self.final_text = _render_scheduled_report_presentation(self.state, self.final_text)
        self.retained_terminal_output = False
        if (
            not self.preparation_applied
            and not self.suspended_for_approval
            and not _agent_turn_was_cancelled(self.state)
            and not self.awaiting_input
            and not pending_source_selection(self.state.get("tool_results"))
            and callable(self.state.get("completion_preparer"))
        ):
            from nullion.completion_pipeline import (
                CompletionFileConflictError,
                prepare_completion,
            )
            from nullion.execution_outcome import prepared_answer_matches

            try:
                prepared_state, prepared_text, changed = prepare_completion(self.state, self.final_text)
            except CompletionFileConflictError as exc:
                from nullion.artifact_lifecycle import record_delivery_manifest
                from nullion.workflow_reasoning import outcome_binding

                candidates = list(self.state.get("artifacts") or ())
                excluded = set(exc.paths) or {str(Path(path).resolve()) for path in candidates}
                kept = [path for path in candidates if str(Path(path).resolve()) not in excluded]
                notice = _FILE_WITHHELD
                record_delivery_manifest(
                    self.state.get("tool_results") or (),
                    kept,
                    candidate_paths=candidates,
                    review_status="completed",
                    failure_message=notice if not kept else None,
                )
                self.state = {
                    **self.state,
                    "artifacts": kept,
                    "response_presentation": {
                        **dict(self.state.get("response_presentation") or {}),
                        "report_file_conflict": True,
                    },
                    "completion_preparation_failure": {
                        "code": "native_file_changed",
                        "binding": outcome_binding("", {}, None, self.state.get("tool_results") or (), kept),
                    },
                }
                from nullion.chat_text import UserMessage, render_user_message

                self.final_text = render_user_message(
                    UserMessage(paragraphs=(self.final_text,) if self.final_text else (), footer=notice)
                )
                prepared_state, prepared_text, changed = self.state, self.final_text, False
            except Exception:
                logger.warning("Completion content preparation failed", exc_info=True)
                prepared_state, prepared_text, changed = self.state, self.final_text, False
            if changed:
                self.state, self.final_text = prepared_state, prepared_text
                composed = self.state.get("completion_prepared_answer")
                if not current_preparation_failure(self.state) and prepared_answer_matches(
                    composed,
                    _completion_review_original_request(self.state),
                    self.state.get("tool_results") or (),
                    self.state.get("artifacts") or (),
                ):
                    # A recovered composer supersedes its own timeout/dump; it does
                    # not certify any source/action or selected file requirement.
                    self.response_fulfilled = (
                        False if self.state.get("completion_preparation_claim") is False else None
                    )
                    self.completion_failure_reply = None
                    self.model_timed_out = self.model_response_failed = self.reached_iteration_limit = (
                        self.raw_tool_payload_blocked
                    ) = False
                    self.normal_finalization = True
                    self.retained_terminal_output = bool(
                        self.state.get("artifacts")
                        or (self.state.get("response_presentation") or {}).get("report_recovered_source_findings")
                    )
        if (
            not self.suspended_for_approval
            and not _agent_turn_was_cancelled(self.state)
            and not self.model_timed_out
            and not self.model_response_failed
            and not current_preparation_failure(self.state)
        ):
            # A production deadline does not invalidate a replacement already
            # executed and verified through native receipts and current bytes.
            from nullion.producer_completion import reconcile_artifact_method

            self.state, method_changed = reconcile_artifact_method(
                self.state,
                _scope_required_tool_names(self.state.get("tool_registry"), self.state.get("tool_results")),
            )
            if method_changed:
                _refresh_scoped_delivery_context(self.state, self.state["tool_registry"])
                self.response_fulfilled = None  # Recheck every native output/action obligation below.
        preparation_failed = bool(current_preparation_failure(self.state))
        if preparation_failed:
            # An editorial verdict cannot certify a report the producer failed to
            # compose. Valid selected files and retained partial findings still
            # follow their independent delivery contracts.
            self.response_fulfilled = False

    def _apply_producer_status(self):
        terminal_recovery_code = self.state.get("terminal_recovery_code")
        if terminal_recovery_code not in {"preflight_revision_stalled", "scope_selection_stalled"}:
            terminal_recovery_code = None
        if terminal_recovery_code:
            self.state = {
                **self.state,
                "response_presentation": {
                    **dict(self.state.get("response_presentation") or {}),
                    "terminal_recovery_code": terminal_recovery_code,
                    "recovery_exhausted": True,
                },
            }
        pending_scheduler_action = (
            _scheduler_action_contract_missing(
                tool_registry=self.state.get("tool_registry"),
                tool_results=list(self.state.get("tool_results") or ()),
            )
            if self.state.get("runtime_store") is not None
            else None
        )
        # This is the common terminal boundary, including shortcuts that never
        # pass through the ordinary finalize node. A successful tool receipt is
        # execution evidence, not proof that the user's goal was met.
        from nullion.report_completion import partial_report_receipt

        content_receipt = self.state.get("completion_content_receipt")
        if (
            isinstance(content_receipt, Mapping)
            and content_receipt.get("status") == "partial"
            and partial_report_receipt(
                _completion_review_original_request(self.state), content_receipt, self.state.get("artifacts") or []
            )
        ):
            # File existence and an optional editorial grade cannot discharge a
            # producer's explicit, current-byte-bound unfinished research receipt.
            self.response_fulfilled = False
            self.completion_failure_reply = self.final_text
        if (
            self.response_fulfilled is True
            and (self.state.get("response_presentation") or {}).get("report_caption_only") is True
        ):
            # An unknown content verdict may become verified from current source
            # and file evidence. Refresh only a producer-declared generic caption,
            # preserving authored report summaries and explicit partial receipts.
            self.final_text = _completed_required_artifact_reply(self.state.get("artifacts") or [])
        if (
            self.review_at_limit
            and self.response_fulfilled is None
            and self.state.get("artifacts")
            and _turn_has_artifact_delivery_contract(self.state)
            and self.state.get("completion_preparation_claim") is not False
            and not self.suspended_for_approval
            and not _agent_turn_was_cancelled(self.state)
            and not pending_scheduler_action
            and pending_source_selection(self.state.get("tool_results")) is None
        ):
            # An exhausted execution allowance does not require an AI grade to
            # deliver a finished native file contract. Reuse the ordinary runtime
            # checks: missing actions, media, versions or explicit partial content
            # still prevent this completion. Never grant additional execution.
            completed_paths = _completed_required_artifact_paths_for_turn(
                self.state, list(self.state["artifacts"])
            )
            if completed_paths and set(completed_paths) == set(self.state["artifacts"]):
                caption = _completed_required_artifact_reply(completed_paths)
                native = evaluate_response_fulfillment(
                    store=self.state.get("runtime_store"),
                    conversation_id=self.state.get("conversation_id", ""),
                    user_message=_completion_review_original_request(self.state),
                    reply=caption,
                    tool_results=self.state.get("tool_results") or (),
                    artifact_paths=completed_paths,
                    artifact_roots=_artifact_verification_roots(self.state, self.state.get("tool_results") or ()),
                    required_attachment_extensions=_required_attachment_extensions_from_turn_state(self.state),
                    required_embedded_media_extensions=_required_embedded_media_extensions_from_turn_state(
                        self.state
                    ),
                    required_tool_names=tuple(
                        _scope_required_tool_names(
                            self.state.get("tool_registry"), self.state.get("tool_results") or ()
                        )
                    ),
                )
                if native.satisfied:
                    self.final_text, self.response_fulfilled, self.reached_iteration_limit = caption, True, False
        if self.review_at_limit and self.response_fulfilled is True and self.state.get("artifacts"):
            from nullion.artifact_lifecycle import record_delivery_manifest

            self.final_text = _completed_required_artifact_reply(self.state["artifacts"])
            record_delivery_manifest(
                self.state.get("tool_results") or (),
                self.state["artifacts"],
                review_status="completed",
                required_extensions=_required_attachment_extensions_from_turn_state(self.state),
            )
        if terminal_recovery_code and not self.retained_terminal_output:
            from nullion.review_publication import render_incomplete_review

            self.final_text = self.completion_failure_reply = render_incomplete_review(
                _CompletionReviewDecision("blocked", runtime_failure_code=terminal_recovery_code)
            )
            self.response_fulfilled = False
            if _state_is_scheduled_task_run(self.state) and not self.state.get("artifacts"):
                self.state["response_presentation"] = {
                    **self.state["response_presentation"],
                    "kind": "scheduled_failure",
                }
        if self.raw_tool_payload_blocked or (
            self.response_fulfilled is None
            and (self.reached_iteration_limit or _agent_turn_was_cancelled(self.state))
        ):
            self.response_fulfilled = False
        if self.response_fulfilled is False and not self.completion_failure_reply:
            self.completion_failure_reply = self.final_text

    def _apply_action_receipts(self):
        from nullion.workflow_recovery import observe_state

        self.workflow = observe_state(self.state)
        self.source_selection = pending_source_selection(self.state.get("tool_results"))
        if (
            self.source_selection is not None
            and not self.suspended_for_approval
            and not self.reached_iteration_limit
            and not self.model_timed_out
        ):
            self.final_text = self.source_selection.reply
            self.response_fulfilled = None
            self.completion_failure_reply = None
            self.state = {**self.state, "response_presentation": self.source_selection.presentation}
        elif (
            only_failed_source_check(self.state.get("tool_results"))
            and not self.suspended_for_approval
            and not self.awaiting_input
            and not self.reached_iteration_limit
            and not self.model_timed_out
            and not self.state.get("artifacts")
            and not _agent_turn_was_cancelled(self.state)
            and self.response_fulfilled is not False
        ):
            mixed = self.workflow is not None and len(self.workflow.outcomes) > 1
            self.final_text = self.completion_failure_reply = (
                f"{self.final_text}\n\n{SOURCE_CHECK_FAILURE}" if mixed and self.final_text else SOURCE_CHECK_FAILURE
            )
            self.response_fulfilled = False
        # Direct terminal shortcuts must not promote an email preview to proof.
        # Normal finalization recovers this presentation through the model first.
        from nullion.source_context_projection import usable_mail_read
        if not self.suspended_for_approval and any(map(usable_mail_read, self.state.get("tool_results") or ())):
            presentation = dict(self.state.get("response_presentation") or {})
            if not presentation:
                sanitize_user_visible_reply(
                    user_message=self.state.get("user_message"),
                    reply=self.final_text,
                    tool_results=self.state.get("tool_results"),
                    presentation_metadata=presentation,
                )
            if (
                presentation.get("kind") in {"source_preview", "source_summary"}
                and presentation.get("fulfillment_satisfied") is False
            ):
                self.final_text = self.completion_failure_reply = (
                    "I read the email, but couldn't verify the answer to your question. "
                    "The available source records were not turned into a verified answer."
                )
                self.response_fulfilled = False
                self.state = {
                    **self.state,
                    "response_presentation": {"kind": "unverified_email_answer", "fulfillment_satisfied": False},
                }
            elif (self.response_fulfilled is True and self.final_text and not self.awaiting_input
                  and not self.native_confirmation_only and not self.state.get("artifacts")
                  and not _agent_turn_was_cancelled(self.state) and not _state_is_scheduled_task_run(self.state)
                  and not _turn_has_artifact_delivery_contract(self.state)):
                from nullion.source_context_projection import unresolved_mail_batch
                from nullion.request_delivery_requirements import required_action_receipt_delivery

                results = self.state.get("tool_results") or ()
                if not required_action_receipt_delivery(results) and unresolved_mail_batch(results):
                    self.final_text += "\n\nI couldn’t read every selected message. The summary may be incomplete."
                    self.completion_failure_reply = self.final_text
                    self.response_fulfilled = False
        self.tool_registry = self.state.get("tool_registry")
        required_tools = _required_delivery_tools(
            self.state, self.state.get("tool_results") or [], self.state.get("artifacts") or []
        )
        completed_tools = _completed_tool_names(self.state.get("tool_results"))
        from nullion.intent_router import has_unambiguous_numbered_selection

        # Options that the model wrote as text are its question too.
        own_menu = self.final_text if has_unambiguous_numbered_selection("1", self.final_text) else None
        if (
            required_tools - completed_tools
            and self.state.get("runtime_store") is not None
            and self.source_selection is None
            and self.response_fulfilled is None
            and not self.suspended_for_approval
            and not self.awaiting_input
        ):
            # Direct terminal paths must retain the same typed failure contract as
            # model finalization, rather than recording a failed action as success.
            decision = evaluate_response_fulfillment(
                store=self.state["runtime_store"],
                conversation_id=self.state["conversation_id"],
                user_message=self.state["user_message"],
                reply=self.final_text or "",
                preserve_authored_reply=self.normal_finalization,
                tool_results=self.state.get("tool_results") or [],
                required_tool_names=required_tools,
                artifact_paths=self.state.get("artifacts") or [],
                artifact_roots=_artifact_roots_for_agent_turn(
                    self.state["runtime_store"], self.state["principal_id"]
                ),
            )
            if not decision.satisfied:
                self.final_text = self.completion_failure_reply = decision.reply
                self.response_fulfilled = False
        missing_scope_action = _scheduler_action_contract_missing(
            tool_registry=self.tool_registry,
            tool_results=list(self.state.get("tool_results") or []),
        )
        if missing_scope_action and not self.suspended_for_approval:
            self.final_text = _missing_scope_action_final_reply(
                missing_scope_action, tool_results=self.state.get("tool_results"),
                tool_registry=self.tool_registry, answer=own_menu or self.final_text, asked=self.awaiting_input,
            )
            self.completion_failure_reply = self.final_text
            self.response_fulfilled = False
        if (
            self.source_selection is None
            and not self.suspended_for_approval
            and not _agent_turn_was_cancelled(self.state)
            and not self.awaiting_input
            and not self.answer_brought_back
            and self.response_fulfilled is not True
            and (
                self.response_fulfilled is False
                or self.model_timed_out
                or self.reached_iteration_limit
                or any(
                    normalize_tool_status(result.status) in {"failed", "denied"}
                    for result in self.state.get("tool_results") or []
                )
            )
        ):
            preserved = _preserved_source_answer_on_failure(self.state, self.completion_failure_reply)
            if preserved is not None:
                self.final_text, presentation = preserved
                self.completion_failure_reply = self.final_text
                self.response_fulfilled = False
                self.state = {**self.state, "response_presentation": presentation}
        capture_fulfilled = bool(
            completed_capture_paths(
                getattr(self.tool_registry, "turn_tool_scope_decision", None), self.state.get("tool_results")
            )
            or delivered_capture_paths(
                getattr(self.tool_registry, "turn_tool_scope_decision", None),
                self.state.get("tool_results"),
                str(self.final_text or ""),
            )
        )
        if (
            capture_fulfilled
            and self.response_fulfilled is not False
            and not self.suspended_for_approval
            and not missing_scope_action
        ):
            self.response_fulfilled = True

    def _name_what_was_not_created(self):
        """The refused part is said by Nullion itself, because the model's answer may leave it out."""
        from nullion.execution_outcome import missing_scheduler_creations, uncreated_scheduler_names
        from nullion.response_sanitizer import _action_receipt_reply_over_drift

        if _agent_turn_was_cancelled(self.state) or self.suspended_for_approval:
            return
        if names := uncreated_scheduler_names(self.state.get("tool_results")):
            line = "Not created: " + ", ".join(names) + ". Ask for it again in its own message."
            for field_name in ("final_text", "completion_failure_reply"):
                if (text := getattr(self, field_name)) and line not in text:
                    setattr(self, field_name, f"{text}\n\n{line}")
            self.response_fulfilled = False
        elif not self.awaiting_input and self.workflow is not None and (
                counts := missing_scheduler_creations(self.workflow.outcomes, self.state.get("tool_results"))):
            line = "Created {} of the {} requested jobs or reminders. Ask for the missing ones again.".format(*counts)
            for field_name in ("final_text", "completion_failure_reply"):
                if (text := getattr(self, field_name)) and line not in text:
                    # With the receipts in it, no later step replaces this text by the receipts alone.
                    receipts = _action_receipt_reply_over_drift(text, list(self.state.get("tool_results")))
                    kept = None if receipts and receipts.startswith(text.strip()) else text
                    setattr(self, field_name, "\n\n".join(filter(None, (kept, receipts, line))))
            self.response_fulfilled = False

    def _name_the_started_job(self, started):
        """The answer to the other part of the message may leave out that the job was started."""
        name, line = str(started.output.get("name") or ""), str(started.output.get("message") or "").strip()
        for field_name in ("final_text", "completion_failure_reply"):
            if line and (text := getattr(self, field_name)) and line not in text and (
                    not name or name.casefold() not in text.casefold()):
                setattr(self, field_name, f"{text}\n\n{line}")

    def _possible_submission_warnings(self):
        from nullion.source_observation_contract import POSSIBLY_SUBMITTED, failed_sites, failed_sites_text

        if _agent_turn_was_cancelled(self.state):
            return []
        return [failed_sites_text([site]) for site in dict.fromkeys(failed_sites(self.state.get("tool_results") or ()))
                if site[1] == POSSIBLY_SUBMITTED]

    def _warn_about_a_possible_submission(self):
        """Every reply says it, so nobody books twice. It does not depend on what the model wrote."""
        self._add_lines(self._possible_submission_warnings())

    def _name_failed_sites(self):
        """An answer that stays incomplete names each site that failed, unless it already does."""
        from nullion.source_observation_contract import failed_sites, failed_sites_text

        if not self.response_fulfilled and self.final_text and not (self.suspended_for_approval or self.awaiting_input or _agent_turn_was_cancelled(self.state)):
            self._add_lines(failed_sites_text([site]) for site in dict.fromkeys(failed_sites(self.state.get("tool_results") or ()))
                            if site[0] not in self.final_text)

    def _add_lines(self, lines):
        for line in list(lines):
            for name in ("final_text", "completion_failure_reply"):
                text = getattr(self, name)
                if text and line not in text:
                    setattr(self, name, f"{text}\n\n{line}")

    def _select_deliverables(self):
        artifact_candidates = artifact_paths_from_tool_results(self.state.get("tool_results") or [])
        delivery_interrupted = (
            self.model_timed_out or self.model_response_failed or self.state.get("research_evidence_incomplete")
        )
        partial_digests = {}
        if self.state.get("artifacts"):
            from nullion.artifact_lifecycle import record_delivery_manifest

            selected, ambiguous, equivalent_reply = (
                (list(self.ready_paths), False, None)
                if self.ready_paths
                else _select_turn_delivery_paths(
                    self.state, self.state["artifacts"], self.state.get("tool_results") or (), self.final_text
                )
            )
            self.final_text = equivalent_reply or self.final_text
            if (
                delivery_interrupted
                and self.source_selection is None
                and not self.suspended_for_approval
                and not _agent_turn_was_cancelled(self.state)
                and not self.awaiting_input
            ):
                partial_only = ambiguous
                if partial_only:
                    selected, ambiguous, _ = _select_turn_delivery_paths(
                        self.state,
                        self.state["artifacts"],
                        self.state.get("tool_results") or (),
                        None,
                        allow_partial=True,
                    )
                if selected:
                    candidates = selected
                    selected, partial_digests = _verify_interrupted_delivery_paths(
                        self.state, candidates, require_seal=partial_only
                    )
                    ambiguous = partial_only and not selected
                    if len(selected) < len(candidates):
                        self.response_fulfilled = False
            if (
                ambiguous
                and not self.state.get("artifact_selection_nudged")
                and not self.suspended_for_approval
                and not self.model_timed_out
                and not self.model_response_failed
                and not _agent_turn_was_cancelled(self.state)
            ):
                # Stopping production does not discard completed files. One final
                # read-only choice may select them; it cannot reopen production.
                selection = _artifact_selection_update(
                    self.state, self.state["artifacts"], "The prepared files are ready for delivery.",
                    answer=self.final_text,
                )
                return {
                    **self.state,
                    **selection,
                    "artifact_terminal_selection_only": True,
                    "completion_recovery_pending": True,
                }
            # A pending action does not revoke already-created deliverables. They
            # must remain available for its preview while execution stays paused.
            if ambiguous or _agent_turn_was_cancelled(self.state):
                selected = []
                if ambiguous and not self.suspended_for_approval:
                    # After a failed model call the text is about that failure. An answer from before it comes first.
                    failed = self.model_timed_out or self.model_response_failed
                    answer = failed and self.state.get("artifact_selection_answer") or self.final_text
                    self.final_text = self.completion_failure_reply = _answer_above_file_note(
                        self.state, answer, VERSIONS_UNCLEAR)
                    self.response_fulfilled = False
            self.state = {**self.state, "artifacts": selected}
            record_delivery_manifest(
                self.state.get("tool_results"),
                selected,
                candidate_paths=self.state.get("artifacts"),
                verified_digests=partial_digests or None,
                reply_presents_files=len(selected) > 1 and len(_introduced_files(
                    selected, self.final_text, self.state.get("tool_results") or ())) == len(selected),
            )
        self.cleanup_scope = self.state.get("cleanup_scope") or f"turn-{uuid4().hex}"
        self.required_artifact_extensions = list(_required_attachment_extensions_from_turn_state(self.state))
        missing_html_variants = bool(self.state.get("artifact_missing_html_variants"))
        from nullion.scheduled_artifact_contract import (
            missing_deliverables,
            scoped_deliverables,
        )

        scheduled_slots = scoped_deliverables(self.state)
        scheduled_missing = missing_deliverables(
            scheduled_slots,
            self.state.get("artifacts") or (),
            self.state.get("tool_results") or (),
            self.tool_registry,
        )
        self.artifact_delivery_required = (
            _turn_has_artifact_delivery_contract(self.state)
            or missing_html_variants
            or any(row["required"] for row in scheduled_slots)
        )
        if scheduled_missing and not self.suspended_for_approval:
            self.response_fulfilled = False
            self.state = {
                **self.state,
                "response_presentation": {
                    **(self.state.get("response_presentation") or {}),
                    "missing_scheduled_deliverables": list(scheduled_missing),
                },
            }
        if missing_html_variants and not self.suspended_for_approval:
            self.response_fulfilled = False
            self.state = {
                **self.state,
                "response_presentation": {
                    **(self.state.get("response_presentation") or {}),
                    "missing_html_variants": list(self.state["artifact_missing_html_variants"]),
                },
            }
        if (
            self.artifact_delivery_required
            and self.response_fulfilled is False
            and not self.suspended_for_approval
            and not self.awaiting_input
        ):
            # Direct terminal paths (including repair exhaustion) must carry the
            # same final artifact decision as normal finalization. Outer recovery
            # must not restart generation after this turn already reviewed files.
            presentation = dict(self.state.get("response_presentation") or {})
            presentation.update(artifact_terminal=True, fulfillment_satisfied=False)
            self.state = {**self.state, "response_presentation": presentation}
            from nullion.artifact_lifecycle import record_delivery_manifest

            record_delivery_manifest(
                self.state.get("tool_results"),
                self.state.get("artifacts") or [],
                candidate_paths=artifact_candidates,
                review_status="partial" if delivery_interrupted and self.state.get("artifacts") else None,
                verified_digests=partial_digests or None,
                failure_message=self.completion_failure_reply or self.final_text
                if not self.state.get("artifacts")
                else None,
                failure_is_reply=True,
            )
        self.artifact_delivery_satisfied = not self.artifact_delivery_required or bool(
            self.state.get("artifacts")
            and (
                completed_delivery_paths := _completed_required_artifact_paths_for_turn(
                    self.state,
                    list(self.state.get("artifacts") or []),
                    allow_partial_report=True,
                )
            )
            and {str(Path(path).resolve()) for path in completed_delivery_paths}.issubset(
                {str(Path(path).resolve()) for path in self.state["artifacts"]}
            )
        )
        if missing_html_variants or scheduled_missing:
            self.artifact_delivery_satisfied = False
        if (
            self.response_fulfilled is True
            and not self.artifact_delivery_satisfied
            and not self.suspended_for_approval
        ):
            # Semantic source evidence cannot certify an attachment that final
            # selection did not retain. Keep any useful answer, but never persist a
            # successful execution receipt for an undeliverable requested file.
            self.response_fulfilled = False
        if (
            self.response_fulfilled is None
            and self.source_selection is None
            and not self.awaiting_input
            and not self.suspended_for_approval
            and not self.model_timed_out
            and not self.model_response_failed
            and not self.reached_iteration_limit
            and not _agent_turn_was_cancelled(self.state)
        ):
            # The primary producer has finished. Native receipts and output
            # contracts still enforce actions, selected files and actual delivery;
            # there is no secondary model grade to wait for or imitate.
            native = evaluate_response_fulfillment(
                store=self.state.get("runtime_store"),
                conversation_id=self.state.get("conversation_id", ""),
                user_message=_completion_review_original_request(self.state),
                reply=self.final_text or "",
                tool_results=self.state.get("tool_results") or (),
                artifact_paths=self.state.get("artifacts") or (),
                artifact_roots=_artifact_verification_roots(self.state, self.state.get("tool_results") or ()),
                required_attachment_extensions=self.required_artifact_extensions,
                required_embedded_media_extensions=_required_embedded_media_extensions_from_turn_state(self.state),
                required_tool_names=tuple(
                    _scope_required_tool_names(
                        self.state.get("tool_registry"), self.state.get("tool_results") or ()
                    )
                ),
            )
            self.response_fulfilled = native.satisfied

    def _record_outcomes(self):
        if self.workflow is not None and self.workflow.outcomes:
            from nullion.agent_turn.document_portions import coverage_line
            from nullion.request_outcomes import (
                pending,
                read_coverage_footer,
                satisfied,
                snapshot,
            )

            if (
                self.response_fulfilled is True
                and self.artifact_delivery_required
                and self.artifact_delivery_satisfied
                and self.state.get("verified_package_selection")
                and not self.suspended_for_approval
            ):
                _bind_selected_package_artifacts(self.state, self.workflow)

            if (
                not self.suspended_for_approval
                and self.source_selection is None
                and not _agent_turn_was_cancelled(self.state)
                and not self.awaiting_input
            ):
                drafts = self.state.get("inline_draft_submission") or {}
                draft_ids = [
                    key for key, row in pending(self.workflow.outcomes).items() if row["kind"] == "inline_draft"
                ]
                if draft_ids:
                    if all(key in drafts for key in draft_ids):
                        self.final_text = "\n\n".join(f"**Draft**\n\n{drafts[key]}" for key in draft_ids)
                        for key in draft_ids:
                            self.workflow.outcomes[key]["status"] = "verified"
                    else:
                        self.final_text = "I haven’t prepared the requested draft for review yet."
                        self.response_fulfilled = False
                    if self.response_fulfilled is False:
                        self.completion_failure_reply = self.final_text
                if self.final_text and (
                    footer := read_coverage_footer(self.workflow.outcomes, self.state.get("tool_results") or ())
                ):
                    self.final_text = f"{self.final_text.rstrip()}\n\n{footer}"
                    if self.response_fulfilled is False:
                        self.completion_failure_reply = self.final_text
                if self.final_text and not _state_is_scheduled_task_run(self.state) and (
                    read := coverage_line(self.workflow, self.state.get("tool_results") or (), self.state.get("tool_registry"))
                ):
                    self.final_text = f"{read}\n\n{self.final_text}"
                    if self.response_fulfilled is False:
                        self.completion_failure_reply = self.final_text
            outcomes_satisfied = satisfied(self.workflow.outcomes)
            if (
                outcomes_satisfied
                and self.state.get("research_answer_applied")
                and self.budget is not None
                and any(
                    row["required"] and row["kind"] in {"action", "artifact"}
                    for row in self.workflow.outcomes.values()
                )
            ):
                from nullion.request_outcomes import research_outcomes_supported

                outcomes_satisfied = research_outcomes_supported(
                    self.workflow,
                    self.state.get("tool_results") or (),
                    self.budget.source_completed,
                    registry=self.state["tool_registry"],
                    mixed_delivery=True,
                )
            if not outcomes_satisfied:
                self.response_fulfilled = False
                self.completion_failure_reply = self.final_text
            self.state = {
                **self.state,
                "response_presentation": {
                    **dict(self.state.get("response_presentation") or {}),
                    "request_outcomes": snapshot(self.workflow.outcomes),
                },
            }

    def _preserve_research(self):
        self.budget_continuation_scope = {}
        if (
            self.reached_iteration_limit
            and self.response_fulfilled is not True
            and not self.suspended_for_approval
            and not _state_is_scheduled_task_run(self.state)
        ):
            from nullion.research_budget import capture_research_scope

            self.budget_continuation_scope = capture_research_scope(self.tool_registry)
        if (
            self.reached_iteration_limit
            and self.response_fulfilled is False
            and self.workflow is not None
            and self.budget is not None
            and not self.suspended_for_approval
            and not _state_is_scheduled_task_run(self.state)
        ):
            from nullion.request_outcomes import (
                incomplete_research_reply,
                research_findings,
                retained_research_source_links,
            )

            self.results = self.state.get("tool_results") or ()
            findings = research_findings(
                self.workflow,
                self.results,
                self.budget.source_completed,
                noted=True,
                registry=self.tool_registry,
            )
            parts = []
            if findings:
                parts.append(incomplete_research_reply(None, findings[:3]))
            links = retained_research_source_links(
                self.workflow, self.results, self.budget.source_completed, existing_reply="\n".join(parts)
            )
            if links:
                parts.append(links)
            if parts:
                self.state = {
                    **self.state,
                    "response_presentation": {
                        **(self.state.get("response_presentation") or {}),
                        "tool_limit_evidence": "\n\n".join(parts),
                    },
                }
        if (
            self.model_timed_out
            and self.artifact_delivery_required
            and not self.artifact_delivery_satisfied
            and not self.suspended_for_approval
            and not self.scheduled_file_changed
            and not (self.state.get("response_presentation") or {}).get("source_answer_preserved")
        ):
            from nullion.chat_text import UserMessage, render_user_message

            notice = (
                "The response timed out before I could finish the remaining files."
                if self.state.get("artifacts")
                else "This request could not create the required report file. The model timed out while preparing it."
            )
            presentation = self.state.get("response_presentation") or {}
            retained = any(
                presentation.get(key)
                for key in (
                    "retained_research_findings",
                    "verified_browser_results",
                    "reviewed_source_recovery",
                )
            )
            self.final_text = self.completion_failure_reply = render_user_message(
                UserMessage(
                    paragraphs=(self.final_text,)
                    if retained and self.final_text and not self.raw_tool_payload_blocked
                    else (),
                    footer=notice,
                )
            )

    def _prepare_continuation(self):
        self.research_submission = None
        if self.budget is not None and (portion := self.budget.job_portion()):
            self.state = {**self.state, "response_presentation": {
                **(self.state.get("response_presentation") or {}), "job_portion": portion}}
        public_writer_timed_out = (
            self.model_timed_out
            and self.workflow is not None
            and not self.workflow.findings
            and not _state_is_scheduled_task_run(self.state)
            and not self.artifact_delivery_required
            and _fresh_public_link_research(
                self.state.get("tool_results") or (),
                self.workflow.outcomes,
                include_listed_links=True,
                allow_fact_only=True,
            )
        )
        if (
            self.workflow is not None
            and self.budget is not None
            and self.budget.reason
            and (self.state.get("tool_flow_context") or {}).get("allow_research_budget_pause") is True
            and self.response_fulfilled is False
            and not self.suspended_for_approval
            and not public_writer_timed_out
            and not _agent_turn_was_cancelled(self.state)
            and self.source_selection is None
            and not self.awaiting_input
        ):
            from nullion.research_budget import research_pause

            self.research_submission = research_pause(
                self.budget,
                outcomes=self.workflow.outcomes,
                results=self.state.get("tool_results") or (),
                registry=self.tool_registry,
                unavailable=_terminally_unavailable_tool_names(self.state.get("tool_results") or ()),
            )
        whole_request = (self.research_submission or {}).get("reason") == QUESTION_LIMIT
        if self.research_submission is not None:
            from nullion.request_outcomes import research_findings

            self.results = self.state.get("tool_results") or ()
            findings = research_findings(
                self.workflow,
                self.results,
                self.budget.source_completed,
                noted=True,
                registry=self.tool_registry,
            )
            accepted = {row["invocation_id"] for row in deferred_execution_receipts(self.results)}
            setup_messages = [
                row.output["action_receipt"].get("summary")
                for row in self.results
                if row.invocation_id in accepted
            ]
            self.research_submission["findings"] = list(
                dict.fromkeys(
                    [
                        *(line for line in setup_messages if isinstance(line, str) and line.strip()),
                        *findings,
                    ]
                )
            )
            if (
                not whole_request
                and not self.research_submission["findings"]
                and self.normal_finalization
                and self.state.get("research_answer_applied")
                and self.final_text
                and not self.raw_tool_payload_blocked
                and not _state_is_scheduled_task_run(self.state)
                and not _turn_has_artifact_delivery_contract(self.state)
            ):
                from nullion.request_outcomes import (
                    RESEARCH_ANSWER_OUTCOME_KINDS,
                    current_run_verified_evidence,
                    incomplete_research_reply,
                )

                required = {key: row for key, row in self.workflow.outcomes.items() if row["required"]}
                facts = {key: row for key, row in required.items() if row["kind"] == "fact"}
                if all(
                    row["kind"] in RESEARCH_ANSWER_OUTCOME_KINDS
                    or (row["kind"] == "read_coverage" and row["status"] == "verified")
                    for row in required.values()
                ) and any(
                    self.budget.source_completed(result)
                    for _, result, _, _ in current_run_verified_evidence(facts, self.results)
                ):
                    # The validated draft contains findings in its prose alone.
                    # Deliver it normally so the user's answer is already visible.
                    if limits := incomplete_research_reply(self.workflow, ()):
                        self.final_text = self.completion_failure_reply = f"{self.final_text.rstrip()}\n\n{limits}"
                    self.research_submission = None
        self.results = self.state.get("tool_results") or ()
        if (
            not whole_request
            and (self.research_submission is not None or self.reached_iteration_limit or (
                self.budget is not None and self.budget.reason == "planned_reads_complete"
                and self.workflow is not None and self.normal_finalization
                and all(row["status"] == "pending" for row in self.workflow.outcomes.values() if row["required"])
            ))
            and self.response_fulfilled is False
            and self.workflow is not None
            and self.budget is not None
            and not self.suspended_for_approval
            and not _agent_turn_was_cancelled(self.state)
            and self.source_selection is None
            and not self.awaiting_input
            and not deferred_execution_receipts(self.results)
            and not _state_is_scheduled_task_run(self.state)
            and not _turn_has_artifact_delivery_contract(self.state)
            and _fresh_public_link_research(
                self.results,
                self.workflow.outcomes,
                include_listed_links=self.retain_verified_partial,
                allow_fact_only=self.retain_verified_partial,
            )
        ):
            from nullion.chat_text import ReplySection, UserMessage, render_user_message
            from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
            from nullion.request_outcomes import (
                ground_research_links,
                incomplete_research_reply,
                retained_research_source_links,
                verified_research_page_findings,
            )

            policy = BrowserPolicy()
            partial = self.final_text if self.retain_verified_partial else None
            if not partial:
                passages = self._public_excerpts()
                if not passages:
                    passages = verified_research_page_findings(
                        self.workflow, self.results, self.budget.source_completed
                    )
                partial_reply = incomplete_research_reply(self.workflow, passages)
                verified_sources = retained_research_source_links(
                    self.workflow,
                    self.results,
                    self.budget.source_completed,
                    include_fact_sources=True,
                    include_opened_pages=False,
                    existing_reply=partial_reply if passages else "",
                    url_allowed=policy.is_allowed,
                )
                if passages or verified_sources:
                    partial = partial_reply
                    if verified_sources:
                        partial += "\n\n" + verified_sources
                elif checked_sources := _checked_public_research_sources(
                    self.results, self.budget.source_completed
                ):
                    checked_reply = render_user_message(
                        UserMessage(
                            sections=(ReplySection(heading="Sources checked", items=tuple(checked_sources)),),
                        )
                    )
                    partial = checked_reply + "\n\n" + incomplete_research_reply(self.workflow, ())
            if partial:
                self.final_text = self.completion_failure_reply = ground_research_links(
                    partial,
                    self.results,
                    self.budget.source_completed,
                    self.workflow.discovered_sources,
                    url_allowed=policy.is_allowed,
                )
                # A delivered partial is terminal for this turn. Keep the limit in
                # telemetry without asking a platform to replace the answer with a card.
                self.state = {
                    **self.state,
                    "response_presentation": {
                        **(self.state.get("response_presentation") or {}),
                        "partial_research_limit": "iteration_limit"
                        if self.reached_iteration_limit
                        else self.budget.reason,
                    },
                }
                self.reached_iteration_limit = False
                self.budget_continuation_scope = {}
                self.research_submission = None
        if self.research_submission is not None and (reply := self._reply_at_a_limit()):
            # What is there is delivered. Doctor's card only comes if nothing usable came out.
            self.final_text = self.completion_failure_reply = reply
            self.stopped_with_open_work = self.research_submission["reason"] == QUESTION_LIMIT
            self.state = {**self.state, "response_presentation": {
                **(self.state.get("response_presentation") or {}), "partial_research_limit": self.budget.reason}}
            self.research_submission = None
        if self.research_submission is not None:
            if expired := self.state.get("expired_browser_receipts"):
                self.research_submission["expired_browser_receipts"] = sorted(expired)
            flow = self.state.get("tool_flow_context") or {}
            browser_scope = flow.get("browser_session_scope")
            if browser_scope and (browser := _browser_resource(self.tool_registry)) is not None:
                lease_id = browser.retain_paused_sessions(
                    source_scope=self.cleanup_scope,
                    browser_scope=browser_scope,
                    request_owner=flow.get("browser_session_owner"),
                )
                if lease_id:
                    self.research_submission["browser_session"] = {"lease_id": lease_id, "scope": browser_scope}

    def _reply_at_a_limit(self):
        """The answer in hand, or the proven findings, with what is missing. An action that was not done comes first."""
        from nullion.request_outcomes import RESEARCH_ANSWER_OUTCOME_KINDS, _observed_browser_blocker_findings, pending

        if self.answer_brought_back:
            return self.final_text  # It names what is open.

        answer = self.final_text.strip() if isinstance(self.final_text, str) else ""
        # The answer is what the writer handed in, or the text that ended the request. A text beside another step is
        # not, nor broken form data, a written-out tool request, or Nullion's own words in place of an answer.
        written = (self.state.get("research_final_text") and is_written_answer(answer)
                   and not (self.state.get("response_presentation") or {}).get("empty_answer"))
        if (self.raw_tool_payload_blocked or self.model_timed_out or self.model_response_failed
                or not (written or self.state.get("research_answer_applied"))):
            answer = ""
        elif answer and not self.state.get("research_answer_applied") and (
                self.research_submission["reason"] != QUESTION_LIMIT
                # The total limit came later. What was read before it still left a question open.
                or self.budget.left_unfinished and any(row["kind"] in RESEARCH_ANSWER_OUTCOME_KINDS
                                                      for row in pending(self.workflow.outcomes).values())):
            answer = unconfirmed_answer(answer)
        findings = () if answer else self.research_submission.get("findings") or ()
        # What stopped a site is worth telling, but it is no result.
        if not (answer or set(findings) - set(_observed_browser_blocker_findings(self.state.get("tool_results") or ()))):
            return None
        return self._with_open_goals(answer, self.workflow, heading="Still missing", findings=findings)

    def _with_open_goals(self, answer, workflow, *, heading, findings=()):
        """The answer or the findings, with what was not done above and what is not known below."""
        from nullion.code_mode import _changes_so_far
        from nullion.request_outcomes import RESEARCH_ANSWER_OUTCOME_KINDS, incomplete_research_reply

        open_goals = {key: row for key, row in workflow.outcomes.items() if row["required"] and row["status"] != "verified"}
        undone = {key: row for key, row in open_goals.items() if row["kind"] not in RESEARCH_ANSWER_OUTCOME_KINDS}
        # A change that ran may be the action of a goal that was never closed. Nothing says which one, if there are more.
        changed = any(row["status"] == "pending" for row in undone.values()) and any(_changes_so_far(
            self.state.get("tool_results"), self.state["tool_registry"], self.state.get("invocation_metadata")))
        doubt = ("Not confirmed" if len(undone) == 1 else "Not done or not confirmed") if changed else "Not done"
        parts = [f"{doubt}: " + "; ".join(" ".join(row["description"].split())[:240] for row in undone.values())
                 if undone else "", answer]
        if findings or len(open_goals) > len(undone):
            parts.append(incomplete_research_reply(workflow, findings, omit_outcomes=undone, unresolved_heading=heading))
        return "\n\n".join(filter(None, parts))

    def _warn_on_limit_card(self):
        if self.research_submission is not None and (warnings := self._possible_submission_warnings()):
            self.research_submission["warnings"] = warnings

    def _public_excerpts(self):
        from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
        from nullion.request_outcomes import verified_research_passages

        policy = BrowserPolicy()
        return list(dict.fromkeys(row["excerpt"] for row in verified_research_passages(
            self.workflow, self.state.get("tool_results") or ()) if row["excerpt"] and policy.is_allowed(row["source"])))

    def _name_unopened_pages(self):
        from nullion.request_outcomes import name_unopened_pages_once
        from nullion.search_coverage import page_of_last_visit

        if not self.final_text or self.suspended_for_approval or _state_is_scheduled_task_run(self.state):
            return
        shown = name_unopened_pages_once(
            self.final_text, (self.state.get("response_presentation") or {}).get("numbered_choices") or (),
            # The facts of a list have their own proof. In a written answer the status warns of a page that proves nothing.
            visited=page_of_last_visit(self.state.get("tool_results")) if self.workflow is not None and any(
                row.get("itemized") for row in self.workflow.outcomes.values()) else "")
        if self.completion_failure_reply == self.final_text:
            self.completion_failure_reply = shown
        self.final_text = shown

    def _attach_tracking_question(self):
        from nullion.chat_text import tool_user_choice
        from nullion.live_tracking_tools import pending_tracking_clarification

        if self.suspended_for_approval or _agent_turn_was_cancelled(self.state) or self.source_selection is not None:
            return
        results = self.state.get("tool_results") or ()
        question = pending_tracking_clarification(results)
        if not question:
            return
        presentation = dict(self.state.get("response_presentation") or {})
        if question.get("extension_choice_id") or presentation.get("numbered_choices") or self.awaiting_input:
            return
        # A finished reply also answers the parts that need no tracking.
        preserve = (self.state.get("research_answer_applied") or self.retain_verified_partial or self.normal_finalization
                    or any(presentation.get(key) for key in ("source_answer_preserved",
                           "retained_research_findings", "reviewed_source_recovery", "verified_browser_results")))
        answer = self.final_text if preserve else None
        if not answer:
            answer = "\n".join(self._public_excerpts())
        if answer and self.state.get("research_answer_applied"):
            from nullion.markdown_tables import reserve_choice_numbers

            answer = reserve_choice_numbers(answer)
        self.final_text = self.completion_failure_reply = "\n\n".join(filter(None, (answer, question["clarification"])))
        self.response_fulfilled = False
        self._warn_about_a_possible_submission()
        if answer:
            from nullion.request_delivery_requirements import record_reviewed_choice_reply
            record_reviewed_choice_reply(results, self.state.get("user_message"), self.final_text)
        presentation.update(kind="clarification", needs_input=True)
        if menu := tool_user_choice(question):
            presentation["numbered_choices"] = menu.choices
            from nullion.turn_context_policy import only_public_reads_requested

            presentation["choice_settings"] = question.get("choice_settings")
            presentation["choice_scope_is_plain"] = only_public_reads_requested(self.state.get("tool_registry"))
        self.state = {**self.state, "response_presentation": presentation}

    def _offer_next_steps(self):
        """The one place that shows or saves a menu. It comes last, below every note, and never beside another choice."""
        from nullion.next_steps import GO_ON, STOP_OPTION, menu_below, offer_next_steps, written_options

        presentation = dict(self.state.get("response_presentation") or {})
        menu = presentation.pop("next_steps", None)
        same = self.completion_failure_reply == self.final_text
        if (
            not self.awaiting_input
            and not presentation.get("numbered_choices")
            and self.research_submission is None
            and self.source_selection is None
            and not self.suspended_for_approval
            and not _agent_turn_was_cancelled(self.state)
            and not _state_is_scheduled_task_run(self.state)
        ):
            results = self.state.get("tool_results") or ()
            options = ()
            offers_to_go_on = ((self.stopped_with_open_work or self._can_look_further(presentation))
                               and not self._could_happen_twice())
            if not (self.stopped_with_open_work and offers_to_go_on):
                # Options that the reply itself ends with come first. A second menu would take their numbers.
                options = written_options(self.final_text)
                if not options:
                    self.final_text, options = offer_next_steps(self.final_text, menu, results)
                    if options and menu.get("settings"):
                        presentation["choice_settings"] = menu["settings"]
            if not options and offers_to_go_on:
                self.final_text, options = offer_next_steps(self.final_text, menu_below(GO_ON, self.final_text), results)
                if options:
                    same = True
                    presentation["pending_request"] = {
                        "original_request": _completion_review_original_request(self.state), "research_stop_option": STOP_OPTION}
            if options:
                presentation["numbered_choices"] = options
        if same:
            self.completion_failure_reply = self.final_text
        self.state = {**self.state, "response_presentation": presentation}

    def _could_happen_twice(self):
        """Whether starting the request again could repeat something it did or may have done.

        A new file is only the request's own result. In the browser each press that could buy, book, pay or send waits for a yes.
        Whoever gave that yes in this request, or saw a form fail halfway, gets no offer to start again. Nor does a request whose
        earlier part is not known here: it follows an earlier message, or it went on after a card. Only a menu that was offered
        before has settled this for everything up to it.
        """
        from nullion.code_mode import _changes_so_far
        from nullion.tools import _changes_something, native_tool_metadata

        flow = self.state.get("tool_flow_context") or {}
        settled = type((flow.get("pending_request") or {}).get("research_stop_option")) is int
        if (self.state.get("research_resume") or flow.get("browser_action_confirmed") or flow.get("browser_action_repeats") or self._possible_submission_warnings()
                or (flow.get("selected_request_context") or {}).get("turns") and not settled):
            return True
        specs = [native_tool_metadata(self.tool_registry, row.tool_name) for rows in _changes_so_far(
            self.state.get("tool_results"), self.tool_registry, self.state.get("invocation_metadata")) for row in rows]
        return any(spec is None or _changes_something(spec) for spec in specs)

    def _can_look_further(self, presentation):
        """Whether an unfinished answer from the web may offer to go on. What a limit left has its own rule."""
        return ((self.retain_verified_partial or self.research_fallback) and not presentation.get("partial_research_limit")
                and self.response_fulfilled is False and not self.artifact_delivery_required)

    def _publish(self):
        from nullion.request_outcomes import without_issued_references

        # Marks for quoted passages are for Nullion's own checks, on every way an answer can end.
        for field_name in ("final_text", "completion_failure_reply"):
            setattr(self, field_name,
                    without_issued_references(getattr(self, field_name), self.state.get("tool_results") or ()))
        if self.workflow is not None:
            self.workflow.finish(
                self.state.get("tool_results") or (),
                verified=self.response_fulfilled is True,
                suspended=self.suspended_for_approval or self.research_submission is not None,
                failed=self.response_fulfilled is False or self.model_timed_out or self.reached_iteration_limit,
            )
            from nullion.agent_turn.telemetry import _record_goals

            _record_goals(self.state, self.workflow)
        from nullion.request_delivery_requirements import (
            required_action_receipt_delivery,
        )

        if required_action_receipt_delivery(self.state.get("tool_results")):
            self.final_text = (
                sanitize_user_visible_reply(
                    user_message=self.state.get("user_message"),
                    reply=self.final_text,
                    tool_results=self.state.get("tool_results"),
                    source="agent",
                )
                or self.final_text
            )
            if self.response_fulfilled is False:
                self.completion_failure_reply = self.final_text
        if (
            not self.native_confirmation_only
            and not self.suspended_for_approval
            and not _agent_turn_was_cancelled(self.state)
        ):
            from nullion.completion_pipeline import remaining_execution_calls
            from nullion.source_link_state import review_links

            can_review = not (
                self.scheduled_verified
                or self.model_timed_out
                or self.reached_iteration_limit
                or remaining_execution_calls(self.state) == 0
            )
            self.final_text, link_review = review_links(
                self.final_text,
                request=_completion_review_original_request(self.state),
                results=self.state.get("tool_results") or (),
                client=getattr(self.state.get("orchestrator"), "model_client", None) if can_review else None,
                usage=self.state.setdefault("work_usage", {}),
                cache=self.state.setdefault("completion_requirement_contract_cache", {}).setdefault(
                    "source_link_reviews", {}
                ),
            )
            if link_review:
                self.state = {
                    **self.state,
                    "response_presentation": {
                        **dict(self.state.get("response_presentation") or {}),
                        "source_link_state_review": link_review,
                    },
                }
                add_event = getattr(self.state.get("runtime_store"), "add_conversation_event", None)
                if callable(add_event):
                    try:
                        add_event(
                            {
                                "event_id": "link-state:" + uuid4().hex,
                                "event_type": "conversation.link_state_review",
                                "conversation_id": self.state.get("conversation_id"),
                                "created_at": datetime.now(UTC).isoformat(),
                                **link_review,
                            }
                        )
                    except Exception:
                        logger.debug("Link-state timing could not be recorded", exc_info=True)
        if self.native_failure_reply and self.final_text == self.native_failure_reply:
            self.state = {
                **self.state,
                "response_presentation": {
                    **(self.state.get("response_presentation") or {}),
                    "model_response_failure_notice": True,
                },
            }
        self._warn_about_a_possible_submission()
        self._name_failed_sites()
        self._name_what_was_not_created()
        if started := _mixed_manual_cron_receipt(self.state, self.state.get("tool_results") or ()):
            self._name_the_started_job(started)
            self.state = {
                **self.state,
                "response_presentation": {
                    **(self.state.get("response_presentation") or {}),
                    "manual_cron_independent_outcomes": True,
                },
            }
        self._offer_next_steps()
        presentation = self.state.get("response_presentation") or {}
        pending_reply = presentation.get("pending_request") or {}
        if (
            self.response_fulfilled is not True
            and self.workflow is not None
            and self.research_submission is None
            and not self.suspended_for_approval
            and not _agent_turn_was_cancelled(self.state)
            and "browser_confirmation" not in pending_reply
            and (page := _keep_browser_page(
                {**self.state, "cleanup_scope": self.cleanup_scope}, self.tool_registry,
                self.state.get("tool_results") or (), self.workflow.outcomes))
        ):
            self.state = {
                **self.state,
                "response_presentation": {
                    **presentation,
                    "pending_request": {
                        "original_request": _completion_review_original_request(self.state),
                        **pending_reply,
                        "browser_page": page,
                    },
                },
            }
        # Transport adapters reuse this notice verbatim. Record it only after
        # the shared response has its final links and continuation choices.
        if (
            (self.model_timed_out or self.model_response_failed)
            and not self.state.get("artifacts")
            and self.final_text
        ):
            from nullion.artifact_lifecycle import record_delivery_manifest

            # Preserve a native interruption at the shared delivery boundary rather
            # than replacing its cause with an attachment/upload error.
            self.results = list(self.state.get("tool_results") or ())
            if not self.results:
                self.results.append(
                    ToolResult(
                        f"execution-status-{uuid4().hex}",
                        "execution_status",
                        "failed",
                        {"result_kind": "execution_status", "suppress_activity": True},
                    )
                )
                self.state = {**self.state, "tool_results": self.results}
            record_delivery_manifest(
                self.results,
                [],
                review_status="unavailable",
                failure_message=self.final_text,
                failure_is_reply=True,
                selection_diagnostic={
                    "reason": "model_response_timeout" if self.model_timed_out else "model_response_failed"
                },
            )
        self._warn_on_limit_card()

    def _saved_results(self):
        """The receipts, with what was proven in the end. The plan alone still calls an answered part open."""
        from nullion.request_outcomes import project_inline_terminal_scope

        results = list(self.state.get("tool_results") or [])
        if (self.workflow is None or self.suspended_for_approval or self.response_fulfilled is None
                or not any(row["status"] == "verified" for row in self.workflow.outcomes.values())):
            return results
        return project_inline_terminal_scope(results, self.workflow)

    def _result(self):
        result = TurnResult(
            turn_id=f"turn-{uuid4().hex}",
            final_text=self.final_text,
            tool_results=self._saved_results(),
            suspended_for_approval=self.suspended_for_approval,
            approval_id=self.approval_id,
            artifacts=list(dict.fromkeys(self.state.get("artifacts") or [])),
            thinking_text=_agent_turn_thinking_text(self.state),
            reached_iteration_limit=self.reached_iteration_limit,
            raw_tool_payload_blocked=self.raw_tool_payload_blocked,
            response_fulfilled=self.response_fulfilled,
            completion_failure_reply=self.completion_failure_reply if self.response_fulfilled is False else None,
            model_timed_out=self.model_timed_out,
            model_response_failed=self.state["completion_interruption"]["model_response_failed"],
            artifact_delivery_required=self.artifact_delivery_required,
            artifact_delivery_satisfied=self.artifact_delivery_satisfied,
            required_artifact_extensions=self.required_artifact_extensions,
            response_presentation=dict(self.state.get("response_presentation") or {}),
            messages_snapshot=list(self.state.get("messages") or [])
            if self.reached_iteration_limit or self.research_submission or _state_is_scheduled_task_run(self.state)
            else [],
            completed_invocation_signatures=list(self.state.get("completed_invocation_signatures") or []),
            completed_action_results=dict(self.state.get("completed_action_results") or {}),
            workflow_checkpoint=self.workflow.to_dict() if self.workflow is not None else {},
            outcome_review_receipt=None,
            completion_review_handoff=None,
            work_usage=dict(self.state.get("work_usage") or {}),
            completed_read_results=dict(self.state.get("completed_read_results") or {}),
            invocation_metadata=dict(self.state.get("invocation_metadata") or {}),
            retained_read_context=deepcopy(
                (self.state.get("tool_flow_context") or {}).get("retained_read_context") or {}
            ),
            code_mode_session_id=self.state.get("code_mode_session_id"),
            research_budget_pause=self.research_submission,
            budget_continuation_scope=self.budget_continuation_scope,
            budget_continuation_request=self.state.get("user_message") if self.budget_continuation_scope else None,
        )
        from nullion.execution_outcome import prepare_answer

        if isinstance(self.final_text, str) and self.final_text.strip():
            # One content owner for primary answers, native failures and reports.
            # This binds the chosen text and current files, never certifies quality
            # or acknowledges an upload that has not happened.
            result.prepared_answer = prepare_answer(
                _completion_review_original_request(self.state),
                self.final_text,
                result.tool_results,
                result.artifacts,
                complete=self.response_fulfilled is True, finalized=True,
            )
        from nullion.completion_pipeline import publish_completion

        # Scheduled execution hands its prepared evidence to report composition;
        # it is not yet at the workflow's public terminal boundary.
        if not _state_is_scheduled_task_run(self.state) or callable(self.state.get("completion_preparer")):
            publish_completion(
                result,
                _completion_review_original_request(self.state),
                reason="producer_finalized"
                if not self.suspended_for_approval
                and not self.reached_iteration_limit
                and not self.research_submission
                else None,
                conversation_id=self.state.get("conversation_id", ""),
                principal_id=self.state.get("principal_id", ""),
            )
        from nullion.research_recording import record

        record(self.state, "terminal", results=result.tool_results, answer=result.final_text,
               fulfilled=result.response_fulfilled, turn_id=result.turn_id, usage=result.work_usage)
        return {"result": result}
