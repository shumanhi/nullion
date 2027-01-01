"""Interpret a model response and preserve supported research results."""

from __future__ import annotations

import logging
import traceback
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Mapping
from uuid import uuid4

from nullion import notebook
from nullion.agent_turn import held_answer
from nullion.agent_turn.artifacts import _is_scheduled_report, _job_report_form, _turn_has_artifact_delivery_contract
from nullion.agent_turn.completion import (
    _cancelled_agent_turn_update,
    _complete_agent_turn,
    _complete_empty_answer,
    _finish_itemized_research,
    is_written_answer,
    unconfirmed_answer,
)
from nullion.agent_turn.destinations import (
    _bounded_inspection_targets_read,
    _current_completed_receipts,
    _plan_public_destination_recovery,
    _public_search_plan_queries,
    _publication_receipts,
    _selected_public_destination_checks,
    _split_known_read_batch,
)
from nullion.agent_turn.discovery import (
    _decide_itemized_follow_up,
    _ItemizedContinuation,
    _research_transition,
    _one_more_look,
)
from nullion.agent_turn.list_plan import plan_lists
from nullion.agent_turn.listings import _LISTING_SELECTION_TOOL, _selected_listing_rows
from nullion.agent_turn.native import (
    _complete_listing_selection,
    _complete_native_read_presentation,
)
from nullion.agent_turn.policy import (
    _completed_tool_names,
    _public_read_request,
    _scope_required_tool_names,
    _single_cron_nudge,
    research_answer_complete,
    _state_is_scheduled_task_run,
)
from nullion.agent_turn.receipts import _model_response_text
from nullion.agent_turn.request import (
    _committed_public_findings,
    _ModelAnswer,
    _ModelAttempt,
    _PreparedModel,
)
from nullion.agent_turn.state import _agent_turn_was_cancelled, answer_headline, merge_itemized_layout
from nullion.agent_turn.telemetry import _record_model_timing
from nullion.agent_turn.writer import (
    _inline_terminal_state,
    _render_captured_rows,
    _retained_research_failure,
    answer_stands_alone,
)
from nullion.next_steps import menu_below
from nullion.personal_sources import look_first_message
from nullion.research_budget import ROUND_LOOKED_UP, ROUND_PLANNED
from nullion.public_reading import only_reads_public_pages, reads_public_pages
from nullion.research_item_review import RankingCoverage
from nullion.search_coverage import public_source_url
from nullion.source_selection import pending_source_resolution, pending_source_selection
from nullion.thinking_display import extract_thinking_text

logger = logging.getLogger(__name__)


def _consume_model_reply(
    prepared: _PreparedModel,
    attempt: _ModelAttempt,
    parsed: _ModelAnswer,
):
    turn = prepared.turn
    prompt = prepared.prompt
    writer = prepared.writer
    indexed = attempt.evidence
    from nullion.chat_text import PresentUserChoices
    from nullion.completion_pipeline import remaining_execution_calls
    from nullion.tools import native_tool_metadata
    from nullion.request_outcomes import (
        INLINE_DRAFT_TOOL,
        inline_draft_submission,
    )

    if attempt.response.get("stop_reason") == "tool_use" and turn.budget is not None:
        discovery_urls = (
            prompt.candidates
            if prompt.first_discovery_read and prompt.destination_handoff and prompt.destination_packet is not None
            else ()
        )
        split = _split_known_read_batch(
            attempt.response,
            _public_read_request(turn.state),
            discovery_urls,
            turn.registry,
            turn.budget,
            results=turn.results,
        )
        if split is not None:
            attempt.response, indexed.metrics["browser_read_batch_split"] = split
    _record_model_timing(prepared, attempt, attempt.response)
    plan_lists(prepared, attempt)
    if turn.compact_listing is not None:
        if _agent_turn_was_cancelled(turn.state):
            return _cancelled_agent_turn_update(turn.state)
        return _complete_listing_selection(
            {**turn.state, "iterations": turn.iterations, "work_usage": turn.usage},
            turn.compact_listing,
            _selected_listing_rows(turn.compact_listing, attempt.response),
        )
    content = attempt.response.get("content") or []
    parsed.content = list(content) if isinstance(content, list) else []
    parsed.stop_reason = attempt.response.get("stop_reason")
    if writer.open_shortlist or writer.named_comparison:
        from nullion.research_ranking import discovery_arguments

        request = _public_read_request(turn.state)
        parsed.content = [
            {
                **block,
                "input": discovery_arguments(block["input"], request, named_comparison=writer.named_comparison),
            }
            if isinstance(block, Mapping)
            and block.get("type") == "tool_use"
            and block.get("name") == "web_search"
            and isinstance(block.get("input"), dict)
            else block
            for block in parsed.content
        ]
    calls = [block for block in parsed.content if isinstance(block, Mapping) and block.get("type") == "tool_use"]
    choice_name = PresentUserChoices.__name__
    choice_calls = [call for call in calls if call.get("name") == choice_name]
    if choice_calls and any(tool.get("name") == choice_name for tool in attempt.options.get("tools", ())):
        if _agent_turn_was_cancelled(turn.state):
            return _cancelled_agent_turn_update(turn.state)
        completion = attempt.response.get("completion") or {}
        if (
            len(choice_calls) == 1
            and not choice_calls[0].get("input_error")
            and completion.get("status") != "incomplete"
        ):
            try:
                from nullion.chat_text import render_choice_reply
                from nullion.request_outcomes import render_answer_citations

                def render_findings(text):
                    # Findings can precede the tool call or be part of its question.
                    return render_answer_citations(
                        text, indexed.catalog, turn.results, turn.registry, turn.budget.source_completed,
                        turn.checkpoint.discovered_sources,
                    )[1]

                message, labels = render_choice_reply(
                    _model_response_text(attempt.response), choice_calls[0].get("input"),
                    render_paragraphs=render_findings if indexed.catalog is not None else None,
                )
            except ValueError:
                pass
            else:
                answered = (turn.state.get("tool_flow_context") or {}).get("answered_choice")
                if (answered and answered["question"] == message.strip()
                        and not turn.state.get("answered_menu_retried")):
                    # Word for word the message just answered. Any difference is a new question:
                    # one consent never answers another. One corrected try, then it may stand.
                    return {
                        "iterations": turn.iterations,
                        "work_usage": turn.usage,
                        "tool_results": turn.results,
                        "completion_recovery_pending": True,
                        "answered_menu_retried": True,
                        "messages": [*turn.state["messages"], {"role": "user", "content": [{"type": "text", "text":
                            "Your last message was discarded because it repeated a question the user has just answered "
                            f"with: {answered['selected']}\nContinue with that answer. Ask only for a detail that is "
                            "still missing."}]}],
                    }
                if (nudge := _single_cron_nudge(turn.state, turn.results)) is not None:
                    return {
                        "iterations": turn.iterations,
                        "work_usage": turn.usage,
                        "tool_results": turn.results,
                        "completion_recovery_pending": True,
                        "single_cron_nudged": True,
                        "messages": [*turn.state["messages"], nudge],
                    }
                if not turn.state.get("personal_lookup_nudged") and (look_first := look_first_message(
                        choice_calls[0].get("input") or {}, turn.results, turn.registry)) is not None:
                    return {
                        "iterations": turn.iterations,
                        "work_usage": turn.usage,
                        "tool_results": turn.results,
                        "completion_recovery_pending": True,
                        "personal_lookup_nudged": True,
                        "messages": [*turn.state["messages"], look_first],
                    }
                presentation = {
                    **dict(turn.state.get("response_presentation") or {}),
                    "kind": "clarification",
                    "needs_input": True,
                    "numbered_choices": labels,
                }
                return _complete_agent_turn(
                    {
                        **turn.state,
                        "iterations": turn.iterations,
                        "work_usage": turn.usage,
                        "response_presentation": presentation,
                    },
                    final_text=message,
                    response_fulfilled=False,
                    preparation_applied=True,
                )
        # The provider intended a pause. Reject malformed menus without
        # executing actions co-emitted with them. Any ordinary draft can finish.
        parsed.content = [block for block in parsed.content if block not in calls]
        parsed.stop_reason = "end_turn"
    from nullion.response_sanitizer import BROKEN_REPLY, holds_written_tool_call, without_written_tool_call

    broken = [block for block in parsed.content if isinstance(block, Mapping) and block.get("type") == "text"
              and holds_written_tool_call(str(block.get("text") or ""))]
    if broken:
        kept = without_written_tool_call(*(str(block.get("text") or "") for block in parsed.content
                                           if isinstance(block, Mapping) and block.get("type") == "text"))
        # Never publish it, store it as a draft or show it to the model again.
        parsed.content = [block for block in parsed.content if block not in broken]
        attempt.response = {**attempt.response, "content": parsed.content}
        if not any(isinstance(block, Mapping) and block.get("type") == "tool_use" for block in parsed.content):
            current_state = {**turn.state, "iterations": turn.iterations, "work_usage": turn.usage,
                             "tool_results": turn.results}
            if turn.state.get("written_tool_call_retried"):
                # A job must not send a file with this as its caption, so it has to know.
                return _complete_agent_turn(current_state, final_text=kept, response_fulfilled=False,
                                            completion_failure_reply=kept,
                                            raw_tool_payload_blocked=kept == BROKEN_REPLY)
            return {
                "iterations": turn.iterations,
                "work_usage": turn.usage,
                "tool_results": turn.results,
                "completion_recovery_pending": True,
                "written_tool_call_retried": True,
                "messages": [*turn.state["messages"], {"role": "user", "content": [{"type": "text", "text":
                    "Your last message was discarded because it held a tool call written as text. Call an offered tool "
                    "properly, or write the answer in plain words from the completed evidence and say what is missing."}]}],
            }
    if (not turn.state.get("personal_lookup_nudged") and not turn.state.get("is_request_recovery")
            and not _state_is_scheduled_task_run(turn.state)
            and any(tool.get("name") == "request_tool_scope" for tool in attempt.options.get("tools", ()))
            and not any(isinstance(block, Mapping) and block.get("type") == "tool_use" for block in parsed.content)
            and (look_further := look_first_message(None, turn.results, turn.registry)) is not None):
        return {
            "iterations": turn.iterations,
            "work_usage": turn.usage,
            "tool_results": turn.results,
            "completion_recovery_pending": True,
            "personal_lookup_nudged": True,
            "messages": [*turn.state["messages"], look_further],
        }
    if turn.listing is not None:
        calls = [
            block for block in parsed.content if isinstance(block, Mapping) and block.get("type") == "tool_use"
        ]
        selections = [call for call in calls if call.get("name") == _LISTING_SELECTION_TOOL]
        if selections:
            # This is a local publication choice, never an executable tool.
            parsed.content = [block for block in parsed.content if block not in selections]
            mixed = len(selections) < len(calls)
            draft = any(
                isinstance(block, Mapping) and block.get("type") == "text" and str(block.get("text") or "").strip()
                for block in parsed.content
            )
            if not mixed and not (turn.listing.optional and draft):
                if _agent_turn_was_cancelled(turn.state):
                    return _cancelled_agent_turn_update(turn.state)
                return _complete_listing_selection(
                    {**turn.state, "iterations": turn.iterations, "work_usage": turn.usage},
                    turn.listing,
                    _selected_listing_rows(turn.listing, attempt.response),
                )
            if not mixed:
                parsed.stop_reason = "end_turn"
    if writer.inline_draft is not None:
        calls = [
            block for block in parsed.content if isinstance(block, Mapping) and block.get("type") == "tool_use"
        ]
        publications = [block for block in calls if block.get("name") == INLINE_DRAFT_TOOL]
        if publications:
            from jsonschema import ValidationError

            completion = attempt.response.get("completion") or {}
            if (
                len(calls) == len(publications) == 1
                and not publications[0].get("input_error")
                and (completion.get("status") != "incomplete")
                and not _agent_turn_was_cancelled(turn.state)
            ):
                try:
                    drafts = inline_draft_submission(turn.checkpoint, publications[0].get("input"))
                except (ValueError, TypeError, ValidationError):
                    pass
                else:
                    return _complete_agent_turn(
                        {**turn.state, "tool_results": turn.results, "inline_draft_submission": drafts},
                        final_text="\n\n".join(drafts.values()),
                        normal_finalization=True,
                        preparation_applied=True,
                    )
            # A publication is terminal text only. Never execute tools from
            # a mixed publication response.
            return _complete_agent_turn(
                {**turn.state, "tool_results": turn.results},
                final_text="I haven’t prepared the requested draft for review yet.",
                response_fulfilled=False,
                preparation_applied=True,
            )
    if turn.verified_delivery:
        completion = attempt.response.get("completion")
        incomplete = isinstance(completion, Mapping) and completion.get("status") == "incomplete"
        parsed.content = [
            block
            for block in parsed.content
            if not incomplete and isinstance(block, Mapping) and block.get("type") == "text"
        ]
        parsed.stop_reason = "end_turn"
    completion_status = attempt.response.get("completion")
    if (
        writer.retained_scope_option
        and attempt.phase == "research"
        and parsed.stop_reason == "tool_use"
        and not _agent_turn_was_cancelled(turn.state)
        and not (isinstance(completion_status, Mapping) and completion_status.get("status") == "incomplete")
    ):
        fields = [
            block for block in parsed.content if isinstance(block, Mapping) and block.get("type") == "tool_use"
        ]
        if len(fields) == 1 and fields[0].get("name") == "request_tool_scope" and not fields[0].get("input_error"):
            arguments = fields[0].get("input")
            queries = (
                _public_search_plan_queries(
                    arguments["initial_public_search"], native_tool_metadata(turn.registry, "web_search")
                )
                if isinstance(arguments, Mapping) and set(arguments) == {"initial_public_search"}
                else None
            )
            limits = turn.budget.limits()
            remaining_calls = remaining_execution_calls({**turn.state, "work_usage": turn.usage})
            if (
                queries
                and turn.budget.native_calls + len(queries) + 1 <= limits["native_calls"]
                and not turn.budget.writing(reserve_answer=True)
                and (turn.max_iterations is None or turn.iterations + 1 < turn.max_iterations)
                and (remaining_calls is None or remaining_calls >= 2)
            ):
                readers = ["web_search", "browser_read_pages"]
                scope = {
                    **fields[0],
                    "input": {
                        "initial_public_search": queries,
                        "capabilities": ["web"],
                        "evidence_policy": "mixed",
                        "tool_names": readers,
                        "required_tool_names": readers,
                    },
                }
                return {
                    "iterations": turn.iterations,
                    "work_usage": turn.usage,
                    "tool_results": turn.results,
                    "retained_public_scope_repair": "requested",
                    "completion_recovery_pending": False,
                    "research_evidence_incomplete": False,
                    "stop_reason": "tool_use",
                    "content": [scope],
                }
        # The extra option is a one-time planning decision, even when no valid
        # scope is returned. Do not execute another tool from that response.
        blocked_tools = {"request_tool_scope"}
        parsed.content = [
            block
            for block in parsed.content
            if isinstance(block, Mapping)
            and (block.get("type") != "tool_use" or block.get("name") not in blocked_tools)
        ]
        if not any(block.get("type") == "tool_use" for block in parsed.content):
            parsed.stop_reason = "end_turn"
    if prompt.retained_scope_repair == "pending":
        # Only a valid scope request above can continue the search. Keep
        # the original supported partial when the planner declines.
        from nullion.request_outcomes import (
            incomplete_research_reply,
            research_findings,
        )

        facts = research_findings(
            turn.checkpoint,
            turn.results,
            turn.budget.source_completed,
            noted=True,
            registry=turn.registry,
        )
        reply = incomplete_research_reply(turn.checkpoint, facts)
        return _complete_agent_turn(
            {**turn.state, "iterations": turn.iterations, "work_usage": turn.usage},
            final_text=reply,
            response_fulfilled=False,
            completion_failure_reply=reply,
            retain_verified_partial=True,
        )
    if prompt.deferred_observation and parsed.stop_reason == "end_turn":
        from nullion.request_outcomes import (
            _answer_research_urls,
            eligible_public_source_receipt,
        )
        from nullion.search_coverage import observed_source_urls

        answer_urls = {
            url
            for block in parsed.content
            if isinstance(block, Mapping) and block.get("type") == "text"
            for url in _answer_research_urls(str(block.get("text") or ""))
            if public_source_url(url)
        }
        if answer_urls or turn.state.get("related_observation_scope_retried"):
            current = _current_completed_receipts(turn.results)
            selected_policy = getattr(
                getattr(turn.registry, "turn_tool_scope_decision", None), "evidence_policy", None
            )
            policy = next(
                (
                    row.output["evidence_policy"]
                    for row in reversed(current)
                    if row.tool_name == "request_tool_scope"
                    and isinstance(row.output, Mapping)
                    and row.output.get("evidence_policy") == selected_policy
                    and (
                        selected_policy == "retained"
                        or (
                            "web" in (row.output.get("capabilities") or ())
                            and selected_policy in {"fresh", "mixed"}
                        )
                    )
                ),
                None,
            )
            receipts = list(current) if policy in ("fresh", "mixed") else []
            if policy in ("retained", "mixed"):
                receipts.extend(
                    row
                    for row in turn.results
                    if row.status == "completed"
                    and not row.error
                    and (row.response_requirements or {}).get("_retained_observation")
                )
            verified = {
                url
                for row in receipts
                if eligible_public_source_receipt(row)
                for url in observed_source_urls(row.output, tool_name=row.tool_name)
            }
            if turn.state.get("related_observation_scope_retried"):
                # The second answer goes out. Only a link that no page of this request showed is taken out of it.
                _drop_unknown_links(turn, attempt, parsed, answer_urls - verified)
            elif not answer_urls <= verified:
                guidance = (
                    "Use the current source policy and native observations to verify links before publishing. "
                    "Open any additional sources needed for the findings. Use a grounded answer or report "
                    "what remains unverified."
                    if policy
                    else "Select the current source evidence policy with request_tool_scope before citing public links. "
                    "Earlier source receipts are reference-only until selected. For a fresh source search, "
                    "include an initial_public_search query if it is ready."
                )
                return {
                    "iterations": turn.iterations,
                    "work_usage": turn.usage,
                    "tool_results": turn.results,
                    "completion_recovery_pending": True,
                    "related_observation_scope_retried": True,
                    "messages": [
                        *turn.state["messages"],
                        {"role": "user", "content": [{"type": "text", "text": guidance}]},
                    ],
                }


def _drop_unknown_links(turn, attempt, parsed, unverified):
    """Keep the answer and take out the links that neither a page nor the person gave."""
    from nullion.request_outcomes import _answer_research_urls, answer_without_links, eligible_public_source_receipt
    from nullion.search_coverage import observed_source_urls

    known = _answer_research_urls(str(turn.state.get("user_message") or "")).union(*(
        observed_source_urls(row.output, tool_name=row.tool_name)
        for row in turn.results if row.status == "completed" and eligible_public_source_receipt(row)))
    if not (unknown := unverified - known):
        return
    parsed.content = [
        {**block, "text": answer_without_links(str(block.get("text") or ""), unknown)}
        if isinstance(block, Mapping) and block.get("type") == "text" else block for block in parsed.content]
    if not any(isinstance(block, Mapping) and block.get("type") == "text" and any(map(str.isalnum, block["text"]))
               for block in parsed.content):
        parsed.content = [{"type": "text", "text": "I couldn’t verify those source links."}]
    attempt.response = {**attempt.response, "content": parsed.content}


def _partial_fact_evidence(outcomes):
    required = [row for row in outcomes.values() if row["required"]]
    facts = {row["status"] for row in required if row["kind"] == "fact"}
    return ({"pending", "verified"} <= facts and any(row["kind"] == "source_link" for row in required)
            and all(row["kind"] in {"fact", "source_link", "read_coverage"} for row in required))


def _consume_research_reply(
    prepared: _PreparedModel,
    attempt: _ModelAttempt,
    parsed: _ModelAnswer,
):
    if prepared.writer.tool is None or attempt.phase is None:
        return None
    try:
        return _ResearchReply(prepared, attempt, parsed).resolve()
    finally:
        # A reply that published nothing leaves its lookup without an answer to join.
        if attempt.preferred_links is not None:
            attempt.preferred_links.close()


_LINK_KINDS = {"source_link", "listed_link"}


def _one_line(fact: str) -> str:
    """A finding as one line of a list. Its own lines stay apart."""
    return " · ".join(filter(None, (" ".join(line.split()) for line in fact.splitlines())))


def _already_said(fact: str, reply: str) -> bool:
    """Whether the reply has a fact word for word. Two items can share every number."""
    return " ".join(fact.split()) in " ".join(reply.split())


@dataclass(slots=True)
class _ResearchReply:
    """A writer submission and its supported results for this model step only.

    The writer can either publish or request another read. It cannot dispatch
    unrelated tool calls alongside a publication. Only graph deltas leave here.
    """

    prepared: _PreparedModel
    attempt: _ModelAttempt
    parsed: _ModelAnswer
    standalone: bool = field(init=False)
    itemized_publication: bool = field(init=False)
    can_follow_up: bool = field(init=False)
    layout: dict = field(init=False)
    destination_draft: str = field(init=False)
    diagnostics: list[str] = field(default_factory=list)
    proposal: dict = field(default_factory=dict)
    answer: str = ""
    item_diagnostics: dict = field(default_factory=dict)
    ranking_reviews: list[RankingCoverage] = field(default_factory=list)
    items: list = field(default_factory=list)
    # Checked sentences of this form, each with its evidence.
    findings: dict[str, list] = field(default_factory=dict)
    unproven_findings: list[str] = field(default_factory=list)
    verified_drafts: dict[str, list] = field(default_factory=dict)
    fact_groups: list = field(default_factory=list)
    source_groups: list = field(default_factory=list)
    read: dict | None = None
    partial_reply: str = ""
    missing_links: bool = False
    targets_checked: bool = False

    @property
    def itemized(self) -> bool:
        return self.standalone and self.itemized_publication

    def __post_init__(self):
        turn = self.prepared.turn
        writer = self.prepared.writer
        from nullion.completion_pipeline import remaining_execution_calls

        self.standalone = answer_stands_alone(turn, writer)
        self.itemized_publication = any(row.get("itemized") for row in turn.checkpoint.outcomes.values())
        self.can_follow_up = (
            self.attempt.phase == "research"
            and not turn.budget.writing()
            and self.standalone
            and (turn.max_iterations is None or turn.iterations < turn.max_iterations)
            and remaining_execution_calls({**turn.state, "work_usage": turn.usage}) != 0
        )
        self.layout = dict(turn.state.get("itemized_layout") or {})
        self.destination_draft = turn.state.get("destination_research_draft") or ""

    def _progress(self) -> dict:
        turn = self.prepared.turn
        return {
            "iterations": turn.iterations,
            "work_usage": turn.usage,
            "tool_results": turn.results,
            "workflow_checkpoint": turn.checkpoint,
            held_answer.FIELD: turn.state.get(held_answer.FIELD),
        }

    def _retained_items(self):
        return {"itemized_layout": self.layout, "retained_itemized_results": tuple(self.items)}

    def _read_step(self, *calls, draft=""):
        turn = self.prepared.turn
        return {
            **self._progress(),
            "stop_reason": "tool_use",
            "content": list(calls),
            "completion_recovery_pending": False,
            "public_destination_recovery_attempted": bool(
                turn.state.get("public_destination_recovery_attempted")
                or any(call["name"] == "browser_read_pages" for call in calls)
            ),
            "destination_research_draft": draft,
            "research_evidence_incomplete": False,
            "research_answer_applied": False,
            "research_final_text": False,
        }

    def _finish_items(self, reply=None, *, submitted=False, written=None):
        """``written`` is a list in plain text. Like any other text that ends the request, it also counts at a limit."""
        turn = self.prepared.turn
        return _finish_itemized_research(
            {
                **turn.state,
                "itemized_layout": self.layout,
                **self._progress(),
                "research_answer_applied": submitted,
                "research_final_text": bool(written),
            },
            turn.budget.source_completed,
            reply=written or reply,
            reached_call_limit=turn.budget.reached_call_limit,
            submitted=submitted,
            reviewed_items=self.items if submitted else None,
        )

    def _written_list(self) -> str | None:
        """The list that the writer sent as text instead of the form, once research is closed. It proves no goal."""
        from nullion.page_answer import link_page_marks
        from nullion.request_outcomes import ground_research_links

        turn, pages = self.prepared.turn, self.attempt.evidence.pages
        text = _closing_text(self.attempt, self.parsed)
        if (
            not text or not is_written_answer(text)
            or turn.state.get("retained_itemized_results")
            # A job sends only what was checked.
            or _state_is_scheduled_task_run(turn.state)
        ):
            return None
        if pages is not None:
            text = link_page_marks(text, pages, {row.invocation_id: row for row in turn.results})
        return unconfirmed_answer(ground_research_links(
            text, turn.results, turn.budget.source_completed, turn.checkpoint.discovered_sources))

    def resolve(self) -> dict | None:
        from nullion.request_outcomes import RESEARCH_ANSWER_TOOL

        turn = self.prepared.turn
        complete_submission = not (
            isinstance(self.attempt.response.get("completion"), Mapping)
            and self.attempt.response["completion"].get("status") == "incomplete"
        )
        submissions = [
            block
            for block in self.parsed.content
            if isinstance(block, Mapping)
            and block.get("type") == "tool_use"
            and block.get("name") == RESEARCH_ANSWER_TOOL
        ]
        self.parsed.content = [block for block in self.parsed.content if block not in submissions]
        publication_only = bool(submissions) and not any(
            isinstance(block, Mapping) and block.get("type") == "tool_use" for block in self.parsed.content
        )
        if self.attempt.response.get("research_writer") != "llamaindex":
            submissions = []
        pages = self.attempt.evidence.pages
        if complete_submission and submissions and pages is not None and pages.asks_first:
            return self._ask_first(pages)
        if complete_submission and len(submissions) == 1 and not submissions[0].get("input_error"):
            prior_outcomes = turn.checkpoint.outcomes
            if self._apply(submissions[0].get("input")):
                if self.itemized:
                    return self._itemized_reply()
                if self.prepared.writer.prose_pages and self.attempt.evidence.pages is not None:
                    step = self._prose_reply()
                else:
                    step = self._text_reply(prior_outcomes)
                if step:
                    return step
        return self._resolve_publication(bool(submissions), publication_only)

    def _apply(self, proposal) -> bool:
        from nullion.request_outcomes import apply_research_answer

        turn = self.prepared.turn
        source = self.prepared.source
        writer = self.prepared.writer
        indexed = self.attempt.evidence
        from jsonschema import ValidationError
        from nullion.scheduled_artifact_contract import sourced_scheduled_report

        self.proposal = proposal
        try:
            answer_results = (
                list(_publication_receipts(turn.results, source.scope))
                if self.itemized
                else turn.results
            )
            if self.itemized and self.layout.get("captions") and isinstance(self.proposal, dict):
                captions = self.proposal.get("captions", {})
                if isinstance(captions, dict):
                    self.proposal = merge_itemized_layout({"captions": self.layout["captions"]}, self.proposal)
            from nullion.research_recording import record

            record(turn.state, "submit", results=answer_results, pages=indexed.pages,
                   iteration=turn.iterations, proposal=self.proposal, checkpoint=turn.checkpoint, budget=turn.budget,
                   request=_public_read_request(turn.state), catalog=indexed.catalog,
                   displayed=indexed.displayed, response=self.attempt.response)
            if self.itemized and self.proposal.get("items"):
                from nullion.agent_turn.link_lookup import start_lookup

                # The model could still read when it chose to answer, so nothing was looked up yet.
                start_lookup(self.prepared, self.attempt)
            self.answer = apply_research_answer(
                self.proposal,
                turn.checkpoint,
                answer_results,
                turn.registry,
                turn.budget.source_completed,
                read_attempts=turn.results,
                control_review=turn.state.get("publication_after_controls") if source.publish_after_controls else None,
                reached_call_limit=turn.budget.reached_call_limit,
                findings=self.findings,
                unproven_findings=self.unproven_findings,
                cite_findings=_job_report_form(turn) in {"findings", "answer"},
                citation_errors=self.parsed.errors,
                fallback_finding_groups=self.fact_groups,
                citation_diagnostics=self.diagnostics,
                displayed_excerpts=indexed.displayed,
                citation_catalog=indexed.catalog,
                verified_finding_drafts=self.verified_drafts,
                sourced_report=sourced_scheduled_report(turn.state),
                fallback_source_groups=self.source_groups if writer.bounded else None,
                retained_items=turn.state.get("retained_itemized_results") or (),
                verified_items=self.items if self.itemized else None,
                item_diagnostics=self.item_diagnostics if self.itemized else None,
                ranking_reviews=self.ranking_reviews if self.itemized else None,
                picked_details=(turn.state.get("tool_flow_context") or {}).get("picked_open_details"),
                request_day=((turn.state.get("tool_flow_context") or {}).get("request_time_context") or {}).get(
                    "accepted_local_date"
                ),
                request_zone=((turn.state.get("tool_flow_context") or {}).get("request_time_context") or {}).get(
                    "timezone"
                ),
                request_text=_public_read_request(turn.state),
                pages=indexed.pages,
                preferred_links=self.attempt.preferred_links if self.itemized else None,
                headline=answer_headline(turn.state, {**self.layout, **self.proposal}) if self.itemized else None,
            )
            turn.state[held_answer.FIELD] = None  # This answer takes the place of an earlier one.
            record(turn.state, "review", results=answer_results, iteration=turn.iterations,
                   answer=self.answer, items=self.items, diagnostics=self.item_diagnostics)
            if _state_is_scheduled_task_run(turn.state) and any(r.tool_name == "email_read" for r in turn.results):
                from nullion.source_context_projection import (
                    keep_selected_mail_excerpts,
                )

                keep_selected_mail_excerpts(turn.checkpoint.outcomes, turn.results, self.fact_groups)
        except (ValueError, TypeError, KeyError, ValidationError) as error:
            # Do not persist the draft or validation message. Both may contain account data.
            self.diagnostics.append(
                f"invalid_submission:{type(error).__name__}"
                + (f":{error.validator}" if isinstance(error, ValidationError) else "")
            )
            # Which check refused it. This names code only, so it holds no account data.
            refused_by = traceback.extract_tb(error.__traceback__)[-1]
            logger.warning(
                "Invalid final research submission conversation_id=%s iteration=%s error_type=%s "
                "schema_keyword=%s refused_by=%s:%s",
                turn.state.get("conversation_id"),
                turn.iterations,
                type(error).__name__,
                error.validator if isinstance(error, ValidationError) else None,
                refused_by.name,
                refused_by.lineno,
            )
            from nullion.research_recording import record

            record(turn.state, "rejected", results=turn.results, iteration=turn.iterations,
                   error=type(error).__name__)
            self.proposal = {}
            return False
        return True

    def _record(self, event_type: str, **fields):
        turn = self.prepared.turn
        record = getattr(turn.state.get("runtime_store"), "add_conversation_event", None)
        if not callable(record):
            return
        try:
            record(
                {
                    "event_type": event_type,
                    "conversation_id": str(turn.state.get("conversation_id") or ""),
                    "execution_id": turn.state.get("cleanup_scope"),
                    "iteration": turn.iterations,
                    "created_at": datetime.now(UTC).isoformat(),
                    "feed_visible": False,
                    **fields,
                }
            )
        except Exception:
            logger.debug("Research event recording failed", exc_info=True)

    def _itemized_reply(self):
        source = self.prepared.source
        writer = self.prepared.writer
        # A terminal response can finish inside this node, before LangGraph
        # applies its update. Use the graph reducer for that same snapshot.
        self.layout = merge_itemized_layout(self.layout, {
            **{key: self.proposal[key] for key in ("headline", "captions") if self.proposal.get(key)},
            **({"next_steps": self.attempt.next_steps} if self.attempt.next_steps else {}),
        })
        self._record(
            "conversation.research_items_verified",
            verified_items=len(self.items),
            **self.item_diagnostics,
        )
        if self.can_follow_up:
            if writer.discovery_allowed and source.scope.get("public_source_scope") != "supplied_only":
                if step := self._itemized_follow_up():
                    return step
        elif step := self._look_again():
            return step
        if step := self._write_without_items():
            return step
        return self._finish_items(self.answer, submitted=True)

    def _write_without_items(self):
        """No single item could be proven. Let the writer answer from the whole pages instead of only naming what is missing."""
        from nullion.agent_turn.writer import answer_from_whole_pages
        from nullion.completion_pipeline import remaining_execution_calls
        from nullion.workflow_recovery import unconfirmed_control_refresh

        turn = self.prepared.turn
        pages = self.attempt.evidence.pages
        if self.prepared.source.publish_after_controls and unconfirmed_control_refresh(
                turn.results, turn.state.get("publication_after_controls")):
            # The page can still show what it said before the last action, so the reply names that instead.
            return None
        if (self.items or turn.budget.list_given_up or not self.standalone or pages is None or not pages.pages
                or turn.budget.past_question_limit()
                or (turn.max_iterations is not None and turn.iterations + 1 >= turn.max_iterations)
                or remaining_execution_calls({**turn.state, "work_usage": turn.usage}) in (0, 1)
                or not answer_from_whole_pages(turn, self.prepared.source.scope)):
            return None
        self._record("conversation.research_next_step", next_step="write_from_pages")
        turn.budget.finish_research("items_unproven")
        turn.budget.list_given_up = True
        # Only the writer goes on. Without the flag, the last calls run once more, and a plan among them brings the list back.
        return {**self._progress(), "retained_itemized_results": (), "itemized_search_plan": (),
                "itemized_lookup_requested": False, "itemized_fact_read_ids": (), "completion_recovery_pending": True}

    def _ask_first(self, pages):
        """The writer named what it still needs, so nothing is written yet."""
        from nullion.agent_turn.discovery import SITE_WORKER, ask_first

        turn = self.prepared.turn
        reads = ask_first({**turn.state, "tool_results": turn.results, "tool_registry": turn.registry},
                          pages.open_first, pages.search_first, turn.budget, site=pages.site_first, page=pages.site_page, wanted=pages.more_wanted,
                          saved=bool(pages.site_first and pages.places_of(pages.site_first)), outcomes=turn.checkpoint.outcomes)
        batch = reads.pop("pending_tool_batch", None)
        self._record("conversation.research_next_step", next_step="saved_pages" if reads.get("missing_part") else "ask_first",
                     proposed_reads=sum(len(call["input"].get("pages") or ()) for call in batch or ()),
                     asked=[name for name in ("open_first", "search_first", "site_first", "site_page") if getattr(pages, name)])
        if not batch:
            # Only the writer goes on. Without this, the calls of the step before would run once more.
            return {**self._progress(), **reads, "completion_recovery_pending": True}
        turn.budget.read_again(visit=batch[0]["id"].startswith(SITE_WORKER))
        return {**self._read_step(*batch), **reads}

    def _look_again(self):
        """The planned reads are over, but a detail of the list is still open."""
        from nullion.completion_pipeline import remaining_execution_calls

        turn = self.prepared.turn
        source = self.prepared.source
        if (not self.standalone or not self.prepared.writer.discovery_allowed or turn.budget.past_question_limit()
                or source.scope.get("public_source_scope") == "supplied_only"
                or (turn.max_iterations is not None and turn.iterations + 1 >= turn.max_iterations)
                or remaining_execution_calls({**turn.state, "work_usage": turn.usage}) in (0, 1)):
            return None
        state = {**turn.state, "tool_results": turn.results, "tool_registry": turn.registry}
        reads = _one_more_look(state, turn.checkpoint.outcomes, turn.budget, items=self.items,
                               unopened=source.unopened_links)
        if not reads:
            return None
        batch = reads.pop("pending_tool_batch")
        turn.budget.read_again(visit=batch[0]["name"] == "request_tool_scope")
        self._record("conversation.research_next_step", next_step="second_look",
                     proposed_reads=len(batch[0]["input"].get("pages") or ()))
        return {**self._read_step(*batch), **self._retained_items(), **reads}

    def _itemized_follow_up(self):
        turn = self.prepared.turn
        source = self.prepared.source
        writer = self.prepared.writer
        indexed = self.attempt.evidence
        decision = _decide_itemized_follow_up(
            self.proposal,
            source.unopened_links,
            turn.checkpoint.outcomes,
            turn.registry,
            turn.budget,
            turn.results,
            source.scope,
            verified_items=self.items,
            listing_candidates=source.listing_candidates,
            request=_public_read_request(turn.state),
            continuation=_ItemizedContinuation(
                turn={
                    **turn.state,
                    "tool_results": turn.results,
                    "workflow_checkpoint": turn.checkpoint,
                    "work_usage": turn.usage,
                },
                ranking_reviews=tuple(self.ranking_reviews),
                reviewing_candidates=self.attempt.review_alternatives,
                links_looked_up=self.attempt.preferred_links.settled if self.attempt.preferred_links else frozenset(),
                lookup_route=writer.lookup,
                has_iteration=turn.max_iterations is None or turn.iterations + 1 < turn.max_iterations,
            ),
        )
        dispatched_gaps = tuple(dict.fromkeys(gap["gap_id"] for gap in decision["dispatched"]))
        gaps = decision["publication"].gaps
        selected = decision["selected"]
        self._record(
            "conversation.research_next_step",
            route=writer.lookup,
            gaps=len(gaps),
            presented=len(turn.lookup_plan),
            proposed_searches=len(self.proposal.get("search_queries") or ()),
            proposal_keys=[sorted(set(row) & {"outcome", "field", "subject", "gap_id"})
                           for row in self.proposal.get("search_queries") or ()],
            search_allowed=decision["search_options"]["allow_search"],
            proposed_reads=len(self.proposal.get("destination_checks") or ()),
            unopened=len(source.unopened_links),
            dispatched_gaps=len(dispatched_gaps),
            progressed=decision["publication"].progressed,
            can_replan=decision["publication"].can_replan,
            alternate_read=bool(decision.get("alternate_read_selected")),
            preferred_lookup=bool(decision.get("preferred_attempted")),
            next_step=selected[0]["name"] if selected else ("replan" if decision.get("replan") else "finish"),
        )
        if indexed.pages is not None and (
            self.attempt.review_alternatives
            or decision.get("search_only")
            or decision.get("preferred_attempted")
            or turn.state.get("itemized_fact_read_ids")
            and not decision["publication"].progressed
        ):
            self.attempt.reviewed_evidence.update(indexed.pages.displayed_ids)
        if not (decision.get("replan") or selected):
            return None
        if decision.get("list_complete"):
            turn.budget.continue_second_round(ROUND_LOOKED_UP if selected else ROUND_PLANNED)
        return {
            **(self._progress() if decision.get("replan") else self._read_step(selected[0])),
            **self._retained_items(),
            **_research_transition(turn.state, decision=decision),
            "itemized_reviewed_evidence": tuple(sorted(self.attempt.reviewed_evidence)),
        }

    def _prose_reply(self):
        """Deliver the written answer. What could not be checked is named once and never hides what was found."""
        outcomes = self.prepared.turn.checkpoint.outcomes
        pages = self.attempt.evidence.pages
        open_ids = {key for key, row in outcomes.items() if row["required"] and row["status"] != "verified"}
        # The writer cannot know of a failed check.
        unproven = open_ids.intersection([*pages.unproven, *(error["id"] for error in self.parsed.errors)])
        notes = []
        if unproven:
            notes.append("I couldn’t match every statement above word for word to its source.")
        if pages.unknown_prices:
            notes.append("Not found on the pages I read: " + ", ".join(dict.fromkeys(pages.unknown_prices)) + ".")
        if pages.split_values:
            notes.append("Please check these in the table I read, because they don’t come from the same place there as the others: "
                         + ", ".join(pages.split_values) + ".")
        # An open part that the writer named only in the form gets a line of its own.
        notes += dict.fromkeys(line for key, line in pages.still_open.items() if key in open_ids)
        if not open_ids:
            self.answer = "\n\n".join([self.answer, *notes])
            self._accept_answer()
            return None
        self.partial_reply = "\n\n".join([self.answer, *notes])
        self.findings = {self.answer: []}
        return self._publish_partial()

    def _text_reply(self, prior_outcomes):
        from nullion.request_outcomes import RESEARCH_ANSWER_OUTCOME_KINDS

        turn = self.prepared.turn
        writer = self.prepared.writer
        outcomes = turn.checkpoint.outcomes
        for key in self.attempt.response.get("omitted_proof_outcomes", ()):
            if (
                isinstance(key, str)
                and key in outcomes
                and outcomes[key]["status"] == "pending"
                and outcomes[key]["required"]
            ):
                self.parsed.errors.append({"id": key, "unresolvable_reference": True})
                self.diagnostics.append("invalid_outcome_update_schema")
        self.parsed.errors[:] = [
            error
            for error in self.parsed.errors
            if outcomes[error["id"]]["required"] or outcomes[error["id"]]["kind"] not in _LINK_KINDS
        ]
        remaining = [row for row in outcomes.values() if row["required"] and row["status"] != "verified"]
        unresolved_links_only = (
            bool(remaining)
            and all(row["kind"] in _LINK_KINDS for row in remaining)
            and all(outcomes[error["id"]]["kind"] in _LINK_KINDS for error in self.parsed.errors)
            and not writer.sections
            and not writer.required_action
            and not _turn_has_artifact_delivery_contract(turn.state)
        )
        if (
            writer.retained_scope_option
            and self.can_follow_up
            and unresolved_links_only
            and any(error.get("missing_link_in_capture") for error in self.parsed.errors)
        ):
            # A retained passage lacks the requested link. The planner
            # can authorize a fresh search once, never a citation rewrite.
            return {
                **self._progress(),
                "completion_recovery_pending": True,
                "retained_public_scope_repair": "pending",
            }
        self.missing_links = unresolved_links_only and all(
            not row["required"] or row["kind"] in RESEARCH_ANSWER_OUTCOME_KINDS for row in outcomes.values()
        )
        self.targets_checked = not remaining or _bounded_inspection_targets_read(
            _public_read_request(turn.state), turn.results, allow_multiple=True
        )
        self._keep_proven_text(prior_outcomes, unresolved_links_only)
        self._accept_answer()
        self._plan_destinations(unresolved_links_only)
        self._preserve_partial(remaining)
        if (not self.partial_reply and not self.read and self.can_follow_up
                and not self.itemized_publication and self.parsed.errors):
            return self._recover_partial_research()
        return None

    def _recover_partial_research(self):
        """Use the existing recovery allowance for an unfinished, partially proven comparison."""
        from nullion.request_outcomes import continuation_update

        turn = self.prepared.turn
        if (turn.checkpoint.recovery_rounds or not self.attempt.evidence.catalog
                or not all(error.get("resolved_field_mismatch") for error in self.parsed.errors)
                or not reads_public_pages(self.prepared.source.scope)
                or not _partial_fact_evidence(turn.checkpoint.outcomes)):
            return None
        state = {**turn.state, **self._progress()}
        recovery = continuation_update(state, "Some evidence references did not resolve. "
            "Keep verified facts and use the displayed passage IDs for missing findings and "
            "citation inventory IDs for source links. Do not combine distinct passages into a quote.", [])
        if recovery:
            notebook.keep(turn.checkpoint, self.verified_drafts)
            return {**self._progress(), **recovery, "completion_recovery_pending": True}

    def _keep_proven_text(self, prior_outcomes, unresolved_links_only):
        from nullion.request_outcomes import (
            RESEARCH_ANSWER_OUTCOME_KINDS,
            append_verified_source_links,
            incomplete_research_reply,
            partial_research_findings,
            retained_research_source_links,
        )

        turn = self.prepared.turn
        source = self.prepared.source
        writer = self.prepared.writer
        outcomes = turn.checkpoint.outcomes
        committed = (
            _committed_public_findings(turn, source, turn.checkpoint, require_only_remaining_links=False)
            if self.parsed.errors and not writer.sections and not writer.required_action
            else ()
        )
        retained_excerpts = any(prior_outcomes[row["outcome"]]["status"] == "verified" for row in committed)
        # A failed link reference can still accompany a literal quote
        # and its exact opened URL. Never substitute unrelated page text.
        from nullion.request_outcomes import _answer_research_urls

        draft_text = self.proposal.get("answer") or ""
        draft_urls = _answer_research_urls(draft_text) if committed and unresolved_links_only else set()
        excerpts = [
            row["excerpt"]
            for row in committed
            if row["excerpt"]
            and (retained_excerpts or row["source"] in draft_urls and row["excerpt"] in draft_text)
        ]
        if excerpts:
            for excerpt in excerpts:
                self.verified_drafts.setdefault(excerpt, ())
        publish_verified_excerpts = (
            bool(committed and self.verified_drafts)
            and all(
                not row["required"]
                or row["kind"] in RESEARCH_ANSWER_OUTCOME_KINDS
                or row["kind"] == "read_coverage"
                and row["status"] == "verified"
                for row in outcomes.values()
            )
            and not writer.sections
            and not writer.required_action
        )
        if (
            self.attempt.phase == "final_answer"
            and unresolved_links_only
            and self.targets_checked
            and _committed_public_findings(turn, source, turn.checkpoint)
        ):
            # Keep the grounded draft while the typed link outcomes
            # record what the sources could not establish.
            self.partial_reply = append_verified_source_links(self.answer, turn.checkpoint, turn.results)
            self.partial_reply += "\n\n" + incomplete_research_reply(turn.checkpoint, ())
        elif publish_verified_excerpts:
            if not retained_excerpts and not excerpts:
                turn.checkpoint, _ = partial_research_findings(
                    turn.checkpoint,
                    turn.results,
                    turn.budget.source_completed,
                    finding_groups=self.fact_groups,
                    registry=turn.registry,
                )
            # An unresolved fact can still be asserted in free prose.
            # Publish only findings bound to separately verified outcomes.
            self.partial_reply = incomplete_research_reply(turn.checkpoint, self.verified_drafts)
            if verified_sources := retained_research_source_links(
                turn.checkpoint,
                turn.results,
                turn.budget.source_completed,
                include_fact_sources=True,
                include_opened_pages=False,
                existing_reply=self.partial_reply,
            ):
                self.partial_reply += "\n\n" + verified_sources
            self.partial_reply = append_verified_source_links(self.partial_reply, turn.checkpoint, turn.results)
            self.findings = self.verified_drafts

    def _accept_answer(self):
        from nullion.request_outcomes import RESEARCH_ANSWER_OUTCOME_KINDS, ground_research_links, research_has_account_reads

        turn = self.prepared.turn
        writer = self.prepared.writer
        if (
            self.parsed.errors
            and self.verified_drafts
            and not writer.sections
            and not writer.required_action
            and research_has_account_reads(turn.results, turn.budget.source_completed, turn.registry)
        ):
            # Only independent, literal findings bound to a verified same-run
            # receipt may survive a sibling error. Do not expose the raw record.
            notebook.keep(turn.checkpoint, self.verified_drafts)
        self.parsed.accepted = not self.missing_links and not self.parsed.errors
        if self.parsed.accepted:
            notebook.keep(turn.checkpoint, self.findings)
        reply = self.answer
        listed = _job_report_form(turn) == "findings"
        # The answer leaves these to the list, so one without proof is marked instead of lost.
        unconfirmed = [f"{_one_line(fact)} (not confirmed)" for fact in dict.fromkeys(self.unproven_findings)
                       if fact not in self.findings and not _already_said(fact, reply)] if listed else []
        self.parsed.unconfirmed = self.parsed.accepted and bool(unconfirmed)
        if self.parsed.accepted and (listed or _is_scheduled_report(turn.state) and any(
            row["required"] and row["status"] != "verified" and row["kind"] in RESEARCH_ANSWER_OUTCOME_KINDS
            for row in turn.checkpoint.outcomes.values()
        )):
            # A chat shows checked findings when it pauses. A job never pauses, so its message carries them.
            items = [f"- {_one_line(fact)}" for fact in self.findings if not _already_said(fact, reply)]
            items += [f"- {fact}" for fact in unconfirmed]
            reply = "\n\n".join(filter(None, (reply, "\n".join(items))))
        self.attempt.next_steps = menu_below(self.attempt.next_steps, reply)
        self.parsed.content = [{"type": "text", "text": reply}] if self.parsed.accepted else []
        self.parsed.stop_reason = "end_turn"
        held_answer.hold(turn.state, ground_research_links(
            reply, turn.results, turn.budget.source_completed, turn.checkpoint.discovered_sources,
        ), turn.checkpoint.outcomes, {error["id"] for error in self.parsed.errors})

    def _plan_destinations(self, unresolved_links_only):
        from nullion.request_outcomes import (
            append_verified_source_links,
            ground_research_links,
            incomplete_research_reply,
        )

        turn = self.prepared.turn
        source = self.prepared.source
        writer = self.prepared.writer
        indexed = self.attempt.evidence
        outcomes = turn.checkpoint.outcomes
        if self.can_follow_up and source.unopened_links:
            if only_reads_public_pages(source.scope):
                self.read = _selected_public_destination_checks(
                    self.proposal, source.unopened_links, outcomes, turn.registry, turn.budget, results=turn.results
                )
            captured_text_destinations = self.parsed.errors and all(
                error.get("retained_listed_destination") for error in self.parsed.errors
            )
            if self.read is None and not self.itemized_publication and not captured_text_destinations:
                self.read = _plan_public_destination_recovery(
                    self.proposal,
                    source.unopened_links,
                    outcomes,
                    turn.registry,
                    turn.budget,
                    citations=indexed.catalog,
                    errors=self.parsed.errors,
                    results=turn.results,
                )
        if (self.read or self.proposal.get("destination_checks")) and _committed_public_findings(
            turn, source, turn.checkpoint
        ):
            # Preserve independently supported facts even when none
            # of the requested destinations can be scheduled.
            from nullion.plugins.browser_plugin.browser_policy import (
                BrowserPolicy,
            )

            draft = ground_research_links(
                self.answer,
                turn.results,
                turn.budget.source_completed,
                turn.checkpoint.discovered_sources,
                url_allowed=BrowserPolicy().is_allowed,
            )
            if draft and self.read:
                self.destination_draft = draft
            elif draft:
                self.partial_reply = draft + "\n\n" + incomplete_research_reply(turn.checkpoint, ())
        if (
            self.attempt.phase == "research"
            and writer.fresh_links
            and not self.read
            and not self.partial_reply
            and not self.parsed.errors
            and unresolved_links_only
            and self.targets_checked
            and _committed_public_findings(turn, source, turn.checkpoint)
        ):
            # The submitted shortlist is already supported. A missing
            # link remains visible without reopening model selection.
            self.partial_reply = append_verified_source_links(self.answer, turn.checkpoint, turn.results)
            self.partial_reply += "\n\n" + incomplete_research_reply(turn.checkpoint, ())

    def _preserve_partial(self, remaining):
        from nullion.request_outcomes import (
            answers_with_read_links,
            append_verified_source_links,
            incomplete_research_reply,
            partial_research_findings,
            verified_research_group_destinations,
            verified_research_page_findings,
        )

        turn = self.prepared.turn
        writer = self.prepared.writer
        outcomes = turn.checkpoint.outcomes
        # A publication can end research before the provider enters
        # its final writing phase. Keep a selected, source-backed
        # item visible even if its remaining fact proofs are absent.
        source_only_draft = (
            not self.read
            and any(row["kind"] == "source_link" and row["status"] == "verified" for row in outcomes.values())
            and not any(row["kind"] == "fact" and row["status"] == "verified" for row in outcomes.values())
        )
        # A mismatched fact with no correction in captured evidence
        # cannot justify reopening a shortlist with verified items.
        unrepairable_fact_partial = bool(
            self.source_groups
            and self.parsed.errors
            and all(
                outcomes[error["id"]]["kind"] == "fact" and error.get("unresolvable_reference")
                for error in self.parsed.errors
            )
        )
        project_partial = self.attempt.phase == "final_answer" or source_only_draft or unrepairable_fact_partial
        if project_partial and writer.bounded and remaining and not self.parsed.errors:
            self.source_groups.extend(
                verified_research_group_destinations(
                    turn.checkpoint,
                    turn.results,
                    turn.budget.source_completed,
                    self.proposal.get("source_groups", ()),
                    exclude_subjects={subject for subject, _ in self.source_groups},
                )
            )
        supported_partial = bool(remaining and (self.source_groups or self.fact_groups) and not self.parsed.errors)
        link_rejection = bool(
            self.parsed.errors
            and all(outcomes[error["id"]]["kind"] in _LINK_KINDS for error in self.parsed.errors)
        )
        if (
            project_partial
            and writer.bounded
            and self.targets_checked
            and (supported_partial or unrepairable_fact_partial or (writer.fresh_links and link_rejection))
            and self.standalone
            and not (self.partial_reply or self.read)
        ):
            # Verified findings can be published independently of the
            # request-level outcome, including an unfinished shortlist.
            partial_checkpoint, facts = partial_research_findings(
                turn.checkpoint,
                turn.results,
                turn.budget.source_completed,
                finding_groups=self.fact_groups,
                registry=turn.registry,
                reviewed_outcomes=not self.parsed.errors,
            )
            facts = list(dict.fromkeys([*(finding for _, finding in self.source_groups), *facts]))
            if not facts and link_rejection:
                facts = verified_research_page_findings(
                    partial_checkpoint, turn.results, turn.budget.source_completed
                )
            if facts:
                if link_rejection:
                    turn.checkpoint = partial_checkpoint
                self.findings = dict.fromkeys(facts, ())
                self.partial_reply = incomplete_research_reply(turn.checkpoint, facts)
                self.partial_reply = append_verified_source_links(
                    self.partial_reply, turn.checkpoint, turn.results
                )
        if (
            source_only_draft
            and remaining
            and not self.can_follow_up
            and self.standalone
            and not self.parsed.errors
            and not self.partial_reply
        ):
            # A verified source still belongs in the final partial
            # when writing ends before any requested fact is proven.
            self.partial_reply = append_verified_source_links(
                incomplete_research_reply(turn.checkpoint, ()), turn.checkpoint, turn.results
            )
        if (self.missing_links and self.targets_checked and self.standalone and not self.itemized_publication
                and not (self.partial_reply or self.read) and answers_with_read_links(self.answer, turn.results)):
            # Mail, files and memory have no page to name. An answer with their links stays, with what is open below it.
            self.partial_reply = self.answer + "\n\n" + incomplete_research_reply(
                turn.checkpoint, (), unresolved_heading="Not confirmed")

    def _resolve_publication(self, submissions: bool, publication_only: bool) -> dict | None:
        publish_citation_partial = bool(self.parsed.errors and not self.read and self.standalone)
        native_citation_reply = self._native_publication()
        self._record_citation_decision(native_citation_reply, publish_citation_partial)
        if self.partial_reply:
            return self._publish_partial()
        if native_citation_reply:
            return native_citation_reply
        if self.read:
            return self._read_step(self.read, draft=self.destination_draft)
        if self.missing_links or publish_citation_partial:
            return self._publish_findings()
        handoff = self.prepared.source.control_handoff
        if (handoff and self.can_follow_up and not self.parsed.accepted and not submissions
                and self.parsed.stop_reason == "end_turn" and self.attempt.evidence.skip == "browser_control_handoff"):
            # The control turn has no publication index. If a post-action
            # landmark did not settle, observe that tab once without replaying
            # the interaction. Review this receipt even when the read fails.
            if handoff.refresh_session:
                call = {"type": "tool_use", "name": "browser_snapshot", "id": "observe-" + uuid4().hex,
                        "input": {"session_id": handoff.refresh_session}}
                return {
                    **self._read_step(call, draft=self.destination_draft),
                    "publication_after_controls": {"invocation_id": handoff.invocation_id, "refresh_call_id": call["id"]},
                }
            if self.itemized:
                return {
                    **self._progress(),
                    "completion_recovery_pending": True,
                    "publication_after_controls": {
                        "invocation_id": self.prepared.turn.results[-1].invocation_id,
                        **({"control_capture_id": handoff.invocation_id} if handoff.kind == "controls" else {}),
                    },
                }
        if self._ended_before_submitting(submissions):
            return {
                **self._progress(),
                "completion_recovery_pending": True,
                "publication_after_controls": {"invocation_id": self.prepared.turn.results[-1].invocation_id,
                                               "ended_early": True},
            }
        if (
            self.itemized
            and not self.parsed.accepted
            and (submissions or publication_only or self.parsed.stop_reason != "tool_use")
        ):
            return self._finish_items(written=None if submissions or publication_only else self._written_list())
        if step := self._correct_alert_proof(submissions):
            return step
        return self._unsubmitted(submissions, publication_only)

    def _correct_alert_proof(self, submissions: bool) -> dict | None:
        """One more submission for an alert job whose proof was refused after its reading closed.

        Nobody is there to ask again, and a refused reference would cost the person a match
        that the job did read. An answer in plain text costs it too, because it closes no goal.
        Each of the two faults is corrected once, the text first. The sources stay closed.
        """
        turn = self.prepared.turn
        earlier = turn.state.get("refused_alert_proof")
        if submissions:
            # A form that could not be read at all leaves a diagnostic and no proposal.
            refused = self.parsed.errors or self.diagnostics and not self.proposal
        else:
            refused = (self.parsed.stop_reason == "end_turn"
                       and any(tool.get("name") == "present_research_answer" for tool in self.attempt.tools)
                       and any(row["required"] and row["kind"] == "fact" and row["status"] == "pending"
                               for row in turn.checkpoint.outcomes.values()))
        if (not turn.budget.scheduled_alert or not refused or self.attempt.phase == "research"
                or earlier and not (earlier["in_plain_text"] and submissions) or _agent_turn_was_cancelled(turn.state)
                or turn.max_iterations is not None and turn.iterations >= turn.max_iterations
                or turn.budget.discretionary_writing_seconds(
                    turn.budget.writing_remaining(), self.prepared.prompt.options.get("timeout")) is None):
            return None
        return {
            **self._progress(),
            "completion_recovery_pending": True,
            "refused_alert_proof": {"outcomes": list(dict.fromkeys(error["id"] for error in self.parsed.errors)),
                                    "reasons": list(dict.fromkeys(self.diagnostics)), "in_plain_text": not submissions},
        }

    def _ended_before_submitting(self, submissions: bool) -> bool:
        """Whether the model ended its turn with pages on hand that it was never offered to answer from.

        A single page keeps the reading tools open, because it can be a directory. When the
        model reads no further, that page is the evidence, so from here on it is offered the
        submission. An ending after that offer is final.
        """
        source, evidence = self.prepared.source, self.attempt.evidence
        return bool(
            self.itemized and self.can_follow_up and source.item_pending
            and self.parsed.stop_reason == "end_turn" and not (submissions or self.parsed.accepted)
            and not self.attempt.publish_items and not source.control_handoff
            and not self.prepared.turn.state.get("retained_itemized_results")
            and evidence.compact and evidence.pages is not None
            and evidence.metrics.get("projected_document_count")
        )

    def _native_publication(self):
        from nullion.request_outcomes import research_findings

        turn = self.prepared.turn
        if self.parsed.errors and not self.read and not self.partial_reply:
            verified_findings = list(
                dict.fromkeys(
                    [
                        *notebook.kept(turn.checkpoint, turn.results),
                        *research_findings(
                            turn.checkpoint, turn.results, turn.budget.source_completed, registry=turn.registry
                        ),
                    ]
                )
            )
            return _complete_native_read_presentation(
                {
                    **turn.state,
                    "tool_results": turn.results,
                    "tool_registry": turn.registry,
                    "iterations": turn.iterations,
                    "work_usage": turn.usage,
                },
                turn.checkpoint,
                recovery_reason="citation",
                verified_findings=verified_findings,
            )

    def _record_citation_decision(self, native_citation_reply, publish_citation_partial):
        turn = self.prepared.turn
        if not self.diagnostics:
            return
        logger.warning(
            "Research citations rejected conversation_id=%s iteration=%s reasons=%s",
            turn.state.get("conversation_id"),
            turn.iterations,
            self.diagnostics,
        )
        resolution = None
        if self.partial_reply:
            resolution = "published_grounded_partial"
        elif self.read:
            resolution = "scheduled_destination_verification"
        elif native_citation_reply:
            resolution = "published_native_read"
        elif publish_citation_partial and self.targets_checked:
            resolution = "published_grounded_partial"
        self._record(
            "conversation.research_citation_rejected",
            event_id=f"research-citation:{turn.state.get('conversation_id') or ''}:{turn.iterations}:{uuid4().hex}",
            reasons=self.diagnostics,
            **({"resolution": resolution} if resolution else {}),
        )

    def _publish_partial(self):
        from nullion.request_outcomes import ground_research_links

        turn = self.prepared.turn
        from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

        self.partial_reply = ground_research_links(
            self.partial_reply,
            turn.results,
            turn.budget.source_completed,
            turn.checkpoint.discovered_sources,
            url_allowed=BrowserPolicy().is_allowed,
        )
        notebook.replace(turn.checkpoint, self.findings, found=self.findings)
        return _complete_agent_turn(
            {
                **turn.state,
                **self._progress(),
                "research_answer_applied": True,
                **({"response_presentation": {**(turn.state.get("response_presentation") or {}),
                                              "next_steps": menu_below(self.attempt.next_steps, self.partial_reply)}} if self.attempt.next_steps else {}),
            },
            final_text=self.partial_reply,
            response_fulfilled=False,
            completion_failure_reply=self.partial_reply,
            retain_verified_partial=True,
        )

    def _publish_findings(self):
        from nullion.request_outcomes import (
            append_verified_source_links,
            incomplete_research_reply,
            partial_research_findings,
            retained_research_source_links,
        )

        turn = self.prepared.turn
        checkpoint, facts = partial_research_findings(
            turn.checkpoint,
            turn.results,
            turn.budget.source_completed,
            finding_groups=self.fact_groups,
            registry=turn.registry,
            retain_short_source_excerpt=bool(self.parsed.errors),
            submitted_answer=str(self.proposal.get("answer") or ""),
        )
        facts = list(
            dict.fromkeys([*notebook.kept(turn.checkpoint, turn.results), *(finding for _, finding in self.source_groups), *facts])
        )
        notebook.replace(checkpoint, facts, found=self.findings)
        reply = incomplete_research_reply(checkpoint, facts)
        terminal_state = {
            **turn.state,
            **self._progress(),
            "workflow_checkpoint": checkpoint,
            "research_answer_applied": True,
            "research_evidence_incomplete": bool(self.parsed.errors),
        }
        if step := self._continue_missing_reads(terminal_state, reply):
            return step
        links = retained_research_source_links(
            checkpoint,
            turn.results,
            turn.budget.source_completed,
            include_fact_sources=True,
            existing_reply=reply,
            fact_groups=self.fact_groups,
        )
        if links:
            reply += "\n\n" + links
        reply = append_verified_source_links(reply, checkpoint, turn.results)
        return _complete_agent_turn(
            terminal_state,
            final_text=reply,
            response_fulfilled=False,
            completion_failure_reply=reply,
            research_fallback=True,
        )

    def _continue_missing_reads(self, terminal_state, reply):
        from nullion.request_outcomes import continuation_update

        turn = self.prepared.turn
        if self.attempt.phase != "final_answer" and not turn.budget.writing():
            available = {spec.name for spec in turn.registry.list_specs()} & turn.budget.source_names
            required_reads = (
                _scope_required_tool_names(turn.registry, turn.results) & available
            ) - _completed_tool_names(_current_completed_receipts(turn.results))
            if available and (
                required_reads
                or not _bounded_inspection_targets_read(
                    _public_read_request(turn.state), turn.results, allow_multiple=True
                )
            ):
                recovery_state = {
                    **terminal_state,
                    "iterations": turn.iterations,
                    "work_usage": dict(turn.usage),
                }
                if recovery := continuation_update(recovery_state, reply, []):
                    return {
                        **recovery_state,
                        **recovery,
                        "completion_recovery_pending": True,
                        "research_evidence_incomplete": False,
                    }

    def _unsubmitted(self, submissions: bool, publication_only: bool):
        from nullion.request_outcomes import ground_research_links

        turn = self.prepared.turn
        if not self.parsed.accepted and (
            self.parsed.stop_reason != "tool_use" or self.attempt.phase == "final_answer" or submissions
        ):
            self.parsed.content = [
                {
                    **block,
                    "text": ground_research_links(
                        block["text"],
                        turn.results,
                        turn.budget.source_completed,
                        turn.checkpoint.discovered_sources,
                    ),
                }
                if isinstance(block, Mapping)
                and block.get("type") == "text"
                and isinstance(block.get("text"), str)
                else block
                for block in self.parsed.content
            ]
        if (
            self.standalone
            and publication_only
            and not self.parsed.accepted
            and not any(
                isinstance(block, Mapping) and block.get("type") == "text" and str(block.get("text") or "").strip()
                for block in self.parsed.content
            )
        ):
            if retained := _retained_research_failure(
                self.prepared, timed_out=False, empty_answer=True
            ):
                return retained
        if submissions and not any(
            isinstance(block, Mapping) and block.get("type") == "tool_use" for block in self.parsed.content
        ):
            self.parsed.stop_reason = "end_turn"
        return None


def _closing_text(attempt: _ModelAttempt, parsed: _ModelAnswer) -> str:
    """The plain text that ends the request once research is closed. It is an answer too, but nothing checked it."""
    completion = attempt.response.get("completion")
    if (
        attempt.phase not in {"writing", "final_answer"} or parsed.accepted or parsed.errors
        or isinstance(completion, Mapping) and completion.get("status") == "incomplete"
        or any(isinstance(block, Mapping) and block.get("type") == "tool_use" for block in parsed.content)
    ):
        return ""
    return "\n".join(str(block.get("text") or "") for block in parsed.content
                     if isinstance(block, Mapping) and block.get("type") == "text").strip()


def _model_result(
    prepared: _PreparedModel,
    attempt: _ModelAttempt,
    parsed: _ModelAnswer,
):
    turn = prepared.turn
    source = prepared.source
    prompt = prepared.prompt
    writer = prepared.writer
    if attempt.evidence is not None and attempt.evidence.pages is not None and not parsed.accepted:
        from nullion.page_answer import link_page_marks

        native = {row.invocation_id: row for row in turn.results}
        parsed.content = [{**block, "text": link_page_marks(block["text"], attempt.evidence.pages, native)}
                          if isinstance(block, dict) and block.get("type") == "text" and isinstance(block.get("text"), str) else block
                          for block in parsed.content]
    if (
        writer.sections
        and parsed.stop_reason != "tool_use"
        and (not parsed.errors or (writer.inline_table and not writer.required_action))
        and not pending_source_selection(turn.results)
        and not pending_source_resolution(turn.results)
    ):
        from nullion.request_outcomes import (
            incomplete_research_reply,
            missing_captured_research_sections,
            section_research_values_present,
        )

        completion = attempt.response.get("completion")
        # Unsupported model text cannot replace rows from a requested table.
        public = (
            ""
            if parsed.errors or (isinstance(completion, Mapping) and completion.get("status") == "incomplete")
            else "\n".join(
                str(block.get("text") or "")
                for block in parsed.content
                if isinstance(block, Mapping) and block.get("type") == "text"
            )
        )
        missing_rows, authored_rows = missing_captured_research_sections(public, writer.sections)
        if (missing_rows and (writer.inline_table or not authored_rows)) or (
            writer.inline_table and parsed.accepted and public
        ):
            terminal_state = _inline_terminal_state(turn, writer)
            checkpoint = terminal_state["workflow_checkpoint"]
            reply, complete = public, False
            if missing_rows:
                partial = {**writer.sections, "sections": missing_rows}
                findings = incomplete_research_reply(checkpoint, notebook.kept(checkpoint, turn.results))
                reply = "\n\n".join(
                    part
                    for part in (public if authored_rows else "", findings, _render_captured_rows(turn, partial))
                    if part
                )
            else:
                complete = (
                    writer.sections["complete"]
                    and research_answer_complete(checkpoint, turn.results, turn.budget.source_completed, turn.registry)
                    and section_research_values_present(public, checkpoint)
                )
            return _complete_agent_turn(
                terminal_state,
                final_text=reply,
                response_fulfilled=complete,
                completion_failure_reply=None if complete else reply,
                preparation_applied=True,
                normal_finalization=not missing_rows,
            )
    final_closed_tools = set()
    if attempt.phase == "final_answer" and not parsed.errors:
        parsed.content = [
            block for block in parsed.content if not isinstance(block, Mapping) or block.get("type") != "tool_use"
        ]
        if parsed.stop_reason == "tool_use":
            parsed.stop_reason = "end_turn"
        if not any(
            isinstance(block, Mapping) and block.get("type") == "text" and str(block.get("text") or "").strip()
            for block in parsed.content
        ):
            if retained := _retained_research_failure(prepared, timed_out=False, empty_answer=True):
                return retained
            return _complete_empty_answer(turn.state)
        final_closed_tools = turn.budget.unconditional_sources()
        # A conditional tool can also handle nonresearch steps. Its native
        # refusal closes the attempted read. The tool can still do local work
        # if another writing pass has enough time for tools.
        if (
            turn.budget.discretionary_writing_seconds(
                turn.budget.writing_remaining(),
                prompt.options.get("timeout"),
                next_attempt=True,
                required_action=writer.required_action,
            )
            is None
        ):
            final_closed_tools.update(
                row.tool_name
                for row in turn.results
                if row.tool_name in turn.budget.source_names
                and isinstance(row.output, Mapping)
                and row.output.get("reason") == "research_budget_exhausted"
                and row.output.get("executed") is False
            )
    completion = attempt.response.get("completion")
    if isinstance(completion, Mapping) and completion.get("status") == "incomplete":
        parsed.content = [
            {
                **block,
                "input_error": {
                    "code": "incomplete_response",
                    **(block["input_error"] if isinstance(block.get("input_error"), Mapping) else {}),
                    "completion_reason": completion.get("reason"),
                },
            }
            if isinstance(block, dict) and block.get("type") == "tool_use"
            else block
            for block in parsed.content
        ]
    thinking_parts = list(turn.state.get("thinking_parts") or [])
    thinking_text = extract_thinking_text(parsed.content)
    if thinking_text:
        thinking_parts.append(thinking_text)
    return {
        "iterations": turn.iterations,
        **(_research_transition(turn.state, browser_calls=parsed.content)
           if writer.browser_lookup and attempt.planning_lookup else {}),
        "scope_stall_repair_key": turn.state.get("scope_stall_repair_key", ""),
        "file_held_back": turn.state.get("file_held_back", []),
        "work_usage": dict(turn.usage),
        "retained_inspection_available": source.inspection_available,
        "completion_requirement_contract_cache": dict(
            turn.state.get("completion_requirement_contract_cache") or {}
        ),
        "workflow_profile_required": bool(turn.state.get("workflow_profile_required")),
        "messages": list(turn.state.get("messages") or []),
        "tool_registry": turn.registry,
        "tool_results": turn.results,
        "tool_recovery_scopes_attempted": turn.recovery_scopes,
        "response": attempt.response,
        "stop_reason": parsed.stop_reason,
        "completion_recovery_pending": bool(parsed.errors and writer.required_action),
        "research_evidence_incomplete": bool(parsed.errors),
        "scheduled_verified_delivery": turn.verified_delivery,
        "verified_artifact_summary": False,
        "research_answer_applied": parsed.accepted,
        "research_final_text": bool(_closing_text(attempt, parsed)),
        "response_presentation": {
            **(turn.state.get("response_presentation") or {}),
            # Always written, so the menu of an earlier draft never stands below another answer.
            "next_steps": attempt.next_steps if parsed.accepted else None,
            **({"unconfirmed_findings": True} if parsed.unconfirmed else {})},
        "research_final_closed_tools": tuple(sorted(final_closed_tools)),
        "content": parsed.content,
        "thinking_parts": thinking_parts,
        "workflow_checkpoint": turn.checkpoint,
        held_answer.FIELD: turn.state.get(held_answer.FIELD),
    }
