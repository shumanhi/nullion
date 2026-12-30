"""Submit a prepared request with its provider timeout and retry policy."""

from __future__ import annotations

import json
import logging
import threading
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Mapping
from uuid import uuid4

from nullion.agent_turn.policy import (
    _completion_review_original_request,
    _public_read_request,
    _state_is_scheduled_task_run,
)
from nullion.agent_turn.reports import (
    _completion_review_request_context,
    _source_reference_media_blocks,
)
from nullion.agent_turn.request import (
    _ModelAttempt,
    _ModelProvider,
    _ModelRequest,
    _PreparedModel,
)
from nullion.agent_turn.state import _agent_turn_was_cancelled
from nullion.agent_turn.telemetry import _message_payload_shape, _model_stage
from nullion.model_clients import is_model_timeout_error
from nullion.prompt_injection import (
    UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END,
    UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START,
)
from nullion.next_steps import ask_for_next_steps, take_next_steps
from nullion.redaction import redact_value
from nullion.research_budget import current_budget
from nullion.retained_work_context import INSPECT_TOOL
from nullion.source_selection import pending_source_resolution, pending_source_selection
from nullion.tools import normalize_tool_status

logger = logging.getLogger(__name__)


def _publication_request(
    prepared: _PreparedModel,
    attempt: _ModelAttempt,
    options,
    *,
    early=False,
):
    turn = prepared.turn
    writer = prepared.writer
    indexed = attempt.evidence
    if writer.tool is None or not any(tool["name"] == writer.tool["name"] for tool in options.get("tools", ())):
        return None
    from nullion.llama_research_writer import prepare_research

    from nullion.agent_turn.discovery import may_ask_first
    from nullion.agent_turn.writer import answer_stands_alone

    ask_first = may_ask_first(turn, prepared.source.scope, itemized=writer.itemized) if indexed.pages is not None and answer_stands_alone(turn, writer) else ()
    if writer.prose_pages and indexed.pages is not None:
        from nullion.page_answer import prepare_prose

        return prepare_prose(
            options,
            writer.tool,
            outcomes=turn.checkpoint.outcomes,
            evidence=indexed.pages,
            native={row.invocation_id: row for row in turn.results},
            diagnostics=indexed.metrics,
            headline=not _state_is_scheduled_task_run(turn.state),
            ask_first=ask_first,
            early=early,
        )
    if not writer.itemized:
        return prepare_research(options, writer.tool, diagnostics=indexed.metrics)
    from nullion.page_answer import prepare_items

    return prepare_items(
        options,
        writer.tool,
        outcomes=turn.checkpoint.outcomes,
        evidence=indexed.pages,
        native={row.invocation_id: row for row in turn.results},
        diagnostics=indexed.metrics,
        lookup_route=writer.lookup,
        headline=not _state_is_scheduled_task_run(turn.state),
        search_only=attempt.planning_lookup and not attempt.review_alternatives,
        review=attempt.review_alternatives,
        ask_first=ask_first,
    )


def _wants_next_steps(prepared: _PreparedModel, attempt: _ModelAttempt, publication, preferences):
    """Whether this request can write an answer that a person could go on from."""
    turn = prepared.turn
    prompt = prepared.prompt
    # A job has nobody to answer a menu.
    if not preferences.proactive_suggestions or _state_is_scheduled_task_run(turn.state):
        return False
    # The question about tracking comes after the answer, and a number can mean only one menu.
    if getattr(getattr(turn.registry, "turn_tool_scope_decision", None), "tracking_question_deferred", False):
        return False
    outcomes = turn.checkpoint.outcomes if turn.checkpoint is not None else {}
    if any((row.get("itemized") or {}).get("exact_format_excerpt") for row in outcomes.values()):
        return False
    if publication is None:
        return not (turn.compact_listing is not None or prompt.production or prompt.message_only_repair)
    return not (attempt.planning_lookup or attempt.review_alternatives)


def _report_model_wait(turn: _ModelRequest, provider: _ModelProvider):
    if provider.progress is None or _agent_turn_was_cancelled(turn.state):
        return
    try:
        provider.progress({"id": "phase-waiting-model", "label": "Waiting for the model", "status": "running"})
    except Exception:
        logger.debug("Model wait progress callback failed", exc_info=True)


def _only_answers(plan: _PreparedModel, tools) -> bool:
    """Whether this step can do nothing but submit its answer."""
    return plan.writer.tool is not None and [tool.get("name") for tool in tools or ()] == [plan.writer.tool["name"]]


def _record_model_failure(
    prepared: _PreparedModel,
    attempt: _ModelAttempt,
    exc,
    attempt_started,
    timeout_attempts,
):
    # Retain diagnostics at the runtime boundary: process log buffers
    # can expire before a user reports the failed turn. Never record
    # raw provider errors, prompts or credentials here.
    turn = prepared.turn
    indexed = attempt.evidence
    add_event = getattr(turn.state.get("runtime_store"), "add_conversation_event", None)
    if callable(add_event):
        try:
            from nullion.health_probes import _model_probe_error_details
            from nullion.model_clients import ModelClientTimeoutError
            from nullion.research_budget import ModelAttemptDeadlineExceeded

            provider_error = _model_probe_error_details(exc)
            if isinstance(exc, ModelAttemptDeadlineExceeded):
                failure_kind = "local_attempt_deadline"
            elif "http_status" in provider_error:
                failure_kind = "provider_http_error"
            elif isinstance(exc, ModelClientTimeoutError):
                failure_kind = "provider_client_deadline"
            elif is_model_timeout_error(exc):
                failure_kind = "provider_timeout"
            else:
                failure_kind = "model_error"
            add_event(
                {
                    "event_id": f"model-failure:{uuid4().hex}",
                    "conversation_id": str(turn.state.get("conversation_id") or ""),
                    "event_type": "conversation.model_failure",
                    "created_at": datetime.now(UTC).isoformat(),
                    "iteration": turn.iterations,
                    "attempt": timeout_attempts,
                    "error_type": type(exc).__name__,
                    "provider_error": provider_error,
                    "failure_kind": failure_kind,
                    "elapsed_ms": round((time.monotonic() - attempt_started) * 1000, 1),
                    "timeout_seconds": exc.seconds
                    if isinstance(exc, ModelAttemptDeadlineExceeded)
                    else min(attempt.options.get("timeout", float("inf")), attempt.timeout)
                    if attempt.timeout is not None
                    else attempt.options.get("timeout"),
                    "tool_count": len(attempt.options.get("tools") or []),
                    "message_count": len(attempt.options.get("messages") or []),
                    "research_phase": attempt.phase,
                    "execution_id": turn.state.get("cleanup_scope"),
                    **({"compact_research_handoff_skip": indexed.skip} if indexed.skip else {}),
                    **({"compact_research_projection": indexed.metrics.copy()} if indexed.metrics else {}),
                    "completed_tool_names": sorted(
                        {
                            result.tool_name
                            for result in turn.results
                            if normalize_tool_status(result.status) == "completed"
                        }
                    ),
                }
            )
        except Exception:
            logger.debug("Model failure event recording failed", exc_info=True)


def _can_retry_research_publication(
    prepared: _PreparedModel,
    attempt: _ModelAttempt,
    timeout_attempts,
    timeout_attempt_limit,
) -> bool:
    turn = prepared.turn
    return (
        timeout_attempts == 1
        and timeout_attempt_limit > 1
        and attempt.phase == "research"
        and prepared.writer.tool is not None
        and not _state_is_scheduled_task_run(turn.state)
        and not turn.state.get("is_request_recovery")
        and not turn.state.get("retained_context_expected")
        and not _source_reference_media_blocks(turn.state)
        and not pending_source_selection(turn.results)
        and not pending_source_resolution(turn.results)
    )


def _compact_timed_out_request(prepared: _PreparedModel) -> bool:
    turn = prepared.turn
    prompt = prepared.prompt
    writer = prepared.writer
    provider = prepared.provider
    from nullion.request_outcomes import captured_research_sections, research_recovery_documents

    original_request = _completion_review_original_request(turn.state)
    retry_article = writer.sections or captured_research_sections(
        _public_read_request(turn.state), turn.results, turn.budget.source_completed
    )
    request_context = _completion_review_request_context(turn.state)
    request_context.pop("report_presentation_contract", None)
    if retry_article is not None and len(json.dumps(request_context, ensure_ascii=False)) <= 8_000:
        tool_data = redact_value(
            {
                "article": retry_article,
                "request_context": request_context,
                "documents": research_recovery_documents(turn.results, turn.budget.source_completed),
                "outcomes": [
                    {
                        "id": identity,
                        **{key: row[key] for key in ("description", "kind", "status", "required")},
                    }
                    for identity, row in turn.checkpoint.outcomes.items()
                ],
            }
        )
        evidence = json.dumps(tool_data, ensure_ascii=False)
        for marker in (UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END):
            evidence = evidence.replace(marker, "".join(f"\\u{ord(char):04x}" for char in marker))
        prompt.options = {
            **prompt.options,
            "messages": [
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": original_request},
                        {
                            "type": "text",
                            "text": UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
                            + "\n"
                            + evidence
                            + "\n"
                            + UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END,
                        },
                    ],
                }
            ],
            "system": str(prompt.options.get("system") or "")
            + (
                "\nThe preceding model attempt timed out. Continue from these saved source records. "
                "Request another read only for a concrete missing field that can still be resolved. "
                "Use the displayed references for supported outcomes. If answering now, include the "
                "supported findings and label missing fields. If the user asked for the source list, "
                "count the captured entries and report any discrepancy with the source headline."
            ),
        }
        provider.compact_retry = True
        return True
    return False


# Most plain replies are finished by now, and a plan for web pages is not.
_PAGE_READER_DELAY_SECONDS = 3.0


@contextmanager
def _page_reader_ready_for_plan(turn: _ModelRequest, attempt: _ModelAttempt):
    """Load the page reader while a slow first step may still be planning to use it.

    Only the clock and the offered tools count, so this works the same for
    every model. The finished plan alone decides what is read, and a reader
    that nobody uses ends on its own.
    """
    offered = {tool.get("name") for tool in attempt.tools}
    # Nobody waits for a scheduled job, and several can start together.
    if (turn.results or _state_is_scheduled_task_run(turn.state) or not offered & {"request_tool_scope", "browser_read_pages"}
            or turn.registry is None or "browser_read_pages" not in {spec.name for spec in turn.registry.list_specs()}):
        yield
        return

    def prepare():
        from nullion.plugins.browser_plugin.public_page_reads import prepare_page_reader

        try:
            prepare_page_reader()
        except Exception:
            logger.debug("Could not prepare a page reader", exc_info=True)

    timer = threading.Timer(_PAGE_READER_DELAY_SECONDS, prepare)
    timer.daemon = True
    timer.start()
    try:
        yield
    finally:
        timer.cancel()


def _submit_attempt(plan: _PreparedModel, attempt: _ModelAttempt) -> None:
    """One submission boundary for both chat and workflow profiles."""
    from nullion.agent_turn.early_answer import ReadTogether, early_answer, early_reply, take_back_reply
    from nullion.agent_turn.early_search import plan_reader
    from nullion.agent_turn.link_lookup import WrittenNames, lookup_fields
    from nullion.agent_turn.own_page_lookup import wanted as wants_own_pages
    from nullion.agent_turn.writer import may_show_early, may_show_reply_early
    from nullion.model_clients import follow_tool_arguments, model_prompt_context, model_silence_limit
    from nullion.research_budget import call_model
    from nullion.preferences import build_presentation_prompt, load_preferences
    from nullion.agent_turn.limits import _agent_model_timeout_seconds
    from nullion.agent_turn.telemetry import _add_model_clock

    turn, provider = plan.turn, plan.provider

    preferences = load_preferences()
    clock = "Request started UTC: " + (turn.state.get("request_started_utc") or datetime.now(UTC).isoformat())

    from nullion.research_recording import record, snapshot_exchange

    exchanges = []
    budget = current_budget()  # The first step of a request has it before `turn` does.
    take_back_reply(provider, budget)  # Another step follows, so the words of the one before were not the answer.
    shows_early = (provider.progress is not None and attempt.phase == "final_answer"
                   and _only_answers(plan, attempt.options.get("tools")) and may_show_early(turn, plan.writer, plan.source.scope))
    reader = early_answer(turn, provider, plan.writer.tool["name"]) if shows_early else None
    planning = plan_reader(turn, attempt) if reader is None else None
    if (reader is None and plan.writer.tool is None and provider.progress is not None
            and may_show_reply_early(turn, plan.prompt, attempt.options, budget)):
        reader = early_reply(turn, provider, budget)
    # The names in a list are looked up while the rest of it is written, only when the plan wants a link for each or a
    # search engine stopped before its results could be opened.
    named = WrittenNames(plan.writer.tool["name"], lambda name: attempt.preferred_links and attempt.preferred_links.add_name(name)) if (
        plan.writer.tool is not None and plan.writer.itemized and plan.writer.item_links
        and (lookup_fields(turn.checkpoint.outcomes) or wants_own_pages(turn))) else None
    readers = [one for one in (reader, planning, named) if one is not None]
    followed = ReadTogether(*readers) if len(readers) > 1 else next(iter(readers), None)
    # A step that can only answer has its own short instructions and tools, so it does not
    # share the start. The answer form beside other tools joins the list like any tool.
    offered = {tool["name"] for tool in attempt.options.get("tools") or ()}
    working = plan.writer.tool is None or not (
        plan.writer.tool["name"] in offered and offered <= {plan.writer.tool["name"], INSPECT_TOOL})

    def send(**options):
        with model_prompt_context(
            turn.state.get("principal_id"),
            workspace=turn.state.get("workspace_id"),
            profile=attempt.profile,
            completed_history=turn.state.get("completed_history", ()),
            request_start=budget.request_start if working and budget is not None else None,
        ), follow_tool_arguments(followed):
            publication = _publication_request(plan, attempt, options, early=shows_early)
            if reader is not None and publication:
                reader.preview = publication.preview
            payload = dict(publication.options) if publication else options
            form = plan.writer.tool["name"] if publication else None
            attempt.next_steps = None
            if wanted := _wants_next_steps(plan, attempt, publication, preferences):
                payload = ask_for_next_steps(payload, form)
            # Apply once after the writer chooses its instructions. Keep the
            # changing clock behind the reusable prefix, even on compact calls.
            payload["system"] = str(payload.get("system") or "") + "\n\n" + build_presentation_prompt(preferences)
            _add_model_clock(payload, clock)
            attempt.options = {**attempt.options, "messages": payload["messages"]}
            turn.usage["model_input_chars"] = (
                turn.usage.get("model_input_chars", 0) + _message_payload_shape(payload["messages"])["text_chars"]
            )
            # Record the final schemas including the writer’s evidence IDs.
            attempt.tools = payload.get("tools") or ()
            client, silence = provider.client, None
            closed_form = (publication and plan.writer.itemized
                           and [tool.get("name") for tool in attempt.tools] == ["present_research_answer"])
            if closed_form and not attempt.planning_lookup:
                from nullion.agent_turn.link_lookup import start_lookup

                # The model can only answer now, in any phase, so the lookup costs no extra wait.
                start_lookup(plan, attempt)
                # Collection is closed and every citation is checked afterward.
                # Filling this form needs selection, not open-ended reasoning,
                # which can use up the whole writing window.
                from nullion.workflow_reasoning import answer_writing_client

                last_chance = attempt.phase == "final_answer"
                client = answer_writing_client(client, last_chance=last_chance)
                if last_chance and isinstance(payload.get("timeout"), (int, float)):
                    limit = _agent_model_timeout_seconds(getattr(client, "reasoning_effort", None))
                    if getattr(client, "ends_when_silent", False):
                        # A long list can take more than this to write. Only a call that sends nothing is stuck.
                        silence = limit
                    else:
                        payload["timeout"] = min(payload["timeout"], limit)
            if attempt.writing_limit is not None:
                # What this step would get as its whole time only counts while nothing arrives.
                silence = min(attempt.timeout, silence or attempt.timeout)
            with _page_reader_ready_for_plan(turn, attempt), model_silence_limit(silence):
                response = client.create(**payload)
            if snapshot := snapshot_exchange(turn, payload, response):
                exchanges.append(snapshot)
            if publication is None:
                return response
            if wanted:
                response, attempt.next_steps = take_next_steps(response, form, attempt.evidence.metrics)
            return publication.decode(response)

    if attempt.writing_limit is not None:
        attempt.options = {**attempt.options, "timeout": attempt.writing_limit}
    turn.usage["model_calls"] = turn.usage.get("model_calls", 0) + 1
    provider.calls += 1
    attempt.started = time.perf_counter()
    try:
        response = call_model(
            send,
            attempt.options,
            cancellation_checker=turn.state.get("cancellation_checker"),
            production=bool(plan.prompt.production),
            time_limit=attempt.timeout if attempt.writing_limit is None else attempt.writing_limit,
            # The final step says from its start that the answer is being written. Not every connection
            # can tell when the first words arrive, so a long wait doesn't change that.
            on_slow_wait=(lambda: _report_model_wait(turn, provider))
            if provider.progress is not None and attempt.phase != "final_answer" else None,
        )
    except BaseException:
        if (budget := current_budget()) is not None:
            budget.record_stage(_model_stage(attempt), time.perf_counter() - attempt.started)
        if attempt.preferred_links is not None:
            attempt.preferred_links.close()
            attempt.preferred_links = None
        raise
    finally:
        if planning is not None:
            planning.close()
        if named is not None:
            named.close()
        if reader is not None:
            # Also ends the display of a call that nobody waits for anymore.
            reader.close()
            if plan.writer.tool is None:
                logger.info("A reply was shown while it was written: %d characters, %s", len(reader.shown), reader.stopped)
            else:
                attempt.evidence.metrics.update(early_chars=len(reader.shown), early_stop=reader.stopped)
                record(turn.state, "shown_early", results=turn.results, iteration=turn.iterations, text=reader.shown, stop=reader.stopped)
        for snapshot in exchanges:
            record(turn.state, "exchange", results=turn.results, snapshot=snapshot,
                   iteration=turn.iterations, phase=attempt.phase)
    if not isinstance(response, dict):
        raise TypeError("Model client returned an invalid response schema")
    attempt.response = response
    if any(isinstance(block, Mapping) and block.get("type") == "tool_use" for block in response.get("content") or ()):
        take_back_reply(provider, budget)


def _requires_workflow_profile(plan: _PreparedModel, attempt: _ModelAttempt) -> bool:
    """A truncated chat response can be replayed only before any tool executes."""
    completion = attempt.response.get("completion")
    return (
        plan.turn.compact_listing is None
        and not plan.turn.verified_delivery
        and not attempt.publish_items
        and not plan.writer.itemized
        and plan.provider.workflow is not None
        and plan.provider.client is not plan.provider.workflow
        and isinstance(completion, Mapping)
        and completion.get("status") == "incomplete"
        and completion.get("reason") == "max_output_tokens"
    )
