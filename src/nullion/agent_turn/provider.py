"""Submit a prepared request with its provider timeout and retry policy."""

from __future__ import annotations

import json
import logging
import time
from datetime import UTC, datetime
from typing import Mapping
from uuid import uuid4

from nullion.agent_turn.policy import (
    _completion_review_original_request,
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
from nullion.agent_turn.telemetry import _message_payload_shape
from nullion.model_clients import is_model_timeout_error
from nullion.prompt_injection import (
    UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END,
    UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START,
)
from nullion.redaction import redact_value
from nullion.source_selection import pending_source_resolution, pending_source_selection
from nullion.tools import normalize_tool_status

logger = logging.getLogger(__name__)


def _create_scoped_response(
    prepared: _PreparedModel,
    attempt: _ModelAttempt,
    submit_provider,
    options,
    *,
    suggestions,
):
    turn = prepared.turn
    writer = prepared.writer
    indexed = attempt.evidence
    if writer.tool is None or not any(tool["name"] == writer.tool["name"] for tool in options.get("tools", ())):
        return submit_provider(**options)
    from nullion.llama_research_writer import write_cited_sections, write_research

    if writer.cited_scope and indexed.displayed:
        facts, source_ids, source_urls = writer.cited_scope
        refs = [
            key
            for key, row in (indexed.catalog or {}).items()
            if row["kind"] == "source_link" and row["url"] in source_urls
        ]
        if not source_ids or len(refs) == len(source_urls):
            return write_cited_sections(
                submit_provider,
                options,
                writer.tool,
                passages=indexed.displayed,
                source_ref=(source_ids, refs) if source_ids else None,
                outcomes=facts,
                batch=len(source_urls) > 1,
                diagnostics=indexed.metrics,
            )

    candidates = indexed.candidates if indexed.compact else {}
    return write_research(
        submit_provider,
        options,
        writer.tool,
        outcomes=turn.checkpoint.outcomes,
        diagnostics=indexed.metrics,
        candidates=candidates,
        suggestions=suggestions and not _state_is_scheduled_task_run(turn.state),
        retry_assignments=attempt.retry_assignments,
        opened_refs=indexed.publication.opened_refs if indexed.compact and indexed.publication else (),
        search_plan_only=attempt.planning_lookup and not attempt.review_alternatives,
        review_captured_alternatives=attempt.review_alternatives,
    )


def _report_model_wait(turn: _ModelRequest, provider: _ModelProvider):
    if provider.progress is None or _agent_turn_was_cancelled(turn.state):
        return
    try:
        provider.progress({"id": "phase-waiting-model", "label": "Waiting for the model", "status": "running"})
    except Exception:
        logger.debug("Model wait progress callback failed", exc_info=True)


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


def _compact_timed_out_request(
    prepared: _PreparedModel,
    attempt: _ModelAttempt,
    timeout_attempts,
    timeout_attempt_limit,
) -> bool:
    turn = prepared.turn
    prompt = prepared.prompt
    writer = prepared.writer
    provider = prepared.provider
    from nullion.request_outcomes import captured_research_sections

    if (
        timeout_attempts == 1
        and timeout_attempt_limit > 1
        and attempt.phase == "research"
        and writer.tool is not None
        and not _state_is_scheduled_task_run(turn.state)
        and not turn.state.get("is_request_recovery")
        and not turn.state.get("retained_context_expected")
        and not _source_reference_media_blocks(turn.state)
        and not pending_source_selection(turn.results)
        and not pending_source_resolution(turn.results)
    ):
        from nullion.request_outcomes import research_recovery_documents

        original_request = _completion_review_original_request(turn.state)
        retry_article = writer.sections or captured_research_sections(
            original_request, turn.results, turn.budget.source_completed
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


def _submit_attempt(plan: _PreparedModel, attempt: _ModelAttempt) -> None:
    """One submission boundary for both chat and workflow profiles."""
    from nullion.model_clients import model_prompt_context
    from nullion.research_budget import call_model
    from nullion.preferences import build_presentation_prompt, load_preferences
    from nullion.agent_turn.telemetry import _add_model_clock

    turn, provider = plan.turn, plan.provider

    preferences = load_preferences()
    clock = "Request started UTC: " + (turn.state.get("request_started_utc") or datetime.now(UTC).isoformat())

    from nullion.research_recording import record, snapshot_exchange

    exchanges = []

    def submit_provider(**payload):
        # Apply once after the writer chooses its instructions. Keep the
        # changing clock behind the reusable prefix, even on compact calls.
        payload["system"] = str(payload.get("system") or "") + "\n\n" + build_presentation_prompt(preferences)
        _add_model_clock(payload, clock)
        attempt.options = {**attempt.options, "messages": payload["messages"]}
        turn.usage["model_input_chars"] = (
            turn.usage.get("model_input_chars", 0) + _message_payload_shape(payload["messages"])["text_chars"]
        )
        # The writer can narrow the tools. Record only the schema actually sent.
        attempt.tools = payload.get("tools") or ()
        response = provider.client.create(**payload)
        if snapshot := snapshot_exchange(turn, payload, response):
            exchanges.append(snapshot)
        return response

    def send(**options):
        with model_prompt_context(
            turn.state.get("principal_id"),
            workspace=turn.state.get("workspace_id"),
            profile=attempt.profile,
            completed_history=turn.state.get("completed_history", ()),
        ):
            return _create_scoped_response(
                plan, attempt, submit_provider, options, suggestions=preferences.proactive_suggestions
            )

    turn.usage["model_calls"] = turn.usage.get("model_calls", 0) + 1
    provider.calls += 1
    attempt.started = time.perf_counter()
    try:
        response = call_model(
            send,
            attempt.options,
            cancellation_checker=turn.state.get("cancellation_checker"),
            production=bool(plan.prompt.production),
            time_limit=attempt.timeout,
            on_slow_wait=(lambda: _report_model_wait(turn, provider)) if provider.progress is not None else None,
        )
    finally:
        for snapshot in exchanges:
            record(turn.state, "exchange", results=turn.results, snapshot=snapshot,
                   iteration=turn.iterations, phase=attempt.phase)
    if not isinstance(response, dict):
        raise TypeError("Model client returned an invalid response schema")
    attempt.response = response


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
