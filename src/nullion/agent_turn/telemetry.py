"""Measure model and tool work without reporting private content."""

from __future__ import annotations

import ast
import asyncio
import builtins
import hashlib
import inspect
import json
import logging
import math
import re
import time
from collections import Counter
from datetime import UTC, datetime
from typing import Any, Mapping
from urllib.parse import urlparse
from uuid import uuid4

from nullion.agent_turn.policy import _tool_invocation_signature
from nullion.agent_turn.request import _ModelAttempt, _PreparedModel
from nullion.latency_phases import threshold_ms as _latency_threshold_ms
from nullion.research_budget import current_budget
from nullion.tools import ToolInvocation, ToolResult, normalize_tool_status

logger = logging.getLogger(__name__)


def _model_stage(attempt: _ModelAttempt, *, published: bool = False) -> str:
    """Name the stage a model call belongs to. A failed call still counts in its own stage."""
    if published or attempt.phase in ("writing", "final_answer"):
        return "writing"
    return "review" if attempt.phase == "research" else "planning"


def _notify_long_running_tool_loop(
    deliver_fn: Any,
    *,
    conversation_id: str,
    tool_results: list[ToolResult],
    scheduled_task_name: object = None,
    owner_loop: Any = None,
    timeout_seconds: float = 2.0,
) -> None:
    if deliver_fn is None or not tool_results:
        return
    last = tool_results[-1]
    try:
        from nullion.artifacts import literal_attachment_text
        from nullion.chat_text import UserMessage, render_user_message

        task_name = " ".join(scheduled_task_name.split())[:180] if isinstance(scheduled_task_name, str) else ""
        subject = (
            f"the scheduled task {literal_attachment_text(task_name)}" if task_name else "this longer request"
        )
        count = len(tool_results)
        steps = "step" if count == 1 else "steps"
        result = deliver_fn(
            conversation_id,
            render_user_message(
                UserMessage(
                    kind="doctor",
                    summary=(f"Doctor is watching {subject}. It’s still active after {count} tool {steps}."),
                )
            ),
            kind="doctor_progress",
            tool_count=count,
            last_tool=last.tool_name,
            last_status=last.status,
        )
        if inspect.isawaitable(result):

            async def deliver_notice():
                return await result

            try:
                current_loop = asyncio.get_running_loop()
            except RuntimeError:
                current_loop = None
            loop = owner_loop or current_loop
            if loop is None or loop.is_closed():
                close = getattr(result, "close", None)
                if callable(close):
                    close()
                return
            if loop is current_loop:
                task = loop.create_task(deliver_notice())
                task.add_done_callback(lambda done: done.exception() if not done.cancelled() else None)
            else:
                future = asyncio.run_coroutine_threadsafe(deliver_notice(), loop)
                try:
                    future.result(timeout=timeout_seconds)
                except TimeoutError:
                    future.cancel()
                    raise
    except Exception:
        logger.debug("Could not deliver long-running tool-loop notice", exc_info=True)


def _tool_output_shape(output: object) -> dict[str, object]:
    if isinstance(output, dict):
        return {
            "type": "dict",
            "keys": sorted(str(key) for key in output.keys())[:40],
            "key_count": len(output),
        }
    if isinstance(output, list):
        return {"type": "list", "count": len(output)}
    if isinstance(output, str):
        return {"type": "str", "chars": len(output)}
    if output is None:
        return {"type": "none"}
    return {"type": type(output).__name__}


def _tool_source_domain(output: object) -> str | None:
    if not isinstance(output, dict):
        return None
    for key in ("source_url", "url", "geocoding_source_url", "forecast_source_url"):
        value = output.get(key)
        if isinstance(value, str) and value.strip():
            try:
                host = urlparse(value).hostname
            except ValueError:
                continue
            if host:
                return host
    source = output.get("source")
    if isinstance(source, dict):
        return _tool_source_domain(source)
    return None


def _message_payload_shape(messages: list[dict[str, Any]]) -> dict[str, int]:
    text_chars = 0
    block_count = 0
    for message in messages:
        content = message.get("content") if isinstance(message, dict) else None
        if isinstance(content, str):
            text_chars += len(content)
            block_count += 1
            continue
        if not isinstance(content, list):
            continue
        block_count += len(content)
        for block in content:
            if isinstance(block, dict):
                text = block.get("text")
                if isinstance(text, str):
                    text_chars += len(text)
                tool_input = block.get("input")
                if isinstance(tool_input, dict):
                    try:
                        text_chars += len(json.dumps(tool_input, ensure_ascii=False, sort_keys=True))
                    except (TypeError, ValueError):
                        text_chars += len(str(tool_input))
                nested = block.get("content")
                if isinstance(nested, list):
                    for nested_block in nested:
                        if isinstance(nested_block, dict) and isinstance(nested_block.get("text"), str):
                            text_chars += len(nested_block["text"])
            elif isinstance(block, str):
                text_chars += len(block)
    return {"message_count": len(messages), "content_block_count": block_count, "text_chars": text_chars}


def _safe_prompt_section_label(role: str, text: str, index: int) -> str:
    if role != "system":
        return role or f"message_{index}"
    first_line = str(text or "").strip().splitlines()[0][:160] if str(text or "").strip() else ""
    known_prefixes = (
        ("You are Nullion", "capability_inventory"),
        ("Runtime configuration", "runtime_config"),
        ("Configured workspace connections", "workspace_connections"),
        ("Enabled skill packs", "skill_packs"),
        ("Skill access policy", "skill_access_policy"),
        ("Web delivery contract", "delivery_contract"),
        ("Chat delivery contract", "delivery_contract"),
        ("Known user memory", "memory_context"),
        ("Trackers, scheduled jobs and reminders", "known_items"),
        ("Builder route hints", "builder_route_hints"),
        ("Recent tool context", "recent_tool_context"),
        ("Workspace", "workspace_context"),
    )
    for prefix, label in known_prefixes:
        if first_line.startswith(prefix):
            return label
    return f"system_{index}"


def _message_payload_breakdown(messages: list[dict[str, Any]], *, limit: int = 8) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for index, message in enumerate(messages):
        if not isinstance(message, dict):
            continue
        role = str(message.get("role") or "")
        content = message.get("content")
        chars = 0
        blocks = 0
        label_text = ""
        if isinstance(content, str):
            chars = len(content)
            blocks = 1
            label_text = content
        elif isinstance(content, list):
            blocks = len(content)
            label_parts: list[str] = []
            for block in content:
                if isinstance(block, dict):
                    text = block.get("text")
                    if isinstance(text, str):
                        chars += len(text)
                        if not label_parts:
                            label_parts.append(text)
                    tool_input = block.get("input")
                    if isinstance(tool_input, dict):
                        try:
                            chars += len(json.dumps(tool_input, ensure_ascii=False, sort_keys=True))
                        except (TypeError, ValueError):
                            chars += len(str(tool_input))
                        if not label_parts:
                            label_parts.append(str(block.get("name") or "tool_use"))
                    nested = block.get("content")
                    if isinstance(nested, list):
                        for nested_block in nested:
                            if isinstance(nested_block, dict) and isinstance(nested_block.get("text"), str):
                                nested_text = nested_block["text"]
                                chars += len(nested_text)
                                if not label_parts:
                                    label_parts.append(nested_text)
                elif isinstance(block, str):
                    chars += len(block)
                    if not label_parts:
                        label_parts.append(block)
            label_text = "\n".join(label_parts)
        if chars <= 0:
            continue
        rows.append(
            {
                "index": index,
                "role": role,
                "label": _safe_prompt_section_label(role, label_text, index),
                "text_chars": chars,
                "content_block_count": blocks,
            }
        )
    rows.sort(key=lambda row: int(row.get("text_chars") or 0), reverse=True)
    return rows[: max(0, int(limit))]


def _add_model_clock(options, clock):
    messages = options["messages"]
    end = next((i for i, row in enumerate(messages) if row.get("role") != "system"), len(messages))
    if end:
        options["messages"] = [
            *messages[:end],
            {"role": "system", "content": [{"type": "text", "text": clock}]},
            *messages[end:],
        ]
    else:
        options["system"] += "\n" + clock


def _tool_component_timings(result):
    if getattr(result, "tool_name", None) != "weather_forecast":
        return {}
    requirements = getattr(result, "response_requirements", None) or {}
    values = requirements.get("_timings_ms") or {}
    if not isinstance(values, dict):
        return {}
    safe = {
        phase: ms
        for phase in ("location", "forecast")
        if type(ms := values.get(phase)) in (int, float) and 0 <= ms < math.inf
    }
    failed = requirements.get("_failed_phase")
    return {
        **({"component_ms": safe} if safe else {}),
        **({"failed_component": failed} if failed in ("location", "forecast") else {}),
    }


def _failure_metrics(result: ToolResult) -> dict[str, object]:
    """Persist native categories and counts, never arbitrary provider errors or rejected input."""
    from nullion.agent_turn.policy import _INTENTIONAL_POLICY_GUARD_FAILURE_REASONS
    from nullion.tool_repair_contract import tool_repair_kind

    if normalize_tool_status(result.status) == "completed":
        return {}
    output = result.output if isinstance(result.output, Mapping) else {}
    reason = output.get("reason")
    known = _INTENTIONAL_POLICY_GUARD_FAILURE_REASONS | {
        "invalid_tool_arguments",
        "invalid_output_paths",
        "tool_precondition_unmet",
        "source_timeout",
        "source_not_ready",
        "source_error",
        "outside_supplied_sources",
        "request_plan_conflict",
        "approval_required",
        "unknown_tool",
        "inventory_changed",
        "tool_requires_structured_turn_scope",
    }
    row = {
        "failure_reason": reason if isinstance(reason, str) and reason in known else "other",
        "recovery_kind": tool_repair_kind(result),
    }
    if "validation" in output:
        row["validation_count"] = (
            len(output["validation"]) if isinstance(output["validation"], (dict, list)) else 1
        )
    return row


# What Python itself says about these errors names types, names and syntax, apart from the quoted parts.
_PYTHON_ERRORS = frozenset({
    "program_check", "AttributeError", "ImportError", "IndentationError", "NameError", "NotImplementedError",
    "SyntaxError", "TypeError", "UnboundLocalError", "ZeroDivisionError",
})


_TYPE_NAMES = frozenset(name for name, value in vars(builtins).items() if isinstance(value, type)) | {"NoneType"}
_QUOTED = re.compile(r"""'[^']*'|"[^"]*"|`[^`]*`""")


def _raises_errors(code: object) -> bool:
    try:
        return any(isinstance(node, (ast.Raise, ast.Assert)) for node in ast.walk(ast.parse(code)))
    except (SyntaxError, TypeError, ValueError):
        # A program that can't be parsed never ran, so the error is Python's own.
        return False


def _program_error(error: object, code: object) -> dict[str, Any]:
    """Why a program failed, without its values: the kind, the place and Python's own words with quoted parts left out."""
    if not isinstance(error, Mapping):
        return {}
    kind = error.get("kind")
    frames = error.get("frames") or ()
    row = {
        "kind": kind,
        "type": error.get("error_type"),
        "line": frames[-1].get("line") if frames else None,
        "executed": error.get("program_executed") is not False,
        "corrections_left": error.get("remaining_corrections"),
    }
    lines = str(error.get("message") or "").strip().splitlines()
    # A program can raise any of these errors itself, with a text of its own.
    if lines and kind in _PYTHON_ERRORS and not _raises_errors(code):
        text = _QUOTED.sub(lambda part: part[0] if part[0][1:-1] in _TYPE_NAMES else "[…]", lines[-1])
        # A quote without its end may still open a value.
        known = _QUOTED.sub(lambda part: "\0" * len(part[0]), text)
        cut = min((at for mark in "'\"`" if (at := known.find(mark)) >= 0), default=len(text))
        row["message"] = re.sub(r"\d+", "#", text[:cut])[:200]
    return {"error": {key: value for key, value in row.items() if value is not None}}


def record_program_timing(state: Mapping[str, Any], result: ToolResult, arguments: object, *, duration_ms: float) -> None:
    """Say what one program step did, by kind and size. Its code and its values stay out."""
    from nullion.latency_tracing import keeps_detailed_records

    store = state.get("runtime_store")
    add_conversation_event = getattr(store, "add_conversation_event", None)
    if not callable(add_conversation_event) or not keeps_detailed_records():
        return
    try:
        output = result.output
        code = arguments.get("code") if isinstance(arguments, Mapping) else None
        value = output.get("value")
        metadata = state.get("invocation_metadata") or {}
        earlier = [row for row in state.get("tool_results") or () if row.tool_name == result.tool_name]
        codes = [(metadata.get(row.invocation_id, {}).get("arguments") or {}).get("code") for row in earlier]
        add_conversation_event(
            {
                "event_id": f"program-timing:{result.invocation_id}",
                "conversation_id": state.get("conversation_id"),
                "event_type": "conversation.tool_timing",
                "execution_id": state.get("cleanup_scope"),
                "created_at": datetime.now(UTC).isoformat(),
                "iteration": int(state.get("iterations") or 0),
                "invocation_id": result.invocation_id,
                "tool_name": result.tool_name,
                "status": result.status,
                "duration_ms": round(duration_ms, 1),
                "artifact_count": 0,
                "program": {
                    "reason": output.get("reason"),
                    "code_chars": len(code) if isinstance(code, str) else 0,
                    "calls": dict(Counter(row["tool_name"] for row in output.get("operations") or ())),
                    "value_kind": type(value).__name__,
                    "value_chars": len(json.dumps(value, ensure_ascii=False, default=str)),
                    "output_chars": len(json.dumps(output, ensure_ascii=False, default=str)),
                    "same_code_as_before": code is not None and code in codes,
                    "same_value_as_before": value not in (None, "", [], {})
                    and any((row.output or {}).get("value") == value for row in earlier),
                    **_program_error(output.get("execution_error"), code),
                },
            }
        )
    except Exception:
        logger.debug("Program timing event recording failed", exc_info=True)


def _record_agent_tool_timing(
    runtime_store: object,
    *,
    conversation_id: str,
    iteration: int,
    invocation: ToolInvocation,
    result: ToolResult,
    duration_ms: float,
    artifact_count: int,
    execution_id: str | None = None,
    stage: str | None = None,
    look: Mapping[str, int] | None = None,
) -> None:
    if (budget := current_budget()) is not None:
        reading = invocation.tool_name in budget.source_names
        budget.record_stage(stage or ("reading" if reading else "other_tools"), duration_ms / 1000)
    from nullion.latency_tracing import keeps_detailed_records

    add_conversation_event = getattr(runtime_store, "add_conversation_event", None)
    if not callable(add_conversation_event) or not keeps_detailed_records():
        return
    output = getattr(result, "output", None)

    from nullion.turn_performance import BROWSER_METRICS

    reused = (getattr(result, "response_requirements", None) or {}).get("_native_reused_observation")
    performance = output.get("performance") if isinstance(output, Mapping) and not reused else None
    performance = (
        {
            key: value
            for key, value in performance.items()
            if key in BROWSER_METRICS and type(value) in {int, float} and 0 <= value < float("inf")
        }
        if isinstance(performance, Mapping)
        else {}
    )
    recovery = output.get("browser_session_recovery") if isinstance(output, Mapping) else None
    diagnostics = {"look": dict(look)} if look else {}
    if invocation.tool_name == "web_search" and isinstance(output, Mapping):
        from nullion.public_search_batch import query_diagnostics

        if failures := query_diagnostics(output):
            diagnostics["search_query_failures"] = failures
        count = output.get("result_count")
        if type(count) is int and count >= 0:
            diagnostics["search_result_count"] = count
        elif isinstance(output.get("results"), list):
            diagnostics["search_result_count"] = len(output["results"])
    if invocation.tool_name == "browser_read_pages" and isinstance(output, Mapping):
        if driver := output.get("browser_read_driver"):
            diagnostics["browser_read_driver"] = driver
        if phase := output.get("browser_read_failure_phase"):
            diagnostics["browser_read_failure_phase"] = phase
        if listing_extractions := output.get("browser_listing_extractions"):
            diagnostics["browser_listing_extractions"] = listing_extractions
        native_timings = (result.response_requirements or {}).get("_native_page_timings") or {}
        page_timings = [
            {
                "index": index,
                "status": page.get("status"),
                **{
                    name: timing[name]
                    for name in ("startup_ms", "attach_ms", "queue_ms", "navigation_ms", "read_ms", "detail_ms")
                    if type(timing.get(name)) is int
                },
            }
            for index, page in enumerate(output.get("pages") or ())
            if isinstance(page, Mapping) and isinstance(timing := native_timings.get(str(index)), Mapping)
        ]
        if page_timings:
            diagnostics["browser_page_timings"] = page_timings
        for key in ("completed_pages", "requested_pages", "reused_pages"):
            if type(output.get(key)) is int:
                diagnostics[key] = output[key]
    if invocation.tool_name == "request_tool_scope" and isinstance(output, Mapping):
        errors = output.get("outcome_validation_errors")
        if isinstance(errors, list) and errors:
            diagnostics["outcome_rejection_count"] = len(errors)
            diagnostics["outcome_rejection_types"] = [
                name[:60] for row in errors
                if isinstance(row, Mapping) and isinstance(name := row.get("error_type"), str) and name.isidentifier()
            ]
            if refusals := (result.response_requirements or {}).get("_goal_refusals"):
                diagnostics["outcome_refusals"] = list(refusals)[:16]
        elif output.get("outcome_validation_error"):
            diagnostics["outcome_rejection_count"] = 1
        if updates := (result.response_requirements or {}).get("_goal_updates"):
            diagnostics["outcome_updates"] = list(updates)[:16]
        if reason := (result.response_requirements or {}).get("_planned_reads_skipped"):
            diagnostics["planned_reads_skipped"] = reason
        if repairs := (result.response_requirements or {}).get("_plan_repairs"):
            diagnostics["plan_repairs"] = [str(note)[:60] for note in repairs][:20]
        field_decisions = (result.response_requirements or {}).get("_outcome_field_decisions")
        if isinstance(field_decisions, Mapping):
            diagnostics["outcome_field_decisions"] = {
                key: value
                for key, value in field_decisions.items()
                if key
                in {
                    "optional",
                    "retained",
                    "primary",
                    "date_window",
                    "eligibility",
                    "no_context",
                    "label",
                    "whole_request",
                    "detail_excerpt",
                    "context_excerpt",
                    "narrowed_list_conditions_gone",
                    "missing_excerpt",
                    "research_context",
                    "unmatched_excerpt",
                }
                and type(value) is int
                and value > 0
            }
            counts = {
                key: value
                for key, value in field_decisions.items()
                if key in ("count_default", "count_quoted", "count_mismatch") and type(value) is int and value > 0
            }
            if counts:
                diagnostics["outcome_count_decisions"] = counts
    try:
        add_conversation_event(
            {
                "event_id": f"tool-timing:{conversation_id}:{iteration}:{invocation.tool_name}:{uuid4().hex}",
                "conversation_id": conversation_id,
                "event_type": "conversation.tool_timing",
                "execution_id": execution_id,
                "created_at": datetime.now(UTC).isoformat(),
                "iteration": iteration,
                "invocation_id": invocation.invocation_id,
                "tool_name": invocation.tool_name,
                "status": result.status,
                "duration_ms": round(duration_ms, 1),
                "argument_keys": sorted(str(key) for key in invocation.arguments.keys())[:40],
                "argument_fingerprint": hashlib.sha256(
                    _tool_invocation_signature(
                        tool_name=invocation.tool_name, tool_input=invocation.arguments
                    ).encode()
                ).hexdigest(),
                "output_shape": _tool_output_shape(output),
                "source_domain": _tool_source_domain(output),
                "artifact_count": artifact_count,
                **_tool_component_timings(result),
                **diagnostics,
                **({"performance": performance} if performance else {}),
                **(
                    {"browser_session_preserved": recovery.get("shared_session_preserved") is True}
                    if isinstance(recovery, Mapping)
                    else {}
                ),
                **_failure_metrics(result),
            }
        )
    except Exception:
        logger.debug("Tool timing event recording failed", exc_info=True)


def _record_model_timing(
    prepared: _PreparedModel,
    attempt: _ModelAttempt,
    response,
):
    # Each provider response owns its duration, wire profile and usage,
    # even when truncation promotes the turn to the workflow profile.
    turn = prepared.turn
    source = prepared.source
    prompt = prepared.prompt
    writer = prepared.writer
    provider = prepared.provider
    indexed = attempt.evidence
    from nullion.retained_work_context import model_evidence_chars

    model_duration_ms = (time.perf_counter() - attempt.started) * 1000
    logger.info(
        "agent model timing conversation_id=%s iteration=%s tools=%s duration_ms=%.1f stop_reason=%s",
        turn.state.get("conversation_id"),
        turn.iterations,
        len(attempt.tools),
        model_duration_ms,
        response.get("stop_reason"),
    )
    sent_messages = attempt.options["messages"]
    message_shape = _message_payload_shape(sent_messages)
    context_breakdown = _message_payload_breakdown(sent_messages)
    evidence_sizing = {}
    if indexed.compact:
        evidence_sizing = {
            "compact_research_handoff": True,
            "evidence_context_chars": model_evidence_chars(sent_messages, context_start=0),
        }
    elif source.evidence_budget is not None and prompt.options.get("messages") is source.messages:
        evidence_sizing = {
            "evidence_budget_chars": source.evidence_budget,
            "evidence_context_chars": model_evidence_chars(sent_messages, context_start=source.evidence_start),
        }
    if indexed.skip is not None:
        evidence_sizing["compact_research_handoff_skip"] = indexed.skip
    if indexed.metrics:
        evidence_sizing["compact_research_projection"] = indexed.metrics
    if model_duration_ms >= _latency_threshold_ms("NULLION_SLOW_MODEL_LOG_MS", 5000.0) or message_shape[
        "text_chars"
    ] >= _latency_threshold_ms("NULLION_LARGE_CONTEXT_LOG_CHARS", 20_000.0):
        logger.warning(
            "agent slow model conversation_id=%s iteration=%s tools=%s duration_ms=%.1f stop_reason=%s messages=%s blocks=%s text_chars=%s streaming=%s",
            turn.state.get("conversation_id"),
            turn.iterations,
            len(attempt.tools),
            model_duration_ms,
            response.get("stop_reason"),
            message_shape["message_count"],
            message_shape["content_block_count"],
            message_shape["text_chars"],
            attempt.options.get("text_delta_callback") is not None,
        )
    runtime_store = turn.state.get("runtime_store")
    from nullion.request_outcomes import research_publication_sizes
    from nullion.turn_performance import response_usage as reported_usage, total_tokens

    response_usage = reported_usage(response)
    publication_sizes = research_publication_sizes(response.get("content")) if writer.tool is not None else {}
    if (budget := current_budget()) is not None:
        budget.record_stage(_model_stage(attempt, published=bool(publication_sizes)), model_duration_ms / 1000, total_tokens(response_usage) or 0)
    first_output = response.get("time_to_first_output_ms")
    from nullion.latency_tracing import keeps_detailed_records

    add_conversation_event = getattr(runtime_store, "add_conversation_event", None)
    if callable(add_conversation_event) and keeps_detailed_records():
        try:
            add_conversation_event(
                {
                    "event_id": f"model-timing:{turn.state.get('conversation_id') or ''}:{turn.iterations}:{uuid4().hex}",
                    "conversation_id": str(turn.state.get("conversation_id") or ""),
                    "event_type": "conversation.model_timing",
                    **({"wire_profile": dict(attempt.profile)} if attempt.profile else {}),
                    "created_at": datetime.now(UTC).isoformat(),
                    "iteration": turn.iterations,
                    "model_attempt": provider.calls,
                    "tool_count": len(attempt.tools),
                    "tool_names": sorted(
                        {
                            str(tool.get("name"))
                            for tool in attempt.tools
                            if isinstance(tool, dict) and tool.get("name")
                        }
                    ),
                    "research_phase": attempt.phase,
                    **(
                        {"scheduled_artifact_handoff_reason": turn.scheduled_recovery["reason"]}
                        if turn.scheduled_recovery
                        else {}
                    ),
                    "execution_id": turn.state.get("cleanup_scope"),
                    "message_count": message_shape["message_count"],
                    "content_block_count": message_shape["content_block_count"],
                    "text_chars": message_shape["text_chars"],
                    "context_breakdown": context_breakdown,
                    "tool_definition_chars": {
                        tool["name"]: len(json.dumps(tool, ensure_ascii=False, separators=(",", ":"), default=str))
                        for tool in attempt.tools
                        if isinstance(tool, dict) and tool.get("name")
                    },
                    **evidence_sizing,
                    **({"research_publication_chars": publication_sizes} if publication_sizes else {}),
                    **(
                        {"research_writer": "llamaindex"}
                        if response.get("research_writer") == "llamaindex"
                        else {}
                    ),
                    "streaming_enabled": attempt.options.get("text_delta_callback") is not None,
                    "model_profile": (
                        "configured"
                        if provider.workflow is None
                        else "workflow"
                        if provider.client is provider.workflow
                        else "interactive"
                    ),
                    "fast_profile_truncation_recovered": provider.promoted,
                    "max_output_tokens": attempt.options.get(
                        "max_tokens", getattr(provider.client, "max_tokens", None)
                    ),
                    "duration_ms": round(model_duration_ms, 1),
                    **(
                        {"time_to_first_output_ms": first_output}
                        if type(first_output) in (int, float) and 0 <= first_output <= model_duration_ms
                        else {}
                    ),
                    "stop_reason": response.get("stop_reason"),
                    "usage": {
                        key: value
                        for key, value in response_usage.items()
                        if key
                        in {
                            "input_tokens",
                            "cached_input_tokens",
                            "cache_write_tokens",
                            "output_tokens",
                            "total_tokens",
                            "reasoning_tokens",
                        }
                        and type(value) is int
                        and value >= 0
                    },
                    "completion_recovery_pending": False,
                    "completion_status": (response.get("completion") or {}).get("status")
                    if isinstance(response.get("completion"), Mapping)
                    else None,
                    "completion_reason": (response.get("completion") or {}).get("reason")
                    if isinstance(response.get("completion"), Mapping)
                    else None,
                    "invalid_tool_call_count": sum(
                        1
                        for block in response.get("content", ())
                        if isinstance(block, dict) and isinstance(block.get("input_error"), Mapping)
                    ),
                }
            )
        except Exception:
            logger.debug("Model timing event recording failed", exc_info=True)


def _record_goals(state, checkpoint):
    """How the goals of a request ended, so that a poor answer can be explained later. It holds none of their text."""
    add_event = getattr(state.get("runtime_store"), "add_conversation_event", None)
    if not checkpoint.outcomes or not callable(add_event):
        return
    try:
        add_event({
            "event_type": "conversation.goals",
            "conversation_id": state.get("conversation_id"),
            "turn_id": state.get("turn_id"),
            "execution_id": state.get("cleanup_scope"),
            "created_at": datetime.now(UTC).isoformat(),
            "phase": checkpoint.phase,
            "goals": [{"kind": row["kind"], "status": row["status"], "required": row["required"],
                       "list": bool(row.get("itemized")), "proofs": len(row["evidence"])}
                      for row in checkpoint.outcomes.values()],
        })
    except Exception:
        logger.debug("The goals of a request could not be recorded", exc_info=True)
