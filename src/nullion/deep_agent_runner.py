"""Deep Agents backend for scoped Nullion mini-agent tasks."""

from __future__ import annotations

from nullion.artifacts import matching_task_artifacts, required_task_extension

from nullion.mini_agent_config import _float_env as _float_env
from nullion.runtime_home import integer_setting
from nullion.preferences import current_presentation_prompt
from nullion.research_budget import research_scope

import asyncio
from collections import deque
from contextlib import contextmanager, suppress
from dataclasses import replace
import inspect
import json
import logging
import os
from pathlib import Path
import re
import shutil
from typing import Any, Iterable, NamedTuple
from uuid import uuid4
import zipfile

from nullion.artifacts import (
    artifact_descriptor_for_path,
    artifact_path_for_generated_workspace_file,
    artifact_root_for_principal,
    artifact_locations,
    artifact_paths_from_output_descriptors,
)
from nullion.deep_agent_profiles import (
    deep_agent_skill_files_for_task,
    deep_agent_subagents_for_task,
)
from nullion.langchain_adapters import call_model_create, nullion_client_as_langchain_chat_model, nullion_tools_as_langchain_tools
from nullion.response_sanitizer import is_safe_raw_tool_payload_replacement_reply, sanitize_user_visible_reply
from nullion.response_fulfillment_contract import (
    artifact_media_required_extensions,
    selected_media_paths,
    artifact_paths_from_tool_results,
)
from nullion.run_activity import format_tool_activity_line, should_suppress_tool_activity
from nullion.structured_handoff import column_label, context_records, file_records, tool_records, expected_rows
from nullion.tools import ToolInvocation
from nullion.task_queue import TaskResult
from nullion.execution_outcome import tool_output_failed
from nullion.workspace_storage import unique_workspace_files, workspace_file_roots_for_principal, workspace_storage_roots_for_principal

logger = logging.getLogger(__name__)


def _task_tool_flow_context(config: Any) -> dict[str, Any]:
    from nullion.response_fulfillment_contract import normalize_artifact_media_required_extensions
    metadata = dict(getattr(config.task, "metadata", {}) or {})
    required = metadata.get("required_embedded_media_extensions", metadata.get("embedded_media_artifact_extensions", ()))
    request_context = {key:value for key, value in (
        ("conversation_id",getattr(config.task,"conversation_id",None)),
        ("original_user_message",getattr(config.task,"description",None))) if isinstance(value,str)}
    for key in ("delegated_task_id", "delegated_group_id"):
        metadata.pop(key, None)
    if group_id := getattr(config.task, "group_id", None):
        request_context.update(delegated_task_id=config.task.task_id, delegated_group_id=group_id)
    return {**metadata, **request_context, "browser_session_scope": config.task.task_id,
            "required_embedded_media_extensions": normalize_artifact_media_required_extensions(required)}


class DeepAgentUserInputRequested(RuntimeError):
    def __init__(self, question: str, options: list[str]) -> None:
        super().__init__(question)
        self.question = question
        self.options = options


class DeepAgentStalledLoopError(RuntimeError):
    """Raised when Deep Agent tool execution loops without progress."""


class DeepAgentInnerTimeoutError(RuntimeError):
    """Raised when an operation inside a mini-agent times out before the outer budget."""


class DeepAgentEvidenceFallbackUnavailable(RuntimeError):
    """Raised when tool evidence is insufficient to recover a final answer."""


async def _preserve_inner_timeout(awaitable: Any) -> Any:
    try:
        return await awaitable
    except asyncio.TimeoutError as exc:
        message = str(exc).strip() or "A mini-agent operation timed out before the outer task budget was reached."
        raise DeepAgentInnerTimeoutError(message) from exc


_DEEP_AGENT_EVIDENCE_FALLBACK_TIMEOUT_SECONDS_ENV = "NULLION_DEEP_AGENT_EVIDENCE_FALLBACK_TIMEOUT_SECONDS"
_DEFAULT_DEEP_AGENT_EVIDENCE_FALLBACK_TIMEOUT_SECONDS = 20.0
_DEEP_AGENT_COMPLETION_DECISION_TIMEOUT_SECONDS_ENV = "NULLION_DEEP_AGENT_COMPLETION_DECISION_TIMEOUT_SECONDS"
_DEFAULT_DEEP_AGENT_COMPLETION_DECISION_TIMEOUT_SECONDS = 15.0
_STRUCTURED_HANDOFF_SCHEMA = "nullion.context_handoff.structured_records.v1"
_BROWSER_ITEM_IMAGE_COLLECT_CHUNK_SIZE = 8


def _approval_pause(config, receipts):
    pending = _pending_approval_from_tool_results(receipts)
    if pending is None:
        return None
    if not pending.get("approval_id"):
        return TaskResult(config.task.task_id, "failure", error="The approval could not be saved.")
    return TaskResult(
        task_id=config.task.task_id, status="partial", output=pending["message"],
        completed_action_receipt="\n".join(_approved_receipts(getattr(config, "approved_suspension", None), receipts).values()) or None,
        resume_token=_resume_token_for_pause(config, reason="approval_required",
                                             payload={"approval_id": pending.get("approval_id")}),
    )


def _approved_receipts(suspension, results):
    """Use only actual completed calls for this task, retaining earlier successes."""
    from nullion.agent_turn.approvals import delegated_action_ids
    from nullion.chat_operator import _approved_pending_tool_resume_reply
    from nullion.execution_outcome import latest_invocation_receipts

    actions = delegated_action_ids(suspension)
    return {
        key: _approved_pending_tool_resume_reply(row)
        for row in latest_invocation_receipts(results)
        if (key := actions.get((row.tool_name, row.invocation_id)))
        and row.status == "completed" and not tool_output_failed(row.output)
    }


async def _recover_interrupted_task(config, tool_registry, tool_results, progress_queue, *, error=None):
    """A pause owns the next action. Otherwise keep completed outputs before considering recovery."""
    if pause := _approval_pause(config, tool_results):
        return pause
    approval = getattr(config, "approved_suspension", None)
    receipt = "\n".join(_approved_receipts(approval, tool_results).values())
    files = await asyncio.to_thread(_task_files, config, tool_results)
    if files.deliverable or receipt:
        message = receipt or "I saved the available files before the task stopped."
        return TaskResult(
            config.task.task_id, "partial", output=message,
            error=error or "The remaining steps did not finish.",
            report_presentation={"fulfillment_satisfied": False, "approved_action_receipt": bool(receipt)},
            **files.receipt(),
        )
    if approval or error:
        return None
    for recover in (_artifact_task_fallback_from_tool_evidence, _context_task_fallback_from_tool_evidence):
        found = await recover(config, tool_registry=tool_registry, tool_results=tool_results,
                              progress_queue=progress_queue)
        if found is not None:
            return found
    return None


class DeepAgentMiniAgentRunner:
    """Run a Nullion mini-agent task through the optional deepagents harness."""

    @research_scope
    async def run(
        self, config, **kwargs,
    ) -> TaskResult:
        from nullion.workflow_reasoning import action_reasoning_scope
        from nullion.tools import ToolResult
        from nullion.tools import tool_execution_cancellation_scope
        from threading import Event
        from nullion.research_budget import current_budget, ensure_research_scope
        budget = current_budget()
        registry = kwargs['tool_registry'] = ensure_research_scope(kwargs['tool_registry'])
        budget.configure(registry, getattr(registry, 'turn_tool_scope_decision', None))
        budget.register_sources(registry)
        evidence = []
        admitted_action_ids = set()
        cancelled = Event()

        def owner_guard(spec, invocation):
            if invocation.principal_id != config.task.principal_id:
                return ToolResult(invocation.invocation_id, invocation.tool_name, "failed",
                    {"reason": "request_owner_mismatch", "executed": False})
            admitted_action_ids.add(invocation.invocation_id)
            return None

        try:
            with action_reasoning_scope(owner_guard), tool_execution_cancellation_scope(cancelled.is_set):
                result = await self._run(config, **kwargs, tool_results=evidence,
                    admitted_action_ids=admitted_action_ids,
                    cancelled_event=cancelled)
                if budget.writer_forced_stop and result.status == 'success':
                    has_delivery = result.artifacts or result.report_presentation.get('approved_action_receipt')
                    result = replace(result, status='partial' if has_delivery else 'failure',
                        report_presentation={**result.report_presentation, 'fulfillment_satisfied':False,
                            'research_budget':budget.usage()})
                return result
        finally:
            cancelled.set()
            await _run_tool_registry_cleanup(kwargs["tool_registry"], scope_id=config.task.task_id)

    async def _run(
        self,
        config,
        *,
        anthropic_client: Any,
        tool_registry: Any,
        policy_store: Any,
        approval_store: Any,
        context_bus: Any,
        progress_queue: asyncio.Queue,
        tool_results: list[Any],
        admitted_action_ids: set[str],
        cancelled_event: Any,
    ) -> TaskResult:
        task = config.task
        try:
            config = _config_with_resolved_context_in(config, context_bus)
            if getattr(config, "approved_suspension", None):
                artifact_preflight = None
            elif (task.metadata or {}).get("local_artifact_step"):
                artifact_preflight = await asyncio.to_thread(
                    _verify_task_files, config, context_in=config.context_in, tool_results=()
                )
            else:
                artifact_preflight = await _artifact_task_fallback_from_tool_evidence(
                    config,
                    tool_registry=tool_registry,
                    tool_results=tool_results,
                    progress_queue=progress_queue,
                )
            if artifact_preflight is not None:
                result = artifact_preflight
            else:
                run_coro = self._run_inner(
                    config,
                    anthropic_client=anthropic_client,
                    tool_registry=tool_registry,
                    policy_store=policy_store,
                    context_bus=context_bus,
                    progress_queue=progress_queue,
                    tool_results=tool_results,
                    admitted_action_ids=admitted_action_ids,
                )
                guarded_run_coro = _preserve_inner_timeout(run_coro)
                if _is_scheduled_background_config(config):
                    result = await guarded_run_coro
                else:
                    result = await asyncio.wait_for(guarded_run_coro, timeout=config.timeout_s)
        except DeepAgentUserInputRequested as exc:
            result = TaskResult(
                task_id=task.task_id,
                status="partial",
                output=exc.question,
                resume_token=_resume_token_for_pause(
                    config,
                    reason="user_input",
                    payload={"question": exc.question, "options": exc.options},
                ),
            )
        except (DeepAgentInnerTimeoutError, asyncio.TimeoutError) as exc:
            cancelled_event.set()
            timeout = ((str(exc) or "A mini-agent operation timed out before the outer task budget was reached.")
                       if isinstance(exc, DeepAgentInnerTimeoutError) else f"Timed out after {config.timeout_s:.0f}s")
            logger.warning("DeepAgent mini-agent %s timed out: %s", config.agent_id, timeout)
            result = await _recover_interrupted_task(config, tool_registry, tool_results, progress_queue)
            if result is None:
                result = TaskResult(task_id=task.task_id, status="failure", error=timeout)
        except Exception as exc:
            cancelled_event.set()
            logger.warning("DeepAgent mini-agent %s failed: %s", config.agent_id, exc, exc_info=True)
            # Never include an exception or provider payload in the saved receipt.
            result = await _recover_interrupted_task(
                config, tool_registry, tool_results, progress_queue, error="The remaining steps failed."
            ) or TaskResult(task_id=task.task_id, status="failure", error=str(exc))

        report_layout = {}
        if _is_scheduled_background_config(config) and isinstance(result.output, str):
            from nullion.chat_text import render_report_envelope
            result.output = render_report_envelope(result.output, diagnostics=report_layout)
            result.report_presentation.update(report_layout)

        from nullion.tool_repair_contract import resolve_plan_revisions
        for row in tool_results:
            resolve_plan_revisions(tool_results, row, preflight_proceeded=row.invocation_id in admitted_action_ids)
        from nullion.agent_turn.planning import _bind_task_files
        result = await asyncio.to_thread(_bind_task_files, task, result)

        from nullion.request_delivery_requirements import required_action_receipt_delivery
        if not result.report_presentation.get("approved_action_receipt") and required_action_receipt_delivery(tool_results):
            # If the helper never returned, retain the existing native receipt
            # fallback rather than treating deferred copy as verified.
            if isinstance(result.output, str):
                result.output = sanitize_user_visible_reply(user_message=task.description, reply=result.output,
                    tool_results=tool_results, source='deep-agent') or result.output
            elif isinstance(result.error, str):
                result.error = sanitize_user_visible_reply(user_message=task.description, reply=result.error,
                    tool_results=tool_results, source='deep-agent') or result.error

        # Preserve native tool/file evidence for the owning workflow without a
        # post-execution quality model. This receipt is not proof of delivery.
        from nullion.agent_orchestrator import TurnResult
        from nullion.completion_pipeline import publish_completion
        result.verified_turn_result = TurnResult(
            turn_id=task.task_id, final_text=result.output or result.error,
            tool_results=list(tool_results), artifacts=list(result.artifacts or ()),
            response_fulfilled=result.status == "success",
            response_presentation=dict(getattr(result, 'report_presentation', None) or {}))
        publish_completion(result.verified_turn_result, task.description, reason='producer_finalized',
            conversation_id=task.conversation_id, principal_id=task.principal_id)
        # Only the dispatcher can publish task context, after it commits the
        # task status. A cancelled worker must never unblock its dependents.
        return result

    async def _run_inner(
        self,
        config,
        *,
        anthropic_client: Any,
        tool_registry: Any,
        policy_store: Any,
        context_bus: Any,
        progress_queue: asyncio.Queue,
        tool_results: list[Any] | None = None,
        admitted_action_ids: set[str] | None = None,
    ) -> TaskResult:
        task = config.task
        context_in = config.context_in
        if context_in is None and task.context_key_in:
            context_in = context_bus.get(task.context_key_in, group_id=task.group_id)

        if tool_results is None:
            tool_results = []

        def record_tool_result(result: Any) -> None:
            tool_results.append(result)
            if result.tool_name == 'code_mode' and isinstance(result.output, dict):
                from nullion.code_mode import TERMINAL_REASONS
                if result.output.get('reason') == 'code_mode_awaiting_approval':
                    task.metadata['code_mode_session_id'] = result.output['session_id']
                elif result.output.get('reason') in TERMINAL_REASONS:
                    raise DeepAgentStalledLoopError('The execution session cannot continue safely; completed actions were retained.')
            from nullion.tool_repair_contract import resolve_plan_revisions
            resolve_plan_revisions(tool_results, result,
                preflight_proceeded=result.invocation_id in (admitted_action_ids or ()))
            _emit_tool_progress(progress_queue, config=config, result=result)
            from nullion.tool_repair_contract import exhausted_plan_revision_tool
            if exhausted_plan_revision_tool(tool_results):
                raise DeepAgentStalledLoopError('preflight_revision_stalled: proposals changed without admitted execution')

        if approval := getattr(config, "approved_suspension", None):
            from nullion.langchain_adapters import resume_delegated_invocation
            await resume_delegated_invocation(
                approval, registry=tool_registry, store=policy_store, task=task,
                flow=_task_tool_flow_context(config), callback=record_tool_result)
            if pause := _approval_pause(config, tool_results):
                return pause
            completed = _approved_receipts(approval, tool_results)
            if approval.approval_id not in completed:
                raise DeepAgentStalledLoopError("The approved action could not be completed.")
            receipt = "\n".join(completed.values())
            program = tool_results[-1]
            if program.tool_name == "code_mode" and (program.status != "completed" or tool_output_failed(program.output)):
                return await _recover_interrupted_task(
                    config, tool_registry, tool_results, progress_queue,
                    error="The approved action completed, but the remaining steps failed.")
            response = {"final": receipt}
        else:
            response = await self._invoke_fresh_agent(
                config, anthropic_client, tool_registry, policy_store, progress_queue,
                tool_results, context_in, record_tool_result)
            if isinstance(response, TaskResult):
                return response
            if pause := _approval_pause(config, tool_results):
                return pause
        output_text = _extract_response_text(response)
        if not output_text:
            try:
                output_text = await _fallback_answer_from_tool_evidence(
                    config,
                    tool_results=tool_results,
                    model_client=anthropic_client,
                )
            except DeepAgentEvidenceFallbackUnavailable:
                return TaskResult(
                    task_id=task.task_id,
                    status="failure",
                    error="Deep Agent finished without a final answer.",
                )
        output_text = sanitize_user_visible_reply(
            user_message=task.description,
            reply=output_text,
            tool_results=tool_results,
            source="deep-agent",
            defer_action_receipts=True,
        ) or output_text
        if is_safe_raw_tool_payload_replacement_reply(reply=output_text, tool_results=tool_results):
            try:
                output_text = await _fallback_answer_from_tool_evidence(
                    config,
                    tool_results=tool_results,
                    model_client=anthropic_client,
                )
            except DeepAgentEvidenceFallbackUnavailable as exc:
                return TaskResult(
                    task_id=task.task_id,
                    status="failure",
                    error=str(exc) or output_text,
                    context_out=output_text,
                )
        records = await _prepare_context_handoff(
            config,
            tool_registry=tool_registry,
            tool_results=tool_results,
            progress_queue=progress_queue,
        )
        files = await asyncio.to_thread(_task_files, config, tool_results)
        deliverable_artifacts = files.deliverable
        if deliverable_artifacts and _task_requires_user_file_delivery(task) and not approval:
            output_text = _artifact_delivery_success_output_text(deliverable_artifacts)
        if artifact_failure := files.failure:
            if approval:
                return TaskResult(
                    task.task_id, "partial", output=receipt, error=artifact_failure,
                    report_presentation={"fulfillment_satisfied": False, "approved_action_receipt": True},
                    **files.receipt(),
                )
            if _task_requires_user_file_delivery(task):
                repaired_artifact = await _retry_spreadsheet_after_remote_image_failure(
                    config,
                    tool_registry=tool_registry,
                    tool_results=tool_results,
                    progress_queue=progress_queue,
                )
                if repaired_artifact is not None:
                    return repaired_artifact
                artifact_fallback = await _artifact_task_fallback_from_tool_evidence(
                    config,
                    tool_registry=tool_registry,
                    tool_results=tool_results,
                    progress_queue=progress_queue,
                )
                if artifact_fallback is not None:
                    return artifact_fallback
            return TaskResult(
                task_id=task.task_id,
                status="failure",
                error=artifact_failure,
                context_out=output_text,
            )
        if _is_artifact_verifier_task(task):
            return await asyncio.to_thread(
                _verify_task_files, config, context_in=context_in, tool_results=tool_results, output_text=output_text
            )
        context_out = _context_out_for_task(
            config,
            output_text=output_text,
            deliverable_artifacts=deliverable_artifacts,
            tool_results=tool_results,
            records=records,
            context_in=context_in,
        )
        return TaskResult(
            task_id=task.task_id,
            status="success",
            output=output_text,
            **files.receipt(),
            context_out=context_out,
            report_presentation={"approved_action_receipt": True} if approval else {},
        )

    async def _invoke_fresh_agent(self, config, anthropic_client, tool_registry, policy_store,
                                  progress_queue, tool_results, context_in, record_tool_result):
        task = config.task
        try:
            from deepagents import create_deep_agent
        except Exception as exc:  # pragma: no cover - depends on optional package
            raise RuntimeError("Deep Agents backend requires the deepagents package") from exc

        model = nullion_client_as_langchain_chat_model(anthropic_client)

        system_prompt = _system_prompt_for_task(config, context_in=context_in, tool_registry=tool_registry)
        tools = [
            *nullion_tools_as_langchain_tools(
                tool_registry,
                allowed_tools=list(task.allowed_tools),
                principal_id=task.principal_id,
                cleanup_scope=task.task_id,
                policy_store=policy_store,
                tool_result_callback=record_tool_result,
                tool_flow_context=_task_tool_flow_context(config),
            ),
            *_deep_agent_meta_tools(config, progress_queue=progress_queue),
        ]
        agent = create_deep_agent(
            model=model,
            tools=tools,
            system_prompt=system_prompt,
            skills=_deep_agent_external_skills_for_task(config),
            subagents=_deep_agent_subagents_for_task(config),
        )
        payload = {"messages": [{"role": "user", "content": task.description}]}
        skill_files = _deep_agent_skill_files_for_task(config)
        if skill_files:
            payload["files"] = skill_files
        try:
            return await _invoke_agent_with_heartbeat(
                agent,
                payload,
                config=_deep_agent_graph_config(config),
                progress_queue=progress_queue,
                mini_agent_config=config,
            )
        except Exception as exc:
            if not _is_graph_recursion_limit(exc):
                raise
            await _emit_progress(
                progress_queue,
                config=config,
                kind="progress_note",
                message="Recovering final answer from verified tool evidence.",
                data={"phase": "graph_limit_recovery"},
            )
            recovered = await _recover_interrupted_task(config, tool_registry, tool_results, progress_queue)
            if recovered is not None:
                return recovered
            fallback_text = await _fallback_answer_from_tool_evidence(
                config,
                tool_results=tool_results,
                model_client=anthropic_client,
            )
            return {"content": [{"type": "text", "text": fallback_text}]}
        finally:
            for tool in tools:
                finish = getattr(getattr(tool, 'coroutine', None), '_nullion_code_mode_finish', None)
                if callable(finish):
                    finish()


def _config_with_resolved_context_in(config: Any, context_bus: Any) -> Any:
    if getattr(config, "context_in", None) is not None:
        return config
    task = getattr(config, "task", None)
    context_key = str(getattr(task, "context_key_in", "") or "").strip()
    if not context_key or context_bus is None:
        return config
    try:
        context_in = context_bus.get(context_key, group_id=getattr(task, "group_id", None))
    except Exception:
        logger.debug("Could not resolve mini-agent context key %s", context_key, exc_info=True)
        return config
    if context_in is None:
        return config
    try:
        return replace(config, context_in=context_in)
    except Exception:
        logger.debug("Could not attach resolved mini-agent context key %s", context_key, exc_info=True)
        return config


def _is_scheduled_background_config(config: Any) -> bool:
    task = getattr(config, "task", None)
    metadata = getattr(task, "metadata", None)
    metadata = metadata if isinstance(metadata, dict) else {}
    return bool(metadata.get("scheduled_task_run"))


def _completed_tool_results(tool_results: list[Any]) -> list[Any]:
    return [
        result
        for result in (tool_results or [])
        if str(getattr(result, "status", "") or "").lower() in {"completed", "success", "succeeded"}
    ]


async def _prepare_context_handoff(
    config: Any,
    *,
    tool_registry: Any,
    tool_results: list[Any],
    progress_queue: asyncio.Queue,
) -> list[dict[str, Any]]:
    """Keep the typed records even without permission to persist a file."""
    task = getattr(config, "task", None)
    records = tool_records(tool_results, provenance=True)
    if (not records or not getattr(task, "context_key_out", None)
            or "file_write" not in _task_allowed_tool_names(task)
            or _tool_results_include_durable_data_handoff(tool_results, roots=_handoff_roots(config, tool_registry))):
        return records
    path = _context_handoff_path_for_task(task)
    payload = {
        "schema": _STRUCTURED_HANDOFF_SCHEMA,
        "task_id": getattr(task, "task_id", None),
        "group_id": getattr(task, "group_id", None),
        "source": "browser_tool_results",
        "record_count": len(records),
        "records": records,
    }
    await _emit_progress(
        progress_queue,
        config=config,
        kind="progress_note",
        message="Saving structured handoff data for dependent task.",
        data={"phase": "context_handoff", "record_count": len(records)},
    )
    result = await _invoke_tool_registry(
        tool_registry,
        ToolInvocation(
            str(uuid4()),
            "file_write",
            task.principal_id,
            {
                "path": str(path),
                "content": json.dumps(payload, ensure_ascii=False, indent=2, default=str),
            },
            capsule_id=task.task_id,
            flow_context=_task_tool_flow_context(config),
        ),
    )
    tool_results.append(result)
    _emit_tool_progress(progress_queue, config=config, result=result)
    if str(getattr(result, "status", "") or "").strip().lower() not in {"completed", "success", "succeeded"}:
        logger.warning(
            "DeepAgent context handoff file_write failed agent_id=%s task_id=%s error=%s",
            getattr(config, "agent_id", ""),
            str(getattr(task, "task_id", "") or ""),
            str(getattr(result, "error", "") or ""),
        )
    return records


def _handoff_roots(config, tool_registry=None) -> tuple[Path, ...]:
    """Use only the same workspace and explicit filesystem grants as the task."""
    principal = getattr(config.task, "principal_id", None)
    grant = getattr(tool_registry, "filesystem_allowed_roots", None)
    roots = workspace_file_roots_for_principal(principal, create=False) if principal else ()
    from nullion.tools import _filesystem_roots_for_principal
    allowed = _filesystem_roots_for_principal(principal, (grant() if callable(grant) else ()) or ())
    return tuple(dict.fromkeys(Path(p).resolve() for p in (*roots, *(allowed or ()))))


def _admitted_handoff_paths(files, roots):
    # Filesystem descriptors may come from a different task or a page. Follow
    # symlinks before comparing paths, and pass only the resolved path onward.
    for item in files:
        if (path := _existing_file_path(item.get("path"))) and any(path.is_relative_to(root) for root in roots):
            yield path


def _tool_results_include_durable_data_handoff(tool_results: list[Any], *, roots) -> bool:
    files = _context_workspace_files_from_tool_results(tool_results)
    return any(file_records(path, limit=1) for path in _admitted_handoff_paths(files, roots))


def _context_handoff_path_for_task(task: Any) -> Path:
    roots = workspace_storage_roots_for_principal(getattr(task, "principal_id", None))
    stem = _artifact_fallback_file_stem(task) or "context_handoff"
    return roots.files / f"{stem}_context_handoff_{uuid4().hex[:12]}.json"


async def _artifact_task_fallback_from_tool_evidence(
    config: Any,
    *,
    tool_registry: Any,
    tool_results: list[Any],
    progress_queue: asyncio.Queue,
) -> TaskResult | None:
    if not _task_requires_user_file_delivery(config.task):
        return None
    if not _task_accepts_spreadsheet_artifact(config.task):
        return None
    if "spreadsheet_create" not in _task_allowed_tool_names(config.task):
        return None
    context = getattr(config, "context_in", None)
    requested_rows = expected_rows(context)
    item_records = _browser_item_records_from_context(
        context, roots=_handoff_roots(config, tool_registry), observed=tool_records(tool_results),
    )
    if not item_records:
        return None
    required_image_urls = _browser_item_media_urls(item_records)
    image_paths_by_url: dict[str, str] = {}
    if required_image_urls and "browser_image_collect" not in _task_allowed_tool_names(config.task):
        return _artifact_fallback_failure_result(
            config,
            "Collected records include media URLs, but no scoped media collection tool is available for this artifact task.",
            tool_results=tool_results,
            context_in=getattr(config, "context_in", None),
        )
    if "browser_image_collect" in _task_allowed_tool_names(config.task):
        image_paths_by_url = await _collect_browser_item_images(
            config,
            tool_registry=tool_registry,
            tool_results=tool_results,
            item_records=item_records,
            progress_queue=progress_queue,
        )
    missing_image_urls = [url for url in required_image_urls if not image_paths_by_url.get(url)]
    collected_image_urls = [url for url in required_image_urls if image_paths_by_url.get(url)]
    if missing_image_urls and not collected_image_urls:
        return _artifact_fallback_failure_result(
            config,
            (
                "Could not materialize local media artifacts for "
                f"{len(missing_image_urls)} of {len(required_image_urls)} structured media URL(s)."
            ),
            tool_results=tool_results,
            context_in=getattr(config, "context_in", None),
        )
    if missing_image_urls:
        await _emit_progress(
            progress_queue,
            config=config,
            kind="progress_note",
            message=(
                "Some structured media could not be collected; continuing with the "
                "available local media artifacts."
            ),
            data={
                "phase": "artifact_evidence_fallback",
                "collected_media_count": len(collected_image_urls),
                "missing_media_count": len(missing_image_urls),
            },
        )
    rows = _spreadsheet_rows_from_browser_item_records(item_records, image_paths_by_url=image_paths_by_url)
    if not rows:
        return None
    columns = _spreadsheet_columns_from_browser_item_rows(rows)
    output_path = artifact_path_for_generated_workspace_file(
        principal_id=config.task.principal_id,
        suffix=".xlsx",
        stem=_artifact_fallback_file_stem(config.task),
    )
    await _emit_progress(
        progress_queue,
        config=config,
        kind="progress_note",
        message="Creating workbook from verified collected data.",
        data={"phase": "artifact_evidence_fallback"},
    )
    result = await _invoke_tool_registry(
        tool_registry,
        ToolInvocation(
            str(uuid4()),
            "spreadsheet_create",
            config.task.principal_id,
                {
                    "title": str(getattr(config.task, "title", "") or "Collected items"),
                    "sheet_name": "Items",
                    "columns": columns,
                    "rows": rows,
                    "expected_rows": len(rows),
                    "output_path": str(output_path),
                },
                capsule_id=config.task.task_id,
                flow_context={**_task_tool_flow_context(config), "source_record_export": True},
            ),
    )
    tool_results.append(result)
    _emit_tool_progress(progress_queue, config=config, result=result)
    if str(getattr(result, "status", "") or "").lower() not in {"completed", "success", "succeeded"}:
        return None
    files = await asyncio.to_thread(_task_files, config, [result], obligations={
        "spreadsheet_row_floor": len(rows),
        "spreadsheet_row_contract": True,
        "required_media": len(collected_image_urls),
        "requires_media": bool(collected_image_urls),
    })
    if files.failure:
        return _artifact_fallback_failure_result(
            config, files.failure, tool_results=tool_results, context_in=getattr(config, "context_in", None),
        )
    deliverable_artifacts = files.deliverable
    if not deliverable_artifacts:
        return None
    output_text = _artifact_delivery_success_output_text(deliverable_artifacts)
    short = bool(requested_rows and len(rows) < requested_rows)
    if short:
        output_text += f"\nPartial report — I included {len(rows)} of {requested_rows} requested rows."
    context_out = _context_out_for_task(
        config,
        output_text=output_text,
        deliverable_artifacts=deliverable_artifacts,
        tool_results=tool_results,
        context_in=getattr(config, "context_in", None),
    )
    return TaskResult(
        task_id=config.task.task_id,
        status="partial" if short else "success",
        report_presentation={"fulfillment_satisfied": False} if short else {},
        output=output_text,
        **files.receipt(),
        context_out=context_out,
    )


def _artifact_fallback_failure_result(
    config: Any,
    error: str,
    *,
    tool_results: list[Any],
    context_in: Any,
) -> TaskResult:
    context_out = _context_out_for_task(
        config,
        output_text=error,
        deliverable_artifacts=[],
        tool_results=tool_results,
        context_in=context_in,
    )
    return TaskResult(
        task_id=config.task.task_id,
        status="failure",
        error=error,
        context_out=context_out,
    )


async def _retry_spreadsheet_after_remote_image_failure(
    config: Any,
    *,
    tool_registry: Any,
    tool_results: list[Any],
    progress_queue: asyncio.Queue,
) -> TaskResult | None:
    if not _task_requires_user_file_delivery(config.task):
        return None
    if not _task_accepts_spreadsheet_artifact(config.task):
        return None
    if not {"spreadsheet_create", "browser_image_collect"}.issubset(_task_allowed_tool_names(config.task)):
        return None
    failed_result = _latest_remote_image_spreadsheet_failure(tool_results)
    if failed_result is None:
        return None
    paths_by_url = await _collect_remote_spreadsheet_images(
        config,
        failed_result=failed_result,
        tool_registry=tool_registry,
        tool_results=tool_results,
        progress_queue=progress_queue,
    )
    retry_arguments = _spreadsheet_retry_arguments_with_local_images(failed_result, paths_by_url)
    if retry_arguments is None:
        return None
    await _emit_progress(
        progress_queue,
        config=config,
        kind="progress_note",
        message="Retrying workbook with saved local image artifacts.",
        data={"phase": "remote_image_materialization"},
    )
    retry_result = await _invoke_tool_registry(
        tool_registry,
        ToolInvocation(
            str(uuid4()),
            "spreadsheet_create",
            config.task.principal_id,
            retry_arguments,
            capsule_id=config.task.task_id,
            flow_context=_task_tool_flow_context(config),
        ),
    )
    tool_results.append(retry_result)
    _emit_tool_progress(progress_queue, config=config, result=retry_result)
    if str(getattr(retry_result, "status", "") or "").lower() not in {"completed", "success", "succeeded"}:
        return None
    files = await asyncio.to_thread(_task_files, config, [retry_result])
    deliverable_artifacts = files.deliverable
    if not deliverable_artifacts:
        return None
    output_text = _artifact_delivery_success_output_text(deliverable_artifacts)
    context_out = _context_out_for_task(
        config,
        output_text=output_text,
        deliverable_artifacts=deliverable_artifacts,
        tool_results=tool_results,
        context_in=getattr(config, "context_in", None),
    )
    return TaskResult(
        task_id=config.task.task_id,
        status="success",
        output=output_text,
        **files.receipt(),
        context_out=context_out,
    )


def _latest_remote_image_spreadsheet_failure(tool_results: list[Any]) -> Any | None:
    for result in reversed(tool_results or []):
        if str(getattr(result, "tool_name", "") or "").strip() != "spreadsheet_create":
            continue
        status = str(getattr(result, "status", "") or "").strip().lower()
        if status in {"completed", "success", "succeeded"}:
            continue
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        if str(output.get("reason") or "").strip() == "remote_image_paths_not_supported":
            return result
        remote_urls = output.get("remote_image_urls")
        if isinstance(remote_urls, (list, tuple)) and any(str(url or "").strip() for url in remote_urls):
            return result
    return None


async def _collect_remote_spreadsheet_images(
    config: Any,
    *,
    failed_result: Any,
    tool_registry: Any,
    tool_results: list[Any],
    progress_queue: asyncio.Queue,
) -> dict[str, str]:
    urls = _remote_spreadsheet_image_urls(failed_result)
    if not urls:
        return {}
    paths_by_url: dict[str, str] = {}
    for chunk_index, start in enumerate(range(0, len(urls), 20), start=1):
        chunk = urls[start : start + 20]
        result = await _invoke_tool_registry(
            tool_registry,
            ToolInvocation(
                str(uuid4()),
                "browser_image_collect",
                config.task.principal_id,
                {
                    "image_urls": chunk,
                    "max_images": len(chunk),
                    "output_stem": f"{_artifact_fallback_file_stem(config.task)}_retry_image_{chunk_index}",
                    "quality_profile": "content",
                    "timeout_seconds": 30,
                },
                capsule_id=config.task.task_id,
                flow_context=_task_tool_flow_context(config),
            ),
        )
        tool_results.append(result)
        _emit_tool_progress(progress_queue, config=config, result=result)
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        for image in output.get("images") or ():
            if not isinstance(image, dict):
                continue
            local_path = str(image.get("local_path") or image.get("artifact_path") or "").strip()
            if not local_path:
                continue
            for key in ("source_url", "final_url", "url"):
                url = str(image.get(key) or "").strip()
                if url:
                    paths_by_url[url] = local_path
        image_paths = output.get("image_paths")
        if isinstance(image_paths, (list, tuple)):
            for url, local_path in zip(chunk, image_paths, strict=False):
                if isinstance(local_path, str) and local_path.strip():
                    paths_by_url.setdefault(str(url), local_path.strip())
    return paths_by_url


def _remote_spreadsheet_image_urls(failed_result: Any) -> list[str]:
    output = getattr(failed_result, "output", None)
    if not isinstance(output, dict):
        return []
    urls: list[str] = []
    remote_urls = output.get("remote_image_urls")
    if isinstance(remote_urls, (list, tuple)):
        urls.extend(str(url).strip() for url in remote_urls if isinstance(url, str) and url.strip())
    invocation_args = output.get("invocation_arguments")
    if isinstance(invocation_args, dict):
        urls.extend(_remote_image_urls_from_spreadsheet_arguments(invocation_args))
    return list(dict.fromkeys(url for url in urls if url.lower().startswith(("http://", "https://"))))


def _spreadsheet_retry_arguments_with_local_images(failed_result: Any, paths_by_url: dict[str, str]) -> dict[str, Any] | None:
    if not paths_by_url:
        return None
    output = getattr(failed_result, "output", None)
    output = output if isinstance(output, dict) else {}
    source_args = output.get("invocation_arguments")
    if not isinstance(source_args, dict):
        return None
    arguments = json.loads(json.dumps(source_args, default=str))
    changed = _replace_remote_image_urls_in_spreadsheet_arguments(arguments, paths_by_url)
    return arguments if changed else None


def _remote_image_urls_from_spreadsheet_arguments(arguments: dict[str, Any]) -> list[str]:
    urls: list[str] = []
    raw_image_paths = arguments.get("image_paths")
    if isinstance(raw_image_paths, (list, tuple)):
        urls.extend(str(value).strip() for value in raw_image_paths if _is_remote_url_text(value))
    rows = arguments.get("rows")
    if isinstance(rows, (list, tuple)):
        for row in rows:
            if not isinstance(row, dict):
                continue
            for key in ("image_path", "image_paths", "image"):
                value = row.get(key)
                if _is_remote_url_text(value):
                    urls.append(str(value).strip())
                elif isinstance(value, (list, tuple)):
                    urls.extend(str(item).strip() for item in value if _is_remote_url_text(item))
    return urls


def _replace_remote_image_urls_in_spreadsheet_arguments(arguments: dict[str, Any], paths_by_url: dict[str, str]) -> bool:
    changed = False
    raw_image_paths = arguments.get("image_paths")
    if isinstance(raw_image_paths, list):
        for index, value in enumerate(raw_image_paths):
            replacement = paths_by_url.get(str(value or "").strip())
            if replacement:
                raw_image_paths[index] = replacement
                changed = True
    rows = arguments.get("rows")
    if isinstance(rows, list):
        for row in rows:
            if not isinstance(row, dict):
                continue
            for key in ("image_path", "image"):
                replacement = paths_by_url.get(str(row.get(key) or "").strip())
                if replacement:
                    row[key] = replacement
                    changed = True
            value = row.get("image_paths")
            if isinstance(value, list):
                for index, item in enumerate(value):
                    replacement = paths_by_url.get(str(item or "").strip())
                    if replacement:
                        value[index] = replacement
                        changed = True
            else:
                replacement = paths_by_url.get(str(value or "").strip())
                if replacement:
                    row["image_paths"] = [replacement]
                    changed = True
    return changed


def _is_remote_url_text(value: Any) -> bool:
    return isinstance(value, str) and value.strip().lower().startswith(("http://", "https://"))


async def _context_task_fallback_from_tool_evidence(
    config: Any,
    *,
    tool_registry: Any,
    tool_results: list[Any],
    progress_queue: asyncio.Queue,
) -> TaskResult | None:
    task = getattr(config, "task", None)
    if _task_requires_user_file_delivery(task):
        return None
    if not (getattr(task, "context_key_out", None) or getattr(config, "has_dependent_consumer", False)):
        return None
    if not _completed_tool_results(tool_results):
        return None
    records = await _prepare_context_handoff(
        config,
        tool_registry=tool_registry,
        tool_results=tool_results,
        progress_queue=progress_queue,
    )
    workspace_files = _context_workspace_files_from_tool_results(tool_results)
    if not workspace_files and not records:
        return None
    output_text = _generic_tool_evidence_answer(config, _completed_tool_results(tool_results))
    context_out = _context_out_for_task(
        config,
        output_text=output_text,
        deliverable_artifacts=[],
        tool_results=tool_results,
        records=records,
        context_in=getattr(config, "context_in", None),
    )
    return TaskResult(
        task_id=task.task_id,
        status="success",
        output=output_text,
        context_out=context_out,
    )


def _task_accepts_spreadsheet_artifact(task: Any) -> bool:
    metadata = getattr(task, "metadata", None)
    metadata = metadata if isinstance(metadata, dict) else {}
    kind = str(metadata.get("required_artifact_kind") or "").strip().lower().removeprefix(".")
    output = getattr(task, "output", None)
    output_kind = str(getattr(output, "artifact_kind", "") or "").strip().lower().removeprefix(".")
    return kind in {"xlsx", "xls", "csv", "tsv", "spreadsheet"} or output_kind in {
        "xlsx",
        "xls",
        "csv",
        "tsv",
        "spreadsheet",
    }


def _task_allowed_tool_names(task: Any) -> set[str]:
    names = {str(tool or "").strip() for tool in (getattr(task, "allowed_tools", ()) or ()) if str(tool or "").strip()}
    metadata = getattr(task, "metadata", None)
    if isinstance(metadata, dict):
        names.update(str(tool or "").strip() for tool in (metadata.get("allowed_tools") or ()) if str(tool or "").strip())
    return names


def _browser_item_records_from_context(context_in: Any, *, roots=(), observed=(), limit=None) -> list[dict[str, Any]]:
    files = _context_workspace_files_from_context(context_in)
    return context_records(context_in, _admitted_handoff_paths(files, roots), limit=limit, observed=observed)


async def _collect_browser_item_images(
    config: Any,
    *,
    tool_registry: Any,
    tool_results: list[Any],
    item_records: list[dict[str, Any]],
    progress_queue: asyncio.Queue,
) -> dict[str, str]:
    image_urls = _browser_item_media_urls(item_records)
    if not image_urls:
        return {}
    paths_by_url: dict[str, str] = {}
    for chunk_index, start in enumerate(range(0, len(image_urls), _BROWSER_ITEM_IMAGE_COLLECT_CHUNK_SIZE), start=1):
        chunk = image_urls[start : start + _BROWSER_ITEM_IMAGE_COLLECT_CHUNK_SIZE]
        result = await _invoke_tool_registry(
            tool_registry,
            ToolInvocation(
                str(uuid4()),
                "browser_image_collect",
                config.task.principal_id,
                {
                    "image_urls": chunk,
                    "max_images": len(chunk),
                    "output_stem": f"{_artifact_fallback_file_stem(config.task)}_image_{chunk_index}",
                    "quality_profile": "content",
                    "timeout_seconds": 30,
                },
                capsule_id=config.task.task_id,
                flow_context=_task_tool_flow_context(config),
            ),
        )
        tool_results.append(result)
        _emit_tool_progress(progress_queue, config=config, result=result)
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        for image in output.get("images") or ():
            if not isinstance(image, dict):
                continue
            local_path = str(image.get("local_path") or image.get("artifact_path") or "").strip()
            if not local_path:
                continue
            for key in ("source_url", "final_url"):
                url = str(image.get(key) or "").strip()
                if url:
                    paths_by_url[url] = local_path
        image_paths = [
            str(path or "").strip()
            for path in (output.get("image_paths") or output.get("artifact_paths") or ())
            if str(path or "").strip()
        ]
        for url, local_path in zip(chunk, image_paths, strict=False):
            paths_by_url.setdefault(url, local_path)
    return paths_by_url


def _browser_item_media_urls(item_records: list[dict[str, Any]]) -> list[str]:
    return list(
        dict.fromkeys(
            str(record.get("image_url") or "").strip()
            for record in item_records
            if str(record.get("image_url") or "").strip()
        )
    )


def _spreadsheet_rows_from_browser_item_records(
    item_records: list[dict[str, Any]],
    *,
    image_paths_by_url: dict[str, str],
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for index, record in enumerate(item_records, start=1):
        title = str(record.get("title") or "").strip() or f"Item {index}"
        url = str(record.get("url") or "").strip()
        row: dict[str, Any] = {
            "Index": index,
            "Title": title,
            "URL": {"label": title, "url": url} if url else "",
            "Source Text": str(record.get("source_text") or "").strip(),
        }
        image_url = str(record.get("image_url") or "").strip()
        image_path = image_paths_by_url.get(image_url)
        if image_path:
            row["image_path"] = image_path
        extra_fields = record.get("extra_fields")
        if isinstance(extra_fields, dict):
            for key, value in extra_fields.items():
                label = column_label(str(key))
                if label and label not in row:
                    row[label] = str(value or "").strip()
        rows.append(row)
    return rows


def _spreadsheet_columns_from_browser_item_rows(rows: list[dict[str, Any]]) -> list[str]:
    columns = [
        "Index",
        "Title",
        "URL",
        "Source Text",
    ]
    seen = set(columns)
    for row in rows:
        for key in row:
            if key == "image_path" or key in seen:
                continue
            seen.add(key)
            columns.append(key)
    return columns


async def _invoke_tool_registry(tool_registry: Any, invocation: ToolInvocation) -> Any:
    invoke = getattr(tool_registry, "invoke")
    if inspect.iscoroutinefunction(invoke):
        return await invoke(invocation)
    return await asyncio.to_thread(invoke, invocation)


def _artifact_fallback_file_stem(task: Any) -> str:
    source = str(getattr(task, "title", "") or getattr(task, "description", "") or "collected_items")
    source = re.sub(r"[^A-Za-z0-9]+", "_", source).strip("_").lower()
    return source[:64] or "collected_items"


def _system_prompt_for_task(config, *, context_in: Any, tool_registry: Any = None) -> str:
    from nullion.reasoning_guidance import ARTIFACT_PRODUCTION_GUIDANCE, RESEARCH_STOPPING_GUIDANCE
    from nullion.workflow_reasoning import WORKFLOW_REASONING_INSTRUCTION
    from datetime import datetime, timezone
    task = config.task
    artifact_root = _artifact_root_for_prompt(task)
    tool_inventory = _scoped_tool_inventory_for_prompt(task, tool_registry=tool_registry)
    metadata = getattr(task, "metadata", None)
    metadata = metadata if isinstance(metadata, dict) else {}
    artifact_kind = str(metadata.get("required_artifact_kind") or "").strip().lower().removeprefix(".")
    delivery_contract = _delivery_contract_metadata_for_task(task)
    scheduled_task_guidance = ""
    if metadata.get("scheduled_task_run"):
        scheduled_task_guidance = (
            "Scheduled task rules:\n"
            "- This is a scheduled/background task execution, not an interactive chat turn.\n"
            "- The task description contains the authoritative stored scheduled-job context.\n"
            "- Do not ask the user for missing details or clarification during this run.\n"
            "- If a step cannot be completed from the stored context and scoped tools, return concise "
            "blocked evidence instead of pausing for input.\n\n"
        )
    html_artifact_guidance = ""
    if (artifact_kind == "html" and _task_requires_user_file_delivery(task)) or _task_requires_static_html_delivery(task):
        if delivery_contract:
            contract_lines = [
                "HTML delivery/render contract:",
                f"- platform: {delivery_contract.get('platform') or 'unknown'}",
                f"- delivery_mode: {delivery_contract.get('delivery_mode') or 'attachment'}",
                f"- supports_javascript: {str(bool(delivery_contract.get('supports_javascript'))).lower()}",
                "- requires_static_primary_content: "
                f"{str(bool(delivery_contract.get('requires_static_primary_content'))).lower()}",
            ]
        else:
            platform = _delivery_platform_for_task(task) or "unknown"
            requires_static_primary_content = (
                artifact_kind == "html" and _task_requires_user_file_delivery(task)
            ) or _task_requires_static_html_delivery(task)
            supports_javascript = not requires_static_primary_content
            contract_lines = [
                "HTML delivery/render contract:",
                f"- platform: {platform}",
                "- delivery_mode: attachment",
                f"- supports_javascript: {str(supports_javascript).lower()}",
                f"- requires_static_primary_content: {str(requires_static_primary_content).lower()}",
            ]
        html_artifact_guidance = (
            "\n".join(contract_lines)
            + "\n- If requires_static_primary_content is true, build primary user-visible rows, cards, tables, "
            "lists, and key summary facts in static HTML markup.\n"
            "- JavaScript may enhance the page only when supports_javascript is true, and it must not be required "
            "when requires_static_primary_content is true.\n"
            "- Do not leave primary result containers empty for JavaScript to fill later unless the delivery "
            "contract explicitly allows JavaScript-only rendering.\n\n"
        )
    prompt = (
        "You are a scoped Deep Agent running inside Nullion. Complete only the assigned task. "
        "Use the provided Nullion tools for side effects so Sentinel policy remains authoritative. "
        "Do not claim a file, message, approval, or external change succeeded unless a tool result confirms it. "
        "Return a concise final answer for the user.\n\n"
        f"{scheduled_task_guidance}"
        f"{tool_inventory}"
        f"{html_artifact_guidance}"
        "File delivery rules:\n"
        f"{ARTIFACT_PRODUCTION_GUIDANCE}"
        f"\n{RESEARCH_STOPPING_GUIDANCE}\n"
        f"- Save final user-facing files under the workspace artifact directory: {artifact_root}\n"
        "- Do not use /tmp, /var/tmp, or arbitrary absolute paths for final files the user asked to receive.\n"
        "- Temporary scratch files must also stay inside the workspace storage area unless a tool explicitly returns "
        "a workspace-safe generated path.\n"
        "- For CSV or TSV artifacts, use file_write or spreadsheet_create with a .csv/.tsv output path. For linked/non-self-contained HTML, use file_write with inline_local_html_images=false and disallow_html_data_images=true so images remain sibling file references instead of data URIs.\n"
        "- For typed .docx artifact requirements, use document_create with structured paragraphs, sections, "
        "and existing image artifact paths instead of terminal_exec.\n"
        "- For typed .xlsx artifact requirements, use spreadsheet_create with structured rows, links, and existing "
        "image artifact paths instead of terminal_exec. When formulas are requested, set formulas_required=true and include real Excel formula "
        "strings beginning with '=' in row values; static calculated numbers or prose about formula assumptions "
        "do not satisfy a formula request. When charts or conditional formatting are requested, pass "
        "structured charts or conditional_formats specs.\n"
        "- For document-like deliverables such as PDF, DOCX, PPTX, reports, itineraries, and decks, provide "
        "structured title/sections/slides/text pages so the artifact tool can produce a readable report-quality "
        "layout; do not deliver raw browser screenshots, loose image attachments, or unformatted text dumps as "
        "a substitute for the requested formatted document.\n"
        "- Mention a saved or attached file only after file_write, document_create, pdf_create, or another file-producing tool "
        "returns a path in the workspace artifact directory.\n\n"
        "Downstream handoff rules:\n"
        "- When this task produces structured data or source material for a dependent task, make the handoff durable. "
        "If the output is large or likely to be truncated, use a scoped file-producing or artifact-producing tool "
        "available to this task and include the returned workspace path in the final answer. Do not rely on oversized "
        "prose, hidden scratch state, or truncated tool transcripts as the only handoff to downstream tasks.\n"
        "- Durable structured handoffs must include columns or keys for every attribute the assigned task says it "
        "collected. Do not claim an attribute was collected unless it is present in the saved handoff or artifact. "
        "If an attribute cannot be extracted, include an explicit empty/unknown value with available source evidence "
        "instead of claiming complete data in prose only.\n\n"
        f"Task: {task.description}"
    )
    if context_in is not None:
        context_label = task.context_key_in or "dependency_context"
        from nullion.structured_handoff import prompt_preview

        prompt += f"\n\nContext input ({context_label}):\n{prompt_preview(context_in)}"
    expected_artifacts = _expected_artifact_paths_from_context(config, context_in=context_in)
    if expected_artifacts and _is_artifact_verifier_task(task):
        prompt += (
            "\n\nArtifact verification contract:\n"
            "- The dependency context contains current-run artifact descriptors.\n"
            "- Verify exactly these current-run artifact paths; do not substitute a similar or newer-looking "
            "workspace file found by search:\n"
            + "\n".join(f"  - {path}" for path in expected_artifacts)
            + "\n- If those paths cannot be read and validated, return a failure for this verifier step."
            "\n- For HTML artifacts, validate the delivered file with scripts disabled: primary user-visible "
            "rows, cards, tables, lists, and key summary facts must exist in static markup, not only in "
            "JavaScript-populated containers."
            "\n- Compare artifact claims against dependency context and tool evidence; fail if the artifact "
            "contains unsupported options, counts, or claims from inconclusive upstream evidence."
        )
    return WORKFLOW_REASONING_INSTRUCTION + "\nRuntime UTC: " + datetime.now(timezone.utc).isoformat() + "\n\n" + prompt + "\n\n" + current_presentation_prompt()


def _scoped_tool_inventory_for_prompt(task: Any, *, tool_registry: Any) -> str:
    allowed_tools = [
        str(tool_name).strip()
        for tool_name in (getattr(task, "allowed_tools", ()) or ())
        if str(tool_name).strip()
    ]
    if not allowed_tools:
        return "Scoped tools available to this task: none.\n\n"
    definitions: list[dict[str, Any]] = []
    if tool_registry is not None:
        try:
            definitions = list(tool_registry.list_tool_definitions())
        except Exception:
            definitions = []
    definitions_by_name = {
        str(definition.get("name") or ""): definition
        for definition in definitions
        if isinstance(definition, dict)
    }
    lines = ["Scoped tools available to this task:"]
    for tool_name in allowed_tools:
        definition = definitions_by_name.get(tool_name, {})
        description = str(definition.get("description") or "").strip()
        if description:
            lines.append(f"- {tool_name}: {description}")
        else:
            lines.append(f"- {tool_name}")
    if "web_fetch" not in allowed_tools and "browser_navigate" in allowed_tools:
        extract_text = "browser_extract_text" in allowed_tools
        lines.append(
            "- Direct web_fetch is not scoped for this task; use browser_navigate"
            + (" and browser_extract_text" if extract_text else "")
            + " for public web evidence when a URL or domain is part of the task."
        )
    return "\n".join(lines) + "\n\n"


def _artifact_root_for_prompt(task) -> str:
    try:
        return str(artifact_root_for_principal(task.principal_id))
    except Exception:
        logger.debug("Could not resolve artifact root for deep-agent prompt", exc_info=True)
        return "the current workspace artifacts directory"


class _TaskFiles(NamedTuple):
    digests: dict[str, str]
    rejected: list[str]
    failure: str | None = None

    @property
    def deliverable(self):
        return list(self.digests)

    def receipt(self):
        return dict(artifacts=self.deliverable, artifact_digests=self.digests, rejected_artifacts=self.rejected)


def _checked_files(task, digests, obligations):
    """Check each selected file independently. Preserve the original byte identity."""
    from nullion.artifact_validation import permits_script_rendering, validate_artifact_paths

    accepted = {}
    failure = None
    for path, digest in digests.items():
        issues = validate_artifact_paths([path], allow_scripts=permits_script_rendering(task)).issues
        reason = (issues[0].message if issues else
                  obligations and _artifact_content_delivery_failure_for_obligations([path], obligations))
        if reason:
            failure = failure or reason
        else:
            accepted[path] = digest
    return accepted, failure


def _task_files(config, tool_results, *, obligations=None):
    """One publication contract for a completed, interrupted or resumed producer."""
    from nullion.artifact_lifecycle import identity, publication_file_digests
    from nullion.artifacts import is_unrequested_internal_sidecar_artifact

    task = config.task
    required = _task_requires_user_file_delivery(task)
    if (getattr(task, "context_key_out", None) and not required) or _is_artifact_verifier_task(task):
        return _TaskFiles({}, [])
    extension = required_task_extension(task)
    requested = (extension,) if extension else ()
    paths = [p for p in artifact_paths_from_tool_results(tool_results, required_extensions=requested)
             if not is_unrequested_internal_sidecar_artifact(p, requested_extensions=requested)]
    expected = matching_task_artifacts(paths, task)
    if not expected:
        return _TaskFiles({}, [], _missing_artifact_reason(task, paths) if required else None)
    media = {*artifact_media_required_extensions(tool_results),
             *_task_tool_flow_context(config)["required_embedded_media_extensions"]} if required else set()
    allowed = selected_media_paths(tool_results, expected, required_extensions=requested) if media else ()
    eligible = {identity(p) for p in expected if Path(p).suffix.lower() not in media or str(p) in allowed}
    if not eligible:
        return _TaskFiles({}, expected, "The artifact still requires embedded image/screenshot media.")
    verified = publication_file_digests(paths, tool_results)
    # Preserve relative resources of a linked bundle, while only publishing
    # the selected files in the requested format.
    exported = _export_task_files(config, verified)
    selected = {exported[key]: digest for key, digest in verified.items() if key in eligible and key in exported}
    if required and selected and obligations is None and getattr(config, "context_in", None):
        obligations = _artifact_content_obligations_from_context(config.context_in, roots=_handoff_roots(config))
    accepted, reason = _checked_files(task, selected, obligations)
    rejected = [path for path in expected if exported.get(identity(path)) not in accepted]
    if not accepted and required and not reason:
        reason = "The selected file was missing, empty or changed before delivery."
    return _TaskFiles(accepted, rejected, reason if not accepted else None)


def _context_out_for_task(
    config,
    *,
    output_text: str,
    deliverable_artifacts: list[str],
    tool_results: list[Any] | None = None,
    context_in: Any = None,
    records: list[dict[str, Any]] | None = None,
) -> object:
    """Publish artifact identity as typed context so dependent tasks stay bound.

    Free-form summaries are not enough for multi-step report workflows: a
    verifier can otherwise search the workspace and accidentally validate an
    older sibling file.  Artifact descriptors are runtime evidence, so dependent
    tasks can verify the exact current-run path without parsing prose.
    """

    workspace_files = unique_workspace_files(
        [
            *_context_workspace_files_from_context(context_in),
            *_context_workspace_files_from_tool_results(tool_results),
        ]
    )
    task = config.task
    if not (workspace_files or deliverable_artifacts or records):
        return output_text
    payload = {
        "output": output_text,
        "workspace_files": workspace_files,
        "workspace_file_paths": [str(item["path"]) for item in workspace_files if item.get("path")],
        "source_task_id": getattr(task, "task_id", None),
        "source_group_id": getattr(task, "group_id", None),
    }
    if records:
        payload.update(records=records, record_count=len(records))
    if not deliverable_artifacts:
        return payload
    try:
        artifact_root = artifact_root_for_principal(task.principal_id)
    except Exception:
        logger.debug("Could not resolve artifact root for context descriptor", exc_info=True)
        artifact_root = None
    descriptors: list[dict[str, object]] = []
    for raw_path in deliverable_artifacts:
        descriptor = None
        if artifact_root is not None:
            try:
                descriptor = artifact_descriptor_for_path(Path(raw_path), artifact_root=artifact_root)
            except Exception:
                descriptor = None
        if descriptor is not None:
            descriptors.append(descriptor.to_dict())
        else:
            descriptors.append({"path": str(raw_path), "name": Path(str(raw_path)).name})
    payload.update(artifact_paths=[str(item["path"]) for item in descriptors if item.get("path")],
                   artifacts=descriptors)
    return payload


def _context_workspace_files_from_context(context_in: Any) -> list[dict[str, object]]:
    if not isinstance(context_in, dict):
        return []
    files: list[dict[str, object]] = []
    raw_files = context_in.get("workspace_files")
    if isinstance(raw_files, list):
        for item in raw_files:
            if isinstance(item, dict):
                path = _existing_file_path(item.get("path"))
                if path is not None:
                    files.append({
                        "path": str(path),
                        "name": str(item.get("name") or path.name),
                        "media_type": str(item.get("media_type") or ""),
                        "bytes": item.get("bytes"),
                        "source_tool": str(item.get("source_tool") or ""),
                    })
    raw_paths = context_in.get("workspace_file_paths")
    if isinstance(raw_paths, list):
        for raw_path in raw_paths:
            path = _existing_file_path(raw_path)
            if path is not None:
                files.append({"path": str(path), "name": path.name, "media_type": "", "bytes": path.stat().st_size})
    return files


def _context_workspace_files_from_tool_results(tool_results: list[Any] | None) -> list[dict[str, object]]:
    files: list[dict[str, object]] = []
    for result in tool_results or []:
        status = str(getattr(result, "status", "") or "").strip().lower()
        if status not in {"completed", "success", "succeeded"}:
            continue
        tool_name = str(getattr(result, "tool_name", "") or "")
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        # Discovery lists are not selected inputs or created artifacts.
        if output.get("is_directory") or output.get("type") == "directory" or tool_name == "file_search":
            continue
        entries = output.get("entries")
        if isinstance(entries, list):
            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                path = _existing_file_path(entry.get("path"))
                if path is None:
                    continue
                files.append({
                    "path": str(path),
                    "name": str(entry.get("name") or path.name),
                    "media_type": str(entry.get("media_type") or ""),
                    "bytes": entry.get("bytes", path.stat().st_size),
                    "source_tool": tool_name,
                })
        for key in (
            "path",
            "artifact_path",
            "manifest_csv_path",
            "manifest_json_path",
            "manifest_xlsx_path",
        ):
            path = _existing_file_path(output.get(key))
            if path is not None:
                files.append({
                    "path": str(path),
                    "name": path.name,
                    "media_type": "",
                    "bytes": path.stat().st_size,
                    "source_tool": tool_name,
                })
        for key in ("artifact_paths", "manifest_artifact_paths"):
            values = output.get(key)
            if not isinstance(values, list):
                continue
            for value in values:
                path = _existing_file_path(value)
                if path is not None:
                    files.append({
                        "path": str(path),
                        "name": path.name,
                        "media_type": "",
                        "bytes": path.stat().st_size,
                        "source_tool": tool_name,
                    })
    return files


def _existing_file_path(value: Any) -> Path | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        path = Path(value).expanduser().resolve()
    except (OSError, RuntimeError):
        return None
    try:
        if path.is_file():
            return path
    except OSError:
        return None
    return None


def _is_artifact_verifier_task(task: Any) -> bool:
    metadata = getattr(task, "metadata", None)
    metadata = metadata if isinstance(metadata, dict) else {}
    return str(metadata.get("artifact_role") or "").strip() == "verify"


def _delivery_contract_metadata_for_task(task: Any) -> dict[str, object]:
    metadata = getattr(task, "metadata", None)
    metadata = metadata if isinstance(metadata, dict) else {}
    contract = metadata.get("delivery_contract")
    return dict(contract) if isinstance(contract, dict) else {}


def _delivery_platform_for_task(task: Any) -> str:
    contract = _delivery_contract_metadata_for_task(task)
    platform = str(contract.get("platform") or "").strip().lower()
    if platform:
        return platform
    for value in (getattr(task, "principal_id", None), getattr(task, "conversation_id", None)):
        raw = str(value or "").strip().lower()
        if ":" not in raw:
            continue
        prefix = raw.split(":", 1)[0]
        if prefix:
            return prefix
    return ""


def _task_requires_static_html_delivery(task: Any) -> bool:
    contract = _delivery_contract_metadata_for_task(task)
    if "requires_static_primary_content" in contract:
        return bool(contract.get("requires_static_primary_content"))
    platform = _delivery_platform_for_task(task)
    return platform in {"telegram", "slack", "discord", "unknown"}


def _verify_task_files(config, *, context_in, tool_results, output_text="") -> TaskResult:
    """Verify only the bytes identified by this producer and this read."""
    from nullion.artifact_lifecycle import publication_file_digests

    task = config.task
    task_id = getattr(task, "task_id", "")
    automatic = (task.metadata or {}).get("local_artifact_step")
    if (task.metadata or {}).get("artifact_role") == "deliver_receipt":
        # Only the aggregator can announce delivery. This step forwards the
        # preceding check without another model call or another file search.
        checks = context_in.get("dependencies", ()) if isinstance(context_in, dict) else ()
        paths = [path for row in checks if isinstance(row, dict) and row.get("status") == "success"
                 for path in row.get("verified_artifact_digests", {})]
        if not paths:
            return TaskResult(task_id, "failure", error="No checked files were ready for delivery.")
        return TaskResult(task_id, "success", output="Ready for delivery: " + ", ".join(Path(p).name for p in paths))

    expected = _expected_artifact_paths_from_context(config, context_in=context_in)
    matching = matching_task_artifacts(expected, task)
    if not matching:
        observed = ", ".join(Path(path).name for path in expected[:4]) or "no current-run artifact path"
        required = required_task_extension(task) or "file"
        return TaskResult(task_id, "failure", error=(
            f"The upstream artifact context did not contain the required {required} artifact. Observed {observed}."
        ))
    observed = matching
    if not automatic and _artifact_verifier_has_observation_tools(task):
        observed = _normalize_artifact_path_candidates(
            [row.output["path"] for row in tool_results
             if row.status == "completed" and row.tool_name == "file_read"
             and isinstance(row.output, dict) and isinstance(row.output.get("path"), str)
             and not tool_output_failed(row.output)],
            artifact_root=artifact_root_for_principal(task.principal_id),
        )
    selected = [path for path in matching if path in observed]
    if not selected:
        observed_names = ", ".join(Path(path).name for path in observed[:4]) or "no current-run artifact path"
        expected_names = ", ".join(Path(path).name for path in matching[:4])
        return TaskResult(task_id, "failure", error=(
            "The verifier did not validate the current-run artifact from dependency context. "
            f"Expected {expected_names}; observed {observed_names}."
        ))
    obligations = _artifact_content_obligations_from_context(context_in, roots=_handoff_roots(config))
    checked, failure = _checked_files(task, publication_file_digests(selected, ()), obligations)
    if not checked:
        return TaskResult(task_id, "failure", error=failure or "No valid current-run artifact was available.")
    if automatic or not _artifact_verifier_has_observation_tools(task) or not output_text or len(checked) != len(matching):
        label = "artifact" if len(checked) == 1 else "artifacts"
        output_text = f"Verified current-run {label}: " + ", ".join(Path(path).name for path in checked)
    context_out = _context_out_for_task(
        config, output_text=output_text, deliverable_artifacts=list(checked), context_in=context_in,
        tool_results=tool_results,
    )
    return TaskResult(task_id, "success", output=output_text, context_out=context_out, artifact_digests=checked)


def _artifact_content_delivery_failure_for_obligations(
    paths: list[str],
    obligations: dict[str, int | bool],
) -> str | None:
    for raw_path in paths:
        if not isinstance(raw_path, str):
            continue
        path = Path(raw_path)
        if path.suffix.lower() not in {".docx", ".htm", ".html", ".pdf", ".pptx", ".xlsx", ".xlsm"}:
            continue
        summary = _artifact_content_summary_for_path(path)
        if summary is None:
            return f"The artifact could not be inspected as a valid {path.suffix.lower()} file: {path.name}."
        failure = _artifact_content_failure_for_summary(path, summary, obligations)
        if failure is not None:
            return failure
    return None


def _artifact_content_obligations_from_context(context_in: Any, *, roots=()) -> dict[str, int | bool] | None:
    item_records = _browser_item_records_from_context(context_in, roots=roots)
    row_count_contract = expected_rows(context_in)
    if not item_records and not row_count_contract:
        return None
    image_count = sum(1 for record in item_records if str(record.get("image_url") or "").strip())
    return {
        "item_count": len(item_records),
        "spreadsheet_row_floor": row_count_contract or 1,
        "spreadsheet_row_contract": bool(row_count_contract),
        "image_count": image_count,
        "requires_media": image_count > 0,
    }


def _artifact_content_failure_for_summary(
    path: Path,
    summary: dict[str, int | bool | str],
    obligations: dict[str, int | bool],
) -> str | None:
    kind = str(summary.get("kind") or path.suffix.lower().lstrip("."))
    if kind == "spreadsheet":
        expected_rows_floor = int(obligations.get("spreadsheet_row_floor") or 1)
        if int(summary.get("data_rows") or 0) < expected_rows_floor:
            noun = "structured row-count contract" if obligations.get("spreadsheet_row_contract") else "structured records"
            return (
                f"The spreadsheet artifact does not contain the {noun} from the collected handoff. "
                f"Expected at least {expected_rows_floor} populated data row(s); found {summary.get('data_rows') or 0}."
            )
    elif kind in {"document", "presentation", "html"}:
        if int(summary.get("text_units") or 0) <= 0 and int(summary.get("text_chars") or 0) <= 0:
            return f"The {kind} artifact does not contain visible content from the collected handoff."
    elif kind == "pdf":
        if not bool(summary.get("valid_pdf")):
            return "The PDF artifact is not a valid PDF file."
        if int(summary.get("bytes") or 0) < 1024:
            return "The PDF artifact is too small to contain the requested content."
    if bool(obligations.get("requires_media")):
        media_count = int(summary.get("nontrivial_media") or summary.get("media_refs") or 0)
        required_images = int(obligations.get("required_media") or max(1, min(int(obligations.get("image_count") or 0), 10)))
        if media_count < required_images:
            return (
                f"The {kind} artifact is missing embedded or referenced image media from the collected handoff. "
                f"Expected at least {required_images} image item(s); found {media_count}."
            )
    return None


def _artifact_content_summary_for_path(path: Path) -> dict[str, int | bool | str] | None:
    suffix = path.suffix.lower()
    if suffix in {".xlsx", ".xlsm"}:
        return _xlsx_artifact_content_summary(path)
    if suffix == ".docx":
        return _docx_artifact_content_summary(path)
    if suffix == ".pptx":
        return _pptx_artifact_content_summary(path)
    if suffix in {".htm", ".html"}:
        return _html_artifact_content_summary(path)
    if suffix == ".pdf":
        return _pdf_artifact_content_summary(path)
    return None


@contextmanager
def _office_artifact_source(path: Path, media_prefix: str):
    with path.open("rb") as source:
        with zipfile.ZipFile(source) as package:
            members = package.infolist()
            if sum(member.file_size for member in members) > 64 * 1024 * 1024:
                raise ValueError("Office members exceed the bounded document inspection size")
            media_sizes = [member.file_size for member in members
                           if member.filename.startswith(media_prefix) and not member.is_dir()]
        source.seek(0)
        yield source, {"media": len(media_sizes), "nontrivial_media": sum(size >= 512 for size in media_sizes)}


def _xlsx_artifact_content_summary(path: Path) -> dict[str, int | str] | None:
    from lxml.etree import LxmlError
    from openpyxl import load_workbook
    from openpyxl.utils.exceptions import InvalidFileException

    try:
        with _office_artifact_source(path, "xl/media/") as (source, media):
            workbook = load_workbook(source, read_only=True, keep_links=False)
            try:
                data_rows = 0
                for worksheet in workbook.worksheets:
                    worksheet.reset_dimensions()
                    data_rows += sum(any(value is not None and str(value).strip() for value in row)
                                     for row in worksheet.iter_rows(min_row=2, values_only=True))
            finally:
                workbook.close()
        return {"kind": "spreadsheet", "data_rows": data_rows, "text_units": data_rows, **media}
    except (OSError, ValueError, KeyError, zipfile.BadZipFile, InvalidFileException, LxmlError):
        return None


def _docx_artifact_content_summary(path: Path) -> dict[str, int | str] | None:
    from docx import Document
    from docx.table import Table
    from lxml.etree import LxmlError

    def block_text(container):
        for item in container.iter_inner_content():
            if isinstance(item, Table):
                for row in item.rows:
                    for cell in row.cells:
                        yield from block_text(cell)
            else:
                yield item.text

    try:
        with _office_artifact_source(path, "word/media/") as (source, media):
            units = [value.strip() for value in block_text(Document(source)) if value.strip()]
        return {"kind": "document", "text_units": len(units), "text_chars": sum(map(len, units)), **media}
    except (OSError, ValueError, KeyError, zipfile.BadZipFile, LxmlError):
        return None


def _pptx_artifact_content_summary(path: Path) -> dict[str, int | str] | None:
    from lxml.etree import LxmlError
    from pptx import Presentation
    from pptx.enum.shapes import MSO_SHAPE_TYPE

    def shape_text(shapes):
        for shape in shapes:
            if shape.shape_type == MSO_SHAPE_TYPE.GROUP:
                yield from shape_text(shape.shapes)
            elif shape.has_table:
                yield from (cell.text for cell in shape.table.iter_cells() if not cell.is_spanned)
            elif shape.has_text_frame:
                yield shape.text_frame.text

    try:
        with _office_artifact_source(path, "ppt/media/") as (source, media):
            deck = Presentation(source)
            units = [value.strip() for slide in deck.slides for value in shape_text(slide.shapes) if value.strip()]
        return {"kind": "presentation", "slides": len(deck.slides), "text_units": len(units),
                "text_chars": sum(map(len, units)), **media}
    except (OSError, ValueError, KeyError, zipfile.BadZipFile, LxmlError):
        return None


def _html_artifact_content_summary(path: Path) -> dict[str, int | str] | None:
    from lxml.etree import LxmlError
    from nullion.html_source_reads import html_image_sources, visible_text

    try:
        text = path.read_text(encoding="utf-8", errors="ignore")
        body = " ".join(visible_text(text).split())
    except (OSError, ValueError, LxmlError):
        return None
    image_refs = len(html_image_sources(text))
    return {
        "kind": "html",
        "text_units": 1 if body else 0,
        "text_chars": len(body),
        "media_refs": image_refs,
        "nontrivial_media": image_refs,
    }


def _pdf_artifact_content_summary(path: Path) -> dict[str, int | bool | str] | None:
    from pypdf import PdfReader
    from pypdf.errors import PyPdfError
    from pypdf.generic import IndirectObject

    def resource_identity(page, key, page_number):
        names = (key,) if isinstance(key, str) else tuple(key)
        owner = page
        try:
            for name in names[:-1]:
                owner = owner["/Resources"]["/XObject"][name]
            reference = owner["/Resources"]["/XObject"].raw_get(names[-1])
        except KeyError:
            # Inline images have page-local keys and no indirect object.
            return page_number, names
        if isinstance(reference, IndirectObject):
            return reference.idnum, reference.generation
        return page_number, names

    try:
        with path.open("rb") as source:
            size = os.fstat(source.fileno()).st_size
            reader = PdfReader(source)
            media_refs = 0
            resources = set()
            for page_number, page in enumerate(reader.pages):
                # pypdf provides image keys, including nested forms. Look up
                # indirect IDs without decoding the referenced image bitmaps.
                keys = page.images.keys()
                media_refs += len(keys)
                resources.update(resource_identity(page, key, page_number) for key in keys)
            valid_pdf = bool(reader.pages)
    except (OSError, PyPdfError, ValueError, TypeError, KeyError, RecursionError):
        return None
    return {
        "kind": "pdf",
        "valid_pdf": valid_pdf,
        "bytes": size,
        "media_refs": media_refs,
        "nontrivial_media": len(resources),
    }


def _artifact_verifier_has_observation_tools(task: Any) -> bool:
    tools = {
        str(tool or "").strip()
        for tool in (getattr(task, "allowed_tools", ()) or ())
        if str(tool or "").strip()
    }
    return bool(tools.intersection({"file_read", "file_search", "workspace_summary"}))


def _expected_artifact_paths_from_context(config, *, context_in: Any) -> list[str]:
    task = getattr(config, "task", None)
    if context_in is None or task is None:
        return []
    try:
        artifact_root = artifact_root_for_principal(task.principal_id)
    except Exception:
        logger.debug("Could not resolve artifact root for expected artifact extraction", exc_info=True)
        return []
    if (isinstance(context_in, dict) and context_in.get("schema") == "nullion.dependency_context.v1"
            and _is_artifact_verifier_task(task)):
        # The flattened view contains workspace inputs as well as outputs.
        # The task bus records the selected outputs separately by producer.
        paths = [path for row in context_in.get("dependencies", ())
                 if row.get("status") == "success" and row.get("task_id") in task.dependencies
                 for path in artifact_locations(row.get("artifact_paths"))]
    else:
        paths = _artifact_path_candidates_from_value(context_in)
    return _normalize_artifact_path_candidates(paths, artifact_root=artifact_root)


def _artifact_path_candidates_from_value(value: Any) -> list[str]:
    """Only typed file locations, never paths copied from a model answer."""
    if not isinstance(value, dict):
        return []
    return [
        *artifact_paths_from_output_descriptors(value),
        *(path for key in ("path", "artifact_path", "artifact_paths", "artifacts", "files")
          for path in artifact_locations(value.get(key))),
    ]


def _normalize_artifact_path_candidates(candidates: list[str], *, artifact_root: Path) -> list[str]:
    paths: list[str] = []
    for raw_path in candidates:
        if not isinstance(raw_path, str) or not raw_path.strip():
            continue
        candidate = Path(raw_path).expanduser()
        if not candidate.is_absolute():
            candidate = artifact_root / candidate.name
        try:
            descriptor = artifact_descriptor_for_path(candidate, artifact_root=artifact_root)
        except Exception:
            descriptor = None
        if descriptor is not None:
            paths.append(descriptor.path)
    return list(dict.fromkeys(paths))


def _export_task_files(config, verified):
    """Map each sealed source to its actual deliverable. Keep linked bundles together."""
    from nullion.artifacts import file_digest

    if not verified:
        return {}
    task = config.task
    try:
        root = artifact_root_for_principal(task.principal_id).resolve()
    except Exception:
        logger.warning("Could not resolve the task's export directory", exc_info=True)
        return {}

    paths = [Path(key) for key in verified]
    parents = [path.parent for path in paths if not path.is_relative_to(root)]
    try:
        common = Path(os.path.commonpath(parents)) if parents else None
    except ValueError:  # Multiple drives.
        common = None
    export_root = None
    exported = {}
    for source in paths:
        try:
            target = source
            if not source.is_relative_to(root):
                suffix = source.suffix or ".bin"
                if export_root is None or common is None:
                    export_root = artifact_path_for_generated_workspace_file(
                        principal_id=task.principal_id, suffix=suffix, stem=source.stem or "artifact",
                        filename=source.name if source.suffix else source.name + suffix).parent
                relative = source.relative_to(common) if common else Path(source.name)
                target = export_root / (relative if relative.suffix else relative.with_suffix(suffix))
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, target)
                if file_digest(target) != verified[str(source)]:
                    continue
            descriptor = artifact_descriptor_for_path(target, artifact_root=root)
            if descriptor:
                exported[str(source)] = descriptor.path
        except (OSError, ValueError, RuntimeError):
            logger.debug("Could not export a selected file", exc_info=True)
    return exported


def _missing_artifact_reason(task, paths):
    if paths:
        observed = ", ".join(Path(path).name for path in paths[:4])
        return f"No file matched the required {required_task_extension(task)} artifact kind. Observed {observed}."
    return "The task did not create a downloadable file in its workspace."


def _artifact_delivery_success_output_text(deliverable_artifacts: list[str]) -> str:
    names = [Path(path).name for path in deliverable_artifacts if isinstance(path, str) and path]
    if len(names) == 1:
        return f"Created and verified downloadable artifact: {names[0]}"
    if names:
        return "Created and verified downloadable artifacts: " + ", ".join(names)
    return "Created and verified the requested downloadable artifact."


def _task_requires_user_file_delivery(task) -> bool:
    finish = getattr(task, "finish", None)
    if bool(getattr(finish, "requires_artifact_delivery", False)):
        return True
    output = getattr(task, "output", None)
    if getattr(output, "artifact_kind", None):
        return True
    metadata = getattr(task, "metadata", None)
    if isinstance(metadata, dict):
        # Verifier and receipt tasks consume an artifact contract produced by an
        # upstream step. They should validate or summarize that contract, not be
        # failed for not creating another downloadable file themselves.
        if str(metadata.get("artifact_role") or "").strip() in {"verify", "deliver_receipt"}:
            return False
        return bool(metadata.get("requires_artifact_delivery") or metadata.get("required_artifact_kind"))
    return False


def _deep_agent_external_skills_for_task(config) -> list[str] | None:
    task = config.task
    raw = getattr(task, "deep_agent_skills", None)
    if raw is None:
        raw = os.environ.get("NULLION_DEEP_AGENTS_SKILLS", "")
    raw_values = raw if isinstance(raw, (list, tuple)) else str(raw).split(",")
    skills = [
        str(skill).strip()
        for skill in raw_values
        if str(skill).strip() and not str(skill).strip().startswith("/skills/nullion/")
    ]
    env_skills = [
        str(skill).strip()
        for skill in str(os.environ.get("NULLION_DEEP_AGENTS_SKILLS", "") or "").split(",")
        if str(skill).strip()
    ]
    skills.extend(env_skills)
    skills = [skill for skill in skills if skill]
    return list(dict.fromkeys(skills)) or None


def _deep_agent_skill_files_for_task(config) -> dict[str, dict[str, str]]:
    files: dict[str, dict[str, str]] = {}
    raw = getattr(config.task, "deep_agent_skill_files", None)
    if isinstance(raw, dict):
        files.update({str(path): _skill_file_payload(content) for path, content in raw.items()})
    files.update(deep_agent_skill_files_for_task(config.task))
    return files


def _skill_file_payload(content: Any) -> dict[str, str]:
    if isinstance(content, dict):
        text = str(content.get("content") or "")
        encoding = str(content.get("encoding") or "utf-8")
        return {"content": text, "encoding": encoding}
    return {"content": str(content), "encoding": "utf-8"}


def _deep_agent_subagents_for_task(config) -> list[dict[str, Any]] | None:
    raw = getattr(config.task, "deep_agent_subagents", None)
    if isinstance(raw, dict):
        raw_items = [raw]
    elif isinstance(raw, (list, tuple)):
        raw_items = list(raw)
    else:
        raw_items = []
    subagents: list[dict[str, Any]] = []
    for item in [*raw_items, *deep_agent_subagents_for_task(config.task)]:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or "").strip()
        description = str(item.get("description") or "").strip()
        system_prompt = str(item.get("system_prompt") or "").strip()
        if not name or not description or not system_prompt:
            continue
        subagents.append(
            {
                "name": name,
                "description": description,
                "system_prompt": system_prompt,
            }
        )
    return subagents or None


def _deep_agent_meta_tools(config, *, progress_queue: asyncio.Queue) -> list[Any]:
    try:
        from langchain_core.tools import StructuredTool
    except Exception as exc:  # pragma: no cover - depends on optional package
        raise RuntimeError("Deep Agents meta-tools require langchain-core") from exc

    async def report_progress(message: str) -> str:
        await _emit_progress(
            progress_queue,
            config=config,
            kind="progress_note",
            message=str(message)[:100],
        )
        return "Progress noted."

    async def request_user_input(question: str, options: list[str] | None = None) -> str:
        if config.can_request_user_input:
            labels = []
            if options:
                from nullion.chat_text import PresentUserChoices

                menu = PresentUserChoices(question=question, options=options).user_message()
                labels = list(menu.choices)
            raise DeepAgentUserInputRequested(question, labels)
        return "User input is not available in this context."

    tools = [
        StructuredTool.from_function(
            coroutine=report_progress,
            name="report_progress",
            description="Report a short progress update to the user.",
        ),
    ]
    if config.can_request_user_input:
        tools.append(
            StructuredTool.from_function(
                coroutine=request_user_input,
                name="request_user_input",
                description="Ask the user a question and pause. For a choice, provide 2 to 8 distinct unnumbered options.",
            )
        )
    return tools


def _deep_agent_graph_config(config) -> dict[str, Any]:
    budget = int(config.max_iterations) * (max(0, int(config.max_continuations)) + 1)
    task = getattr(config, "task", None)
    allowed_tools = _task_allowed_tool_names(task)
    metadata = getattr(task, "metadata", None)
    metadata = metadata if isinstance(metadata, dict) else {}
    needs_long_graph = bool(
        getattr(task, "context_key_out", None)
        or metadata.get("requires_artifact_delivery")
        or {
            "browser_extract_detail",
            "browser_extract_items",
            "browser_extract_text",
            "browser_run_js",
            "browser_image_collect",
        }.intersection(
            allowed_tools
        )
    )
    recursion_limit = max(25, budget * 3 + 8)
    if needs_long_graph:
        recursion_limit = max(recursion_limit, budget * 8 + 32, 128)
    return {
        "recursion_limit": recursion_limit,
        "configurable": {"thread_id": _deep_agent_thread_id(config)},
        "metadata": {"nullion_mini_agent_id": config.agent_id, "nullion_task_id": config.task.task_id},
    }


def _deep_agent_thread_id(config) -> str:
    task = getattr(config, "task", None)
    metadata = getattr(task, "metadata", None)
    if isinstance(metadata, dict):
        thread_id = str(metadata.get("deep_agent_thread_id") or "").strip()
        if thread_id:
            return thread_id
    return f"nullion:{config.task.group_id}:{config.task.task_id}:{config.agent_id}"


def _is_graph_recursion_limit(exc: BaseException) -> bool:
    try:
        from langgraph.errors import GraphRecursionError
    except Exception:  # pragma: no cover - optional dependency shape
        GraphRecursionError = None  # type: ignore[assignment]
    if GraphRecursionError is not None and isinstance(exc, GraphRecursionError):
        return True
    return type(exc).__name__ == "GraphRecursionError"


def _evidence_fallback_timeout_seconds() -> float:
    return _float_env(
        _DEEP_AGENT_EVIDENCE_FALLBACK_TIMEOUT_SECONDS_ENV,
        _DEFAULT_DEEP_AGENT_EVIDENCE_FALLBACK_TIMEOUT_SECONDS,
        minimum=0.1,
    )


async def _scheduled_task_completion_decision(
    config,
    *,
    output_text: str,
    tool_results: list[Any],
    model_client: Any,
    report_presentation: dict | None = None,
) -> dict[str, Any] | None:
    """Retired scheduled quality-grading compatibility hook."""
    return None


async def _fallback_answer_from_tool_evidence(
    config,
    *,
    tool_results: list[Any],
    model_client: Any,
) -> str:
    completed_results = _completed_tool_results(tool_results)
    if not completed_results:
        raise DeepAgentEvidenceFallbackUnavailable("Verified tool evidence was unavailable for recovery.")
    deterministic_answer = _deterministic_scheduled_tool_evidence_answer(config, completed_results)
    create = getattr(model_client, "create", None)
    if create is None:
        if deterministic_answer:
            return deterministic_answer
        raise DeepAgentEvidenceFallbackUnavailable("Verified tool evidence could not be summarized.")
    if not _model_client_can_make_evidence_fallback_decision(model_client):
        if deterministic_answer:
            return deterministic_answer
        return _generic_tool_evidence_answer(config, completed_results)
    evidence = _tool_evidence_payload(completed_results)
    system_prompt = (
        "You are completing a delegated Nullion task after the stateful agent graph hit a runtime step limit. "
        "Use only the verified tool-result evidence provided by the runtime. "
        "Output only JSON with this schema: "
        '{"status":"success"|"failure","answer":"string"}. '
        "Set status=failure when the evidence is insufficient. A sampled result set or omitted field "
        "does not establish absence or complete coverage. Do not invent facts hidden by compaction. "
        "Do not mention internal graph limits, retries, tools, or recovery mechanics to the user."
    )
    user_payload = {
        "task": str(getattr(config.task, "description", "") or getattr(config.task, "title", "") or ""),
        "tool_evidence": evidence,
    }
    create_kwargs = {
        "messages": [
            {
                "role": "user",
                "content": [{"type": "text", "text": json.dumps(user_payload, ensure_ascii=False, default=str)}],
            }
        ],
        "tools": [],
        "max_tokens": 900,
        "system": system_prompt + "\n\n" + current_presentation_prompt(),
    }
    try:
        response = await asyncio.wait_for(
            call_model_create(create, create_kwargs),
            timeout=_evidence_fallback_timeout_seconds(),
        )
    except TimeoutError as exc:
        if deterministic_answer:
            logger.warning(
                "DeepAgent scheduled evidence fallback model timed out; using deterministic tool evidence summary "
                "agent_id=%s task_id=%s completed_tools=%d",
                getattr(config, "agent_id", ""),
                getattr(getattr(config, "task", None), "task_id", ""),
                len(completed_results),
            )
            return deterministic_answer
        raise DeepAgentEvidenceFallbackUnavailable(
            "Verified tool evidence recovery timed out."
        ) from exc
    decision = _parse_evidence_fallback_decision(_extract_response_text(response))
    if decision is None:
        if deterministic_answer:
            return deterministic_answer
        return _generic_tool_evidence_answer(config, completed_results)
    if decision.get("status") != "success":
        reason = str(decision.get("answer") or "Verified tool evidence was insufficient to finish the task.").strip()
        metadata = getattr(config.task, "metadata", None)
        metadata = metadata if isinstance(metadata, dict) else {}
        if metadata.get("scheduled_task_run") and reason:
            return reason
        raise DeepAgentEvidenceFallbackUnavailable(reason)
    answer = str(decision.get("answer") or "").strip()
    if not answer:
        if deterministic_answer:
            return deterministic_answer
        return _generic_tool_evidence_answer(config, completed_results)
    return answer


def _model_client_can_make_evidence_fallback_decision(model_client: Any) -> bool:
    if callable(getattr(model_client, "create", None)):
        return True
    provider = str(getattr(model_client, "provider", "") or "").strip()
    model = str(getattr(model_client, "model", "") or "").strip()
    if provider or model:
        return True
    module = str(getattr(type(model_client), "__module__", "") or "")
    return module.startswith("nullion.")


def _generic_tool_evidence_answer(config, tool_results: list[Any]) -> str:
    task = getattr(config, "task", None)
    title = str(getattr(task, "title", "") or getattr(task, "description", "") or "Task").strip()
    names = [
        str(getattr(result, "tool_name", "") or "").strip()
        for result in tool_results
        if str(getattr(result, "tool_name", "") or "").strip()
    ]
    tool_summary = ", ".join(dict.fromkeys(names))
    if tool_summary:
        return f"{title} completed using verified runtime evidence from {tool_summary}."
    return f"{title} completed using verified runtime evidence."


def _deterministic_scheduled_tool_evidence_answer(config, tool_results: list[Any]) -> str:
    task = getattr(config, "task", None)
    metadata = getattr(task, "metadata", None)
    metadata = metadata if isinstance(metadata, dict) else {}
    if not metadata.get("scheduled_task_run"):
        return ""
    completed_results = _completed_tool_results(tool_results)
    if not completed_results:
        return ""
    title = str(getattr(task, "title", "") or "Scheduled subtask").strip()
    tool_names = [
        str(getattr(result, "tool_name", "") or "").strip()
        for result in completed_results
        if str(getattr(result, "tool_name", "") or "").strip()
    ]
    tool_summary = ", ".join(dict.fromkeys(tool_names[:6]))
    if tool_summary:
        return f"{title} completed with verified runtime evidence from {tool_summary}."
    return f"{title} completed with verified runtime evidence."


def _tool_evidence_payload(tool_results: list[Any], *, max_results: int = 12, max_chars: int = 1200) -> list[dict[str, Any]]:
    from nullion.source_observation_contract import compact_source_observations
    from nullion.workflow_reasoning import compact_evidence_value
    evidence: list[dict[str, Any]] = []
    selected = tool_results[-max_results:]
    if len(selected) < len(tool_results):
        evidence.append({'evidence_selection':{'total_results':len(tool_results),
            'shown_results':len(selected), 'omitted_results':len(tool_results)-len(selected),
            'complete':False}})
    for result in selected:
        name = str(getattr(result, 'tool_name', '') or '')
        original = getattr(result, 'output', None)
        output = compact_source_observations(original, max_chars=max_chars)
        if output is None:
            output = original
        compact, omitted = compact_evidence_value(output, max_chars=max_chars)
        if output != original:
            omitted = [[], *omitted]
        evidence.append({'invocation_id':str(getattr(result, 'invocation_id', '') or ''),
            'tool_name':name, 'status':str(getattr(result, 'status', '') or ''),
            'output':compact, 'error':str(getattr(result, 'error', '') or ''),
            'retained_evidence':{'preview_only':bool(omitted), 'omitted_paths':omitted[:16]}})

    return evidence


def _parse_evidence_fallback_decision(raw_text: str) -> dict[str, str] | None:
    raw_text = str(raw_text or "").strip()
    if not raw_text:
        return None
    candidates = [raw_text]
    start = raw_text.find("{")
    end = raw_text.rfind("}")
    if start >= 0 and end > start:
        candidates.append(raw_text[start : end + 1])
    for candidate in candidates:
        try:
            parsed = json.loads(candidate)
        except Exception:
            continue
        if not isinstance(parsed, dict):
            continue
        status = str(parsed.get("status") or "").strip().lower()
        answer = str(parsed.get("answer") or "").strip()
        if status in {"success", "failure"}:
            return {"status": status, "answer": answer}
    return None


def _resume_token_for_pause(config, *, reason: str, payload: dict[str, object]) -> dict[str, object]:
    return {
        "backend": "deepagents",
        "reason": reason,
        "thread_id": _deep_agent_thread_id(config),
        "agent_id": config.agent_id,
        "task_id": config.task.task_id,
        "group_id": config.task.group_id,
        **{key: value for key, value in payload.items() if value is not None},
    }


async def _invoke_agent(
    agent: Any,
    payload: dict[str, Any],
    *,
    config: dict[str, Any] | None = None,
    progress_queue: asyncio.Queue | None = None,
    mini_agent_config: Any = None,
) -> Any:
    if hasattr(agent, "astream_events") and progress_queue is not None and mini_agent_config is not None:
        return await _invoke_agent_with_events(
            agent,
            payload,
            config=config,
            progress_queue=progress_queue,
            mini_agent_config=mini_agent_config,
        )
    if hasattr(agent, "ainvoke"):
        return await agent.ainvoke(payload, config=config)
    invoke = getattr(agent, "invoke")
    if inspect.iscoroutinefunction(invoke):
        return await invoke(payload, config=config)
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, lambda: invoke(payload, config=config))


async def _invoke_agent_with_events(
    agent: Any,
    payload: dict[str, Any],
    *,
    config: dict[str, Any] | None,
    progress_queue: asyncio.Queue,
    mini_agent_config: Any,
) -> Any:
    final_output: Any = None
    root_run = None
    emitted: set[tuple[str, str]] = set()
    loop_guard = _DeepAgentToolLoopGuard()
    async for event in agent.astream_events(payload, config=config, version="v2"):
        stall_reason = loop_guard.observe(event)
        if stall_reason is not None:
            raise DeepAgentStalledLoopError(stall_reason)
        # LangChain v2 identifies the root by parent_ids, independent of
        # the configured graph name. A nested graph can also be named LangGraph.
        if event.get("parent_ids") == []:
            if event.get("event") == "on_chain_start" and root_run is None:
                root_run = event.get("run_id")
            if event.get("event") == "on_chain_end" and root_run in (None, event.get("run_id")):
                final_output = (event.get("data") or {}).get("output")
        progress_update = _progress_update_from_deep_agent_event(event)
        if progress_update is None:
            continue
        kind, message, data = progress_update
        signature = (str(event.get("run_id") or ""), kind, message)
        if signature in emitted:
            continue
        emitted.add(signature)
        await _emit_progress(
            progress_queue,
            config=mini_agent_config,
            kind=kind,
            message=message,
            data=data,
        )
    # Streaming executed the graph, including its writes. An absent output
    # is an empty answer to resolve from receipts, never a second invocation.
    return final_output if final_output is not None else {}


async def _invoke_agent_with_heartbeat(
    agent: Any,
    payload: dict[str, Any],
    *,
    config: dict[str, Any],
    progress_queue: asyncio.Queue,
    mini_agent_config: Any,
) -> dict[str, Any]:
    invoke_task = asyncio.create_task(
        _invoke_agent(
            agent,
            payload,
            config=config,
            progress_queue=progress_queue,
            mini_agent_config=mini_agent_config,
        )
    )
    heartbeat_task = asyncio.create_task(
        _emit_deep_agent_heartbeat(
            progress_queue,
            mini_agent_config=mini_agent_config,
            invoke_task=invoke_task,
        )
    )
    try:
        return await invoke_task
    finally:
        heartbeat_task.cancel()
        with suppress(asyncio.CancelledError):
            await heartbeat_task


async def _emit_deep_agent_heartbeat(
    progress_queue: asyncio.Queue,
    *,
    mini_agent_config: Any,
    invoke_task: asyncio.Task,
) -> None:
    interval = _deep_agent_heartbeat_seconds()
    while not invoke_task.done():
        await asyncio.sleep(interval)
        if invoke_task.done():
            return
        await _emit_progress(
            progress_queue,
            config=mini_agent_config,
            kind="progress_note",
            message="Still working on this planner step.",
            data={"phase": "deep_agent_heartbeat"},
        )


def _deep_agent_heartbeat_seconds() -> float:
    raw = os.environ.get("NULLION_DEEP_AGENT_HEARTBEAT_SECONDS", "45")
    try:
        return max(5.0, float(raw))
    except ValueError:
        return 45.0


def _stable_event_signature(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, (str, int, float, bool)):
        return json.dumps(value, ensure_ascii=True, sort_keys=True)
    if isinstance(value, dict):
        normalized = {str(key): _stable_event_signature(item) for key, item in sorted(value.items(), key=lambda pair: str(pair[0]))}
        return json.dumps(normalized, ensure_ascii=True, sort_keys=True)
    if isinstance(value, (list, tuple)):
        normalized_list = [_stable_event_signature(item) for item in value]
        return json.dumps(normalized_list, ensure_ascii=True, sort_keys=True)
    return f"<{type(value).__name__}>"


def _tool_call_signature(event: dict[str, Any]) -> str | None:
    if str(event.get("event") or "") != "on_tool_start":
        return None
    tool_name = str(event.get("name") or "").strip()
    if not tool_name:
        return None
    data = event.get("data")
    tool_input = data.get("input") if isinstance(data, dict) else None
    return f"{tool_name}:{_stable_event_signature(tool_input)}"


def _repeated_cycle_length(signatures: list[str], *, min_repeats: int, max_cycle_len: int) -> int | None:
    if len(signatures) < min_repeats:
        return None
    max_len = min(max_cycle_len, len(signatures) // min_repeats)
    for cycle_len in range(1, max_len + 1):
        window_len = cycle_len * min_repeats
        window = signatures[-window_len:]
        cycle = window[:cycle_len]
        if cycle * min_repeats == window:
            return cycle_len
    return None


class _DeepAgentToolLoopGuard:
    def __init__(self) -> None:
        self._min_repeats = integer_setting("NULLION_DEEP_AGENT_STALL_MIN_REPEATS", 3, minimum=2)
        self._max_cycle_len = integer_setting("NULLION_DEEP_AGENT_STALL_MAX_CYCLE_LEN", 6, minimum=1)
        min_events_default = self._min_repeats * 2
        self._min_events = integer_setting("NULLION_DEEP_AGENT_STALL_MIN_TOOL_EVENTS", min_events_default, minimum=self._min_repeats)
        history_cap_default = max(32, self._max_cycle_len * self._min_repeats * 2)
        self._history: deque[str] = deque(maxlen=integer_setting("NULLION_DEEP_AGENT_STALL_HISTORY_CAP", history_cap_default, minimum=8))

    def observe(self, event: dict[str, Any]) -> str | None:
        signature = _tool_call_signature(event)
        if signature is None:
            return None
        self._history.append(signature)
        if len(self._history) < self._min_events:
            return None
        signatures = list(self._history)
        cycle_len = _repeated_cycle_length(
            signatures,
            min_repeats=self._min_repeats,
            max_cycle_len=self._max_cycle_len,
        )
        if cycle_len is None:
            return None
        repeated_cycle = signatures[-cycle_len:]
        cycle_preview = ", ".join(signature.split(":", 1)[0] for signature in repeated_cycle[:3])
        return (
            "stalled_tool_loop_no_progress: repeated tool cycle detected "
            f"({self._min_repeats} repeats, cycle_len={cycle_len}). "
            f"Recent tools: {cycle_preview}"
        )


def _progress_update_from_deep_agent_event(event: dict[str, Any]) -> tuple[str, str, dict[str, Any] | None] | None:
    event_name = str(event.get("event") or "")
    name = str(event.get("name") or "")
    metadata = event.get("metadata") if isinstance(event.get("metadata"), dict) else {}
    node = str(metadata.get("langgraph_node") or name)
    if event_name == "on_chain_start" and node == "model":
        return "progress_note", "Planning next step.", {"phase": "model_start"}
    if event_name == "on_chain_start" and _looks_like_subagent_event(name, metadata):
        return "progress_note", f"Starting {_human_label(name)}.", {"phase": "subagent_start", "subagent": name}
    if event_name == "on_chain_end" and _looks_like_subagent_event(name, metadata):
        return "progress_note", f"{_human_label(name)} completed.", {"phase": "subagent_end", "subagent": name}
    if event_name == "on_chat_model_end":
        tool_names = _tool_names_from_chat_model_output((event.get("data") or {}).get("output"))
        if tool_names:
            return "progress_note", f"Planning tool use: {', '.join(tool_names[:3])}.", {"phase": "tool_plan", "tools": tool_names}
        return "progress_note", "Model step completed.", {"phase": "model_end"}
    if event_name == "on_tool_start":
        data = event.get("data") if isinstance(event.get("data"), dict) else {}
        return "progress_note", f"Calling {name}.", {
            "phase": "tool_start",
            "tool": name,
            "args_preview": _redacted_preview(data.get("input")),
        }
    if event_name == "on_tool_end":
        data = event.get("data") if isinstance(event.get("data"), dict) else {}
        output = data.get("output")
        if _tool_output_requires_approval(output):
            # Publish one approval after the dispatcher persists the suspension.
            return None
        if tool_output_failed(output):
            return "progress_note", f"{name} reported a recoverable failure.", {"phase": "tool_failed", "tool": name}
        return "progress_note", f"{name} completed.", {"phase": "tool_end", "tool": name}
    if event_name == "on_retry":
        return "progress_note", f"Retrying {_human_label(name)}.", {"phase": "retry", "name": name}
    return None


def _looks_like_subagent_event(name: str, metadata: dict[str, Any]) -> bool:
    label = " ".join(str(value or "") for value in (name, metadata.get("subagent"), metadata.get("agent_name"))).lower().strip()
    return "subagent" in label or label.endswith("_agent")


def _human_label(name: str) -> str:
    return str(name or "agent").replace("_", " ").replace("-", " ").strip() or "agent"


def _redacted_preview(value: Any, *, limit: int = 160) -> str | None:
    if value is None:
        return None
    if isinstance(value, dict):
        redacted = {}
        for key, item in value.items():
            key_text = str(key)
            if any(secret in key_text.lower() for secret in ("token", "secret", "password", "api_key", "key")):
                redacted[key_text] = "[redacted]"
            else:
                redacted[key_text] = item
        value = redacted
    text = str(value)
    return text if len(text) <= limit else text[: limit - 3].rstrip() + "..."


def _tool_output_requires_approval(output: Any) -> bool:
    payload = getattr(output, "output", output)
    if not isinstance(payload, dict):
        return False
    return payload.get("reason") == "approval_required" or bool(payload.get("requires_approval"))


def _tool_names_from_chat_model_output(output: Any) -> list[str]:
    names: list[str] = []
    for tool_call in getattr(output, "tool_calls", []) or []:
        if isinstance(tool_call, dict) and tool_call.get("name"):
            names.append(str(tool_call["name"]))
    return names


def _extract_response_text(response: Any) -> str:
    if isinstance(response, str):
        return response.strip()
    if isinstance(response, list):
        parts = [_extract_response_text(item) for item in response]
        return "".join(part for part in parts if part).strip()
    if isinstance(response, dict):
        text_value = response.get("text")
        if isinstance(text_value, str) and text_value.strip():
            return text_value.strip()
        for key in ("final", "final_text", "output", "content"):
            value = response.get(key)
            text = _extract_response_text(value)
            if text:
                return text
        messages = response.get("messages")
        if isinstance(messages, list):
            for message in reversed(messages):
                role = _message_role(message)
                if role and role not in {"ai", "assistant"}:
                    continue
                text = _extract_response_text(message)
                if text:
                    return text
    content = getattr(response, "content", None)
    if isinstance(content, str):
        return content.strip()
    if isinstance(content, list):
        parts: list[str] = []
        for block in content:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, dict) and isinstance(block.get("text"), str):
                parts.append(block["text"])
            elif hasattr(block, "text"):
                parts.append(str(block.text))
        return "".join(parts).strip()
    if hasattr(response, "messages"):
        return _extract_response_text({"messages": list(response.messages)})
    return ""


def _message_role(message: Any) -> str | None:
    if isinstance(message, dict):
        role = message.get("role") or message.get("type")
        return str(role).lower() if role else None
    role = getattr(message, "type", None) or getattr(message, "role", None)
    return str(role).lower() if role else None


def _pending_approval_from_tool_results(tool_results: list[Any]) -> dict[str, str | None] | None:
    from nullion.execution_outcome import latest_invocation_receipts

    for result in latest_invocation_receipts(tool_results):
        if getattr(result, "recovered_by", ()):
            continue
        output = getattr(result, "output", None)
        if not isinstance(output, dict):
            continue
        if output.get("reason") != "approval_required" and not output.get("requires_approval"):
            continue
        approval_id = output.get("approval_id")
        if approval_id:
            return {
                "message": f"Approval required before this delegated task can continue. Approval ID: {approval_id}",
                "approval_id": str(approval_id),
            }
        return {"message": "Approval required before this delegated task can continue.", "approval_id": None}
    return None


async def _emit_progress(
    queue: asyncio.Queue,
    *,
    config,
    kind: str,
    message: str | None,
    data: dict | None = None,
) -> None:
    from nullion.mini_agent_runner import ProgressUpdate

    try:
        queue.put_nowait(
            ProgressUpdate(
                agent_id=config.agent_id,
                task_id=config.task.task_id,
                group_id=config.task.group_id,
                kind=kind,
                message=message,
                data=data,
            )
        )
    except asyncio.QueueFull:
        logger.debug("DeepAgent progress queue full, dropping update")


def _emit_tool_progress(queue: asyncio.Queue, *, config, result: Any) -> None:
    if queue is None or should_suppress_tool_activity(result):
        return
    from nullion.mini_agent_runner import ProgressUpdate

    try:
        output = getattr(result, "output", None)
        data: dict[str, object] = {
            "tool_name": str(getattr(result, "tool_name", "") or "tool"),
            "tool_status": str(getattr(result, "status", "") or "unknown"),
        }
        if isinstance(output, dict):
            for key in ("path", "url", "title", "status_code", "content_type"):
                value = output.get(key)
                if value is not None:
                    data[key] = str(value)[:300]
        queue.put_nowait(
            ProgressUpdate(
                agent_id=config.agent_id,
                task_id=config.task.task_id,
                group_id=config.task.group_id,
                kind="tool_activity",
                message=format_tool_activity_line(result),
                data=data,
            )
        )
    except asyncio.QueueFull:
        logger.debug("DeepAgent tool progress queue full, dropping update")


async def _run_tool_registry_cleanup(tool_registry: Any, *, scope_id: str) -> None:
    cleanup = getattr(tool_registry, "run_cleanup_hooks", None)
    if cleanup is None:
        return
    loop = asyncio.get_event_loop()
    try:
        await loop.run_in_executor(None, lambda: cleanup(scope_id=scope_id))
    except Exception:
        logger.debug("Tool cleanup failed for scope %s", scope_id, exc_info=True)


__all__ = ["DeepAgentMiniAgentRunner"]
