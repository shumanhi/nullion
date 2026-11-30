"""LangChain adapters for Nullion models and tools.

LangChain and Deep Agents provide the supported mini-agent harness, while
Nullion remains responsible for policy, tool scopes, and delivery contracts.
"""

from __future__ import annotations

import json
import asyncio
import inspect
import os
from dataclasses import replace
from importlib.util import find_spec
from typing import Any
from uuid import uuid4

from nullion.response_fulfillment_contract import artifact_media_plain_replacement_guard_result
from nullion.tools import ToolInvocation, ToolResult


def langchain_available() -> bool:
    return find_spec("langchain") is not None or find_spec("langchain_core") is not None


def deepagents_available() -> bool:
    return find_spec("deepagents") is not None


def optional_agent_harness_status() -> dict[str, bool]:
    return {
        "langchain": langchain_available(),
        "deepagents": deepagents_available(),
    }


def nullion_tools_as_langchain_tools(
    tool_registry: Any,
    *,
    allowed_tools: list[str],
    principal_id: str,
    cleanup_scope: str,
    policy_store: Any = None,
    tool_result_callback: Any = None,
    tool_flow_context: dict[str, Any] | None = None,
) -> list[Any]:
    """Expose scoped Nullion tools as LangChain StructuredTool objects.

    Tool execution still flows through Nullion's registry/runtime boundary, so
    Sentinel policy and per-principal scopes remain the source of truth.
    """
    try:
        from langchain_core.tools import StructuredTool
    except Exception as exc:  # pragma: no cover - depends on optional package
        raise RuntimeError("LangChain tool adapter requires langchain-core") from exc

    from nullion import code_mode
    definitions = _scoped_tool_definitions(tool_registry, allowed_tools=allowed_tools)
    shared_tool_results: list[ToolResult] = []
    state = {"tool_registry":tool_registry, "messages":[], "principal_id":principal_id,
             "conversation_id":(tool_flow_context or {}).get("conversation_id",cleanup_scope),
             "user_message":(tool_flow_context or {}).get("original_user_message", ""),
             "runtime_store":policy_store,
             "code_mode_session_id":(tool_flow_context or {}).get("code_mode_session_id")}
    offered = code_mode.offer_code_mode(definitions, tool_registry, state=state, defer_control_visibility=True)
    composing = any(d['name'] == code_mode.TOOL_NAME for d in offered)
    scoped_names = {d['name'] for d in definitions}
    def fallbacks(definition):
        candidates = [str(tool) for tool in definition.get('fallback_tools', []) or []]
        if composing and code_mode._eligible(tool_registry, definition['name']):
            effect = tool_registry.get_spec(definition['name']).side_effect_class
            return [tool for tool in candidates if tool in scoped_names and code_mode._eligible(tool_registry, tool)
                    and tool_registry.get_spec(tool).side_effect_class is effect]
        return candidates
    direct = {definition['name']: _make_langchain_tool_coroutine(
        name=definition['name'], fallback_tools=fallbacks(definition),
        principal_id=principal_id, cleanup_scope=cleanup_scope, tool_registry=tool_registry,
        policy_store=policy_store, tool_result_callback=tool_result_callback,
        prior_tool_results=shared_tool_results, tool_flow_context=tool_flow_context) for definition in definitions}

    async def execute_program(arguments, *, saved_selection=None, approved_call=None):
        from nullion.code_mode import execute_async
        current = {**state, "tool_results":list(shared_tool_results)}
        current.pop('result', None)
        async def execute(current, blocks):
            for block in blocks:
                if block['name'] not in direct:
                    raise ValueError('Tool is outside this harness scope')
                resumed_invocation = None
                if approved_call is not None and block['id'] == approved_call['tool_use_id']:
                    if (block['name'] != approved_call['tool_name']
                            or block['input'] != approved_call['arguments']):
                        raise RuntimeError('The saved action no longer matches the approved call')
                    resumed_invocation = approved_call['invocation_id']
                definition = next(d for d in definitions if d['name'] == block['name'])
                selected = set((saved_selection['input'] if saved_selection else arguments).get('tool_names') or ())
                scoped_call = _make_langchain_tool_coroutine(name=block['name'],
                    fallback_tools=[tool for tool in fallbacks(definition) if tool in selected],
                    principal_id=principal_id, cleanup_scope=cleanup_scope, tool_registry=tool_registry,
                    policy_store=policy_store, tool_result_callback=tool_result_callback,
                    prior_tool_results=shared_tool_results, tool_flow_context=tool_flow_context,
                    render_model_result=False, invocation_id=resumed_invocation)
                await scoped_call(**block['input'])
            return {'tool_results':list(shared_tool_results)}
        selection = saved_selection or {'type':'tool_use', 'name':code_mode.TOOL_NAME,
            'id':'lc-program-'+uuid4().hex, 'input':arguments}
        update = await execute_async(current, [selection], execute=execute, render_model_message=False)
        state.update(update)
        summary = update['tool_results'][-1]
        shared_tool_results.append(summary)
        if tool_result_callback is not None:
            tool_result_callback(summary)
        from nullion.agent_orchestrator import _tool_result_message_payload
        payload = _tool_result_message_payload(summary)
        visuals = update.get('code_mode_visual_reference_blocks') or []
        return [{'type':'text','text':payload}, *visuals] if visuals else payload

    async def run_program(**arguments):
        if set(arguments) - {'code', 'tool_names', 'output_fields'}:
            raise ValueError('Unexpected Code Mode arguments')
        return await execute_program(arguments)

    def native_coroutine(name):
        async def run(**arguments):
            denial = code_mode.observation_denial(tool_registry,name,'lc-observation-'+uuid4().hex,shared_tool_results)
            if denial is not None:
                shared_tool_results.append(denial)
                if tool_result_callback is not None: tool_result_callback(denial)
                return _tool_result_text(denial)
            return await direct[name](**arguments)
        if composing:
            run._nullion_code_mode_visible = lambda: not code_mode.enabled() or code_mode.observation_ready(tool_registry,name,shared_tool_results)
        return run

    async def resume_program():
        identity = state.get('code_mode_session_id')
        if not identity:
            return
        from nullion.approvals import ApprovalStatus, requires_exact_tool_review
        from nullion.code_mode_sessions import SessionJournal, checkpoint_reference
        from nullion.redaction import redact_value

        saved = SessionJournal(state).read(identity)
        if saved['phase'] != 'approval':
            raise RuntimeError('Saved Code Mode program is not resumable')
        approval = policy_store.get_approval_request(saved['approval_id']) if policy_store else None
        if approval is None or approval.status is not ApprovalStatus.APPROVED or approval.requested_by != principal_id:
            raise RuntimeError('Saved Code Mode program is awaiting its approval')
        suspended = policy_store.get_suspended_turn(approval.approval_id)
        rows = (suspended.pending_tool_calls if suspended else ()) or ()
        approved_call = None
        if requires_exact_tool_review(approval):
            context = approval.context or {}
            if checkpoint_reference(rows) == identity:
                approved_call = next((row for row in rows
                    if row.get('tool_use_id') == saved['pending']['id']
                    and row.get('status') == 'denied'
                    and row.get('output', {}).get('approval_id') == approval.approval_id
                    and row.get('invocation_id') == context.get('approval_invocation_id')
                    and row.get('tool_name') == (context.get('tool_name') or approval.resource)
                    and isinstance(row.get('arguments'), dict)
                    and redact_value(row['arguments']) == context.get('tool_arguments')), None)
            if approved_call is None:
                raise RuntimeError('Saved Code Mode program has no matching approved action')
        for row in rows:
            if not any(r.invocation_id == row.get('invocation_id') for r in shared_tool_results):
                retained = ToolResult(row['invocation_id'], row['tool_name'], row['status'], row['output'],
                    row.get('error'), recovered_by=tuple(row.get('recovered_by') or ()),
                    response_requirements=row.get('response_requirements'))
                shared_tool_results.append(retained)
                state.setdefault('invocation_metadata', {})[retained.invocation_id] = {
                    'tool_use_id': row.get('tool_use_id'), 'arguments': row.get('arguments')}
                if tool_result_callback is not None:
                    tool_result_callback(retained)
        await execute_program({}, saved_selection=saved['selected'], approved_call=approved_call)

    run_program._nullion_code_mode_resume = resume_program
    run_program._nullion_code_mode_finish = lambda: code_mode.finish_request(state)
    return [StructuredTool.from_function(
        coroutine=run_program if definition['name'] == code_mode.TOOL_NAME else native_coroutine(definition['name']),
        name=definition['name'], description=_enhanced_tool_description(definition),
        args_schema=_normalized_input_schema(definition), metadata=_tool_metadata(definition))
        for definition in offered]



def nullion_client_as_langchain_chat_model(client: Any, *, default_max_tokens: int | None = None) -> Any:
    """Wrap a Nullion model client as a LangChain chat model.

    The wrapped client must expose Nullion's normalized ``create`` interface:
    ``create(messages=[...], tools=[...], max_tokens=..., system=...)`` and
    return normalized content blocks with ``text`` and ``tool_use`` entries.
    """
    try:
        from langchain_core.language_models.chat_models import BaseChatModel
        from langchain_core.messages import AIMessage, BaseMessage, HumanMessage, SystemMessage, ToolMessage
        from langchain_core.outputs import ChatGeneration, ChatResult
        from pydantic import ConfigDict, Field
    except Exception as exc:  # pragma: no cover - depends on optional package
        raise RuntimeError("LangChain model adapter requires langchain-core") from exc

    tokens_default = default_max_tokens

    class NullionChatModel(BaseChatModel):
        model_config = ConfigDict(arbitrary_types_allowed=True)

        nullion_client: Any = Field(exclude=True)
        default_max_tokens: int | None = tokens_default
        bound_tools: tuple[Any, ...] = ()

        @property
        def _llm_type(self) -> str:
            return "nullion-chat-model"

        def bind_tools(self, tools, *, tool_choice: str | None = None, **kwargs: Any):
            del tool_choice, kwargs
            return self.model_copy(update={"bound_tools": tuple(tools or ())})

        def _generate(
            self,
            messages: list[BaseMessage],
            stop: list[str] | None = None,
            run_manager: Any = None,
            **kwargs: Any,
        ) -> ChatResult:
            del stop, run_manager
            response = _run_sync(
                _call_nullion_model(
                    self.nullion_client,
                    messages=messages,
                    tools=tuple(kwargs.get("tools") or self.bound_tools),
                    default_max_tokens=self.default_max_tokens,
                    message_types=(AIMessage, HumanMessage, SystemMessage, ToolMessage),
                )
            )
            return _chat_result_from_nullion_response(response)

        async def _agenerate(
            self,
            messages: list[BaseMessage],
            stop: list[str] | None = None,
            run_manager: Any = None,
            **kwargs: Any,
        ) -> ChatResult:
            del stop, run_manager
            response = await _call_nullion_model(
                self.nullion_client,
                messages=messages,
                tools=tuple(kwargs.get("tools") or self.bound_tools),
                default_max_tokens=self.default_max_tokens,
                message_types=(AIMessage, HumanMessage, SystemMessage, ToolMessage),
            )
            return _chat_result_from_nullion_response(response)

    return NullionChatModel(nullion_client=client, default_max_tokens=default_max_tokens)


def _scoped_tool_definitions(tool_registry: Any, *, allowed_tools: list[str]) -> list[dict[str, Any]]:
    if not allowed_tools:
        return []
    try:
        return list(tool_registry.list_tool_definitions(allowed=allowed_tools))
    except TypeError:
        definitions = list(tool_registry.list_tool_definitions())
        allowed = set(allowed_tools)
        return [definition for definition in definitions if definition.get("name") in allowed]
    except Exception:
        return []


def _normalized_input_schema(tool_definition: dict[str, Any]) -> dict[str, Any]:
    schema = tool_definition.get("input_schema")
    if not isinstance(schema, dict):
        return {"type": "object", "properties": {}}
    normalized = dict(schema)
    normalized.setdefault("type", "object")
    normalized.setdefault("properties", {})
    return normalized


def _make_langchain_tool_coroutine(
    *,
    name: str,
    fallback_tools: list[str],
    principal_id: str,
    cleanup_scope: str,
    tool_registry: Any,
    policy_store: Any,
    tool_result_callback: Any,
    prior_tool_results: list[ToolResult],
    tool_flow_context: dict[str, Any] | None = None,
    render_model_result: bool = True,
    invocation_id: str | None = None,
):
    async def _run_direct(**kwargs: Any) -> str | list[dict[str, Any]]:
        invocation = ToolInvocation(
            invocation_id=invocation_id or f"lc-{uuid4().hex[:12]}",
            tool_name=name,
            principal_id=principal_id,
            arguments=dict(kwargs),
            capsule_id=cleanup_scope,
            flow_context=dict(tool_flow_context) if tool_flow_context is not None else None,
        )
        from nullion.code_mode import enabled as code_mode_enabled, remember_unconfirmed_write, unconfirmed_write_retry
        from nullion.tools import with_observed_artifact_reference_urls
        invocation = with_observed_artifact_reference_urls(invocation, prior_tool_results, registry=tool_registry)
        result = unconfirmed_write_retry(invocation, kwargs, prior_tool_results) if code_mode_enabled() else None
        if result is None:
            result = artifact_media_plain_replacement_guard_result(invocation, prior_tool_results,
                required_embedded_media_extensions=(tool_flow_context or {}).get("required_embedded_media_extensions"))
        if result is None:
            from nullion.artifact_lifecycle import artifact_read_reference_recovery
            result = artifact_read_reference_recovery(invocation, prior_tool_results, registry=tool_registry)
        if result is None:
            result = await asyncio.to_thread(_invoke_nullion_tool, invocation,
                tool_registry=tool_registry, policy_store=policy_store)
        result = _with_replayable_artifact_arguments(result, invocation.arguments)
        emitted_results = [result]
        unknown_write = code_mode_enabled() and remember_unconfirmed_write(result, tool_registry.get_spec(name), kwargs)
        if not unknown_write and _result_allows_fallback(result):
            for fallback_name in fallback_tools:
                fallback_invocation = ToolInvocation(
                    invocation_id=f"lc-{uuid4().hex[:12]}",
                    tool_name=fallback_name,
                    principal_id=principal_id,
                    arguments=dict(kwargs),
                    capsule_id=cleanup_scope,
                    flow_context=dict(tool_flow_context) if tool_flow_context is not None else None,
                )
                prior = [*prior_tool_results, *emitted_results]
                fallback_invocation = with_observed_artifact_reference_urls(fallback_invocation, prior, registry=tool_registry)
                fallback_result = unconfirmed_write_retry(fallback_invocation, kwargs, prior) if code_mode_enabled() else None
                if fallback_result is None:
                    fallback_result = artifact_media_plain_replacement_guard_result(fallback_invocation, prior,
                        required_embedded_media_extensions=(tool_flow_context or {}).get("required_embedded_media_extensions"))
                if fallback_result is None:
                    fallback_result = await asyncio.to_thread(_invoke_nullion_tool, fallback_invocation,
                        tool_registry=tool_registry, policy_store=policy_store)
                fallback_result = _with_replayable_artifact_arguments(fallback_result, fallback_invocation.arguments)
                emitted_results.append(fallback_result)
                unconfirmed = code_mode_enabled() and remember_unconfirmed_write(
                    fallback_result, tool_registry.get_spec(fallback_name), kwargs)
                if unconfirmed or not _result_allows_fallback(fallback_result):
                    if fallback_result.status == 'completed':
                        result.recovered_by = tuple(dict.fromkeys([*result.recovered_by,fallback_result.invocation_id]))
                    result = fallback_result
                    break
        content = _tool_result_content(result) if render_model_result else ''
        prior_tool_results.extend(emitted_results)
        if tool_result_callback is not None:
            for emitted_result in emitted_results:
                tool_result_callback(emitted_result)
        return content

    async def _run_nullion_tool(**kwargs: Any) -> str | list[dict[str, Any]]:
        return await _run_direct(**kwargs)

    return _run_nullion_tool


def _with_replayable_artifact_arguments(result: ToolResult, arguments: dict[str, Any]) -> ToolResult:
    output = result.output if isinstance(result.output, dict) else {}
    if str(getattr(result, "tool_name", "") or "") != "spreadsheet_create":
        return result
    if str(getattr(result, "status", "") or "").strip().lower() not in {"failed", "failure", "error"}:
        return result
    if str(output.get("reason") or "").strip() != "remote_image_paths_not_supported":
        return result
    if "invocation_arguments" in output:
        return result
    enriched_output = dict(output)
    enriched_output["invocation_arguments"] = dict(arguments)
    return replace(result, output=enriched_output)


def _invoke_nullion_tool(
    invocation: ToolInvocation,
    *,
    tool_registry: Any,
    policy_store: Any,
) -> ToolResult:
    from nullion.tools import ToolSideEffectClass
    try:
        read = tool_registry.get_spec(invocation.tool_name).side_effect_class is ToolSideEffectClass.READ
    except (AttributeError, KeyError):
        read = False
    attempts = max(1, _tool_retry_attempts()) if read else 1
    last_exc: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            if policy_store is None:
                return tool_registry.invoke(invocation)
            from nullion.runtime import invoke_tool

            return invoke_tool(policy_store, invocation, registry=tool_registry)
        except Exception as exc:
            last_exc = exc
            if attempt >= attempts:
                break
    error = str(last_exc) if last_exc is not None else "tool invocation failed"
    return ToolResult(
        invocation.invocation_id,
        invocation.tool_name,
        "failed",
        {"error": error or last_exc.__class__.__name__},
        error=error or last_exc.__class__.__name__,
    )


def _tool_retry_attempts() -> int:
    raw = os.environ.get("NULLION_LANGCHAIN_TOOL_RETRIES", "2")
    try:
        return max(1, int(raw))
    except ValueError:
        return 2


def _result_allows_fallback(result: ToolResult) -> bool:
    output = result.output if isinstance(result.output, dict) else {}
    from nullion.tool_repair_contract import tool_repair_kind
    if tool_repair_kind(result):
        return False
    if output.get("reason") in {"approval_required", "code_mode_unknown_write_outcome"} or output.get("requires_approval"):
        return False
    if output.get("reason") == "request_plan_conflict" and output.get("executed") is False:
        # Preflight rejected the proposal, not this implementation. An
        # alternate tool must not receive the same rejected arguments before
        # the model corrects them or answers the clarification.
        return False
    return str(result.status).lower() in {"failed", "failure", "error"} or bool(result.error)


def _tool_result_text(result: ToolResult) -> str:
    from nullion.tool_repair_contract import tool_repair_kind
    if tool_repair_kind(result):
        return json.dumps({'status': result.status, 'output': result.output, 'error': result.error}, ensure_ascii=True)
    if result.error:
        return result.error
    output = result.output
    if isinstance(output, str):
        return output
    try:
        return json.dumps(output, ensure_ascii=True)
    except TypeError:
        return str(output)


def _tool_result_content(result: ToolResult) -> str | list[dict[str, Any]]:
    from nullion.agent_orchestrator import _tool_result_visual_reference_blocks
    visuals = _tool_result_visual_reference_blocks(result)
    if visuals:
        result.output['visual_preview_delivered'] = True
        return [{'type':'text','text':_tool_result_text(result)}, *visuals]
    return _tool_result_text(result)


def _reference_images(content: Any) -> list[dict[str, Any]]:
    return [block for block in content if isinstance(block,dict) and block.get('type')=='image'
        and isinstance(block.get('source'),dict)] if isinstance(content,list) else []


async def _call_nullion_model(
    client: Any,
    *,
    messages: list[Any],
    tools: tuple[Any, ...],
    default_max_tokens: int | None,
    message_types: tuple[type, type, type, type],
) -> dict[str, Any]:
    lc_messages, system = _nullion_messages_from_langchain_messages(messages, message_types=message_types)
    create_kwargs: dict[str, Any] = {
        "messages": lc_messages,
        "tools": [_tool_definition_from_langchain_tool(tool) for tool in tools
            if not callable(visible := getattr(getattr(tool, 'coroutine', None), '_nullion_code_mode_visible', None))
            or visible()],
        "max_tokens": default_max_tokens,
        "system": system,
    }
    create = getattr(client, "create")
    attempts = max(1, _model_retry_attempts())
    last_exc: Exception | None = None
    for attempt in range(1, attempts + 1):
        try:
            from nullion.research_budget import prepare_model_request, current_budget
            budget = current_budget()
            if budget is not None and budget.exhausted_writer():
                budget.writer_forced_stop = True
                return {'content': [{'type': 'text', 'text':
                    'The research allowance was reached. Completed source evidence was retained; unresolved facts remain unverified.'}],
                    'stop_reason': 'end_turn'}
            options = dict(create_kwargs)
            model_attempt = prepare_model_request(options)
            timeout = _model_call_timeout_seconds()
            if model_attempt is not None and model_attempt.time_limit is not None:
                timeout = min(timeout, model_attempt.time_limit)
            return await asyncio.wait_for(_call_create(create, options), timeout=max(.1, timeout))
        except Exception as exc:
            last_exc = exc
            if attempt >= attempts:
                break
            await asyncio.sleep(min(0.25 * attempt, 1.0))
    assert last_exc is not None
    raise last_exc


async def _call_create(create: Any, create_kwargs: dict[str, Any]) -> dict[str, Any]:
    if inspect.iscoroutinefunction(create):
        return await create(**create_kwargs)
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, lambda: create(**create_kwargs))


def _model_retry_attempts() -> int:
    raw = os.environ.get("NULLION_LANGCHAIN_MODEL_RETRIES", "2")
    try:
        return max(1, int(raw))
    except ValueError:
        return 2


def _model_call_timeout_seconds() -> float:
    raw = os.environ.get("NULLION_LANGCHAIN_MODEL_CALL_TIMEOUT_SECONDS", "90")
    try:
        return max(0.01, float(raw))
    except ValueError:
        return 90.0


def _nullion_messages_from_langchain_messages(
    messages: list[Any],
    *,
    message_types: tuple[type, type, type, type],
) -> tuple[list[dict[str, Any]], str | None]:
    AIMessage, HumanMessage, SystemMessage, ToolMessage = message_types
    system_parts: list[str] = []
    converted: list[dict[str, Any]] = []
    for message in messages:
        if isinstance(message, SystemMessage):
            text = _message_text(message.content)
            if text:
                system_parts.append(text)
            continue
        if isinstance(message, HumanMessage):
            converted.append({"role": "user", "content": [
                {"type": "text", "text": _message_text(message.content)}, *_reference_images(message.content)]})
            continue
        if isinstance(message, ToolMessage):
            converted.append(
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": str(getattr(message, "tool_call_id", "") or ""),
                            "content": [{"type": "text", "text": _message_text(message.content)}],
                        },
                        *_reference_images(message.content),
                    ],
                }
            )
            continue
        if isinstance(message, AIMessage):
            content: list[dict[str, Any]] = []
            text = _message_text(message.content)
            if text:
                content.append({"type": "text", "text": text})
            for tool_call in getattr(message, "tool_calls", []) or []:
                content.append(
                    {
                        "type": "tool_use",
                        "id": str(tool_call.get("id") or f"tool-{uuid4().hex[:8]}"),
                        "name": str(tool_call.get("name") or ""),
                        "input": dict(tool_call.get("args") or {}),
                    }
                )
            if getattr(message, "invalid_tool_calls", None):
                content.append({"type": "text", "text":
                    "Tool argument protocol correction required: the preceding invalid calls were not executed. "
                    "Return complete tool arguments matching the registered schema; split long work into "
                    "complete calls and reuse existing source results."})
            converted.append({"role": "assistant", "content": content or [{"type": "text", "text": ""}]})
            continue
        converted.append({"role": "user", "content": [{"type": "text", "text": _message_text(getattr(message, "content", ""))}]})
    system = "\n\n".join(part for part in system_parts if part).strip() or None
    return converted, system


def _message_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for block in content:
            if isinstance(block, str):
                parts.append(block)
            elif isinstance(block, dict):
                if isinstance(block.get("text"), str):
                    parts.append(block["text"])
                elif isinstance(block.get("content"), str):
                    parts.append(block["content"])
            elif hasattr(block, "text"):
                parts.append(str(block.text))
        return "".join(parts)
    return str(content or "")


def _tool_definition_from_langchain_tool(tool: Any) -> dict[str, Any]:
    if isinstance(tool, dict):
        if "input_schema" in tool:
            return dict(tool)
        function = tool.get("function")
        if isinstance(function, dict):
            return {
                "name": str(function.get("name") or tool.get("name") or ""),
                "description": str(function.get("description") or ""),
                "input_schema": function.get("parameters") or {"type": "object", "properties": {}},
            }
        return {
            "name": str(tool.get("name") or ""),
            "description": str(tool.get("description") or ""),
            "input_schema": tool.get("args_schema") or tool.get("input_schema") or {"type": "object", "properties": {}},
        }
    return {
        "name": str(getattr(tool, "name", "")),
        "description": str(getattr(tool, "description", "") or ""),
        "input_schema": _args_schema_from_langchain_tool(tool),
    }


def _args_schema_from_langchain_tool(tool: Any) -> dict[str, Any]:
    args_schema = getattr(tool, "args_schema", None)
    if isinstance(args_schema, dict):
        return args_schema
    if args_schema is not None and hasattr(args_schema, "model_json_schema"):
        return args_schema.model_json_schema()
    args = getattr(tool, "args", None)
    if isinstance(args, dict):
        return {"type": "object", "properties": args}
    return {"type": "object", "properties": {}}


def _enhanced_tool_description(tool_definition: dict[str, Any]) -> str:
    name = str(tool_definition.get("name") or "")
    base = str(tool_definition.get("description") or "").strip()
    group = _tool_group_for_name(name)
    tags = _normalized_capability_tags(tool_definition)
    capability_text = f" Capabilities: {', '.join(tags)}." if tags else ""
    suffix = (
        f"Nullion scoped tool. Group: {group}.{capability_text} "
        "Sentinel policy and approval checks still apply."
    )
    return f"{base}\n\n{suffix}" if base else suffix


def _tool_metadata(tool_definition: dict[str, Any]) -> dict[str, Any]:
    name = str(tool_definition.get("name") or "")
    return {
        "nullion_tool_group": _tool_group_for_name(name),
        "capability_tags": _normalized_capability_tags(tool_definition),
        "side_effect_class": str(tool_definition.get("side_effect_class") or ""),
        "risk_level": str(tool_definition.get("risk_level") or ""),
        "requires_approval": bool(tool_definition.get("requires_approval")),
    }


def _normalized_capability_tags(tool_definition: dict[str, Any]) -> list[str]:
    tags = tool_definition.get("capability_tags")
    if not isinstance(tags, (list, tuple, set, frozenset)):
        return []
    return list(
        dict.fromkeys(
            str(tag).strip().lower()
            for tag in tags
            if isinstance(tag, str) and tag.strip()
        )
    )


def _tool_group_for_name(name: str) -> str:
    lowered = str(name or "").lower()
    if lowered.startswith("browser_"):
        return "browser"
    if lowered in {"web_search", "web_fetch"}:
        return "research"
    if lowered in {
        "document_create",
        "file_write",
        "pdf_create",
        "pdf_edit",
        "presentation_create",
        "render",
        "image_generate",
        "spreadsheet_create",
    } or "screenshot" in lowered:
        return "artifact"
    if lowered in {"file_read", "file_search", "workspace_summary"}:
        return "repo_analysis"
    if "approval" in lowered:
        return "approval"
    if "service" in lowered or "doctor" in lowered or "health" in lowered:
        return "doctor"
    return "general"


def _chat_result_from_nullion_response(response: dict[str, Any]):
    from langchain_core.messages import AIMessage
    from langchain_core.outputs import ChatGeneration, ChatResult

    content_blocks = response.get("content") or []
    text_parts: list[str] = []
    tool_calls: list[dict[str, Any]] = []
    invalid_tool_calls: list[dict[str, Any]] = []
    if isinstance(content_blocks, str):
        text_parts.append(content_blocks)
    elif isinstance(content_blocks, list):
        for block in content_blocks:
            if isinstance(block, str):
                text_parts.append(block)
                continue
            if not isinstance(block, dict):
                continue
            if block.get("type") == "text":
                text_parts.append(str(block.get("text") or ""))
            elif block.get("type") == "tool_use":
                completion = response.get("completion")
                invalid = isinstance(block.get("input_error"), dict) or (
                    isinstance(completion, dict) and completion.get("status") == "incomplete")
                if invalid:
                    invalid_tool_calls.append({"name": str(block.get("name") or ""),
                        "id": str(block.get("id") or f"tool-{uuid4().hex[:8]}"), "args": None,
                        "error": "Incomplete or malformed tool arguments; this call was not executed."})
                    continue
                tool_calls.append(
                    {
                        "name": str(block.get("name") or ""),
                        "args": dict(block.get("input") or {}),
                        "id": str(block.get("id") or f"tool-{uuid4().hex[:8]}"),
                    }
                )
    if invalid_tool_calls and not tool_calls:
        text_parts.append("The model returned an incomplete or malformed tool call. That call was not executed.")
    message = AIMessage(content="".join(text_parts), tool_calls=tool_calls,
        invalid_tool_calls=invalid_tool_calls)
    return ChatResult(generations=[ChatGeneration(message=message)])


def _run_sync(awaitable: Any) -> Any:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(awaitable)
    raise RuntimeError("Synchronous LangChain model calls are not supported inside an active event loop")


__all__ = [
    "deepagents_available",
    "langchain_available",
    "nullion_client_as_langchain_chat_model",
    "nullion_tools_as_langchain_tools",
    "optional_agent_harness_status",
]
