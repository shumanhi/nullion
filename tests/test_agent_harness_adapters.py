from __future__ import annotations
from tests.workflow_provider_protocol import workflow_provider_reply

import asyncio
from pathlib import Path
from types import SimpleNamespace
import time

import pytest

from nullion.langchain_adapters import nullion_tools_as_langchain_tools, optional_agent_harness_status
from nullion.mini_agent_runner import MiniAgentConfig, MiniAgentRunner
from nullion.context_bus import ContextBus
from nullion.task_queue import TaskPriority, TaskRecord, TaskResult, TaskStatus
from nullion.tools import ToolResult


def test_optional_agent_harness_status_is_stable() -> None:
    status = optional_agent_harness_status()

    assert set(status) == {"langchain", "deepagents"}
    assert isinstance(status["langchain"], bool)
    assert isinstance(status["deepagents"], bool)


@pytest.mark.asyncio
async def test_langchain_tool_adapter_invokes_nullion_registry() -> None:
    calls = []

    class Registry:
        def list_tool_definitions(self, *, allowed):
            return [
                {
                    "name": name,
                    "description": f"Run {name}",
                    "input_schema": {
                        "type": "object",
                        "properties": {"path": {"type": "string"}},
                        "required": ["path"],
                    },
                    "capability_tags": ["filesystem", "read"],
                    "side_effect_class": "read",
                    "risk_level": "low",
                    "requires_approval": False,
                }
                for name in allowed
            ]

        def invoke(self, invocation):
            calls.append(invocation)
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"path": invocation.arguments["path"]})

    tools = nullion_tools_as_langchain_tools(
        Registry(),
        allowed_tools=["file_read"],
        principal_id="workspace:demo",
        cleanup_scope="task-1",
    )

    assert [tool.name for tool in tools] == ["file_read"]
    assert "Group: repo_analysis" in tools[0].description
    assert "Capabilities: filesystem, read." in tools[0].description
    assert tools[0].metadata == {
        "nullion_tool_group": "repo_analysis",
        "capability_tags": ["filesystem", "read"],
        "side_effect_class": "read",
        "risk_level": "low",
        "requires_approval": False,
    }
    assert await tools[0].ainvoke({"path": "/tmp/a.txt"}) == '{"path": "/tmp/a.txt"}'
    assert calls[0].principal_id == "workspace:demo"
    assert calls[0].capsule_id == "task-1"


@pytest.mark.asyncio
async def test_langchain_model_adapter_retries_transient_failures(monkeypatch) -> None:
    from langchain_core.messages import HumanMessage

    from nullion.langchain_adapters import nullion_client_as_langchain_chat_model
    from nullion.model_clients import ModelClientResponseError

    monkeypatch.setenv("NULLION_LANGCHAIN_MODEL_RETRIES", "2")

    class FlakyClient:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            self.calls += 1
            if self.calls == 1:
                raise ModelClientResponseError("service_unavailable", retryable=True)
            return {"content": [{"type": "text", "text": "recovered"}]}

    client = FlakyClient()
    model = nullion_client_as_langchain_chat_model(client)

    response = await model.ainvoke([HumanMessage(content="hello")])

    assert response.content == "recovered"
    assert client.calls == 2


@pytest.mark.asyncio
async def test_langchain_model_adapter_bounds_stuck_model_calls(monkeypatch) -> None:
    from langchain_core.messages import HumanMessage

    from nullion.langchain_adapters import nullion_client_as_langchain_chat_model

    monkeypatch.setenv("NULLION_LANGCHAIN_MODEL_RETRIES", "1")
    monkeypatch.setenv("NULLION_LANGCHAIN_MODEL_CALL_TIMEOUT_SECONDS", "0.05")

    class StuckClient:
        async def create(self, **kwargs):  # noqa: ANN003
            await asyncio.sleep(5)
            return {"content": [{"type": "text", "text": "too late"}]}

    class ReadyClient:
        async def create(self, **kwargs):  # noqa: ANN003
            return {"content": [{"type": "text", "text": "ready"}]}

    # The first call in a process also loads LangChain's lazy modules. Keep that
    # one-time cost out of the limit, which measures the stuck call only.
    monkeypatch.setenv("NULLION_LANGCHAIN_MODEL_CALL_TIMEOUT_SECONDS", "10")
    await nullion_client_as_langchain_chat_model(ReadyClient()).ainvoke([HumanMessage(content="hello")])
    monkeypatch.setenv("NULLION_LANGCHAIN_MODEL_CALL_TIMEOUT_SECONDS", "0.05")
    model = nullion_client_as_langchain_chat_model(StuckClient())

    started_at = time.perf_counter()
    with pytest.raises(asyncio.TimeoutError):
        await model.ainvoke([HumanMessage(content="hello")])

    assert time.perf_counter() - started_at < 0.5


@pytest.mark.asyncio
async def test_langchain_tool_adapter_retries_transient_registry_failures(monkeypatch) -> None:
    monkeypatch.setenv("NULLION_LANGCHAIN_TOOL_RETRIES", "2")

    class Registry:
        def __init__(self) -> None:
            self.calls = 0

        def list_tool_definitions(self, *, allowed):
            return [
                {
                    "name": "file_read",
                    "description": "Read file",
                    "input_schema": {"type": "object", "properties": {"path": {"type": "string"}}},
                }
            ]

        def get_spec(self, name):
            from nullion.tools import ToolSideEffectClass
            return SimpleNamespace(side_effect_class=ToolSideEffectClass.READ)

        def invoke(self, invocation):
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("temporary tool failure")
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"content": "ok"})

    registry = Registry()
    tools = nullion_tools_as_langchain_tools(
        registry,
        allowed_tools=["file_read"],
        principal_id="workspace:demo",
        cleanup_scope="task-1",
    )

    assert await tools[0].ainvoke({"path": "/tmp/a.txt"}) == '{"content": "ok"}'
    assert registry.calls == 2


@pytest.mark.asyncio
async def test_langchain_tool_adapter_uses_declared_fallback_tools() -> None:
    results = []

    class Registry:
        def __init__(self) -> None:
            self.calls = []

        def list_tool_definitions(self, *, allowed):
            return [
                {
                    "name": "primary_lookup",
                    "description": "Primary lookup",
                    "fallback_tools": ["fallback_lookup"],
                    "input_schema": {"type": "object", "properties": {"query": {"type": "string"}}},
                }
            ]

        def invoke(self, invocation):
            self.calls.append(invocation.tool_name)
            if invocation.tool_name == "primary_lookup":
                return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {"error": "down"}, error="down")
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"answer": "fallback"})

    registry = Registry()
    tools = nullion_tools_as_langchain_tools(
        registry,
        allowed_tools=["primary_lookup"],
        principal_id="workspace:demo",
        cleanup_scope="task-1",
        tool_result_callback=results.append,
    )

    assert await tools[0].ainvoke({"query": "x"}) == '{"answer": "fallback"}'
    assert registry.calls == ["primary_lookup", "fallback_lookup"]
    assert [result.tool_name for result in results] == ["primary_lookup", "fallback_lookup"]


@pytest.mark.asyncio
async def test_langchain_tool_adapter_does_not_fallback_on_approval_required() -> None:
    class Registry:
        def __init__(self) -> None:
            self.calls = []

        def list_tool_definitions(self, *, allowed):
            return [
                {
                    "name": "web_fetch",
                    "description": "Fetch web page",
                    "fallback_tools": ["web_search"],
                    "input_schema": {"type": "object", "properties": {"url": {"type": "string"}}},
                }
            ]

        def invoke(self, invocation):
            self.calls.append(invocation.tool_name)
            return ToolResult(
                invocation.invocation_id,
                invocation.tool_name,
                "denied",
                {"reason": "approval_required", "approval_id": "ap-1"},
                error="Approval required",
            )

    registry = Registry()
    tools = nullion_tools_as_langchain_tools(
        registry,
        allowed_tools=["web_fetch"],
        principal_id="workspace:demo",
        cleanup_scope="task-1",
    )

    assert await tools[0].ainvoke({"url": "https://example.com"}) == "Approval required"
    assert registry.calls == ["web_fetch"]


@pytest.mark.asyncio
async def test_mini_agent_runner_delegates_to_deepagents(monkeypatch) -> None:
    from nullion.deep_agent_runner import DeepAgentMiniAgentRunner

    async def fake_run(self, config, **kwargs):
        return TaskResult(config.task.task_id, "success", output="deep done")

    monkeypatch.setattr(DeepAgentMiniAgentRunner, "run", fake_run)

    task = TaskRecord(
        task_id="task-1",
        group_id="group-1",
        conversation_id="conv-1",
        principal_id="workspace:demo",
        title="Test",
        description="Run the deep backend",
        status=TaskStatus.QUEUED,
        priority=TaskPriority.NORMAL,
        allowed_tools=[],
        dependencies=[],
    )

    result = await MiniAgentRunner().run(
        MiniAgentConfig(agent_id="agent-1", task=task),
        anthropic_client=SimpleNamespace(),
        tool_registry=SimpleNamespace(),
        policy_store=None,
        approval_store=None,
        context_bus=SimpleNamespace(),
        progress_queue=asyncio.Queue(),
    )

    assert result.status == "success"
    assert result.output == "deep done"


def test_langchain_adapter_keeps_replayable_arguments_for_remote_spreadsheet_image_failure() -> None:
    from nullion.langchain_adapters import _with_replayable_artifact_arguments
    from nullion.tools import ToolResult

    result = ToolResult(
        "inv-1",
        "spreadsheet_create",
        "failed",
        {
            "reason": "remote_image_paths_not_supported",
            "remote_image_urls": ["https://example.com/image"],
        },
        "spreadsheet_create image_paths and screenshot_paths must be local artifact file paths.",
    )

    result.response_requirements = {'_native_artifact_media': {'version': 1, 'extension': '.xlsx', 'required': False}}
    result.recovered_by = ('prior-repair',)
    enriched = _with_replayable_artifact_arguments(
        result,
        {
            "rows": [{"Title": "Item", "image_path": "https://example.com/image"}],
            "output_path": "items.xlsx",
        },
    )

    assert enriched.output["invocation_arguments"]["rows"][0]["image_path"] == "https://example.com/image"
    assert enriched.error == result.error
    assert enriched.response_requirements == result.response_requirements
    assert enriched.recovered_by == result.recovered_by


@pytest.mark.asyncio
async def test_orchestrator_can_resume_paused_delegated_task(monkeypatch) -> None:
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.task_queue import TaskGroup, TaskRegistry

    seen_descriptions: list[str] = []

    async def fake_run(self, config, **kwargs):
        seen_descriptions.append(config.task.description)
        return TaskResult(config.task.task_id, "success", output="resumed")

    class Pool:
        async def acquire(self, **kwargs):
            return SimpleNamespace(agent_id="agent-resume")

        def release(self, agent) -> None:
            pass

    monkeypatch.setattr(MiniAgentRunner, "run", fake_run)

    task = TaskRecord(
        task_id="task-resume",
        group_id="group-resume",
        conversation_id="web:demo",
        principal_id="workspace:demo",
        title="Ask",
        description="Ask for input",
        status=TaskStatus.WAITING_INPUT,
        priority=TaskPriority.NORMAL,
        allowed_tools=[],
        dependencies=[],
        result=TaskResult("task-resume", "partial", output="Waiting for user input: Which repo?"),
    )
    registry = TaskRegistry()
    await registry.add_group(TaskGroup("group-resume", "web:demo", "resume original", [task]))

    orchestrator = AgentOrchestrator(model_client=None)
    orchestrator._task_registry = registry
    orchestrator._context_bus = ContextBus()
    orchestrator._progress_queue = asyncio.Queue()
    orchestrator._pool = Pool()

    result = await orchestrator.resume_paused_task(
        task_id="task-resume",
        tool_registry=SimpleNamespace(),
        policy_store=SimpleNamespace(),
        approval_store=SimpleNamespace(),
        user_response="Repo A",
    )

    assert result.status == "success"
    assert registry.get_task("task-resume").status is TaskStatus.COMPLETE
    assert "User response for paused task: Repo A" in seen_descriptions[0]


@pytest.mark.asyncio
async def test_deepagents_default_path_tracks_artifacts_and_progress(monkeypatch, tmp_path) -> None:
    monkeypatch.delenv("NULLION_DEEP_AGENTS_MODEL", raising=False)
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path))
    from nullion.workspace_storage import workspace_storage_roots_for_principal

    artifact = workspace_storage_roots_for_principal("workspace:demo").artifacts / "out.txt"

    class Client:
        def __init__(self) -> None:
            self.calls = 0

        def create(self, **kwargs):
            reply = workflow_provider_reply(kwargs)
            if reply is not None: return reply
            self.calls += 1
            if self.calls == 1:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "progress-1",
                            "name": "report_progress",
                            "input": {"message": "Writing file"},
                        }
                    ],
                }
            if self.calls == 2:
                return {
                    "stop_reason": "tool_use",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "write-1",
                            "name": "file_write",
                            "input": {"path": str(artifact), "content": "hello"},
                        }
                    ],
                }
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "saved"}]}

    class Registry:
        def list_tool_definitions(self, *, allowed):
            return [
                {
                    "name": name,
                    "description": f"Run {name}",
                    "input_schema": {
                        "type": "object",
                        "properties": {
                            "path": {"type": "string"},
                            "content": {"type": "string"},
                        },
                    },
                }
                for name in allowed
            ]

        def invoke(self, invocation):
            Path(invocation.arguments["path"]).write_text(invocation.arguments.get("content", ""), encoding="utf-8")
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {"path": invocation.arguments["path"]})

        def run_cleanup_hooks(self, *, scope_id):
            return None

    task = TaskRecord(
        task_id="task-artifact",
        group_id="group-1",
        conversation_id="conv-1",
        principal_id="workspace:demo",
        title="Write",
        description="Write the file",
        status=TaskStatus.QUEUED,
        priority=TaskPriority.NORMAL,
        allowed_tools=["file_write"],
        dependencies=[],
    )
    progress_queue: asyncio.Queue = asyncio.Queue()

    result = await MiniAgentRunner().run(
        MiniAgentConfig(agent_id="agent-1", task=task),
        anthropic_client=Client(),
        tool_registry=Registry(),
        policy_store=None,
        approval_store=None,
        context_bus=ContextBus(),
        progress_queue=progress_queue,
    )

    assert result.status == "success"
    assert result.output == "saved"
    assert result.artifacts == [str(artifact)]
    progress_messages = [progress_queue.get_nowait().message for _ in range(progress_queue.qsize())]
    assert "Writing file" in progress_messages


@pytest.mark.asyncio
async def test_deepagents_default_path_can_pause_for_user_input(monkeypatch) -> None:
    monkeypatch.delenv("NULLION_DEEP_AGENTS_MODEL", raising=False)

    class Client:
        def create(self, **kwargs):
            reply = workflow_provider_reply(kwargs)
            if reply is not None: return reply
            return {
                "stop_reason": "tool_use",
                "content": [
                    {
                        "type": "tool_use",
                        "id": "input-1",
                        "name": "request_user_input",
                        "input": {"question": "Which file?", "options": ["A", "B"]},
                    }
                ],
            }

    task = TaskRecord(
        task_id="task-input",
        group_id="group-1",
        conversation_id="conv-1",
        principal_id="workspace:demo",
        title="Ask",
        description="Ask for input",
        status=TaskStatus.QUEUED,
        priority=TaskPriority.NORMAL,
        allowed_tools=[],
        dependencies=[],
    )
    progress_queue: asyncio.Queue = asyncio.Queue()

    result = await MiniAgentRunner().run(
        MiniAgentConfig(agent_id="agent-1", task=task),
        anthropic_client=Client(),
        tool_registry=SimpleNamespace(list_tool_definitions=lambda **kwargs: [], run_cleanup_hooks=lambda **kwargs: None),
        policy_store=None,
        approval_store=None,
        context_bus=ContextBus(),
        progress_queue=progress_queue,
    )

    assert result.status == "partial"
    assert result.output == "Which file?"
    assert result.resume_token["backend"] == "deepagents"
    assert result.resume_token["reason"] == "user_input"
    assert result.resume_token["question"] == "Which file?"
    assert result.resume_token["thread_id"] == "nullion:group-1:task-input:agent-1"
    updates = [progress_queue.get_nowait() for _ in range(progress_queue.qsize())]
    input_updates = [update for update in updates if update.kind == "input_needed"]
    assert not input_updates  # Only the dispatcher publishes after the pause is durable.
    assert result.resume_token["options"] == ["A", "B"]


def test_deep_agent_event_mapping_covers_subagents_retries_and_redaction() -> None:
    from nullion.deep_agent_runner import _progress_update_from_deep_agent_event

    subagent_start = _progress_update_from_deep_agent_event(
        {"event": "on_chain_start", "name": "repo_analysis_agent", "metadata": {}}
    )
    assert subagent_start == (
        "progress_note",
        "Starting repo analysis agent.",
        {"phase": "subagent_start", "subagent": "repo_analysis_agent"},
    )

    tool_start = _progress_update_from_deep_agent_event(
        {
            "event": "on_tool_start",
            "name": "file_write",
            "data": {"input": {"path": "/tmp/out.txt", "api_key": "secret"}},
        }
    )
    assert tool_start is not None
    assert tool_start[1] == "Calling file_write."
    assert "'api_key': '[redacted]'" in tool_start[2]["args_preview"]

    retry = _progress_update_from_deep_agent_event({"event": "on_retry", "name": "browser_agent"})
    assert retry == ("progress_note", "Retrying browser agent.", {"phase": "retry", "name": "browser_agent"})


def test_deep_agent_tool_loop_guard_redacts_tool_inputs(monkeypatch) -> None:
    from nullion.deep_agent_runner import _DeepAgentToolLoopGuard

    monkeypatch.setenv("NULLION_DEEP_AGENT_STALL_MIN_REPEATS", "2")
    monkeypatch.setenv("NULLION_DEEP_AGENT_STALL_MIN_TOOL_EVENTS", "2")
    guard = _DeepAgentToolLoopGuard()
    event = {
        "event": "on_tool_start",
        "name": "file_read",
        "data": {"input": {"path": "/secret/customer.txt", "api_key": "sk-live"}},
    }

    assert guard.observe(event) is None
    reason = guard.observe(event)

    assert reason is not None
    assert "file_read" in reason
    assert "/secret/customer.txt" not in reason
    assert "sk-live" not in reason


@pytest.mark.asyncio
async def test_deep_agent_evidence_fallback_has_short_timeout(monkeypatch) -> None:
    from nullion.deep_agent_runner import DeepAgentEvidenceFallbackUnavailable, _fallback_answer_from_tool_evidence

    monkeypatch.setenv("NULLION_DEEP_AGENT_EVIDENCE_FALLBACK_TIMEOUT_SECONDS", "0.01")

    class SlowClient:
        provider = "test-provider"
        model = "test-model"

        async def create(self, **kwargs):  # noqa: ANN003
            _ = kwargs
            await asyncio.sleep(1)
            return {"content": [{"type": "text", "text": '{"status":"success","answer":"late"}'}]}

    config = SimpleNamespace(task=SimpleNamespace(description="Summarize verified evidence", title="Summarize"))
    tool_result = SimpleNamespace(tool_name="file_read", status="completed", output={"content": "verified"}, error="")

    with pytest.raises(DeepAgentEvidenceFallbackUnavailable, match="timed out"):
        await _fallback_answer_from_tool_evidence(config, tool_results=[tool_result], model_client=SlowClient())


@pytest.mark.asyncio
async def test_scheduled_deep_agent_evidence_fallback_uses_safe_summary_on_invalid_model(monkeypatch) -> None:
    from nullion.deep_agent_runner import _fallback_answer_from_tool_evidence

    class InvalidClient:
        def create(self, **kwargs):  # noqa: ANN003
            reply = workflow_provider_reply(kwargs)
            if reply is not None: return reply
            _ = kwargs
            return {"content": [{"type": "text", "text": "not-json"}]}

    config = SimpleNamespace(
        task=SimpleNamespace(
            title="Search Gmail shipment updates",
            description="Search Gmail shipment updates.",
            metadata={"scheduled_task_run": True},
        )
    )
    tool_result = SimpleNamespace(
        tool_name="email_search",
        status="completed",
        output={
            "provider_id": "skill_pack_connector_maton_ai_api_gateway_skill",
            "resultSizeEstimate": 1,
            "results": [{"id": "msg-1"}],
        },
        error="",
    )

    answer = await _fallback_answer_from_tool_evidence(
        config,
        tool_results=[tool_result],
        model_client=InvalidClient(),
    )

    assert "Search Gmail shipment updates completed with verified runtime evidence" in answer
    assert "email_search" in answer
    assert "skill_pack_connector_maton_ai_api_gateway_skill" not in answer
    assert "provider_id" not in answer
    assert "resultSizeEstimate" not in answer


def test_builtin_deep_agent_profiles_infer_skills_and_subagents() -> None:
    from nullion.deep_agent_profiles import (
        deep_agent_skill_files_for_task,
        deep_agent_skills_for_task,
        deep_agent_subagents_for_task,
    )

    record = TaskRecord(
        task_id="task-profile",
        group_id="group-1",
        conversation_id="conv-1",
        principal_id="workspace:demo",
        title="Research and write report",
        description="Research docs and write a report artifact",
        status=TaskStatus.QUEUED,
        priority=TaskPriority.NORMAL,
        allowed_tools=["web_search", "file_write"],
        dependencies=[],
        metadata={"deep_agent_profiles": ["research", "artifact"]},
    )

    assert deep_agent_skills_for_task(record) == ["/skills/nullion/"]
    skill_files = deep_agent_skill_files_for_task(record)
    assert "/skills/nullion/research/SKILL.md" in skill_files
    assert "/skills/nullion/artifact/SKILL.md" in skill_files
    assert [agent["name"] for agent in deep_agent_subagents_for_task(record)] == [
        "research_agent",
        "artifact_agent",
    ]

    verifier = TaskRecord(
        task_id="task-verifier",
        group_id="group-1",
        conversation_id="conv-1",
        principal_id="workspace:demo",
        title="Verify artifact",
        description="Verify report delivery",
        status=TaskStatus.QUEUED,
        priority=TaskPriority.NORMAL,
        allowed_tools=["file_read"],
        dependencies=[],
        metadata={"artifact_role": "verify"},
    )
    assert [agent["name"] for agent in deep_agent_subagents_for_task(verifier)] == [
        "artifact_verifier_agent",
        "repo_analysis_agent",
    ]

    scheduled = TaskRecord(
        task_id="task-scheduled",
        group_id="group-1",
        conversation_id="conv-1",
        principal_id="workspace:demo",
        title="Monitor reminder",
        description="Run the scheduled monitor and alert if needed",
        status=TaskStatus.QUEUED,
        priority=TaskPriority.NORMAL,
        allowed_tools=[],
        dependencies=[],
    )
    assert deep_agent_subagents_for_task(scheduled) == []
    assert deep_agent_skill_files_for_task(scheduled) == {}

@pytest.mark.asyncio
@pytest.mark.parametrize('required',[False,True])
async def test_langchain_native_media_repair_uses_the_owning_task_contract(tmp_path,required):
    from nullion.tools import ToolRegistry,ToolSpec,ToolRiskLevel,ToolSideEffectClass,_build_spreadsheet_create_handler
    from nullion.langchain_adapters import nullion_tools_as_langchain_tools
    registry=ToolRegistry(filesystem_allowed_roots=[tmp_path]);native=_build_spreadsheet_create_handler(tmp_path,allowed_roots=[tmp_path]);calls=[];results=[]
    def create(inv):calls.append(inv);return native(inv)
    registry.register(ToolSpec('spreadsheet_create','Native workbook',ToolRiskLevel.LOW,ToolSideEffectClass.WRITE,False,10),create)
    context={'required_embedded_media_extensions':('.xlsx',) if required else (), 'browser_session_scope':'owned-task'}
    adapted=nullion_tools_as_langchain_tools(registry,allowed_tools=['spreadsheet_create'],principal_id='fixture:user',
        cleanup_scope='owned-task',tool_result_callback=results.append,tool_flow_context=context)[0]
    args={'output_path':str(tmp_path/'result.xlsx'),'columns':['Name'],'rows':[['値53']]}
    await adapted.ainvoke({**args,'image_paths':['https://example.invalid/not-fetched.png']})
    assert results[0].status=='failed' and results[0].output['reason']=='remote_image_paths_not_supported'
    assert results[0].response_requirements['_native_artifact_media']['required'] is required
    await adapted.ainvoke(args)
    assert results[-1].status==('failed' if required else 'completed')
    assert len(calls)==(1 if required else 2)
    assert all(call.flow_context==context and call.flow_context is not context for call in calls)


def test_deep_agent_tool_context_uses_task_metadata_not_dependency_payload():
    from types import SimpleNamespace
    from nullion.deep_agent_runner import _task_tool_flow_context
    config=SimpleNamespace(task=SimpleNamespace(task_id='owned',metadata={}),
        context_in={'required_embedded_media_extensions':['.pdf']})
    assert _task_tool_flow_context(config)['required_embedded_media_extensions']==()
    config.task.metadata={'required_embedded_media_extensions':['.htm']}
    assert _task_tool_flow_context(config)['required_embedded_media_extensions']==('.html',)


def test_bound_tool_schema_keeps_required_arguments_across_langchain_formats():
    from langchain_core.tools import StructuredTool
    from langchain_core.utils.function_calling import convert_to_openai_tool
    from nullion.langchain_adapters import _tool_definition_from_langchain_tool

    schema = {"type": "object", "properties": {"場所": {"type": "string"}}, "required": ["場所"]}
    tool = StructuredTool.from_function(lambda **kwargs: kwargs, name="lookup", description="調べる",
                                        args_schema=schema)
    expected = {"name": "lookup", "description": "調べる", "input_schema": schema}
    for value in (tool, convert_to_openai_tool(tool), {"name": "lookup", "description": "調べる",
                                                       "args_schema": schema}):
        assert _tool_definition_from_langchain_tool(value) == expected
    native = {**expected, "capability_tags": ["web"]}
    assert _tool_definition_from_langchain_tool(native) == native
