"""The real runner continues a two-tool plan through the Chat Completions adapter."""
import json
import os
from types import SimpleNamespace

import pytest

from nullion.agent_orchestrator import AgentOrchestrator
from nullion.model_clients import OpenAIChatCompletionsModelClient
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker runner and SQLite E2E")


@pytest.mark.parametrize("prompt", ["Collect both current observations.", "Recoge ambas observaciones actuales.", "両方の最新の観測結果を取得してください。"])
def test_two_tool_continuation_preserves_native_reasoning(tmp_path, monkeypatch, prompt):
    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / "missing.env"))
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    calls = []
    registry = ToolRegistry()
    for name, schema, output in [
        ("weather_forecast", {"location": {"type": "string"}}, {"temperature": 12}),
        ("market_quote", {"symbol": {"type": "string"}}, {"price": 42}),
    ]:
        def handler(invocation, output=output):
            calls.append(invocation.tool_name)
            return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", output)
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2,
            input_schema={"type": "object", "properties": schema, "required": list(schema)}), handler)

    class SDK:
        main_calls = 0
        tool_histories = None
        def create(self, **kwargs):
            self.tool_histories = [(call["id"], message.get("reasoning_content"))
                for message in kwargs["messages"] for call in message.get("tool_calls", [])]
            names = {row["function"]["name"] for row in kwargs.get("tools", [])}
            for message in kwargs["messages"]:
                for call in message.get("tool_calls", []):
                    assert message["reasoning_content"] == "Continue after " + call["id"]
            system = "\n".join(str(row.get("content", "")) for row in kwargs["messages"] if row["role"] == "system")
            protocol = workflow_provider_reply({"system": system,
                "messages": [row for row in kwargs["messages"] if row["role"] != "system"],
                "tools": [{"name": name} for name in names]}, completion=True)
            if protocol is not None:
                content = "".join(row.get("text", "") for row in protocol.get("content", []))
                message = SimpleNamespace(content=content, tool_calls=[], reasoning_content=None)
            else:
                self.main_calls += 1
                if len(calls) < 2:
                    name = ("weather_forecast", "market_quote")[len(calls)]
                    call_id = "step-" + str(len(calls))
                    arguments = {"location": "Fixture City"} if name == "weather_forecast" else {"symbol": "FIXTURE"}
                    message = SimpleNamespace(content=None, reasoning_content="Continue after " + call_id,
                        tool_calls=[SimpleNamespace(id=call_id, function=SimpleNamespace(name=name, arguments=json.dumps(arguments)))])
                else:
                    message = SimpleNamespace(content="Current observations: temperature 12; quote 42.", tool_calls=[], reasoning_content=None)
            return SimpleNamespace(choices=[SimpleNamespace(message=message,
                finish_reason="tool_calls" if message.tool_calls else "stop")])

    sdk = SDK()
    adapter = OpenAIChatCompletionsModelClient(
        client=SimpleNamespace(chat=SimpleNamespace(completions=sdk)), model="fixture-model", provider="custom")
    result = AgentOrchestrator(model_client=adapter).run_turn(
        conversation_id="web:two-observations", principal_id="web:two-observations", user_message=prompt,
        conversation_history=[], tool_registry=registry, policy_store=runtime.store, approval_store=runtime.store,
        max_iterations=6)
    assert calls == ["weather_forecast", "market_quote"], (result.final_text, sdk.main_calls, sdk.tool_histories)
    assert "12" in result.final_text and "42" in result.final_text
    assert sdk.main_calls == 3
    assert [row.tool_name for row in result.tool_results if row.status == "completed"] == calls
