"""A question that gets nowhere ends quickly with an honest answer in a real Web turn."""
import os

import pytest

from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")


@pytest.mark.parametrize("message", ["Trouve-moi un rendez-vous chez le coiffeur", "美容院を予約したい"])
@pytest.mark.parametrize("ending", ["asks for tools forever", "writes a tool call as text"])
def test_a_question_that_gets_nowhere_ends_honestly(tmp_path, monkeypatch, message, ending):
    from fastapi.testclient import TestClient

    from nullion import web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text

    runtime = isolate(tmp_path, monkeypatch)
    registry = ToolRegistry()
    registry.register(
        ToolSpec("browser_read_pages", "Read pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                 capability_tags=("web",)),
        lambda invocation: ToolResult(invocation.invocation_id, invocation.tool_name, "failed",
                                      {"reason": "source_empty"}, "source_empty"))

    class Model:
        calls = 0

        def create(self, **request):
            protocol = workflow_provider_reply(request, completion=True)
            if protocol is not None:
                return protocol
            self.calls += 1
            names = {tool["name"] for tool in request.get("tools") or ()}
            if ending == "writes a tool call as text":
                return text('Voyons.to=functions.browser_read_pages 天天\n{"urls":["https://salon.test"]}')
            if "request_tool_scope" in names:
                reply = call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"]})
                reply["content"][0]["id"] = f"scope-{self.calls}"
                return reply
            return text("Je n’ai pas pu ouvrir la page du salon.")

    model = Model()
    app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=model), registry=registry)
    with TestClient(app) as client:
        reply = client.post("/api/chat", json={"text": message, "conversation_id": "web:stops"}).json()
    print("E2E", model.calls, reply.get("text"))
    assert reply["text"].strip() and "to=functions" not in reply["text"] and "天天" not in reply["text"]
    assert model.calls <= 5
    turns = [event for event in runtime.store.list_conversation_events("web:stops")
             if event.get("event_type") == "conversation.chat_turn"]
    assert turns and "to=functions" not in str(turns[-1].get("assistant_reply"))
