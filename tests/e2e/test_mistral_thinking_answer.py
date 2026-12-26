"""The chat page shows the answer of a thinking Mistral model, not its raw parts."""
import json
import os

import httpx
import pytest
from fastapi.testclient import TestClient

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("prompt", ["What is 17 × 23?", "17 × 23 はいくつですか?", "¿Cuánto es 17 × 23?"])
def test_the_chat_shows_only_the_answer(tmp_path, monkeypatch, prompt):
    from openai import OpenAI

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.model_clients import OpenAIChatCompletionsModelClient
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    from tests.workflow_provider_protocol import workflow_provider_reply
    runtime = isolate(tmp_path, monkeypatch)

    def service(request):
        body = json.loads(request.content)
        rows = body["messages"]
        protocol = workflow_provider_reply({
            "system": "\n".join(str(row["content"]) for row in rows if row["role"] == "system"),
            "messages": [row for row in rows if row["role"] != "system"],
            "tools": [{"name": tool["function"]["name"], "input_schema": tool["function"]["parameters"]}
                      for tool in body.get("tools") or ()]}, completion=True)
        blocks = protocol["content"] if protocol else [{"type": "text", "text": "The result is 391."}]
        calls = [{"id": block["id"], "type": "function", "function": {"name": block["name"],
                  "arguments": json.dumps(block["input"])}} for block in blocks if block["type"] == "tool_use"]
        content = [{"type": "thinking", "thinking": [{"type": "text", "text": "private-thought"}]},
                   *({"type": "text", "text": block["text"]} for block in blocks if block["type"] == "text")]
        return httpx.Response(200, json={"id": "1", "object": "chat.completion", "created": 1, "model": "m", "choices": [
            {"index": 0, "finish_reason": "tool_calls" if calls else "stop",
             "message": {"role": "assistant", "content": content, **({"tool_calls": calls} if calls else {})}}]})

    with httpx.Client(transport=httpx.MockTransport(service)) as http:
        model = OpenAIChatCompletionsModelClient(model="mistral-small-latest", provider="mistral",
            client=OpenAI(api_key="test", base_url="https://mistral.invalid/v1", http_client=http, max_retries=0))
        registry = ToolRegistry()
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as page:
            reply = page.post("/api/chat", json={"text": prompt, "conversation_id": "web:thinking"})
            history = page.get("/api/chat/history/web:thinking").text
    assert reply.status_code == 200, reply.text
    assert reply.json()["text"] == "The result is 391."
    assert "'type'" not in reply.text and "private-thought" not in reply.json()["text"]
    assert "'type': 'thinking'" not in history
