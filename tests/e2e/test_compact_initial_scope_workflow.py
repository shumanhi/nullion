"""Prove that plain chat sees the scoped catalogue with no second planning call."""
import os
from time import perf_counter

import pytest
from fastapi.testclient import TestClient

from nullion.tools import ToolRiskLevel, ToolSideEffectClass, ToolSpec
from tests.e2e.test_tracker_status_delivery import setup
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker API E2E")


def test_compact_initial_choice_preserves_single_call_chat(tmp_path, monkeypatch):
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")
    requests = []

    class Model:
        def create(self, **kwargs):
            if (reply := workflow_provider_reply(kwargs)) is not None:
                return reply
            requests.append({t["name"]: t for t in kwargs.get("tools", [])})
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "こんにちは"}]}

    app, _, _ = setup(tmp_path, monkeypatch, Model())
    registry = app.state.live_tracker_engine.registry
    for name in ["terminal_exec", "pdf_create", "web_search"]:
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.READ,
            False, 3), lambda _: pytest.fail("No tool should run"))
    elapsed = []
    with TestClient(app) as client:
        for i, text in enumerate(("Hola", "おはよう", "你好")):
            start = perf_counter()
            result = client.post("/api/chat", json={"conversation_id": f"web:plain-{i}", "text": text})
            elapsed.append(perf_counter() - start)
            assert result.json()["text"] == "こんにちは"
    assert sum(elapsed) / len(elapsed) < 3
    assert len(requests) == 3
    for tools in requests:
        assert "web_search" not in tools
        props = tools["request_tool_scope"]["input_schema"]["properties"]
        assert {"terminal_exec", "pdf_create", "web_search"} <= set(props["tool_names"]["items"]["enum"])
