"""Real browser, agent graph, SQLite and platform artifacts after correctable failures."""
from __future__ import annotations

from tests.workflow_provider_protocol import workflow_provider_reply
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E only")


def text_response(value):
    return {"stop_reason": "end_turn", "content": [{"type": "text", "text": value}]}


def test_approved_budget_is_persisted_and_visible_at_telegram_boundary(tmp_path):
    from nullion.chat_operator import _store_agent_turn_limit_extension_suspended_turn
    from nullion.telegram_app import _execute_decision_action
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.agent_turn_limits import max_iterations_from_resume_token
    from nullion.messaging_adapters import prepare_reply_for_platform_delivery
    runtime = bootstrap_persistent_runtime(tmp_path / "budget.db")
    approval_id = _store_agent_turn_limit_extension_suspended_turn(runtime,
        conversation_id="telegram:member", chat_id="member", message="次へ", request_id="budget-run", message_id="budget-message",
        messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "次へ"}]}],
        current_max_iterations=24, tool_results=[], required_attachment_extensions=(".png",))
    _, reply = _execute_decision_action(SimpleNamespace(runtime=runtime), kind="approval", action="extend_limit_5x", record_id=approval_id)
    assert "Approved continuation budget: 24 model rounds" in reply
    assert "Previous budget: 24 model rounds" in reply
    assert "Current turn budget: 24" not in reply
    assert max_iterations_from_resume_token(runtime.store.get_suspended_turn(approval_id).resume_token) == 24
    runtime.checkpoint()
    fresh = bootstrap_persistent_runtime(tmp_path / "budget.db")
    assert fresh.store.get_approval_request(approval_id).context["approved_max_iterations"] == 24
    assert "24 model rounds" in str(prepare_reply_for_platform_delivery(reply, principal_id="operator"))


def test_web_approval_route_shows_actual_resume_budget(tmp_path):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.chat_operator import _store_agent_turn_limit_extension_suspended_turn
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    runtime = bootstrap_persistent_runtime(tmp_path / "web-budget.db")
    approval_id = _store_agent_turn_limit_extension_suspended_turn(runtime,
        conversation_id="web:member", chat_id="member", message="次へ", request_id="web-budget-run", message_id="web-budget-message",
        messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "次へ"}]}], current_max_iterations=24, tool_results=[])
    class Model:
        def create(self, **kwargs):
            protocol_reply = workflow_provider_reply(kwargs, completion=True)
            if protocol_reply is not None: return protocol_reply
            return text_response("完了しました。")
    app = create_app(runtime, orchestrator=AgentOrchestrator(model_client=Model()), registry=ToolRegistry())
    with TestClient(app) as client:
        response = client.post(f"/api/approve/{approval_id}", json={"mode": "limit_5x"})
    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload["ok"] is True
    assert "Approved continuation budget: 24 model rounds" in payload["confirmation_text"]
    assert "Current turn budget: 24" not in payload["confirmation_text"]
    assert runtime.store.get_approval_request(approval_id).context["approved_max_iterations"] == 24
