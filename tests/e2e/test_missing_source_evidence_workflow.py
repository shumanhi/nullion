"""A missing model-supplied quote must not strand an authorized account read."""
import os
from datetime import UTC, datetime
from dataclasses import replace

import pytest
from fastapi.testclient import TestClient

from nullion import chat_store, web_app
from nullion.agent_orchestrator import AgentOrchestrator
from nullion.approvals import create_permission_grant
from nullion.policy import BoundaryKind, BoundaryPolicyRule, OPERATOR_PERMISSION_PRINCIPAL, PolicyMode
from nullion.runtime import bootstrap_persistent_runtime
from tests.test_missing_source_evidence_recovery import scope_recovery_case

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker API and SQLite E2E")


@pytest.mark.parametrize("prompt,route,visible,allowed", [
    ("Use my connected calendar for December 14–20, 2026.", "calendar_list", "Verified meeting", True),
    ("Consulta mi calendario conectado del 14 al 20 de diciembre de 2026.", "calendar_list", "Verified meeting", True),
    ("私の接続済みメールを確認してください。", "email_search", "Verified message", True),
    ("私の接続済みメールを確認してください。", "email_search", "Verified message", False),
])
@pytest.mark.parametrize("mode", ["off", "on"])
def test_missing_quote_reads_selected_source_through_real_chat(tmp_path, monkeypatch, prompt, route, visible, mode, allowed):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / "missing.env"))
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "0")
    monkeypatch.setenv("NULLION_TASK_PLANNER_FEED_MODE", "off")
    monkeypatch.setattr(chat_store, "_store", None)
    case = scope_recovery_case(monkeypatch, prompt, route, "selected", mode=mode, premature=mode == "off")
    if not allowed:
        spec = case.tools.get_spec(route)
        case.tools.unregister(route)
        case.tools.register(replace(spec, requires_approval=True), case.handler)
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    if allowed:
        runtime.store.add_permission_grant(create_permission_grant(
            approval_id="fixture", principal_id=OPERATOR_PERMISSION_PRINCIPAL,
            permission="tool:" + route, granted_by="fixture", granted_at=datetime.now(UTC)))
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        "fixture", OPERATOR_PERMISSION_PRINCIPAL, BoundaryKind.ACCOUNT_ACCESS,
        PolicyMode.ALLOW if allowed else PolicyMode.DENY, "*", "fixture", datetime.now(UTC)))
    runtime.checkpoint()
    runtime.model_client = case.provider
    with TestClient(web_app.create_app(runtime, registry=case.tools,
                    orchestrator=AgentOrchestrator(model_client=case.provider))) as client:
        response = client.post("/api/chat", json={"text": prompt, "conversation_id": "web:missing-quote"})
    assert response.status_code == 200, response.text
    if not allowed:
        assert not case.reads
        assert visible not in response.json()["text"]
        return
    assert visible in response.json()["text"], response.json()
    assert case.reads == [route]
    assert case.provider.source_checks == 1
    # An exact single READ scope keeps its native tool available even when
    # Code Mode is enabled; do not force an unnecessary Python wrapper.
    if mode == "on":
        assert case.provider.native_reads == 1
        assert case.provider.code_calls == 0
    turns = [row for row in runtime.store.list_conversation_events("web:missing-quote")
             if row.get("event_type") == "conversation.chat_turn"]
    results = turns[-1]["tool_results"]
    assert any(row["tool_name"] == route and row["status"] == "completed" for row in results)
    scoped = next(row["output"] for row in results if row["tool_name"] == "request_tool_scope")
    assert scoped["source_evidence_verified"] is True
    assert route in scoped["required_tool_names"]
