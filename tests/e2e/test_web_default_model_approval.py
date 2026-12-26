"""Approving in Web while the default model is broken: the request survives a restart and then runs once."""
import os
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="set NULLION_RUN_E2E=1")


def test_waiting_approval_survives_a_restart_and_runs_once(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import web_app
    from nullion.agent_turn.state import TurnResult
    from nullion.approvals import create_approval_request
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.suspended_turns import SuspendedTurn
    from nullion.tools import ToolRegistry
    from datetime import UTC, datetime

    for name in ("OPENAI_API_KEY", "OPENAI_BASE_URL", "NULLION_OPENAI_BASE_URL"):
        monkeypatch.delenv(name, raising=False)
    for name, value in {
        "HOME": str(tmp_path), "NULLION_HOME": str(tmp_path / "home"), "NULLION_MODEL_PROVIDER": "openrouter",
        "NULLION_MODEL": "startup", "NULLION_OPENAI_API_KEY": "startup-key",
        "NULLION_ADMIN_FORCED_PROVIDER": "openai", "NULLION_ADMIN_FORCED_MODEL": "default",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr("nullion.auth.load_stored_credentials", lambda: {})
    monkeypatch.setattr(web_app, "_read_credentials_json", lambda: {"keys": {"openai": "dummy"}})
    replies = []

    class Runner:
        def __init__(self, model_client):
            self.model_client = model_client

        def resume_turn(self, **_kwargs):
            replies.append(self.model_client.provider)
            return TurnResult("web:neutral", "terminé", tool_results=[])

        run_turn = resume_turn

    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    approval = create_approval_request(requested_by="web:neutral", action="neutral_step", resource="item", context={})
    runtime.store.add_approval_request(approval)
    runtime.store.add_suspended_turn(SuspendedTurn(
        approval_id=approval.approval_id, conversation_id="web:neutral", chat_id=None, message="続けて",
        request_id=None, message_id=None, created_at=datetime.now(UTC),
        messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "続けて"}]}], pending_tool_calls=[]))
    runtime.checkpoint(force=True)
    startup = SimpleNamespace(provider="openrouter", model="startup")
    url = f"/api/approve/{approval.approval_id}"

    first = TestClient(web_app.create_app(runtime, orchestrator=Runner(startup), registry=ToolRegistry()))
    refused = first.post(url, json={"mode": "once"})
    assert refused.status_code == 503 and "OpenAI" in refused.json()["error"]

    restarted = bootstrap_persistent_runtime(path)
    assert restarted.store.get_approval_request(approval.approval_id).status.value == "pending"
    monkeypatch.setattr("nullion.model_clients.build_model_client_from_settings",
                        lambda settings: SimpleNamespace(provider=settings.model.provider, model="default"))
    monkeypatch.setattr("nullion.agent_orchestrator.AgentOrchestrator", Runner)
    second = TestClient(web_app.create_app(restarted, orchestrator=Runner(startup), registry=ToolRegistry()))
    done = second.post(url, json={"mode": "once"})
    assert done.status_code == 200 and "terminé" in done.json()["resumed_text"]
    assert second.post(url, json={"mode": "once"}).json()["already_handled"] is True
    assert replies == ["openai"]
