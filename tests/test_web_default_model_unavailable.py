"""A default model that cannot start is explained in Web, and the approval it interrupted keeps waiting."""
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient
from hypothesis import HealthCheck, given, settings, strategies as st

from nullion import model_clients, web_app
from nullion.agent_turn.state import TurnResult
from nullion.approval_decisions import approve_request_with_mode
from nullion.approval_resume import approval_resume_claimed
from nullion.approvals import create_approval_request
from nullion.credential_store import MODEL_SETUP_ERRORS
from nullion.runtime import bootstrap_persistent_runtime
from nullion.suspended_turns import SuspendedTurn
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

CONVERSATION = "web:neutral"


class Startup:
    """The startup provider's orchestrator. It must never answer for a broken default."""

    def __init__(self, replies=None):
        self.model_client = SimpleNamespace(provider="openrouter", model="startup")
        self.replies = replies if replies is not None else []

    def resume_turn(self, **kwargs):
        self.replies.append(kwargs)
        return TurnResult(kwargs.get("conversation_id"), "terminé", tool_results=[])

    run_turn = resume_turn


@pytest.fixture(autouse=True)
def forced_default(tmp_path, monkeypatch):
    for name in ("OPENAI_API_KEY", "OPENAI_BASE_URL", "NULLION_OPENAI_BASE_URL", "ANTHROPIC_API_KEY",
                 "NULLION_CODEX_REFRESH_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    for name, value in {
        "HOME": str(tmp_path), "NULLION_HOME": str(tmp_path / "home"), "NULLION_MODEL_PROVIDER": "openrouter",
        "NULLION_MODEL": "startup", "NULLION_OPENAI_API_KEY": "startup-key",
        "NULLION_ADMIN_FORCED_PROVIDER": "openai", "NULLION_ADMIN_FORCED_MODEL": "default",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr("nullion.auth.load_stored_credentials", lambda: {})
    monkeypatch.setattr(web_app, "_read_credentials_json", lambda: {"keys": {"openai": "dummy"}})

    def used(*_args, **_kwargs):
        raise AssertionError("the Codex sign-in was used")

    for name in ("_load_codex_auth_json_tokens", "_load_persisted_codex_tokens", "_refresh_codex_access_token"):
        monkeypatch.setattr(model_clients, name, used)


def paused(path, *, effect, saved_call=True, conversation=CONVERSATION):
    runtime = bootstrap_persistent_runtime(path)
    ran, registry = [], ToolRegistry()
    registry.register(
        ToolSpec(name="neutral_tool", description="x", risk_level=ToolRiskLevel.HIGH, side_effect_class=effect,
                 requires_approval=True, timeout_seconds=30),
        lambda call: ran.append(call.invocation_id) or ToolResult(
            call.invocation_id, call.tool_name, "completed", {"value": "ok"}))
    arguments = {"value": "一"}
    approval = create_approval_request(
        requested_by=conversation, action="use_tool" if saved_call else "neutral_step", resource="neutral_tool",
        context={"tool_name": "neutral_tool", "requires_approval": True, "tool_arguments": arguments,
                 "approval_invocation_id": "call-1"} if saved_call else {})
    runtime.store.add_approval_request(approval)
    rows = [{"tool_name": "neutral_tool", "invocation_id": "call-1", "status": "denied", "arguments": arguments,
             "output": {"reason": "approval_required", "requires_approval": True, "tool_arguments": arguments}}]
    runtime.store.add_suspended_turn(SuspendedTurn(
        approval_id=approval.approval_id, conversation_id=conversation, chat_id=None, message="続けて",
        request_id=None, message_id=None, created_at=datetime.now(UTC),
        messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "続けて"}]}],
        pending_tool_calls=rows if saved_call else []))
    return runtime, registry, approval.approval_id, ran


def status(runtime, approval_id):
    return runtime.store.get_approval_request(approval_id).status.value


@pytest.mark.parametrize("saved_call", [True, False])
def test_failed_default_leaves_the_approval_waiting_then_runs_once(tmp_path, monkeypatch, saved_call):
    path = tmp_path / "runtime.db"
    runtime, registry, approval_id, ran = paused(path, effect=ToolSideEffectClass.READ, saved_call=saved_call)
    startup = Startup()
    client = TestClient(web_app.create_app(runtime, orchestrator=startup, registry=registry))

    for _ in range(2):
        response = client.post(f"/api/approve/{approval_id}", json={"mode": "once"})
        assert response.status_code == 503
        body = response.json()
        assert body["retryable"] is True and body["ok"] is False
        assert MODEL_SETUP_ERRORS["openai_key_invalid"] in body["error"]
        assert "dummy" not in response.text and "startup-key" not in response.text
        assert status(runtime, approval_id) == "pending"
        assert not approval_resume_claimed(runtime, approval_id)
        assert runtime.store.get_suspended_turn(approval_id) is not None
        assert ran == [] and startup.replies == []

    replies = []
    monkeypatch.setattr("nullion.model_clients.build_model_client_from_settings",
                        lambda settings: SimpleNamespace(provider=settings.model.provider, model="default"))
    monkeypatch.setattr("nullion.agent_orchestrator.AgentOrchestrator",
                        lambda model_client: Startup(replies))
    done = client.post(f"/api/approve/{approval_id}", json={"mode": "once"})
    assert done.status_code == 200 and "terminé" in done.json()["resumed_text"]
    again = client.post(f"/api/approve/{approval_id}", json={"mode": "once"})
    assert again.json()["already_handled"] is True
    assert len(replies) == 1 and startup.replies == []


def test_approved_action_that_needs_no_model_still_runs_once(tmp_path):
    runtime, registry, approval_id, ran = paused(tmp_path / "runtime.db", effect=ToolSideEffectClass.WRITE)
    startup = Startup()
    client = TestClient(web_app.create_app(runtime, orchestrator=startup, registry=registry))
    for _ in range(2):
        assert client.post(f"/api/approve/{approval_id}", json={"mode": "once"}).status_code == 200
    assert ran == ["call-1"] and startup.replies == []


def test_an_approval_already_saved_elsewhere_is_not_used_up(tmp_path):
    runtime, registry, approval_id, ran = paused(tmp_path / "runtime.db", effect=ToolSideEffectClass.READ)
    approve_request_with_mode(runtime, approval_id, mode="once", source="test")
    client = TestClient(web_app.create_app(runtime, orchestrator=Startup(), registry=registry))
    assert client.post(f"/api/approve/{approval_id}", json={"mode": "once"}).status_code == 503
    assert not approval_resume_claimed(runtime, approval_id)
    assert runtime.store.get_suspended_turn(approval_id) is not None and ran == []


def test_another_providers_key_is_never_borrowed(monkeypatch):
    seen = []
    monkeypatch.setenv("NULLION_ADMIN_FORCED_PROVIDER", "anthropic")
    monkeypatch.setattr(web_app, "_read_credentials_json", lambda: {})
    real = model_clients.build_model_client_from_settings
    monkeypatch.setattr("nullion.model_clients.build_model_client_from_settings",
                        lambda settings: seen.append(settings.model) or real(settings))
    with pytest.raises(web_app.DefaultModelUnavailable) as raised:
        web_app._orchestrator_for_admin_forced_model(Startup(), SimpleNamespace(store=None))
    assert "startup-key" not in repr(seen) and "startup-key" not in str(raised.value)


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(provider=st.sampled_from(["openai", "codex", "anthropic", "gemini"]),
       failure=st.sampled_from([RuntimeError, ValueError, model_clients.ModelClientConfigurationError,
                                model_clients.CodexSignInError]),
       detail=st.text(max_size=20).filter(lambda text: not text or text.strip()), preferred=st.booleans())
def test_startup_provider_never_stands_in_for_a_failed_default(monkeypatch, provider, failure, detail, preferred):
    def fail(_settings):
        raise failure(detail)

    startup = Startup()
    preference = SimpleNamespace(value="own") if preferred else None
    runtime = SimpleNamespace(store=SimpleNamespace(get_user_memory_entry=lambda _key: preference))
    with monkeypatch.context() as patch:
        patch.setenv("NULLION_ADMIN_FORCED_PROVIDER", provider)
        patch.setattr("nullion.model_clients.build_model_client_from_settings", fail)
        if preferred:
            assert web_app._orchestrator_for_admin_forced_model(startup, runtime) is startup
            return
        with pytest.raises(web_app.DefaultModelUnavailable) as raised:
            web_app._orchestrator_for_admin_forced_model(startup, runtime)
    text = str(raised.value)
    assert text.strip()
    if detail.strip() and failure in (RuntimeError, ValueError) and len(detail) > 5:
        assert detail not in text
