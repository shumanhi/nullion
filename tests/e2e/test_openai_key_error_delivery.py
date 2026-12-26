"""A wrong OpenAI key is explained in every chat client and in Settings, without the Codex sign-in."""
import os

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="set NULLION_RUN_E2E=1")


@pytest.fixture
def wrong_key(tmp_path, monkeypatch):
    from nullion import model_clients

    def used(*_args, **_kwargs):
        raise AssertionError("the Codex sign-in was used")

    for name in ("_load_codex_auth_json_tokens", "_load_persisted_codex_tokens", "_refresh_codex_access_token"):
        monkeypatch.setattr(model_clients, name, used)
    for name in ("OPENAI_BASE_URL", "NULLION_OPENAI_BASE_URL"):
        monkeypatch.delenv(name, raising=False)
    for name, value in {
        "HOME": str(tmp_path), "NULLION_HOME": str(tmp_path / "home"), "NULLION_MODEL_PROVIDER": "openai",
        "NULLION_MODEL": "m", "OPENAI_API_KEY": "dummy", "NULLION_OPENAI_API_KEY": "dummy",
        "NULLION_CODEX_REFRESH_TOKEN": "saved-refresh", "NULLION_TELEGRAM_BOT_TOKEN": "123456:" + "a" * 26,
        "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "42", "NULLION_SLACK_ENABLED": "true",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr("nullion.auth.load_stored_credentials", lambda: {})
    monkeypatch.setattr("nullion.web_app._read_credentials_json", lambda: {})
    from nullion.runtime import bootstrap_persistent_runtime

    return bootstrap_persistent_runtime(tmp_path / "runtime.db")


@pytest.mark.parametrize("platform,builder", [
    ("telegram", "build_telegram_operator_service"), ("slack", "build_messaging_operator_service")])
def test_messaging_reply_names_the_key(wrong_key, platform, builder):
    from nullion import telegram_app
    from nullion.config import load_settings
    from nullion.credential_store import openai_key_error

    service = getattr(telegram_app, builder)(wrong_key, settings=load_settings())
    assert service.model_client is None
    reply = service.handle_text_request(text="こんにちは", platform=platform, chat_id="42")
    assert openai_key_error("openai", "dummy") in str(reply.text)
    assert "dummy" not in str(reply.text)


def test_web_chat_and_settings_name_the_key(wrong_key, tmp_path):
    from fastapi.testclient import TestClient

    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app

    app = create_app(wrong_key, orchestrator=AgentOrchestrator(model_client=None),
                     registry=ToolRegistry(filesystem_allowed_roots=[tmp_path]))
    with TestClient(app) as web:
        chat = web.post("/api/chat", json={"text": "こんにちは", "conversation_id": "web:key"})
        test = web.post("/api/config/model-test", json={"model_provider": "openai", "model_name": "m"})
        config = web.get("/api/config").json()
    assert 'start with "sk-"' in chat.json()["text"]
    assert test.status_code == 400
    assert 'start with "sk-"' in test.json()["error"]
    assert config["model_provider"] == "openai"
    assert config["providers_configured"]["openai"] is False


@pytest.mark.parametrize("platform,builder", [
    ("telegram", "build_telegram_operator_service"), ("slack", "build_messaging_operator_service"),
    ("discord", "build_messaging_operator_service")])
def test_failed_codex_sign_in_is_explained_without_using_the_openai_key(wrong_key, monkeypatch, platform, builder):
    from nullion import model_clients, telegram_app
    from nullion.config import load_settings
    from nullion.credential_store import model_setup_error

    def unused(**_kwargs):
        raise AssertionError("the OpenAI key was used")

    def refused(_token):
        raise model_clients.ModelClientConfigurationError("HTTP 401. private-detail")

    monkeypatch.setattr(model_clients, "OpenAI", unused)
    monkeypatch.setattr(model_clients, "_load_codex_auth_json_tokens", lambda: None)
    monkeypatch.setattr(model_clients, "_load_persisted_codex_tokens", lambda: None)
    monkeypatch.setattr(model_clients, "_refresh_codex_access_token", refused)
    for name, value in {"NULLION_MODEL_PROVIDER": "codex", "NULLION_DISCORD_ENABLED": "true",
                        "OPENAI_API_KEY": "sk-platform", "NULLION_OPENAI_API_KEY": "sk-platform"}.items():
        monkeypatch.setenv(name, value)
    service = getattr(telegram_app, builder)(wrong_key, settings=load_settings())
    assert service.model_client is None
    reply = str(service.handle_text_request(text="こんにちは", platform=platform, chat_id="42").text)
    assert model_setup_error(load_settings().model) in reply
    assert "private-detail" not in reply and "sk-platform" not in reply


@pytest.mark.parametrize("provider,used", [("codex", True), ("openai", False)])
def test_signing_in_again_from_settings_restores_chat_without_a_restart(wrong_key, monkeypatch, tmp_path, provider, used):
    import base64
    import json

    from fastapi.testclient import TestClient

    from nullion import web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.model_clients import CodexResponsesModelClient
    from nullion.tools import ToolRegistry

    claims = {"https://api.openai.com/auth": {"chatgpt_account_id": "acct"}, "exp": 9_999_999_999}
    token = f"h.{base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip('=')}.s"

    async def signed_in(**_kwargs):
        yield {"type": "complete", "ok": True}

    monkeypatch.setenv("NULLION_MODEL_PROVIDER", provider)
    monkeypatch.setattr(web_app, "_stream_codex_reauth_events", signed_in)
    monkeypatch.setattr(web_app, "_read_credentials_json", lambda: {"provider": "codex", "keys": {"codex": token}})
    orchestrator = AgentOrchestrator(model_client=None)
    app = web_app.create_app(wrong_key, orchestrator=orchestrator,
                             registry=ToolRegistry(filesystem_allowed_roots=[tmp_path]))
    with TestClient(app) as web:
        assert '"ok": true' in web.get("/api/config/oauth/reauth/stream").text
    assert isinstance(orchestrator.model_client, CodexResponsesModelClient) is used
