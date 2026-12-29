"""Settings a user changes in the Web app: the sign-in, the model in the header and the mail connection."""
from __future__ import annotations

import json
import os

from fastapi.testclient import TestClient

from tests.e2e.test_web_surface_contracts import _free_port, _open_page, _UvicornThread, _web_app


def _setup(tmp_path, monkeypatch):
    from nullion import connections, web_app

    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / ".env"))
    monkeypatch.setattr(web_app, "_CREDENTIALS_PATH", tmp_path / "credentials.json")
    monkeypatch.setattr(connections, "_CONNECTIONS_PATH", tmp_path / "connections.json")
    for name in ("NULLION_PROVIDER_BINDINGS", "NULLION_ENABLED_PLUGINS", "NULLION_MODEL_PROVIDER", "NULLION_MODEL",
                 "OPENAI_API_KEY", "NULLION_OPENAI_API_KEY"):
        monkeypatch.setenv(name, "")
    return web_app, _web_app(tmp_path)


def test_disconnect_removes_only_the_chatgpt_sign_in(tmp_path, monkeypatch):
    web_app, (app, _runtime, _registry) = _setup(tmp_path, monkeypatch)
    web_app._write_credentials_json({
        "provider": "codex", "api_key": "access", "refresh_token": "ref", "model": "gpt-a",
        "keys": {"codex": "access", "openai": "sk-kept"}, "models": {"codex": "gpt-a, gpt-b"}}, before={})
    with TestClient(app) as client:
        reply = client.post("/api/config/oauth/disconnect", json={"provider": "codex"}).json()
    assert reply["ok"] is True and reply["removed"]
    saved = web_app._read_credentials_json()
    assert "api_key" not in saved and "refresh_token" not in saved
    assert saved["keys"] == {"openai": "sk-kept"} and saved["models"] == {"codex": "gpt-a, gpt-b"}


def test_mail_follows_a_replaced_connection(tmp_path, monkeypatch):
    _web, (app, _runtime, registry) = _setup(tmp_path, monkeypatch)
    for name in ("HOST", "USERNAME", "PASSWORD"):
        monkeypatch.setenv(f"NULLION_IMAP_WORK_{name}", "x")
    custom = {"workspace_id": "workspace_admin", "provider_id": "custom_api_provider",
              "provider_profile": "https://mail.example"}
    imap = {"workspace_id": "workspace_admin", "provider_id": "imap_smtp_provider", "credential_ref": "WORK"}
    with TestClient(app) as client:
        def save(*records):
            assert client.post("/api/connections", json={"connections": list(records)}).json()["ok"] is True
            return os.environ["NULLION_PROVIDER_BINDINGS"]

        assert save(custom) == "email_plugin=custom_api_provider"
        assert save(imap, custom) == "email_plugin=custom_api_provider"
        assert save(imap) == "email_plugin=imap_smtp_provider"
        assert "email_plugin=imap_smtp_provider" in (tmp_path / ".env").read_text(encoding="utf-8")
        assert "email_send" in {spec.name for spec in registry.list_specs()}


def test_picking_a_model_in_the_header_keeps_the_other_saved_models(tmp_path, monkeypatch):
    web_app, (app, _runtime, _registry) = _setup(tmp_path, monkeypatch)
    web_app._write_credentials_json({
        "provider": "openai", "api_key": "sk-e2e", "model": "gpt-a", "keys": {"openai": "sk-e2e"},
        "models": {"openai": "gpt-a, gpt-b, gpt-c"}}, before={})
    posted = {}

    def save(route):
        if route.request.method != "POST":
            return route.continue_()
        posted.update(json.loads(route.request.post_data))
        route.fulfill(status=200, content_type="application/json", body='{"ok": true}')

    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, _errors = _open_page(server.base_url)
        try:
            page.route("**/api/config", save)
            page.evaluate("""async () => {
              _headerConfig = {provider_models: {openai: 'gpt-a, gpt-b, gpt-c'}};
              await applyHeaderModelSelection('openai', 'gpt-b');
            }""")
        finally:
            browser.close()
            playwright.stop()
    assert posted["model_name"] == "gpt-b, gpt-a, gpt-c"
