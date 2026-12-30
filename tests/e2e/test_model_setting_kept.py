"""Saving Settings keeps the model that answers, and a model the provider refuses is never the default."""
from __future__ import annotations

import json
import os
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="set NULLION_RUN_E2E=1")


@pytest.fixture
def provider(monkeypatch):
    """OpenAI's service with two models, on this machine. The real SDK sends the requests."""
    from openai import OpenAI

    from nullion import model_clients

    asked = []

    class Service(BaseHTTPRequestHandler):
        def do_POST(self):
            model = json.loads(self.rfile.read(int(self.headers["content-length"])))["model"]
            asked.append(model)
            if model == "silent":
                release.wait(10)
            status, body = 200, {
                "id": "r", "object": "response", "created_at": 1, "model": model, "status": "completed",
                "parallel_tool_calls": True, "tool_choice": "auto", "tools": [],
                "output": [{"type": "message", "id": "m", "role": "assistant", "status": "completed",
                            "content": [{"type": "output_text", "text": "ok", "annotations": []}]}]}
            if model == "other-setting":
                status, body = 400, {"error": {"message": "other-setting has no such level", "param": "reasoning.effort"}}
            elif model not in {"works-1", "works-2", "silent"}:
                status, body = 400, {"error": {"message": f"El modelo '{model}' no está disponible.", "param": None}}
            data = json.dumps(body).encode()
            try:
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
            except OSError:
                pass  # The one who asked has stopped waiting.

        def log_message(self, *_args):
            pass

    release = Event()
    server = ThreadingHTTPServer(("127.0.0.1", 0), Service)
    Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setattr(model_clients, "OpenAI", lambda **kw: OpenAI(
        **{**kw, "base_url": f"http://127.0.0.1:{server.server_port}/v1"}))
    monkeypatch.setattr("nullion.live_model._CHECK_SECONDS", 1.0)
    yield asked
    release.set()
    server.shutdown()
    server.server_close()


def _nullion(tmp_path, monkeypatch, saved_models: str):
    """The running model is only in the settings file. The saved list is older."""
    from nullion import web_app
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry

    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / ".env"))
    monkeypatch.setattr(web_app, "_CREDENTIALS_PATH", tmp_path / "credentials.json")
    for name, value in {"NULLION_MODEL_PROVIDER": "openai", "NULLION_MODEL": "works-1", "NULLION_OPENAI_API_KEY": "sk-e2e",
                        "OPENAI_API_KEY": "sk-e2e", "NULLION_OPENAI_BASE_URL": "", "OPENAI_BASE_URL": "",
                        "NULLION_ADMIN_FORCED_MODEL": "", "NULLION_ADMIN_FORCED_PROVIDER": ""}.items():
        monkeypatch.setenv(name, value)
    web_app._write_credentials_json({
        "provider": "openai", "api_key": "sk-e2e", "model": saved_models.partition(",")[0],
        "keys": {"openai": "sk-e2e"}, "models": {"openai": saved_models}}, before={})
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    orchestrator = SimpleNamespace(model_client=SimpleNamespace(model="works-1"))
    orchestrator.use_model = lambda client: setattr(orchestrator, "model_client", client)
    app = web_app.create_app(runtime, orchestrator=orchestrator, registry=ToolRegistry(filesystem_allowed_roots=[tmp_path]))
    return web_app, app, orchestrator


def test_saving_another_setting_keeps_the_running_model(tmp_path, monkeypatch, provider):
    from tests.e2e.test_web_surface_contracts import _free_port, _open_page, _open_settings_tab, _UvicornThread

    _web_app, app, orchestrator = _nullion(tmp_path, monkeypatch, "old-and-refused")
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            _open_settings_tab(page, "model")
            shown = page.locator("#chat-model-list .chat-model-item").evaluate_all(
                "rows => rows.map(row => row.dataset.modelName)")
            assert shown == ["works-1", "old-and-refused"]
            with page.expect_response(lambda reply: reply.url.endswith("/api/config") and reply.request.method == "POST") as saved:
                page.locator('.modal-footer button:has-text("Save changes")').click()
            assert saved.value.json()["ok"] is True
            assert not errors
        finally:
            browser.close()
            playwright.stop()
    assert os.environ["NULLION_MODEL"] == "works-1" == orchestrator.model_client.model
    assert provider == [], "Saving another setting asks no model"


@pytest.mark.parametrize("path, body", [
    ("/api/config", {"model_provider": "openai", "model_name": "refused-9, works-1"}),
    ("/api/config", {"model_provider": "openai", "model_name": "works-1, refused-9"}),
    ("/api/config/model-force", {"model_provider": "openai", "model_name": "refused-9"}),
])
def test_a_refused_model_is_named_and_not_saved(tmp_path, monkeypatch, provider, path, body):
    from fastapi.testclient import TestClient

    web_app, app, orchestrator = _nullion(tmp_path, monkeypatch, "works-1")
    before = web_app._read_credentials_json()
    with TestClient(app) as web:
        reply = web.post(path, json=body)
    assert reply.status_code == 400 and "refused-9" in reply.json()["error"]
    assert web_app._read_credentials_json() == before
    assert os.environ["NULLION_MODEL"] == "works-1" and not os.environ.get("NULLION_ADMIN_FORCED_MODEL")
    assert provider == ["refused-9"]


def test_a_new_default_is_not_beaten_by_an_older_one_for_all_chats(tmp_path, monkeypatch, provider):
    from fastapi.testclient import TestClient

    web_app, app, orchestrator = _nullion(tmp_path, monkeypatch, "works-1")
    with TestClient(app) as web:
        assert web.post("/api/config/model-force", json={"model_provider": "openai", "model_name": "works-1"}).json()["ok"]
        assert web.post("/api/config", json={"model_provider": "openai", "model_name": "works-2, works-1"}).json()["ok"]
        shown = web.get("/api/config").json()
    assert (shown["model_name"], shown["admin_forced_model"]) == ("works-2", None)
    assert orchestrator.model_client.model == "works-2"
    assert "admin_forced_model" not in web_app._read_credentials_json()


@pytest.mark.parametrize("model", ["silent", "other-setting"])
def test_only_a_clear_refusal_keeps_a_model_from_being_saved(tmp_path, monkeypatch, provider, model):
    from fastapi.testclient import TestClient

    _web_app, app, orchestrator = _nullion(tmp_path, monkeypatch, "works-1")
    with TestClient(app) as web:
        assert web.post("/api/config", json={"model_provider": "openai", "model_name": f"{model}, works-1"}).json()["ok"]
    assert orchestrator.model_client.model == model and provider == [model]


@pytest.mark.parametrize("model, named", [("refused-9", True), ("works-1", False)])
def test_the_chat_names_a_refused_model(tmp_path, monkeypatch, provider, model, named):
    from nullion import chat_operator
    from nullion.config import load_settings, provider_environment
    from nullion.model_clients import build_model_client_from_settings
    from nullion.runtime import bootstrap_persistent_runtime

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    now = datetime.now(UTC).isoformat()
    runtime.store.add_doctor_action({
        "action_id": "outage", "owner": "doctor", "action_type": "inspect", "summary": "Model", "severity": "high",
        "status": "pending", "recommendation_code": "model_api_unreachable", "error": "HTTP 400", "created_at": now, "updated_at": now})
    client = build_model_client_from_settings(load_settings(env=provider_environment(
        "openai", model, api_key="sk-e2e", stored={})))
    for _question in ("¿Qué tiempo hace?", "Noch eine Frage"):
        reply = chat_operator._chat_model_issue_reply(runtime, message=_question, model_client=client)
        assert (reply is not None and model in reply) is named
    assert provider == [model], "The provider is asked once, not before every question"
