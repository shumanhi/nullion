"""The Settings model test must work with an OpenAI reasoning model."""

import json
import os
from pathlib import Path

import httpx
import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="set NULLION_RUN_E2E=1")


def test_settings_test_reaches_openai_while_another_endpoint_is_active(tmp_path: Path, monkeypatch) -> None:
    from fastapi.testclient import TestClient
    from openai import OpenAI

    from nullion import model_clients
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app

    seen = []

    def openai_api(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        seen.append((str(request.url), request.headers["authorization"], body))
        if "max_tokens" in body:
            return httpx.Response(400, json={"error": {
                "message": "Unsupported parameter: 'max_tokens' is not supported with this model. "
                           "Use 'max_completion_tokens' instead.",
                "type": "invalid_request_error", "param": "max_tokens", "code": "unsupported_parameter"}})
        return httpx.Response(200, json={
            "id": "r", "object": "response", "created_at": 1, "model": body["model"], "status": "completed",
            "parallel_tool_calls": True, "tool_choice": "auto", "tools": [],
            "output": [{"type": "message", "id": "m", "role": "assistant", "status": "completed",
                        "content": [{"type": "output_text", "text": "ok", "annotations": []}]}]})

    # Only the network is replaced. The SDK still builds the real request.
    monkeypatch.setattr(model_clients, "OpenAI", lambda **kw: OpenAI(
        **kw, http_client=httpx.Client(transport=httpx.MockTransport(openai_api))))
    for name, value in {"NULLION_MODEL_PROVIDER": "custom", "NULLION_OPENAI_API_KEY": "local-key",
                        "OPENAI_API_KEY": "local-key", "NULLION_OPENAI_BASE_URL": "http://127.0.0.1:9/v1"}.items():
        monkeypatch.setenv(name, value)

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    app = create_app(runtime, orchestrator=None, registry=ToolRegistry(filesystem_allowed_roots=[tmp_path]))
    with TestClient(app) as web:
        reply = web.post("/api/config/model-test", json={
            "model_provider": "openai", "model_name": "gpt-5.5", "api_key": "sk-new", "reasoning_effort": "medium"})

    assert reply.status_code == 200, reply.text
    assert reply.json() == {"ok": True, "provider": "openai", "model": "gpt-5.5", "stop_reason": "end_turn"}
    url, authorization, body = seen[-1]
    assert (url, authorization) == ("https://api.openai.com/v1/responses", "Bearer sk-new")
    assert body["reasoning"] == {"effort": "medium"}
