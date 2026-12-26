"""A structured two-step plan reaches real Chromium and HTTP artifact delivery."""
import io
import json
import os
import socket
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Thread

import pytest

from tests.e2e.test_tracker_status_delivery import setup
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")


@pytest.mark.parametrize("description", ["現在のページの画像を送ってください", "Envía una captura de la página"])
def test_required_capture_survives_omitted_delivery_declaration(tmp_path, monkeypatch, description):
    from fastapi.testclient import TestClient
    from PIL import Image
    from nullion.plugins.browser_plugin import register_browser_tools

    class Page(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "text/html")
            self.end_headers()
            self.wfile.write(b'<body style="background:#16aabd"><h1>Current observation 37</h1></body>')

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Page)
    Thread(target=server.serve_forever, daemon=True).start()
    # localhost is a URL boundary, not a natural-language routing trigger.
    url = f"http://capture.localhost:{server.server_port}/"
    resolve = socket.getaddrinfo
    monkeypatch.setattr(socket, "getaddrinfo", lambda host, *args, **kwargs:
        resolve("127.0.0.1" if host == "capture.localhost" else host, *args, **kwargs))
    prompt = description + " " + url
    monkeypatch.setenv("NULLION_BROWSER_BACKEND", "playwright")
    monkeypatch.setenv("NULLION_BROWSER_HEADLESS", "true")
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.setenv("NULLION_TASK_DECOMPOSITION_ENABLED", "0")

    class Model:
        def create(self, **kwargs):
            if '"deliver":true' in kwargs.get("system", ""):
                return {"stop_reason": "end_turn", "content": [{"type": "text",
                    "text": json.dumps({"deliver": True, "quote": description})}]}
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            names = {row["name"] for row in kwargs.get("tools", [])}
            if "select_attachment_format" in names:
                return {"stop_reason": "tool_use", "content": [{"type": "tool_use", "id": "format",
                    "name": "select_attachment_format", "input": {"extension": None, "confidence": 1}}]}
            decision = {"web_action": "browser_interaction", "requested_tool_names": ["browser_navigate", "browser_screenshot"],
                "required_tool_names": ["browser_navigate", "browser_screenshot"],
                "requested_artifact_extensions": [".png"], "source_artifact_delivery_requested": False,
                "source_artifact_request_evidence": "", "confidence": 1}
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": json.dumps(decision)}]}

    app, runtime, _ = setup(tmp_path, monkeypatch, Model())
    registry = app.state.live_tracker_engine.registry
    register_browser_tools(registry)
    try:
        with TestClient(app) as client:
            response = client.post("/api/chat", json={"text": prompt, "conversation_id": "web:required-capture"})
            assert response.status_code == 200, response.text
            payload = response.json()
            turns = runtime.store.list_recent_conversation_events("web:required-capture", event_type="conversation.chat_turn")
            results = turns[-1]["tool_results"]
            assert [row["tool_name"] for row in results] == ["browser_navigate", "browser_screenshot"], payload
            assert all(row["status"] == "completed" for row in results), results
            assert len(payload.get("artifacts") or []) == 1, payload
            artifact = client.get(payload["artifacts"][0]["url"])
            assert artifact.status_code == 200
            with Image.open(io.BytesIO(artifact.content)) as image:
                assert image.format == "PNG"
                assert any(lo != hi for lo, hi in image.convert("RGB").getextrema())
            assert "Opened " + url != payload["text"]
    finally:
        server.shutdown()
        server.server_close()
