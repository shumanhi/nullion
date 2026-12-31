"""A question about a connected service reaches that service, beside another connection saved the same way."""
import json
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from tests.e2e.test_memory_and_document_recall_contract import ScriptedProvider, pytestmark, response, setup, tool
from tests.workflow_provider_protocol import workflow_provider_reply


@pytest.mark.parametrize("prompt", [
    "Using my Tide Tables connection, how high was the water yesterday? Only read.",
    "Tide Tables の接続で、昨日の水位を読むだけで教えて。"])
def test_question_uses_the_named_connection(tmp_path, monkeypatch, prompt):
    from fastapi.testclient import TestClient
    from nullion import connections, connector_prompt_context, tools
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import _WebFetchResolution
    from nullion.web_app import create_app

    seen = []

    class Service(BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append((self.headers["Host"].split(":")[0], self.headers.get("Authorization")))
            body = b'{"highest_metres": 4.7}'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Service)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_address[1]
    monkeypatch.setattr(tools, "_resolve_web_fetch_resolution", lambda url: _WebFetchResolution(
        host=tools.urlparse(url).hostname, address_infos=(
            (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port)),)))
    runtime, registry = setup(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "0")
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / ".env"))
    monkeypatch.setenv("NULLION_CONNECTOR_ACCESS_ENABLED", "true")
    monkeypatch.setenv("FIRST_KEY", "first-secret")
    monkeypatch.setenv("TIDE_KEY", "tide-secret")
    monkeypatch.setattr(connections, "_CONNECTIONS_PATH", tmp_path / "connections.json")
    for name in ("_ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE", "_ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE", "_CONNECTIONS_STAMP",
                 "_PROVIDER_CONTEXT_IS_DUE"):
        monkeypatch.setattr(connector_prompt_context, name, None)

    def row(number, name, host, key):
        return {"connection_id": f"c{number}", "workspace_id": "workspace_admin", "display_name": name,
                "provider_id": "custom_connector_provider", "provider_profile": f"http://{host}:{port}",
                "credential_ref": key, "permission_mode": "read"}

    class Provider(ScriptedProvider):
        scoped = False

        def create(self, **kwargs):
            reply = workflow_provider_reply(kwargs, completion=True) or self.auxiliary(kwargs)
            if reply is not None:
                return reply
            text = json.dumps([kwargs.get("system"), kwargs.get("messages")], default=str)
            if "highest_metres" in text:
                return response("The water was 4.7 metres high.")
            if "connector_request" in {row["name"] for row in kwargs.get("tools", ())}:
                # The model can only name the connection because the message lists it.
                assert "custom_tide_tables_connector_provider" in text
                return tool("connector_request", {"provider_id": "custom_tide_tables_connector_provider",
                                                  "url": f"http://tides.test:{port}/levels"})
            assert not self.scoped, "The selected connection must open its tool at once."
            self.scoped = True
            return tool("request_tool_scope", {
                "capabilities": ["connector"], "source_user_requested": True, "source_evidence": "Tide Tables",
                "connector_app_ids": ["tide-tables"], "tool_names": ["connector_request"]})

    first, second = row(1, "First gateway", "first.test", "FIRST_KEY"), row(2, "Tide Tables", "tides.test", "TIDE_KEY")
    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=Provider()), registry)) as client:
            assert client.post("/api/connections", json={"connections": [first]}).json()["ok"] is True
            connector_prompt_context.active_connector_provider_context_snapshot()  # As after a start or an earlier message.
            assert client.post("/api/connections", json={"connections": [first, second]}).json()["ok"] is True
            answer = client.post("/api/chat", json={"text": prompt, "conversation_id": "web:tides", "turn_id": "tides"})
    finally:
        server.shutdown()
        server.server_close()
    assert answer.status_code == 200 and "4.7" in answer.json()["text"], answer.text
    assert seen == [("tides.test", "Bearer tide-secret")]
    turn = [event for event in runtime.store.list_conversation_events("web:tides")
            if event.get("event_type") == "conversation.chat_turn"][-1]
    used = [row["tool_name"] for row in turn["tool_results"]]
    assert "connector_request" in used and not any(name.startswith(("browser_", "web_")) for name in used)
    assert "secret" not in json.dumps(turn)
