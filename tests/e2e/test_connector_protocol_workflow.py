"""Saved connector headers and MCP sessions through the real Settings route and connector_request."""

import json
import os
import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from tests.e2e.test_provider_tool_matrix_contracts import _web_app

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


def test_saved_connection_reaches_a_strict_mcp_server(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import connections, tools
    from nullion.tools import ToolInvocation, _WebFetchResolution

    seen = []
    release = threading.Event()

    class McpServer(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self):
            message = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            seen.append((message["method"], dict(self.headers.items())))
            headers = {name.lower(): value for name, value in self.headers.items()}
            accepted = (headers.get("x-api-key") == "secret-e2e" and headers.get("connection-id") == "account-1"
                        and "authorization" not in headers
                        and {part.strip() for part in headers["accept"].split(",")}
                        == {"application/json", "text/event-stream"})
            opened = message["method"] == "initialize" or headers.get("mcp-session-id") == "session-1"
            if not accepted or not opened:
                self.send_response(401 if not accepted else 404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            if "id" not in message:
                self.send_response(202)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            result = {"protocolVersion": "2025-06-18"} if message["method"] == "initialize" else {"tools": [{"name": "lookup"}]}
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            if message["method"] == "initialize":
                self.send_header("Mcp-Session-Id", "session-1")
            self.send_header("Connection", "close")
            self.end_headers()
            progress = {"jsonrpc": "2.0", "method": "notifications/progress", "params": {}}
            for event in (progress, {"jsonrpc": "2.0", "id": message["id"], "result": result}):
                self.wfile.write(f"event: message\ndata: {json.dumps(event)}\n\n".encode())
            self.wfile.flush()
            release.wait(30)  # The reply must be used without waiting for the stream to close.
            self.close_connection = True

        def log_message(self, *args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), McpServer)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_address[1]
    url = f"http://mocked-mcp.test:{port}/mcp"
    addresses = ((socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port)),)
    monkeypatch.setattr(tools, "_resolve_web_fetch_resolution",
                        lambda target: _WebFetchResolution(host="mocked-mcp.test", address_infos=addresses))
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / ".env"))
    monkeypatch.setenv("NULLION_CONNECTOR_ACCESS_ENABLED", "true")
    monkeypatch.setenv("ACME_TOKEN", "")
    monkeypatch.setattr(connections, "_CONNECTIONS_PATH", tmp_path / "connections.json")
    app, _runtime, registry = _web_app(tmp_path)
    record = {
        "connection_id": "conn-acme", "workspace_id": "workspace_admin", "provider_id": "acme_connector_provider",
        "display_name": "ACME", "provider_profile": url, "credential_ref": "ACME_TOKEN", "permission_mode": "write",
        "auth_header": "x-api-key", "request_headers": "connection-id: account-1", "_credential_value": "secret-e2e",
    }

    def send(method, **fields):
        return registry.invoke(ToolInvocation(method, "connector_request", "web:operator", {
            "provider_id": "acme_connector_provider", "url": url, "method": "POST",
            "json": {"jsonrpc": "2.0", "method": method, **fields}}))

    try:
        with TestClient(app) as client:
            refused = client.post("/api/connections", json={"connections": [{**record, "request_headers": "Host: x"}]})
            assert refused.status_code == 400 and "Host" in refused.json()["error"]
            assert client.post("/api/connections", json={"connections": [record]}).json()["ok"] is True
            listed = client.get("/api/connections").json()["connections"][0]
            assert listed["auth_header"] == "x-api-key" and listed["request_headers"] == {"connection-id": "account-1"}
            page = client.get("/").text
            assert 'id="new-connection-auth-header"' in page and 'id="new-connection-request-headers"' in page

        opened = send("initialize", id=1, params={"protocolVersion": "2025-06-18", "capabilities": {}})
        assert opened.status == "completed", opened.error
        assert send("notifications/initialized").output["status_code"] == 202
        listing = send("tools/list", id=2)
    finally:
        release.set()
        server.shutdown()
        server.server_close()

    assert listing.status == "completed", listing.error
    assert listing.output["json"]["result"] == {"tools": [{"name": "lookup"}]}
    method, headers = seen[-1]
    headers = {name.lower(): value for name, value in headers.items()}
    assert method == headers["mcp-method"] == "tools/list" and headers["mcp-protocol-version"] == "2025-06-18"
    assert "secret-e2e" not in json.dumps(listing.output)
