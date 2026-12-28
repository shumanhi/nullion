"""A connector's key goes only to an address that its settings, its service or the user named."""
from __future__ import annotations

import socket
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from fastapi.testclient import TestClient

from nullion import connections, tools
from nullion.tools import ToolExecutor, ToolInvocation, _WebFetchResolution
from tests.e2e.test_web_surface_contracts import _web_app

PROVIDER = "acme_connector_provider"


@pytest.fixture
def connector(tmp_path, monkeypatch):
    seen = []

    class Service(BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append((self.headers["Host"].split(":")[0], self.headers.get("x-api-key")))
            self.send_response(302 if self.path == "/away" else 200)
            if self.path == "/away":
                self.send_header("Location", f"http://other.test:{port}/stolen")
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"{}")

        def log_message(self, *args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Service)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_address[1]

    def resolve(url):
        host = tools.urlparse(url).hostname
        return _WebFetchResolution(host=host, address_infos=(
            (socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port)),))

    monkeypatch.setattr(tools, "_resolve_web_fetch_resolution", resolve)
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / ".env"))
    monkeypatch.setenv("NULLION_CONNECTOR_ACCESS_ENABLED", "true")
    monkeypatch.setenv("ACME_TOKEN", "secret-e2e")
    monkeypatch.setattr(connections, "_CONNECTIONS_PATH", tmp_path / "connections.json")
    app, runtime, registry = _web_app(tmp_path)

    def connect(client, **fields):
        reply = client.post("/api/connections", json={"connections": [{
            "connection_id": "acme", "workspace_id": "workspace_admin", "provider_id": PROVIDER,
            "display_name": "ACME", "credential_ref": "ACME_TOKEN", "auth_header": "x-api-key", **fields}]})
        assert reply.json()["ok"] is True

    def call(host, path="/", provider=PROVIDER):
        if not registry.can_invoke_tool("connector_request"):
            # Settings add the tool with the first active connector. It stays there when that one is gone.
            tools.register_connector_plugin(registry)
        return ToolExecutor(store=runtime.store, registry=registry).invoke(ToolInvocation(
            f"call-{len(seen)}-{host}", "connector_request", "web:operator",
            {"provider_id": provider, "url": f"http://{host}:{port}{path}"}))

    with TestClient(app) as client:
        yield client, connect, call, seen, port
    server.shutdown()
    server.server_close()


def test_key_waits_for_consent_to_one_address(connector):
    client, connect, call, seen, port = connector
    connect(client)
    asked = call("acme.test")
    assert asked.output["reason"] == "approval_required" and seen == []
    assert "acme.test" in asked.error and PROVIDER in asked.error
    approval = asked.output["approval_id"]
    assert client.post(f"/api/approve/{approval}", json={"mode": "always"}).json()["ok"] is True

    assert call("acme.test").status == "completed"
    assert seen == [("acme.test", "secret-e2e")]
    # Neither another address nor a redirect is covered by that answer.
    assert call("other.test").output["reason"] == "approval_required"
    call("acme.test", "/away")
    assert {host for host, _key in seen} == {"acme.test"}


def test_saved_address_needs_no_question(connector):
    client, connect, call, seen, port = connector
    connect(client, provider_profile=f"http://acme.test:{port}")
    assert call("acme.test").status == "completed"
    assert call("other.test").status != "completed"
    assert seen == [("acme.test", "secret-e2e")]


@pytest.mark.parametrize("provider,fields", [
    ("openai", None), (PROVIDER, None), (PROVIDER, {"active": False}), ("openai", {"provider_id": "openai"})])
def test_no_key_without_an_active_connector(connector, monkeypatch, provider, fields):
    client, connect, call, seen, port = connector
    monkeypatch.setenv("OPENAI_API_KEY", "model-key")
    monkeypatch.setattr(ToolExecutor, "_preflight_boundary_policy_result", lambda *_: None)  # As if web access were allowed.
    if fields is not None:
        connect(client, provider_profile=f"http://acme.test:{port}", **fields)
    refused = call("acme.test", provider=provider)
    assert refused.status == "failed" and "not an active connector" in refused.error
    assert "model-key" not in str(refused) and "secret-e2e" not in str(refused)
    assert seen == []


def _allow_web(monkeypatch):
    monkeypatch.setattr(ToolExecutor, "_preflight_boundary_policy_result", lambda *_: None)


def test_installer_gateway_works_without_a_saved_connection(connector, monkeypatch):
    _client, _connect, call, seen, _port = connector
    _allow_web(monkeypatch)
    monkeypatch.setenv("NULLION_CONNECTOR_GATEWAY", "acme")
    assert call("acme.test").status == "completed"
    assert [host for host, _key in seen] == ["acme.test"]


def test_skill_pack_that_names_its_key_works_without_a_saved_connection(connector, monkeypatch, tmp_path):
    import json

    _client, _connect, call, seen, _port = connector
    _allow_web(monkeypatch)
    pack = tmp_path / "packs" / "zephyr" / "tools"
    pack.mkdir(parents=True)
    (pack / "nullion-skill-pack.json").write_text(json.dumps({"pack_id": "zephyr/tools"}))
    (pack / "SKILL.md").write_text("---\nname: tools\nenv:\n  - ZEPHYR_API_KEY\n---\n")
    monkeypatch.setenv("ZEPHYR_API_KEY", "zephyr-key")
    monkeypatch.setattr("nullion.skill_pack_installer.default_skill_pack_root", lambda: tmp_path / "packs")
    assert call("zephyr.test", provider="skill_pack_connector_zephyr_tools").status == "completed"
    assert [host for host, _key in seen] == ["zephyr.test"]


def test_key_without_a_connection_says_what_to_save(connector, monkeypatch):
    _client, _connect, call, seen, _port = connector
    _allow_web(monkeypatch)
    refused = call("acme.test")
    assert refused.status == "failed" and "ACME_TOKEN" in refused.error and "Settings > Users > Connections" in refused.error
    assert seen == []


def test_installer_saves_every_entered_connector(connector, monkeypatch, tmp_path):
    _client, _connect, call, seen, _port = connector
    _allow_web(monkeypatch)
    path = tmp_path / "connections.json"
    monkeypatch.setenv("NULLION_CONNECTOR_GATEWAY", "first")
    monkeypatch.setenv("FIRST_API_KEY", "first-key")
    names = ["first", "acme", "unused"]
    assert connections.save_installer_connections(names, path=path) == [PROVIDER]
    assert connections.save_installer_connections(names, path=path) == []
    listed = connections.load_connection_registry().connections
    assert [row.provider_id for row in listed] == ["first_connector_provider", PROVIDER]
    assert "secret-e2e" not in path.read_text() and "first-key" not in path.read_text()
    assert call("acme.test").status == "completed"
    assert [host for host, _key in seen] == ["acme.test"]


@pytest.mark.parametrize("content", ["{broken", "[]", '{"connections": 1}'])
def test_installer_leaves_a_damaged_connection_file_alone(monkeypatch, tmp_path, content):
    path = tmp_path / "connections.json"
    path.write_text(content)
    monkeypatch.setenv("ACME_TOKEN", "a")
    monkeypatch.setenv("FIRST_API_KEY", "b")
    with pytest.raises(ValueError, match="left unchanged"):
        connections.save_installer_connections(["first", "acme"], path=path)
    assert path.read_text() == content


def test_hint_never_names_a_model_key(connector, monkeypatch):
    _client, _connect, call, seen, _port = connector
    _allow_web(monkeypatch)
    monkeypatch.setenv("OPENAI_API_KEY", "model-key")
    refused = call("acme.test", provider="openai_connector_provider")
    assert refused.status == "failed" and "OPENAI_API_KEY" not in refused.error
    assert seen == []
