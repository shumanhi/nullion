"""Connector settings, mail search and message reading against local fakes."""

import imaplib
import json
import socket
import threading
from types import SimpleNamespace

import pytest

from nullion import connections, providers, tools
from nullion.connector_mcp import mcp_request_headers


def _saved(**fields):
    return connections._coerce_connection({
        "connection_id": "c1", "workspace_id": "workspace_admin", "provider_id": "acme_connector_provider",
        "credential_ref": "ACME_TOKEN", **fields})


def test_existing_connections_keep_their_record_and_default_headers(monkeypatch):
    monkeypatch.setenv("ACME_TOKEN", "secret")
    connection = _saved()
    assert not {"auth_header", "request_headers"} & connection.to_dict().keys()
    assert tools._connector_request_headers(connection, "acme_connector_provider") == {
        "Accept": "application/json", "Authorization": "Bearer secret", "Connection": "close",
        "User-Agent": "Nullion connector_request/0.1"}


def test_key_header_and_extra_headers_survive_saving(tmp_path, monkeypatch):
    monkeypatch.setenv("ACME_TOKEN", "secret")
    path = tmp_path / "connections.json"
    record = _saved(auth_header="x-api-key:", request_headers="connection-id: a\nprovider-config-key: b").to_dict()
    connections.save_connection_registry({"connections": [record]}, path=path)
    connection, = connections.load_connection_registry(path=path).connections
    headers = tools._connector_request_headers(connection, "acme_connector_provider")
    assert headers["x-api-key"] == "secret" and "Authorization" not in headers
    assert headers["connection-id"] == "a" and headers["provider-config-key"] == "b"


@pytest.mark.parametrize("value", ["Authorization: x", "Host: x", "no separator", "bad name: x", "x-empty:"])
def test_unsafe_extra_headers_are_refused(value):
    with pytest.raises(ValueError):
        connections.clean_request_headers(value)


def test_mcp_names_are_encoded_when_they_are_not_plain_ascii():
    message = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "検索"}}
    assert mcp_request_headers(message, "k1")["Mcp-Name"] == "=?base64?5qSc57Si?="


class _ImapServer:
    """Accepts a search only when its text arrives as a literal."""

    def __init__(self, *, accept):
        self.accept, self.searches = accept, []
        self.socket = socket.socket()
        self.socket.bind(("127.0.0.1", 0))
        self.socket.listen()
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        connection, _ = self.socket.accept()
        stream = connection.makefile("rwb")

        def send(*lines):
            stream.write(b"".join(line + b"\r\n" for line in lines))
            stream.flush()

        send(b"* OK ready")
        for line in stream:
            tag = line.split()[0]
            if b"CAPABILITY" in line:
                send(b"* CAPABILITY IMAP4rev1", tag + b" OK done")
            elif b"SEARCH" in line:
                size = int(line.rsplit(b"{", 1)[1].split(b"}")[0]) if b"{" in line else None
                if size is None:
                    self.searches.append((line, None))
                    send(b"* SEARCH 1 2 3", tag + b" OK done")
                    continue
                send(b"+ go")
                self.searches.append((line, stream.read(size)))
                stream.readline()
                send(*((b"* SEARCH 7", tag + b" OK done") if self.accept else (tag + b" NO refused",)))
            else:
                send(tag + b" OK done")

    def client(self):
        client = imaplib.IMAP4(*self.socket.getsockname())
        client.state = "SELECTED"
        return client


@pytest.mark.parametrize("query", ["hello world", 'say "hi"', "請求書 café"])
def test_imap_search_sends_the_whole_text(query):
    server = _ImapServer(accept=True)
    assert providers._imap_search_ids(server.client(), query) == ["7"]
    (_, sent), = server.searches
    assert sent == query.encode()


def test_refused_imap_search_never_lists_unrelated_mail():
    server = _ImapServer(accept=False)
    with pytest.raises(RuntimeError, match="search failed"):
        providers._imap_search_ids(server.client(), "hello world")
    assert server.searches and all(sent == b"hello world" for _, sent in server.searches)


def test_himalaya_text_message_and_multiword_search(monkeypatch):
    commands = []
    text = "From: Ada <ada@example.com>\nTo: b@example.com\nSubject: Réunion\n\nFirst line\n\nSecond: line\n"

    def run(command, **_kwargs):
        commands.append(command)
        return SimpleNamespace(returncode=0, stderr="", stdout=json.dumps(text if command[1] == "message" else []))

    monkeypatch.setattr(providers.shutil, "which", lambda name: name)
    monkeypatch.setattr(providers, "subprocess", SimpleNamespace(run=run))
    monkeypatch.setattr(providers, "_google_workspace_himalaya_account_args", lambda principal: [])
    message = providers._google_workspace_email_read("9")
    assert (message["id"], message["subject"], message["from"]) == ("9", "Réunion", "Ada <ada@example.com>")
    assert message["body"] == "First line\n\nSecond: line"
    assert "--preview" in commands[0]
    providers._google_workspace_email_search('hello "big" world', 5)
    assert commands[1].count('"hello \\"big\\" world"') == 3


def test_missing_calendar_helper_does_not_claim_the_calendar_tool(tmp_path, monkeypatch):
    binding = {"plugin_name": "calendar_plugin", "provider_name": "google_workspace_provider"}
    monkeypatch.setattr(providers, "_GOOGLE_WORKSPACE_SCRIPT", tmp_path / "google_api.py")
    assert not providers.plugin_provider_available(**binding)
    (tmp_path / "google_api.py").touch()
    assert providers.plugin_provider_available(**binding)


def test_an_unknown_connector_is_corrected_before_anyone_is_asked(monkeypatch, tmp_path):
    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    monkeypatch.setenv("ACME_TOKEN", "secret")

    def ask(name, person="workspace_admin"):
        return tools._unknown_connector(tools.ToolInvocation("c", "connector_request", f"workspace:{person}",
                                                             {"provider_id": name, "url": "https://api.acme.test/tasks"}))

    assert ask("asana") is None  # Nothing is saved, so there is no name to offer.
    connections.save_connection_registry({"connections": [
        _saved().to_dict(), {**_saved().to_dict(), "connection_id": "c2", "provider_id": "off_connector_provider", "active": False}]})
    assert ask("acme_connector_provider") is None and ask("") is None
    refused = ask("asana")
    assert refused.status == "failed" and refused.output["executed"] is False
    assert refused.output["recovery"]["argument_constraints"] == {"provider_id": {"enum": ["acme_connector_provider"]}}
    # The saved one can serve another app, so the model is told that this one may not be connected.
    assert set(refused.output["saved_connectors"]) == {"acme_connector_provider"} and "not connected" in refused.output["recovery"]["instruction"]
    monkeypatch.setenv("OFF_CONNECTOR_PROVIDER_API_KEY", "hidden")
    # Another name for the saved connector itself, known by its key.
    assert ask("acme").output["saved_connectors"].keys() == {"acme_connector_provider"}
    off = ask("off_connector_provider")
    assert "Settings" in off.error and "hidden" not in off.error and "recovery" not in off.output
    # A member never learns the names of the owner's keys.
    monkeypatch.setattr(connections, "multi_user_connections_active", lambda: True)
    member = ask("off_connector_provider", "workspace_anna")
    assert "Settings" not in member.error and "API_KEY" not in member.error and not member.output.get("saved_connectors")
