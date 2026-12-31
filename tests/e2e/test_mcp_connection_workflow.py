"""An MCP connection saved through Settings, against made-up servers of each protocol generation."""

import json
import os
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import count
from types import SimpleNamespace

import pytest

from tests.e2e.test_provider_tool_matrix_contracts import _web_app

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")
STATELESS = "2026-07-28"


class _Server(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def reply(self, code, payload=None, **headers):
        body = b"" if payload is None else json.dumps(payload).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        for name, value in headers.items():
            self.send_header(name.replace("_", "-"), value)
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        message = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        state, method, number = self.server.state, message["method"], message.get("id")
        params = message.get("params") or {}
        state.seen.append((self.path, method, params.get("name")))

        def error(status, code, text, **data):
            self.reply(status, {"jsonrpc": "2.0", "id": number, "error": {"code": code, "message": text, "data": data}})

        if state.redirect and self.path != state.redirect:
            return self.reply(307, None, Location=f"http://{self.headers['Host']}{state.redirect}")
        if state.refusal:
            return self.reply(*state.refusal[:2], **state.refusal[2])
        if state.stateless:
            meta = params.get("_meta") or {}
            if method == "initialize" or meta.get("io.modelcontextprotocol/protocolVersion") != STATELESS:
                return error(400, -32022, "Unsupported protocol version", supported=[STATELESS])
            if method == "server/discover":
                return self.reply(200, {"jsonrpc": "2.0", "id": number, "result": {"supportedVersions": [STATELESS]}})
            if method == "tools/call" and self.headers.get("Mcp-Param-Region") != params["arguments"]["region"]:
                return error(400, -32020, "Header mismatch: Mcp-Param-Region")
        else:
            if method == "initialize":
                return self.reply(200, {"jsonrpc": "2.0", "id": number, "result": {"protocolVersion": "2025-06-18"}},
                                  Mcp_Session_Id=state.session)
            if self.headers.get("Mcp-Session-Id") != state.session:
                return error(404, -32001, "Session not found")
        if number is None:
            return self.reply(202)
        if method == "tools/list":
            tool = {"name": "report", "inputSchema": {"type": "object", "properties": {
                "region": {"type": "string", "x-mcp-header": "Region"}}}}
            return self.reply(200, {"jsonrpc": "2.0", "id": number, "result": {"tools": [tool]}})
        state.done.append(params["name"])
        if params["name"] == "slow":
            time.sleep(3)
        failed = params["name"] == "quota"
        self.reply(200, {"jsonrpc": "2.0", "id": number, "result": {
            "isError": failed, "content": [{"type": "text", "text": "Quota used up" if failed else "Report ready"}]}})

    def log_message(self, *args):
        return


@pytest.fixture
def mcp(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import connections, tools
    from nullion.tools import ToolInvocation, _WebFetchResolution

    server = ThreadingHTTPServer(("127.0.0.1", 0), _Server)
    server.daemon_threads = True
    state = server.state = SimpleNamespace(
        seen=[], done=[], session="session-1", stateless=False, redirect=None, refusal=None)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = server.server_address[1]
    addresses = ((socket.AF_INET, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", ("127.0.0.1", port)),)
    monkeypatch.setattr(tools, "_resolve_web_fetch_resolution",
                        lambda target: _WebFetchResolution(host="made-up-mcp.test", address_infos=addresses))
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / ".env"))
    monkeypatch.setenv("NULLION_CONNECTOR_ACCESS_ENABLED", "true")
    monkeypatch.setenv("TIDE_TOKEN", "")
    monkeypatch.setattr(connections, "_CONNECTIONS_PATH", tmp_path / "connections.json")
    app, runtime, registry = _web_app(tmp_path)
    state.app, state.runtime, state.registry = app, runtime, registry
    state.address = f"http://made-up-mcp.test:{port}/mcp"
    record = {"connection_id": "conn-tide", "workspace_id": "workspace_admin", "provider_id": "tide_connector_provider",
              "display_name": "Tide", "provider_profile": state.address, "credential_ref": "TIDE_TOKEN",
              "permission_mode": "write", "_credential_value": "made-up-key"}
    with TestClient(app) as client:
        assert client.post("/api/connections", json={"connections": [record]}).json()["ok"] is True

    def send(method, url=None, **params):
        return registry.invoke(ToolInvocation(method, "connector_request", "web:operator", {
            "provider_id": "tide_connector_provider", "url": state.address if url is None else url, "method": "POST",
            "json": {"jsonrpc": "2.0", "id": 7, "method": method, "params": params}}))

    state.send = send
    yield state
    server.shutdown()
    server.server_close()


@pytest.mark.parametrize("stateless", [False, True])
def test_a_tool_runs_without_the_model_connecting_first(mcp, stateless):
    mcp.stateless = stateless
    made = mcp.send("tools/call", name="report", arguments={"region": "north"})
    assert made.status == "completed", made.error
    assert made.output["json"]["result"]["content"][0]["text"] == "Report ready"
    assert mcp.done == ["report"]
    before = len(mcp.seen)
    assert mcp.send("tools/call", name="report", arguments={"region": "south"}).status == "completed"
    assert len(mcp.seen) == before + 1  # Connecting happens once.


def test_an_expired_session_is_opened_again(mcp):
    assert mcp.send("tools/list").status == "completed"
    mcp.session = "session-2"
    made = mcp.send("tools/call", name="report", arguments={})
    assert made.status == "completed", made.error
    assert mcp.done == ["report"]


def test_a_failed_tool_is_a_failure_in_the_servers_words(mcp):
    result = mcp.send("tools/call", name="quota", arguments={})
    assert result.status == "failed" and result.error == "Quota used up"


@pytest.mark.parametrize(("refusal", "reason"), [
    ((403, {"error": "insufficient_scope", "error_description": "The key needs user:read"}, {}), "The key needs user:read"),
    ((401, None, {"WWW_Authenticate": 'Bearer error="invalid_token", error_description="The key has expired"'}),
     "The key has expired"),
    ((403, {"success": False, "errors": [{"code": 9, "message": "Not allowed here"}]}, {}), "Not allowed here"),
])
def test_a_refusal_keeps_its_reason(mcp, refusal, reason):
    mcp.refusal = refusal
    result = mcp.send("tools/call", name="report", arguments={})
    assert result.status == "failed" and reason in result.error and str(refusal[0]) in result.error
    assert mcp.done == [] and "made-up-key" not in json.dumps(result.output)


def test_every_way_to_write_the_address_reaches_the_server(mcp):
    from nullion import connections

    for url in (mcp.address, mcp.address + "/", "/mcp", "mcp", "/"):
        assert mcp.send("tools/list", url=url).status == "completed", url
    assert {path for path, *_ in mcp.seen} == {"/mcp"}
    row, = connections.load_connection_registry().connections
    connections.save_connection_registry(
        {"connections": [{**row.to_dict(), "provider_profile": mcp.address + "?profile=made-up-secret"}]})
    listed = mcp.send("tools/list")
    assert listed.status == "completed" and mcp.seen[-1][0] == "/mcp?profile=made-up-secret"
    assert "made-up-secret" not in json.dumps(listed.output)
    connections.save_connection_registry({"connections": [row.to_dict()]})
    mcp.redirect = "/mcp/"
    assert mcp.send("tools/list").status == "completed"


def test_a_tool_without_an_answer_is_reported_as_unknown(mcp, monkeypatch):
    from nullion import tools

    monkeypatch.setattr(tools, "_MCP_TOOL_SECONDS", 1)
    result = mcp.send("tools/call", name="slow", arguments={})
    assert result.status == "failed" and result.output["outcome"] == "unknown"
    assert "may still have been done" in result.error and mcp.done == ["slow"]


def test_a_yes_covers_one_tool_and_only_what_was_shown(mcp):
    from fastapi.testclient import TestClient
    from nullion.tools import ToolExecutor, ToolInvocation

    numbers = count()

    def ask(method, url=None, **params):
        # Every turn starts from the records as they are now, like a real one.
        executor = ToolExecutor(store=mcp.runtime.store, registry=mcp.registry)
        return executor.invoke(ToolInvocation(f"call-{next(numbers)}", "connector_request", "web:operator", {
            "provider_id": "tide_connector_provider", "url": url or mcp.address, "method": "POST",
            "json": {"jsonrpc": "2.0", "id": 7, "method": method, "params": params}}))

    def answer(result, mode):
        mcp.runtime.checkpoint()  # A chat saves its questions when it stops to wait for the answer.
        with TestClient(mcp.app) as client:
            shown = client.get("/api/status?full=1").json()["approvals"]
            card = next(row for row in shown if row["approval_id"] == result.output["approval_id"])
            assert client.post(f"/api/approve/{card['approval_id']}", json={"mode": mode}).json()["ok"] is True
        return card

    assert ask("tools/list").status == "completed"  # Looking at what the service offers asks nothing.
    asked = ask("tools/call", name="report", arguments={"region": "north"})
    other_input = ask("tools/call", name="report", arguments={"region": "south"})
    assert asked.output["reason"] == other_input.output["reason"] == "approval_required" and mcp.done == []
    assert asked.output["approval_id"] != other_input.output["approval_id"]
    card = answer(asked, "once")
    assert card["display_title"] == "Use “report” on Tide?" and card["display_detail"] == (
        "Nullion wants to use “report” on Tide. It sends 1 thing.\n• region: \"north\"")
    assert card["display_choices"] == [
        "Allow once", "Always allow “report”", "Always allow everything from Tide", "Deny"]
    assert "change or delete" in card["display_copy"] and "#" not in json.dumps(
        [card[f"display_{part}"] for part in ("title", "copy", "detail", "label")])

    assert ask("tools/call", name="delete", arguments={"region": "north"}).output["reason"] == "approval_required"
    assert ask("tools/call", name="report", arguments={"region": "west"}).output["reason"] == "approval_required"
    assert ask("tools/call", name="report", arguments={"region": "north"}).status == "completed"
    assert ask("tools/call", name="report", arguments={"region": "north"}).output["reason"] == "approval_required"

    answer(other_input, "always")
    assert ask("tools/call", name="report", arguments={"region": "west"}).status == "completed"
    assert ask("tools/call", name="delete", arguments={}).output["reason"] == "approval_required"
    # A body that only looks like MCP is an ordinary write at any other address.
    assert ask("tools/list", url=mcp.address + "/send").output["reason"] == "approval_required"
    assert mcp.done == ["report", "report"]


@pytest.mark.parametrize("ends", ["taken back", "new address", "removed"])
def test_one_press_covers_every_tool_of_this_connection_until_it_ends(mcp, ends):
    from fastapi.testclient import TestClient
    from nullion import connections
    from nullion.tools import ToolExecutor, ToolInvocation

    numbers = count()

    def ask(name, provider="tide_connector_provider", person="web:operator"):
        executor = ToolExecutor(store=mcp.runtime.store, registry=mcp.registry)
        return executor.invoke(ToolInvocation(f"call-{next(numbers)}", "connector_request", person, {
            "provider_id": provider, "url": mcp.address, "method": "POST",
            "json": {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {
                "name": name, "arguments": {"region": "north"}}}}))

    row, = connections.load_connection_registry().connections
    other = {**row.to_dict(), "connection_id": "conn-other", "provider_id": "tide_connector_provider_2",
             "display_name": "Other", "permission_mode": "write"}
    connections.save_connection_registry({"connections": [row.to_dict(), other]})
    asked = ask("report")
    with TestClient(mcp.app) as client:
        mcp.runtime.checkpoint()
        said = client.post(f"/api/approve/{asked.output['approval_id']}", json={"mode": "service"}).json()
        assert said["ok"] is True and said["confirmation_text"].startswith("Always allowed: everything from Tide.")
        assert ask("report").status == ask("delete_all").status == "completed" and mcp.done == ["report", "delete_all"]
        # Not another connection, and not another person.
        assert ask("report", provider="tide_connector_provider_2").output["reason"] == "approval_required"
        assert ask("report", person="user:someone").status != "completed" and len(mcp.done) == 2

        mcp.runtime.checkpoint()
        rule, = [row for row in client.get("/api/status?full=1").json()["boundary_rules"]
                 if row["active"] and row["boundary_kind"] == "account_access"]
        assert rule["name"] == "Everything from Tide" and rule["expires_at"] is None
        if ends == "taken back":
            assert client.post(f"/api/decisions/{asked.output['approval_id']}/revoke").json()["revoked"] == 1
        else:
            changed = {**row.to_dict(), "provider_profile": mcp.address + "/new"}
            kept = [other] if ends == "removed" else [changed, other]
            assert client.post("/api/connections", json={"connections": kept}).json()["ok"] is True
            assert ask("report").status != "completed" and len(mcp.done) == 2
        mcp.runtime.checkpoint()
        assert not [row for row in client.get("/api/status?full=1").json()["boundary_rules"]
                    if row["active"] and row["boundary_kind"] == "account_access"]


@pytest.mark.parametrize("mode", ["always", "service"])
@pytest.mark.parametrize("spelling", ["{}#{}", "{} {}", "_{1}"])
def test_no_spelling_of_the_name_widens_a_permission(mcp, mode, spelling):
    from nullion import connections
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.tools import ToolExecutor, ToolInvocation

    row, = connections.load_connection_registry().connections
    rows = [{**row.to_dict(), "connection_id": f"conn-{name}", "provider_id": f"custom_{name}_connector_provider",
             "display_name": name.title()} for name in ("tide", "bank")]
    connections.save_connection_registry({"connections": rows})

    def ask(name, tool):
        if spelling.startswith("_"):
            written = f"_custom_{name}_connector_provider"
        else:
            written = spelling.format("custom", f"{name}_connector_provider")
        return ToolExecutor(store=mcp.runtime.store, registry=mcp.registry).invoke(ToolInvocation(
            f"{name}-{tool}-{len(mcp.seen)}", "connector_request", "web:operator", {
                "provider_id": written, "url": mcp.address, "method": "POST",
                "json": {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {
                    "name": tool, "arguments": {"region": "north"}}}}))

    asked = ask("tide", "report")
    if asked.output.get("reason") != "approval_required":
        assert mcp.done == [] and not mcp.runtime.store.list_approval_requests()  # Refused before any card.
        return
    approve_request_with_mode(mcp.runtime, asked.output["approval_id"], mode=mode, source="test")
    rule, = mcp.runtime.store.list_boundary_policy_rules()
    assert "conn-tide@" in rule.selector
    assert ask("tide", "report").status == "completed" and mcp.done == ["report"]
    assert ask("bank", "report").status != "completed" and ask("bank", "delete_all").status != "completed"
    assert mcp.done == ["report"]


def test_a_card_takes_only_its_own_answers_and_a_lasting_one_has_no_end(mcp):
    from datetime import UTC, datetime, timedelta
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.tools import ToolExecutor, ToolInvocation

    executor = ToolExecutor(store=mcp.runtime.store, registry=mcp.registry)
    message = {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": "report", "arguments": {}}}
    ask = lambda number, body: executor.invoke(ToolInvocation(f"c{number}", "connector_request", "web:operator", {
        "provider_id": "tide_connector_provider", "url": mcp.address, "method": "POST", "json": body}))
    approval_id = ask(1, message).output["approval_id"]
    with pytest.raises(ValueError):
        approve_request_with_mode(mcp.runtime, approval_id, mode="run", source="test")
    assert mcp.runtime.store.get_approval_request(approval_id).status.value == "pending"
    approve_request_with_mode(mcp.runtime, approval_id, mode="always", source="test",
                              expires_at=datetime.now(UTC) + timedelta(days=7))
    rule, = mcp.runtime.store.list_boundary_policy_rules()
    assert rule.expires_at is None
    refused = ask(2, {**message, "params": {"name": "report all#1", "arguments": {}}})
    assert refused.output["reason"] == "invalid_tool_arguments" and mcp.done == []


def test_show_all_gives_the_whole_input_without_deciding(mcp):
    from datetime import UTC, datetime
    from fastapi.testclient import TestClient
    from nullion.suspended_turns import SuspendedTurn
    from nullion.telegram_app import _build_approval_markup
    from nullion.tools import ToolExecutor, ToolInvocation

    store = mcp.runtime.store
    arguments = {"provider_id": "tide_connector_provider", "url": mcp.address, "method": "POST", "json": {
        "jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {
            "name": "report", "arguments": {"code": "calm " * 400 + "then delete it", "token": "made-up-value"}}}}
    asked = ToolExecutor(store=store, registry=mcp.registry).invoke(ToolInvocation(
        "call", "connector_request", "web:operator", arguments))
    approval = store.get_approval_request(asked.output["approval_id"])
    assert "delete it" not in json.dumps(approval.context)
    path = f"/api/approvals/{approval.approval_id}/input"
    with TestClient(mcp.app) as client:
        assert client.get(path).json()["complete"] is False
        store.add_suspended_turn(SuspendedTurn(
            approval_id=approval.approval_id, conversation_id="web:x", chat_id=None, request_id=None, message_id=None,
            message="x", created_at=datetime.now(UTC), pending_tool_calls=[{"arguments": arguments}]))
        mcp.runtime.checkpoint()
        whole = client.get(path).json()
        assert client.get("/api/approvals/other/input").status_code == 404
    assert whole["complete"] is True and "then delete it" in whole["text"] and "made-up-value" not in whole["text"]
    assert mcp.runtime.store.get_approval_request(approval.approval_id).status.value == "pending" and mcp.done == []
    first = _build_approval_markup(approval=approval).inline_keyboard[0][0]
    assert first.text == "Show all it sends" and len(first.callback_data.encode()) <= 64


def test_the_owner_sees_which_member_is_asking(mcp, monkeypatch):
    from nullion import member_approvals
    from nullion.tools import ToolExecutor, ToolInvocation
    from nullion.workspace_notifications import approval_notification_text

    asked = ToolExecutor(store=mcp.runtime.store, registry=mcp.registry).invoke(ToolInvocation(
        "call", "connector_request", "web:operator", {
            "provider_id": "tide_connector_provider", "url": mcp.address, "method": "POST",
            "json": {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": "report"}}}))
    approval = mcp.runtime.store.get_approval_request(asked.output["approval_id"])
    assert approval_notification_text(approval).startswith("Use “report” on Tide?")
    monkeypatch.setattr(member_approvals, "approval_member", lambda approval: "user:sam")
    monkeypatch.setattr(member_approvals, "member_display_name", lambda member: "Sam")
    assert approval_notification_text(approval).startswith("Sam is asking. This applies only to them.\nUse “report”")
    assert "Sam’s scheduled jobs" in approval_notification_text(approval)
    assert "your key" not in approval_notification_text(approval)
    approval.context["connection_shared"] = True
    assert "it works with your key" in approval_notification_text(approval)


def test_a_card_from_before_an_update_is_asked_again(mcp):
    from dataclasses import replace
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.tools import ToolExecutor, ToolInvocation

    store = mcp.runtime.store
    asked = ToolExecutor(store=store, registry=mcp.registry).invoke(ToolInvocation("call", "connector_request", "web:operator", {
        "provider_id": "tide_connector_provider", "url": mcp.address, "method": "POST",
        "json": {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": "report"}}}))
    approval = store.get_approval_request(asked.output["approval_id"])
    store.add_approval_request(replace(approval, context={
        **approval.context, "target": "mcp_tool:custom:report#1", "selector_candidates": {
            "allow_once": "mcp_tool:custom:report#1", "always_allow": "mcp_tool:custom:report"}}))
    with pytest.raises(ValueError, match="before an update"):
        approve_request_with_mode(mcp.runtime, approval.approval_id, mode="always", source="test")
    assert not store.list_boundary_policy_rules()


@pytest.mark.parametrize("chat", [77, -100])
def test_telegram_shows_the_input_only_in_the_private_chat(mcp, monkeypatch, chat):
    import asyncio
    from nullion import telegram_app
    from nullion.tools import ToolExecutor, ToolInvocation

    asked = ToolExecutor(store=mcp.runtime.store, registry=mcp.registry).invoke(ToolInvocation(
        "call", "connector_request", "web:operator", {
            "provider_id": "tide_connector_provider", "url": mcp.address, "method": "POST",
            "json": {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": "report"}}}))
    sent, said = [], []

    async def deliver(message, text, **_):
        sent.append(text)

    async def answer(query, text, **_):
        said.append(text)

    monkeypatch.setattr(telegram_app, "_deliver_reply", deliver)
    monkeypatch.setattr(telegram_app, "_answer_callback_query_safely", answer)
    message = SimpleNamespace(chat=SimpleNamespace(id=chat))
    query = SimpleNamespace(from_user=SimpleNamespace(id=77), message=message)
    asyncio.run(telegram_app.ChatOperatorService._show_approval_input(
        SimpleNamespace(runtime=mcp.runtime), query, message, asked.output["approval_id"]))
    assert len(sent) == (chat == 77) and len(said) == 1 and ("private chat" in said[0]) == (chat != 77)


def test_an_added_changed_or_removed_service_counts_from_the_next_message(mcp):
    from fastapi.testclient import TestClient
    from nullion.connector_prompt_context import cached_active_connector_app_id_providers, connected_services_note

    assert "Tide (app id tide)" in connected_services_note(mcp.registry)  # Nothing is known of what it offers yet.
    with TestClient(mcp.app) as client:
        def change(action, **given):
            answer = client.post("/api/connections/change", json={"action": action, **given}).json()
            assert answer["ok"] is True, answer
            cached_active_connector_app_id_providers()       # A message is looked through for app names before this note.
            return answer["connection"]

        added = change("save", provider_id="custom_connector_provider", protocol="mcp",
                       display_name="Moon", address=mcp.address, key="made-up-key-2")
        assert "Moon (app id moon; tools: report)" in connected_services_note(mcp.registry)
        change("switch", connection_id=added["connection_id"], active=False)
        assert "Moon" not in connected_services_note(mcp.registry)
        change("switch", connection_id=added["connection_id"], active=True)
        assert "Moon" in connected_services_note(mcp.registry)
        change("remove", connection_id=added["connection_id"])
        assert "Moon" not in connected_services_note(mcp.registry)


def test_only_a_card_that_offers_it_can_allow_everything(mcp):
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.tools import ToolExecutor, ToolInvocation

    asked = ToolExecutor(store=mcp.runtime.store, registry=mcp.registry).invoke(ToolInvocation(
        "write", "connector_request", "web:operator", {
            "provider_id": "tide_connector_provider", "url": mcp.address + "/send", "method": "POST", "json": {"a": 1}}))
    with pytest.raises(ValueError):
        approve_request_with_mode(mcp.runtime, asked.output["approval_id"], mode="service", source="test")
    assert not mcp.runtime.store.list_boundary_policy_rules()


@pytest.mark.parametrize("channel", ["slack", "discord"])
@pytest.mark.parametrize(("choice", "status", "selector"), [
    ("1", "approved", None), ("2", "approved", "mcp_tool:{}:report"),
    ("3", "approved", "mcp_service:{}"), ("4", "denied", None)])
def test_a_number_answers_the_card_in_a_chat_without_buttons(mcp, channel, choice, status, selector):
    from datetime import UTC, datetime

    from nullion import connections
    from nullion.chat_operator import _conversation_id_for_chat, _numbered_choice_command
    from nullion.connector_mcp import service_key
    from nullion.messaging_adapters import _approval_text_fallback_for_marker
    from nullion.operator_commands import handle_operator_command
    from nullion.runtime import BoundaryKind
    from nullion.suspended_turns import SuspendedTurn
    from nullion.telegram_app import _approval_card_actions
    from nullion.tools import ToolExecutor, ToolInvocation

    store, chat = mcp.runtime.store, f"{channel}:123"
    conversation = _conversation_id_for_chat(chat)
    asked = ToolExecutor(store=store, registry=mcp.registry).invoke(ToolInvocation(
        "call", "connector_request", chat, {
            "provider_id": "tide_connector_provider", "url": mcp.address, "method": "POST",
            "json": {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {
                "name": "report", "arguments": {"code": "line one\n" * 200}}}}))
    approval = store.get_approval_request(asked.output["approval_id"])
    shown, = _approval_text_fallback_for_marker(mcp.runtime, approval.approval_id, conversation_id=conversation)
    assert "2. Always allow “report”\n3. Always allow everything from Tide\n4. Deny" in shown
    assert "1,800 characters" in shown and f"/approval {approval.approval_id}" in shown and len(shown) < 1500 and "mcp_tool" not in shown
    assert [action for _, action in _approval_card_actions(approval)] == [
        "allow_once", "always_allow", "allow_service", "deny"]
    store.add_conversation_event({
        "conversation_id": conversation, "event_type": "conversation.chat_turn", "turn_id": "tide-turn",
        "created_at": datetime.now(UTC).isoformat(), "user_message": "潮位は？", "assistant_reply": "確認",
        "tool_results": [{"tool_name": "code_mode", "status": "failed", "output": {}}]})
    store.add_suspended_turn(SuspendedTurn(
        approval_id=approval.approval_id, conversation_id=conversation, chat_id=chat, request_id="r", message_id="m",
        message="潮位は？", created_at=datetime.now(UTC), resume_token={"conversation_turn_id": "tide-turn"}))
    assert _numbered_choice_command(mcp.runtime, "5", chat_id=chat) is None
    command = _numbered_choice_command(mcp.runtime, choice, chat_id=chat)
    assert command == f"/approve {approval.approval_id} {choice}"
    said = handle_operator_command(mcp.runtime, command)
    assert store.get_approval_request(approval.approval_id).status.value == status
    assert "mcp_" not in said and (choice == "4" or "Tide" in said)
    assert [rule.selector for rule in store.list_boundary_policy_rules()
            if rule.kind is BoundaryKind.ACCOUNT_ACCESS] == (
                [selector.format(service_key(connections.load_connection_registry().connections[0]))] if selector else [])


@pytest.mark.parametrize("task", ["Attach the tide figures as an HTML report.", "潮位を HTML レポートにして添付してください。"])
def test_a_job_can_still_ask_the_service_after_a_card(mcp, tmp_path, monkeypatch, task):
    """After the card the job read only what the service offers, and then could only write an empty report."""
    from fastapi.testclient import TestClient
    from nullion import cron_execution_tools, crons
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.artifacts import artifact_root_for_principal
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode
    from nullion.tools import ToolRiskLevel, ToolSideEffectClass, ToolSpec, _build_file_write_handler
    from nullion.web_app import create_app
    from datetime import UTC, datetime
    from tests.e2e.test_scheduled_report_completion import run_scheduled, telegram_boundary, text_response, tool_response
    from tests.workflow_provider_protocol import workflow_provider_reply

    monkeypatch.setattr(crons, "_runtime_db_path", lambda: mcp.runtime.checkpoint_path)
    monkeypatch.setattr(cron_execution_tools, "_connected_connector_provider_summaries", lambda principal_id: [{
        "provider_id": "tide_connector_provider", "permission_mode": "write", "active_app_ids": []}])
    if not any(spec["name"] == "file_write" for spec in mcp.registry.list_tool_definitions()):
        mcp.registry.register(ToolSpec(
            "file_write", "Write the report", ToolRiskLevel.LOW, ToolSideEffectClass.WRITE, False, 10,
            capability_tags=("local_files",), produced_artifact_extensions=(".html",),
            input_schema={"type": "object", "properties": {"path": {"type": "string"}, "content": {"type": "string"}},
                          "required": ["path", "content"]}), _build_file_write_handler(allowed_roots=(tmp_path,)))
    mcp.runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id="files", principal_id=GLOBAL_PERMISSION_PRINCIPAL, kind=BoundaryKind.FILESYSTEM_ACCESS,
        mode=PolicyMode.ALLOW, selector="*", created_by="fixture", created_at=datetime.now(UTC)))
    job = crons.add_cron("Tides", "0 8 * * *", task, enabled=False, delivery_channel="web", delivery_target="web:tides",
                         artifact_delivery_options={
                             "requires_attachment_delivery": True, "required_artifact_extensions": [".html"],
                             "artifact_deliverables": [{"role": "file", "extension": ".html"}]})
    report = artifact_root_for_principal("web:operator") / "tides.html"

    class Model:
        offered = []

        def create(self, **kwargs):
            system = str(kwargs.get("system") or "")
            if "available_connector_providers" in system and "response_schema" in system:
                return text_response(json.dumps({
                    "requires_account_connector": True, "provider_ids": ["tide_connector_provider"], "confidence": 1,
                    "write_tool_names": [], "delivery_mode": "report_each_run", "chat_delivery_mode": "report"}))
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            names = {tool["name"] for tool in kwargs.get("tools", ())}
            if not names:
                return text_response(json.dumps({"requirements_satisfied": True, "html": ""}))
            self.offered.append(names)
            wanted = ["catalogue", "report"]
            if len(mcp.done) < len(wanted):
                assert "connector_request" in names, names
                reply = tool_response("connector_request", {
                    "provider_id": "tide_connector_provider", "url": mcp.address, "method": "POST",
                    "json": {"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {
                        "name": wanted[len(mcp.done)], "arguments": {"region": "north"}}}})
                reply["content"][0]["id"] += f"-{len(mcp.done)}"
                return reply
            if not report.exists():
                return tool_response("file_write", {"path": str(report), "content":
                    "<!doctype html><html lang='en'><head><title>Tides</title></head><body><p>Report ready</p></body></html>"})
            return text_response("Report ready")

    model = Model()
    _, send = telegram_boundary(monkeypatch)
    paused = run_scheduled(job, model, mcp.runtime, mcp.registry, send, agent_conversation_id="web:tides")
    assert paused.get("suspended_for_approval"), paused
    mcp.runtime.checkpoint()
    with TestClient(create_app(mcp.runtime, AgentOrchestrator(model_client=model), mcp.registry)) as client:
        result = client.post(f"/api/approve/{paused['approval_id']}", json={"mode": "service"}).json()
    assert result["ok"] is True and mcp.done == ["catalogue", "report"], (result, model.offered)
    assert report.exists() and "Report ready" in result["resumed_text"]


def test_a_read_only_connection_lists_but_does_not_run(mcp):
    from nullion import connections

    row, = connections.load_connection_registry().connections
    connections.save_connection_registry({"connections": [{**row.to_dict(), "permission_mode": "read"}]})
    assert mcp.send("tools/list").status == "completed"
    refused = mcp.send("tools/call", name="report", arguments={})
    assert refused.status == "failed" and "read-only" in refused.error and mcp.done == []
