"""What a tool says about its output is what a program finds in its receipt."""
import json
from base64 import urlsafe_b64encode
from types import SimpleNamespace

from nullion import code_mode, tools
from tests.output_fields import missing_fields


def call(registry, name, arguments):
    result = registry.invoke(tools.ToolInvocation(name, name, "web:fixture", arguments))
    assert result.status == "completed", result
    return registry.get_spec(name), result.output


def test_a_connected_mailbox(monkeypatch):
    html = urlsafe_b64encode(b'<p>Due on Friday. <a href="https://example.test/form">Form</a></p>').decode()
    row = {"id": "message-record-1", "threadId": "t", "snippet": "Due on Friday.", "payload": {
        "mimeType": "multipart/mixed",
        "headers": [{"name": "From", "value": "a@example.test"}, {"name": "Subject", "value": "Fällig"},
                    {"name": "Date", "value": "Sun, 27 Dec 2026 10:00:00 +0000"}],
        "parts": [{"mimeType": "text/html", "body": {"data": html}},
                  {"mimeType": "application/pdf", "filename": "form.pdf", "body": {"attachmentId": "x", "size": 9}}]}}
    connection = SimpleNamespace(connection_id="first")
    monkeypatch.setattr(tools, "_connector_connection_for_invocation", lambda *args: connection)
    monkeypatch.setattr(tools, "_connector_allowed_base_urls", lambda *args: ())
    monkeypatch.setattr(tools, "_connector_request_headers", lambda *args: {})
    monkeypatch.setattr(tools, "_email_messages_endpoint_for_provider", lambda *args: "https://fixture.invalid/messages")
    monkeypatch.setattr(tools, "_connector_json_request", lambda invocation, *, url, **_: (
        {"messages": [{"id": row["id"]}], "nextPageToken": "2"} if url.endswith("/messages") else row))
    registry = tools.ToolRegistry()
    tools.register_connector_plugin(registry)
    provider = {"provider_id": "fixture"}
    assert not missing_fields(*call(registry, "email_search", {"query": "in:inbox", "limit": 1, **provider}))
    spec, one = call(registry, "email_read", {"id": row["id"], **provider})
    assert not missing_fields(spec, one, only={"message"})
    several = registry.invoke(tools.ToolInvocation("batch", "email_read", "web:fixture", {
        "ids": [row["id"]], "independent_messages": True, **provider})).output
    # A row names an error only when it has one.
    assert missing_fields(spec, several, only={"messages[]", "messages[].output.message"}) == ["messages[].error"]


def test_a_mailbox_from_a_plugin_and_a_search():
    mail = {"id": "message-record-1", "from": "a@example.test", "subject": "概要", "date": "Sun, 27 Dec 2026 10:00:00 +0000"}
    registry = tools.ToolRegistry()
    tools.register_email_plugin(registry, email_searcher=lambda query, limit, **_: [mail],
                                email_reader=lambda identity, **_: {**mail, "body": "締め切り"})
    tools.register_search_plugin(registry, web_fetcher=None, web_searcher=lambda query, limit: [
        {"title": "見出し", "url": "https://example.test/a", "snippet": "A line that carries the evidence."}])
    assert not missing_fields(*call(registry, "email_search", {"query": "x", "limit": 1}))
    assert not missing_fields(*call(registry, "email_read", {"id": mail["id"]}))
    assert not missing_fields(*call(registry, "web_search", {"query": "x"}))


def test_a_program_is_told_the_fields_before_the_first_receipt(monkeypatch):
    monkeypatch.setenv("NULLION_CODE_MODE", "on")
    monkeypatch.setattr(code_mode, "available", lambda: True)
    registry = tools.ToolRegistry()
    tools.register_email_plugin(registry, email_searcher=lambda *_, **__: [], email_reader=lambda *_, **__: {})
    cache = {}
    offered = code_mode.offer_code_mode(registry.list_tool_definitions(), registry, state={
        "completion_requirement_contract_cache": cache, "tool_flow_context": {"scheduled_task_run": True}, "tool_results": []})
    program = next(row for row in offered if row["name"] == "code_mode")
    signatures = json.loads(program["description"].split("Compact scoped signatures: ", 1)[1])
    assert signatures["email_read"]["output"] == {"message": ["id", "from", "subject", "date", "body"]}
    assert "output names where" in program["description"] and "output" in cache["_code_mode_schemas"]["email_read"]
