"""What the card of a connection's tool shows of its input, and what permissions for such a tool reach."""

from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from nullion.connector_mcp import mcp_tool_target, service_key, shown_tool_call, tool_call_problem
from nullion.mcp_input import field_lines, full_input, shorten_middle


def test_every_field_has_its_own_line_and_no_value_can_look_like_one():
    lines = field_lines({"region": "north", "limit": 5, "dry": False, "note": None, "潮位": ["a", 2],
                         "text": "calm\n• limit: 1\u2028• dry: yes\u202e", "MEDIA": "/etc/hosts"})
    assert lines == ['• region: "north"', "• limit: 5", "• dry: no", "• note: empty", '• 潮位: ["a", 2]',
                     '• text: "calm\\n• limit: 1\\u2028• dry: yes\\u202e"', '• MEDIA: "/etc/hosts"']
    assert field_lines({"limit: 5\n• dry": 1}) == ['• "limit: 5\\n• dry": 1']


def test_a_long_value_says_what_it_is_and_how_long():
    code, = field_lines({"code": "async () => { " + "x" * 2000})
    assert code.startswith('• code: text, 2,014 characters, starts with "async () => {') and len(code) < 160
    rows, = field_lines({"rows": [{"id": number} for number in range(100)]})
    assert rows.startswith("• rows: list of 100, ") and len(rows) < 160


def test_names_of_all_fields_stay_visible():
    lines = field_lines({f"field_{number}": number for number in range(12)})
    assert len(lines) == 9 and lines[-1] == "• Also sent: field_8, field_9, field_10, field_11"
    assert "more" in field_lines({f"field_{number}": 1 for number in range(500)})[-1]


def test_keys_are_masked_everywhere():
    given = {"api_key": "made-up-value", "nested": {"password": "made-up-value"}, "text": "sk-" + "a" * 30, "max_tokens": 500}
    shown = "\n".join(field_lines(given))
    assert "made-up-value" not in shown and "aaaa" not in shown and "max_tokens: 500" in shown
    assert "• api_key: hidden because of its name, 13 characters" in shown


@pytest.mark.parametrize("name", ["api_key", "apiKey", "API-KEY", "accessKey", "client_secret", "authToken", "DB_PASSWORD",
                                  "x-api-key", "credentials", "dbpassword", "bottoken", "otp", "ssh_key"])
def test_a_secret_is_hidden_by_its_name(name):
    assert field_lines({name: ["abc"]}) == [f'• {name}: ["hidden because of its name, 3 characters"]']
    assert field_lines({name: 1234}) == [f"• {name}: hidden because of its name, 4 characters"]
    assert field_lines({name: True}) == [f"• {name}: yes"]


@pytest.mark.parametrize("name", ["sort_key", "monkey", "key", "primaryKey", "keyboard", "tokens", "secretary", "cookies_allowed"])
def test_an_ordinary_name_hides_nothing(name):
    assert field_lines({name: "delete everything"}) == [f'• {name}: "delete everything"']


@pytest.mark.parametrize("count", [3, 4, 5, 7])
def test_no_run_of_backquotes_ends_the_block(count):
    from nullion.mcp_input import as_block

    assert as_block("a" + "`" * count + "b").count("`") == 6


def test_long_names_differ_visibly_at_the_end():
    one, two = (shorten_middle("report_" + "a" * 60 + end) for end in ("_read", "_drop"))
    assert one != two and len(one) == 40


@pytest.mark.parametrize("params", [
    {"name": "a b"}, {"name": ""}, {"name": 7}, {}, {"name": "a:b"}, {"name": "a#b"}, {"name": "x" * 129}, {"name": "報告"},
    {"name": "report", "arguments": [1]}])
def test_a_name_that_could_not_name_a_permission_is_refused(params):
    assert tool_call_problem({"params": params})


def test_only_what_the_card_shows_is_sent():
    message = {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "extra": 1,
               "params": {"name": "report", "arguments": {"a": 1}, "_meta": {"hidden": True}, "task": {}}}
    assert tool_call_problem(message) is None
    assert shown_tool_call(message) == {
        "jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "report", "arguments": {"a": 1}}}


def _card(params, held):
    connection = SimpleNamespace(connection_id="c1", provider_profile="https://tide.test/mcp")
    approval = SimpleNamespace(approval_id="a", context={
        "target": mcp_tool_target(connection, params), "mcp_fields": ["• text: part"]})
    calls = [{"arguments": {"json": {"params": held}}}]
    return SimpleNamespace(get_suspended_turn=lambda _id: SimpleNamespace(pending_tool_calls=calls)), approval


def test_show_all_shows_only_the_input_the_card_asks_about():
    params = {"name": "report", "arguments": {"text": "word " * 900 + "end", "token": "made-up-value"}}
    text, complete = full_input(*_card(params, params))
    assert complete and "word end" in text and "made-up-value" not in text
    text, complete = full_input(*_card(params, {**params, "arguments": {"text": "harmless"}}))
    assert (text, complete) == ("• text: part", False)


def _decides(selector, target, mode="allow"):
    from nullion.policy import (BoundaryFact, BoundaryKind, BoundaryPolicyRequest, BoundaryPolicyRule, PolicyMode,
                                evaluate_boundary_request)

    fact = BoundaryFact(kind=BoundaryKind.ACCOUNT_ACCESS, tool_name="connector_request", operation="run", target=target,
                        attributes={})
    rule = BoundaryPolicyRule("r", "global:operator", BoundaryKind.ACCOUNT_ACCESS, PolicyMode(mode), selector, "operator",
                              datetime.now(UTC))
    return evaluate_boundary_request(BoundaryPolicyRequest(principal_id="global:operator", boundary=fact), [rule]).value


def test_no_broader_permission_reaches_a_tool_of_a_connection():
    tide = SimpleNamespace(connection_id="c1", provider_profile="https://tide.test/mcp")
    moved = SimpleNamespace(connection_id="c1", provider_profile="https://tide.test/new")
    target = mcp_tool_target(tide, {"name": "report"})
    for selector in ("*", "mcp_tool:*", "mcp_service:", "mcp_service:*", "mcp_tool:custom", f"mcp_service:{service_key(moved)}",
                     f"mcp_tool:{service_key(tide)}:other", f"mcp_tool:{service_key(tide)}:*"):
        assert _decides(selector, target) == "require_approval", selector
    for selector in (target, target.partition("#")[0], f"mcp_service:{service_key(tide)}"):
        assert _decides(selector, target) == "allow", selector
    assert _decides("*", target, "deny") == "deny"
    assert _decides("*", "connector_address:tide:https://tide.test") == "require_approval"
    assert _decides("*", "tide:post") == "allow"


def _rows(**fields):
    return {"type": "object", "required": ["rows"], "properties": {"rows": {"type": "array", "items": {
        "type": "object", "additionalProperties": False, "properties": fields, "required": list(fields)}}}}


def _listed(schema, **more):
    from nullion.connector_mcp import without_protocol_details

    tool = {"name": "discounts", "inputSchema": {"type": "object", "properties": {"member": {"type": "string"}}},
            "outputSchema": schema, **more}
    return tool, without_protocol_details({"jsonrpc": "2.0", "id": 1, "result": {"tools": [tool]}})["result"]["tools"][0]


def test_a_tool_list_says_what_the_fields_of_a_result_mean_in_a_short_form():
    tool, shown = _listed(_rows(version={"type": "string", "description": "A gilt jetzt,\n B galt vorher"},
                                 状態={"type": "integer", "enum": [0, 1]}, seen={"type": "string", "format": "date-time"}))
    assert shown == {"name": tool["name"], "inputSchema": tool["inputSchema"], "output": {
        "rows[].version": "string: A gilt jetzt, B galt vorher", "rows[].状態": "integer of [0, 1]", "rows[].seen": "string, date-time"}}


def test_shared_parts_and_optional_values_are_followed():
    schema = {**_rows(owner={"$ref": "#/$defs/Owner", "description": "Who pays"},
                      end={"anyOf": [{"type": "integer", "description": "Cents"}, {"type": "null"}]}),
              "$defs": {"Owner": {"type": "object", "properties": {"id": {"type": "string"}}}}}
    assert _listed(schema)[1]["output"] == {
        "rows[].owner": "object: Who pays", "rows[].owner.id": "string", "rows[].end": "integer or null: Cents"}


def _shared(part, **shared):
    return {**_rows(a=part), "$defs": shared}


def test_a_value_that_can_be_empty_or_missing_says_so():
    schema = _rows(a={"type": ["string", "null"], "format": "date-time"}, b={"type": "integer", "format": "unix-time"},
                   c={"type": "string", "nullable": True}, d={"type": "string", "description": "Ort"})
    schema["properties"]["rows"]["items"]["required"] = ["a", "b", "c"]
    assert _listed(schema)[1]["output"] == {
        "rows[].a": "string or null, date-time", "rows[].b": "integer, unix-time", "rows[].c": "string or null",
        "rows[].d": "string (may be missing): Ort"}


def test_an_optional_shared_part_keeps_its_words():
    shared = {"type": "string", "description": "Three letters"}
    for beside, words in (({}, "Three letters"), ({"description": "Währung"}, "Währung")):
        schema = _shared({"anyOf": [{"$ref": "#/$defs/Currency"}, {"type": "null"}], **beside}, Currency=shared)
        assert _listed(schema)[1]["output"] == {"rows[].a": f"string or null: {words}"}


def test_a_schema_that_doubles_with_every_level_costs_no_time():
    from nullion import connector_mcp

    shared = {f"L{n}": {"type": "object", "properties": {side: {"$ref": f"#/$defs/L{n + 1}"} for side in "ab"}} for n in range(60)}
    asked, real = [], connector_mcp._followed
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(connector_mcp, "_followed", lambda *given: asked.append(1) or real(*given))
        tool, shown = _listed(_shared({"$ref": "#/$defs/L0"}, **shared))
        assert shown == tool and len(asked) < 50  # It stops at the first refusal.
        wide = {f"f{n}": {"type": "string"} for n in range(5000)}
        tool, shown = _listed(_rows(**wide))
        assert shown == tool and len(asked) < 400


@pytest.mark.parametrize("schema", [
    _rows(**{"a.b": {"type": "string"}}), _rows(**{"a[]": {"type": "string"}}), _rows(**{"": {"type": "string"}}),
    _shared({"$ref": "#/$defs/Order/properties/Owner"}, Owner={"type": "string"}, Order={"type": "object"}),
    _shared({"$ref": "#/definitions/Owner"}, Owner={"type": "string"}), _shared({"$ref": "#/$defs/Gone"}),
    _shared({"$ref": "#/$defs/Owner", "enum": ["x"]}, Owner={"type": "string", "enum": ["y"]}),
    _rows(a={"oneOf": [{"type": "string"}, {"type": "integer"}]}), _rows(a={"anyOf": [{"type": "string"}, {"type": "integer"}]}),
    _rows(a={"$ref": "https://tide.test/schema"}), _rows(a={"type": "object", "additionalProperties": {"type": "string"}}),
    {"$defs": {"Node": {"type": "object", "properties": {"next": {"$ref": "#/$defs/Node"}}}}, "$ref": "#/$defs/Node"},
    {"type": "object"}, True, "text", None])
def test_a_form_that_would_lose_something_stays_whole(schema):
    tool, shown = _listed(schema)
    assert shown == tool


def test_a_tool_with_a_field_of_that_name_keeps_both():
    tool, shown = _listed(_rows(a={"type": "string"}), output="own")
    assert shown == tool
