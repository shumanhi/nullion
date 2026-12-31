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
