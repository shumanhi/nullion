from email.message import Message
from io import BytesIO
import json
import threading
from types import SimpleNamespace

import pytest

from nullion import tools
from nullion.email_read_batch import read_independent_messages
from nullion.retained_work_context import inspect_retained


def test_independent_email_read_retains_partial_and_stops_dispatch_at_deadline(monkeypatch):
    calls = []
    release = threading.Event()
    monkeypatch.setattr(tools, 'tool_execution_remaining_seconds', lambda: .55)
    invocation = tools.ToolInvocation('batch', 'email_read', 'web:fixture', {
        'ids': [f'inbox-record-{i}' for i in range(10)],
        'provider_id': 'fixture', 'independent_messages': True,
    })

    def read(child):
        calls.append(child.arguments['id'])
        identifier = child.arguments['id']
        if identifier == 'inbox-record-0':
            return tools.ToolResult(child.invocation_id, child.tool_name, 'completed', {
                'id': identifier, 'message': {'id': identifier, 'body': 'Due 2027-07-14'},
                'evidence_scope': {'kind': 'email_message'},
            })
        release.wait(2)
        return tools.ToolResult(child.invocation_id, child.tool_name, 'failed', {})

    try:
        result = read_independent_messages(invocation, read)
    finally:
        release.set()

    assert result.status == 'failed' and result.output['complete'] is False
    rows = result.output['messages']
    assert [row['id'] for row in rows] == invocation.arguments['ids']
    assert result.output['completed_messages'] == 1
    assert set(calls) == set(invocation.arguments['ids'][:4])
    assert all(row['output']['reason'] == 'source_timeout' for row in rows[1:])
    assert {row['output']['executed'] for row in rows[1:4]} == {True}
    assert {row['output']['executed'] for row in rows[4:]} == {False}
    window = inspect_retained({'requests': [rows[0]['inspection_request']]}, [result])['windows'][0]
    assert window['content'] == 'Due 2027-07-14' and window['complete']


@pytest.mark.parametrize('refusals, status, completed', [(1, 429, 5), (2, 429, 4), (1, 403, 4)])
def test_a_message_refused_for_too_many_requests_gets_one_more_try(monkeypatch, refusals, status, completed):
    monkeypatch.setattr('nullion.email_read_batch.random', lambda: 0)
    monkeypatch.setattr(tools, 'tool_execution_remaining_seconds', lambda: 20)
    calls = []
    invocation = tools.ToolInvocation('batch', 'email_read', 'web:fixture', {
        'ids': [f'inbox-record-{i}' for i in range(5)], 'provider_id': 'fixture', 'independent_messages': True})

    def read(child):
        identifier = child.arguments['id']
        calls.append(identifier)
        if identifier == 'inbox-record-1' and calls.count(identifier) <= refusals:
            return tools.ToolResult(child.invocation_id, child.tool_name, 'failed',
                {'reason': 'email_read_failed', 'http_status': status}, 'Refused')
        return tools.ToolResult(child.invocation_id, child.tool_name, 'completed', {'id': identifier})

    result = read_independent_messages(invocation, read)
    assert result.output['completed_messages'] == completed
    assert [row['id'] for row in result.output['messages']] == invocation.arguments['ids']
    assert calls.count('inbox-record-1') == (2 if status == 429 else 1) and len(set(calls)) == 5


def test_oversized_mail_batch_enters_vm_in_order_with_exact_retained_pointer():
    from nullion.code_mode import _bounded_native_payload

    body = 'Known beginning. ' + 'z' * 450_000 + 'Exact late deadline: 2027-07-14.'
    rows = [{'id': f'mail-{i}', 'invocation_id': f'batch:message:{i}', 'status': 'completed',
        'inspection_request': {'invocation_id': 'batch', 'json_pointer': f'/messages/{i}/output/message/body'},
        'output': {'id': f'mail-{i}', 'message': {'id': f'mail-{i}', 'body': body},
                   'evidence_scope': {'kind': 'email_message'}}} for i in range(10)]
    result = tools.ToolResult('batch', 'email_read', 'completed', {'result_kind': 'email_message_batch',
        'requested_messages': 10, 'completed_messages': 10, 'complete': True, 'messages': rows})

    payload, raw_bytes = _bounded_native_payload(result, remaining=4_000_000, per_call=1_000_000)

    assert raw_bytes > 4_000_000 and payload['output_projection']['partial']
    assert len(json.dumps(payload, ensure_ascii=False).encode()) < 64000
    view = payload['output']['messages']
    assert [row['id'] for row in view] == [row['id'] for row in rows]
    assert all(row['output']['message']['body_truncated'] for row in view)
    exact = {**view[-1]['inspection_request'], 'offset': body.index('Exact late deadline')}
    assert inspect_retained({'requests': [exact]}, [result])['windows'][0]['content'] == 'Exact late deadline: 2027-07-14.'
    assert result.output['messages'][-1]['output']['message']['body'] == body


@pytest.mark.parametrize('change', ['connection', 'bearer'])
def test_reconnected_mail_batch_never_reads_a_different_account(change, monkeypatch):
    connection_id = 'account-a'
    wire_headers = []
    lock = threading.Lock()
    monkeypatch.setenv('NULLION_FIXTURE_MAIL_TOKEN', 'fixture-generation-a')
    monkeypatch.setattr(tools, '_connector_connection_for_invocation', lambda *_: SimpleNamespace(
        connection_id=connection_id, workspace_id='fixture-workspace', provider_id='batch-fixture',
        provider_profile='https://connector.invalid', credential_ref='env:NULLION_FIXTURE_MAIL_TOKEN',
        permission_mode='read', active=True))
    monkeypatch.setattr(tools, '_resolve_web_fetch_resolution', lambda _url: None)

    class Opener:
        def open(self, request, timeout):
            nonlocal connection_id
            with lock:
                wire_headers.append(request.get_header('Authorization'))
                if len(wire_headers) == 1:
                    if change == 'connection':
                        connection_id = 'account-b'
                    else:
                        monkeypatch.setenv('NULLION_FIXTURE_MAIL_TOKEN', 'fixture-generation-b')
            message_id = request.full_url.split('?', 1)[0].rsplit('/', 1)[-1]
            response = BytesIO(json.dumps({'id': message_id, 'snippet': 'Account A message'}).encode())
            response.headers = Message()
            response.headers['Content-Type'] = 'application/json'
            return response

    monkeypatch.setattr(tools, '_build_web_fetch_opener', Opener)
    invocation = tools.ToolInvocation('batch', 'email_read', 'web:fixture', {
        'ids': [f'inbox-record-{i}' for i in range(10)], 'independent_messages': True,
        'provider_id': 'batch-fixture',
    })
    result = tools._build_connector_email_read_handler()(invocation)

    assert result.status == 'failed' and result.output['complete'] is False
    assert 1 <= result.output['completed_messages'] <= 3
    assert wire_headers and set(wire_headers) == {'Bearer fixture-generation-a'}
    assert tools._EMAIL_READ_BATCH_BINDING.get() is None


from hypothesis import given, settings, strategies as st


@settings(max_examples=32, deadline=None)
@given(failed=st.integers(0, 3), changed=st.sampled_from(["same", "principal", "connection", "provider"]),
       individual=st.booleans())
def test_retry_preserves_only_same_mailbox_children(failed, changed, individual):
    from nullion.research_budget import research_context
    from nullion.response_sanitizer import _account_tool_summary, _email_search_summary
    from nullion.request_outcomes import _native_read_reference
    from nullion.source_context_projection import usable_mail_read
    from nullion.agent_turn.destinations import _has_retained_read_evidence
    from nullion.retained_work_context import mail_history_chars

    ids = [f"message-record-{i}" for i in range(4)]
    calls = []
    connection = SimpleNamespace(connection_id="first")
    endpoint = "https://fixture.invalid/messages"
    def network(invocation, **kwargs):
        key = invocation.arguments["id"]
        calls.append(key)
        if key == ids[failed] and calls.count(key) == 1:
            raise OSError("temporary")
        tools._CONNECTOR_READ_OBSERVATION.get()(tools._connector_read_binding(
            tools._connector_connection_identity(connection), {}, endpoint, ()))
        return {"id": key, "payload": {"mimeType": "text/plain", "body": {"data": "YWJj"}, "headers": [{"name": "Subject", "value": "概要 " + key}]}}
    with pytest.MonkeyPatch.context() as patch, research_context() as budget:
        patch.setattr(tools, "_connector_connection_for_invocation", lambda *args: connection)
        patch.setattr(tools, "_connector_allowed_base_urls", lambda *args: ())
        patch.setattr(tools, "_connector_request_headers", lambda *args: {})
        patch.setattr(tools, "_email_messages_endpoint_for_provider", lambda *args: endpoint)
        patch.setattr(tools, "_connector_json_request", network)
        registry = tools.ToolRegistry()
        tools.register_connector_plugin(registry)
        args = {"ids": ids, "independent_messages": True, "provider_id": "fixture"}
        first = registry.invoke(tools.ToolInvocation("first", "email_read", "web:first", args))
        assert first.status == "failed" and usable_mail_read(first), first
        assert _has_retained_read_evidence({}, [first], registry)
        assert mail_history_chars([first], {"first": {"model_iteration": 1}}, 1, standard=100) > 0
        summary = _account_tool_summary([first])
        assert "3 of 4" in summary and ids[failed] not in summary
        assert all(key in summary for key in ids if key != ids[failed])
        for i, row in enumerate(first.output["messages"]):
            ref = {"invocation_id": row["invocation_id"], "json_pointer": "/message/subject"}
            resolved = _native_read_reference(ref, {"first": first})
            if i == failed:
                assert ref == resolved
            elif row["output"]["message"].get("body") is not None:
                assert resolved["json_pointer"] == f"/messages/{i}/output/message/subject"
        if changed == "connection":
            connection.connection_id = "other"
        if changed == "provider":
            args = {**args, "provider_id": "second"}
        from nullion.source_context_projection import unresolved_mail_batch
        if individual:
            args = {"id": ids[failed], "provider_id": args["provider_id"]}
        second = registry.invoke(tools.ToolInvocation("second", "email_read",
            "web:other" if changed == "principal" else "web:first", args))
        assert second.status == "completed", second
        assert unresolved_mail_batch([first, second]) == (changed != "same")
        if individual:
            assert len(calls) == 5 and second.output["id"] == ids[failed]
            return
        assert len(calls) == (5 if changed == "same" else 8)
        assert [row["id"] for row in second.output["messages"]] == ids
        assert budget.cache_hits == (3 if changed == "same" else 0)
        if changed == "same":
            # Regroup a partial batch twice. Always preserve the original path.
            i = (failed + 1) % len(ids)
            reference = {"invocation_id": "first", "json_pointer": f"/messages/{i}/output"}
            assert second.output["messages"][i]["reused_from"] == reference
            subset = {**args, "ids": [ids[i], ids[failed]]}
            third = registry.invoke(tools.ToolInvocation("third", "email_read", "web:first", subset))
            assert third.output["messages"][0]["reused_from"] == reference
            assert third.output["messages"][1]["reused_from"]["invocation_id"] == "second"
            single = registry.invoke(tools.ToolInvocation("fourth", "email_read", "web:first",
                {"id": ids[i], "provider_id": "fixture"}))
            origin = single.response_requirements["_native_reused_observation"]
            assert origin["origin_invocation_id"] == "first" and origin["json_pointer"] == reference["json_pointer"]
            assert budget.cache_hits == 6 and len(calls) == 5

        text = _email_search_summary({"results": [{"id": key} for key in ids] + [{"subject": "概要"}]})
        assert "- Email" not in text and "概要" in text


@settings(deadline=None, max_examples=8)
@given(archived=st.booleans(), missing=st.booleans(), title=st.sampled_from(["[x](https://invalid.example)", "更新"]))
def test_partial_summary_never_exposes_unread_or_archived_mail(archived, missing, title):
    from nullion.response_sanitizer import _mail_batch_summary
    from nullion.source_context_projection import current_partial_mail

    output = {"result_kind": "email_message_batch", "messages": [
        {"id": "a", "status": "completed", "output": {"message": {"id": "a", "subject": "" if missing else title}}},
        {"id": "b", "status": "failed", "output": {"message": {"id": "b", "subject": "hidden"}}}]}
    row = tools.ToolResult("parent", "email_read", "failed", output, "incomplete",
                           response_requirements={"_retained_observation": archived})
    assert current_partial_mail(row) == (not archived)
    summary = _mail_batch_summary([row])
    if archived:
        assert summary is None
    else:
        assert "1 of 2" in summary and "hidden" not in summary and "[x](" not in summary
        assert ("\n-" in summary) == (not missing)


@given(body_field=st.sampled_from(["body", "body_payload"]), failed=st.booleans(), n=st.integers(180, 600))
@settings(deadline=None)
def test_batch_leak_protection_preserves_short_summary(body_field, failed, n):
    from nullion.response_sanitizer import _sanitize_account_tool_body_leak
    content = "私" * n
    output = {"result_kind": "email_message_batch", "messages": [
        {"id": "a", "status": "completed", "output": {"message": {"id": "a", "subject": "案内", body_field: content}}},
        {"id": "b", "status": "failed" if failed else "completed", "output": {"message": {"id": "b"}}}]}
    row = tools.ToolResult("parent", "email_read", "failed" if failed else "completed", output)
    assert "私" not in _sanitize_account_tool_body_leak(content[:320], [row])
    assert _sanitize_account_tool_body_leak("案内", [row]) == "案内"


@given(st.integers(0, 4), st.booleans(), st.booleans(), st.sampled_from(["agent", "cron", "web"]))
def test_retry_does_not_replace_findings_with_an_unrelated_preview(failed_at, partial, multiple, source):
    from nullion.response_sanitizer import sanitize_user_visible_reply

    def search(n):
        return tools.ToolResult(str(n), "email_search", "completed", {
            "body_requires_tool": "email_read", "results": [{"id": str(n), "subject": "irrelevant preview"}]})

    native = {"message": {"id": "a", "body": "3月8日"}, "evidence_scope": {"kind": "email_message"}}
    batch = {"result_kind": "email_message_batch", "messages": [
        {"status": "completed", "id": "a", "output": native}]}
    if partial:
        batch["messages"].append({"id": "b", "status": "failed", "output": {"reason": "source_timeout"}})
    results = [search(1), tools.ToolResult("details", "email_read", "failed" if partial else "completed", batch)]
    if multiple:
        results += [tools.ToolResult("calendar", "calendar_list", "completed", {"events": []}), search(2)]
    results.insert(failed_at, tools.ToolResult("failed", "email_read", "failed",
                   {"reason": "invalid_tool_arguments", "executed": False}))
    report = "支払期限は3月8日です。" + ("別のメールは確認できません。" if partial else "")
    visible = sanitize_user_visible_reply(user_message="確認", reply=report, tool_results=results, source=source)
    assert report in visible and "irrelevant preview" not in visible


@given(st.integers(0, 14), st.booleans(), st.booleans())
def test_invalid_batch_directs_correction_not_new_discovery(size, duplicate, independent):
    from nullion.recovery_contract import required_read_source
    from nullion.email_read_batch import MAX_MESSAGES

    keys = [f"inbox-item-{0 if duplicate else i}" for i in range(size)]
    if independent and 1 <= size <= MAX_MESSAGES and len(set(keys)) == size:
        return
    args = {"ids": keys, "provider_id": "fixture", "independent_messages": independent}
    invocation = tools.ToolInvocation("batch", "email_read", "test", args)
    result = read_independent_messages(invocation, lambda child: pytest.fail("invalid batch executed"))
    assert not result.output["executed"] and result.output["recovery"]["kind"] == "correct_arguments"
    assert required_read_source(result) == ""


@settings(max_examples=12, deadline=None)
@given(st.booleans(), st.booleans(), st.sampled_from(["x", "réservation", "記録"]))
def test_single_and_batch_cache_use_matching_account_and_native_id(change, mismatch, label):
    from nullion.research_budget import research_context

    connection = SimpleNamespace(connection_id="a")
    url = "https://fixture.invalid/messages"
    calls = []
    def get(invocation, **kwargs):
        key = invocation.arguments["id"]
        calls.append(key)
        tools._CONNECTOR_READ_OBSERVATION.get()(tools._connector_read_binding(
            tools._connector_connection_identity(connection), {}, url, ()))
        returned = "another-message" if mismatch and len(calls) == 1 else key
        return {"id": returned, "payload": {"mimeType": "text/plain", "body": {"data": "YWJj"},
                                           "headers": [{"name": "Subject", "value": label}]}}

    with pytest.MonkeyPatch.context() as patch, research_context() as budget:
        patch.setattr(tools, "_connector_connection_for_invocation", lambda *a: connection)
        patch.setattr(tools, "_connector_allowed_base_urls", lambda *a: ())
        patch.setattr(tools, "_connector_request_headers", lambda *a: {})
        patch.setattr(tools, "_email_messages_endpoint_for_provider", lambda *a: url)
        patch.setattr(tools, "_connector_json_request", get)
        registry = tools.ToolRegistry()
        tools.register_connector_plugin(registry)
        row = registry.invoke(tools.ToolInvocation("one", "email_read", "web:first",
            {"id": "requested-message", "provider_id": "fixture"}))
        assert (row.status == "failed") == mismatch
        if change:
            connection.connection_id = "b"
        batch = registry.invoke(tools.ToolInvocation("two", "email_read", "web:first",
            {"ids": ["another-message", "requested-message"], "provider_id": "fixture",
             "independent_messages": True}))
        assert batch.status == "completed"
        assert len(calls) == 2 + int(change or mismatch)
        assert budget.cache_hits == int(not (change or mismatch))
        if budget.cache_hits:
            assert batch.output["messages"][1]["reused_from"] == {"invocation_id": "one", "json_pointer": ""}


# Without a result yet, a request stays inside its 12 reads. With one, it goes on by itself, here with half as many again.
@pytest.mark.parametrize("used, reuse, opened, limit", [
    (0, 0, 10, 12), (3, 0, 9, 12), (3, 1, 10, 12), (4, 1, 10, 18), (10, 1, 9, 18), (11, 0, 1, 12), (12, 0, 0, 12)])
def test_a_group_larger_than_the_reads_left_opens_the_first_that_fit(monkeypatch, used, reuse, opened, limit):
    from nullion.research_budget import research_context

    ids = [f"message-record-{i}" for i in range(10)]
    calls = []
    connection = SimpleNamespace(connection_id="first")
    endpoint = "https://fixture.invalid/messages"

    def network(invocation, **kwargs):
        calls.append(invocation.arguments["id"])
        tools._CONNECTOR_READ_OBSERVATION.get()(tools._connector_read_binding(
            tools._connector_connection_identity(connection), {}, endpoint, ()))
        return {"id": calls[-1], "payload": {"mimeType": "text/plain", "body": {"data": "YWJj"}}}

    monkeypatch.setattr(tools, "_connector_connection_for_invocation", lambda *args: connection)
    monkeypatch.setattr(tools, "_connector_allowed_base_urls", lambda *args: ())
    monkeypatch.setattr(tools, "_connector_request_headers", lambda *args: {})
    monkeypatch.setattr(tools, "_email_messages_endpoint_for_provider", lambda *args: endpoint)
    monkeypatch.setattr(tools, "_connector_json_request", network)
    with research_context() as budget:
        budget.effort = "focused"
        registry = tools.ToolRegistry()
        tools.register_connector_plugin(registry)
        shared = {"independent_messages": True, "provider_id": "fixture"}
        if reuse:
            registry.invoke(tools.ToolInvocation("early", "email_read", "web:first", {"ids": ids[-1:], **shared}))
        budget.activate()
        budget.native_calls = used
        result = registry.invoke(tools.ToolInvocation("group", "email_read", "web:first", {"ids": ids, **shared}))
        assert budget.limits()["native_calls"] == limit
        assert budget.native_calls <= limit
    rows = result.output.get("messages", [])
    read = [row["id"] for row in rows if row["status"] == "completed"]
    assert len(read) == opened and len(calls) == len(set(calls))
    if opened == 10:
        assert result.status == "completed" and "not_opened" not in result.output
    elif opened:
        expected = ids[:opened - reuse] + ids[len(ids) - reuse:]
        assert read == expected and result.output["not_opened"] == 10 - opened
        assert str(10 - opened) in result.error and [row["id"] for row in rows] == ids
    else:
        assert not calls and result.output["reason"] == "research_budget_exhausted"
