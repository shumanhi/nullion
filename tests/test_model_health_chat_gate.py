import asyncio
from datetime import UTC, datetime, timedelta
import threading
from types import SimpleNamespace

import httpx
from hypothesis import given, settings, strategies as st
import pytest


def seed_outage(runtime, *, recorded_at):
    action = {
        'action_id': 'invalid-probe-outage',
        'owner': 'doctor', 'action_type': 'inspect', 'summary': 'Model API is unreachable', 'severity': 'high',
        'status': 'pending',
        'recommendation_code': 'model_api_unreachable',
        'error': 'HTTP 400: completion budget below the minimum',
        'created_at': recorded_at,
        'updated_at': recorded_at,
    }
    runtime.store.add_doctor_action(action)


@pytest.mark.parametrize('recorded_at', [
    (datetime.now(UTC) - timedelta(hours=18)).isoformat(),
    (datetime.now(UTC) - timedelta(hours=18)).replace(tzinfo=None).isoformat(),
    'invalid-timestamp',
], ids=['expired-aware', 'expired-naive', 'invalid-timestamp'])
def test_expired_model_warning_does_not_gate_chat_or_call_recovery_probe(tmp_path, monkeypatch, recorded_at):
    from nullion import chat_operator, health_probes
    from nullion.runtime import bootstrap_persistent_runtime
    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    seed_outage(runtime, recorded_at=recorded_at)
    def forbidden_probe(client):
        raise AssertionError('Expired warnings must not add a model call to a new turn')
    monkeypatch.setattr(health_probes, 'make_model_api_probe', forbidden_probe)
    assert chat_operator._chat_model_issue_reply(runtime, message='次の候補を比較してください', model_client=object()) is None
    assert runtime.store.get_doctor_action('invalid-probe-outage')['status'] == 'pending'


@pytest.mark.parametrize('reachable', [True, False])
def test_fresh_model_warning_uses_real_valid_probe_before_gating_chat(tmp_path, reachable):
    from nullion import chat_operator
    from nullion.runtime import bootstrap_persistent_runtime
    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    seed_outage(runtime, recorded_at=datetime.now(UTC).isoformat())
    class Client:
        calls = []
        def create(self, *, messages, tools, max_tokens):
            self.calls.append(max_tokens)
            assert max_tokens == 16
            if not reachable:
                raise TimeoutError('Provider connection timed out')
            return {'content': []}
    client = Client()
    reply = chat_operator._chat_model_issue_reply(runtime, message='قارن الخيارات المتاحة', model_client=client)
    assert (reply is None) == reachable
    assert client.calls == [16]
    assert runtime.store.get_doctor_action('invalid-probe-outage')['status'] == ('cancelled' if reachable else 'pending')


@pytest.mark.parametrize('payload,expected', [
    ({'error': {'code': 'token_expired', 'message': '認証エラー'}}, True),
    ({'error': {'code': 'token_invalidated', 'message': 'رمز غير صالح'}}, True),
    ({'error': {'code': 'access_denied', 'message': 'token_expired token_invalidated'}}, False),
    ({'error': {'message': 'authentication token is expired'}}, False),
    ({'code': 'token_invalidated'}, False),
    ({'error': ['token_invalidated']}, False),
    ({'error': {'code': ['token_invalidated']}}, False),
    ({'error': {'code': {'code': 'token_invalidated'}}}, False),
    ({'error': {'code': None}}, False),
    (['token_invalidated'], False),
])
def test_auth_recovery_uses_provider_error_schema(payload, expected):
    import json
    from nullion.model_clients import _codex_token_refreshable_response
    assert _codex_token_refreshable_response(json.dumps(payload)) is expected
    assert not _codex_token_refreshable_response('token_invalidated')


@pytest.mark.parametrize('description', ['利用上限に達しました', 'Se agotó; capacidad agotada', 'تم بلوغ الحد'])
def test_legacy_usage_limit_signal_is_quota_in_chat_and_doctor(description):
    import json
    from nullion import chat_operator
    from nullion.doctor_notices import doctor_notice
    error = 'Codex Responses request failed with HTTP 429: ' + json.dumps({'error': {
        'type': 'usage_limit_reached', 'message': description, 'resets_in_seconds': 600}})
    record = {'recommendation_code': 'review_doctor_route', 'reason':
              'source=telegram_chat;detail=Agent orchestrator error: ' + error + ';message_text=こんにちは'}
    reply = chat_operator._model_issue_reply_for_doctor_record(record)
    assert 'quota' in reply and 'reset' in reply and 'connectivity' not in reply
    # The chat had this answer, so Doctor only notes it. The model's own check is what asks for a decision.
    noted = doctor_notice(record)
    assert not noted.needs_you and noted.happened == 'The person was told in that chat.'
    found = doctor_notice({'recommendation_code': 'model_api_unreachable', 'reason': 'detail=' + error})
    assert found.needs_you and found.title == "The AI model's allowance is used up"
    assert 'works again' in found.done and found.choices


@pytest.mark.parametrize('failure', ['HTTP 503: upstream unavailable', 'Connection unavailable'])
def test_user_quoted_provider_error_cannot_create_quota_diagnosis(failure):
    from nullion.health_probes import recorded_model_error_details
    action = {'reason': 'source=telegram_chat;detail='+failure+';message_text=' +
              'HTTP 429: {"error":{"type":"usage_limit_reached"}}'}
    assert recorded_model_error_details(action).get('category') is None


def _observed_client(send, model="試験"):
    from nullion.model_clients import OpenAIChatCompletionsModelClient

    return OpenAIChatCompletionsModelClient(
        client=SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(create=send))),
        model=model,
    )


def _completion():
    message = SimpleNamespace(content="نعم", tool_calls=[])
    return SimpleNamespace(choices=[SimpleNamespace(message=message, finish_reason="stop")])


def _monitor(source, issues):
    from nullion.health_monitor import HealthMonitor

    monitor = HealthMonitor(runtime=SimpleNamespace(
        report_health_issue=lambda **kwargs: issues.append(kwargs),
        store=SimpleNamespace(list_doctor_actions=lambda: []),
    ))
    monitor.watch_model(source)
    return monitor


@given(ticks=st.integers(1, 10), prompt=st.text(max_size=40),
       category=st.sampled_from(["auth", "quota"]), switch=st.booleans())
@settings(deadline=None, max_examples=32)
def test_model_health_uses_real_calls_and_recovers_during_backoff(ticks, prompt, category, switch):
    from nullion.model_clients import clone_model_client_with_model
    from nullion.health_probes import recorded_model_error_details

    calls, issues, resolved = [], [], []
    failure = None

    def send(**kwargs):
        calls.append(kwargs.get("max_tokens"))
        if failure:
            raise failure
        return _completion()

    async def exercise():
        nonlocal failure
        client = _observed_client(send)
        monitor = _monitor(lambda: client, issues)
        monitor._runtime.store.list_doctor_actions = lambda: [
            {"action_id": "old", "status": "pending", "recommendation_code": issues[0]["details"]["recommendation_code"]},
            {"action_id": "other", "status": "pending", "recommendation_code": "review_doctor_route"},
        ]
        monitor._runtime.cancel_doctor_action = lambda key, **kw: resolved.append(key)
        request = dict(messages=[{"role": "user", "content": prompt}], tools=[], max_tokens=42)
        for _ in range(ticks):
            await monitor._run_all_probes()
        assert not calls
        client.create(**request)
        for _ in range(ticks):
            await monitor._run_all_probes()
        assert calls == [42]
        failure = RuntimeError(
            'HTTP 401: {"code":"token_revoked","type":"private-data"}' if category == "auth" else
            'HTTP 429: {"code":"private-data","type":"usage_limit_reached","resets_in_seconds":900}'
        )
        with pytest.raises(RuntimeError) as observed:
            client.create(**request)
        assert observed.value is failure
        assert "private-data" not in repr(client.last_model_observation)
        for _ in range(ticks):
            await monitor._run_all_probes()
        assert calls == [42, 42] and len(issues) == 1
        assert "private-data" not in repr(issues)
        assert recorded_model_error_details(issues[0]["details"])["category"] == category
        assert monitor._probe_is_paused("model_api")
        if switch:
            client = clone_model_client_with_model(client, "تجربة")
            assert client.last_model_observation is None
            await monitor._run_all_probes()
            assert not resolved and not monitor._probe_is_paused("model_api")
        failure = None
        client.create(**request)
        for _ in range(ticks):
            await monitor._run_all_probes()
        assert resolved == ["old"]
        assert calls == [42, 42, 42]
        assert not monitor._probe_is_paused("model_api")

    asyncio.run(exercise())


@given(failures=st.integers(0, 4), idle=st.integers(1, 6))
@settings(deadline=None)
def test_only_confirmed_failures_trigger_recovery_and_stop_on_success(failures, idle):
    calls, issues = [], []

    def send(**kwargs):
        calls.append(kwargs.get("max_tokens"))
        if len(calls) <= failures + 1:
            raise TimeoutError("التجربة")
        return _completion()

    async def exercise():
        client = _observed_client(send)
        monitor = _monitor(lambda: client, issues)
        with pytest.raises(TimeoutError):
            client.create(messages=[], tools=[], max_tokens=42)
        for _ in range(failures + 1 + idle):
            await monitor._run_all_probes()
        assert calls == [42] + [16] * (failures + 1)
        assert len(issues) == int(failures >= 2)
        assert not monitor._failure_counts

    asyncio.run(exercise())


@pytest.mark.parametrize("replacement", ["switch", "success", "cancel"])
def test_late_verification_cannot_replace_a_newer_observation(replacement):
    started, release = threading.Event(), threading.Event()
    issues = []

    def send(**kwargs):
        if kwargs.get("max_tokens") == 16:
            started.set()
            assert release.wait(4)
            raise RuntimeError('HTTP 401: {"code":"invalid_api_key"}')
        if not started.is_set():
            raise TimeoutError()
        return _completion()

    async def exercise():
        client = _observed_client(send)
        monitor = _monitor(lambda: client, issues)
        with pytest.raises(TimeoutError):
            client.create(messages=[], tools=[], max_tokens=42)
        task = asyncio.create_task(monitor._run_all_probes())
        try:
            assert await asyncio.to_thread(started.wait, 2)
            if replacement == "switch":
                client = _observed_client(send)
            if replacement == "cancel":
                task.cancel()
            else:
                client.create(messages=[], tools=[], max_tokens=42)
        finally:
            release.set()
        if replacement == "cancel":
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            await task
            assert client.last_model_observation.ok
            await monitor._run_all_probes()
        assert not issues and not monitor._failure_counts

    asyncio.run(exercise())


@given(provider=st.sampled_from(["anthropic", "codex", "chat"]), prompt=st.text(max_size=20))
@settings(deadline=None, max_examples=18)
def test_all_model_adapters_report_completed_calls_only(provider, prompt):
    from nullion.model_clients import AnthropicMessagesModelClient, CodexResponsesModelClient

    failure = None

    def send(*args, **kwargs):
        if failure:
            raise failure
        if provider == "anthropic":
            return SimpleNamespace(content=[SimpleNamespace(type="text", text="نعم")], stop_reason="end_turn")
        if provider == "codex":
            return httpx.Response(200, text='data: {"type":"response.output_text.delta","delta":"ok"}\n\ndata: [DONE]\n')
        return _completion()

    with httpx.Client(transport=httpx.MockTransport(send)) as http:
        if provider == "codex":
            client = CodexResponsesModelClient("fake", "offline", "test", _http=SimpleNamespace(get=lambda factory: http))
        elif provider == "anthropic":
            client = AnthropicMessagesModelClient(client=SimpleNamespace(messages=SimpleNamespace(create=send)), model="test")
        else:
            client = _observed_client(send)
        request = dict(messages=[{"role": "user", "content": prompt}], tools=[])
        assert client.create(**request)["content"]
        sample = client.last_model_observation
        assert sample.ok
        failure = asyncio.CancelledError()
        with pytest.raises(asyncio.CancelledError):
            client.create(**request)
        assert client.last_model_observation is sample
        failure = ValueError('{"code":"private-code","type":"private-type"}')
        with pytest.raises(ValueError):
            client.create(**request)
        assert not client.last_model_observation.ok
        assert "private-" not in repr(client.last_model_observation)


@given(same_path=st.booleans(), same_client=st.booleans(), recovered=st.booleans())
def test_recovery_is_scoped_to_runtime_and_provider_instance(same_path, same_client, recovered):
    from nullion.health_probes import model_recovery
    from nullion.model_clients import clone_model_client_with_model

    parent = _observed_client(lambda **kwargs: _completion())
    other = parent if same_client else clone_model_client_with_model(parent, "試験")
    scope = model_recovery(SimpleNamespace(checkpoint_path="a.db"), parent)
    scope.checked_at = datetime.now(UTC)
    if recovered:
        scope.recovered()
    observed = model_recovery(SimpleNamespace(checkpoint_path="a.db" if same_path else "b.db"), other)
    shared = same_path and same_client
    assert (observed.checked_at is not None) == (shared and not recovered)
    assert (observed.recovered_at is not None) == (shared and recovered)


@given(same_id=st.booleans(), changed=st.booleans(), reverse=st.booleans())
def test_late_preflight_only_closes_the_warning_revision_it_checked(same_id, changed, reverse):
    from nullion.chat_operator import _chat_model_issue_reply

    items = [{"action_id": "before", "updated_at": datetime.now(UTC).isoformat(), "status": "pending",
              "recommendation_code": "model_auth_failed"}]
    cancelled = []
    runtime = SimpleNamespace(store=SimpleNamespace(list_doctor_actions=lambda: items),
                              cancel_doctor_action=lambda key, **kw: cancelled.append(key))

    calls = []

    def send(**kw):
        calls.append(kw.get("max_tokens"))
        if len(calls) == 1:
            raise RuntimeError('HTTP 401: {"code":"token_revoked"}')
        if not same_id:
            items.append(dict(items[0], action_id="other"))
        if changed:
            items[-1]["updated_at"] = (datetime.now(UTC) + timedelta(seconds=1)).isoformat()
        if reverse:
            items.reverse()
        return _completion()

    from nullion.health_monitor import HealthMonitor

    client = _observed_client(send)
    runtime.report_health_issue = lambda **kw: None
    monitor = HealthMonitor(runtime=runtime)
    monitor.watch_model(lambda: client)
    with pytest.raises(RuntimeError):
        client.create(messages=[], tools=[], max_tokens=87)
    asyncio.run(monitor._run_all_probes())
    assert monitor._probe_is_paused("model_api")
    assert _chat_model_issue_reply(runtime, message="محاولة", model_client=client) is None
    asyncio.run(monitor._run_all_probes())
    assert cancelled == ([] if changed and same_id else ["before"])
    assert calls == [87, 16]
    assert not monitor._probe_is_paused("model_api")
    assert not monitor._pending_recovery


@given(prefix=st.sampled_from(["", "source=telegram_chat;", "source=web;detail=HTTP 503;"]),
       quoted=st.sampled_from(["token_revoked", "service_id=model_api", "Codex Responses request failed"]))
def test_quoted_diagnostics_never_clear_non_model_warnings(prefix, quoted):
    from nullion.chat_operator import _model_issue_reply_for_doctor_record
    from nullion.health_monitor import _doctor_action_matches_recovered_service

    record = {"status": "pending", "reason": prefix + "message_text=" + quoted}
    assert _model_issue_reply_for_doctor_record(record) is None
    assert not _doctor_action_matches_recovered_service(record, "model_api")
