"""Completed native source results survive a model attempt deadline."""
import os
import statistics
import threading
import time
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container product boundary')


@pytest.mark.parametrize('mode,prompts', [
    ('calendar-direct', ['今週の予定を一覧にして', '¿Qué tengo programado esta semana?']),
    ('calendar-probe', ['金曜の6時に空いていますか', '¿Estoy libre el viernes a las seis?']),
    ('calendar-paged', ['今週の日程を教えて', 'Muéstrame la agenda de esta semana']),
    ('quote-timeout', ['AAAの株価を教えて', 'Dime el precio de AAA']),
])
def test_completed_read_delivers_through_web_after_model_deadline(tmp_path, monkeypatch, record_property, mode, prompts):
    from fastapi.testclient import TestClient
    from nullion import agent_orchestrator, tools, turn_context_policy, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.preferences import save_preferences

    runtime = isolate(tmp_path, monkeypatch)
    save_preferences({'timezone': 'UTC'})
    monkeypatch.setattr(agent_orchestrator, '_agent_model_timeout_seconds', lambda: .08)
    for kind in (BoundaryKind.ACCOUNT_ACCESS, BoundaryKind.OUTBOUND_NETWORK):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(kind.value, GLOBAL_PERMISSION_PRINCIPAL,
            kind, PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setattr(tools, '_connector_connection_for_invocation', lambda *args: SimpleNamespace())
    monkeypatch.setattr(tools, '_calendar_events_endpoint_for_provider', lambda *args: 'https://fixture.invalid/events')
    registry = tools.ToolRegistry()
    source = 'market_quote' if mode == 'quote-timeout' else 'calendar_list'
    results = [{'id': f'private-id-{i}', 'summary': f'Cedar meeting {i}',
                'start': {'date': '2028-04-09'}, 'end': {'date': '2028-04-10'},
                'description': 'Private raw calendar notes'} for i in range(8)]
    results[0].update(summary='Cedar meeting 0 MEDIA:/tmp/private.txt',
        start={'dateTime': '2028-04-09T14:00:00-05:00'}, end={'dateTime': '2028-04-09T15:00:00-05:00'})
    reads = []

    def calendar_network(invocation, **kwargs):
        reads.append(kwargs)
        payload = {'timeZone': 'UTC', 'items': results}
        if mode == 'calendar-paged':
            payload['nextPageToken'] = 'opaque-next'
        return payload

    def quote_network(symbol, timeout):
        reads.append(symbol)
        return {'symbol': symbol, 'price': 37, 'currency': 'USD'}

    if source == 'calendar_list':
        accounts = [{'provider_id': 'fixture', 'display_name': 'Fixture calendar',
            'active_app_ids': ['google-calendar'], 'structured_tools': ['calendar_list']}]
        monkeypatch.setattr(turn_context_policy, '_active_connector_provider_context', lambda: accounts)
        monkeypatch.setattr(turn_context_policy, 'cached_active_connector_app_id_providers', lambda **kwargs: accounts)
        monkeypatch.setattr(tools, '_connector_json_request', calendar_network)
        tools.register_connector_plugin(registry)
        arguments = {'provider_id': 'fixture', 'start': '2028-04-08T00:00:00Z',
                     'end': '2028-04-15T00:00:00Z', 'max': 20}
        capability = 'connector'
    else:
        tools.register_market_quote_tool(registry, quote_fetcher=quote_network)
        arguments = {'symbols': ['AAA']}
        capability = 'market_data'

    class Model:
        def __init__(self, prompt):
            self.steps = 0
            self.late = threading.Event()
            self.prompt = prompt

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            self.steps += 1
            if self.steps == 1:
                connector = {'source_user_requested': True, 'source_evidence': self.prompt,
                    'connector_app_ids': ['google-calendar']} if source == 'calendar_list' else {}
                return call('request_tool_scope', {'capabilities': [capability], 'tool_names': [source],
                    'required_tool_names': [source], 'direct_read_complete_request': mode != 'calendar-probe',
                    'required_outcomes': [{'id': 'data', 'description': 'Requested source data'}], **connector})
            if self.steps == 2:
                return call(source, arguments)
            assert self.steps in ({3, 4} if mode == 'calendar-probe' else {3}) and mode != 'calendar-direct'
            self.late.wait(2)
            return text('LATE_WRITER_RESPONSE')

    samples = []
    for index, prompt in enumerate(prompts):
        model = Model(prompt)
        runtime.model_client = model
        conversation = f'web:read-deadline:{index}'
        try:
            with TestClient(web_app.create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
                started = time.monotonic()
                reply = client.post('/api/chat', json={'text': prompt, 'conversation_id': conversation})
                samples.append(time.monotonic() - started)
            assert reply.status_code == 200
            payload = reply.json()
            assert not payload.get('artifacts')
            answer = payload['text']
            turns = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
            assert turns[-1]['response_fulfilled'] is (mode == 'calendar-direct'), (answer, turns[-1]['tool_results'])
            assert [r['tool_name'] for r in turns[-1]['tool_results']].count(source) == 1
            assert 'LATE_WRITER_RESPONSE' not in answer
            if mode == 'calendar-probe':
                assert 'timed out' in answer and 'Cedar meeting' not in answer
            elif source == 'calendar_list':
                assert 'Cedar meeting 7' in answer
                assert 'Private raw calendar notes' not in answer and 'private-id-' not in answer
                assert '2028-04-09 (all day)' in answer and '2028-04-10 (all day)' not in answer
                assert 'UTC' in answer and ('7:00 PM' in answer or '19:00' in answer)
                assert 'MEDIA:' not in answer
            else:
                assert 'AAA' in answer and '$37.00' in answer
            failures = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.model_failure')
            if mode == 'calendar-direct':
                assert model.steps == 2 and not failures
            else:
                attempts = 2 if mode == 'calendar-probe' else 1
                assert model.steps == attempts + 2 and len(failures) == attempts
                assert all(failure['failure_kind'] == 'local_attempt_deadline' for failure in failures), failures
                assert all('http_status' not in failure['provider_error'] for failure in failures)
                if mode != 'calendar-probe':
                    assert 'retrieved so far' in answer
        finally:
            model.late.set()
    assert len(reads) == len(prompts)
    record_property('elapsed_seconds', samples)
    assert statistics.mean(samples) < 1.5 and max(samples) < 3
