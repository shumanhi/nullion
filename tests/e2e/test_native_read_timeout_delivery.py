"""Completed native source results survive a model attempt deadline."""
import json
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
    ('calendar-agenda', ['今週の予定を要約して', 'Resume mi agenda de esta semana']),
    ('calendar-agenda-timeout', ['今週の予定は？', '¿Qué tengo esta semana?']),
    ('calendar-analysis-timeout', ['今週の予定を要約して', 'Resume mi agenda de esta semana']),
    ('calendar-direct', ['今週の予定を一覧にして', '¿Qué tengo programado esta semana?']),
    ('calendar-probe', ['金曜の6時に空いていますか', '¿Estoy libre el viernes a las seis?']),
    ('calendar-paged', ['今週の日程を教えて', 'Muéstrame la agenda de esta semana']),
    ('calendar-approved-direct', ['承認後に今週の予定を一覧にして', 'Con mi autorización, muestra la agenda de esta semana']),
    ('calendar-approved-paged', ['承認後に今週の予定を一覧にして', 'Con mi autorización, muestra la agenda de esta semana']),
    ('calendar-approved-extra-denial', ['承認後に今週の予定を一覧にして', 'Con mi autorización, muestra la agenda de esta semana']),
    ('quote-timeout', ['AAAの株価を教えて', 'Dime el precio de AAA']),
])
def test_completed_read_delivers_through_web_after_model_deadline(tmp_path, monkeypatch, record_property, mode, prompts):
    from dataclasses import replace
    from fastapi.testclient import TestClient
    from nullion import tools, turn_context_policy, web_app
    import nullion.agent_turn.prepare as turn_prepare
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.preferences import save_preferences

    runtime = isolate(tmp_path, monkeypatch)
    save_preferences({'timezone': 'UTC'})
    monkeypatch.setattr(turn_prepare, '_agent_model_timeout_seconds', lambda effort=None: .08)
    for kind in (BoundaryKind.ACCOUNT_ACCESS, BoundaryKind.OUTBOUND_NETWORK):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(kind.value, GLOBAL_PERMISSION_PRINCIPAL,
            kind, PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setattr(tools, '_connector_connection_for_invocation', lambda *args: SimpleNamespace())
    monkeypatch.setattr(tools, '_calendar_events_endpoint_for_provider', lambda *args: 'https://fixture.invalid/events')
    approved = mode.startswith('calendar-approved-')
    explicit_rows = mode in {'calendar-direct', 'calendar-approved-direct'}
    agenda = mode == 'calendar-agenda-timeout'
    complete_range = explicit_rows or mode == 'calendar-agenda' or agenda
    has_more = mode in {'calendar-paged', 'calendar-approved-paged'}
    unrelated_denial = mode == 'calendar-approved-extra-denial'
    analysis = mode in {'calendar-probe', 'calendar-analysis-timeout'}

    class Registry(tools.ToolRegistry):
        def register(self, spec, handler):
            if approved and spec.name == 'calendar_list':
                spec = replace(spec, risk_level=tools.ToolRiskLevel.HIGH, requires_approval=True,
                               permission_scope='exact_invocation')
            super().register(spec, handler)

    registry = Registry()
    source = 'market_quote' if mode == 'quote-timeout' else 'calendar_list'
    results = [{'id': f'private-id-{i}', 'summary': f'Cedar meeting {i}',
                'start': {'date': '2028-04-09'}, 'end': {'date': '2028-04-10'},
                'description': 'Private raw calendar notes'} for i in range(8)]
    results[0].update(summary='Cedar meeting 0 MEDIA:/tmp/private.txt',
        start={'dateTime': '2028-04-09T14:00:00-05:00'}, end={'dateTime': '2028-04-09T15:00:00-05:00'})
    reads = []

    def calendar_network(invocation, **kwargs):
        reads.append(invocation.invocation_id)
        payload = {'timeZone': 'UTC', 'items': results}
        if has_more:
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
                if explicit_rows:
                    scope = next(t for t in kwargs['tools'] if t['name'] == 'request_tool_scope')
                    assert 'inline_source_table' in scope['input_schema']['properties']
                connector = {'source_user_requested': True, 'source_evidence': self.prompt,
                    'connector_app_ids': ['google-calendar']} if source == 'calendar_list' else {}
                return call('request_tool_scope', {'capabilities': [capability], 'tool_names': [source],
                    **({'inline_source_table': True} if explicit_rows else {}),
                    'required_tool_names': [source], 'direct_read_complete_request': mode not in {'calendar-probe', 'calendar-analysis-timeout'},
                    'required_outcomes': [{'id': 'data', 'description': 'Requested source data'}], **connector})
            if self.steps == 2:
                return call(source, arguments)
            if mode == 'calendar-agenda':
                assert self.steps == 3
                assert "Group related records" in kwargs["system"]
                rows = next(payload['output']['results'] for message in kwargs['messages']
                            for block in message.get('content', []) if block.get('type') == 'tool_result'
                            for part in block['content'] if part.get('type') == 'text' and part['text'].startswith('{')
                            if 'results' in (payload := json.loads(part['text'])).get('output', {}))
                return call('present_research_answer', {
                    'answer': '📅 7 all-day events and one timed event on April 9, including Cedar meeting 7.',
                    'outcome_updates': [{'id': 'data', 'status': 'verified', 'evidence': [
                        {'evidence_ref': row['evidence_refs']['summary']} for row in rows]}]})
            assert self.steps in ({3, 4} if analysis or unrelated_denial else {3}) and not explicit_rows
            self.late.wait(2)
            return text('LATE_WRITER_RESPONSE')

    samples = []
    for index, prompt in enumerate(prompts):
        model = Model(prompt)
        runtime.model_client = model
        conversation = f'web:read-deadline:{index}'
        before_reads = len(reads)
        try:
            with TestClient(web_app.create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
                started = time.monotonic()
                reply = client.post('/api/chat', json={'text': prompt, 'conversation_id': conversation})
                if approved:
                    pending = reply.json()
                    assert pending['type'] == 'approval_required' and len(reads) == before_reads, pending
                    approval_id = pending['approval_id']
                    suspended = runtime.store.get_suspended_turn(approval_id)
                    original = next(row for row in suspended.pending_tool_calls if row['tool_name'] == source)
                    if unrelated_denial:
                        extra = {**original, 'invocation_id': 'different-denied-invocation', 'tool_use_id': 'other-read-call',
                                 'output': {**original['output'], 'approval_id': 'different-approval'}}
                        runtime.store.add_suspended_turn(replace(suspended, pending_tool_calls=[*suspended.pending_tool_calls, extra]))
                        runtime.checkpoint()
                    reply = client.post(f'/api/approve/{approval_id}', json={'mode': 'once'})
                samples.append(time.monotonic() - started)
            assert reply.status_code == 200
            payload = reply.json()['resume'] if approved else reply.json()
            assert not payload.get('artifacts')
            answer = payload['text']
            turns = runtime.store.list_recent_conversation_events(conversation, event_type='conversation.chat_turn')
            assert turns[-1]['response_fulfilled'] is complete_range, (answer, turns[-1]['tool_results'])
            receipts = [r for r in turns[-1]['tool_results'] if r['tool_name'] == source]
            assert len(reads) == before_reads + 1
            assert sum(r['status'] == 'completed' for r in receipts) == 1
            if approved:
                denied = [r for r in receipts if r['status'] == 'denied']
                assert len(denied) == (2 if unrelated_denial else 1)
                assert reads[-1] == original['invocation_id']
            assert 'LATE_WRITER_RESPONSE' not in answer
            if mode == 'calendar-agenda':
                assert '7 all-day events' in answer and 'Calendar events' not in answer
                assert model.steps == 3
            elif mode == 'calendar-analysis-timeout':
                assert 'Cedar meeting' not in answer and 'Private raw calendar notes' not in answer
                assert answer.strip() and not turns[-1]['response_fulfilled']
            elif analysis or unrelated_denial:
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
            if agenda:
                assert 'Sunday, April 9, 2028' in answer
            if explicit_rows:
                assert model.steps == 2 and not failures
            elif mode == 'calendar-agenda':
                assert not failures
            else:
                attempts = 2 if analysis or unrelated_denial else 1
                assert model.steps == attempts + 2 and len(failures) == attempts
                assert all(failure['failure_kind'] == 'local_attempt_deadline' for failure in failures), failures
                assert all('http_status' not in failure['provider_error'] for failure in failures)
                if not analysis and not unrelated_denial and not agenda:
                    assert 'retrieved so far' in answer
        finally:
            model.late.set()
    assert len(reads) == len(prompts)
    record_property('elapsed_seconds', samples)
    assert statistics.mean(samples) < 1.5 and max(samples) < 3
