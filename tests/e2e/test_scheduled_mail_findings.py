"""A mail job that ends at its read limit still delivers every checked item, not only its short summary."""
import base64
import json
import os
import re
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E only')

BILLS = ('Strom: 41,20 € fällig am 9. April', '保険料 5,300円 期限 4月12日', 'Loyer 830 € dû le 15 avril',
         'Müllabfuhr 18 € fällig am 20. April', 'Gimnasio 25 € vence el 22 de abril', 'Internet 39 € fällig am 28. April')
SUMMARY = 'Trois échéances proches, le calendrier est à jour.'


@pytest.mark.parametrize('events', [3, 25])
def test_items_found_before_the_read_limit_reach_the_message(tmp_path, monkeypatch, events):
    from nullion import crons, tools
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode

    runtime = setup_runtime(tmp_path, monkeypatch)
    # One search, one calendar list, one refused group, which counts as one, and six mails.
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', '9')
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='mail-fixture-' + kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    registry = tools.ToolRegistry()
    tools.register_calendar_plugin(registry, calendar_lister=lambda start, end, limit: [
        {'id': f'event-{at}', 'summary': f'Rappel {at}', 'start': '2028-04-09T09:00:00Z', 'end': '2028-04-09T09:30:00Z'}
        for at in range(events)])
    tools.register_connector_plugin(registry)
    ids = [f'9bf5c72109a44e{i:02d}' for i in range(len(BILLS))]
    endpoint = 'https://fixture.invalid/messages'
    reads = []

    def fetch(invocation, *, url, **kwargs):
        if url == endpoint:
            return {'messages': [{'id': key} for key in ids]}
        reads.append(invocation.arguments['id'])
        body = base64.urlsafe_b64encode(BILLS[ids.index(reads[-1])].encode()).decode()
        return {'id': reads[-1], 'payload': {'mimeType': 'text/plain', 'body': {'data': body},
                                             'headers': [{'name': 'Subject', 'value': 'Avis'}]}}

    monkeypatch.setenv('NULLION_EMAIL_SEARCH_DETAIL_FETCH_LIMIT', '0')
    monkeypatch.setattr(tools, '_default_email_connector_provider_id', lambda *a: 'fixture')
    monkeypatch.setattr(tools, '_connector_connection_for_invocation', lambda *a: SimpleNamespace())
    monkeypatch.setattr(tools, '_connector_request_headers', lambda *a: {})
    monkeypatch.setattr(tools, '_connector_allowed_base_urls', lambda *a: ())
    monkeypatch.setattr(tools, '_email_messages_endpoint_for_provider', lambda *a: endpoint)
    monkeypatch.setattr(tools, '_connector_json_request', fetch)
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('Échéances', '* * * * *', 'Vérifie les échéances et le calendrier, une ligne par échéance.',
                         enabled=False, delivery_channel='telegram', delivery_target='2222')
    names = ['email_search', 'calendar_list', 'email_read']

    class Client:
        steps = 0

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            self.steps += 1
            if self.steps == 1:
                return tool_response('request_tool_scope', {
                    'capabilities': ['connector'], 'tool_names': names, 'required_tool_names': names,
                    'source_user_requested': True, 'connector_app_ids': ['google-mail', 'google-calendar'],
                    'source_evidence': job.task, 'research_effort': 'standard', 'research_questions': [job.task],
                    'required_outcomes': [{'id': 'due', 'kind': 'fact', 'description': 'Échéances des messages'},
                                          {'id': 'matches', 'kind': 'fact', 'description': 'Événements correspondants'}]})
            if self.steps == 2:
                return {'stop_reason': 'tool_use', 'content': [
                    {'type': 'tool_use', 'id': 'search', 'name': 'email_search', 'input': {'query': 'q'}},
                    {'type': 'tool_use', 'id': 'cal', 'name': 'calendar_list', 'input': {
                        'start': '2028-04-09T00:00:00Z', 'end': '2028-05-10T00:00:00Z'}},
                    {'type': 'tool_use', 'id': 'refused', 'name': 'email_read', 'input': {
                        'ids': [ids[0]] * 4, 'independent_messages': True}}]}
            if self.steps == 3:
                return tool_response('email_read', {'ids': ids, 'independent_messages': True})
            shown = json.dumps(kwargs.get('messages'), ensure_ascii=False, default=str)
            # Every reminder is still there to compare with.
            assert all(f'"Rappel {at}' in shown.replace('\\', '') for at in range(events))
            found = [{'text': bill, 'evidence': [{'evidence_ref': re.search(r'E[0-9a-f]{16}', shown[shown.index(bill):])[0]}]}
                     for bill in BILLS]
            return tool_response('present_research_answer', {'answer': SUMMARY, 'proofs': [], 'findings': found})

    result = run_scheduled(job, Client(), runtime, registry, send)
    text = deliveries[0]['text']
    assert sorted(reads) == ids
    assert SUMMARY in text and all(text.count(bill) == 1 for bill in BILLS), text
    assert len([line for line in text.splitlines() if line.startswith('•')]) == len(BILLS), text


@pytest.mark.parametrize('answer,findings,kind,mode,added', [
    # An item in other words comes twice, because another item can have the same numbers.
    ('Le loyer de 830 € part le 15.', ['Loyer 830 € dû le 15'], 'fact', 'report', ['Loyer 830 € dû le 15']),
    ('- Red Oak: paid $20.00', ['Blue Kite: refund of $20.00 is pending'], 'fact', 'report', ['Blue Kite: refund of $20.00 is pending']),
    ('- Lake Pool: renews 01/05 for $30.00', ['Harbor Gym: renews 01/05 for $30.00'], 'fact', 'report', ['Harbor Gym: renews 01/05 for $30.00']),
    ('Reste : loyer  830 €\nle 15.', ['loyer 830 € le 15'], 'fact', 'report', []),
    ('保険は確認済み。', ['保険は確認済み', '家賃は未確認'], 'fact', 'report', ['家賃は未確認']),
    # Everything is proven, only a file is still to be made, or an alert decides from its own text.
    ('Tout est là.', ['Loyer 830 €'], None, 'report', []),
    ('Tout est là.', ['Loyer 830 €'], 'artifact', 'report', []),
    ('Rien à signaler.', ['Loyer 830 €'], 'fact', 'verified_matches_only', []),
    ('Rien à signaler.', ['Loyer 830 €'], 'fact', None, []),
])
def test_only_a_report_with_an_open_answer_gets_the_missing_items(answer, findings, kind, mode, added):
    from nullion.agent_turn import reply

    outcomes = {'a': {'required': True, 'status': 'verified', 'kind': 'fact'}}
    if kind:
        outcomes['b'] = {'required': True, 'status': 'pending', 'kind': kind}
    context = {'scheduled_task_run': bool(mode), 'scheduled_alert_delivery_mode': mode}
    step = next(value for value in vars(reply).values() if hasattr(value, '_accept_answer'))
    draft = SimpleNamespace(answer=answer, findings=findings, verified_drafts=[], missing_links=False,
        parsed=SimpleNamespace(errors=[], findings=[]), prepared=SimpleNamespace(writer=SimpleNamespace(sections=(), required_action=None),
        turn=SimpleNamespace(state={'tool_flow_context': context}, checkpoint=SimpleNamespace(outcomes=outcomes))))
    step._accept_answer(draft)
    shown = draft.parsed.content[0]['text']
    assert shown == '\n\n'.join(filter(None, (answer, '\n'.join(f'- {row}' for row in added))))
