"""An alert job reads every message it found, and answers soon after its reading has closed."""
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

PAID = ('Strom 41,20 € bezahlt', '保険料 5,300円 支払い済み', 'Loyer 830 € payé', 'Gimnasio 25 € pagado', 'Internet 39 € bezahlt')
DUE = 'Müllabfuhr 18 € fällig am 9. April'


@pytest.mark.parametrize('task,limit,all_read,found_first,refused,sent', [
    # The search and six mails are seven reads. An alert may use twice the limit.
    ('Sag nur Bescheid, wenn eine Rechnung offen ist.', 5, True, False, 0, True),
    ('未払いの請求があるときだけ知らせてください。', 3, False, False, 0, False),
    # The match was read before the limit. It is proven only once the tools are gone.
    ('Sag nur Bescheid, wenn eine Rechnung offen ist.', 3, False, True, 0, True),
    ('未払いの請求があるときだけ知らせてください。', 3, False, True, 1, True),
    # There is one second submission, not more.
    ('Sag nur Bescheid, wenn eine Rechnung offen ist.', 3, False, True, 2, False),
])
def test_an_alert_reads_all_its_mail_and_then_answers(tmp_path, monkeypatch, task, limit, all_read, found_first, refused, sent):
    from nullion import crons, tools
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_RESEARCH_TOOL_CALLS', str(limit))
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    monkeypatch.setenv('NULLION_EMAIL_SEARCH_DETAIL_FETCH_LIMIT', '0')
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='mail-fixture-' + kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    registry = tools.ToolRegistry()
    tools.register_connector_plugin(registry)
    bodies = [DUE, *PAID] if found_first else [*PAID, DUE]
    ids = [f'9bf5c72109a44e{at:02d}' for at in range(len(bodies))]
    endpoint = 'https://fixture.invalid/messages'
    reads = []

    def fetch(invocation, *, url, **kwargs):
        if url == endpoint:
            return {'messages': [{'id': key} for key in ids]}
        key = invocation.arguments['id']
        reads.append(key)
        body = base64.urlsafe_b64encode(bodies[ids.index(key)].encode()).decode()
        return {'id': key, 'payload': {'mimeType': 'text/plain', 'body': {'data': body},
                                       'headers': [{'name': 'Subject', 'value': 'Avis'}]}}

    monkeypatch.setattr(tools, '_default_email_connector_provider_id', lambda *a: 'fixture')
    monkeypatch.setattr(tools, '_connector_connection_for_invocation', lambda *a: SimpleNamespace())
    monkeypatch.setattr(tools, '_connector_request_headers', lambda *a: {})
    monkeypatch.setattr(tools, '_connector_allowed_base_urls', lambda *a: ())
    monkeypatch.setattr(tools, '_email_messages_endpoint_for_provider', lambda *a: endpoint)
    monkeypatch.setattr(tools, '_connector_json_request', fetch)
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('Rechnungen', '* * * * *', task, enabled=False, delivery_channel='telegram',
        delivery_target='2222', artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})
    names = ['email_search', 'email_read']

    class Model:
        steps = programs = submitted = 0

        def create(self, **kwargs):
            if str(kwargs.get('system', '')).startswith('Classify delivery'):
                shown = kwargs['messages'][0]['content'][0]['text']
                return text_response(json.dumps({'decision': 'send', 'reason': 'verified_match'} if DUE in shown else
                                                {'decision': 'silent', 'reason': 'insufficient_evidence'}))
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            self.steps += 1
            assert self.steps < 20, 'The job never ended'
            if self.steps == 1:
                return tool_response('request_tool_scope', {
                    'capabilities': ['connector'], 'tool_names': names, 'required_tool_names': names,
                    'source_user_requested': True, 'connector_app_ids': ['google-mail'],
                    'source_evidence': job.task, 'research_effort': 'standard', 'research_questions': [job.task],
                    'required_outcomes': [{'id': 'due', 'kind': 'fact', 'description': 'Offene Rechnungen'}]})
            if self.steps == 2:
                return tool_response('email_search', {'query': 'q'})
            if self.steps == 3:
                return tool_response('email_read', {'ids': ids, 'independent_messages': True})
            shown = json.dumps(kwargs.get('messages'), ensure_ascii=False, default=str)
            digging = found_first and any(tool['name'] == 'code_mode' for tool in kwargs.get('tools') or ())
            if DUE in shown and not digging:
                self.submitted += 1
                if self.submitted <= refused:
                    return tool_response('present_research_answer', {
                        'answer': DUE, 'proofs': [{'outcomes': ['due'], 'refs': ['E0000000000000000']}]})
                ref = re.search(r'E[0-9a-f]{16}', shown[shown.index(DUE):])[0]
                return tool_response('present_research_answer', {
                    'answer': DUE, 'proofs': [{'outcomes': ['due'], 'refs': [ref]}]})
            if any(tool['name'] == 'code_mode' for tool in kwargs.get('tools') or ()):
                # A message is missing, and the model keeps going over the others.
                self.programs += 1
                response = tool_response('code_mode', {'tool_names': [], 'code': f'{self.programs}'})
                response['content'][0]['id'] += str(self.programs)
                return response
            return text_response('Nicht alle Nachrichten gelesen.')

    model = Model()
    result = run_scheduled(job, model, runtime, registry, send)
    if sent:
        assert sorted(reads) == (ids if all_read else ids[:5])
        assert len(deliveries) == 1 and DUE in deliveries[0]['text']
        assert result['response_fulfilled'] is True, result
        # A match from a partly read group says that something was left unread.
        assert ('Couldn’t check' in deliveries[0]['text']) is not all_read
        assert model.submitted == refused + 1
    else:
        # What was not read stays a failed check, never a silent "nothing found".
        assert len(reads) == 5 and deliveries == []
        assert result['response_fulfilled'] is False and result['cron_report_failed'] is True
        assert model.programs == 0 and model.submitted == (2 if refused else 0)
