"""A mail job that reaches its reading limit answers in the next step, with a finding from every mail it read."""
import base64
import json
import os
import re
from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E only')

FILLER = {'de': 'Vielen Dank für Ihren Besuch und bis zum nächsten Mal. ', 'ja': 'ご利用ありがとうございます。またお越しください。'}
BILL = {'de': 'Rechnung {n}: {n},20 € fällig am {d}. April', 'ja': '請求書{n}：{n}円 期限4月{d}日'}
MAILS = 135


@pytest.mark.parametrize('language,limit', [('de', 'lookups'), ('ja', 'lookups'), ('de', 'steps')])
def test_a_job_at_its_limit_reports_everything_it_read(tmp_path, monkeypatch, language, limit):
    from nullion import crons, tools
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode

    runtime = setup_runtime(tmp_path, monkeypatch)
    if limit == 'steps':
        # Extended research doubles it. The search and the two groups of reads use it up.
        monkeypatch.setenv('NULLION_RESEARCH_MODEL_CALLS', '2')
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='mail-fixture-' + kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    registry = tools.ToolRegistry()
    tools.register_connector_plugin(registry)
    ids = [f'9bf5c72109a44{i:03d}' for i in range(MAILS)]
    # Every third mail has something to report.
    bills = {key: BILL[language].format(n=301 + at, d=1 + at % 28) for at, key in enumerate(ids) if at % 3 == 0}
    endpoint = 'https://fixture.invalid/messages'
    reads = []

    def fetch(invocation, *, url, **kwargs):
        if url == endpoint:
            return {'messages': [{'id': key} for key in ids]}
        key = invocation.arguments['id']
        reads.append(key)
        side = FILLER[language] * (10 + ids.index(key) % 25)
        body = base64.urlsafe_b64encode(f"{side}\n{bills.get(key, '')}\n{side}".encode()).decode()
        return {'id': key, 'payload': {'mimeType': 'text/plain', 'body': {'data': body},
                                       'headers': [{'name': 'Subject', 'value': f'Info {ids.index(key)}'}]}}

    monkeypatch.setenv('NULLION_EMAIL_SEARCH_DETAIL_FETCH_LIMIT', '0')
    monkeypatch.setattr(tools, '_default_email_connector_provider_id', lambda *a: 'fixture')
    monkeypatch.setattr(tools, '_connector_connection_for_invocation', lambda *a: SimpleNamespace())
    monkeypatch.setattr(tools, '_connector_request_headers', lambda *a: {})
    monkeypatch.setattr(tools, '_connector_allowed_base_urls', lambda *a: ())
    monkeypatch.setattr(tools, '_email_messages_endpoint_for_provider', lambda *a: endpoint)
    monkeypatch.setattr(tools, '_connector_json_request', fetch)
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('Fristen', '* * * * *', 'Prüfe alle Fristen in meinen Mails.', enabled=False,
                         delivery_channel='telegram', delivery_target='2222')
    names = ['email_search', 'email_read']
    groups = [ids[at:at + 10] for at in range(0, MAILS if limit == 'lookups' else 100, 10)]
    after = []

    class Client:
        steps = 0

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            self.steps += 1
            if self.steps == 1:
                return tool_response('request_tool_scope', {
                    'capabilities': ['connector'], 'tool_names': names, 'required_tool_names': names,
                    'source_user_requested': True, 'connector_app_ids': ['google-mail'], 'source_evidence': job.task,
                    'research_effort': 'extended', 'research_questions': [job.task],
                    'required_outcomes': [{'id': 'due', 'kind': 'fact', 'description': 'Fristen'}]})
            if self.steps == 2:
                return tool_response('email_search', {'query': 'q'})
            if self.steps in (3, 4):
                # First one group, then all others at once, as on 26 December.
                some = groups[:1] if self.steps == 3 else groups[1:]
                return {'stop_reason': 'tool_use', 'content': [
                    {'type': 'tool_use', 'id': f'read-{self.steps}-{at}', 'name': 'email_read',
                     'input': {'ids': group, 'independent_messages': True}} for at, group in enumerate(some)]}
            offered = {tool['name'] for tool in kwargs.get('tools') or ()}
            after.append(offered)
            if limit == 'lookups' and offered - {'present_research_answer'}:
                # The model goes back over what it has read for as long as it may.
                return tool_response('request_tool_scope', {'capabilities': ['connector'], 'tool_names': names})
            shown = json.dumps(kwargs['messages'], ensure_ascii=False, default=str)
            found = [{'text': bill, 'evidence': [{'evidence_ref': ref[0]}]} for bill in bills.values() if bill in shown
                     and (ref := re.search(r'E[0-9a-f]{16}', shown[shown.rindex(bill):]))]
            return tool_response('present_research_answer', {'answer': 'Zwei Mails wurden nicht geöffnet.', 'proofs': [], 'findings': found})

    client = Client()
    run_scheduled(job, client, runtime, registry, send)
    text = '\n'.join(row['text'] for row in deliveries)
    read = [bills[key] for key in reads if key in bills]
    print('READ', len(reads), 'BILLS', len(read), 'SENT', sum(bill in text for bill in read), 'STEPS', len(after))
    assert len(reads) == 100 if limit == 'steps' else 120 <= len(reads) < MAILS
    assert all(bill in text for bill in read), text
    assert 'Zwei Mails wurden nicht geöffnet.' in text and len(after) == 1, after
