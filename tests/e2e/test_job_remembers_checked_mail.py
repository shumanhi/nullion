"""A mail report opens a message again only while something in it is still open."""
import base64
import json
import os
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E only')


@pytest.mark.parametrize('language,report', [('de', 'sent'), ('ja', 'sent'), ('de', 'program'), ('de', 'lost')])
def test_the_next_run_opens_new_mail_and_open_deadlines(tmp_path, monkeypatch, language, report):
    from nullion import crons, tools
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode

    runtime = setup_runtime(tmp_path, monkeypatch)
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
            rule_id='mail-fixture-' + kind.value, principal_id=GLOBAL_PERMISSION_PRINCIPAL,
            kind=kind, mode=PolicyMode.ALLOW, selector='*', created_by='fixture', created_at=datetime.now(UTC)))
    runtime.checkpoint(force=True)
    registry = tools.ToolRegistry()
    tools.register_connector_plugin(registry)
    text = {'de': 'Rechnung {n} ist fällig am {d}', 'ja': '請求書{n}の期限は{d}'}[language]
    today = datetime.now(UTC).date()
    bills = {'18c2a40b7f10e301': text.format(n=4411, d=today + timedelta(days=9)),
             '18c2a40b7f10e302': text.format(n=4422, d=today - timedelta(days=4))}
    mailbox = {**bills, **{f'18c2a40b7f10e4{at:02d}': f'Info {at}' for at in range(6)}}
    endpoint = 'https://fixture.invalid/messages'
    reads = []

    def fetch(invocation, *, url, **kwargs):
        if url == endpoint:
            return {'messages': [{'id': key} for key in mailbox]}
        key = invocation.arguments['id']
        reads.append(key)
        return {'id': key, 'payload': {'mimeType': 'text/plain', 'headers': [{'name': 'Subject', 'value': 'Info'}],
                                       'body': {'data': base64.urlsafe_b64encode(mailbox[key].encode()).decode()}}}

    monkeypatch.setenv('NULLION_EMAIL_SEARCH_DETAIL_FETCH_LIMIT', '0')
    monkeypatch.setattr(tools, '_default_email_connector_provider_id', lambda *a: 'fixture')
    monkeypatch.setattr(tools, '_connector_connection_for_invocation', lambda *a: SimpleNamespace())
    monkeypatch.setattr(tools, '_connector_request_headers', lambda *a: {})
    monkeypatch.setattr(tools, '_connector_allowed_base_urls', lambda *a: ())
    monkeypatch.setattr(tools, '_email_messages_endpoint_for_provider', lambda *a: endpoint)
    monkeypatch.setattr(tools, '_connector_json_request', fetch)
    if report == 'program':
        from nullion import code_mode

        monkeypatch.setenv('NULLION_CODE_MODE', 'on')
        monkeypatch.setattr(code_mode, 'available', lambda: True)
    deliveries, send = telegram_boundary(monkeypatch)
    job = crons.add_cron('Fristen', '* * * * *', 'Prüfe alle Fristen in meinen Mails.', enabled=False,
                         delivery_channel='telegram', delivery_target='2222')
    names = ['email_search', 'email_read']

    class Client:
        def __init__(self):
            self.steps, self.waiting = 0, None

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            self.steps += 1
            shown = json.dumps(kwargs['messages'], ensure_ascii=False, default=str)
            if self.steps == 1:
                self.waiting = [key for key in bills if key in shown]
                return tool_response('request_tool_scope', {
                    'capabilities': ['connector'], 'tool_names': names, 'required_tool_names': names,
                    'source_user_requested': True, 'connector_app_ids': ['google-mail'], 'source_evidence': job.task,
                    'research_effort': 'extended', 'research_questions': [job.task],
                    'required_outcomes': [{'id': 'due', 'kind': 'fact', 'description': 'Fristen'}]})
            if self.steps == 2 and report == 'program':
                return tool_response('code_mode', {'tool_names': names, 'code':
                    "ids = [row['id'] for row in call_tool('email_search', {'query': 'q'})['output']['results']]\n"
                    "found = call_tool('email_read', {'ids': ids, 'independent_messages': True})\nlen(ids)"})
            if self.steps == 2:
                return tool_response('email_search', {'query': 'q'})
            if self.steps == 3 and report != 'program':
                # The model opens everything that the search lists.
                listed = [key for key in mailbox if f'"{key}' in shown.replace('\\', '')]
                return tool_response('email_read', {'ids': listed, 'independent_messages': True})
            current = [bill for key, bill in bills.items() if not self.waiting or key in self.waiting]
            proof = {bill: re.search(r'E[0-9a-f]{16}', shown[shown.rindex(bill):])[0] for bill in current if bill in shown}
            due = [{'evidence_ref': ref} for ref in proof.values()]
            return tool_response('present_research_answer', {
                'answer': ' · '.join(proof), 'proofs': [], 'findings': [{'text': bill, 'evidence': [{'evidence_ref': ref}]} for bill, ref in proof.items()],
                'outcome_updates': [{'id': 'due', 'status': 'verified', 'evidence': due}]})

    def run(sender=send):
        reads.clear(), deliveries.clear()
        client = Client()
        result = run_scheduled(job, client, runtime, registry, sender)
        print('READ', sorted(reads), 'TOLD', client.waiting, result.get('cron_delivery_status'), result.get('response_fulfilled'))
        return set(reads), client.waiting, '\n'.join(row['text'] for row in deliveries)

    everything, coming = set(mailbox), next(iter(bills))
    if report == 'lost':
        # Nobody got this report, so nothing counts as dealt with.
        assert run(lambda *args, **kwargs: False)[0] == everything
        assert run()[:2] == (everything, [])
        return
    opened, told, sent = run()
    assert opened == everything and told == [] and all(bill in sent for bill in bills.values()), sent
    # The plain messages are not opened again. A bill whose date is over could still be unpaid, so it is.
    opened, told, sent = run()
    assert opened == set(bills) and told == [coming] and bills[coming] in sent and list(bills.values())[1] not in sent, sent
    # That report left it out, so it is settled. A reply is a message of its own.
    mailbox['18c2a40b7f10e999'] = 'Info 99'
    assert run()[0] == {coming, '18c2a40b7f10e999'}
    # An edited job looks at everything again.
    from dataclasses import replace

    job = replace(job, task=job.task + ' Auch Termine.')
    assert run()[0] == set(mailbox)
