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


@pytest.fixture(autouse=True)
def _one_allowance(monkeypatch):
    """These cases are about what happens at the end. Going on before it has its own file, test_going_on_at_a_limit.py."""
    monkeypatch.setattr("nullion.research_budget.MOST_ALLOWANCE", 1)

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E only')

FILLER = {'de': 'Vielen Dank für Ihren Besuch und bis zum nächsten Mal. ', 'ja': 'ご利用ありがとうございます。またお越しください。'}
BILL = {'de': 'Rechnung {n}: {n},20 € fällig am {d}. April', 'ja': '請求書{n}：{n}円 期限4月{d}日'}
MAILS = 135


@pytest.mark.parametrize('language,limit,arrives', [('de', 'lookups', True), ('ja', 'lookups', True), ('de', 'steps', True),
                                                    ('de', 'tokens', True), ('de', 'lookups', False)])
def test_a_job_at_its_limit_reports_everything_it_read(tmp_path, monkeypatch, language, limit, arrives):
    from nullion import crons, tools
    from nullion.policy import BoundaryKind, GLOBAL_PERMISSION_PRINCIPAL, BoundaryPolicyRule, PolicyMode

    runtime = setup_runtime(tmp_path, monkeypatch)
    if limit == 'steps':
        # Extended research doubles it. The search and the two groups of reads use it up.
        monkeypatch.setenv('NULLION_RESEARCH_MODEL_CALLS', '2')
    if limit == 'tokens':
        monkeypatch.setenv('NULLION_JOB_TOKENS', '5000')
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
    deliveries, deliver = telegram_boundary(monkeypatch)

    def send(*args, **kwargs):
        return deliver(*args, **kwargs) and arrives

    job = crons.add_cron('Fristen', '* * * * *', 'Prüfe alle Fristen in meinen Mails.', enabled=False,
                         delivery_channel='telegram', delivery_target='2222')
    names = ['email_search', 'email_read']
    groups = [ids[at:at + 10] for at in range(0, MAILS if limit == 'lookups' else 100, 10)]
    after, portions = [], []

    class Client:
        steps = 0

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            if [tool['name'] for tool in kwargs.get('tools') or ()] == ['report_mails']:
                # What was read since the last step goes into small questions first. Here every bill is found.
                asked = kwargs['messages'][0]['content'][0]['text']
                mails = json.loads(asked[asked.rindex('\n[{"number"'):asked.rindex('\n')])
                portions.append(len(mails))
                return tool_response('report_mails', {'emails': [
                    {'number': mail['number'], 'matters': 'yes' if due else 'no', 'findings': [{'text': bill, 'quote': bill} for bill in due]}
                    for mail in mails for due in [[bill for bill in bills.values() if bill in mail['text']]]]})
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
                return {'stop_reason': 'tool_use', 'usage': {'input_tokens': 2400, 'output_tokens': 200}, 'content': [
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
    cards = []
    first = run_scheduled(job, client, runtime, registry, send,
                          notify_approval_required=lambda *args: cards.append((args[-1]['approval_id'], len(deliveries))) or True)
    text = '\n'.join(row['text'] for row in deliveries)
    read = [bills[key] for key in reads if key in bills]
    print('READ', len(reads), 'BILLS', len(read), 'SENT', sum(bill in text for bill in read), 'STEPS', len(after))
    # Once the tokens are used up, the second group is no longer read.
    assert len(reads) == {'steps': 100, 'tokens': 10}.get(limit, len(reads)) and (limit != 'lookups' or 120 <= len(reads) < MAILS)
    assert all(bill in text for bill in read), text
    assert 'Zwei Mails wurden nicht geöffnet.' in text and len(after) == 1, after
    # With lookups or tokens used up, only the answer is left, and it works from the key lines.
    assert sum(portions) == (100 if limit == 'steps' else 0)

    if arrives:
        # As in the email report of 27 December: the report is out and names its open goal. Nothing follows it.
        assert cards == [] and text.rstrip().endswith('• Fristen') and text.count('Couldn’t confirm') == 1 and not first.get('suspended_for_approval'), text
        assert not [row for row in runtime.store.list_approval_requests() if row.status.value == 'pending']
        return

    # The report did not arrive. Now one card asks for one more portion or a stop.
    from nullion.approval_display import approval_display_from_request

    assert not first.get('suspended_for_approval') and len(cards) == 1 and cards[0][1] == len(deliveries), cards
    approval = runtime.store.get_approval_request(cards[0][0])
    shown = approval_display_from_request(approval)
    assert approval.status.value == 'pending' and tuple(shown.choices) == ('Continue', 'Stop')
    assert limit in shown.copy and not any(bill in shown.detail for bill in read)

    # Continue starts from the saved progress, with room for another portion of the same size.
    from nullion.approval_decisions import approve_request_with_mode
    from nullion.scheduled_budget import resume_scheduled_budget_approval, restore_result

    approve_request_with_mode(runtime, approval_id=approval.approval_id, mode='limit_1x', source='fixture')
    resumed = []
    runtime.scheduled_budget_runner = lambda job, continuation, **kwargs: resumed.append(continuation) or {'response_fulfilled': True}
    assert resume_scheduled_budget_approval(runtime, runtime.store.get_suspended_turn(approval.approval_id)) is None
    from nullion.research_budget import ResearchBudget
    from nullion.scheduled_budget import add_portions

    saved = resumed[0].checkpoint
    retained = add_portions(restore_result(saved['result'], resumed[0].snapshot), saved['limit'], resumed[0].portions)
    budget = ResearchBudget(scheduled=True)
    budget.restore(retained.work_usage)
    assert not budget.writing(reserve_answer=True) and budget.limits()['native_calls'] >= 256
    assert any(row.tool_name == 'email_read' for row in retained.tool_results)
