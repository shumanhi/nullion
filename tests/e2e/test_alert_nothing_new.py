"""An alert job that read its sources and found nothing new did its work."""
from datetime import UTC, datetime
import json
import os

import pytest
from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')


@pytest.mark.parametrize('task', ['Report only new Club Q events. Otherwise stay silent.',
                                  'Club Q の新しいイベントだけを知らせてください。'])
@pytest.mark.parametrize('case, decision, asked, succeeded', [
    ('nothing_new', 'no_verified_match', True, True),
    ('unsure', 'insufficient_evidence', True, False),
    # A finding the run never confirmed can't be sent, whatever the decision says.
    ('claims_match', 'verified_match', True, False),
    ('blocked_page', 'insufficient_evidence', True, False),
    # Something other than a finding is still open.
    ('open_action', 'no_verified_match', False, False),
    # An open point in someone's mail can be a bill nobody confirmed.
    ('mail', 'no_verified_match', False, False),
    ('mail_in_a_program', 'no_verified_match', False, False),
    # Nothing was read, so there is nothing to decide.
    ('all_blocked', 'no_verified_match', False, False),
])
def test_an_open_finding_is_decided_and_not_just_failed(tmp_path, monkeypatch, task, case, decision, asked, succeeded):
    from nullion import crons
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tracker_status import tracker_statuses

    runtime = setup_runtime(tmp_path, monkeypatch)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule(
        rule_id='mail', principal_id=GLOBAL_PERMISSION_PRINCIPAL, kind=BoundaryKind.ACCOUNT_ACCESS,
        mode=PolicyMode.ALLOW, selector='*', created_by='fixture', created_at=datetime.now(UTC)))
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    mail = case.startswith('mail')
    # The account tag counts, whatever the tool is called.
    reader = 'post_lookup' if mail else 'site_read'
    if case == 'mail_in_a_program':
        monkeypatch.setenv('NULLION_CODE_MODE', 'on')

    reads = []

    def read(invocation):
        reads.append(invocation.arguments['query'])
        if case == 'all_blocked' or case == 'blocked_page' and invocation.arguments['query'].endswith('2'):
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {'reason': 'blocked'}, 'Blocked')
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed',
                          {'title': 'Events', 'text': 'Upcoming: Other Club, 2028-04-09.'})

    registry.register(ToolSpec(reader, 'Read a source', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        capability_tags=('account_read',) if mail else ('web',)), read)
    job = crons.add_cron('Events', '* * * * *', task, enabled=False, delivery_channel='telegram',
        delivery_target='2222', artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})
    outcomes = [{'id': 'new', 'kind': 'fact', 'description': 'New upcoming events'}]
    if case == 'open_action':
        outcomes.append({'id': 'saved', 'kind': 'action', 'description': 'Save the checkpoint'})
    prompts = []

    class Model:
        rounds = 0

        def create(self, **kwargs):
            if str(kwargs.get('system', '')).startswith('Classify delivery'):
                prompts.append(kwargs['messages'][0]['content'][0]['text'])
                return text_response(json.dumps({'decision': 'send' if decision == 'verified_match' else 'silent',
                                                 'reason': decision}))
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            assert self.rounds < 25, 'The job never ended'
            if self.rounds == 1:
                return tool_response('request_tool_scope', {'capabilities': ['web'], 'tool_names': [reader],
                                                            'research_effort': 'standard', 'required_outcomes': outcomes})
            if self.rounds < 4:
                response = tool_response(reader, {'query': f'page {self.rounds - 1}'})
                if case == 'mail_in_a_program':
                    response = tool_response('code_mode', {'tool_names': [reader],
                        'code': f"call_tool('{reader}', {{'query': 'page {self.rounds}'}})"})
                response['content'][0]['id'] += str(self.rounds)
                return response
            return text_response('Nothing new. The listing only shows Other Club.')

    result = run_scheduled(job, Model(), runtime, registry, send)
    assert len(reads) == 2
    assert ('code_mode' in {row.tool_name for row in result['tool_results']}) is (case == 'mail_in_a_program')
    assert deliveries == [] and result['cron_delivery_status'] == 'silent'
    assert bool(prompts) is asked
    if asked:
        assert 'New upcoming events' in prompts[0] and 'Other Club' in prompts[0]
        assert ('{"site_read": 1}' in prompts[0]) is (case == 'blocked_page')
    assert result['response_fulfilled'] is succeeded, result
    # Doctor counts the same way, so only a check that really failed can lead to a notice.
    status = tracker_statuses(runtime.checkpoint_path, [job])[job.id]
    assert (status['last_outcome'], status['consecutive_failures']) == (('no_match', 0) if succeeded else ('incomplete', 1))
