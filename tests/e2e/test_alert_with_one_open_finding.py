"""One proven match reaches the person, even when another part of the check stayed open."""
import json
import os
import re

import pytest
from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')

EVENT = 'Soirée Méduse, Salle Nord, sam. 13 févr. 2027, 22 h'
PAGE = 'https://tickets.test/e/42'


@pytest.mark.parametrize('task', ['Préviens-moi seulement des nouvelles soirées Méduse et Nacht.',
                                  '「Méduse」と「Nacht」の新しいイベントだけを知らせてください。'])
@pytest.mark.parametrize('case, sent', [
    ('one_proven', True),
    ('nothing_proven', False),
    # The decision keeps its say over a proven event, for example one already sent.
    ('already_sent', False),
])
def test_a_proven_match_is_sent_while_another_finding_is_open(tmp_path, monkeypatch, task, case, sent):
    from nullion import crons
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.tracker_status import tracker_statuses

    runtime = setup_runtime(tmp_path, monkeypatch)
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))

    def read(invocation):
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'pages': [{'status': 'completed', 'page_url': PAGE}],
            'documents': [{'url': PAGE, 'text': EVENT}], 'items': [], 'details': []})

    registry.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=('web',)), read)
    job = crons.add_cron('Soirées', '* * * * *', task, enabled=False, delivery_channel='telegram',
        delivery_target='2222', artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})
    prompts = []

    class Model:
        rounds = 0

        def create(self, **kwargs):
            if str(kwargs.get('system', '')).startswith('Classify delivery'):
                prompts.append(kwargs['messages'][0]['content'][0]['text'])
                return text_response(json.dumps(
                    {'decision': 'silent', 'reason': 'insufficient_evidence'} if case == 'already_sent' else
                    {'decision': 'send', 'reason': 'verified_match'}))
            if response := workflow_provider_reply(kwargs, completion=True):
                return response
            self.rounds += 1
            assert self.rounds < 25, 'The job never ended'
            if self.rounds == 1:
                return tool_response('request_tool_scope', {
                    'capabilities': ['web'], 'tool_names': ['browser_read_pages'], 'research_effort': 'standard',
                    'required_outcomes': [{'id': 'meduse', 'kind': 'fact', 'description': 'Prochaine soirée Méduse'},
                                          {'id': 'nacht', 'kind': 'fact', 'description': 'Prochaine soirée Nacht'}]})
            if self.rounds == 2:
                return tool_response('browser_read_pages', {'urls': [PAGE]})
            shown = json.dumps(kwargs.get('messages'), ensure_ascii=False, default=str)
            if self.rounds == 3 and case != 'nothing_proven':
                ref = re.search(r'E[0-9a-f]{16}', shown[shown.index(EVENT):])[0]
                return tool_response('present_research_answer', {
                    'answer': EVENT, 'proofs': [{'outcomes': ['meduse'], 'refs': [ref]}]})
            return text_response(EVENT)

    result = run_scheduled(job, Model(), runtime, registry, send)
    assert len(prompts) == 1 and 'Prochaine soirée Nacht' in prompts[0], result
    status = tracker_statuses(runtime.checkpoint_path, [job])[job.id]
    if sent:
        assert len(deliveries) == 1, result
        # The message has the proven event and names the part that stayed open.
        text = deliveries[0]['text']
        assert text.index(EVENT) < text.index('Couldn’t check') < text.index('Prochaine soirée Nacht')
        assert (status['last_outcome'], status['consecutive_failures']) == ('match', 0)
    else:
        assert deliveries == [] and result['cron_delivery_status'] == 'silent'
        assert (status['last_outcome'], status['consecutive_failures']) == ('incomplete', 1)
