"""An alert job reads its pages and then answers nothing at all. The pages decide what happens."""
import json
import os
import re

import pytest
from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')

PAGE = 'https://news.test/lista'
NEWS = 'El 27 de diciembre se confirmó una nueva ronda de conversaciones.'
END = 'Fin de la página 27.'


@pytest.mark.parametrize('limit', [None, 2])
@pytest.mark.parametrize('case, decision, outcome', [
    ('nothing_new', 'no_verified_match', 'no_match'),
    ('unclear', 'insufficient_evidence', 'incomplete'),
    ('unproven', 'verified_match', 'incomplete'),
    ('proven', 'verified_match', 'match'),
])
def test_the_opened_pages_decide_after_an_empty_answer(tmp_path, monkeypatch, case, decision, outcome, limit):
    from nullion import crons
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.tracker_status import tracker_statuses

    runtime = setup_runtime(tmp_path, monkeypatch)
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))

    def read(invocation):
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'pages': [{'status': 'completed', 'page_url': PAGE}],
            'documents': [{'url': PAGE, 'text': NEWS + ' Otras noticias.' * 700 + ' ' + END}], 'items': [], 'details': []})

    registry.register(ToolSpec('browser_read_pages', 'Read pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=('web',)), read)
    job = crons.add_cron('Noticias', '* * * * *', 'Avisa solo si hay algo nuevo.', enabled=False, delivery_channel='telegram',
                         delivery_target='2222', artifact_delivery_options={
                             'alert_delivery_mode': 'verified_matches_only', **({'research_model_calls': limit} if limit else {})})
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
            goals = [{'id': 'new', 'kind': 'fact', 'description': 'Noticias nuevas'}]
            if self.rounds == 1:
                return tool_response('request_tool_scope', {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                                                            'research_effort': 'standard', 'required_outcomes': goals})
            if self.rounds == 2:
                return tool_response('browser_read_pages', {'urls': [PAGE]})
            if self.rounds == 3 and case == 'proven':
                shown = json.dumps(kwargs.get('messages'), ensure_ascii=False, default=str)
                ref = re.search(r'E[0-9a-f]{16}', shown[shown.index(NEWS):])[0]
                return tool_response('request_tool_scope', {
                    'capabilities': ['web'], 'tool_names': ['browser_read_pages'], 'research_effort': 'standard', 'outcome_updates': [{
                        'id': 'new', 'status': 'verified', 'evidence': [{'evidence_ref': ref, 'quote': NEWS}]}]})
            return {'stop_reason': 'end_turn', 'content': []}

    client = Model()
    result = run_scheduled(job, client, runtime, registry, send)
    status = tracker_statuses(runtime.checkpoint_path, [job])[job.id]
    # No second model rewrites what the job left empty.
    assert client.rounds <= 8, client.rounds
    assert len(prompts) == 1 and END in prompts[0], result
    assert status['last_outcome'] == outcome, (status, result)
    if case == 'proven':
        assert len(deliveries) == 1 and 'Noticias nuevas' in deliveries[0]['text'] and PAGE in deliveries[0]['text']
        assert NEWS not in deliveries[0]['text']
        assert 'couldn’t finish' not in deliveries[0]['text']
    else:
        assert deliveries == [] and result['cron_delivery_status'] == 'silent'
        assert status['last_issue'] == (None if outcome == 'no_match' else 'empty_answer')
