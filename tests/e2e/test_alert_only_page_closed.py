"""A job whose only page doesn't open tries it twice, closes its goal and says which website it was. It never ends as "nothing new"."""
import json
import os
import re

import pytest
from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')

PAGE = 'https://www.termine.example/liste'


@pytest.mark.parametrize('way', ['program', 'tool'])
@pytest.mark.parametrize('case', ['slow_twice', 'gone'])
def test_the_only_page_stays_closed(tmp_path, monkeypatch, way, case):
    from nullion import crons
    from nullion.plugins.browser_plugin.browser_reads import reusable_text_pages
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on' if way == 'program' else 'off')
    deliveries, send = telegram_boundary(monkeypatch)
    registry, opened = ToolRegistry(filesystem_allowed_roots=(tmp_path,)), []

    def read(invocation):
        opened.append(invocation.invocation_id)
        failure = {'failure_reason': 'source_timeout'} if case == 'slow_twice' else {
            'failure_reason': 'source_error', 'failure_scope': 'source', 'status_code': 404}
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'failed', {
            'result_kind': 'browser_page_collection', 'items': [], 'details': [], 'documents': [],
            'failure_reason': failure['failure_reason'],
            'pages': [{'status': 'failed', 'requested_url': PAGE, 'read_kind': 'text', **failure}]},
            'The requested pages could not be read')

    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        capability_tags=('web',), independent_batch=('pages', 'independent_pages'), same_request_read_cache=True,
        read_batch_reuse=lambda invocation, receipts: reusable_text_pages(None, invocation, receipts), input_schema={
            'type': 'object', 'required': ['pages'], 'properties': {
                'pages': {'type': 'array', 'items': {'type': 'object'}}, 'independent_pages': {'type': 'boolean'}}}), read)
    job = crons.add_cron('Termine', '* * * * *', f'Nenne nur neue Termine von {PAGE} mit Link.', enabled=False,
                         delivery_channel='telegram', delivery_target='2222',
                         artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})

    class Model:
        rounds, log, refusals, accepted = 0, [], 0, False

        def create(self, **options):
            if str(options.get('system', '')).startswith('Classify delivery'):
                # Even a decision that sees no problem can't turn a closed page into "nothing new".
                return text_response(json.dumps({'decision': 'silent', 'reason': 'no_verified_match'}))
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            self.rounds += 1
            messages, tools = json.dumps(options['messages'], ensure_ascii=False), [tool['name'] for tool in options.get('tools') or ()]
            self.refusals += 'Try this page once more' in messages
            self.accepted = self.accepted or re.search(r'status\W+blocked\b', messages.rpartition('request_outcomes')[2]) is not None
            self.log = [*self.log, (self.rounds, tools, messages[-700:])]
            assert self.rounds < 12, self.log
            pages = {'pages': [{'url': PAGE}]}
            if self.rounds == 1:
                reply = tool_response('request_tool_scope', {
                    'capabilities': ['web'], 'tool_names': ['browser_read_pages'], 'research_effort': 'focused',
                    'required_outcomes': [{'id': 'new', 'kind': 'fact', 'description': 'Neue Termine mit Link'}]})
            elif not tools or self.accepted:
                return text_response('Die Seite war nicht erreichbar.')
            elif not opened or self.refusals == 1 and len(opened) == 1:
                reply = (tool_response('browser_read_pages', pages) if way == 'tool' else tool_response('code_mode', {
                    'tool_names': ['browser_read_pages'], 'code': f"call_tool('browser_read_pages', {pages!r})['status']"}))
            else:
                block = {'outcome_updates': [{'id': 'new', 'status': 'blocked', 'evidence': [
                    {'invocation_id': opened[0], 'json_pointer': '/pages/0/requested_url', 'value': PAGE}]}]}
                reply = (tool_response('present_research_answer', {'answer': 'Die Seite war nicht erreichbar.', **block})
                         if 'present_research_answer' in tools else tool_response('request_tool_scope', {
                             'capabilities': [], **block}))
            for part in reply['content']:
                if 'id' in part:
                    part['id'] += str(self.rounds)
            return reply

    model = Model()
    result = run_scheduled(job, model, runtime, registry, send)
    assert len(opened) == (2 if case == 'slow_twice' else 1), model.log
    assert result['cron_alert_delivery_reason'] == 'insufficient_evidence' and result['cron_report_failed'], (result, model.log)
    assert result['cron_unread_sites'] == ('termine.example',), (result, model.log)
    assert all('termine.example' in row['text'] for row in deliveries)
