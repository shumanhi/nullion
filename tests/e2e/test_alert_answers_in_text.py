"""An alert job reads its page, uses up its steps and then answers in plain text. The finding must not be lost."""
import json
import os
import re

import pytest
from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')

PAGE = 'https://termine.example/liste'
EVENT = 'Konferenz Nord, 22. Januar 2027'
OTHER = 'https://termine.example/presse'
LINK = 'https://termine.example/liste/2252'


@pytest.mark.parametrize('case', ['submits_then', 'older_page', 'stays_in_text', 'nothing_new', 'forgets_the_goal', 'never_names_it'])
def test_a_finding_in_plain_text_is_asked_for_once_more(tmp_path, monkeypatch, case):
    from nullion import crons
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))
    links = [{'url': f'https://termine.example/bereich/{n}', 'text': f'Bereich {n}'} for n in range(90)]

    def read(invocation):
        if invocation.arguments['pages'][0]['url'] != PAGE:
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'result_kind': 'browser_page_collection', 'items': [], 'details': [],
                'documents': [{'url': OTHER, 'document_title': 'Presse', 'truncated': False, 'text': 'Presse\n' * 900, 'links': links}],
                'pages': [{'status': 'completed', 'requested_url': OTHER, 'page_url': OTHER, 'read_kind': 'text'}]})
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'items': [], 'details': [],
            'documents': [{'url': PAGE, 'document_title': 'Termine', 'truncated': False, 'text': 'Menü\n' * 200 + EVENT + '\n' + 'Impressum\n' * 200,
                           'links': [*links, {'url': LINK, 'text': 'Konferenz Nord'}]}],
            'pages': [{'status': 'completed', 'requested_url': PAGE, 'page_url': PAGE, 'read_kind': 'text'}]})

    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        capability_tags=('web',), independent_batch=('pages', 'independent_pages'), input_schema={
            'type': 'object', 'required': ['pages'], 'properties': {
                'pages': {'type': 'array', 'items': {'type': 'object'}}, 'independent_pages': {'type': 'boolean'}}}), read)
    job = crons.add_cron('Termine', '* * * * *', f'Nenne nur neue Termine von {PAGE} mit Link.', enabled=False,
                         delivery_channel='telegram', delivery_target='2222',
                         artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})

    class Model:
        rounds, shown_after_reading, last_steps = 0, '', []

        def create(self, **options):
            if str(options.get('system', '')).startswith('Classify delivery'):
                proven = LINK in str(options['messages'])
                return text_response(json.dumps({'decision': 'send', 'reason': 'verified_match'} if proven and case in {'submits_then', 'older_page', 'forgets_the_goal'}
                                                else {'decision': 'silent', 'reason': 'no_verified_match' if case == 'nothing_new'
                                                      else 'insufficient_evidence'}))
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            self.rounds += 1
            assert self.rounds < 16, 'The job never ended'
            messages = json.dumps(options['messages'], ensure_ascii=False)
            tools = [tool['name'] for tool in options.get('tools') or ()]
            if form := next((tool['input_schema'] for tool in options.get('tools') or () if tool['name'] == 'present_research_answer'), None):
                assert form['properties']['outcome_updates']['minItems'] == 1 and 'outcome_updates' in form['required']
            if self.rounds == 1:
                reply = tool_response('request_tool_scope', {
                    'capabilities': ['web'], 'tool_names': ['browser_read_pages'], 'research_effort': 'focused',
                    'required_outcomes': [{'id': 'new', 'kind': 'fact', 'description': 'Neue Termine mit Link'}]})
            elif self.rounds == 2:
                reply = tool_response('code_mode', {'tool_names': ['browser_read_pages'],
                    'code': f"call_tool('browser_read_pages', {{'pages': [{{'url': {PAGE!r}}}]}})['status']"})
            elif self.rounds == 3 and case == 'older_page':
                reply = tool_response('code_mode', {'tool_names': ['browser_read_pages'],
                    'code': f"call_tool('browser_read_pages', {{'pages': [{{'url': {OTHER!r}}}]}})['status']"})
            elif not tools:
                return text_response(f'{EVENT} {LINK}')  # The wording step of every alert.
            elif 'code_mode' in tools:
                self.shown_after_reading = self.shown_after_reading or messages
                reply = tool_response('code_mode', {'tool_names': [], 'code': f"'{self.rounds}'"})
            else:
                self.last_steps = [*self.last_steps, (tools, messages, str(options.get('system')))]
                if case == 'stays_in_text' or len(self.last_steps) == 1:
                    return text_response(f'{EVENT} {LINK}')
                if case == 'never_names_it' or case == 'forgets_the_goal' and len(self.last_steps) == 2:
                    # The new item stands in the answer, but it closes no goal.
                    reply = tool_response('present_research_answer', {'answer': f'{EVENT} {LINK}', 'outcome_updates': []})
                    reply['content'][-1]['id'] += str(self.rounds)
                    return reply
                proof = re.search(r'proof: evidence_ref (E[0-9a-f]{16}), invocation_id \S+, json_pointer /documents/0/text', messages)
                reply = tool_response('present_research_answer', {
                    'answer': f'{EVENT} {LINK}', 'outcome_updates': [{
                        'id': 'new', 'status': 'verified', **({'nothing_new': True} if case == 'nothing_new' else {}),
                        'evidence': [{'evidence_ref': proof[1], 'quote': EVENT}]}]})
            for block in reply['content']:
                if 'id' in block:
                    block['id'] += str(self.rounds)
            return reply

    model = Model()
    result = run_scheduled(job, model, runtime, registry, send)
    # The link stands behind the 90 links of the menu, and the job sees it at once.
    assert LINK in model.shown_after_reading
    # One more request after the text and one after an answer without a goal. Then it ends. Each sees the page.
    assert len(model.last_steps) == (3 if case in {'forgets_the_goal', 'never_names_it'} else 2), model.last_steps
    assert all(tools == ['present_research_answer'] and LINK in messages for tools, messages, _ in model.last_steps)
    assert 'plain text' in model.last_steps[1][2] and 'plain text' not in model.last_steps[0][2]
    if case in {'submits_then', 'older_page', 'forgets_the_goal'}:
        assert len(deliveries) == 1 and EVENT in deliveries[0]['text'] and LINK in deliveries[0]['text'], result
    else:
        assert deliveries == []
        assert result['cron_alert_delivery_reason'] == ('no_verified_match' if case == 'nothing_new' else 'insufficient_evidence')
