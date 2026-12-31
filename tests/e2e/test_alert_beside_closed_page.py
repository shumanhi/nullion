"""An alert job proves two goals and calls a third one "nothing new" although a page stayed closed. Its written answer goes out."""
import json
import os
import re

import pytest
from tests.e2e.test_scheduled_report_completion import run_scheduled, setup_runtime, telegram_boundary, text_response, tool_response
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Container E2E')

FERRY, HARBOR, CLOSED = 'https://faehre.example/aktuell', 'https://hafen.example/meldungen', 'https://zoll.example/liste'
NEWS = {FERRY: 'Ab dem 4. Januar fährt die Fähre täglich.', HARBOR: 'Der Hafen nimmt am 6. Januar den Betrieb auf.'}
WRITTEN = {FERRY: 'Die Fähre fährt bald jeden Tag.', HARBOR: 'Der Hafen öffnet wieder.'}
MENU = 'JETZT SPENDEN | Foto: Agentur'
GOALS = {'ferry': 'Neues zur Fähre', 'harbor': 'Neues zum Hafen', 'customs': 'Neue Zollregeln'}
CLOSING = 'Die Prüfung ist abgeschlossen.'
LIST = 'Zollregel 7 gilt seit 2019.'
ANSWER = '\n\n'.join(f'{text} {url}' for url, text in WRITTEN.items())


@pytest.mark.parametrize('case', ['written', 'wrong_proof_twice', 'ends_with_a_closing_sentence'])
def test_the_message_is_never_the_text_of_a_page(tmp_path, monkeypatch, case):
    from nullion import crons
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    runtime = setup_runtime(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'on')
    deliveries, send = telegram_boundary(monkeypatch)
    registry = ToolRegistry(filesystem_allowed_roots=(tmp_path,))

    def read(invocation):
        if [page['url'] for page in invocation.arguments['pages']] == [CLOSED]:  # The second try works.
            return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
                'result_kind': 'browser_page_collection', 'items': [], 'details': [],
                'documents': [{'url': CLOSED, 'document_title': 'Liste', 'truncated': False, 'text': f'{MENU}\n{LIST}\n{MENU}'}],
                'pages': [{'status': 'completed', 'requested_url': CLOSED, 'page_url': CLOSED, 'read_kind': 'text'}]})
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'items': [], 'details': [],
            'documents': [{'url': url, 'document_title': f'Meldungen {number}', 'truncated': False, 'text': f'{MENU}\n{text}\n{MENU}'}
                          for number, (url, text) in enumerate(NEWS.items(), 1)],
            'pages': [*({'status': 'completed', 'requested_url': url, 'page_url': url, 'read_kind': 'text'} for url in NEWS),
                      {'status': 'failed', 'requested_url': CLOSED, 'read_kind': 'text', 'failure_reason': 'source_error'}]})

    registry.register(ToolSpec('browser_read_pages', 'Read public pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
        capability_tags=('web',), independent_batch=('pages', 'independent_pages'), input_schema={
            'type': 'object', 'required': ['pages'], 'properties': {
                'pages': {'type': 'array', 'items': {'type': 'object'}}, 'independent_pages': {'type': 'boolean'}}}), read)
    job = crons.add_cron('Hafen', '* * * * *', 'Melde nur Neues zu Fähre, Hafen und Zoll.', enabled=False,
                         delivery_channel='telegram', delivery_target='2222',
                         artifact_delivery_options={'alert_delivery_mode': 'verified_matches_only'})

    class Model:
        rounds, submissions, reread, closed = 0, 0, False, False

        def quoted(self, line, messages):
            """The reference that the source index gives this line of a page."""
            found = re.search(re.escape(line) + r'\\*"\s*,\s*\\*"evidence_ref\\*"\s*:\s*\\*"(E[0-9a-f]{16})', messages)
            return found and found[1]

        def create(self, **options):
            if str(options.get('system', '')).startswith('Classify delivery'):
                return text_response('{"decision":"send","reason":"verified_match"}')
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            self.rounds += 1
            assert self.rounds < 16, 'The job never ended'
            messages = json.dumps(options['messages'], ensure_ascii=False)
            tools = [tool['name'] for tool in options.get('tools') or ()]
            if self.rounds == 1:
                reply = tool_response('request_tool_scope', {
                    'capabilities': ['web'], 'tool_names': ['browser_read_pages'], 'research_effort': 'focused',
                    'required_outcomes': [{'id': key, 'kind': 'fact', 'description': text} for key, text in GOALS.items()]})
            elif self.rounds == 2:
                pages = [{'url': url} for url in (*NEWS, CLOSED)]
                reply = tool_response('code_mode', {'tool_names': ['browser_read_pages'],
                                                    'code': f"call_tool('browser_read_pages', {{'pages': {pages!r}}})['status']"})
            elif not tools:  # The wording step of every alert only has what the run handed over.
                return text_response(ANSWER if WRITTEN[FERRY] in messages else 'The written answer was lost.')
            elif case == 'ends_with_a_closing_sentence' and self.submissions:
                # The answer was sent back for the closed page. The run reads it, closes the last goal and says only that it is done.
                proof = self.quoted(LIST, messages)
                if not self.reread:
                    self.reread = True
                    reply = tool_response('code_mode', {'tool_names': ['browser_read_pages'],
                        'code': f"call_tool('browser_read_pages', {{'pages': [{{'url': {CLOSED!r}}}]}})['status']"})
                elif not self.closed and proof and 'request_tool_scope' in tools:
                    self.closed = True
                    reply = tool_response('request_tool_scope', {'capabilities': [], 'outcome_updates': [
                        {'id': 'customs', 'status': 'verified', 'nothing_new': True, 'evidence': [{'evidence_ref': proof, 'quote': LIST}]}]})
                else:
                    return text_response(CLOSING)
            elif 'code_mode' in tools and not (case == 'ends_with_a_closing_sentence' and 'present_research_answer' in tools):
                reply = tool_response('code_mode', {'tool_names': [], 'code': f"'{self.rounds}'"})
            else:
                self.submissions += 1
                refs = [re.search(rf'proof: evidence_ref (E[0-9a-f]{{16}}), invocation_id \S+, json_pointer /documents/{index}/text',
                                  messages) for index in range(2)]
                refs = [found[1] if found else self.quoted(text, messages) for found, text in zip(refs, NEWS.values())]
                wrong = {'quote': 'Das steht dort nicht.'} if case == 'wrong_proof_twice' else {}
                reply = tool_response('present_research_answer', {'answer': ANSWER, 'outcome_updates': [
                    {'id': 'ferry', 'status': 'verified', 'evidence': [{'evidence_ref': refs[0], 'quote': NEWS[FERRY]}]},
                    {'id': 'harbor', 'status': 'verified', 'evidence': [{'evidence_ref': refs[1], 'quote': NEWS[HARBOR], **wrong}]},
                    {'id': 'customs', 'status': 'verified', 'nothing_new': True,
                     'evidence': [{'evidence_ref': refs[1], 'quote': NEWS[HARBOR]}]}]})
            for block in reply['content']:
                if 'id' in block:
                    block['id'] += str(self.rounds)
            return reply

    model = Model()
    result = run_scheduled(job, model, runtime, registry, send)
    assert len(deliveries) == 1, result
    text = deliveries[0]['text']
    assert MENU not in text and not any(passage in text for passage in NEWS.values()), text
    assert FERRY in text and (GOALS['customs'] in text or model.closed) and text.count('Couldn’t check') == (not model.closed)
    assert CLOSING not in text
    if case != 'wrong_proof_twice':
        # The closed page is no fault in the answer, so nothing is asked for again.
        assert model.submissions == 1
        assert all(line in text for line in WRITTEN.values()) and HARBOR in text and GOALS['ferry'] not in text
    else:
        # What could not be proven is not sent as news. The proven goal stands beside its page.
        assert model.submissions == 2 and GOALS['ferry'] in text and GOALS['harbor'] in text
        assert not any(line in text for line in WRITTEN.values()) and HARBOR not in text
