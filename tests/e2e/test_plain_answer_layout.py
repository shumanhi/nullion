"""A plain answer from pages has one headline, and the options below it can be chosen by number."""
from dataclasses import dataclass
from datetime import UTC, datetime
import json
import os

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')

HOME = 'https://tee.test/'
OPTIONS = ['Nur mit Sitzplätzen', 'お持ち帰りだけ']


def test_a_partly_open_answer_offers_the_same_menu(tmp_path, monkeypatch):
    test_a_plain_answer_has_one_headline_and_options_by_number(tmp_path, monkeypatch, True, False, partial=True)


@pytest.mark.parametrize(('offered', 'tracked'), [(True, False), (False, False), (True, True)])
def test_a_plain_answer_has_one_headline_and_options_by_number(tmp_path, monkeypatch, offered, tracked, partial=False):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.live_tracking_tools import tracking_mode_clarification
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_KEY_STORAGE', 'local')
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule('read', GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))
    document = {'url': HOME, 'document_title': 'Teeläden', 'text': 'Perle, Lindenstraße 5\nKugel, Marktplatz 2', 'links': [{'url': HOME + 'perle', 'text': 'Perle'}],
                'capture_id': 'home'}

    def read(invocation):
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'documents': [document], 'completed_pages': 1, 'requested_pages': 1,
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': HOME, 'requested_url': HOME}]})

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=('web',), independent_batch=('pages', 'independent_pages'), input_schema=page_read_batch_schema()), read)
    requests, decisions = [], []
    # A writer that misses a part asks for the linked page before it writes. A written answer reads nothing again.
    answered = 3 if partial else 2

    @dataclass
    class Model:
        model: str = 'saved'
        reasoning_effort: str = 'medium'

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                # A reply by number works from the page that was read.
                decisions.append(len(requests))
                return text('{"capabilities":[],"confidence":1' + (',"evidence_policy":"retained"' if len(requests) >= answered else '') + '}')
            if not options.get('tools'):
                return text('[]')
            requests.append(options)
            if len(requests) == 1:
                return call('request_tool_scope', {**({'tracking_mode': 'clarify', 'tracked_fact_id': 'shops'} if tracked else {}), 'capabilities': ['browser'], 'evidence_policy': 'fresh',
                    'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                    'initial_public_pages': [HOME], 'required_outcomes': [
                        {'id': 'shops', 'kind': 'fact', 'description': 'Teeläden', 'required': True}]})
            if len(requests) <= answered:
                form, = (tool for tool in options['tools'] if tool['name'] == 'present_research_answer')
                # The question how to track needs an answer first, so nobody asks for a second menu.
                assert ('next_steps' in form['input_schema']['required']) is not tracked
                if partial and len(requests) == 2:
                    assert 'open_first' in form['input_schema']['properties']
                    return call('present_research_answer', {'open_first': ['P1-1'], 'answer': '', 'outcomes': [
                        {'id': 'shops', 'complete': False, 'evidence': [], 'still_open': 'Öffnungszeiten'}]})
                return call('present_research_answer', {
                    'headline': 'Teeläden nahe der Lindenstraße',
                    'answer': '**🧋 Teeläden nahe der Lindenstraße**\n\n1. **[Perle](P1-1)**, Lindenstraße 5 [P1]\n2. **Kugel**, Marktplatz 2 [P1]' + ('\n\nDie Öffnungszeiten stehen dort nicht.' if partial else ''),
                    'outcomes': [{'id': 'shops', 'complete': not partial, 'evidence': [{'page': 'P1', 'quote': 'Perle, Lindenstraße 5'}],
                                  **({'still_open': 'Die Öffnungszeiten stehen dort nicht.'} if partial else {})}],
                    **({'next_steps': {'question': 'Was passt besser?', 'options': OPTIONS}} if offered and not tracked else {})})
            return text('Perle hat Sitzplätze.\n\nWas noch?\n\n1. Preise vergleichen\n2. Den Weg zeigen')

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        def ask(words):
            return client.post('/api/chat', json={'conversation_id': 'web:operator:tee', 'text': words}).json()['text']

        reply = ask('Teeläden in der Nähe?')
        assert len(requests) == answered and reply.count('Teeläden nahe') == 1 and 'Perle' in reply and 'Marktplatz 2' in reply, reply
        # The name is the link, and one sentence below the answer tells what nobody opened.
        assert f'[Perle]({HOME}perle)' in reply and 'not opened' not in reply, reply
        assert reply.count(f'I haven’t opened this page: Perle.') == 1, reply
        turn = runtime.store.list_recent_conversation_events('web:operator:tee', event_type='conversation.chat_turn', limit=1)[-1]
        if tracked:
            # The question that Nullion needs answered comes before optional suggestions.
            choices = [row['label'] for row in tracking_mode_clarification()['recovery_options']]
            assert list(turn['numbered_choices']) == choices and 'Was passt besser?' not in reply and f'1. {choices[0]}' in reply, reply
            assert reply.count('1. ') == 1, reply
            return
        assert list(turn.get('numbered_choices') or ()) == (OPTIONS if offered else []), turn
        if offered:
            # Only the options are numbered, so a number means one of them.
            assert reply.count('1. ') == 1 and reply.endswith(f'Was passt besser?\n\n1. {OPTIONS[0]}\n2. {OPTIONS[1]}'), reply
            ask('2')
            assert OPTIONS[1] in json.dumps(requests[answered]['messages'], ensure_ascii=False, default=str)
            # A reply from the earlier page has no form. Its instructions ask for the menu, and its numbers work too.
            assert 'end it with one short question and two to four distinct options' in str(requests[answered]['system'])
            turn = runtime.store.list_recent_conversation_events('web:operator:tee', event_type='conversation.chat_turn', limit=1)[-1]
            assert list(turn['numbered_choices']) == ['Preise vergleichen', 'Den Weg zeigen'], turn
            seen = len(requests)
            ask('1')
            assert 'numbered-option selection 1:\\nPreise vergleichen' in json.dumps(requests[seen]['messages'], ensure_ascii=False, default=str)
            # After an answer from pages nobody asks for the scope first, and the menu is still asked for.
            assert not [at for at in decisions if at >= answered], decisions
        else:
            assert f'1. **[Perle]({HOME}perle)**' in reply and reply.endswith('this page: Perle.'), reply
