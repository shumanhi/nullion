"""A pick from a finished web answer starts at once, keeps its meaning and gains no permission."""
from dataclasses import dataclass
from datetime import UTC, datetime
import json
import os
import re
import time

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')

FORM = 'present_research_answer'
SLOW_DECISION = 1.5
PAGES = {'https://tee.test/': 'Perle, Lindenstraße 5\nKugel, Marktplatz 2',
         'https://kino.test/': 'Saal Rot, 19:30\nSaal Blau, 21:00',
         'https://tee.test/perle': 'Perle hat zwölf Sitzplätze',
         'https://tee.test/zeiten': 'Perle öffnet um 9 Uhr',
         'https://bad.test/': 'Nordbad, Eintritt 7 Euro\nSüdbad, Eintritt 5 Euro', 'https://bad.test/mehr': 'Nordbad, Sauna im Keller'}
LINKS = {'https://bad.test/': [{'text': 'Mehr zum Nordbad', 'url': 'https://bad.test/mehr'}]}
MENUS = {'https://tee.test/': ['Nur mit Sitzplätzen', 'お持ち帰りだけ'], 'https://kino.test/': ['Früher am Abend', '字幕つきだけ'],
         'https://bad.test/': ['Nur mit Sauna', '子ども用プール']}
CID = 'web:operator:pick'


@pytest.fixture
def chat(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion import connections
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               register_email_plugin)
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv('NULLION_CODE_MODE', 'off')
    monkeypatch.setenv('NULLION_KEY_STORAGE', 'local')
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule('read', GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, '*', 'fixture', datetime.now(UTC)))

    monkeypatch.setattr(connections, '_CONNECTIONS_PATH', tmp_path / 'connections.json')
    connections.save_connection_registry(connections.ConnectionRegistry(connections=[connections.ProviderConnection(
        connection_id='fixture-mail', workspace_id='workspace_admin', provider_id='fixture_connector_provider',
        display_name='Mail', provider_profile='https://mail.test', permission_mode='write')]))

    class Chat:
        store = runtime.store
        requests, reads, effects, refused, decisions = [], [], [], [], 0
        menu, script, related = True, None, None

        def ask(self, words, **extra):
            started, before = time.monotonic(), len(self.requests)
            response = client.post('/api/chat', json={'conversation_id': CID, 'text': words, **extra})
            assert response.status_code == 200, response.text
            self.elapsed, self.new = time.monotonic() - started, self.requests[before:]
            assert not self.refused, self.refused
            return response.json()

        def first(self, words, page, *, menu=True, still_open=None):
            """One ordinary web question with a finished answer, or one that names what is still open."""
            self.menu = menu

            def script(step, options):
                if step == 0:
                    return call('request_tool_scope', {'capabilities': ['browser'],
                        'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                        'initial_public_pages': [page], 'required_outcomes': [
                            {'id': 'found', 'kind': 'fact', 'description': words, 'required': True},
                            *([{'id': 'hours', 'kind': 'fact', 'description': still_open, 'required': True}]
                              if still_open else [])]})
                rows = PAGES[page].splitlines()
                return call(FORM, {'headline': words, 'answer': f'**{words}**\n\n1. {rows[0]} [P1]\n2. {rows[1]} [P1]'
                    + (f'\n\n{still_open}: steht dort nicht.' if still_open else ''),
                    'outcomes': [{'id': 'found', 'complete': True, 'evidence': [{'page': 'P1', 'quote': rows[0]}]},
                                 *([{'id': 'hours', 'complete': False, 'evidence': [],
                                     'still_open': f'{still_open}: steht dort nicht.'}] if still_open else [])],
                    **({'next_steps': {'question': 'Was passt besser?', 'options': MENUS[page]}} if menu else {})})

            self.script = script
            related, self.related = self.related, {'relationship': 'separate'}
            reply = self.ask(words)
            if not self.new or 'separate request' in reply['text']:
                # Two requests are open, so the chat asks which one is meant. This number answers that question.
                reply = self.ask('2')
            self.related = related
            turn = self.last()
            assert turn.get('response_fulfilled') is (not still_open), (reply['text'], len(self.new), turn.get('user_message'))
            return turn

        def last(self):
            return self.store.list_recent_conversation_events(CID, event_type='conversation.chat_turn', limit=1)[-1]

    state = Chat()

    def read(invocation):
        arguments = json.dumps(invocation.arguments)
        urls = [url for url in PAGES if f'"{url}"' in arguments]
        state.reads.append(urls)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {
            'result_kind': 'browser_page_collection', 'completed_pages': len(urls), 'requested_pages': len(urls),
            'documents': [{'url': url, 'document_title': url, 'text': PAGES[url], 'links': LINKS.get(url, []), 'capture_id': url} for url in urls],
            'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url, 'requested_url': url} for url in urls]})

    def act(invocation):
        state.effects.append(invocation.tool_name)
        return ToolResult(invocation.invocation_id, invocation.tool_name, 'completed', {'done': True})

    registry = ToolRegistry()
    registry.register(ToolSpec('browser_read_pages', 'Pages', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=('web',), independent_batch=('pages', 'independent_pages'), input_schema=page_read_batch_schema()), read)
    from nullion.workspace_storage import workspace_file_roots_for_principal

    monkeypatch.setenv('NULLION_WORKSPACE_STORAGE_ROOT', str(tmp_path / 'workspaces'))
    state.note = workspace_file_roots_for_principal(CID)[0] / 'boote.txt'
    registry.register(ToolSpec('file_read', 'Notes', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        input_schema={'type': 'object', 'properties': {'path': {'type': 'string'}}}),
        lambda invocation: ToolResult(invocation.invocation_id, 'file_read', 'completed', {
            'path': str(state.note), 'content': state.note.read_text()}))
    register_email_plugin(registry, email_searcher=lambda *row: [],
                          email_sender=lambda *row: state.effects.append('email_send') or {'message_id': 'sent', 'status': 'sent'})
    for name, tag, effect in (('create_cron', 'scheduler_mutate', ToolSideEffectClass.WRITE),
                              ('delete_cron', 'scheduler_mutate', ToolSideEffectClass.WRITE),
                              ('browser_run_task', 'browser', ToolSideEffectClass.EXTERNAL_WRITE)):
        registry.register(ToolSpec(name, 'Changes something', ToolRiskLevel.HIGH, effect, True, 3,
            capability_tags=(tag,), input_schema={'type': 'object'}), act)

    runtime.active_tool_registry = registry

    @dataclass
    class Model:
        model: str = 'saved'
        reasoning_effort: str = 'medium'

        def create(self, **options):
            if 'keys relationship, effect' in str(options.get('system', '')) and state.related:
                return {'content': [{'type': 'tool_use', 'name': options['tools'][0]['name'], 'input': {
                    'confidence': 0.9, 'effect': 'continue', **state.related}}]}
            if is_tool_scope_request(options):
                # The dependency that used to stand in front of every pick.
                state.decisions += 1
                time.sleep(SLOW_DECISION)
                return text('{"capabilities":[],"confidence":1,"evidence_policy":"retained"}')
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if not options.get('tools'):
                return text('[]')
            state.requests.append(options)
            step = getattr(self, 'step', 0)
            reply = state.script(len(state.requests) - state.start - 1, options)
            for row in reply['content']:
                if row.get('name') == 'request_tool_scope':
                    # A model can only send what the offered form allows.
                    form, = (tool for tool in options['tools'] if tool['name'] == 'request_tool_scope')
                    allowed = form['input_schema']['properties']
                    wrong = set(row['input']) - set(allowed)
                    if wrong or row['input'].get('evidence_policy') not in (
                            None, *allowed.get('evidence_policy', {}).get('enum', ())):
                        state.refused.append(row['input'])
            return reply

    original = state.ask

    def ask(words, **extra):
        state.start = len(state.requests)
        return original(words, **extra)

    state.ask = ask
    # A test with a real browser serves the same chat a second time.
    state.make_app = lambda: create_app(runtime, AgentOrchestrator(model_client=Model()), registry)
    with TestClient(state.make_app()) as client:
        yield state


def seen(request):
    return json.dumps(request['messages'], ensure_ascii=False, default=str)


def names(request):
    return {tool['name'] for tool in request['tools']}


@pytest.mark.parametrize('menu', [True, False], ids=['menu', 'list'])
def test_a_pick_answers_from_the_earlier_page_without_a_separate_decision(chat, menu):
    chat.first('Teeläden', 'https://tee.test/', menu=menu)
    chat.script = lambda step, options: text('Kugel, ohne neue Seite.\n\nWas noch?\n\n1. Preise\n2. Wege')
    samples = []
    for number in ('2', '1', '2'):
        reply = chat.ask(number)
        samples.append(chat.elapsed)
        assert 'Kugel' in reply['text'], reply
        assert len(chat.new) == 1 and 'Marktplatz 2' in seen(chat.new[0])
        assert 'Structured prior tool output names' not in seen(chat.new[0])
        assert 'end it with one short question and two to four distinct options' in str(chat.new[0]['system'])
        if number == '2' and len(samples) == 1:
            assert (MENUS['https://tee.test/'][1] if menu else 'Kugel, Marktplatz 2') in seen(chat.new[0])
    assert chat.decisions == 0 and len(chat.reads) == 1
    assert sum(samples) / len(samples) < SLOW_DECISION, samples


def test_a_pick_plans_a_new_page_in_its_first_step_and_gets_the_answer_form(chat):
    chat.first('Teeläden', 'https://tee.test/')

    def script(step, options):
        if step == 0:
            assert 'browser_read_pages' not in names(options)
            return call('request_tool_scope', {'capabilities': ['browser'],
                'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                'initial_public_pages': ['https://tee.test/perle'], 'required_outcomes': [
                    {'id': 'seats', 'kind': 'fact', 'description': 'Sitzplätze', 'required': True}]})
        # The form with page marks and the menu, as for a first question. Only the new page counts as read now.
        form, = (tool for tool in options['tools'] if tool['name'] == FORM)
        assert 'next_steps' in form['input_schema']['required']
        return call(FORM, {'headline': 'Perle', 'answer': 'Perle hat zwölf Sitzplätze. [P1]', 'outcomes': [
            {'id': 'seats', 'complete': True, 'evidence': [{'page': 'P1', 'quote': 'Perle hat zwölf Sitzplätze'}]}],
            'next_steps': {'question': 'Was noch?', 'options': ['Preise', 'Wege']}})

    chat.script = script
    assert 'zwölf Sitzplätze' in chat.ask('1')['text']
    assert chat.decisions == 0 and chat.reads[-1] == ['https://tee.test/perle']
    assert chat.last()['response_fulfilled'] is True and chat.last()['numbered_choices'] == ['Preise', 'Wege']


@pytest.mark.parametrize('between', ['words', 'mixed', 'retained'])
def test_after_a_plan_for_new_pages_a_pick_goes_on_like_a_first_question(chat, between):
    """A second attempt, or asking for the earlier pages again, keeps the plan, its tools and its answer form."""
    def run(words):
        steps = []

        def script(step, options):
            steps.append([(tool['name'], sorted(tool['input_schema'].get('properties') or ())) for tool in options['tools']
                          if tool['name'] in {'browser_read_pages', 'browser_run_task', FORM}])
            plan = {'capabilities': ['browser'], 'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages']}
            if step == 0:
                return call('request_tool_scope', {**plan, 'required_outcomes': [
                    {'id': 'seats', 'kind': 'fact', 'description': 'Sitzplätze', 'required': True}]})
            if step == 1:
                again = between != 'words' and words == '1'
                return (call('request_tool_scope', {'capabilities': [], 'evidence_policy': between}) if again
                        else text('Ich sehe gleich nach.'))
            if step == 2:
                # A plan that reaches the web starts its lookups once. After it, the reading tool itself opens pages.
                return call('browser_read_pages', {'pages': [{'url': 'https://tee.test/perle', 'read_kind': 'text'}]})
            return text('Perle hat zwölf Sitzplätze.')

        chat.script = script
        chat.ask(words)
        assert chat.reads[-1] == ['https://tee.test/perle'], steps
        return steps[1:4]

    expected = run('Wie viele Sitzplätze hat Perle?')
    chat.related = {'relationship': 'separate'}
    chat.first('Teeläden', 'https://tee.test/')
    steps = run('1')
    # A pick can already cite its earlier page, so it may have the form sooner. The last step has the same one.
    assert [[row for row in step if row[0] != FORM] for step in steps] == [
        [row for row in step if row[0] != FORM] for step in expected]
    assert steps[-1] == expected[-1] and any(name == FORM for name, _ in expected[-1])
    assert chat.effects == [] and chat.decisions == 0


@pytest.mark.parametrize('tool, capability', [
    ('email_send', 'connector'), ('create_cron', 'scheduler_mutate'), ('delete_cron', 'scheduler_mutate'),
    ('browser_run_task', 'browser')])
def test_a_pick_that_acts_asks_for_its_tool_and_waits_for_the_yes(chat, tool, capability):
    chat.first('Teeläden', 'https://tee.test/')

    def script(step, options):
        if step == 0:
            assert tool not in names(options)
            return call('request_tool_scope', {'capabilities': [capability], 'tool_names': [tool], 'required_tool_names': [tool],
                # An account is opened only for words of the person, here the option behind the number.
                **({'connector_app_ids': ['google-mail'], 'source_user_requested': True,
                    'source_evidence': MENUS['https://tee.test/'][0]} if capability == 'connector' else {}),
                **({'scheduler_action': 'mutate'} if capability == 'scheduler_mutate' else {})})
        if tool in names(options):
            return call(tool, {'to': ['ana@example.test'], 'subject': 'Tee', 'body': 'Hallo'} if tool == 'email_send' else {})
        return text('Nicht erledigt.')

    chat.script = script
    chat.ask('1')
    assert any(tool in names(request) for request in chat.new), [names(request) for request in chat.new]
    assert chat.effects == [] and chat.decisions == 0
    assert chat.store.list_approval_requests() or tool != 'email_send'


@pytest.mark.parametrize('changed_something', [False, True])
def test_a_number_belongs_to_the_newest_list(chat, changed_something):
    # The same after answers that only read something and after requests that also changed something.
    from nullion.connections import workspace_id_for_principal

    for words, page in (('Teeläden', 'https://tee.test/'), (
            'Welche Filme laufen heute Abend im Kino in der Altstadt, und um wie viel Uhr beginnen sie?', 'https://kino.test/')):
        turn = chat.first(words, page)
        if not changed_something:
            continue
        chat.store.add_conversation_event({**turn, 'event_id': f'acted-{page}', 'workspace_id': workspace_id_for_principal(CID),
            'tool_results': [*turn['tool_results'],
                             {'invocation_id': 'more', 'tool_name': 'create_cron', 'status': 'completed', 'output': {}}]})
    chat.script = lambda step, options: text('Gut.')
    chat.ask('1')
    assert MENUS['https://kino.test/'][0] in seen(chat.new[0]) and 'Saal Blau' in seen(chat.new[0])
    assert chat.decisions == 0


@pytest.mark.parametrize('words', ['1', 'Und was ist damit?'])
def test_an_open_part_stays_required_after_a_partly_finished_answer(chat, words):
    chat.first('Teeläden', 'https://tee.test/', still_open='Öffnungszeiten')

    def script(step, options):
        if step == 0:
            # Its pages and the open part are there. New reading needs a plan that names what is open.
            assert 'Marktplatz 2' in seen(options) and '"hours' in seen(options).replace('\\', '')
            assert 'browser_read_pages' not in names(options) and 'request_tool_scope' in names(options)
            return call('request_tool_scope', {'capabilities': ['browser'],
                'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                'initial_public_pages': ['https://tee.test/perle'], 'required_outcomes': [
                    {'id': 'hours', 'kind': 'fact', 'description': 'Öffnungszeiten', 'required': True}]})
        if FORM in names(options):
            return call(FORM, {'headline': 'Perle', 'answer': 'Perle hat zwölf Sitzplätze. [P1]', 'outcomes': [
                {'id': 'hours', 'complete': False, 'evidence': [], 'still_open': 'Öffnungszeiten: steht dort nicht.'}]})
        return text('Perle hat zwölf Sitzplätze.')

    chat.script, chat.related = script, {'relationship': 'follow_up', 'target_index': 0}
    reply = chat.ask(words)['text']
    assert chat.decisions == 0 and chat.reads[-1] == ['https://tee.test/perle'], (chat.reads, reply)
    # The page does not answer it, so the reply says so and the request is not called finished.
    assert 'Öffnungszeiten' in reply and chat.last()['response_fulfilled'] is False, reply


def test_an_open_part_is_remembered_across_another_question_until_a_page_answers_it(chat):
    chat.first('Teeläden', 'https://tee.test/', still_open='Öffnungszeiten')
    open_part = '"earlier_open_parts": [{"id": "hours"'

    def reading(page, goal, quote):
        def script(step, options):
            if step == 0:
                return call('request_tool_scope', {'capabilities': ['browser'], 'tool_names': ['browser_read_pages'],
                    'required_tool_names': ['browser_read_pages'], 'initial_public_pages': [page], 'required_outcomes': [
                        {'id': goal, 'kind': 'fact', 'description': goal, 'required': True}]})
            return call(FORM, {'headline': 'Perle', 'answer': f'{quote}. [P1]', 'outcomes': [
                {'id': goal, 'complete': True, 'evidence': [{'page': 'P1', 'quote': quote}]}],
                'next_steps': {'question': 'Was noch?', 'options': ['Preise', 'Wege']}})
        return script

    def ask(words, page, goal, quote):
        chat.script, chat.related = reading(page, goal, quote), {'relationship': 'follow_up', 'target_index': 0}
        reply = chat.ask(words)['text']
        assert quote in reply and chat.last()['response_fulfilled'] is True, reply
        return seen(chat.new[0]).replace('\\', '')

    # The next question asks something else and may finish without the open part.
    assert open_part not in ask('Und die Sitzplätze?', 'https://tee.test/perle', 'seats', 'Perle hat zwölf Sitzplätze')
    # It was not answered on the way, so it is still known now.
    assert open_part in ask('Und wann?', 'https://tee.test/zeiten', 'hours', 'Perle öffnet um 9 Uhr')
    # A page answered it.
    assert 'earlier_open_parts' not in ask('Und nochmal die Plätze?', 'https://tee.test/perle', 'seats', 'Perle hat zwölf Sitzplätze')
    assert chat.decisions == 0


@pytest.mark.parametrize('number', [1, 2])
def test_a_number_that_answers_which_request_is_meant_brings_only_that_one(chat, number):
    # Only a "continue" for requests that may have changed something is still asked about here.
    from nullion.connections import workspace_id_for_principal

    for words, page in (('Teeläden', 'https://tee.test/'), (
            'Welche Filme laufen heute Abend im Kino in der Altstadt, und um wie viel Uhr beginnen sie?', 'https://kino.test/')):
        turn = chat.first(words, page)
        chat.store.add_conversation_event({**turn, 'event_id': f'acted-{page}', 'workspace_id': workspace_id_for_principal(CID),
            'tool_results': [*turn['tool_results'],
                             {'invocation_id': 'more', 'tool_name': 'create_cron', 'status': 'completed', 'output': {}}]})
    chat.script = lambda step, options: text('Gut.')
    chat.related = {'relationship': 'ambiguous', 'plausible_target_indexes': [0, 1]}
    question = chat.ask('Und was ist damit?')['text']
    assert not chat.new and '1. ' in question and '2. ' in question, question
    chosen, = (row for row in question.splitlines() if row.startswith(f'{number}. '))
    chat.ask(str(number))
    # The number answers that question, not the menu of an earlier answer. Only that request and its findings come along.
    brought = [part for part in chat.new[0]['messages'] if part['role'] == 'system' and any(
        mark in seen({'messages': [part]}) for mark in ('Historical, timestamped tool outcomes', 'Selected request ancestry'))]
    assert len(brought) == 2
    pages, = {tuple(sorted(set(re.findall(r'https://(tee|kino)\.test/', seen({'messages': [part]}))))) for part in brought}
    assert pages == (('tee',) if 'Teeläden' in chosen else ('kino',)), (chosen, pages)
    assert chat.effects == []


@pytest.mark.parametrize('change', [
    {'needs_input': True}, {'history_state': 'suspended'}, {'pending_request': {'original_request': 'Teeläden', 'tool_names': []}},
    {'extra': 'browser_click'}, {'extra': 'code_mode'}], ids=['question', 'stopped', 'pending', 'click', 'program'])
def test_a_pick_after_other_unfinished_work_starts_at_once_and_changes_nothing(chat, change):
    from nullion.connections import workspace_id_for_principal

    turn = chat.first('Teeläden', 'https://tee.test/', still_open='Öffnungszeiten')
    extra = change.get('extra')
    rows = [*turn['tool_results'], *([{'invocation_id': 'more', 'tool_name': extra, 'status': 'completed', 'output': {}}] if extra else [])]
    chat.store.add_conversation_event({**turn, **{key: value for key, value in change.items() if key != 'extra'},
        'tool_results': rows, 'event_id': 'changed', 'workspace_id': workspace_id_for_principal(CID)})
    chat.script = lambda step, options: text('Gut.')
    chat.ask('1')
    # The answering model decides what the number means. It gets that request, and no tool that sends, plans or deletes.
    assert chat.decisions == 0 and len(chat.new) >= 1
    assert 'Teeläden' in seen(chat.new[0]) and 'request_tool_scope' in names(chat.new[0])
    assert not {'email_send', 'create_cron', 'delete_cron'} & names(chat.new[0])
    assert chat.effects == []


def test_a_pick_after_an_answer_of_unknown_state_starts_at_once(chat):
    """No separate decision stands in front of it, and the timing record shows no wait for one."""
    from nullion.connections import workspace_id_for_principal

    turn = chat.first('Teeläden', 'https://tee.test/')
    chat.store.add_conversation_event({**turn, 'event_id': 'reopened', 'response_fulfilled': None,
                                       'workspace_id': workspace_id_for_principal(CID)})
    chat.script = lambda step, options: text('Gut.')
    chat.ask('1')
    assert chat.decisions == 0 and len(chat.new) >= 1 and chat.elapsed < SLOW_DECISION
    assert 'Teeläden' in seen(chat.new[0]) and chat.effects == []
    marks = [{mark['name']: mark['ms'] for mark in row['marks']} for row in chat.store.list_conversation_events(CID)
             if row.get('event_type') == 'conversation.latency_timing']
    assert marks
    waits = [row['tool_scope_decision_done'] - row['tool_scope_decision_start'] for row in marks
             if 'tool_scope_decision_done' in row]
    assert all(wait < SLOW_DECISION * 1000 for wait in waits), waits


def test_a_plain_question_gets_no_extra_model_call(chat):
    chat.script = lambda step, options: text('42')
    assert '42' in chat.ask('Solo el número 42.')['text']
    assert chat.decisions == 0 and len(chat.new) == 1


@pytest.mark.parametrize('messages, words, opened', [
    (['1'], 'Nur mit Sauna', True), (['1'], 'Eintritt Nordbad', False), (['1 und 2'], 'Nur mit Sauna', True),
    (['1', 'Und am Sonntag?'], 'Nur mit Sauna', True), (['1', 'Und am Sonntag?'], 'Eintritt Nordbad', False)])
def test_after_a_pick_only_what_was_picked_can_cost_another_page(chat, messages, words, opened):
    """The entry price stood in the earlier answer, and nobody asked for it."""
    chat.first('Schwimmbäder', 'https://bad.test/')
    forms = []

    def script(step, options):
        if step == 0:
            return call('request_tool_scope', {'capabilities': ['browser'],
                'tool_names': ['browser_read_pages'], 'required_tool_names': ['browser_read_pages'],
                'initial_public_pages': ['https://bad.test/'], 'required_outcomes': [
                    {'id': 'pool', 'kind': 'fact', 'description': 'Bad mit Sauna', 'required': True}]})
        form, = (tool['input_schema']['properties'] for tool in options['tools'] if tool['name'] == FORM)
        forms.append('open_first' in form)
        if len(forms) == 1:
            link, = set(re.findall(r'(P\d+-\d+) Mehr zum Nordbad', seen(options)))
            return call(FORM, {'pages_answer': 'part_missing', 'asked_words': words, 'open_first': [link], 'answer': '', 'outcomes': []})
        return call(FORM, {'headline': 'Nordbad', 'answer': 'Das Nordbad passt am besten. [P1]', 'outcomes': [
            {'id': 'pool', 'complete': True, 'evidence': [{'page': 'P1', 'quote': 'Nordbad'}]}],
            'next_steps': {'question': 'Was noch?', 'options': ['Preise', 'Wege']}})

    *before, last = messages
    for message in before:
        chat.script = lambda step, options: text('Das Nordbad hat eine Sauna.')
        chat.ask(message)
    chat.script, chat.related = script, {'relationship': 'follow_up', 'target_index': 0}
    assert 'Nordbad' in chat.ask(last)['text']
    assert forms[0] and (['https://bad.test/mehr'] in chat.reads) is opened, (forms, chat.reads)


@pytest.mark.parametrize('menu', [False, True], ids=['row of the list', 'option of the menu'])
def test_a_picked_row_asks_for_more_than_the_row(chat, menu):
    from nullion.chat_operator import PICKED_RESULT_GUIDANCE

    chat.first('Teeläden', 'https://tee.test/', menu=menu)
    chat.script = lambda step, options: text('Gut.')
    chat.ask('2')
    assert (PICKED_RESULT_GUIDANCE.strip() in seen(chat.new[0])) is not menu
    assert chat.effects == []


@pytest.mark.parametrize('changed', [False, True], ids=['same file', 'file changed since'])
def test_a_row_from_an_own_file_is_explained_in_one_step(chat, changed):
    """The text of the last answer comes with the number, so nothing is planned or read again."""
    detail = 'Perle: Nordsteg 14:15, 双眼鏡は無料'
    chat.note.write_text(detail)
    os.utime(chat.note, (time.time() - 60,) * 2)
    chat.script = lambda step, options: [
        call('request_tool_scope', {'capabilities': ['local_files'], 'tool_names': ['file_read'], 'required_tool_names': ['file_read']}),
        call('file_read', {'path': str(chat.note)}), text('**Boote**\n\n1. Perle\n2. Kugel')][step]
    chat.ask('Welche Boote stehen in meiner Notiz?')
    assert chat.last().get('response_fulfilled') is True
    if changed:
        os.utime(chat.note, (time.time() + 60,) * 2)
    chat.script = lambda step, options: text('Ab Nordsteg um 14:15.')
    reply = chat.ask('1')
    assert 'Nordsteg' in reply['text'] and len(chat.new) == 1
    # A changed file is only named, so the model has to read it again.
    offered = 'The linked observation policy is undecided' in seen(chat.new[0])
    assert offered is changed and (detail in seen(chat.new[0])) is not changed
    if not changed:
        assert seen(chat.new[0]).count(detail) == 1 and chat.last().get('response_fulfilled') is True
    assert chat.effects == []
