"""The menu below an answer: asked for in every way to an answer, shown in one place, and never a consent."""

from types import SimpleNamespace as Row

import pytest

from nullion.next_steps import FIELD, GO_ON, NOTHING_NEXT, OPTED_OUT, ask_for_next_steps, menu_below, offer_next_steps, take_next_steps, written_options

MENU = {'question': '¿Qué sigue?', 'options': ['Reservarlo', 'Ver otras horas', 'Crear un recordatorio']}
FACT = {'slot': {'kind': 'fact', 'description': 'Hora libre', 'required': True, 'status': 'pending'}}


def forms():
    """Each of the three answer forms with a draft that it accepts."""
    from nullion.llama_research_writer import prepare_research
    from nullion.page_answer import PageEvidence, prepare_items, prepare_prose
    from nullion.request_outcomes import research_answer_definition

    tool = research_answer_definition(Row(outcomes=FACT))
    options = {'tools': [tool], 'system': 'Rules', 'messages': []}
    listed = {'slot': {**FACT['slot'], 'itemized': {'fields': [], 'count': 1}}}
    return {
        'plain question': (prepare_prose(options, tool, outcomes=FACT, evidence=PageEvidence(()), native={}), {'answer': 'Mié 9:00', 'outcomes': []}),
        'general answer': (prepare_research(options, tool), {'answer': 'Mié 9:00', 'outcome_updates': []}),
        'list': (prepare_items(options, tool, outcomes=listed, evidence=PageEvidence(()), native={}), {'items': []}),
    }


def answered(form, **fields):
    return {'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'c', 'name': form, 'input': fields}]}


@pytest.mark.parametrize('way', ['plain question', 'general answer', 'list'])
def test_every_answer_form_asks_for_the_menu_and_keeps_its_answer(way):
    request, draft = forms()[way]
    form = 'present_research_answer'
    payload = ask_for_next_steps(request.options, form)
    schema = next(tool for tool in payload['tools'] if tool['name'] == form)['input_schema']
    assert FIELD in schema['properties'] and schema['required'].count(FIELD) == 1
    # The form itself knows nothing about the menu, so no way can have its own.
    assert FIELD not in next(tool for tool in request.options['tools'] if tool['name'] == form)['input_schema']['properties']
    response, menu = take_next_steps(answered(form, **draft, **{FIELD: MENU}), form)
    assert menu == MENU and request.decode(response) == request.decode(answered(form, **draft))


def test_a_reply_in_plain_text_is_asked_for_the_menu_in_words():
    payload = ask_for_next_steps({'system': 'Rules', 'messages': []})
    assert payload['system'].startswith('Rules\n') and 'numbered' not in payload['messages'] and 'tools' not in payload


@pytest.mark.parametrize('given,menu,state', [
    ([MENU], MENU, 'submitted'), ([NOTHING_NEXT], NOTHING_NEXT, NOTHING_NEXT), ([OPTED_OUT], OPTED_OUT, OPTED_OUT), ([None], None, 'malformed'),
    ([{'question': '¿Qué?'}], None, 'malformed'), ([{**MENU, 'options': list('abcde')}], None, 'malformed'), ([], None, 'omitted'),
    ([MENU, OPTED_OUT], OPTED_OUT, OPTED_OUT), ([OPTED_OUT, MENU], OPTED_OUT, OPTED_OUT), ([{}, MENU], MENU, 'submitted')])
def test_a_missing_or_broken_menu_never_costs_the_answer(given, menu, state):
    record = {}
    blocks = [{'type': 'tool_use', 'id': str(at), 'name': 'form', 'input': {'answer': 'x', FIELD: value}} for at, value in enumerate(given)]
    response, found = take_next_steps({'content': blocks or [{'type': 'tool_use', 'id': '0', 'name': 'form', 'input': {'answer': 'x'}}]}, 'form', record)
    assert found == menu and record == {'writer_next_steps': state}
    assert all(block['input'] == {'answer': 'x'} for block in response['content'])


@pytest.mark.parametrize('change,wanted', [
    ({}, True), ({'proactive': False}, False), ({'job': True}, False), ({'planning_lookup': True}, False), ({'review_alternatives': True}, False),
    ({'exact': True}, False), ({'form': False}, True), ({'form': False, 'job': True}, False), ({'form': False, 'production': True}, False),
    ({'form': False, 'compact_listing': True}, False), ({'form': False, 'exact': True}, False),
    ({'tracking': True}, False), ({'form': False, 'tracking': True}, False)])
def test_who_is_asked_for_a_menu(change, wanted):
    from nullion.agent_turn import provider

    outcomes = {'a': {'itemized': {'exact_format_excerpt': 'CSV'}} if change.get('exact') else {}}
    turn = Row(state={'tool_flow_context': {'scheduled_task_run': bool(change.get('job'))}}, checkpoint=Row(outcomes=outcomes),
               compact_listing=change.get('compact_listing'),
               registry=Row(turn_tool_scope_decision=Row(tracking_question_deferred=change.get('tracking', False))))
    prepared = Row(turn=turn, prompt=Row(production=change.get('production'), message_only_repair=False))
    attempt = Row(planning_lookup=change.get('planning_lookup', False), review_alternatives=change.get('review_alternatives', False))
    publication = object() if change.get('form', True) else None
    assert provider._wants_next_steps(prepared, attempt, publication, Row(proactive_suggestions=change.get('proactive', True))) is wanted


@pytest.mark.parametrize('waiting', [True, False])
def test_a_question_that_needs_an_answer_comes_before_the_menu(waiting):
    from nullion.tools import ToolResult

    results = [ToolResult('範囲', 'request_tool_scope', 'completed', {'tracking_question_deferred': waiting})]
    reply, options = offer_next_steps('1. 候補', menu_below(MENU, '1. 候補'), results)
    assert options == (() if waiting else tuple(MENU['options']))
    # Only the options are numbered.
    assert reply == '1. 候補' if waiting else reply.count('1. ') == 1


def completion(text='Mié 9:00', *, menu=MENU, registry=None, results=(), flow=None, resumed=False, **fields):
    from nullion.agent_turn.completion import _TurnCompletion

    turn = object.__new__(_TurnCompletion)
    presentation = {'next_steps': menu_below(menu, text), **fields.pop('presentation', {})}
    values = {'final_text': text, 'completion_failure_reply': None, 'native_failure_reply': None, 'research_submission': None,
              'source_selection': None, 'suspended_for_approval': False, 'retain_verified_partial': False, 'research_fallback': False,
              'stopped_with_open_work': False, 'response_fulfilled': None, 'artifact_delivery_required': False, **fields}
    for name, value in values.items():
        setattr(turn, name, value)
    turn.tool_registry = registry
    turn.state = {'response_presentation': presentation, 'tool_results': list(results), 'tool_flow_context': flow or {}, 'research_resume': resumed}
    turn._offer_next_steps()
    return turn


def test_the_menu_stands_last_and_its_numbers_are_saved():
    turn = completion('Mié 9:00\n\nI haven’t opened this page: Tienda.', completion_failure_reply='Mié 9:00\n\nI haven’t opened this page: Tienda.')
    assert turn.final_text.endswith('Tienda.\n\n¿Qué sigue?\n\n1. Reservarlo\n2. Ver otras horas\n3. Crear un recordatorio')
    assert turn.completion_failure_reply == turn.final_text
    assert turn.state['response_presentation'] == {'numbered_choices': tuple(MENU['options'])}


@pytest.mark.parametrize('case', [
    {'menu': None}, {'menu': NOTHING_NEXT}, {'menu': OPTED_OUT}, {'text': ''}, {'suspended_for_approval': True}, {'research_submission': {'x': 1}},
    {'source_selection': {'x': 1}}, {'presentation': {'needs_input': True}},
    {'presentation': {'numbered_choices': ('a', 'b')}}])
def test_no_menu_beside_another_choice_or_without_a_result(case):
    text = case.get('text', 'Mié 9:00')
    turn = completion(**{'text': text, **case})
    assert turn.final_text == text and 'next_steps' not in turn.state['response_presentation']


@pytest.mark.parametrize('case, shown', [
    # The total limit ended the request: this menu alone, whatever the writer or the answer brought.
    ({'stopped_with_open_work': True}, GO_ON), ({'stopped_with_open_work': True, 'menu': None}, GO_ON),
    ({'stopped_with_open_work': True, 'text': 'Hay dos.\n\n¿Cuál?\n\n1. Jay\n2. Leo'}, GO_ON),
    # An unfinished answer from the web: only if there is no other menu, and not after a limit, which has its own rule.
    ({'research_fallback': True, 'response_fulfilled': False, 'menu': None}, GO_ON),
    ({'research_fallback': True, 'response_fulfilled': False}, MENU),
    ({'research_fallback': True, 'response_fulfilled': False, 'menu': None, 'artifact_delivery_required': True}, None),
    ({'research_fallback': True, 'response_fulfilled': False, 'menu': None,
      'presentation': {'partial_research_limit': 'question_limit'}}, None),
    ({'research_fallback': True, 'response_fulfilled': True, 'menu': None}, None), ({'menu': None}, None)])
def test_continue_or_stop_uses_the_same_menu(case, shown):
    turn = completion(**case)
    saved = turn.state['response_presentation']
    assert saved.get('numbered_choices') == (tuple(shown['options']) if shown else None)
    assert ('pending_request' in saved) is (shown is GO_ON)
    if shown is GO_ON:
        assert saved['pending_request']['research_stop_option'] == 2
        assert turn.final_text.endswith('1. Continue with the same requirements\n2. Stop here') and turn.final_text.count('1. ') == 1


@pytest.mark.parametrize('at_the_limit', [True, False])
@pytest.mark.parametrize('tool, flow, output, offered', [
    ('browser_click', None, {}, True), ('pdf_create', None, {}, True), ('notes_read', None, {}, True),
    ('reminder_set', None, {}, False), ('gone_tool', None, {}, False),
    ('browser_click', {'browser_action_confirmed': 'lease'}, {}, False),
    # An earlier message of the same request could have changed something, unless this menu was offered after it.
    ('notes_read', {'selected_request_context': {'turns': [{'turn_id': 'a'}]}}, {}, False),
    ('notes_read', {'selected_request_context': {'turns': [{'turn_id': 'a'}]}, 'pending_request': {'research_stop_option': 2}}, {}, True),
    ('browser_run_task', None, {'continuation': {'reason': 'possibly_submitted', 'failed_source_url': 'https://a.example'}}, False)])
def test_nothing_that_could_happen_twice_is_offered_again(at_the_limit, tool, flow, output, offered):
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    registry = ToolRegistry()
    for name, effect, more in (('browser_click', 'WRITE', {}), ('browser_run_task', 'WRITE', {}), ('reminder_set', 'WRITE', {}),
                               ('notes_read', 'READ', {}), ('pdf_create', 'WRITE', {'produced_artifact_extensions': ('.pdf',)})):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass[effect], False, 2, **more), lambda call: None)
    turn = completion(menu=None, registry=registry, flow=flow, results=[ToolResult('r1', tool, 'completed', output)],
                      **({'stopped_with_open_work': True} if at_the_limit else {'research_fallback': True, 'response_fulfilled': False}))
    assert ('pending_request' in turn.state['response_presentation']) is offered


def test_no_new_start_after_a_card_was_answered():
    turn = completion(menu=None, stopped_with_open_work=True, resumed=True)
    assert 'pending_request' not in turn.state['response_presentation']


def test_the_options_an_answer_ends_with_keep_their_numbers():
    text = 'Hay dos.\n\n¿Cuál?\n\n1. Jay\n2. Leo'
    turn = completion(text)
    assert turn.final_text == text and turn.state['response_presentation'] == {'numbered_choices': ('Jay', 'Leo')}


@pytest.mark.parametrize('failed', [None, 'account check', 'missing schedule'])
def test_a_text_in_place_of_the_answer_gets_no_menu(monkeypatch, failed):
    """The real end of a request, with a step that puts its own words where the answer was."""
    from nullion.agent_turn import completion as module
    from nullion.tools import ToolRegistry

    if failed == 'account check':
        monkeypatch.setattr(module, 'only_failed_source_check', lambda results: True)
    if failed == 'missing schedule':
        monkeypatch.setattr(module, '_scheduler_action_contract_missing', lambda **kwargs: 'create_cron')
        monkeypatch.setattr(module, '_missing_scope_action_final_reply', lambda *args, **kwargs: 'Not scheduled.')
    state = {'tool_registry': ToolRegistry(), 'tool_results': [], 'messages': [], 'user_message': '¿Cuándo?', 'principal_id': 'p',
             'conversation_id': 'c', 'response_presentation': {'next_steps': menu_below(MENU, 'Mié 9:00')}}
    result = module._complete_agent_turn(state, final_text='Mié 9:00', response_fulfilled=None if failed else True)['result']
    assert ('Reservarlo' in result.final_text) is (failed is None) and ('Mié 9:00' in result.final_text) is (failed is None)
    assert ('numbered_choices' in result.response_presentation) is (failed is None) and 'next_steps' not in result.response_presentation


@pytest.mark.parametrize('answer', ['Mié 9:00 [Tienda](https://tienda.test/x)', '| Hora | Precio |\n| --- | --- |\n| 9:00 | 40 |', '- eins\n- zwei',
                                    '```\n9:00\n```', '水曜日の9時に空きがあります。'])
def test_the_menu_stays_with_a_cleaned_answer_and_leaves_with_it(answer):
    from nullion.request_outcomes import name_unopened_pages_once
    from nullion.response_sanitizer import sanitize_user_visible_reply

    cleaned = name_unopened_pages_once(sanitize_user_visible_reply(user_message='x', reply=answer, tool_results=[], source='agent',
                                                                   presentation_metadata={}, defer_action_receipts=True))
    menu = menu_below(MENU, answer)
    assert offer_next_steps(cleaned, menu, [])[1] == offer_next_steps(f'{cleaned}\n\nNota: x.', menu, [])[1] == tuple(MENU['options'])
    for other in ('I couldn’t verify the requested results.', '確認できませんでした。', '', None):
        assert offer_next_steps(other, menu, []) == (other, ())


@pytest.mark.parametrize('text,options', [
    ('Listo.\n\n¿Qué sigue?\n\n1. Ver más\n2. Nada', ('Ver más', 'Nada')), ('完了。\n\n**次は？**\n\n1. 甲\n2. 乙\n', ('甲', '乙')),
    ('تم.\n\nماذا بعد؟\n\n1. أ\n2. ب', ('أ', 'ب')), ('Pasos:\n\n1. Hornear\n2. Servir', ()), ('¿Qué sigue?\n\n1. Ver más\n2. Nada\n\nHasta luego.', ()),
    ('1. Uno\n2. Dos\n\nMás.\n\n¿Qué sigue?\n\n1. Ver más\n2. Nada', ()), ('¿Qué?\n\n1. Solo', ()), ('¿Qué?\n\n2. b\n3. c', ()),
    ('**¿A qué hora empieza?**\n\n1. Sala Roja, 20:00\n2. Sala Azul, 21:00', ()),
    ('### ¿Cómo se reinicia?\n\n1. Apagar\n2. Encender', ()), ('¿Qué?\n\n- a\n- b', ()), ('```\n¿Qué?\n\n1. a\n2. b\n```', ()), ('', ()), (None, ())])
def test_only_a_menu_that_ends_a_plain_reply_has_options(text, options):
    assert written_options(text) == options


def test_a_number_after_a_reply_that_is_only_a_question_is_read_from_its_text():
    from nullion.intent_router import selected_numbered_option_context

    text = '¿Cuál de las dos?\n\n1. Sala Roja\n2. Sala Azul'
    assert completion(text, menu=None).state['response_presentation'] == {} and 'Sala Roja' in selected_numbered_option_context('1', text)


@pytest.mark.parametrize('job', [True, False])
def test_the_menu_of_a_plain_reply_is_saved_with_its_turn(job):
    from nullion.agent_turn import completion as module
    from nullion.tools import ToolRegistry
    from nullion.turn_dispatch_choices import turn_choice_fields

    text = 'Listo.\n\n¿Qué sigue?\n\n1. Ver más\n2. Nada'
    state = {'tool_registry': ToolRegistry(), 'tool_results': [], 'messages': [], 'user_message': 'Hola', 'principal_id': 'p', 'conversation_id': 'c',
             'tool_flow_context': {'scheduled_task_run': job}}
    result = module._complete_agent_turn(state, final_text=text, response_fulfilled=True)['result']
    saved = turn_choice_fields(result.response_presentation, result.final_text)
    assert result.final_text == text and saved == ({} if job else {'numbered_choices': ['Ver más', 'Nada']})


def test_picking_an_option_answers_the_newest_menu_and_confirms_nothing():
    from nullion.turn_dispatch_choices import recorded_choice_label, turn_choice_fields

    turn = completion()
    saved = turn_choice_fields(turn.state['response_presentation'], turn.final_text)
    # The first option is a new message. A confirmation only ever comes from the card of the action itself.
    assert recorded_choice_label(saved, 1) == 'Reservarlo' and 'pending_request' not in saved and 'needs_input' not in saved


def _listed(*rows):
    """Entries as (name, page, labels that are still open)."""
    from types import SimpleNamespace as Row

    return [Row(review=Row(status=Row(unanswered_fields=[{'kind': kind, 'label': label} for kind, label in open_])),
                presentation=Row(title=name, direct_page=None, listed_url=page, source_url=None, fields=())) for name, page, open_ in rows]


PRICE = ('fact', 'Gesamtpreis · 8. Januar')
WRITTEN = {'question': 'Und nun?', 'options': ['Karte zeigen', 'Andere Häuser']}


def test_a_list_with_open_details_offers_to_get_them_first_and_keeps_their_pages():
    from nullion.next_steps import pages_of_option, with_open_details
    from nullion.turn_dispatch_choices import turn_choice_fields

    items = _listed(('Haus Süd', 'https://eins.test/a', []), ('北館', 'https://zwei.test/c?von=1', [PRICE]))
    menu = with_open_details(WRITTEN, items)
    assert len(menu['options']) == 3 and menu['options'][1:] == WRITTEN['options']
    assert '北館' in menu['options'][0] and PRICE[1] in menu['options'][0] and 'Haus Süd' not in menu['options'][0]
    reply = '\n'.join(f'{number}. {text}' for number, text in enumerate(menu['options'], 1))
    saved = turn_choice_fields({'numbered_choices': menu['options'], 'choice_settings': menu['settings']}, reply)
    assert pages_of_option(saved, 1).endswith('- 北館: https://zwei.test/c?von=1')
    assert not any(pages_of_option(saved, number) for number in (0, 2, 3, 4)) and not pages_of_option({}, 1)
    alone = with_open_details('nothing_next', items)
    assert len(alone['options']) == len(alone['settings']) == 2


@pytest.mark.parametrize('menu, rows', [
    (WRITTEN, [('A', 'https://eins.test/a', [])]),  # Nothing is open.
    (WRITTEN, [('A', None, [PRICE])]),  # No page to go on from.
    # A page that is not public or acts when it opens, and a title that would name a website.
    (WRITTEN, [('A', 'http://localhost/a', [PRICE]), ('B', 'https://eins.test/cart/add?id=1', [PRICE])]),
    (WRITTEN, [('Haus https://boese.test/z', 'https://eins.test/a', [PRICE]), ('boese.com', 'https://eins.test/b', [PRICE])]),
    (WRITTEN, [('A', 'https://eins.test/a', [('source_link', 'Link')])]),
    ('user_opt_out', [('A', 'https://eins.test/a', [PRICE])]), (None, [('A', 'https://eins.test/a', [PRICE])])])
def test_no_other_menu_changes(menu, rows):
    from nullion.next_steps import with_open_details

    assert with_open_details(menu, _listed(*rows)) == menu


def test_an_entry_that_was_just_looked_up_is_not_offered_again():
    from nullion.next_steps import settings_of_option, with_open_details

    rows = _listed(('Haus Süd', 'https://eins.test/a', [PRICE]), ('北館', 'https://zwei.test/c', [PRICE]))
    first = with_open_details(WRITTEN, rows[:1])
    tried = settings_of_option({'choice_settings': first['settings']}, 1)
    assert with_open_details(WRITTEN, rows[:1], tried=tried) == WRITTEN
    assert list(with_open_details(WRITTEN, rows, tried=tried)['settings'][0]['open_details']) == ['北館']


def test_only_a_list_leaves_the_option_for_missing_details_to_the_runtime():
    from nullion.next_steps import ask_for_next_steps

    for fields, added in (({'items': {}}, True), ({'answer': {}}, False)):
        asked = ask_for_next_steps({'tools': [{'name': 'form', 'input_schema': {'properties': fields}}]}, 'form')
        said = asked['tools'][0]['input_schema']['properties']['next_steps']['description']
        assert ('is added for you' in said) is added and ('the first option gets exactly that' in said) is not added and '{' not in said + asked['system']
