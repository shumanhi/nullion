"""Only what the person asked for costs another step, whatever a plan or the writer adds."""
import pytest

from nullion.agent_turn.discovery import LINKED_ROUNDS, ask_first
from nullion.agent_turn.policy import _words_of_the_person
from nullion.page_answer import PageEvidence, prepare_prose
from nullion.request_lineage import selected_request_context
from nullion.request_outcomes import scope_properties
from nullion.turn_dispatch_choices import accepted_words
from tests.test_linked_page_before_answer import FORM, OUTCOMES, _written
from tests.test_page_answer import page, read
from tests.test_request_lineage import fixture


@pytest.mark.parametrize('said, words, asked', [
    ('Was läuft am Samstag im Kino Nord, und was kostet der Eintritt?', 'was kostet der Eintritt', True),
    ('Was läuft am Samstag im Kino Nord?', 'Eintrittspreis', False), ('土曜日に北劇場で何がありますか', '入場料', False),
    ('北劇場の入場料はいくらですか', '入場料', True), ('When does the Harbor Museum open?', 'ticket price', False),
    ('Is the pool open?', 'ool', False), ('Saturday hours of the city library', 'opening hours on Saturday', True),
    ('Was kostet der Eintritt?', 'Eintritspreis', True), ('What is on at the club on the 2nd?', 'the entry price at the door', False),
    ('¿A qué hora abre la piscina?', 'hora abre', True),
    ('Was läuft am Samstag?', '', False), ('Was läuft am Samstag?', ' ? ', False)])
def test_only_words_of_the_person_count(said, words, asked):
    plan = 'Programm mit Beginn, Eintrittspreis, 入場料, ticket price und Link'
    evidence = PageEvidence([read(page('Kino Nord'))], request=f'{said} {plan}', questions=(said, plan), person=said)
    assert evidence.asked_for(words) is asked


MENU = 'Um 10 Uhr. Der Eintritt kostet oft 7 Euro.\n\nWas noch?\n\n1. Anfahrt zeigen\n2. 割引を調べる'


def _state(words, message, *turns, **context):
    selected = {'selected_request_context': {'parent_turn_id': 't', 'original_request': turns[0], 'turns': [
        {'turn_id': 't', 'user': turn, 'assistant': MENU} for turn in turns]}} if turns else {}
    return {'user_message': message, 'tool_flow_context': {**selected, **({'person_words': words} if words else {}), **context}}


@pytest.mark.parametrize('answer', [MENU, 'Der Eintritt ist lang erklärt. ' * 300 + '\n\n' + MENU])
def test_a_number_means_its_option_and_nothing_else_of_the_answer(answer):
    assert accepted_words('2', answer) == '割引を調べる' and accepted_words('1', answer) == 'Anfahrt zeigen'
    assert accepted_words('1', 'Ein anderer Text', ['Preise zeigen', 'Wege']) == 'Preise zeigen'


@pytest.mark.parametrize('message', ['1 und 2', '両方', 'the first one', '1, and tomorrow'])
def test_a_recorded_menu_was_offered_as_a_whole_and_a_list_of_results_was_not(message):
    offered = accepted_words(message, MENU, ['Anfahrt zeigen', '割引を調べる'])
    assert 'Anfahrt zeigen' in offered and '割引を調べる' in offered and 'Eintritt' not in offered
    assert accepted_words(message, '**Schwimmbäder**\n\n1. Nordbad, Eintritt 7 Euro\n2. Südbad, Eintritt 5 Euro') == ''


def test_a_follow_up_still_knows_the_option_picked_before_it():
    store, turn, rows = fixture()
    assert selected_request_context(store, turn, 'workspace-a')['accepted_words'] == '両方'
    rows[0]['numbered_choices'] = ['出演者', '身長と年齢']
    assert selected_request_context(store, turn, 'workspace-a')['accepted_words'] == '身長と年齢'
    rows[0]['workspace_id'] = 'another'
    assert 'accepted_words' not in (selected_request_context(store, turn, 'workspace-a') or {})


@pytest.mark.parametrize('answer, message, offer', [
    ('Um 10 Uhr. Der Weg ist kurz.\n\nSoll ich den Eintrittspreis suchen?', 'Ja, bitte', 'Soll ich den Eintrittspreis suchen?'),
    ('10時に開きます。\n\n入場料を調べましょうか？', 'はい', '入場料を調べましょうか？'),
    ('Um 10 Uhr.\n\nSoll ich den Preis suchen?\n\n_Performance · 12 s · 900 tokens_', 'Ja', 'Soll ich den Preis suchen?'),
    ('Um 10 Uhr.\n\n**Soll ich den Preis suchen?**\n\n1. Ja\n2. Nein', 'Gern', 'Soll ich den Preis suchen?'),
    ('Wann öffnet es? Um 10 Uhr, der Eintritt ist frei.', 'Und morgen?', ''), (None, 'Und morgen?', '')])
def test_a_yes_means_the_question_that_ended_the_answer(answer, message, offer):
    assert accepted_words(message, answer).replace('*', '') == offer


def test_the_words_of_the_person_leave_out_the_earlier_answer_and_every_saved_wish():
    sent = f'Structured numbered-option selection\nPrevious assistant context: {MENU}'
    picked = _words_of_the_person(_state('1\nAnfahrt zeigen', sent, 'Wann öffnet das Hafenmuseum?', known_user_context='Links zum Nahverkehr'))
    assert all(part in picked for part in ('Anfahrt zeigen', 'Hafenmuseum')) and 'Eintritt' not in picked and 'Nahverkehr' not in picked
    assert _words_of_the_person(_state('', 'Wann öffnet es?')).strip() == 'Wann öffnet es?'


@pytest.mark.parametrize('asked, draft', [
    ('link', {'open_first': ['P1-1']}), ('search', {'search_first': ['Preis Linie 7']}), ('site', {'find_on_site_first': 'Preis', 'site_page': 'P1'})])
@pytest.mark.parametrize('held, words, wanted', [
    ('part_missing', 'was kostet', True), ('nothing', '', True), ('nothing', 'Fahrzeit', True), (None, 'was kostet', True), ('yes', 'was kostet', False),
    ('part_missing', None, True), ('part_missing', ['Fahrzeit'], True), ('yes', None, False),
    ('part_missing', 'Fahrzeit', False), ('part_missing', '', False), (None, None, True), (None, 'Fahrzeit', False)])
def test_nothing_more_is_read_for_what_nobody_asked(asked, draft, held, words, wanted):
    result = read(page('Linie 7', url='https://bahn.test/preise', title='Linie 7', links=[('https://bahn.test/dokument/7', 'Preisliste')]))
    evidence = PageEvidence([result], request='Was kostet die Linie 7? Preis und Fahrzeit', person='Was kostet die Linie 7?')
    diagnostics = {}
    request = prepare_prose({'tools': [FORM], 'system': ''}, FORM, outcomes=OUTCOMES, evidence=evidence, native={result.invocation_id: result},
                            ask_first=(asked,), diagnostics=diagnostics)
    said = {key: value for key, value in (('pages_answer', held), ('asked_words', words)) if value is not None}
    request.decode({'content': [{'type': 'tool_use', 'id': 'a', 'name': 'answer', 'input': {'answer': '', 'outcomes': [], **draft, **said}}]})
    assert evidence.asks_first and evidence.more_wanted is wanted
    assert diagnostics['writer_submission_state'] == ('asks_first' if wanted else 'asks_for_unasked')


def test_the_writer_goes_on_at_once_and_cannot_ask_again():
    step = ask_first({'extra_looks': ('saved',), 'missing_part': 'Preis'}, ['https://bahn.test/dokument/7'], ['Preis'], None, site='Preis', wanted=False)
    assert step == {'extra_looks': ('saved', *('link',) * LINKED_ROUNDS, 'search', 'site'), 'missing_part': ''}


def test_the_form_asks_for_the_words_only_where_more_can_be_read():
    assert 'asked_words' in _written({}, ('site',))[1]['required'] and 'asked_words' not in _written({}, ())[1]['properties']


def test_the_plan_is_told_to_keep_to_the_request():
    goal = scope_properties()['required_outcomes']['items']['properties']['description']
    assert 'nobody asked for' in goal['description']
