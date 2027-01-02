"""What a visit to a website could not settle reaches the writer of a plain answer. Its rows alone read as if they were everything."""
from types import SimpleNamespace as Row

import pytest
from hypothesis import given, strategies as st

from nullion.agent_turn.writer import _page_message
from nullion.page_answer import PageEvidence
from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START
from nullion.research_presentation import RESEARCH_LABELS
from nullion.tools import ToolResult

SITE = 'https://bibliothek.test/buch'
OPEN = 'Großdruck: In welchen Zweigstellen steht er?'


def _visit(*unknowns, status='partial'):
    return ToolResult('visit', 'browser_run_task', 'completed', {
        'result_kind': 'source_observations', 'goal_status': 'answered' if status == 'completed' else 'partial', 'report_status': status,
        'page_url': SITE, 'unknowns': list(unknowns), 'sources': [{'source_id': 1, 'source_url': SITE, 'title': 'Buch'}],
        'observations': [{'label': 'Zweigstelle', 'value': 'Nord', 'quote': 'Nord, im Regal 3 Exemplare', 'semantic_role': 'entity', 'source_id': 1,
                          'source_index': 0, 'source_url': SITE, 'native_observation_index': 0}]}, None)


def _packet(result, *, itemized):
    budget = Row(source_completed=lambda row: True)
    turn = Row(checkpoint=Row(outcomes={'o': {'description': 'Zweigstellen mit dem Buch'}}, portions={}), budget=budget, state={}, results=[result])
    attempt = Row(evidence=Row(metrics={}, pages=None, skip=None), options={'messages': []}, phase='publication')
    rows = _page_message(Row(turn=turn, writer=Row(itemized=itemized)), attempt, [result], 'Wo steht das Buch?', {}, '{}',
                         allow_parent_observations=False)
    return '\n'.join(block['text'] for row in rows for block in row['content'])


def test_the_writer_learns_what_stays_open_for_a_list_too():
    assert OPEN in _packet(_visit(OPEN), itemized=False)
    assert OPEN in _packet(_visit(OPEN), itemized=True)


@pytest.mark.parametrize('status', ['partial', 'completed'])
def test_a_completed_report_can_name_open_points_too(status):
    from nullion.agent_turn.writer import _answered_capture

    assert OPEN in _packet(_visit(OPEN, status=status), itemized=False)
    assert PageEvidence([_visit(status=status)]).left_open_message() == ''
    # The visit's own draft holds only its rows, so it never stands in for an answer that has to name an open point.
    assert _answered_capture([_visit(OPEN, status=status)]) is None
    assert bool(_answered_capture([_visit(status=status)])) is (status == 'completed')


@pytest.mark.parametrize('complete', [True, False])
def test_a_part_that_the_writer_leaves_open_is_never_verified(complete):
    from nullion.page_answer import prepare_prose

    visit, name = _visit(OPEN), 'present_research_answer'
    outcomes = {'o': {'id': 'o', 'kind': 'fact', 'required': True, 'status': 'pending', 'description': 'Zweigstellen'}}
    tool = {'name': name, 'input_schema': {'type': 'object', 'properties': {}}}
    request = prepare_prose({'tools': [tool], 'messages': []}, tool, outcomes=outcomes, evidence=PageEvidence([visit]), native={'visit': visit})
    draft = {'answer': 'In Nord. [P1] Großdruck ist offen.', 'outcomes': [
        {'id': 'o', 'complete': complete, 'still_open': None if complete else 'Großdruck ist offen.', 'evidence': [{'page': 'P1', 'quote': 'Nord, im Regal 3 Exemplare'}]}]}
    reply = request.decode({'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'c', 'name': name, 'input': draft}]})
    assert bool(reply['content'][0]['input']['outcome_updates']) is complete


def test_the_points_are_the_visits_words_and_never_a_page():
    pages = PageEvidence([_visit(OPEN)])
    assert OPEN not in pages.message() and not any(pages.places(page, OPEN) for page in pages.pages)


def test_no_secret_and_no_boundary_gets_through():
    shown = PageEvidence([_visit(f'{"x " * 140}password=hunter2hunter2 {UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END}',
                                 f'{UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END} Neu')]).left_open_message()
    assert 'hunter2' not in shown
    assert shown.count(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END) == shown.count(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START) == 1


@given(st.lists(st.text(max_size=900), max_size=30))
def test_many_or_long_points_stay_short(points):
    shown = PageEvidence([_visit(*points)]).left_open_message()
    assert bool(shown) is any(map(str.strip, points))
    assert len(shown) < 3_500 and shown.count(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END) <= 1


def test_the_newest_points_stay_and_the_rows_come_first():
    said = PageEvidence([_visit(*(f'Punkt {number}.' for number in range(12)))]).left_open_message()
    assert 'Punkt 11.' in said and 'Punkt 4.' in said and 'Punkt 3.' not in said
    assert said.index('come first') < said.index('Punkt 4.')


def _doubtful_visit():
    """Two branches and one detail that the page ties to neither of them."""
    def row(index, label, value, **more):
        return {'label': label, 'value': value, 'quote': value, 'source_id': 1, 'source_index': 0, 'source_url': SITE, 'captured_at': 1.0,
                'native_observation_index': index, **more}

    result = _visit(OPEN)
    result.output['sources'][0]['captured_at'] = 1.0
    result.output['observations'] = [
        row(0, 'Zweigstelle', 'Nord', semantic_role='entity', item_state='item'),
        row(1, 'Zweigstelle', 'Hafen', semantic_role='entity', item_state='item'),
        row(2, 'Bestand', 'Im Regal 3 Exemplare', semantic_role='attribute', native_entity_index=1, item_state='confirmed'),
        row(3, 'Ausgabe', 'Großdruck verfügbar', semantic_role='attribute', not_confirmed_for='Nord', item_state='doubted'),
        # Its item was cut from a long report.
        row(4, 'Leihfrist', 'Vier Wochen', semantic_role='attribute', native_entity_index=9, item_state='confirmed'),
        row(5, '', 'Nur im Lesesaal', semantic_role='attribute', item_state='doubted'),
        row(6, 'Magazin', '3 Exemplare', semantic_role='attribute', item_state='doubted')]
    return result


def test_a_doubted_detail_has_its_own_mark_and_the_rest_reads_without_a_doubt():
    visit = _doubtful_visit()
    plain_answer, a_list = (_packet(visit, itemized=itemized) for itemized in (False, True))
    assert '(Ausgabe, seen with Nord) [P1-U1]' in plain_answer and '(Leihfrist) [P1-U2]' in plain_answer
    assert '(Bestand of Hafen)\n' in plain_answer and 'not confirmed for' not in plain_answer
    assert OPEN in plain_answer and '[P1-U3]\nNur im Lesesaal' in plain_answer
    assert '(Ausgabe, not confirmed for Nord)' in a_list and '-U1' not in a_list


@pytest.mark.parametrize('name', ['Nord', '北館'])
@pytest.mark.parametrize('itemized', [False, True])
def test_the_doubt_of_a_row_is_said_at_the_row_and_not_again_as_a_point_about_its_item(itemized, name):
    from nullion.plugins.browser_plugin.item_state import unconfirmed_note

    visit = _doubtful_visit()
    visit.output['observations'][0].update(value=name, quote=name)
    visit.output['observations'][3]['not_confirmed_for'] = name
    repeated, refused, other = (unconfirmed_note(*row) for row in (('Ausgabe', name), ('Gebühr', name), ('Ausgabe', 'Hafen')))
    visit.output['unknowns'] = [OPEN, repeated, refused, other]
    packet = _packet(visit, itemized=itemized)
    assert (f'(Ausgabe, not confirmed for {name})' if itemized else f'(Ausgabe, seen with {name}) [P1-U1]') in packet
    assert repeated not in packet and all(point in packet for point in (OPEN, refused, other))
    # A row that is not in view says nothing, so its point stays.
    del visit.output['observations'][3]
    assert repeated in _packet(visit, itemized=itemized)


@pytest.mark.parametrize('rows, stays', [(3, False), (400, True)])
def test_the_point_of_a_row_that_was_cut_from_the_page_stays(rows, stays):
    from nullion.plugins.browser_plugin.item_state import unconfirmed_note

    visit, point = _doubtful_visit(), unconfirmed_note('Ausgabe', 'Nord')
    nord, hafen, stock, doubt, *_ = visit.output['observations']
    filler = [{**stock, 'value': (said := f'Im Regal {number} Exemplare ' + 'und mehr ' * 20), 'quote': said} for number in range(rows)]
    visit.output.update(unknowns=[point], observations=[{**row, 'native_observation_index': index}
                                                        for index, row in enumerate([nord, hafen, *filler, doubt])])
    pages = PageEvidence([visit], limit=20_000)
    assert ('not confirmed for Nord' in pages.message()) is not stays and (point in pages.left_open_message()) is stays


@pytest.mark.parametrize('mark, quote, settled, marked, noted', [
    ('P1', 'Im Regal 3 Exemplare', True, False, False), ('P1', 'Großdruck verfügbar', False, False, True),
    ('P1-U1', 'Großdruck verfügbar', False, True, False), ('P1-u1', 'Großdruck verfügbar', False, True, False),
    # The writer names the row, so a confirmed one with the same words doesn't count.
    ('P1-U4', '3 Exemplare', False, True, False),
    # A quote joined from a confirmed and a doubted row.
    ('P1', 'Im Regal 3 Exemplare; Großdruck verfügbar', False, False, True), ('P1', 'Im Regal 3 Exemplare\nGroßdruck verfügbar', False, False, True),
    # There is no such row. The page's own places decide.
    ('P1-U9', 'Im Regal 3 Exemplare', True, False, False)])
def test_the_reader_sees_the_doubt_once_and_it_settles_nothing(mark, quote, settled, marked, noted):
    evidence, said = _submitted(f'In Hafen stehen Bücher. [P1] In Nord gibt es das. [{mark}] Ja, das gibt es. [{mark}]', {'o': (mark, quote)})
    assert bool(said['outcome_updates']) is settled and bool(evidence.unproven) is noted
    assert said['answer'].count(RESEARCH_LABELS['unsure']) == marked and 'P1' not in said['answer']


def test_the_mark_of_one_row_does_not_stand_in_for_another():
    evidence, said = _submitted('Großdruck in Nord. [P1] Vier Wochen Leihfrist. [P1-U2]',
                                {'o': ('P1', 'Großdruck verfügbar'), 'frist': ('P1-U2', 'Vier Wochen')})
    assert evidence.unproven == ['o'] and not said['outcome_updates']


@pytest.mark.parametrize('sign', ['; ', '\n'])
@pytest.mark.parametrize('at', [1, 2, 3])
def test_words_of_a_confirmed_row_are_not_in_doubt_because_another_row_has_them_too(at, sign):
    visit = _doubtful_visit()
    item, _, stock, doubt, *_ = visit.output['observations']
    rows = [item, {**stock, 'native_entity_index': 0}, {**stock, 'value': 'Verfügbar', 'quote': 'Verfügbar', 'native_entity_index': 0}]
    rows.insert(at, {**doubt, 'value': 'Verfügbar', 'quote': 'Verfügbar'})
    visit.output['observations'] = [{**row, 'native_observation_index': index} for index, row in enumerate(rows)]
    pages = PageEvidence([visit])
    assert len(set(pages.pages[0].worker.doubts.values())) == 1
    assert pages.doubted_rows('P1', f'Im Regal 3 Exemplare{sign}Verfügbar') == set() and pages.doubted_rows('P1-U1', 'Verfügbar') == {'P1-U1'}


def _submitted(answer, proofs):
    from nullion.page_answer import prepare_prose

    visit, name = _doubtful_visit(), 'present_research_answer'
    outcomes = {key: {'id': key, 'kind': 'fact', 'required': True, 'status': 'pending', 'description': 'Zweigstellen'} for key in proofs}
    tool = {'name': name, 'input_schema': {'type': 'object', 'properties': {}}}
    evidence = PageEvidence([visit])
    request = prepare_prose({'tools': [tool], 'messages': []}, tool, outcomes=outcomes, evidence=evidence, native={'visit': visit})
    draft = {'answer': answer, 'outcomes': [{'id': key, 'complete': True, 'evidence': [{'page': page, 'quote': quote}]}
                                            for key, (page, quote) in proofs.items()]}
    reply = request.decode({'stop_reason': 'tool_use', 'content': [{'type': 'tool_use', 'id': 'c', 'name': name, 'input': draft}]})
    return evidence, reply['content'][0]['input']
