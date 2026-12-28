"""Every row of a visit's report says in one field what it has to do with its item."""
import json

import pytest

from nullion.plugins.browser_plugin import browser_use_adapter
from nullion.plugins.browser_plugin.browser_use_adapter import BrowserReport
from nullion.plugins.browser_plugin.item_state import CONFIRMED, DOUBTED, ITEM, NO_ITEM, item_state
from nullion.source_observation_contract import compact_source_observations, recall_observation
from test_browser_evidence_repair import captured, lines, mark

TEXT = '26. Dezember\nDune\n$8\nEmma\n$9'


def item(name, line):
    return {'label': '品', 'semantic_role': 'entity', 'value': name, 'text_selection': lines(line)}


def price(value, line, owner=0):
    return {'label': '価格', 'semantic_role': 'attribute', 'entity_index': owner, 'value': value, 'text_selection': lines(line)}


def result(*reports, marked=True):
    evidence = captured(TEXT)
    if marked:
        mark(evidence, ['Dune\n$8', 'Emma\n$9'])
    for rows in reports:
        evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=list(rows)))
    return evidence.result(error=None, elapsed=1, steps=1, done=True)


def states(output):
    return [(row['value'], row['item_state'], row.get('not_confirmed_for')) for row in output['observations']]


def test_a_list_with_marked_rows_confirms_its_values():
    date = {'label': '日付', 'semantic_role': 'context', 'value': '26. Dezember', 'text_selection': lines(0)}
    assert states(result([item('Dune', 1), price('$8', 2), {**date, 'entity_indices': [0]}])) == [
        ('Dune', ITEM, None), ('$8', CONFIRMED, None), ('26. Dezember', CONFIRMED, None)]
    assert states(result([item('Dune', 1), date])) == [('Dune', ITEM, None), ('26. Dezember', NO_ITEM, None)]


def test_a_doubted_value_names_its_item_and_the_state_reaches_every_reader():
    output = result([item('Dune', 1), price('$8', 2)], marked=False)
    assert states(output) == [('Dune', ITEM, None), ('$8', DOUBTED, 'Dune')]
    compact = json.loads(json.dumps(compact_source_observations(output)))
    assert [row['item_state'] for row in compact['observations']] == [ITEM, DOUBTED]
    assert recall_observation(compact, compact['observations'][1])['item_state'] == DOUBTED


@pytest.mark.parametrize('later', [(), ('Dune',), ('Emma',), ('Emma', 'Dune')])
def test_a_value_given_to_two_items_is_doubted_for_both_and_stays_so(monkeypatch, later):
    evidence = mark(captured(TEXT), ['Dune\n$8', 'Emma\n$9'])
    items = [item('Dune', 1), item('Emma', 3)]
    evidence.retain(BrowserReport(goal_status='partial', next_action='alternative_source', observations=[*items, price('$8', 2)]))
    monkeypatch.setattr(browser_use_adapter, 'owner', lambda *_: browser_use_adapter.THIS)
    for name in ('Emma', *later):
        evidence.retain(BrowserReport(goal_status='answered', next_action='report',
                                      observations=[*items, price('$8', 2, ['Dune', 'Emma'].index(name))]))
    assert ('$8', DOUBTED, 'Dune, Emma') in states(evidence.result(error=None, elapsed=1, steps=1, done=True))


@pytest.mark.parametrize('sure_first', [True, False])
def test_a_shared_detail_that_holds_for_one_item_stays_confirmed_in_any_order(monkeypatch, sure_first):
    evidence = mark(captured(TEXT), ['Dune\n$8', 'Emma\n$9'])
    answers = {True: browser_use_adapter.THIS, False: browser_use_adapter.UNCLEAR}
    for sure in (sure_first, not sure_first):
        monkeypatch.setattr(browser_use_adapter, 'owner', lambda *_: answers[sure])
        monkeypatch.setattr(browser_use_adapter, 'heads_list', lambda *_: sure)
        evidence.retain(BrowserReport(goal_status='partial', next_action='alternative_source', observations=[
            item('Dune', 1), item('Emma', 3),
            {'label': '日付', 'semantic_role': 'context', 'value': '26. Dezember', 'text_selection': lines(0), 'entity_indices': [0 if sure else 1]}]))
    assert ('26. Dezember', CONFIRMED, None) in states(evidence.result(error=None, elapsed=1, steps=1, done=True))


def test_two_items_of_one_name_are_named_once(monkeypatch):
    evidence = mark(captured('Dune\n$8\nDune\n$9'), ['Dune\n$8', 'Dune\n$9'])
    monkeypatch.setattr(browser_use_adapter, 'owner', lambda *_: browser_use_adapter.THIS)
    for owner in (0, 1):
        evidence.retain(BrowserReport(goal_status='answered', next_action='report', observations=[item('Dune', 0), item('Dune', 2), price('$8', 1, owner)]))
    assert ('$8', DOUBTED, 'Dune') in states(evidence.result(error=None, elapsed=1, steps=1, done=True))


@pytest.mark.parametrize('row, state', [
    ({'semantic_role': 'interface_control', 'not_confirmed_for': 'Dune'}, NO_ITEM),
    ({'semantic_role': 'entity', 'evidence_kind': 'source_blocker'}, NO_ITEM),
    ({'semantic_role': 'attribute'}, NO_ITEM),
    ({'semantic_role': 'attribute', 'native_entity_index': 0}, CONFIRMED),
    ({'semantic_role': 'attribute', 'native_entity_index': None}, DOUBTED),
    ({'semantic_role': 'context', 'native_entity_indices': []}, NO_ITEM),
])
def test_what_is_left_without_an_item(row, state):
    assert item_state(row) == state
