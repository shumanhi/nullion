"""A list whose items all answer the user's condition only in part is not finished: the site they stand on is asked once."""
import time
from datetime import date

import pytest
from hypothesis import given
from hypothesis import strategies as st

from nullion.agent_turn.discovery import SITE_WORKER, _one_more_look, _site_of_pages
from nullion.page_answer import PageEvidence, answer_items, readable_items
from nullion.request_outcomes import _without_replaced_candidates
from nullion.research_budget import ROUND_LOOKED_UP, ResearchBudget, research_context
from nullion.research_item_review import _FieldReview, _VerifiedResearchItem, fits_only_in_part
from nullion.research_presentation import ResearchItem, ResearchItemField
from nullion.tools import ToolRegistry, ToolResult

PLANNED = ['https://eins.test/liste', 'https://zwei.test/liste']


def _list(*rows, minimum=2, condition=True, **plan):
    """Items as (name, address, price, note). A note without a price is an answer that fits only in part."""
    plan = {'minimum': minimum, 'allow_alternative_items': True, 'fields': [
        {'id': 'name', 'kind': 'fact', 'label': 'Name', 'required': True, 'presentation': 'item_identity'},
        {'id': 'price', 'kind': 'fact', 'label': 'Preis', 'required': True, 'qualifies_item': condition}], **plan}
    items = []
    for name, url, price, note in rows:
        fields = (ResearchItemField('Name', 'fact', name), ResearchItemField('Preis', 'fact', price, statement=note))
        items.append(_VerifiedResearchItem(ResearchItem(name, url, fields, ''), 'liste', {}, _FieldReview.assess(plan, fields, None),
                                           ('liste', url, ())))
    return tuple(items), {'liste': {'itemized': plan, 'description': 'Unter 50 € am 15. Mai', 'status': 'pending', 'required': True,
                                    'kind': 'fact'}}


PARTLY = [('A', 'https://eins.test/a', None, '40 € am 3. Juni'), ('B', 'https://eins.test/b', None, '45 € am 9. Juni')]


def _turn(*results, request='Unter 50 € am 15. Mai?', profile='', opened=PLANNED, failed=(), planned=(), scope=()):
    pages = [{'status': 'completed', 'requested_url': url, 'page_url': url, 'read_kind': 'text'} for url in opened]
    pages += [{'status': 'failed', 'requested_url': url, 'read_kind': 'text'} for url in failed]
    read = ToolResult('read', 'browser_read_pages', 'completed', {
        'status': 'completed', 'result_kind': 'browser_page_collection', 'pages': pages,
        'documents': [{'url': url, 'text': 'Liste', 'links': []} for url in opened]}, None)
    plan = ToolResult('plan', 'request_tool_scope', 'completed', {'capabilities': ['web'], 'backup_public_pages': PLANNED, **dict(scope)})
    tools = type('Tools', (ToolRegistry,), {'_delegate_tool_names': lambda self: {'browser_run_task', 'browser_read_pages'}})()
    return {'tool_registry': tools, 'tool_results': [plan, read, *results], 'user_message': request, 'tool_flow_context': {'user_profile_context': profile},
            'invocation_metadata': {'plan': {'arguments': {'capabilities': ['web'], **dict(planned)}}}}


def _look(items, outcomes, *results, **turn):
    with research_context() as budget:
        budget.activate()
        budget.finish_research('planned_reads_complete')
        step = _one_more_look(_turn(*results, **turn), outcomes, budget, items=items, unopened=set())
    return step and step['pending_tool_batch']


def test_the_site_of_the_items_is_asked_once_for_what_the_user_wants():
    items, outcomes = _list(*PARTLY)
    scope, task = _look(items, outcomes)
    assert scope['id'].startswith(SITE_WORKER) and scope['input']['site_values'] == ['Unter 50 € am 15. Mai']
    assert task['name'] == 'browser_run_task' and task['input']['url'] == PLANNED[0]
    assert not _look(items, outcomes, ToolResult('visit', 'browser_run_task', 'failed', {}, 'refused'))


@pytest.mark.parametrize('rows, plan', [
    ([*PARTLY, ('C', 'https://eins.test/c', '30 €', None)], {}),  # One item fits, so the answer stands.
    ([('A', 'https://eins.test/a', None, None), PARTLY[1]], {}),  # Nothing was said about the first one: a search comes first.
    (PARTLY, {'condition': False}),  # An open detail is no condition of the user.
    (PARTLY, {'requested_subjects': [{'name': 'A'}, {'name': 'B'}]}),
])
def test_no_other_list_waits_for_a_visit(rows, plan):
    assert not all(map(fits_only_in_part, _list(*rows, **plan)[0]))


OTHER = ('C', 'https://zwei.test/c', None, '20 € am 1. Juni')


def test_the_site_with_most_items_is_asked_and_never_a_search_engine():
    search = 'https://www.google.com/search?q=a'
    assert _site_of_pages([search, search, search, PLANNED[1], *PLANNED[:1] * 2]) == 'https://eins.test/'
    assert _site_of_pages([search]) is None


@pytest.mark.parametrize('plan, asked', [
    ({}, True), ({'condition': False}, False), ({'allow_alternative_items': False}, False), ({'requested_subjects': [{'name': 'x'}]}, False)])
def test_a_list_that_stays_empty_asks_the_site_of_the_opened_pages_once(plan, asked):
    outcomes = _list(**plan)[1]
    batch = _look([], outcomes)
    assert (batch and batch[1]['input']['url']) == (PLANNED[0] if asked else None)
    assert not _look([], outcomes, ToolResult('visit', 'browser_run_task', 'failed', {}, 'refused'))


@pytest.mark.parametrize('request_text, rows, start', [
    ('Schau auf https://zwei.test/ nach: unter 50 € am 15. Mai?', PARTLY, PLANNED[1]),
    ('https://zwei.test/ oder https://drei.test/ unter 50 €?', [*PARTLY, OTHER], PLANNED[1]),
    ('https://drei.test/ oder https://vier.test/ unter 50 €?', PARTLY, None),
])
def test_a_site_that_the_user_names_wins(request_text, rows, start):
    batch = _look(*_list(*rows), request=request_text)
    assert (batch and batch[1]['input']['url']) == start


def test_no_saved_detail_and_nothing_private_reaches_a_site_that_the_user_never_named():
    items, outcomes = _list(*PARTLY)
    home = {**outcomes['liste'], 'description': 'Nahe Ahornweg 17, unter 50 € am 15. Mai'}
    assert not _look(items, {'liste': home}, profile='Ahornweg 17')
    both = _look(items, {'liste': home, 'zug': {'kind': 'fact', 'required': True, 'status': 'pending', 'description': 'Zug'}},
                 profile='Ahornweg 17')
    assert both[0]['input']['site_values'] == ['Zug'] and 'Ahornweg' not in str(both)
    # The user gave the address for this request.
    assert _look(items, {'liste': home}, profile='Ahornweg 17', request='Nahe Ahornweg 17 unter 50 € am 15. Mai?')
    mail = ToolResult('mail', 'email_read', 'completed', {'subject': 'Reise'})
    assert not _look(items, outcomes, mail)
    assert _look(items, outcomes, mail, request='Schau auf https://zwei.test/ nach: unter 50 €?')


def test_a_reason_of_the_plan_comes_before_the_opened_pages():
    outcomes = _list()[1]
    named = 'https://drei.test/suche?q=haus'
    scope = {'named_site_search_pages': [named], 'backup_public_pages': []}
    batch = _look([], outcomes, opened=['https://eins.test/a'], failed=[named], scope=scope)
    assert '-failed-' in batch[0]['id'] and 'eins.test' not in str(batch)
    batch = _look([], outcomes, opened=['https://www.google.com/search?q=a'], scope={'backup_public_pages': []},
                  planned={'required_tool_names': ['browser_run_task']})
    assert '-planned-' in batch[0]['id']


def test_a_visit_without_a_start_is_not_planned():
    items, outcomes = _list(('A', 'https://fremd.test/a', None, '40 € am 3. Juni'))
    assert not _look(items, outcomes)


@pytest.mark.parametrize('visit, left', [(True, True), (False, False)])
def test_the_time_of_the_round_starts_after_the_visit(monkeypatch, visit, left):
    now = [1000.]
    monkeypatch.setattr(time, 'monotonic', lambda: now[0])
    budget = ResearchBudget()
    budget.activate()
    budget.read_again(visit=visit)
    now[0] += 180
    resumed = ResearchBudget()
    resumed.restore(budget.usage())
    for each in (budget, resumed):
        assert each.second_round_step == ROUND_LOOKED_UP and each.second_round_over() is not left
    now[0] += 61
    assert budget.second_round_over() and resumed.second_round_over()


@given(st.integers(0, 4), st.integers(0, 4), st.integers(0, 3), st.integers(1, 4), st.booleans())
def test_earlier_items_give_way_only_to_enough_that_fit(fitting, partly, silent, minimum, named):
    plan = {'requested_subjects': [{'name': 'x'}]} if named else {}
    rows = [(f'N{n}', f'https://eins.test/n{n}', '30 €', None) for n in range(fitting)]
    rows += [(f'A{n}', f'https://eins.test/a{n}', None, '40 € am 3. Juni') for n in range(partly)]
    rows += [(f'S{n}', f'https://eins.test/s{n}', None, None) for n in range(silent)]
    items, outcomes = _list(*rows, minimum=minimum, **plan)
    shown = _without_replaced_candidates(items, items[fitting:], outcomes)
    gives_way = fitting >= minimum and not named
    # Nothing was said about the price of a silent one, so it can still fit.
    assert len(shown) == fitting + silent + (0 if gives_way else partly)
    # An item that is new and fits only in part is no earlier one.
    assert len(_without_replaced_candidates(items, (), outcomes)) == len(items)


@pytest.mark.parametrize('text, only_for, proven', [
    ('Haus Aurora\n40 €\n3. Juni - 4. Juni', '3. Juni - 4. Juni', True),
    ('Haus Aurora\n40 €\nnur noch Größe 41', 'Größe 41', True),
    ('15. Mai - 17. Mai\nHaus Aurora\n40 €', None, False),
    ('Haus Aurora\n40 €', 'Jahr nicht angegeben', False),  # A doubt that no word of the page shows.
    ('Haus Aurora\n40 €\n2 Personen', '2 Personen', False),  # The user asked for just that.
    ('Haus Aurora\n40 €\n12 Personen', '12 Personen', True),
])
def test_only_words_on_the_page_show_that_a_fact_is_for_something_else(text, only_for, proven):
    outcomes = {'liste': {'id': 'liste', 'kind': 'fact', 'required': True, 'status': 'pending', 'description': 'Haus', 'itemized': {
        'minimum': 1, 'allow_alternative_items': True, 'fields': [
            {'id': 'price', 'kind': 'fact', 'label': 'Preis', 'required': True, 'qualifies_item': True}]}}}
    read = ToolResult('r', 'browser_read_pages', 'completed', {
        'status': 'completed', 'result_kind': 'browser_page_collection', 'documents': [{'url': PLANNED[0], 'text': text}],
        'pages': [{'status': 'completed', 'requested_url': PLANNED[0], 'page_url': PLANNED[0], 'read_kind': 'text'}]})
    fact = {'field': 'price', 'text': '40 €', 'page': 'P1', 'quote': '40 €', **({'only_for': only_for} if only_for else {})}
    rows = readable_items([{'outcome': 'liste', 'name': 'Haus Aurora', 'links': [], 'facts': [fact]}], outcomes)
    item, = answer_items(rows, outcomes, {'r': read}, PageEvidence([read], request='Haus für 2 Personen'), slots=(), today=date(2027, 1, 2), zone='Europe/Berlin')
    assert '40 €' in str(item.presentation)
    assert (fits_only_in_part(item), item.eligible) == (proven, not proven)


LISTED = ['https://eins.test/haus/a?von=2027-05-15', 'https://eins.test/haus/b?von=2027-05-15']


def _after_visit(*own, source=PLANNED[0], status='partial', visit=SITE_WORKER + 'chosen-1'):
    """What is read when a visit is back. ``own`` are the addresses of the results that it listed."""
    from tests.test_linked_page_before_answer import _registry

    from nullion.agent_turn.discovery import _settle_planned_reads

    rows = [{'label': '宿', 'value': url, 'semantic_role': 'entity', 'own_url': url, 'source_url': PLANNED[0]} for url in own]
    receipt = ToolResult('visit', 'browser_run_task', 'completed', {
        'result_kind': 'source_observations', 'goal_status': status, 'page_url': source,
        'observations': [*rows, {'label': 'Preis', 'value': '40 €', 'source_url': source}]})
    turn = {**_turn(receipt), 'tool_registry': _registry()}
    turn['invocation_metadata']['visit'] = {'tool_use_id': visit}
    turn['public_read_batch'] = ('linked', (visit,))
    updates = {}
    with research_context() as budget:
        budget.activate()
        _settle_planned_reads(turn, [receipt], None, updates, False)
        assert updates.get('pending_tool_batch') or budget.reason == 'planned_reads_complete'
    return [page['url'] for call in updates.get('pending_tool_batch') or () for page in call['input']['pages']]


def test_the_results_that_a_visit_listed_are_opened_together_with_their_dates():
    assert _after_visit(*LISTED) == LISTED
    assert len(_after_visit(*(f'https://eins.test/haus/{number}?von=2027-05-15' for number in range(9)))) == 6


@pytest.mark.parametrize('own, more, left', [
    (LISTED, {'status': 'answered'}, []),  # The list had everything.
    (LISTED, {'visit': 'model-1'}, []),  # The model's own task goes on by itself.
    ([], {}, []),
    (LISTED, {'source': 'https://eins.test/haus/a?von=2027-05-15&nr=1'}, LISTED[1:]),  # The worker opened that one.
    (['https://eins.test/h?id=1', 'https://eins.test/h?id=2'], {'source': 'https://eins.test/h?id=1'}, ['https://eins.test/h?id=2'])])
def test_only_what_the_visit_left_open_is_read(own, more, left):
    assert _after_visit(*own, **more) == left


def test_a_visit_for_an_earlier_answer_does_not_take_the_place_of_a_new_one():
    items, outcomes = _list(*PARTLY)
    earlier = ToolResult('visit', 'browser_run_task', 'completed', {'result_kind': 'source_observations', 'page_url': PLANNED[0]},
                         None, response_requirements={'_retained_observation': True})
    # The picked option names the page of the entry.
    assert _look(items, outcomes, earlier, request='Preis für A: https://eins.test/a')
