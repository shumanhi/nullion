"""After a visit to a website, a doubt about what a page says starts no further search. A missing detail still does."""
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from nullion.agent_turn.discovery import _decide_itemized_follow_up, _ItemizedContinuation, _second_round
from nullion.research_budget import ResearchBudget, research_context
from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
from nullion.research_presentation import ResearchItem, ResearchItemField
from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

LIST = 'https://stay.test/list'
RESULTS = 'https://www.google.com/search?q=stay'
FULL, DOUBT, MISSING = 'full', 'doubt', 'missing'


def _read(identity, *urls):
    return ToolResult(identity, 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection',
        'pages': [{'page_url': url, 'requested_url': url, 'status': 'completed', 'read_kind': 'text'} for url in urls],
        'documents': [{'url': url, 'text': 'Price 447', 'text_length': 9, 'truncated': False, 'atomic_text_capture': True} for url in urls]})


def _visit(goal='partial'):
    return ToolResult('visit', 'browser_run_task', 'completed', {
        'result_kind': 'source_observations', 'goal_status': goal, 'page_url': LIST, 'observations': []})


def _list(prices, *, minimum, page=LIST, condition=True, window=None, wrong=None):
    plan = {'minimum': minimum, 'allow_alternative_items': True, 'fields': [
        {'id': 'name', 'kind': 'fact', 'label': '名前', 'required': True, 'presentation': 'item_identity'},
        {'id': 'price', 'kind': 'fact', 'label': '合計', 'required': True, **({'qualifies_item': True} if condition else {})},
        *([{'id': 'day', 'kind': 'fact', 'label': '日付', 'required': True, 'qualifies_item': True, 'date_window': window}] if window else [])]}
    items = []
    for number, state in enumerate(prices):
        price = ResearchItemField('合計', 'fact', '447' if state == FULL else None, statement='447, 税は不明' if state == DOUBT else None,
                                  source_url=None if state == MISSING else page, other_scope=state == DOUBT and wrong == 'scope')
        off = state == DOUBT and wrong == 'day'
        day = ResearchItemField('日付', 'fact', None if off else '2027-02-05', outside_date_window=off, source_url=page)
        fields = (ResearchItemField('名前', 'fact', f'宿{number}'), price, *([day] if window else []))
        shown = ResearchItem(f'宿{number}', f'https://stay.test/{number}', fields, '')
        items.append(_VerifiedResearchItem(shown, 'stays', {}, _FieldReview.assess(plan, fields, None), ('stays', shown.source_url, ())))
    return tuple(items), {'stays': {'itemized': plan, 'description': '宿', 'status': 'pending', 'required': True}}


def _settled(prices, results, **options):
    items, outcomes = _list(prices, **options)
    return _second_round(items, outcomes, ResearchBudget(), None, results)[1]


VISITED = [_read('pages', LIST), _visit()]


@pytest.mark.parametrize(('prices', 'minimum', 'results', 'settled'), [
    ([FULL, DOUBT, DOUBT, DOUBT], 3, VISITED, True),
    ([FULL, DOUBT, DOUBT, DOUBT], 3, VISITED[:1], False),  # No visit.
    ([FULL, DOUBT, DOUBT, DOUBT], 3, [VISITED[0], _visit('blocked')], False),
    ([FULL, DOUBT, MISSING], 3, VISITED, False),
    ([FULL, DOUBT, DOUBT, MISSING], 3, VISITED, False),
    ([FULL, DOUBT], 3, VISITED, False),  # One is still to be found.
    ([DOUBT, DOUBT, DOUBT], 3, VISITED, False),  # The condition is in doubt for all of them.
    ([DOUBT, DOUBT, DOUBT], 3, [*VISITED, _read('look', 'https://stay.test/0')], True),
])
def test_only_doubts_end_the_search_after_a_visit(prices, minimum, results, settled):
    assert _settled(prices, results, minimum=minimum) is settled


def test_a_price_from_a_list_of_search_results_is_still_looked_up():
    assert not _settled([FULL, DOUBT, DOUBT], [_read('pages', RESULTS), _visit()], minimum=3, page=RESULTS)
    assert not _settled([FULL, DOUBT, DOUBT], VISITED, minimum=3, page='https://stay.test/never-opened')


@pytest.mark.parametrize('time', [{}, {'start_time': '19:00', 'end_time': '20:00', 'timezone': 'UTC'}])
def test_an_item_of_another_day_does_not_count(time):
    window = {'start': '2027-02-05', 'end': '2027-02-05', **time}
    assert _settled([FULL, DOUBT, DOUBT], VISITED, minimum=3, window=window)
    assert not _settled([FULL, DOUBT, DOUBT], VISITED, minimum=3, window=window, wrong='day')


@pytest.mark.parametrize('condition', [True, False])
def test_a_price_for_other_days_or_people_is_no_doubt(condition):
    assert not _settled([FULL, DOUBT, DOUBT], [*VISITED, _read('look', LIST)], minimum=3, wrong='scope', condition=condition)


@pytest.mark.parametrize(('only_for', 'other'), [
    (None, False), ('3月3日', True),
    ('2 名', False),  # The request asks for just that, so the doubt is about something else.
    ('税は不明', False),  # The page does not say it.
])
def test_the_page_answer_keeps_that_a_price_is_for_other_days(only_for, other):
    from datetime import date

    from nullion.page_answer import PageEvidence, answer_items, readable_items

    _, outcomes = _list([DOUBT], minimum=1)
    text = '宿0\n447 €\n3月3日\n2 名'
    read = _read('r', LIST)
    read.output['documents'][0].update(text=text, text_length=len(text))
    fact = {'field': 'price', 'text': '447 €', 'page': 'P1', 'quote': '447 €', 'status': 'partial', **({'only_for': only_for} if only_for else {})}
    rows = readable_items([{'outcome': 'stays', 'name': '宿0', 'links': [], 'facts': [fact]}], outcomes)
    item, = answer_items(rows, outcomes, {'r': read}, PageEvidence([read], request='宿 2 名'), slots=(), today=date(2027, 1, 2), zone='UTC')
    price = item.presentation.fields[1]
    assert price.value is None and price.statement == '447 €' and price.other_scope is other


def test_a_page_of_search_results_is_not_the_read_after_the_visit():
    assert not _settled([DOUBT] * 3, [*VISITED, _read('look', RESULTS)], minimum=3)


def test_other_open_work_keeps_going():
    items, outcomes = _list([FULL, DOUBT, DOUBT], minimum=3)
    outcomes['file'] = {'required': True, 'status': 'pending', 'kind': 'artifact'}
    assert _second_round(items, outcomes, ResearchBudget(), None, VISITED) == (False, False)


@pytest.mark.parametrize('visited', [True, False])
def test_the_decision_neither_reads_nor_plans_again(visited):
    items, outcomes = _list([FULL, DOUBT, DOUBT, DOUBT], minimum=3)
    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                            independent_batch=('pages', 'independent_pages')), lambda _: None)
    results = VISITED if visited else VISITED[:1]
    with research_context() as budget:
        decision = _decide_itemized_follow_up(
            {}, set(), outcomes, tools, budget, results, {}, verified_items=items, request='宿',
            continuation=_ItemizedContinuation(turn={'tool_results': results}, reviewing_candidates=False,
                                               lookup_route='browser', has_iteration=True))
    assert decision['selected'] is None
    assert bool(decision.get('replan')) is not visited


@settings(max_examples=150, deadline=None)
@given(st.lists(st.sampled_from([FULL, DOUBT, MISSING]), min_size=1, max_size=6), st.integers(1, 5), st.booleans())
def test_a_missing_detail_or_a_short_list_never_counts_as_a_doubt(prices, minimum, looked):
    results = [*VISITED, _read('look', 'https://stay.test/0')] if looked else VISITED
    before = _settled(prices, (), minimum=minimum)
    after = _settled(prices, results, minimum=minimum)
    if MISSING in prices or len(prices) < minimum:
        assert after is before
    elif prices.count(FULL) < minimum:
        assert after is (looked or FULL in prices)
