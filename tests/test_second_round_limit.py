"""A full list of answers gets one short round of improvement, and no page is opened twice."""
import time
from types import SimpleNamespace

import pytest

from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

SHOP = 'https://shop.test/s?q=filament'


def _shop(rows):
    """A results page. Each row is a name, a rating, a review count, a price and that item's page."""
    text, links = 'Results\n', []
    for name, rating, count, price, url in rows:
        text += f'{name}\n{rating}\n{count}\n{price}\nAdd to cart\n'
        links += [{'text': name, 'url': url}, {'text': count, 'url': url + '#reviews'}, {'text': price, 'url': url}]
    return text, links


ROWS = [
    ('Eryone PP White', '4.1 out of 5', '(70)', '$25.99', 'https://shop.test/a?q=1'),
    ('Eryone PP Black', '4.1 out of 5', '(70)', '$25.99', 'https://shop.test/b?q=1'),
    ('サンルー 樹脂', '3.6 out of 5', '(6)', '$27.06', 'https://shop.test/c?q=1'),
]


def _row(text, links, name):
    from nullion.evidence_alignment import linked_row

    start = text.index(name)
    return linked_row(text, links, start, start + len(name))


def _projected(price, name, *, atomic=True, shop=None, context=None):
    from nullion.request_outcomes import (
        _project_itemized_research, register_excerpt_reference, register_field_reference)
    from nullion.research_evidence_nodes import PublicationEvidence

    text, links = shop or _shop(ROWS)
    urls = [row[4] for row in ROWS]
    documents = [{'url': SHOP, 'document_title': 'Results', 'text': text, 'links': links, 'atomic_text_capture': atomic},
                 *({'url': row[4], 'document_title': row[0], 'observed_title': row[0], 'text': row[0] + '\nAbout this item',
                    'links': [], 'atomic_text_capture': True} for row in ROWS)]
    read = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': documents,
        'pages': [{'page_url': url, 'requested_url': url, 'status': 'completed', 'read_kind': 'text'} for url in (SHOP, *urls)]})
    publication = PublicationEvidence()
    body = register_excerpt_reference(read, '/documents/0/text', 0, text, publication=publication)
    index = [row[0] for row in ROWS].index(name) + 1
    title = register_field_reference(read, f'/documents/{index}/observed_title', name, publication=publication)
    publication.admit([body, title])
    diagnostics = {}
    items = _project_itemized_research(
        [{'outcome': 'list', 'title': {'evidence_ref': title}, 'fields': [
            {'id': 'price', 'statement': price, 'publication_status': 'supported',
             'evidence': {'evidence_ref': body, 'quote': price, 'context': context or name}}]}],
        {'list': {'itemized': {'allow_alternative_items': True, 'fields': [{'id': 'price', 'label': 'Price', 'kind': 'fact'}]}}},
        {'read': read}, publication=publication, diagnostics=diagnostics)
    return [field.statement or field.value for item in items for field in item.presentation.fields], diagnostics


@pytest.mark.parametrize(('asked', 'direct', 'reused'), [
    ('https://shop.test/a?q=1', None, True), ('https://shop.test/a?q=1&th=1', None, True),
    ('https://shop.test/a?q=1&th=1', 'failed', False), ('https://shop.test/other', None, False),
])
def test_a_moved_page_is_not_opened_again(asked, direct, reused):
    from nullion.plugins.browser_plugin.browser_reads import reusable_text_pages
    from nullion.tools import ToolInvocation

    first, moved = 'https://shop.test/a?q=1', 'https://shop.test/a?q=1&th=1'
    page = {'status': 'completed', 'read_kind': 'text', 'requested_url': first, 'page_url': moved, 'capture_id': 'c'}
    document = {'url': moved, 'capture_id': 'c', 'text': 'Price $25.99', 'text_length': 12, 'truncated': False, 'selector': None}
    output = {'result_kind': 'browser_page_collection', 'session_id': 's', 'pages': [page], 'documents': [document]}
    receipts = [ToolResult('one', 'browser_read_pages', 'completed', output)]
    if direct:
        receipts.append(ToolResult('two', 'browser_read_pages', 'failed', {**output, 'documents': [], 'pages': [
            {'status': direct, 'read_kind': 'text', 'requested_url': moved}]}))
    owner = SimpleNamespace(_policy=SimpleNamespace(is_allowed=lambda url: True), _session_id=lambda invocation: 's')
    ask = ToolInvocation('ask', 'browser_read_pages', 'operator', {'pages': [{'url': asked, 'read_kind': 'text'}]})
    found = reusable_text_pages(owner, ask, receipts)
    assert bool(found) is reused
    if reused:
        assert found.items[0]['reused_from']['invocation_id'] == 'one'


def _items(values, issue=None, *, minimum=None, note=None, kind=None):
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    plan = {'minimum': minimum or len(values), 'allow_alternative_items': True, 'fields': [
        {'id': 'name', 'kind': 'fact', 'label': '名前', 'required': True, 'qualifies_item': True},
        {'id': 'price', 'kind': 'fact', 'label': '価格', 'required': True},
        *([{'id': 'requested_kind', 'kind': 'fact', 'label': kind, 'required': False, 'requested_kind': True}] if kind else [])]}
    rows = []
    for index, value in enumerate(values):
        fields = (ResearchItemField('名前', 'fact', f'品{index}'), ResearchItemField('価格', 'fact', value, statement=note if value is None else None))
        fields += (ResearchItemField(kind, 'fact', kind),) if kind else ()
        item = ResearchItem(f'品{index}', f'https://shop.test/{index}', fields, '')
        rows.append(_VerifiedResearchItem(item, 'x', {}, _FieldReview.assess(plan, fields, None), ('x', item.source_url, ()),
                                          evidence_issues=(('price', issue),) if issue and value is None else ()))
    return tuple(rows), {'x': {'itemized': plan, 'description': '一覧', 'status': 'pending', 'required': True}}


@pytest.mark.parametrize(('note', 'minimum', 'used', 'expected'), [
    (None, 2, False, (True, False)), ('在庫により変動', 2, False, (True, True)),
    (None, 2, True, (True, True)), ('在庫により変動', 3, True, (False, False)),
])
def test_one_round_starts_only_for_details_that_could_still_be_found(note, minimum, used, expected):
    from nullion.agent_turn.discovery import _second_round
    from nullion.research_budget import ROUND_LOOKED_UP, ResearchBudget

    items, outcomes = _items(['$1', None], minimum=minimum, note=note)
    budget = ResearchBudget()
    if used:
        budget.continue_second_round(ROUND_LOOKED_UP)
    assert _second_round(items, outcomes, budget) == expected


def test_other_required_work_keeps_the_question_open():
    from nullion.agent_turn.discovery import _second_round
    from nullion.research_budget import ROUND_LOOKED_UP, ResearchBudget

    items, outcomes = _items(['$1'])
    outcomes['file'] = {'required': True, 'status': 'pending', 'kind': 'artifact'}
    assert _second_round(items, outcomes, ResearchBudget()) == (False, False)


@pytest.mark.parametrize('used', [False, True])
def test_the_follow_up_decision_ends_after_one_round(used):
    from nullion.agent_turn import discovery
    from nullion.research_budget import ROUND_LOOKED_UP, research_context

    items, outcomes = _items(['$1', None], 'quote_ambiguous')
    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                            independent_batch=('pages', 'independent_pages')), lambda _: None)
    with research_context() as budget:
        if used:
            budget.continue_second_round(ROUND_LOOKED_UP)
        decision = discovery._decide_itemized_follow_up(
            {}, set(), outcomes, tools, budget, [], {}, verified_items=items, request='一覧',
            continuation=discovery._ItemizedContinuation({}, False, 'browser', True))
    assert decision['list_complete']
    assert bool(decision.get('replan') or decision['selected']) is not used


def test_the_round_keeps_its_clock_across_a_restart(monkeypatch):
    from nullion import research_budget
    from nullion.research_budget import ROUND_LOOKED_UP, ResearchBudget, approved_research_usage

    budget = ResearchBudget()
    budget.activate()
    assert budget.second_round_remaining() is None and not budget.second_round_over()
    budget.continue_second_round(ROUND_LOOKED_UP)
    budget.second_round_started = time.monotonic() - 40
    started = budget.second_round_started
    budget.continue_second_round(ROUND_LOOKED_UP)
    assert budget.second_round_started == started
    restored = ResearchBudget()
    restored.restore(budget.usage())
    assert 15 < restored.second_round_remaining() <= 20
    monkeypatch.setattr(research_budget, 'SECOND_ROUND_SECONDS', 40.)
    assert restored.second_round_over()
    again = ResearchBudget()
    again.restore(approved_research_usage(budget.usage(), {'limits': {'native_calls': 1, 'model_calls': 1}}, 1))
    assert again.second_round_remaining() is None


@pytest.mark.parametrize(('values', 'named', 'reason', 'used', 'wanted'), [
    ([None, None], False, 'planned_reads_complete', False, [0, 1]),  # No item has the detail.
    (['$1', None], False, 'planned_reads_complete', False, None),    # One gap is only named.
    (['$1', None], True, 'planned_reads_complete', False, [1]),      # The user named the items.
    (['$1', '$2'], True, 'planned_reads_complete', False, None),
    ([None, None], False, 'native_call_limit', False, None),
    ([None, None], False, 'planned_reads_complete', True, None),
])
@pytest.mark.parametrize('own_page', [True, False])
def test_a_detail_that_the_planned_pages_left_open_is_looked_up_once(
        monkeypatch, values, named, reason, used, wanted, own_page):
    from dataclasses import replace
    from urllib.parse import parse_qs, urlsplit

    from nullion.agent_turn.discovery import _one_more_look
    from nullion.plugins.browser_plugin import browser_config
    from nullion.research_budget import research_context

    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES', 'https://one.test/find?q={searchTerms}')
    monkeypatch.setattr(browser_config, '_refused_until', {})
    items, outcomes = _items(values)
    pages = [f'https://shop.test/own/{index}' for index in range(len(values))]
    items = tuple(replace(item, linked_destinations=(page,)) for item, page in zip(items, pages))
    if named:
        subjects = [{'name': f'品{index}'} for index in range(len(values))]
        outcomes['x']['itemized'].update(requested_subjects=subjects, allow_alternative_items=False)
        items = tuple(_named(item, outcomes, f'品{index}') for index, item in enumerate(items))
    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                            independent_batch=('pages', 'independent_pages')), lambda _: None)
    with research_context() as budget:
        budget.activate()
        budget.finish_research(reason)
        if used:
            budget.read_again()
            budget.finish_research(reason)
        found = _one_more_look({'tool_registry': tools, 'tool_results': []}, outcomes, budget, items=items,
                               unopened=set(pages) if own_page else set())
    if wanted is None:
        assert found is None
        return
    opened = [page['url'] for page in found['pending_tool_batch'][0]['input']['pages']]
    if own_page:
        assert opened == [pages[index] for index in wanted] and found['public_read_batch'][0] == 'linked'
    else:
        assert [parse_qs(urlsplit(url).query)['q'][0] for url in opened] == [f'品{index} 価格' for index in wanted]
        assert found['public_read_batch'][0] == 'sources' and found['public_search_pages'] == tuple(opened)


def test_a_detail_that_the_page_left_unclear_starts_no_second_look():
    from nullion.agent_turn.discovery import _one_more_look
    from nullion.research_budget import research_context

    items, outcomes = _items([None, None], note='在庫により変動')
    with research_context() as budget:
        budget.activate()
        budget.finish_research('planned_reads_complete')
        assert _one_more_look({'tool_registry': ToolRegistry(), 'tool_results': []}, outcomes, budget, items=items,
                              unopened=set()) is None


def _named(item, outcomes, name):
    from dataclasses import replace

    from nullion.research_item_review import _FieldReview

    review = _FieldReview.assess(outcomes['x']['itemized'], item.presentation.fields, name)
    return replace(item, requested_subject=name, review=review)


@pytest.mark.parametrize('kind, profile, expected', [
    ('京都の茶碗の店', None, ['品0 京都の茶碗の店 価格', '品1 京都の茶碗の店 価格']),
    ('Töpferei in Graz', None, ['品0 Töpferei in Graz 価格', '品1 Töpferei in Graz 価格']),
    ('Töpferei Ringstraße 4711', 'Ringstraße 4711', ['品0 価格', '品1 価格']),  # A saved detail stays here.
    # Harmless alone, but with the number in the name it repeats the saved address.
    ('Töpferei an der Ringstraße', 'Ringstraße 1', ['品0 Töpferei an der Ringstraße 価格', '品1 価格']),
])
def test_the_search_for_a_detail_says_what_kind_of_thing_the_item_is(monkeypatch, kind, profile, expected):
    from urllib.parse import parse_qs, urlsplit

    from nullion.agent_turn.discovery import _one_more_look
    from nullion.plugins.browser_plugin import browser_config
    from nullion.research_budget import research_context

    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES', 'https://one.test/find?q={searchTerms}')
    monkeypatch.setattr(browser_config, '_refused_until', {})
    items, outcomes = _items([None, None], kind=kind)
    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                            independent_batch=('pages', 'independent_pages')), lambda _: None)
    turn = {'tool_registry': tools, 'tool_results': [], 'user_message': '店', 'tool_flow_context': {'user_profile_context': profile}}
    with research_context() as budget:
        budget.activate()
        budget.finish_research('planned_reads_complete')
        found = _one_more_look(turn, outcomes, budget, items=items, unopened=set())
    opened = [page['url'] for page in found['pending_tool_batch'][0]['input']['pages']]
    assert [parse_qs(urlsplit(url).query)['q'][0] for url in opened] == expected


def test_a_named_item_without_any_record_is_looked_up(monkeypatch):
    from urllib.parse import parse_qs, urlsplit

    from nullion.agent_turn.discovery import _one_more_look
    from nullion.plugins.browser_plugin import browser_config
    from nullion.research_budget import research_context

    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES', 'https://one.test/find?q={searchTerms}')
    monkeypatch.setattr(browser_config, '_refused_until', {})
    items, outcomes = _items(['$1', None])
    outcomes['x']['itemized'].update(requested_subjects=[{'name': '品0'}, {'name': 'Pot é'}], allow_alternative_items=False)
    outcomes['x']['itemized']['fields'][0]['presentation'] = 'item_identity'
    first = _named(items[0], outcomes, '品0')
    tools = ToolRegistry()
    tools.register(ToolSpec('browser_read_pages', 'Read', ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                            independent_batch=('pages', 'independent_pages')), lambda _: None)
    with research_context() as budget:
        budget.activate()
        budget.finish_research('planned_reads_complete')
        found = _one_more_look({'tool_registry': tools, 'tool_results': []}, outcomes, budget, items=(first,),
                               unopened=set())
    opened = [page['url'] for page in found['pending_tool_batch'][0]['input']['pages']]
    assert [parse_qs(urlsplit(url).query)['q'][0] for url in opened] == ['Pot é 価格']


@pytest.mark.parametrize('case, taken_over', [('open', True), ('has_items', False), ('action', False), ('confirmation', False)])
def test_the_site_worker_takes_over_only_for_an_unanswered_lookup(case, taken_over):
    from nullion.agent_turn.discovery import _one_more_look
    from nullion.research_budget import research_context

    page = 'https://catalogue.test/find/livre'
    scope = {'capabilities': ['web'], 'named_site_search_pages': [page]}
    plan = {**scope, **({'browser_action_confirmation': {'question': '予約？'}} if case == 'confirmation' else {})}
    results = [ToolResult('plan', 'request_tool_scope', 'completed', scope),
               ToolResult('read', 'browser_read_pages', 'completed', {'result_kind': 'browser_page_collection', 'documents': [{}],
                          'pages': [{'status': 'failed', 'failure_reason': 'source_error', 'requested_url': page}]})]
    items, listed = _items([None, '$1'])
    outcomes = listed if case == 'has_items' else {'o': {
        'kind': 'action' if case == 'action' else 'fact', 'required': True, 'description': '本はありますか', 'status': 'pending'}}
    tools = type('Tools', (ToolRegistry,), {'_delegate_tool_names': lambda self: {'browser_run_task'}})()
    turn = {'tool_registry': tools, 'tool_results': results, 'invocation_metadata': {'plan': {'arguments': plan}}}
    with research_context() as budget:
        budget.activate()
        budget.finish_research('planned_reads_complete')
        found = _one_more_look(turn, outcomes, budget, items=items if case == 'has_items' else (), unopened=set())
    taken = bool(found) and found['pending_tool_batch'][0]['name'] == 'request_tool_scope'
    assert taken is taken_over
    if taken:
        assert found['pending_tool_batch'][0]['input']['site_values'] == ['本はありますか']
