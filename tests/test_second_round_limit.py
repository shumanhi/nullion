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


@pytest.mark.parametrize('index', [0, 1, 2])
def test_a_row_runs_from_the_name_to_its_last_own_link(index):
    text, links = _shop(ROWS)
    name, rating, count, price, _ = ROWS[index]
    (start, stop), linked = _row(text, links, name)
    assert text[start:stop] == f'{name}\n{rating}\n{count}\n{price}'
    assert [text[slice(*words)] for words in linked] == [count, price]


@pytest.mark.parametrize('change', ['no_links', 'name_only', 'name_twice', 'missing_text', 'rows_joined', 'other_page'])
def test_an_unclear_row_has_no_answer(change):
    text, links = _shop(ROWS)
    if change == 'no_links':
        links = None
    elif change == 'name_only':
        links = [links[0], *links[3:]]
    elif change == 'name_twice':
        links = [*links, links[0]]
    elif change == 'missing_text':
        links[1] = {**links[1], 'text': '(71)'}
    elif change == 'rows_joined':
        # The first item's price is only shown after the next item's name.
        text = text.replace('$25.99', '', 1)
    elif change == 'other_page':
        links[1:3] = [{**link, 'url': 'https://ads.test/x'} for link in links[1:3]]
    assert _row(text, links, ROWS[0][0]) is None


@pytest.mark.parametrize(('text', 'links'), [
    # The first item is sold out, and its "Buy" link shows no words of its own.
    ('Dune\nSold out\nEmma\n$9.99\nBuy\nCoral\n$9.99\nBuy', [('Dune', 'a'), ('Buy', 'a'), ('Emma', 'b'), ('Buy', 'b')]),
    ('光の庭\n品切れ\n夜の海\n¥990\n買う', [('光の庭', 'a'), ('買う', 'a'), ('夜の海', 'b'), ('買う', 'b')]),
    # One page holds every item, so only the place on it tells them apart.
    ('Dune\nSold out\nEmma Two\n$9.99', [('Dune', '#a'), ('$9.99', '#b')]),
    # The first item's own count is written differently, and the next name shares its line.
    ('Dune\n70 reviews\n$5\nEmma (Paperback)\n$9.99\n(70)', [('Dune', 'a'), ('(70)', 'a'), ('Emma', 'b')]),
    ('光の庭\n品切れ\n夜の海（上）\n¥990\n買う', [('光の庭', 'a'), ('買う', 'a'), ('夜の海', 'b'), ('買う', 'b')]),
    # A short label is not part of a longer value.
    ('Dune\n$25.99\nEmma\n5', [('Dune', 'a'), ('5', 'a'), ('Emma', 'b')]),
])
def test_a_row_never_reaches_into_the_next_item(text, links):
    from nullion.evidence_alignment import linked_row

    links = [{'text': label, 'url': f'https://shop.test/{place}'} for label, place in links]
    assert linked_row(text, links, 0, len(text.splitlines()[0])) is None


@pytest.mark.parametrize(('row', 'label'), [('4.1(70)', '(70)'), ('US$25.99', '$25.99'), ('Reviews:70', 'Reviews:')])
def test_a_label_can_touch_the_words_beside_it(row, label):
    from nullion.evidence_alignment import linked_row

    text = f'Dune\n{row}\nEmma\n$9.99'
    links = [{'text': t, 'url': f'https://shop.test/{p}'} for t, p in (('Dune', 'a'), (label, 'a'), ('Emma', 'b'))]
    (start, stop), _ = linked_row(text, links, 0, 4)
    assert text[start:stop].endswith(label) and 'Emma' not in text[start:stop]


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


@pytest.mark.parametrize('name', [ROWS[0][0], ROWS[1][0]])
def test_a_price_shown_by_two_products_counts_from_the_named_row(name):
    assert _projected('$25.99', name)[0] == ['$25.99']


def test_a_repeated_price_from_another_row_stays_unconfirmed():
    values, diagnostics = _projected('$25.99', ROWS[2][0])
    assert values == [None]
    assert diagnostics['unpublished_fields'][0]['reason'] == 'quote_ambiguous'


def test_words_the_item_does_not_link_stay_unconfirmed():
    """An advert without links can sit inside a row, so a place in the row proves nothing."""
    name, other = ROWS[0][0], ROWS[1][0]
    text = f'{name}\nLampe solaire\n$9.99\n$25.99\n{other}\n$9.99\n$25.99'
    links = [{'text': label, 'url': row[4]} for row in ROWS[:2] for label in (row[0], '$25.99')]
    assert _projected('$9.99', name, shop=(text, links))[0] == [None]
    assert _projected('$25.99', name, shop=(text, links))[0] == ['$25.99']


@pytest.mark.parametrize('urls', [
    (SHOP, SHOP), (SHOP + '#', SHOP + '#'), ('https://shop.test/p', 'https://shop.test/p'),
    ('https://shop.test/p', 'https://shop.test/p#l'), ('https://shop.test/p#s', 'https://shop.test/p#l')])
def test_items_that_share_an_address_do_not_share_a_price(urls):
    names = [row[0] for row in ROWS]
    text = f'{names[2]}\n$9.99\n{names[0]}\nSold out\n{names[1]}\n$9.99'
    links = [{'text': names[2], 'url': 'https://shop.test/c'}, {'text': '$9.99', 'url': 'https://shop.test/c'},
             {'text': names[0], 'url': urls[0]}, {'text': names[1], 'url': urls[1]}, {'text': '$9.99', 'url': urls[1]}]
    assert _projected('$9.99', names[0], shop=(text, links))[0] == [None]


def test_a_row_that_names_another_item_is_no_proof():
    assert _projected('$25.99', ROWS[0][0], context=ROWS[1][0])[0] == [None]


def test_a_capture_that_mixes_moments_cannot_name_a_row():
    assert _projected('$25.99', ROWS[0][0], atomic=False)[0] == [None]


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


def _items(values, issue=None, *, minimum=None, note=None):
    from nullion.research_item_review import _FieldReview, _VerifiedResearchItem
    from nullion.research_presentation import ResearchItem, ResearchItemField

    plan = {'minimum': minimum or len(values), 'allow_alternative_items': True, 'fields': [
        {'id': 'name', 'kind': 'fact', 'label': '名前', 'required': True, 'qualifies_item': True},
        {'id': 'price', 'kind': 'fact', 'label': '価格', 'required': True}]}
    rows = []
    for index, value in enumerate(values):
        fields = (ResearchItemField('名前', 'fact', f'品{index}'), ResearchItemField('価格', 'fact', value, statement=note if value is None else None))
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
