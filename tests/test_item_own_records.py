"""A repeated value counts from the item's own row, a price from its own list record, and never from another item's page."""
import pytest
from hypothesis import given, settings, strategies as st

from nullion.request_outcomes import register_field_reference
from nullion.tools import ToolResult
from tests.test_second_round_limit import ROWS, _projected

LIST = 'https://shop.test/s?q=樹脂'
WHITE, BLACK, OTHER = 'Eryone PP 白', 'Eryone PP 黒', 'Sunlu PP'
PLAN = {'list': {'itemized': {'allow_alternative_items': True, 'fields': [
    {'id': 'price', 'label': '価格', 'kind': 'fact'}, {'id': 'size', 'label': 'Size', 'kind': 'fact'}]}}}


@pytest.mark.parametrize(('context', 'shown'), [
    (None, True), ('(70)', True), ('4.1 out of 5', True), (ROWS[0][0], True),
    (ROWS[1][0], False), ('3.6 out of 5', False), ('(6)', False)])
def test_a_repeated_value_counts_when_its_context_is_in_the_items_own_row(context, shown):
    assert _projected('$25.99', ROWS[0][0], context=context or '$25.99')[0] == (['$25.99'] if shown else [None])


@settings(max_examples=60, deadline=None)
@given(st.permutations(range(3)), st.lists(st.integers(1, 2), min_size=3, max_size=3), st.integers(0, 2), st.integers(0, 2))
def test_a_repeated_price_is_only_ever_shown_for_an_item_that_has_it(order, prices, item, cited):
    from tests.test_second_round_limit import _shop

    rows = [(*row[:3], f'${price}.99', row[4]) for row, price in zip(ROWS, prices)]
    value = rows[cited][3]
    if prices.count(prices[cited]) < 2:
        return  # One place on the page is not a repeated value.
    shown = _projected(value, rows[item][0], shop=_shop([rows[i] for i in order]), context=value)[0]
    assert shown == [None] or value == rows[item][3]
    if value == rows[item][3]:
        assert shown == [value]


def _address(name, session, path=None):
    return f'https://shop.test/{path or [WHITE, BLACK, OTHER].index(name)}/item?session={session}'


def _relisted(item, cited, *, records=None, links=None, opened=None, second_list=LIST, site=LIST, also=()):
    """The first read lists records. The second shows the same list with new links, and one of them is opened."""
    records = records or [(name, _address(name, 1)) for name in (WHITE, BLACK, OTHER)]
    links = links or [(name, _address(name, 2)) for name in (WHITE, BLACK, OTHER)]
    asked, page = opened or (_address(item, 2), _address(item, 2) + '&size=1')
    first = ToolResult('first', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': [], 'items': [
            {'title': name, 'url': url, 'canonical_url': url, 'source_page_url': site, 'price_text': '$25.99'} for name, url in records],
        'pages': [{'status': 'completed', 'requested_url': site, 'page_url': site, 'read_kind': 'items'},
                  *({'status': 'completed', 'requested_url': a, 'page_url': b, 'read_kind': 'text'} for a, b in also)]})
    second = ToolResult('second', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'items': [], 'documents': [
            *({'url': b, 'document_title': item, 'text': item, 'links': [], 'atomic_text_capture': True} for _, b in also),
            {'url': second_list, 'document_title': 'Results', 'text': '\n'.join(name for name, _ in links),
             'links': [{'text': name, 'url': url} for name, url in links], 'atomic_text_capture': True},
            {'url': page, 'document_title': item, 'observed_title': item, 'text': item, 'links': [], 'atomic_text_capture': True}],
        'pages': [{'status': 'completed', 'requested_url': second_list, 'page_url': second_list, 'read_kind': 'text'},
                  {'status': 'completed', 'requested_url': asked, 'page_url': page, 'read_kind': 'text'}]})
    publication = PublicationEvidence()
    price = register_field_reference(first, f'/items/{cited}/price_text', '$25.99', publication=publication)
    page_at = len(also) + 1
    title = register_field_reference(second, f'/documents/{page_at}/observed_title', item, publication=publication)
    url = register_field_reference(second, f'/documents/{page_at}/url', page, publication=publication)
    publication.admit([price, title, url])
    items = _project_itemized_research([{'outcome': 'list', 'title': {'evidence_ref': title}, 'fields': [
        {'id': 'price', 'statement': '$25.99', 'publication_status': 'supported', 'evidence': {'evidence_ref': price, 'quote': '$25.99'}}]}],
        PLAN, {'first': first, 'second': second}, publication=publication)
    return [row.presentation.fields[0].value for row in items]


def test_a_price_record_belongs_to_the_page_its_link_opened_after_the_link_changed():
    assert _relisted(WHITE, 0) == ['$25.99']


def test_another_colours_price_record_is_refused():
    assert _relisted(WHITE, 1) in ([None], [])


@pytest.mark.parametrize('change', ['same_path', 'same_name', 'renamed', 'other_list', 'other_landing', 'linked_twice'])
def test_an_unclear_price_record_is_refused(change):
    options = {}
    if change == 'same_path':  # Only the query tells these items apart, and the site changes it.
        paths = [(name, _address(name, 1, 'p')) for name in (WHITE, BLACK, OTHER)]
        links = [(name, _address(name, 2, 'p')) for name in (WHITE, BLACK, OTHER)]
        options = {'records': paths, 'links': links, 'opened': (links[0][1], links[0][1] + '&size=1')}
    elif change == 'same_name':
        options = {'records': [(WHITE, _address(WHITE, 1)), (WHITE, _address(BLACK, 1))]}
    elif change == 'renamed':
        options = {'records': [(OTHER, _address(WHITE, 1)), (BLACK, _address(BLACK, 1))]}
    elif change == 'other_list':
        options = {'second_list': 'https://shop.test/s?q=other'}
    elif change == 'other_landing':
        options = {'opened': (_address(BLACK, 2), _address(BLACK, 2) + '&size=1')}
    elif change == 'linked_twice':
        options = {'links': [(WHITE, _address(WHITE, 2)), (WHITE, _address(WHITE, 3)), (BLACK, _address(BLACK, 2))],
                   'opened': (_address(WHITE, 2), _address(WHITE, 2) + '&size=1')}
    assert _relisted(WHITE, 0, **options) in ([None], [])


@pytest.mark.parametrize('site', ['https://guide.test/best', 'https://www.shop.test/s?q=樹脂'])
@pytest.mark.parametrize('same_link', [False, True])
def test_a_list_on_another_site_gives_no_price_and_loses_no_answer(site, same_link):
    opened = (_address(WHITE, 1), _address(WHITE, 1) + '&size=1') if same_link else None
    assert _relisted(WHITE, 0, site=site, second_list=site, opened=opened) in ([None], [])


def test_the_records_own_landing_wins_over_a_later_link():
    """Only the query tells two variants apart, and the record's own link opened the other one."""
    own = _address(WHITE, 1)
    assert _relisted(WHITE, 0, also=[(own, own + '&landed=1')]) in ([None], [])


def _pages(invocation, names):
    documents = [{'url': _address(name, 1), 'document_title': name, 'observed_title': name, 'atomic_text_capture': True, 'links': [],
                  'text': f'{name}\n1kg\n$25.99'} for name in names]
    return ToolResult(invocation, 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'documents': documents,
        'pages': [{'status': 'completed', 'requested_url': d['url'], 'page_url': d['url'], 'read_kind': 'text'} for d in documents]})


@settings(max_examples=40, deadline=None)
@given(st.permutations([WHITE, BLACK]), st.permutations([WHITE, BLACK]), st.booleans())
def test_kept_items_never_swap_facts_from_a_new_read_of_their_pages(first_order, second_order, swap):
    """The next draft updates kept items by number, and a new read shows each item's page again."""
    first, second = _pages('one', first_order), _pages('two', second_order)
    publication = PublicationEvidence()
    refs = {}
    for read, order in ((first, first_order), (second, second_order)):
        for index, name in enumerate(order):
            for field, value in (('observed_title', name), ('url', _address(name, 1)), ('text', f'{name}\n1kg\n$25.99')):
                refs[read.invocation_id, name, field] = register_field_reference(
                    read, f'/documents/{index}/{field}', value, publication=publication)
    publication.admit(list(refs.values()))
    native = {'one': first, 'two': second}

    def item(name, read, field, quote):
        return {'id': field, 'statement': quote, 'publication_status': 'supported',
                'evidence': {'evidence_ref': refs[read, name, 'text'], 'quote': quote}}

    kept = _project_itemized_research([{'outcome': 'list', 'title': {'evidence_ref': refs['one', name, 'observed_title']},
        'fields': [item(name, 'one', 'size', '1kg')]} for name in (WHITE, BLACK)], PLAN, native, publication=publication)
    assert [row.presentation.title for row in kept] == [WHITE, BLACK]
    source = {WHITE: BLACK, BLACK: WHITE} if swap else {WHITE: WHITE, BLACK: BLACK}
    updated = _project_itemized_research([{'outcome': 'list', 'retained_item': number, 'fields': [item(source[name], 'two', 'price', '$25.99')]}
        for number, name in enumerate((WHITE, BLACK), 1)], PLAN, native, publication=publication, reviewed_slots=kept)
    assert [row.presentation.fields[0].value for row in updated] == [None if swap else '$25.99'] * 2
