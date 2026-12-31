"""One page that several searches show takes one place in a batch while other pages wait."""
from types import SimpleNamespace

from hypothesis import given, settings, strategies as st
import pytest

from nullion.agent_turn import destinations
from nullion.agent_turn.destinations import _likely_repeats_last, _public_destination_batches
from nullion.tools import ToolResult, ToolSideEffectClass

ENGINE = 'https://finder.example/search'


@pytest.fixture(autouse=True)
def engine(monkeypatch):
    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES', ENGINE + '?q={searchTerms}')


def redirect(name):
    return f'https://finder.example/go#{name}'


def hits(rows):
    return {redirect(name): {'url': redirect(name), 'title': title, 'source_page_url': ENGINE + '?q=a'} for name, title in rows}


def chosen(rows, urls=None):
    found = hits(rows)
    return _likely_repeats_last(urls or tuple(found), found)


HOME = 'Nord\nhttps://nord.example\nWillkommen im Nordhaus'
EVENTS = 'Nord\nhttps://nord.example › termine\nTermine'


def test_the_same_result_of_another_search_waits():
    assert chosen([('a', HOME), ('b', HOME), ('c', EVENTS)]) == (redirect('a'), redirect('c'), redirect('b'))


def test_a_repeat_is_still_read_when_there_is_room():
    assert set(chosen([('a', HOME), ('b', HOME)])) == {redirect('a'), redirect('b')}


@pytest.mark.parametrize('direct', ['https://nord.example/', 'https://www.nord.example'])
def test_a_direct_link_and_a_redirect_that_shows_its_address(direct):
    other = 'https://sued.example/'
    rows = [('a', HOME)]
    assert chosen(rows, (direct, redirect('a'), other)) == (direct, other, redirect('a'))
    assert chosen(rows, (redirect('a'), direct, other)) == (redirect('a'), other, direct)


def test_other_pages_of_one_site_do_not_wait():
    rows = [('a', HOME), ('b', EVENTS), ('c', 'Nord\nhttps://nord.example › termine\nKarten')]
    assert chosen(rows) == tuple(map(redirect, 'abc'))
    urls = ('https://nord.example/termine', 'https://nord.example/?seite=2', *map(redirect, 'abc'))
    assert chosen(rows, urls) == urls


@given(st.lists(st.tuples(st.sampled_from([HOME, EVENTS, '南館\nhttps://minami.example › 地図\n地図', 'Sued\nhttps://sued.example\nSued']),
                          st.booleans()), max_size=12))
@settings(deadline=None)
def test_no_address_is_lost_and_every_result_keeps_its_first_place(rows):
    found = hits([(i, title) for i, (title, _) in enumerate(rows)])
    urls = tuple(redirect(i) if is_redirect else f'https://plain.example/{i}' for i, (_, is_redirect) in enumerate(rows))
    order = _likely_repeats_last(urls, found)
    assert sorted(order) == sorted(urls)
    titles = list(dict.fromkeys(found[url]['title'] for url in urls if url in found))
    plain = sum(url not in found for url in urls)
    first = order[:len(titles) + plain]
    assert [found[url]['title'] for url in first if url in found] == titles
    assert list(first) == [url for url in urls if url in first]


def test_a_batch_of_captured_searches_opens_other_pages_first(monkeypatch):
    spec = SimpleNamespace(name='browser_read_pages', side_effect_class=ToolSideEffectClass.READ, requires_approval=False,
                           independent_batch=('pages', 'independent_pages'))
    monkeypatch.setattr(destinations, '_tool_registry_names', lambda registry: {'browser_read_pages'})
    registry = SimpleNamespace(get_spec=lambda name: spec)
    budget = SimpleNamespace(limits=lambda: {'native_calls': 9}, native_calls=0, source_reservation=lambda name: ())
    searches = {ENGINE + '?q=nord': [('a', HOME), ('b', EVENTS)], ENGINE + '?q=haus': [('c', HOME), ('d', 'Sued\nhttps://sued.example\nSued')]}
    documents = [{'url': page, 'status': 'completed', 'publisher_collection': True, 'document_title': page.split('=')[1], 'text': HOME,
                  'links': [{'url': redirect(name), 'text': title, 'listing_content_link': True} for name, title in rows]}
                 for page, rows in searches.items()]
    output = {'result_kind': 'browser_page_collection', 'documents': documents,
              'pages': [{'page_url': page, 'requested_url': page, 'read_kind': 'text', 'status': 'completed'} for page in searches]}
    row = ToolResult('search', 'browser_read_pages', 'completed', output, None)
    urls = tuple(map(redirect, 'acbd'))
    call, = _public_destination_batches(urls, registry, budget, max_pages=3, results=(row,))
    assert [page['url'] for page in call['input']['pages']] == [redirect(name) for name in 'abd']


@pytest.mark.parametrize('place', ['https://orte.example/nord', 'https://orte.example/北'])
def test_the_same_page_with_other_tracking_in_its_address_waits(place):
    pages = [f'{place}?from=x&m=1', f'{place}?from=x&m=1&review=a', f'{place}?from=x&m=1&review=b', f'{place}?from=x']
    others = ['https://nord.example/termine', 'https://sued.example/']
    assert chosen([], (*pages, *others)) == (pages[0], *others, *pages[1:])


@pytest.mark.parametrize('pages', [
    [f'https://laden.example/artikel?lang=de&id={number}' for number in range(3)],
    ['https://laden.example/artikel', *(f'https://laden.example/artikel?id={number}' for number in range(3))],
    [f'https://laden.example/s?k={word}&ref=x' for word in ('lampe', 'ランプ')],
    [f'https://laden.example/schuhe?name=groesse&wert={size}' for size in ('5', '6')],
    ['https://kino.example/karten?film=1&zeit=17', 'https://kino.example/karten?film=1&zeit=19'],
    ['https://orte.example/suche?ort=x&art=cafe', 'https://orte.example/suche?ort=x&wort=cafe'],
    [f'https://app.example/#/termin/{number}' for number in range(3)],
    [f'https://app.example/?lang=de#!/{name}' for name in ('a', '北')],
    ['https://orte.example/nord?from=x', 'https://orte.example/sued?from=x'],
    ['https://finder.example/search?q=a', 'https://finder.example/search?q=b']])
def test_another_value_in_the_address_is_another_page(pages):
    urls = (*pages, 'https://sued.example/')
    assert chosen([], urls) == urls
