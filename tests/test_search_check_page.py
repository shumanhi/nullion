"""An engine's own check in place of a result is no page that was read, and the engine rests for a while."""
from types import SimpleNamespace

import pytest

from nullion.agent_turn.discovery import _note_engine_answers
from nullion.plugins.browser_plugin import browser_config as config
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.plugins.browser_plugin.browser_reads import read_pages
from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
from nullion.plugins.browser_plugin.browser_tools import BrowserTools
from nullion.tools import ToolInvocation

ENGINE = 'https://one.test'
CHECK = f'{ENGINE}/goto?url=abc'
TEXT = 'Einen Moment, die Anfrage wird geprüft.'


class Backend:
    """Shows one document, wherever the address led."""
    def __init__(self, landed, text=TEXT, links=()):
        self.document = {'url': landed, 'text': text, 'links': list(links), 'link_coverage': {'scope_found': True}}

    async def navigate(self, session, url):
        pass

    async def run_js(self, session, script):
        return self.document['url'] if script == '() => location.href' else dict(self.document)

    async def close_session(self, session):
        pass


@pytest.fixture(autouse=True)
def engines(monkeypatch):
    monkeypatch.setenv('NULLION_BROWSER_SEARCH_ENGINES', f'{ENGINE}/find?q={{searchTerms}} https://two.test/find?q={{searchTerms}}')
    monkeypatch.setattr(config, '_refused_until', {})
    monkeypatch.setattr(config, '_empty_until', {})


def _read(backend, url):
    tools = BrowserTools(backend=backend, pool=BrowserSessionPool(), policy=BrowserPolicy())
    return read_pages(tools, ToolInvocation('r', 'browser_read_pages', 'operator', {
        'pages': [{'url': url, 'read_kind': 'text'}], 'independent_pages': True}))


def test_a_check_is_not_read_and_the_next_search_goes_elsewhere():
    result = _read(Backend(CHECK), CHECK)
    page = result.output['pages'][0]
    assert (page['status'], page['failure_reason']) == ('failed', 'search_check') and TEXT not in str(result.output)
    _note_engine_answers([result])
    assert config.browser_search_page('tee').startswith('https://two.test/')


@pytest.mark.parametrize('url, landed, text, links', [
    (CHECK, 'https://shop.test/a', TEXT, ()),                                 # The link led to its result.
    ('https://shop.test/a', 'https://shop.test/a', TEXT, ()),                 # A short page of any other site.
    (CHECK, CHECK, 'Lang. ' * 400, ()),
    (CHECK, CHECK, TEXT, ({'url': 'https://shop.test/a', 'text': 'Laden'},)),
    (f'{ENGINE}/find?q=tee', f'{ENGINE}/find?q=tee', 'Keine Treffer', ()),    # A search without results is an answer.
])
def test_everything_else_stays_a_page(url, landed, text, links):
    page = _read(Backend(landed, text, links), url).output['pages'][0]
    assert page['status'] == 'completed'
    _note_engine_answers([SimpleNamespace(tool_name='browser_read_pages', status='completed', error=None, invocation_id='r', output={'pages': [page]})])
    assert config.browser_search_page('tee').startswith(ENGINE)


MENU = [{'url': f'{ENGINE}/{name}', 'text': name} for name in ('すべて', '画像', '動画', '地図', '規約')]


@pytest.mark.parametrize('text, links, status', [
    ('すべて画像動画地図\nもっと\n規約', MENU, 'failed'),
    ('すべて画像動画地図\n「茶」に一致する結果は見つかりませんでした。\n規約', MENU, 'completed'),
    ('すべて画像動画地図\n緑茶の店\n宇治の新茶、送料無料でお届けします\n規約', [*MENU, {'url': 'https://shop.test/a', 'text': '緑茶の店'}], 'completed')])
def test_a_results_page_with_only_its_menu_is_not_read(text, links, status):
    from nullion.plugins.browser_plugin.browser_reads import results_missing

    url = f'{ENGINE}/find?q=tee'
    page = _read(Backend(url, text, links), url).output['pages'][0]
    assert page['status'] == status and results_missing({'text': text, 'links': links}) is (status == 'failed')
    assert page.get('failure_reason') == ('search_check' if status == 'failed' else None)
    # Another engine is asked next.
    _note_engine_answers([SimpleNamespace(tool_name='browser_read_pages', status='completed', error=None, invocation_id='r', output={'pages': [page]})])
    assert config.browser_search_page('tee').startswith('https://two.test/' if status == 'failed' else ENGINE)


@pytest.mark.parametrize('refused, expected', [(False, f'{ENGINE}/find?q=tee'), (True, None)])
def test_an_engine_that_only_showed_an_empty_page_is_asked_before_the_search_is_given_up(refused, expected):
    config.note_empty_results(f'{ENGINE}/find?q=kaffee')
    if refused:
        config.note_search_refusal(f'{ENGINE}/find?q=kaffee')
    # The other engine answered this search without results.
    assert config.untried_search_page('tee', ['https://two.test/find?q=tee']) == expected
    assert config.untried_search_page('tee', []).startswith('https://two.test/')


def test_engines_that_each_showed_an_empty_page_refused_nothing_and_rest_only_shortly(monkeypatch):
    for engine in (ENGINE, 'https://two.test'):
        config.note_empty_results(f'{engine}/find?q=tee')
    # Searches go on: only an engine that refused lets the plan's own pages take over.
    assert not config.search_engines_refusing()
    assert config.untried_search_page('kaffee', []).startswith(ENGINE)
    now = config.time.monotonic()
    monkeypatch.setattr(config, 'time', SimpleNamespace(
        monotonic=lambda: now + config.EMPTY_RESULTS_SECONDS + 1, time=config.time.time))
    config.note_search_refusal('https://two.test/find?q=tee')
    config.note_empty_results(f'{ENGINE}/find?q=tee')
    # An engine that showed an empty page is still asked before one that refused.
    assert config.browser_search_page('kaffee').startswith(ENGINE) and not config.search_engines_refusing()
    config.note_search_refusal(f'{ENGINE}/find?q=tee')
    assert config.search_engines_refusing()
