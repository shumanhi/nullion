"""Real chat/SQLite and shared Chromium page reads with external provider fixtures."""
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')


@pytest.mark.parametrize('execution', ['off', 'on'], ids=['direct', 'code-mode'])
def test_overlapping_page_batches_reuse_only_verified_current_captures(tmp_path, monkeypatch, execution, record_property):
    from collections import Counter
    from fastapi.testclient import TestClient
    from playwright.sync_api import sync_playwright
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.conversation_history_tools import _chat_history_search_result
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_config import nullion_runtime_home
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.search_coverage import observed_source_urls
    from nullion.tools import ToolInvocation, ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.e2e.test_web_surface_contracts import _free_port
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    port = _free_port()
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'cdp')
    monkeypatch.setenv('NULLION_BROWSER_CDP_URL', f'http://127.0.0.1:{port}')
    monkeypatch.setenv('NULLION_CODE_MODE', execution)
    monkeypatch.setenv('NULLION_BROWSER_WORKER_PYTHON', sys.executable)
    browser_home = nullion_runtime_home()
    visits = Counter()
    lock = threading.Lock()

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == '/favicon.ico':
                self.send_response(204)
                self.end_headers()
                return
            with lock:
                visits[self.path] += 1
                count = visits[self.path]
            time.sleep(.2)
            ident = 'missing' if self.path == '/b' and count == 1 else 'report'
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.end_headers()
            self.wfile.write(f'<main id="{ident}"><h1>検査結果 {self.path}</h1><p>測定値 {count}</p></main>'.encode())

        def log_message(self, *args):
            pass

    site = ThreadingHTTPServer(('127.0.0.1', 0), Site)
    threading.Thread(target=site.serve_forever, daemon=True).start()
    base = f'http://page-reuse.test:{site.server_port}'
    page_a = {'url': f'{base}/a', 'read_kind': 'text', 'max_text_chars': 1000}
    page_b = {'url': f'{base}/b', 'read_kind': 'text', 'selector': '#report'}
    page_c = {'url': f'{base}/c', 'read_kind': 'text'}
    bigger_a = {**page_a, 'max_text_chars': 7000}
    narrower_a = {**page_a, 'selector': '#report'}

    class Model:
        step = 0

        def create(self, **kwargs):
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            self.step += 1
            scope = {'capabilities': ['web'], 'tool_names': ['browser_read_pages'],
                     'required_tool_names': ['browser_read_pages']}
            if self.step in {1, 6}:
                return call('request_tool_scope', {**scope, **({'research_refresh': True} if self.step == 6 else {})})
            batches = {2: [page_a, page_b], 3: [page_b, bigger_a, page_c],
                       4: [page_c, page_a, page_b, narrower_a], 5: [page_b, page_c], 7: [page_a], 8: [page_a]}
            if self.step in batches:
                args = {'pages': batches[self.step], 'independent_pages': True}
                if execution == 'on':
                    reply = call('code_mode', {'tool_names': ['browser_read_pages'],
                        'code': f"call_tool('browser_read_pages', {args!r})"})
                else:
                    reply = call('browser_read_pages', args)
                reply['content'][0]['id'] = f'browser-batch-{self.step}'
                return reply
            assert self.step == 9
            assert '測定値 3' in json.dumps(kwargs['messages'], ensure_ascii=False)
            return text(f'検査結果の測定値は3です。 [検査結果]({base}/a)')

    try:
        with sync_playwright() as pw:
            browser = pw.chromium.launch_persistent_context(str(tmp_path/'profile'), headless=True, channel='chromium',
                args=[f'--remote-debugging-port={port}', '--host-resolver-rules=MAP page-reuse.test 127.0.0.1',
                      '--no-proxy-server'],
                ignore_default_args=['--disable-extensions'])
            try:
                model = Model()
                registry = ToolRegistry()
                register_browser_tools(registry, policy=BrowserPolicy(), model_client_getter=lambda: model)
                with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
                    started = time.monotonic()
                    response = client.post('/api/chat', json={'text': '検査結果を照合してください。',
                                           'conversation_id': 'web:reused-page-batches'})
                    elapsed = time.monotonic() - started
                events = runtime.store.list_conversation_events('web:reused-page-batches')
                turn, = [event for event in events if event['event_type'] == 'conversation.chat_turn']
                assert response.status_code == 200 and '検査結果' in response.json()['text'], (
                    response.text, model.step, visits, [(row['tool_name'], row['status'], row['output'].get('reason'),
                    row['output'].get('validation_errors')) for row in turn['tool_results']])
                receipts = [row for row in turn['tool_results'] if row['tool_name'] == 'browser_read_pages']
                assert turn['response_fulfilled'] is True
                first, overlap, changed, all_reused, refresh, last_reused = receipts
                assert [row['status'] for row in first['output']['pages']] == ['completed', 'failed']
                assert [row.get('reused_from', {}).get('invocation_id') for row in overlap['output']['pages']] == [
                    None, first['invocation_id'], None]
                assert observed_source_urls(overlap['output']) == (f'{base}/b', f'{base}/c')
                assert [row.get('reused_from', {}).get('invocation_id') for row in changed['output']['pages']] == [
                    overlap['invocation_id'], first['invocation_id'], overlap['invocation_id'], None]
                assert observed_source_urls(all_reused['output']) == ()
                assert all_reused['response_requirements']['_native_reused_observation']['external_read_executed'] is False
                assert all('reused_from' not in row for row in refresh['output']['pages'])
                assert last_reused['output']['pages'][0]['reused_from']['invocation_id'] == refresh['invocation_id']
                recalled = _chat_history_search_result(runtime=runtime, conversation_id='web:reused-page-batches',
                    invocation=ToolInvocation('recall', 'chat_history_search', 'web:reused-page-batches',
                                              {'browser_snapshot_max_age_seconds': 60}))
                assert recalled.output['source_invocation_id'] == refresh['invocation_id']
                assert '測定値 3' in recalled.output['page']['text']
                budget, = [event['usage'] for event in events if event['event_type'] == 'conversation.research_budget']
                assert budget['research_cache_hits'] == 7 and budget['research_native_calls'] == 6
                assert visits == {'/a': 3, '/b': 2, '/c': 1}
                record_property('overlapping_page_batches_elapsed_seconds', elapsed)
                assert elapsed < 8, elapsed
            finally:
                browser.close()
    finally:
        site.shutdown()
        site.server_close()


def test_text_only_browser_capture_keeps_title_and_scoped_heading_coverage():
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.set_content('<title>予約案内</title><h1>別の範囲</h1><main><p>本文</p><h2 hidden>非表示</h2></main>')
        capture = page.evaluate(text_links_script('main', capture_text=True, include_links=False))
        for selector in ('h2', '#absent'):
            missing = page.evaluate(text_links_script(selector, capture_text=True, include_links=False))
            assert missing['link_coverage']['scope_found'] is False and "text" not in missing
        page.set_content('<body hidden><p>Private</p></body>')
        hidden = page.evaluate(text_links_script(capture_text=True))
        assert hidden['link_coverage']['scope_found'] is False and 'Private' not in str(hidden)
        browser.close()
    parse_page_references(capture)
    assert capture['text'] == '本文' and capture['document_title'] == '予約案内'
    assert capture['headings'] == []
    assert capture['heading_coverage'] == {
        'scope_found': True, 'observed_count': 0, 'returned_count': 0, 'truncated': False}
    assert 'links' not in capture



def test_browser_capture_checks_all_readiness_conditions_in_the_captured_page():
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import text_links_script

    script = text_links_script('main', capture_text=True, ready_selector='#confirm', ready_text='予約可能')
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.set_content('<main><button id="confirm">予約可能</button><p>19:30</p></main>')
        page.locator('#confirm').wait_for(state='visible')
        assert page.evaluate(script)['readiness_matched'] is True

        page.locator('#confirm').evaluate("(element) => element.innerText = '予約終了'")
        changed = page.evaluate(script)
        assert changed['readiness_matched'] is False
        assert '予約終了' in changed['text'] and '予約可能' not in changed['text']
        browser.close()


def test_native_browser_capture_preserves_visible_table_rows():
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import _captured_table, _parse_captured_listings, text_links_script

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.set_content('''<main><table>
          <tr><th>展示</th><th>開始日</th></tr>
          <tr><td><a href="/one">鏡の向こう</a></td><td>5日</td></tr>
          <tr hidden><td>非表示</td><td>16日</td></tr>
          <tr><td><span>空を描く</span></td><td>012</td></tr>
        </table><article><div>
          <h2>鏡の向こう</h2><p>5日</p><p hidden>非表示</p><p>地元の合唱団が演奏します。</p>
          <h2>空を描く</h2><p>作家による作品解説があります。</p>
          <h2>湖畔の庭</h2><p>最終日まで屋外展示を行います。</p>
        </div></article></main>''')
        capture = page.evaluate(text_links_script('main', capture_text=True, capture_sections=True))
        page.set_content('<main><table><tr><th></th><th>項</th><th>甲</th><th>乙</th></tr>' +
                         '<tr><td>行</td><td>幅</td><td colspan="2">012</td></tr>' * 45 +
                         '<tr><th rowspan="2">仕様</th><th>幅</th><td colspan="2">004</td></tr>'
                         '<tr><th>重量</th><td>10</td><td>20</td></tr></table></main>')
        merged = page.evaluate(text_links_script('main', capture_text=True, capture_sections=True))
        assert _captured_table(merged['reference_markup'])['table_text'].endswith(
            '仕様\t幅\t004\t004\n仕様\t重量\t10\t20')
        page.set_content("""<main><h1>本屋</h1><table>
            <tr><th scope="row">電話</th><td>012</td></tr>
            <tr><th scope="row">住所</th><td>中央区三丁目</td></tr>
            </table><p>月曜日休業</p></main>""")
        detail = page.evaluate(text_links_script('main', capture_text=True, capture_sections=True))
        assert _captured_table(detail['reference_markup']) == {
            'table_text': '電話\t012\n住所\t中央区三丁目',
            'table_headers': [{'offset': 0, 'columns': [], 'row_headers': True}],
        }
        # A page can mark its labels with a role instead of a TH.
        labels = '<main><table>{}</table></main>'
        spec = '<tr><td role="rowheader">電話</td><td>012</td></tr><tr><td role="rowheader">住所</td><td>中央区</td></tr>'
        compared = '<tr><td role="rowheader">電話</td><td>012</td><td>034</td></tr>'
        plain = '<tr><td>電話</td><td>012</td></tr>'
        for rows, marked in ((spec, True), (compared, False), (plain, False)):
            page.set_content(labels.format(rows))
            markup = page.evaluate(text_links_script('main', capture_text=True, capture_sections=True))['reference_markup']
            header, = _captured_table(markup)['table_headers']
            assert header.get('row_headers', False) is marked
        browser.close()
    assert _captured_table(capture['reference_markup']) == {
        'table_text': '展示\t開始日\n鏡の向こう\t5日\n空を描く\t012',
        'table_headers': [{'offset': 0, 'columns': ['展示', '開始日']}],
    }
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

    _parse_captured_listings(parse_page_references(capture), capture["url"])
    assert capture['section_records'][0] == {'title': '鏡の向こう', 'detail': '5日\n地元の合唱団が演奏します。'}
    assert capture['section_records'][1]['detail'] == '作家による作品解説があります。'


def test_browser_read_keeps_external_labels_with_headerless_tables():
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import _captured_table, text_links_script
    from nullion.source_context_projection import compact_native_document_evidence

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.set_content("""<main><div><span>機種 AX-120</span>
            <table><tr><td>幅</td><td>340 mm</td></tr></table></div>
            <div><span>機種 AX-125</span>
            <table><tr><td>幅</td><td>420 mm</td></tr></table></div></main>""")
        snapshot = page.evaluate(text_links_script('main', capture_text=True, capture_sections=True))
        browser.close()
    doc = {'url': 'https://example.test/manual', 'document_title': '仕様', 'text': snapshot['text'],
           'atomic_text_capture': True, 'truncated': False, **_captured_table(snapshot['reference_markup'])}
    assert len(doc['table_headers']) == 2
    view = compact_native_document_evidence({'result_kind': 'browser_page_collection', 'documents': [doc]})
    window, = view['document_evidence'][0]['text_windows']
    assert window['json_pointer'] == '/documents/0/text'
    text = window['value']
    assert text.index('AX-120') < text.index('340 mm') < text.index('AX-125') < text.index('420 mm')


def test_rendered_table_retains_every_row_and_does_not_infer_headers():
    from nullion.plugins.browser_plugin.browser_reads import _captured_table

    markup = (
        "<table><thead><tr><th>Groupe</th><th>Période</th></tr>"
        "<tr><th>Rang</th><th>Valeur</th></tr></thead>"
        "<tbody><tr><td>A</td><td>004</td><td>€ 5</td></tr></tbody></table>"
        "<table><tr><td>首</td><td>001</td></tr><tr><td>次</td><td></td><td>3</td></tr></table>"
    )
    result = _captured_table(markup)
    assert result == {
        "table_text": "Groupe\tPériode\nRang\tValeur\nA\t004\t€ 5\n首\t001\n次\t\t3",
        "table_headers": [
            {"offset": 0, "columns": ["Groupe", "Période"]},
            {"offset": len("Groupe\tPériode\nRang\tValeur\nA\t004\t€ 5\n"), "columns": []},
        ],
    }


def test_native_capture_keeps_unlinked_listing_details_in_their_own_records():
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import _parse_captured_listings, text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.set_content("""<main>
          <h2>北会館</h2><div data-nullion-rendered="誤った時刻"></div><time>18:30</time><p hidden>23:00</p><p>入口</p><p>西</p><p>徒歩五分</p>
          <h2>南会館</h2><p>19:30</p>
          <section><h3>ほかの催し</h3><p>20:00</p></section>
        </main>""")
        capture = page.evaluate(text_links_script('main', capture_text=True, capture_sections=True))
        browser.close()
    _parse_captured_listings(parse_page_references(capture), capture["url"])
    assert capture['section_records'] == [
        {'title': '北会館', 'detail': '18:30\n入口\n西\n徒歩五分', 'page_section': True},
        {'title': '南会館', 'detail': '19:30', 'page_section': True},
        {'title': 'ほかの催し', 'detail': '20:00', 'page_section': True},
    ]


def test_browser_capture_keeps_complete_sections_of_oversized_article_within_transport():
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import _parse_captured_listings, text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        rows = ''.join(f'<h2>北会館</h2><p>{"あ" * 380}{i}</p>' for i in range(70))
        page.set_content(f'<main><article><h2><a href="https://example.test/a">西会館</a></h2>'
                         f'<p>駅の隣</p>{rows}</article></main>')
        capture = page.evaluate(text_links_script('main', capture_text=True, capture_sections=True))
        browser.close()
    assert sum(map(len, capture['listing_markup'])) <= 24000
    _parse_captured_listings(parse_page_references(capture), capture['url'])
    first, *others = capture['section_records']
    assert first == {'title': '西会館', 'detail': '駅の隣', 'url': 'https://example.test/a',
                     'listing_link_indices': [0]}
    assert 40 < len(others) < 70
    assert all(row['detail'] == 'あ' * 380 + str(i) for i, row in enumerate(others))
    assert capture['section_coverage']['truncated'] is True


def test_large_rendered_article_keeps_unlinked_siblings_when_one_link_was_selected():
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import _parse_captured_listings, text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        decoration = 'x' * 27000
        page.set_content(f"""<main><article data-decoration="{decoration}">
            <h2><a href="https://example.test/a">北会館</a></h2><p>中央区一丁目</p>
            <h2>西会館</h2><p hidden>別の住所</p><p>中央区二丁目</p>
            <h2>東会館</h2><p>中央区三丁目</p>
        </article></main>""")
        capture = page.evaluate(text_links_script('main', capture_text=True, capture_sections=True))
        assert decoration not in str(capture['listing_markup'])
        browser.close()
    capture = parse_page_references(capture)
    capture['section_records'] = [{'title': '北会館', 'url': 'https://example.test/a', 'detail': '中央区一丁目'}]
    _parse_captured_listings(capture, capture['url'], augment=True)
    assert capture['section_records'][1:] == [
        {'title': '西会館', 'detail': '中央区二丁目'}, {'title': '東会館', 'detail': '中央区三丁目'}]


def test_browser_capture_keeps_linked_cards_with_separate_heading_wrappers():
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import _parse_captured_listings, text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.set_content("""<main>
          <article><div><h2><a href="https://museum.test/north">北の展示</a></h2></div>
            <div><p>北会館</p><time>18:30</time></div></article>
          <article><div><h2><a href="https://museum.test/south">南の展示</a></h2></div>
            <div><p>南会館</p><time>19:30</time></div></article>
        </main>""")
        capture = page.evaluate(text_links_script('main', capture_text=True, capture_sections=True))
        browser.close()
    _parse_captured_listings(parse_page_references(capture), capture["url"])
    assert capture['section_records'] == [
        {'title': '北の展示', 'detail': '北会館\n18:30', 'url': 'https://museum.test/north', 'listing_link_indices': [0]},
        {'title': '南の展示', 'detail': '南会館\n19:30', 'url': 'https://museum.test/south', 'listing_link_indices': [1]},
    ]


@pytest.mark.parametrize('mode', ['homepage', 'article', 'article-id', 'faq', 'embedded-faq', 'faq-ids', 'faq-mixed', 'product', 'product-faq', 'group', 'collection', 'fragment-url', 'variant', 'id-only', 'url-only', 'product-video', 'ambiguous-url', 'rating', 'off-page', 'event', 'event-period', 'conflicting-events', 'event-listing', 'event-listing-items', 'event-listing-locality'])
def test_page_metadata_keeps_provenance_from_browser_capture_to_citation(mode):
    import asyncio

    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch, execute_page_batch
    from nullion.request_outcomes import _project_itemized_research
    from nullion.research_evidence_nodes import PublicationEvidence
    from nullion.research_presentation import render_research_items
    from nullion.retained_work_context import research_document_context
    from nullion.tools import ToolResult

    title = '機種 X220 Pro' if mode in {'group', 'product', 'product-faq', 'id-only', 'url-only', 'product-video'} else '遠い街の記録'
    url = 'https://review.test/film'
    subject = 'https://review.test/entities/film#movie'
    review = {'@type': 'Movie', 'url': url, 'name': title, '@id': subject, 'subjectPage': url,
              'aggregateRating': {'name': '批評家による評価', 'ratingValue': 91, 'bestRating': 100, 'reviewCount': 24}}
    other = {**review, 'url': 'https://review.test/another-film',
             '@id': 'https://review.test/entities/other#movie',
             'subjectPage': 'https://review.test/another-film', 'aggregateRating': {'ratingValue': 2}}
    records = [other, review] if mode == 'rating' else [other]
    if mode == 'homepage':
        url = 'https://review.test/'
        records = [{'@type': 'LocalBusiness', 'name': '朝の店', 'url': url.rstrip('/')}]
    if mode == 'article-id':
        records = [{'@type': 'Article', '@id': url + '#article', 'mainEntityOfPage': url}]
    if mode == 'article':
        records = [{'@type': 'Article', 'url': url, 'name': title, 'mainEntity': 'https://example.test/entity/1'}]
    if mode == 'embedded-faq':
        records = [{'@type': 'FAQPage', 'mainEntity': [{'@type': 'Question', 'name': n} for n in ('何時？', '場所？')]}]
    if mode.startswith('faq'):
        records = [{'@type': 'FAQPage', '@id': url + '/#faq', 'mainEntity': [
            {'@type': 'Question', 'name': '作品は？'}, {'@type': 'Question', 'name': '作者は？'}]}]
        if mode != 'faq':
            records[0]['@id'] = url
            records[0]['mainEntity'][0].update({'@id': url + '#first', 'mainEntityOfPage': url})
            if mode == 'faq-ids':
                records[0]['mainEntity'][1]['@id'] = url + '#second'
    if mode in {'group', 'product', 'product-faq', 'collection', 'fragment-url', 'variant', 'id-only', 'url-only', 'product-video', 'ambiguous-url'}:
        records = [{'@type': 'ProductGroup' if mode == 'group' else 'Product', 'name': title,
                    '@id': url + '#variant' if mode in {'variant', 'fragment-url'} else url,
                    'url': url + '?selection=2' if mode == 'variant' else url}]
        if mode == 'id-only':
            records[0].pop('url')
        if mode in {'url-only', 'product-video', 'ambiguous-url'}:
            records[0].pop('@id')
            if mode == 'product-video':
                records[0]['subjectPage'] = url + '#page'
                records.extend([{'@type': 'ItemPage', '@id': url + '#page', 'url': url},
                                {'@type': 'VideoObject', '@id': url + '#video', 'subjectPage': url + '#page', 'name': '広告'}])
            if mode == 'ambiguous-url':
                records.append({**records[0], 'name': '別の製品'})
        if mode == 'group':
            records.insert(0, {'@type': 'Product', '@id': url + '#child', 'url': url, 'name': '別の機種',
                               'aggregateRating': {'ratingValue': 2}, 'description': '別の商品'})
        if mode == 'product-faq':
            records[0]['offers'] = {'@id': '#offer'}
            records.append({'@id': '#offer', '@type': 'Offer', 'url': url, 'price': '99.50',
                            'priceCurrency': 'USD', 'availability': 'https://schema.org/OutOfStock'})
            records.append({'@type': 'FAQPage', '@id': url + '#faq', 'mainEntity': [
                {'@type': 'Question', 'name': '重さは？'}, {'@type': 'Question', 'name': '寸法は？'}]})
        if mode == 'collection':
            records.append({'@type': 'CollectionPage', '@id': url})
    if mode in {'event', 'event-period', 'conflicting-events'}:
        event = {'@type': 'MusicEvent', 'url': url, 'name': title,
                 'startDate': '2026-12-07T19:30:00-05:00', 'location': {'@id': '/halls/main#place'}}
        if mode == 'event-period':
            event['endDate'] = '2027-02-13'
        records += [event, {'@type': 'Place', '@id': '/halls/main#place', 'name': '北会館'},
                    {**event, 'url': 'https://review.test/another-performance', 'startDate': '2026-12-10'}]
        if mode == 'conflicting-events':
            records.append({**event, 'startDate': '2026-12-10'})
    anchors = ''
    if mode.startswith('event-listing'):
        for title_text, key, when, venue in [
            ('冬のコンサート', 'music', '2026-12-07T19:30:00-05:00', '北会館'),
            ('冬の写真展', 'photos', '2026-12-07T17:30:00-05:00', '南会館'),
            ('別の公演', 'different', '2026-12-07T10:30:00-05:00', '第三会館'),
        ]:
            place = {'@type': 'Place', 'name': venue}
            if mode == 'event-listing-locality':
                place = {'@type': 'Place', 'name': 'Sapporo City (札幌市)', 'address': {
                    '@type': 'PostalAddress', 'addressLocality': 'Sapporo',
                    **({'streetAddress': '北一条西2丁目'} if key == 'photos' else {}),
                }}
            records.append({'@type': 'Event', 'name': title_text, 'startDate': when,
                'location': place,
                'offers': {'url': f'/events/{key}', 'price': '0.00', 'priceCurrency': 'USD'}})
        anchors = ('<h2><a href="/events/music">冬のコンサート</a></h2>'
                   '<h2><a href="/events/photos">冬の写真展</a></h2>'
                   '<h2><a href="/events/different">別の作品</a></h2>')
    markup = (('<meta property="og:type" content="article">' if mode in {'url-only', 'product-video'} else '')
              + '<meta property="og:site_name" content="文化新聞">'
              '<script type="application/ld+json">{oops</script>'
              + '<script type="application/ld+json">'
              + json.dumps({'@context': ['https://schema.org', {'subjectPage': {
                  '@id': 'https://schema.org/mainEntityOfPage', '@type': '@id'}}],
                  '@graph': records}, ensure_ascii=False)
              + f'</script><title>{title}</title><main><h1>{title}</h1><p>町の復旧を追う作品です。</p>{anchors}</main>')

    async def capture():
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch()
            page = await browser.new_page()
            await page.route(url, lambda route: route.fulfill(content_type='text/html; charset=utf-8', body=markup))
            await page.goto(url)

            class Backend:
                async def run_js(self, _session, script):
                    return await page.evaluate(script)

            pages, _, _ = await execute_page_batch(
                Backend(), BrowserPolicy(), PageReadBatch.model_validate({'pages': [
                    {'read_kind': 'items' if mode == 'event-listing-items' else 'text'}]}),
                parent_session='fixture', invocation_id='read', reused_pages={}, allow_private=False,
                flow_context={'_public_research_page_read': True}, budget=5)
            await browser.close()
            return pages[0]

    page = asyncio.run(capture())
    assert page['status'] == 'completed', page
    native = page.pop('data')
    if mode == 'event-listing-items':
        assert native['items']
        native = native['event_document']
    else:
        assert '町の復旧を追う作品です。' in native['text']
    assert 'metadata_markup' not in native
    if mode == 'article':
        assert native['publisher_site_name'] == '文化新聞'
    receipt = ToolResult('read', 'browser_read_pages', 'completed', {
        'result_kind': 'browser_page_collection', 'pages': [page], 'documents': [native]})
    publication = PublicationEvidence()
    candidates = {}
    packet = research_document_context([receipt], lambda _: True, include_inspected_text=True, publication=publication,
                                       displayed_candidate_titles=candidates)
    projection, = json.loads(packet['content'][0]['text'].splitlines()[-2])[0]['documents']
    assert not (receipt.response_requirements or {}).get('_citable_source_excerpts')
    if mode == 'embedded-faq':
        assert 'publisher_collection' not in native and projection['title_evidence_ref'] in candidates
        return
    if mode.startswith(('faq', 'article')):
        assert 'captured_subject_id' not in native
        assert native['publisher_article' if mode.startswith('article') else 'publisher_collection'] and projection['title_evidence_ref'] not in candidates
        assert projection['text_windows'][0]['evidence_ref']
        return
    if mode == 'fragment-url':
        assert native['captured_subject_id'] == url + '#variant'
        assert native['structured_metadata'] == [{'label': 'Name', 'value': title}]
        return
    if mode in {'variant', 'collection', 'ambiguous-url'}:
        assert 'captured_subject_id' not in native
        return
    if mode == 'homepage':
        name = projection['structured_metadata'][0]['evidence_ref']
        assert candidates[name]['page_title'] == '朝の店'
        item = {'outcome': 'store', 'title': {'evidence_ref': name}, 'fields': []}
        plan = {'store': {'itemized': {'fields': [
            {'id': 'page', 'label': '店舗', 'kind': 'source_link', 'link_authority': 'item_page', 'required': True}]}}}
        verified, = _project_itemized_research([item], plan, {'read': receipt}, publication=publication)
        assert verified.presentation.fields[0].value == url
        assert '朝の店' in render_research_items((verified.presentation,))
        return
    if mode in {'product', 'product-faq', 'group', 'id-only', 'url-only', 'product-video'}:
        assert native['captured_subject_id'] == url
        assert not native.get('publisher_article')
        expected = {'Name': title}
        if mode == 'product-faq':
            expected.update(Availability='OutOfStock', Price='USD 99.50')
        assert {row['label']: row['value'] for row in native['structured_metadata']} == expected
        title_ref = (next(field['evidence_ref'] for field in projection['structured_metadata'] if field['label'] == 'Name')
                     if mode == 'group' else projection['title_evidence_ref'])
        item = {'outcome': 'product', 'title': {'evidence_ref': title_ref, 'quote': '機種 X220'},
                'fields': [{'id': 'page', 'evidence': {'evidence_ref': projection['opened_source_evidence_ref']},
                            'publication_status': 'supported'}]}
        if mode == 'id-only':
            item['fields'] = []
        outcomes = {'product': {'itemized': {'fields': [
            {'id': 'page', 'label': '商品', 'kind': 'source_link', 'link_authority': 'item_page', 'required': True}]}}}
        if mode == 'product-faq':
            availability = next(f for f in projection['structured_metadata'] if f['label'] == 'Availability')
            item['fields'].append({'id': 'stock', 'evidence': {'evidence_ref': availability['evidence_ref']}})
            outcomes['product']['itemized']['fields'].append({'id': 'stock', 'kind': 'fact', 'label': '在庫'})
        verified, = _project_itemized_research([item], outcomes, {'read': receipt}, publication=publication)
        if mode == 'product-faq':
            assert '在庫 — OutOfStock' in render_research_items((verified.presentation,))
        assert verified.presentation.title == title
        assert verified.presentation.fields[0].value == url
        assert url in render_research_items((verified.presentation,))
        return
    if mode in {'off-page', 'conflicting-events'}:
        assert 'structured_metadata' not in projection
        return

    if mode.startswith('event-listing'):
        concerts, photos = projection['structured_event_records']
        assert 'structured_metadata' not in projection
        assert [row['title'] for row in (concerts, photos)] == ['冬のコンサート', '冬の写真展']
        assert len(native['structured_event_records']) == 2
        if mode == 'event-listing-locality':
            assert not any(field['label'] == 'Location' for field in concerts['fields'])
            assert {field['label']: field['value'] for field in photos['fields']}['Location'] == '北一条西2丁目'
            return
        assert {field['value'] for field in concerts['fields']} == {'2026-12-07T19:30:00-05:00', '北会館', 'USD 0.00'}
        wrong_venue = next(field for field in photos['fields'] if field['label'] == 'Location')
        start = next(field for field in concerts['fields'] if field['label'] == 'Event date')
        item = {'outcome': 'event', 'title': {'evidence_ref': concerts['title_evidence_ref']},
                'fields': [
                    {'id': 'when', 'evidence': {'evidence_ref': start['evidence_ref']}},
                    {'id': 'where', 'evidence': {'evidence_ref': wrong_venue['evidence_ref']}},
                ]}
        outcomes = {'event': {'itemized': {'fields': [
            {'id': 'when', 'label': '日時', 'kind': 'fact', 'required': True,
             'date_window': {'start': '2026-12-07', 'end': '2026-12-07'}},
            {'id': 'where', 'label': '会場', 'kind': 'fact', 'source_labels': ['Location'], 'required': True},
            {'id': 'price', 'label': '料金', 'kind': 'fact', 'source_labels': ['Price'], 'required': False},
            {'id': 'link', 'label': '公演ページ', 'kind': 'source_link', 'link_authority': 'item_page', 'required': False},
        ]}}}
        diagnostics = {}
        verified, = _project_itemized_research([item], outcomes, {'read': receipt},
            publication=publication, diagnostics=diagnostics)
        reply = render_research_items((verified.presentation,))
        assert not verified.eligible and '2026-12-07, 7:30 PM UTC-05:00' in reply
        assert '南会館' not in reply and 'https://review.test/events/music' in reply
        assert verified.presentation.fields[1].value is None
        assert '(not opened)' in reply and diagnostics['newly_verified_items'] == 1
        return

    if mode in {'event', 'event-period'}:
        fields = {row['label']: row for row in projection['structured_metadata']}
        assert fields['Event date']['value'] == '2026-12-07T19:30:00-05:00'
        assert fields['Location']['value'] == '北会館'
        period = mode == 'event-period'
        date_label = 'Event date range' if period else 'Event date'
        if period:
            assert fields[date_label]['value'] == '2026-12-07 – 2027-02-13'
        item = {'outcome': 'event', 'title': {'evidence_ref': projection['title_evidence_ref']},
                'fields': [{'id': key, 'evidence': {'evidence_ref': fields[label]['evidence_ref']}}
                           for key, label in [('when', date_label), ('where', 'Location')]]}
        outcomes = {'event': {'itemized': {'fields': [
            {'id': 'when', 'label': '日時', 'source_labels': [date_label], 'required': True,
             'date_window': {'start': '2026-12-12', 'end': '2026-12-13', 'match': 'overlap'} if period
                            else {'start': '2026-12-07', 'end': '2026-12-07'}},
            {'id': 'where', 'label': '会場', 'source_labels': ['Location'], 'required': True},
        ]}}}
        verified, = _project_itemized_research([item], outcomes, {'read': receipt},
            publication=publication)
        reply = render_research_items((verified.presentation,))
        expected = '2026-12-07 – 2027-02-13' if period else '2026-12-07, 7:30 PM UTC-05:00'
        assert verified.eligible and expected in reply and '北会館' in reply
        return

    assert native['captured_subject_id'] == projection['captured_subject_id'] == subject
    metadata = {field['label']: field for field in projection['structured_metadata']}
    assert set(metadata) == {'Name', '批評家による評価'}
    assert metadata['Name']['value'] == title
    rating = metadata['批評家による評価']
    assert rating['value'] == '91 out of 100 from 24 reviews'
    item = {'outcome': 'film', 'title': {'evidence_ref': projection['title_evidence_ref']},
            'fields': [{'id': 'reception', 'evidence': {'evidence_ref': rating['evidence_ref']},
                        'statement': '24件の批評で100点中91点を獲得しました。'}]}
    outcomes = {'film': {'itemized': {'fields': [
        {'id': 'reception', 'label': '批評', 'kind': 'fact', 'presentation': 'synthesis', 'required': True}]}}}
    verified, = _project_itemized_research([item], outcomes, {'read': receipt},
        publication=publication)
    reply = render_research_items((verified.presentation,))
    assert verified.eligible and '24件の批評で100点中91点' in reply and url in reply


@pytest.mark.parametrize('partial,read_kind', [(False,'items'),(True,'items'),(False,'text'),(False,'detail'),(False,'detail_fallback'),
    pytest.param(False, 'bound_detail', id='bound-detail'), pytest.param(False, 'bound_text', id='bound-text')])
@pytest.mark.parametrize('split_plan', [False, True, 'dependent'])
def test_batched_reads_preserve_login_provenance_and_finish_without_sdk_loop(tmp_path, monkeypatch, partial, read_kind, source_summary_model_reply, split_plan):
    from fastapi.testclient import TestClient
    from playwright.sync_api import sync_playwright
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text, call
    from tests.e2e.test_web_surface_contracts import _free_port
    from tests.workflow_provider_protocol import workflow_provider_reply
    delegated = read_kind == 'delegated_batch'
    if delegated:
        import sys
        monkeypatch.setenv('NULLION_BROWSER_USE_PYTHON',sys.executable)
        read_kind='text'
    fallback_detail = read_kind == 'detail_fallback'
    bound_detail = read_kind == 'bound_detail'
    bound_text = read_kind == 'bound_text'
    serial_batch = bound_text and split_plan == 'dependent'
    if fallback_detail or bound_detail:read_kind='detail'
    if bound_text:read_kind='text'
    runtime = isolate(tmp_path,monkeypatch)
    active, peak, cookies = 0, 0, []
    lock = threading.Lock()
    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            nonlocal active, peak
            if self.path == '/favicon.ico':
                self.send_response(204); self.end_headers(); return
            if self.path == '/keep':
                self.send_response(200);self.end_headers();self.wfile.write(b'<h1>USER_TAB_KEEP</h1>');return
            with lock:
                active += 1; peak = max(peak,active)
                cookies.append(self.headers.get('Cookie',''))
            try:
                time.sleep(.12)
                self.send_response(200); self.end_headers()
                if self.path.startswith('/missing'):
                    self.wfile.write(b'<h1>No selected region on this page</h1>'); return
                name, price = ('Alpha option', '$17') if self.path.startswith('/a') else ('Beta option', '$21')
                if bound_detail or bound_text:
                    name = '充電池 Alpha option de larga duración' if self.path.startswith('/a') else 'Batería Beta option de larga duración'
                body = (f'<html><body><main id="results"><article><h1><a href="{self.path}/item">{name}</a></h1><p>{price}</p><p>Verified current listing with an exact price and direct source link.</p><a style="display:none" href="/hidden">Hidden</a><a href="javascript:void(0)">Action</a><a href="https://">Invalid</a></article></main></body></html>').encode()
                if fallback_detail:body=body.replace(b'<h1>',b'<div>').replace(b'</h1>',b'</div>')
                if bound_detail or bound_text:
                    body = body.replace(f'<p>{price}</p>'.encode(), (
                        f'<p itemprop="price">{price}</p><h1>Especificaciones</h1><p>Paquete de 8</p>'
                    ).encode())
                    body = body.replace(b'<html>', b'<html><meta charset="utf-8">').replace(b'<article>', (
                        b'<header><h1>Ayuda</h1></header>'
                        b'<article><h1><a href="/unrelated">Otra oferta</a></h1><p class="price">$99</p></article>'
                        b'<article>'
                    ), 1)
                    if bound_text:
                        title = f'<title>{name} | Tienda de ejemplo</title>'.encode()
                        body = body.replace(b'<body>', title + b'<body>', 1)
                    if bound_detail and self.path.startswith('/b'):
                        body = body.replace(b'<h1><a href="/b/item">', (
                            b'<h1 hidden id="hydrating"><a href="/b/item">'
                        )).replace(b'</body>', b'<script>setTimeout(() => hydrating.hidden = false, 400)</script></body>')
                self.wfile.write(body)
            finally:
                with lock: active -= 1
        def log_message(self,*args): pass
    site=ThreadingHTTPServer(('127.0.0.1',0),Site)
    threading.Thread(target=site.serve_forever,daemon=True).start()
    base=f'http://localhost:{site.server_port}'
    port=_free_port()
    monkeypatch.setenv('NULLION_BROWSER_BACKEND','cdp')
    monkeypatch.setenv('NULLION_BROWSER_CDP_URL',f'http://127.0.0.1:{port}')
    monkeypatch.setenv('NULLION_BROWSER_BLOCK_PRIVATE','false')
    # An accidental inner browser model loop becomes both slow and a failure.
    class Model:
        phase=0
        errors=[]
        def create(self,**kwargs):
            try: return self._create(**kwargs)
            except Exception:
                import traceback
                self.errors.append(traceback.format_exc())
                raise
        def _create(self,**kwargs):
            if any(tool['name']=='browser_decision' for tool in kwargs.get('tools',[])):
                time.sleep(2)
                raise AssertionError('Readable pages must not start an inner model loop')
            protocol=workflow_provider_reply(kwargs,completion=True)
            if protocol is not None:return protocol
            summary=source_summary_model_reply(kwargs)
            if summary is not None:return summary
            if not kwargs.get('tools'):return text('{}')
            self.phase+=1
            if self.phase==1:return call('request_tool_scope',{'capabilities':['web'],
                'tool_names':['browser_run_task'] if delegated else ['browser_read_pages'],'required_tool_names':['browser_run_task'] if delegated else ['browser_read_pages']})
            if self.phase==2:
                if delegated:return call('browser_run_task',{'url':base+'/a','task':'比較してください。',
                    'read_urls':[base+'/a',base+'/b'],'independent_pages':True})
                pages=[{'url':base+'/a','read_kind':read_kind,'ready_selector':'#results'},
                    {'url':base+('/missing' if partial else '/b'),'read_kind':read_kind,
                     **({'selector':'#not-present'} if partial else {'ready_selector':'#results'})}]
                if read_kind=='text':
                    for i, page in enumerate(pages):
                        page.update(selector='#results', retain_link_source=(i == 0))
                if read_kind=='detail':
                    for page in pages:page['selector']='#results article'
                if bound_detail:
                    for page, heading in zip(pages, ('Alpha option', 'Batería Beta option')):
                        del page['selector'], page['ready_selector']
                        page['expected_heading'] = heading
                # This fixture exercises the explicitly bound native session.
                # The separate Stagehand suite covers public, unbound reads.
                read_context = {'session_id': 'fixture-signed-in'}
                if serial_batch:
                    return call('browser_read_pages', {**read_context, 'pages': pages})
                result=call('browser_read_pages',{**read_context,'independent_pages':split_plan!='dependent','pages':pages[:1] if split_plan else pages})
                if split_plan:
                    second=call('browser_read_pages',{**read_context,'independent_pages':split_plan!='dependent','pages':pages[1:]})['content'][0]
                    second['id']='independent-second';result['content'].append(second)
                return result
            if self.phase != 3:
                import traceback
                raise AssertionError('Unexpected extra model call: '+''.join(traceback.format_stack(limit=12)))
            evidence=json.dumps(kwargs['messages'], ensure_ascii=False)
            assert 'Alpha option' in evidence and '$17' in evidence, evidence[-5500:]
            if read_kind == 'detail':
                assert base+'/a/item' in evidence and base+'/b/item' in evidence
                assert 'link_coverage' in evidence
                if bound_detail:
                    assert '$99' not in evidence
                    assert 'Paquete de 8' in evidence
            if bound_text:
                assert 'observed_title' in evidence and 'observed_text' in evidence and 'Paquete de 8' in evidence
            if partial:
                assert 'source_scope_missing' in evidence
                return text(f'Alpha option: $17. [Open listing]({base}/a/item). The other page lacked the selected results region.')
            assert 'Beta option' in evidence and '$21' in evidence
            return text(f'Alpha option: $17. [Open listing]({base}/a/item)\n\nBeta option: $21. [Open listing]({base}/b/item)')
    samples=[]
    try:
        with sync_playwright() as pw:
            browser=pw.chromium.launch_persistent_context(str(tmp_path/'profile'),headless=True,args=[f'--remote-debugging-port={port}'])
            try:
                browser.add_cookies([{'name':'login','value':'retained','url':base}])
                user_tab=browser.new_page();user_tab.goto(base+'/keep')
                model=Model();registry=ToolRegistry()
                register_browser_tools(registry,policy=BrowserPolicy(),model_client_getter=lambda:model)
                with TestClient(create_app(runtime,AgentOrchestrator(model_client=model),registry)) as client:
                    for i,prompt in enumerate(['比較して','Compara las opciones','قارن الخيارات']):
                        model.phase=0; started=time.monotonic()
                        response=client.post('/api/chat',json={'text':prompt,'conversation_id':f'web:batch-{i}'})
                        samples.append(time.monotonic()-started)
                        assert response.status_code==200 and '$17' in response.json()['text'], json.dumps({'phase':model.phase,'errors':model.errors,'reply':response.text},ensure_ascii=False)
                        assert base+'/a/item' in response.json()['text'] and not response.json()['artifacts']
                        if not partial:assert '$21' in response.json()['text'] and base+'/b/item' in response.json()['text']
                        turns=[e for e in runtime.store.list_conversation_events(f'web:batch-{i}') if e.get('event_type')=='conversation.chat_turn']
                        results=turns[-1]['tool_results']
                        reads=[r['output'] for r in results if r['tool_name']==('browser_run_task' if delegated else 'browser_read_pages')]
                        assert len(reads)==(2 if split_plan=='dependent' and not serial_batch else 1)
                        if serial_batch:
                            assert reads[0]['parallel_limit']==1
                        plans=[r for r in runtime.store.list_recent_conversation_events(f'web:batch-{i}')
                               if r.get('event_type')=='conversation.tool_batch_plan']
                        assert bool(plans) is (split_plan is True)
                        assert sum(read['completed_pages'] for read in reads)==(1 if partial else 2)
                        if read_kind == 'text' or fallback_detail:
                            assert all('document_title' in document and 'headings' in document
                                for read in reads for document in read['documents'])
                            if fallback_detail:assert all(document['headings']==[] for read in reads for document in read['documents'])
                            assert all(document['selector']==(None if delegated else '#results article' if fallback_detail else '#results') for read in reads for document in read['documents'])
                            if bound_text:
                                for document in (document for read in reads for document in read['documents']):
                                    assert document['observed_title'].endswith('de larga duración')
                                    assert 'Paquete de 8' in document['observed_text'] and '$99' not in document['observed_text']
                        if fallback_detail:
                            assert not any(read['details'] for read in reads)
                            assert all(doc['detail_extraction']['ok'] is False and doc['atomic_text_capture']
                                       for read in reads for doc in read['documents'])
                        if read_kind == 'detail' and not fallback_detail:
                            records=[row['record'] for read in reads for row in read['details']]
                            assert {link['url'] for row in records for link in row['links']} == {base+'/a/item',base+'/b/item'}
                            assert all(row['link_coverage']['truncated'] is False for row in records)
                            if bound_detail:
                                assert {row['title'] for row in records} == {
                                    '充電池 Alpha option de larga duración', 'Batería Beta option de larga duración',
                                }
                                assert all(page['readiness']['condition_verified'] for read in reads for page in read['pages'])
                                assert all('Paquete de 8' in row['observed_text'] for read in reads for row in read['details'])
                        assert all(r['tool_name'] != 'browser_navigate' and (delegated or r['tool_name']!='browser_run_task') for r in results)
                        assert not user_tab.is_closed() and user_tab.url==base+'/keep'
                        assert len(browser.pages)==2, 'Batch tabs must close without closing the user tab'
                assert cookies and all('login=retained' in cookie for cookie in cookies)
                assert peak==(1 if split_plan=='dependent' else 2), 'Only independent reads may overlap'
                assert sum(samples)/len(samples)<3 and max(samples)<4, samples
            finally:browser.close()
    finally:site.shutdown();site.server_close()


def test_one_delegated_read_preserves_both_independent_source_records(tmp_path,monkeypatch,source_summary_model_reply):
    test_batched_reads_preserve_login_provenance_and_finish_without_sdk_loop(
        tmp_path,monkeypatch,False,'delegated_batch',source_summary_model_reply,False)


@pytest.mark.parametrize("case,label", [
    ("complete", "開く"), ("missing", "Ver detalhes"),
    ("ambiguous", "مشاهدة العناصر"), ("unavailable", "Показать товары"),
    ("redirected", "Ver elementos"),
])
def test_observed_link_reads_destination_and_retains_verified_overview(
    tmp_path, monkeypatch, source_summary_model_reply, case, label,
):
    from fastapi.testclient import TestClient
    from playwright.sync_api import sync_playwright
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, call, text
    from tests.e2e.test_web_surface_contracts import _free_port
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    visited = []
    private_control = "FixtureBrowserSecret791"
    private_row = (f'<article><h2>Credential field</h2>'
                   f'<input type="password" class="summary" value="{private_control}"></article>')

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            signed_in = "login=retained" in self.headers.get("Cookie", "")
            if self.path == "/keep":
                body = "<h1>Existing browser tab</h1>"
            elif self.path == "/overview":
                sibling = f'<a href="/wrong">{label}</a>' if case == "ambiguous" else ""
                destination = f'<a href="/items" onclick="event.preventDefault()">{label}</a>'
                if case == "complete":
                    destination = (f'<div id="hydrating" style="opacity:0">{destination}</div>'
                                   '<script>setTimeout(() => hydrating.style.opacity = 1, 650)</script>')
                if case in {"unavailable", "redirected"}:
                    destination = f'<div aria-disabled="true">{destination}</div>'
                if case == "redirected":
                    destination += '<script>setTimeout(() => location.replace("/redirected"), 700)</script>'
                body = (
                    '<h1 id="account">Lista privada</h1><main id="summary"><article>'
                    '<h2>Compartimento principal</h2><p class="summary">5 productos · 63.67 EUR</p>'
                    f'</article>{private_row}</main>'
                    f'{destination}<a hidden href="/wrong">{label}</a>{sibling}'
                    f'<div style="opacity:0"><a href="/wrong">{label}</a></div>'
                    f'<a aria-disabled="true" href="/wrong">{label}</a>'
                    f'<div inert><a href="/wrong">{label}</a></div>'
                )
            elif self.path == "/redirected":
                body = f'<a href="/wrong">{label}</a>'
            elif self.path == "/items" and signed_in and case == "complete":
                body = ('<h1 id="account">Lista privada</h1><main id="items">'
                    f'<article><h2>Óleo de oliva</h2><p>17.00 EUR</p></article>{private_row}</main>')
            else:
                body = '<h1 id="account">Vista anterior</h1><main id="items">Lista indisponível</main>'
            visited.append((self.path, signed_in))
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(body.encode())

        def log_message(self, *args):
            pass

    site = ThreadingHTTPServer(("127.0.0.1", 0), Site)
    threading.Thread(target=site.serve_forever, daemon=True).start()
    base = f"http://localhost:{site.server_port}"
    debug_port = _free_port()
    monkeypatch.setenv("NULLION_BROWSER_BACKEND", "cdp")
    monkeypatch.setenv("NULLION_BROWSER_CDP_URL", f"http://127.0.0.1:{debug_port}")
    monkeypatch.setenv("NULLION_BROWSER_BLOCK_PRIVATE", "false")
    monkeypatch.setenv("NULLION_CODE_MODE", "off")

    class Model:
        step = 0

        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True) or source_summary_model_reply(kwargs)
            if protocol is not None:
                return protocol
            self.step += 1
            if self.step == 1:
                return call("request_tool_scope", {"capabilities": ["web"],
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"]})
            if self.step == 2:
                return call("browser_read_pages", {"session_id": "fixture-private-overview", "pages": [{
                    "url": f"{base}/overview", "follow_link_text": label, "read_kind": "items",
                    "selector": "#items", "ready_selector": "#items",
                    "verify_records": {"context": [{"selector": "#account", "text": "Lista privada"}],
                        "row_selector": "article", "fields": {"title": "h2", "price_text": "p, input"}},
                    "retain_link_source": {"context": [{"selector": "#account", "text": "Lista privada"}],
                        "selector": "#summary", "row_selector": "article",
                        "fields": {"title": "h2", "compact_text": ".summary"}},
                }]})
            if case != "complete":
                raise TimeoutError("Illustrative writer outage after the page read")
            assert "17.00 EUR" in json.dumps(kwargs["messages"])
            return text(f"Óleo de oliva · 17.00 EUR. [Lista]({base}/items)")

    try:
        with sync_playwright() as pw:
            context = pw.chromium.launch_persistent_context(str(tmp_path/"profile"), headless=True,
                args=[f"--remote-debugging-port={debug_port}"])
            try:
                context.add_cookies([{"name": "login", "value": "retained", "url": base}])
                current = context.new_page()
                current.goto(base + "/keep")
                model = Model()
                registry = ToolRegistry()
                register_browser_tools(registry, policy=BrowserPolicy(), model_client_getter=lambda: model)
                with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
                    response = client.post("/api/chat", json={"text": "Quais são os produtos da minha lista?",
                        "conversation_id": "web:private-list"})
                    assert response.status_code == 200, response.text
                    reply = response.json()["text"]
                    turn = next(row for row in runtime.store.list_conversation_events("web:private-list")
                        if row["event_type"] == "conversation.chat_turn")
                    reads = [row for row in turn["tool_results"] if row["tool_name"] == "browser_read_pages"]
                    assert len(reads) == 1, reads
                    saved = reads[0]["output"]
                    assert private_control not in json.dumps(saved)
                    assert private_control not in reply
                    if case == "redirected":
                        assert not saved.get("verified_pages") and ("/redirected", True) in visited
                    else:
                        assert saved["verified_pages"][0]["records"] == [
                            {"title": "Compartimento principal", "compact_text": "5 productos · 63.67 EUR"}]
                    if case == "complete":
                        assert "17.00 EUR" in reply and "Óleo de oliva" in reply, reply
                        assert saved["verified_pages"][1]["records"] == [
                            {"title": "Óleo de oliva", "price_text": "17.00 EUR"}]
                        assert saved["pages"][0]["page_url"] == base + "/items"
                        assert saved["pages"][0]["followed_link"]["source_url"] == base + "/overview"
                    else:
                        if case != "redirected":
                            assert "63.67 EUR" in reply and "5 productos" in reply, reply
                        assert reads[0]["status"] == "failed"
                        reason = {"missing": "source_context_unverified", "ambiguous": "source_link_ambiguous",
                                  "unavailable": "source_link_unavailable", "redirected": "source_context_unverified"}[case]
                        assert saved["pages"][0]["failure_reason"] == reason
                        assert saved["pages"][0]["failure_scope"] == "invocation"
                        assert turn["response_fulfilled"] is False
                    assert (("/items", True) in visited) == (case in {"complete", "missing"})
                    assert not any(path == "/wrong" for path, _ in visited)
                    assert not current.is_closed() and current.url == base + "/keep"
            finally:
                context.close()
    finally:
        site.shutdown()
        site.server_close()


def test_parsel_keeps_scoped_heading_links_from_the_rendered_page():
    from playwright.sync_api import sync_playwright

    from nullion.plugins.browser_plugin.browser_reads import _parse_captured_listings, text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references
    from nullion.source_context_projection import browser_listing_records

    source = 'https://museum.test/exhibits'
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.route(source, lambda route: route.fulfill(body="""<main>
          <nav><h2><a href="/guide">館内案内</a></h2></nav>
          <div><h2><a href="/north">北の展示</a></h2></div>
          <div><a href="/south"><h2>南の展示</h2></a></div>
          <h2 hidden><a href="/hidden">非表示</a></h2>
        </main>""", content_type='text/html; charset=utf-8'))
        page.goto(source)
        capture = page.evaluate(text_links_script(capture_text=True, capture_sections=True))
        browser.close()
    capture['atomic_text_capture'] = True
    _parse_captured_listings(parse_page_references(capture), source)
    assert 'listing_markup' not in capture
    assert [(url, label) for _, url, label, _ in browser_listing_records(capture)] == [
        ('https://museum.test/north', '北の展示'), ('https://museum.test/south', '南の展示'),
    ]


@pytest.mark.asyncio
async def test_cold_public_worker_keeps_fast_page_and_contains_popups(tmp_path, monkeypatch):
    import gzip

    from playwright.async_api import async_playwright

    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch
    from nullion.plugins.browser_plugin.public_page_reads import run_page_read_worker
    from tests.e2e.test_web_surface_contracts import _free_port

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    port = _free_port()
    endpoint = f"http://127.0.0.1:{port}"
    reached_slow = threading.Event()
    release_slow = threading.Event()
    popup_visited = threading.Event()
    protected_request_visited = threading.Event()
    wrapper = tmp_path / "cold-python"
    wrapper.write_text(f'#!/bin/sh\nsleep 0.5\nexec "{sys.executable}" "$@"\n')
    wrapper.chmod(0o700)
    from nullion.plugins.browser_plugin import browser_use_adapter

    monkeypatch.setattr(browser_use_adapter, "browser_use_python", lambda: str(wrapper))

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/slow":
                reached_slow.set()
                release_slow.wait(20)
                return
            if self.path == "/popup":
                popup_visited.set()
            if self.path == "/publisher-policy":
                protected_request_visited.set()
            body = b"""<html><head><title>Fixture</title></head><body>
                <main id="result">Captured value 73</main>
                <script>document.querySelector("main").append(
                    window.open("/popup") ? " Popup opened" : " Popup blocked");
                    fetch("/publisher-policy").catch(() => {});
                </script></body></html>"""
            self.send_response(404 if self.path == "/missing" else 200)
            self.send_header("Content-Type", "text/html")
            self.send_header("Content-Encoding", "gzip")
            self.send_header("Content-Security-Policy", "connect-src 'none'")
            self.end_headers()
            self.wfile.write(gzip.compress(body))

        def log_message(self, *args):
            pass

    site = ThreadingHTTPServer(("127.0.0.1", 0), Site)
    threading.Thread(target=site.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{site.server_port}"
    try:
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch_persistent_context(
                str(tmp_path / "profile"), channel="chromium", headless=True,
                args=[f"--remote-debugging-port={port}"],
            )
            try:
                unrelated = browser.pages[0]
                await unrelated.goto("data:text/html,<title>Existing tab</title>")
                batch = PageReadBatch.model_validate({"independent_pages": True, "pages": [
                    {"url": base + "/fast", "read_kind": "text", "selector": "#result"},
                    {"url": base + "/missing", "read_kind": "text"},
                    {"url": base + "/slow", "read_kind": "text"},
                ]})
                started = time.monotonic()
                pages, _, _ = await run_page_read_worker(endpoint, BrowserPolicy(), batch,
                    principal_id="web:fixture", on_progress=lambda **_: None,
                    parent_session="public-worker-fixture", invocation_id="public-worker-fixture",
                    reused_pages={}, allow_private=True, flow_context={}, budget=5)
                assert time.monotonic() - started < 9
                assert reached_slow.is_set() and not popup_visited.is_set()
                assert not protected_request_visited.is_set()
                assert not unrelated.is_closed() and await unrelated.title() == "Existing tab"
                assert [page["status"] for page in pages] == ["completed", "failed", "failed"], pages
                assert "Captured value 73 Popup blocked" in pages[0]["data"]["text"]
                assert pages[1]["status_code"] == 404 and pages[1]["failure_reason"] == "source_error"
                assert pages[1]["failure_scope"] == "source"
                assert "data" not in pages[1]
                assert pages[2]["failure_reason"] == "source_timeout"
            finally:
                await browser.close()
    finally:
        release_slow.set()
        site.shutdown()
        site.server_close()


def test_rendered_directory_keeps_the_lead_in_each_separate_block():
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import _parse_captured_listings, text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.set_content("""<main>
            <div><h3>毎日 • 07–19</h3><h2><strong>北口</strong></h2><p>三丁目</p></div>
            <div><h3>木曜 • 08–17</h3><h2>南口</h2><p>一丁目</p></div>
            <div><h3 hidden>非公開</h3><h2>西口</h2><p>二丁目</p></div>
            <div><h3>全体</h3><h2>東口</h2><p>五丁目</p><h2>別館</h2><p>六丁目</p></div>
        </main>""")
        capture = page.evaluate(text_links_script('main', capture_text=True, capture_sections=True))
        browser.close()
    _parse_captured_listings(parse_page_references(capture), capture['url'])
    assert {row['title']: row['detail'] for row in capture['section_records']} == {
        '北口': '毎日 • 07–19 三丁目', '南口': '木曜 • 08–17 一丁目', '西口': '二丁目',
        '東口': '五丁目', '別館': '六丁目'}


@pytest.mark.parametrize('heading', ['<h2>店舗案内</h2>', ''])
def test_linked_list_keeps_each_address_under_its_own_destination(heading):
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import _parse_captured_listings, text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.set_content(f"""<base href="https://example.test/"><main><section>{heading}<ul>
          <li><div><a href="/east">東店</a><span>営業中</span></div><p>東通り 12</p></li>
          <li><div><a href="/west">西店</a><span>営業中</span></div><p>西通り 34</p></li>
        </ul></section></main>""")
        capture = page.evaluate(text_links_script('main', capture_text=True, capture_sections=True,
                                                  listing_candidates=True))
        browser.close()
    _parse_captured_listings(parse_page_references(capture), capture['url'])
    rows = capture.get('section_records', [])
    assert [(r['title'], r.get('url')) for r in rows] == [
        ('東店', 'https://example.test/east'), ('西店', 'https://example.test/west')]
    assert '東通り 12' in rows[0]['detail'] and '西通り' not in rows[0]['detail']
    assert '西通り 34' in rows[1]['detail'] and '東通り' not in rows[1]['detail']


def test_public_disclosure_tables_preserve_browser_visibility_boundaries():
    from hypothesis import given, settings, strategies as st
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import _captured_table, text_links_script

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()

        @settings(deadline=None, max_examples=45)
        @given(st.sampled_from(['公開', 'Specificații', 'مواصفات']), st.booleans(),
               st.sampled_from(['plain', 'hidden', 'orphan', 'private', 'disabled', 'css', 'scoped']))
        def check(label, public, mode):
            target = 'missing' if mode == 'orphan' else 'spec'
            disabled = 'disabled' if mode == 'disabled' else ''
            hidden = {'hidden': 'hidden', 'private': 'aria-hidden="true"', 'css': 'style="display:none"'}.get(mode, '')
            page.set_content(f'''<main>
              <button {disabled} aria-controls="{target}" aria-expanded="false" onclick="document.title='clicked'">{label}</button>
              <div id="spec" style="display:none"><table>
               <tr {hidden}><th>{label}</th><td>0.560 lb</td></tr>
               <tr><th>secret</th><td><span hidden>secret</span></td></tr>
               <tr><th>other</th><td style="opacity:0">secret</td></tr>
              </table></div></main>''')
            capture = page.evaluate(text_links_script('main' if mode == 'scoped' else None,
                capture_text=True, capture_sections=True, capture_metadata=public))
            assert not page.title() and not page.locator('#spec').is_visible()
            assert bool(capture.get('has_tables')) == (public and mode == 'plain')
            if capture.get('has_tables'):
                from nullion.page_answer import PageEvidence
                from nullion.tools import ToolResult

                table = _captured_table(capture['reference_markup'])
                assert table['table_text'] == f'{label}\t0.560 lb'
                assert table['table_headers'][0]['row_headers']
                url = 'https://example.test/spec'
                doc = dict(capture, **table, url=url, text=label, atomic_text_capture=True)
                read = ToolResult('read', 'browser_read_pages', 'completed', {
                    'result_kind': 'browser_page_collection', 'documents': [doc],
                    'pages': [{'status': 'completed', 'read_kind': 'text', 'page_url': url, 'requested_url': url}]})
                assert '0.560 lb' in PageEvidence([read]).message()

        check()
        browser.close()


def test_selected_tab_follows_only_its_own_visible_panel():
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.set_content("""<main>
            <button role="tab" aria-selected="true" aria-controls="x">2026-12-17</button>
            <button role="tab" aria-selected="false" aria-controls="y">2026-12-18</button>
            <div role="tabpanel" id="x"><a href="https://venue.test/a">展示会</a></div>
            <div role="tabpanel" id="y"><a href="https://venue.test/b">展覧会</a></div>
            <a href="https://venue.test/c">場所</a></main>""")
        capture = page.evaluate(text_links_script('main', capture_text=True, capture_sections=True))
        browser.close()
    links = parse_page_references(capture)['links']
    assert {row['text']: row.get('selected_tab') for row in links} == {
        '展示会': '2026-12-17', '展覧会': None, '場所': None}


@pytest.mark.asyncio
async def test_the_next_batch_starts_in_the_worker_that_is_already_loaded(tmp_path, monkeypatch):
    """Three rounds in a real browser: same pages, and only the first waits for a new worker."""
    import asyncio

    from playwright.async_api import async_playwright

    from nullion.plugins.browser_plugin import public_page_reads
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch
    from tests.e2e.test_web_surface_contracts import _free_port

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "home"))
    monkeypatch.setattr(public_page_reads, "_PREPARED_WORKERS", [])
    port = _free_port()
    taken = []
    take = public_page_reads._take_prepared_worker

    async def observed(*args):
        taken.append(await take(*args))
        return taken[-1]

    monkeypatch.setattr(public_page_reads, "_take_prepared_worker", observed)

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            time.sleep(1.5)
            body = f"<html><head><title>第{self.path}</title></head><body><main>内容 {self.path} 73</main></body></html>".encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    site = ThreadingHTTPServer(("127.0.0.1", 0), Site)
    threading.Thread(target=site.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{site.server_port}"
    rounds = []
    try:
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch_persistent_context(
                str(tmp_path / "profile"), channel="chromium", headless=True, args=[f"--remote-debugging-port={port}"])
            try:
                for number in range(3):
                    batch = PageReadBatch.model_validate({"independent_pages": True, "pages": [
                        {"url": f"{base}/{number}{name}", "read_kind": "text"} for name in "abcd"]})
                    began = time.monotonic()
                    pages, _, _ = await public_page_reads.run_page_read_worker(
                        f"http://127.0.0.1:{port}", BrowserPolicy(), batch, principal_id="web:fixture",
                        on_progress=lambda **_: None, parent_session="rounds", invocation_id=f"round-{number}",
                        reused_pages={}, allow_private=True, flow_context={}, budget=20)
                    rounds.append((time.monotonic() - began, pages[0]["read_timing"]["startup_ms"], pages[0]["read_timing"]["attach_ms"]))
                    assert [page["status"] for page in pages] == ["completed"] * 4
                    assert [f"内容 /{number}{name} 73" in page["data"]["text"] for page, name in zip(pages, "abcd")] == [True] * 4
                await asyncio.wait(set(public_page_reads._CLOSING_WORKERS), timeout=10)
                # Every tab the workers opened is closed again.
                assert len(browser.pages) == 1
            finally:
                await browser.close()
    finally:
        site.shutdown()
        for worker in list(public_page_reads._PREPARED_WORKERS):
            worker.process.stdin.close()
            await asyncio.wait_for(worker.released, 20)
    assert taken[0] is None and all(taken[1:]) and len({worker.pid for worker in taken[1:]}) == 2
    # The gain is the loading that later rounds no longer wait for.
    assert max(start for _, start, _ in rounds[1:]) < rounds[0][1]
