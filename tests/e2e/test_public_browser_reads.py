"""Public page read contracts through the real Chromium tool boundary."""
from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import sys
import threading
import time

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")


_VIRTUAL_CATALOGUE_HTML = """
            <div id="catalogue" style="height:60px;overflow:auto;position:relative">
              <div style="height:235px"></div>
              <article id="visible" style="position:absolute;top:0">
                <h2 style="margin:0">展示</h2><a href="/item/0">詳細</a>
              </article>
            </div><script>
              const area = document.querySelector('#catalogue');
              const item = document.querySelector('#visible');
              area.addEventListener('scroll', () => {
                const index = Math.floor(area.scrollTop / 55);
                item.style.top = area.scrollTop + 'px';
                item.querySelector('a').href = '/item/' + index;
              });
            </script>"""

@pytest.mark.asyncio
async def test_public_text_read_uses_existing_playwright_page():
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.public_page_reads import ReadTab, PublicReadBackend

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        page = await browser.new_page()
        await page.set_content('<main><p>Événement [2]</p><p>Autre</p><p hidden>Secret</p></main>')
        backend = PublicReadBackend(None, None, False, None)
        backend.tabs['owned'] = ReadTab(page)
        assert await backend.extract_text('owned', 'p') == 'Événement [2]'
        assert await backend.extract_text('owned', '#absent') == ''
        await backend.wait_for('owned', None, None, 'ÉVÉNEMENT [2]', 1)
        with pytest.raises(TimeoutError):
            await backend.wait_for('owned', None, None, 'Secret', 0.1)
        await browser.close()


@pytest.mark.parametrize("worker", [True, False], ids=["installed-worker", "app-python"])
def test_public_batch_retains_a_completed_read_and_blocks_redirect(
        tmp_path, monkeypatch, record_property, worker):
    from pathlib import Path
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolInvocation, ToolRegistry
    from tests.e2e.test_web_surface_contracts import _free_port

    visits = []
    corrupt_progress = []
    read_bytes = Path.read_bytes
    def read_progress_once(path):
        data = read_bytes(path)
        if path.name == 'progress.json' and not corrupt_progress:
            corrupt_progress.append(True)
            return b'{"completed": ['
        return data

    monkeypatch.setattr(Path, 'read_bytes', read_progress_once)

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            visits.append(self.path)
            redirects = {'/redirect': '/document?lang=fr&edition=2',
                         '/video?v=abcd&lang=fr': '/video',
                         '/unsafe': f'http://localhost:{self.server.server_port}/blocked'}
            if location := redirects.get(self.path):
                self.send_response(302)
                self.send_header('Location', location)
                self.end_headers()
                return
            self.send_response(200)
            if self.path in {'/fiche', '/corrupt.pdf'}:
                self.send_header('Content-Type', 'application/pdf')
                self.end_headers()
                self.wfile.write(specification if self.path == '/fiche' else b'%PDF-broken')
                return
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.end_headers()
            if self.path == '/guides':
                self.wfile.write('<main><a href="/mesures">寸法</a><a href="/variant">製品</a></main>'.encode())
                return
            if self.path == '/manuel':
                self.wfile.write(b'<frameset rows="15%,*"><frame src="/article"><frameset cols="20%,*">'
                                 b'<frame src="/variant"><frame src="/mesures"></frameset></frameset>')
                return
            if self.path in {'/mesures', '/landing'}:
                self.wfile.write('<main><h1>寸法</h1>210 x 297 mm<a href="/formats">用紙</a></main>'.encode())
                return
            if self.path == '/handoff':
                self.wfile.write(b'<body hidden>Interim<script>setTimeout(() => location.replace("/landing"), 250)</script>')
                return
            if self.path == '/blank':
                self.wfile.write(b'<html><title>Atelier</title><body></body></html>')
                return
            if self.path == '/librairie':
                self.wfile.write(b'''<title>Librairie</title><main><h1>Librairie Est</h1></main>
                    <script type="application/ld+json">{"@context":"https://schema.org","@graph":[
                    {"@type":"BookStore","@id":"#est","url":"/librairie","name":"Librairie Est",
                     "address":{"@id":"#adresse"}},
                    {"@type":"PostalAddress","@id":"#adresse","streetAddress":"24 rue Est"},
                    {"@type":"BookStore","url":"/ouest","name":"Librairie Ouest","address":"3 rue Ouest"}
                    ]}</script>''')
                return
            if self.path == '/variant':
                self.wfile.write(b'''<title>Studio 210</title>
                    <script type="application/ld+json">{"@context":"https://schema.org","@type":"Product",
                    "url":"/catalog/9911","name":"Studio 2100"}</script>
                    <main><h1>Studio 2100</h1><p>Impression recto verso</p><span class="price">$42.00</span></main>''')
                return
            if self.path == '/catalogue':
                self.wfile.write(b'''<title>Catalogue</title><main>Catalogue</main><script>
                    fetch('/specification').then(r => r.text()).then(text => {
                        document.title = 'AX-710';
                        document.querySelector('main').textContent = text;
                    });
                </script>''')
                return
            if self.path == '/dynamic-items':
                self.wfile.write(b'''<main><article><a href="/item/42">AX-710</a><span></span></article></main>
                    <script>fetch('/specification').then(r=>r.text()).then(t=>{
                        document.querySelector('span').textContent=t;
                    })</script>''')
                return
            if self.path == '/specification':
                time.sleep(.55)
                self.wfile.write('自動両面印刷 AX-710'.encode())
                return
            if self.path == '/late-details':
                self.wfile.write(b'<title>Atelier</title><main>Atelier</main><script async src="/details.js"></script>')
                return
            if self.path == '/details.js':
                time.sleep(.4)
                self.wfile.write(b"document.querySelector('main').textContent='Atelier du soir 18h';")
                return
            if self.path == '/busy-document':
                self.wfile.write(b'''<title>Musee</title><nav>Plan</nav><main aria-busy="true"></main><script>
                    setTimeout(() => {
                        const main = document.querySelector('main');
                        main.innerHTML = '<h1>Exposition tardive</h1><a href="/tickets">Billets</a>';
                        main.setAttribute('aria-busy', 'false');
                    }, 650);
                </script>''')
                return
            if self.path == '/deferred-document':
                self.wfile.write(b'''<title>Atelier</title><main></main><script>
                    setTimeout(() => document.querySelector('main').innerHTML =
                        '<h1>Exposition tardive</h1><a href="/tickets">Billets</a>', 650);
                </script>''')
                return
            if self.path == '/blog':
                self.wfile.write(b'<script type="application/ld+json">{"@context":"https://schema.org",'
                                 b'"@type":"BlogPosting","@id":"#post","name":"Guide des ateliers",'
                                 b'"mainEntityOfPage":{"@id":"#webpage"}}</script>'
                                 b'<h1>Guide des ateliers</h1><p>Atelier Est et Atelier Ouest</p>')
                return
            if self.path == '/links-batch':
                self.wfile.write(b'<main><article><h2><a href="/alpha">Alpha</a></h2></article>'
                                 b'<article><h2><a href="/beta">Beta</a></h2></article></main>')
                return
            if self.path == '/article':
                self.wfile.write(b'<meta property="og:type" content="article"><h1>Guide des ateliers</h1>')
                return
            if self.path.startswith('/items'):
                self.wfile.write(b'<main><article><h2><a href="/video/documentaire">Bande-annonce</a></h2></article></main>')
                return
            if self.path.startswith('/schema/agenda/'):
                if '/11?' in self.path:
                    body = (b'<article class="event"><h2><a href="/first?ref=agenda">Premier atelier</a></h2>'
                            b'<time>11 decembre</time><p class="venue">Salle Est</p></article>')
                elif '/12?' in self.path:
                    body = (b'<article class="event"><h2><a href="/second?ref=agenda">Deuxieme atelier</a></h2>'
                            b'<time datetime="2026-12-12T19:30:00+01:00" itemprop="startDate">12 decembre</time></article>'
                            b'<article class="event" hidden><h2><a href="/hidden">Cache</a></h2></article>')
                else:
                    body = (b'<article class="new-card"><h2><a href="/third?ref=agenda">Troisieme atelier</a></h2>'
                            b'<time>13 decembre</time></article>')
                self.wfile.write(b'<main>' + body + b'</main>')
                return
            if self.path == '/schema/events':
                self.wfile.write(b'<main><article><h2><a href="/tickets?ref=live">Atelier Est</a></h2>'
                                 b'<time>Jeudi 16 h.</time><p class="venue">Salle Est</p></article>'
                                 b'<article hidden><h2><a href="/hidden">Hidden event</a></h2></article></main>')
                return
            if self.path == '/visible-scope':
                self.wfile.write(b'<main><div id="host"></div><p hidden id="concealed">Private</p></main>'
                                 b'<script>setTimeout(()=>document.querySelector("#host").attachShadow({mode:"open"})'
                                 b'.innerHTML=\'<h2><a href="/agenda">Agenda</a></h2>\',180)</script>')
                return
            if self.path == '/semantic/agenda':
                self.wfile.write(b'<main itemscope itemtype="https://schema.org/ItemList">'
                                 b'<div itemprop="itemListElement"><h2><a href="/fete">Fete du parc</a></h2>'
                                 b'<time itemprop="startDate">20 h</time><p itemprop="location">Parc Nord</p></div>'
                                 b'<div itemprop="itemListElement"><h2><a href="/fete">Exposition</a></h2>'
                                 b'<time itemprop="startDate">21 h</time></div>'
                                 b'<div itemprop="itemListElement" hidden><h2><a href="/hidden">Cache</a></h2></div></main>')
                return
            if self.path == '/semantic/split-offer':
                self.wfile.write(b'<main><article itemscope itemtype="https://schema.org/Product">'
                                 b'<h1 itemprop="name">Billets</h1>'
                                 b'<section itemscope itemtype="https://schema.org/Offer">'
                                 b'<p itemprop="price">$45.00</p></section>'
                                 b'<section itemscope itemtype="https://schema.org/Offer">'
                                 b'<p itemprop="availability">Disponible</p></section></article></main>')
                return
            if self.path == '/semantic/offer':
                self.wfile.write(b'<main><article itemscope itemtype="https://schema.org/Product">'
                                 b'<h1 itemprop="name">Billets</h1><section itemscope itemtype="https://schema.org/Offer">'
                                 b'<s itemprop="price">$99.00</s><p itemprop="price">$45.00</p>'
                                 b'<p itemprop="availability">Disponible</p>'
                                 b'<a itemprop="url" href="/reserve?edition=fr">Reserver</a></section></article></main>')
                return
            if self.path == '/schema/offer':
                self.wfile.write(b'<main><article><h1>Billets</h1><p><s>$99.00</s></p>'
                                 b'<p itemprop="price">$45.00</p><p itemprop="availability">Disponible</p>'
                                 b'<a class="ticket" href="/reserve?edition=fr">Reserver</a></article></main>')
                return
            if self.path == '/schema/linked':
                self.wfile.write(b'<main><article><h2><a href="/a?edition=fr#detail">Premier</a></h2></article>'
                                 b'<article><h2><a href="/a?edition=fr#copy">Copie</a></h2></article>'
                                 b'<article hidden><h2><a href="/hidden">Cache</a></h2></article>'
                                 b'<article><h2><a href="/b">Deuxieme</a></h2></article></main>')
                return
            if self.path == '/schema/references':
                self.wfile.write(b'<main><h2><a href="/exhibit?edition=fr&amp;slot=1">Exposition</a></h2>'
                                 b'<a href="/exhibit?edition=fr&amp;slot=1">Details</a>'
                                 b'<a hidden href="/hidden">Cache</a>'
                                 b'<table><tr><td>004</td><td></td><td>Salle A</td></tr>'
                                 b'<tr hidden><td>009</td><td>28 h</td><td>Salle C</td></tr>'
                                 b'<tr><td>005</td><td>20 h</td><td>Salle B</td></tr></table></main>')
                return
            if self.path.startswith('/cold/agenda/'):
                self.wfile.write(b'<main><article class="event"><h2><a href="/jour/est">Atelier Est</a></h2>'
                                 b'<time>18 h</time><p class="venue">Salle Est</p></article>'
                                 b'<article class="event"><h2><a href="/jour/ouest">Atelier Ouest</a></h2>'
                                 b'<time>20 h</time></article></main>')
                return
            if self.path in ('/virtual', '/virtual-2'):
                self.wfile.write(_VIRTUAL_CATALOGUE_HTML.encode())
                return
            if self.path == '/long-reference':
                self.wfile.write(b'<main><h1>Guide</h1><p>' + b'Background material. ' * 1000
                                 + b'</p><p>Decision fact: installation is standalone.</p></main>')
                return
            if self.path == '/long-french-reference':
                self.wfile.write(b'<main><h1>Guide</h1><p>' + b'Renseignements generaux. ' * 2600
                                 + b'</p><p>Acheter un billet adulte au tarif de 30 euros.</p><p>'
                                 + b'Autres renseignements. ' * 90
                                 + b'</p><p>Billet famille disponible le dimanche.</p></main>')
                return
            if self.path == '/rank':
                self.wfile.write(b'<main><p>Horaires de visite et informations generales.</p>'
                                 b'<p>Acheter un billet adulte au tarif de $30.</p>'
                                 b'<a href="/information">Informations</a>'
                                 b'<a href="/billets?edition=fr&amp;groupe=1">Billet adulte</a>'
                                 b'<p>Voir aussi les animations.</p></main>')
                return
            if self.path == '/schema/news':
                self.wfile.write(b'<main><div class="post"><a class="title" href="/news/a?edition=fr">Un nouveau musee</a>'
                                 b'<time>Vendredi</time><a href="/auteur">Camille</a></div></main>')
                return
            if self.path == '/branch':
                self.wfile.write(b'<title>Atelier Central | Paris</title><main><h1>Atelier Central</h1>'
                                 b'<p>4 rue des Fleurs</p><a href="/cours">Nos cours</a>'
                                 b'<a href="/livraison">Nos livraisons</a></main>')
                return
            if self.path in {'/listing', '/listing-partial', '/listing-omitted', '/listing-fallback'}:
                self.wfile.write(b'<main><p>Par <a href="/auteur">Camille Dubois</a></p>'
                                 b'<article><h2><a href="/fiche/est">Atelier Est</a></h2><p>Jeudi 16 h.</p>'
                                 b'<a href="/fiche/est">Lire la suite</a></article>'
                                 b'<article><h2><a href="/fiche/ouest">Atelier Ouest</a></h2><p>Vendredi 19 h.</p>'
                                 b'<a href="/fiche/ouest">Lire la suite</a></article></main>')
                return
            self.wfile.write(f'<img src="http://localhost:{self.server.server_port}/blocked-asset">'.encode())
            self.wfile.write(b'''<title>Documentaire</title><main></main><script>
                setTimeout(() => document.querySelector('main').innerHTML =
                  '<a href="/video?v=abcd&amp;lang=fr">Bande-annonce</a>', 200);
                </script>''')

        def log_message(self, *_):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Source)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    home = tmp_path / 'runtime'
    port = _free_port()
    endpoint = f'http://127.0.0.1:{port}'
    base = f'http://127.0.0.1:{server.server_port}'
    monkeypatch.setenv('NULLION_HOME', str(home))
    monkeypatch.setenv('NULLION_CHECKPOINT_PATH', str(home / 'runtime.db'))
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'cdp')
    monkeypatch.setenv('NULLION_BROWSER_CDP_URL', endpoint)
    if worker:
        monkeypatch.setenv('NULLION_BROWSER_WORKER_PYTHON', sys.executable)
    else:
        from nullion.plugins.browser_plugin import browser_use_adapter

        monkeypatch.setattr(browser_use_adapter, 'browser_use_python', lambda: None)
    policy = BrowserPolicy()
    policy.block_private = False
    policy.blocked_domains = frozenset({'localhost'})
    registry = ToolRegistry()
    model_calls = []
    listing_provider_mode = 'complete'

    class Provider:
        def create(self, *, messages, tools, timeout, **_):
            assert timeout == 30
            model_calls.append((messages, tools))
            if tools[0]['name'] == 'select_visible_layout':
                assert 'Atelier Est' in messages[0]['content'][0]['text']
                schema = {'row_selector': 'article.event', 'fields': {
                    'title': 'h2', 'url': 'h2 a', 'date_time': 'time', 'venue': '.venue'}}
                return {'content': [{'type': 'tool_use', 'name': 'select_visible_layout', 'input': schema}],
                        'usage': {'input_tokens': 420, 'output_tokens': 30}}
            if listing_provider_mode == 'slow':
                time.sleep(16.3)
            if listing_provider_mode == 'failure':
                raise TimeoutError('fixture listing provider timeout')
            from nullion.prompt_injection import UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END, UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START

            evidence = messages[0]['content'][0]['text']
            packet = json.loads(evidence.removeprefix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_START)
                                    .removesuffix(UNTRUSTED_TOOL_OUTPUT_BOUNDARY_END))
            candidates = packet['candidates']
            if listing_provider_mode == 'branch':
                assert packet['title'] == 'Atelier Central | Paris'
                assert {c['title'] for c in candidates} == {'Nos cours', 'Nos livraisons'}
                assert all(c.get('context') != c['title'] for c in candidates)
                return {'content': [{'type': 'tool_use', 'name': 'select_listing_items', 'input': {'items': []}}]}
            items = []
            for label, detail in (('Atelier Est', 'Jeudi 16 h.'), ('Atelier Ouest', 'Vendredi 19 h.')):
                candidate, = [row for row in candidates if row['title'] == label]
                items.append({'source_index': candidate['source_index'],
                              'detail': 'Jeudi 16 h.' if listing_provider_mode == 'partial' else detail})
            if listing_provider_mode == 'omitted':
                items = items[:1]
            return {'content': [{'type': 'tool_use', 'name': 'select_listing_items', 'input': {'items': items}}],
                    'usage': {'input_tokens': 900, 'output_tokens': 42, 'cached_input_tokens': 0}}

    register_browser_tools(registry, policy=policy, model_client_getter=Provider)

    def read(pages):
        return registry.invoke(ToolInvocation('playwright-public', 'browser_read_pages', 'web:stagehand-public',
            {'pages': pages, 'independent_pages': True}, flow_context={'_public_research_page_read': True}))

    try:
        with sync_playwright() as playwright:
            context = playwright.chromium.launch_persistent_context(tmp_path / 'browser', headless=True,
                channel='chromium', args=[f'--remote-debugging-port={port}'])
            try:
                own_tab = context.pages[0]
                own_tab.goto('data:text/html,<title>Keep this tab</title>')
                handoff = read([{"url": base + "/handoff#opaque", "read_kind": "text"}])
                assert handoff.output["completed_pages"] == 1, handoff.output.get("pages")
                assert handoff.output["documents"][0]["url"] == base + "/landing"
                assert "210 x 297" in handoff.output["documents"][0]["text"]
                virtual = read([{'url': base + path, 'read_kind': 'items',
                    'item_schema': {'row_selector': 'article', 'fields': {'title': 'h2', 'url': 'a'}},
                    'virtual_scroll': {'container_selector': '#catalogue', 'scroll_count': 4, 'wait_after_scroll': .08}}
                    for path in ('/virtual', '/virtual-2')])
                assert virtual.status == 'completed', virtual
                assert [row['url'] for row in virtual.output['items']] == [f'{base}/item/{i}' for i in range(4)] * 2, (virtual.output["items"],virtual.output["pages"])
                from nullion.source_observation_contract import declared_source_rows
                declared = list(declared_source_rows(virtual.output))
                assert len({r['capture_row_id'] for _, _, fields, _, r in declared
                            if fields == ('capture_row_id',)}) == 8
                assert virtual.output['pages'][0]['coverage']['sampled_windows'] == 4
                assert {r['capture_id'] for r in virtual.output['items']} == {
                    p['capture_id'] for p in virtual.output['pages']}

                result = read([
                    {'url': base + '/redirect', 'read_kind': 'text', 'selector': 'main', 'ready_text': 'BANDE-ANNONCE'},
                    {'url': base + '/unsafe', 'read_kind': 'text'},
                    {'url': base + '/slow', 'read_kind': 'text', 'ready_selector': '#never'},
                ])
                record_property('playwright_elapsed_seconds', result.output.get('elapsed_seconds'))
                assert result.status == 'completed', result
                assert result.output['browser_read_driver'] == 'playwright'
                assert result.output['completed_pages'] == 1
                document, = result.output['documents']
                assert document['url'] == base + '/document?lang=fr&edition=2'
                assert document['text'] == 'Bande-annonce'
                assert document['capture_id'] == result.output['pages'][0]['capture_id']
                assert result.output['source_record_collections'][0]['identity_fields'] == ['capture_id']
                assert document['links'] == [{
                    'text': 'Bande-annonce', 'url': base + '/video?v=abcd&lang=fr', 'listing_content_link': True,
                }]
                assert [page['status'] for page in result.output['pages']] == ['completed', 'failed', 'failed']
                assert all('read_timing' not in page for page in result.output['pages'])
                assert set(result.response_requirements['_native_page_timings']) == {'0', '1', '2'}
                assert '/blocked' not in visits
                assert own_tab.title() == 'Keep this tab' and context.pages == [own_tab]
                own_tab.set_content('<title>Keep this tab</title><p>Modèle T47 : papier A4</p>'
                                    '<div style="break-before:page">Modèle T48<br>papier A3</div>')
                specification = own_tab.pdf()
                documents = read([{'url': base + '/fiche', 'read_kind': 'text'},
                                  {'url': base + '/corrupt.pdf', 'read_kind': 'text'}])
                assert documents.output.get('completed_pages') == 1, documents.output
                sheet, = documents.output['documents']
                assert sheet['url'] == base + '/fiche' and 'T47' in sheet['text'] and 'A4' in sheet['text']
                assert sheet['pdf_pages'] == 2
                assert [(n, sheet['text'][start:end]) for n, start, end in sheet['pdf_page_spans']] == [
                    (1, 'Modèle T47 : papier A4'), (2, 'Modèle T48\npapier A3')]
                mixed = read([
                    {'url': base + '/links-batch', 'read_kind': 'listing', 'max_items': 2},
                    {'url': base + '/article', 'read_kind': 'text'},
                ])
                assert mixed.status == 'completed'
                directory, article = mixed.output['documents']
                assert [row['text'] for row in directory['links']] == ['Alpha', 'Beta']
                assert 'Guide des ateliers' in article['text']
                assert [doc['capture_id'] for doc in (directory, article)] == [
                    page['capture_id'] for page in mixed.output['pages']]
                assert visits.count('/fiche') == 1
                assert documents.output['pages'][1]['status'] == 'failed'
                assert context.pages == [own_tab]
                mixed = read([{'url': base + '/blank', 'read_kind': 'text'},
                              {'url': base + '/article', 'read_kind': 'text'}])
                assert mixed.output['completed_pages'] == 1
                article, = mixed.output['documents']
                assert article['publisher_article'] is True and 'Guide des ateliers' in article['text']
                assert mixed.output['pages'][0]['failure_reason'] == 'source_empty'
                blog, = read([{'url': base + '/blog', 'read_kind': 'text'}]).output['documents']
                assert blog['publisher_article'] and 'Atelier Est' in blog['text']
                assert not blog.get('captured_subject_id')
                manual = read([{'url': base + '/manuel', 'read_kind': 'text'}])
                assert manual.output['completed_pages'] == 1, manual.output
                section, = manual.output['documents']
                assert section['url'] == base + '/mesures'
                assert '210 x 297 mm' in section['text'] and 'Studio 2100' not in section['text']
                assert any(link['url'] == base + '/formats' for link in section['links'])
                assert visits.count('/mesures') == 1
                variant = read([{'url': base + '/variant', 'read_kind': 'text'}])
                product, = variant.output['documents']
                from nullion.source_context_projection import native_document_title_field
                assert product[native_document_title_field(product)] == 'Studio 2100', product
                assert 'captured_subject_id' not in product
                assert '42' in product['observed_price']
                branch, = read([{'url': base + '/librairie', 'read_kind': 'text'}]).output['documents']
                assert branch['captured_subject_id'] == base + '/librairie#est'
                assert {f['label']: f['value'] for f in branch['structured_metadata']} == {
                    'Name': 'Librairie Est', 'Address': '24 rue Est'}
                assert visits.count('/librairie') == 1
                hydrated = read([{'url': base + '/late-details', 'read_kind': 'text'},
                                 {'url': base + '/catalogue', 'read_kind': 'text'}])
                assert 'Atelier du soir 18h' in hydrated.output['documents'][0]['text']
                assert visits.count('/late-details') == 1
                assert '自動両面印刷 AX-710' in hydrated.output['documents'][1]['text']
                assert visits.count('/catalogue') == visits.count('/specification') == 1
                dynamic = read([{'url': base + '/dynamic-items', 'read_kind': 'items',
                                 'item_schema': {'row_selector': 'article', 'fields': {
                                     'title': 'a', 'url': 'a', 'compact_text': 'span'}}}])
                assert dynamic.output['items'][0]['compact_text'] == '自動両面印刷 AX-710', dynamic
                for path in ('/deferred-document', '/busy-document'):
                    deferred = read([{'url': base + path, 'read_kind': 'text'}])
                    assert deferred.output['completed_pages'] == 1, deferred
                    document, = deferred.output['documents']
                    assert document['atomic_text_capture'] is True
                    assert 'Exposition tardive' in document['text']
                    assert any(link['url'] == base + '/tickets' for link in document['links'])
                repeat = read([{'url': base + '/items', 'read_kind': 'items',
                                'selector': 'main', 'ready_selector': 'main a'}])
                assert repeat.status == 'completed', repeat
                assert repeat.output['browser_read_driver'] == 'playwright'
                assert repeat.output['items'][0]['url'] == base + '/video/documentaire'
                assert repeat.output['items'][0]['title'] == 'Bande-annonce'
                assert context.pages == [own_tab]
                item_urls = [base + '/items?edition=1', base + '/items?edition=2']
                items = read([{'url': url, 'read_kind': 'items', 'max_items': 20} for url in item_urls])
                assert items.status == 'completed' and items.output['completed_pages'] == 2, items
                assert items.output['browser_read_driver'] == 'playwright'
                assert [page['page_url'] for page in items.output['pages']] == item_urls
                assert [row['source_page_url'] for row in items.output['items']] == item_urls
                assert all(row['url'] == base + '/video/documentaire' for row in items.output['items'])
                assert context.pages == [own_tab]
                listing_pages = [
                    {'url': base + '/schema/events', 'read_kind': 'items', 'item_schema': {
                        'row_selector': 'article',
                        'fields': {'title': 'h2', 'url': 'h2 a', 'date_time': 'time', 'venue': '.venue'},
                    }},
                    {'url': base + '/schema/news', 'read_kind': 'items', 'item_schema': {
                        'row_selector': '.post',
                        'fields': {'title': '.title', 'url': '.title', 'date_time': 'time', 'venue': '.venue'},
                    }},
                ]
                schema_result = registry.invoke(ToolInvocation('schema-listings', 'browser_read_pages',
                    'web:schema-listings', {'pages': listing_pages, 'independent_pages': True},
                    flow_context={'_public_research_page_read': True, '_browser_listing_extraction': True}))
                assert schema_result.status == 'completed' and schema_result.output['completed_pages'] == 2, schema_result
                event, article = schema_result.output['items']
                assert (event['date_time'], event['venue'], event['url'], event['source_page_url']) == (
                    'Jeudi 16 h.', 'Salle Est', base + '/tickets?ref=live', base + '/schema/events')
                assert (article['date_time'], article['url'], article['source_page_url']) == (
                    'Vendredi', base + '/news/a?edition=fr', base + '/schema/news')
                assert 'venue' not in article
                assert not model_calls and '/auteur' not in visits and '/hidden' not in visits
                assert context.pages == [own_tab]
                agenda = base + '/schema/agenda/2026/12/'

                def read_agenda(day, *, edition='fr', principal='web:agenda', schema=None):
                    request = {'url': f'{agenda}{day}?edition={edition}', 'read_kind': 'items',
                               'selector': 'main'}
                    if schema:
                        request['item_schema'] = schema
                    result = registry.invoke(ToolInvocation(f'agenda-{day}-{edition}-{principal}',
                        'browser_read_pages', principal, {'pages': [request]},
                        flow_context={'_public_research_page_read': True, '_browser_listing_extraction': True}))
                    assert result.status == 'completed', result
                    return result.output

                learned = read_agenda('11', schema={
                    'row_selector': 'article.event',
                    'fields': {'title': 'h2', 'url': 'h2 a', 'date_time': 'time', 'venue': '.venue'},
                })
                assert learned['items'][0]['venue'] == 'Salle Est'
                reused = read_agenda('12')
                assert reused['pages'][0]['listing_schema_status'] == 'reused'
                [event] = reused['items']
                assert (event['title'], event['date_time'], event['url'], event['source_page_url']) == (
                    'Deuxieme atelier', '12 decembre', base + '/second?ref=agenda', agenda + '12?edition=fr')
                assert event['timestamps'] == [{'property': 'startDate', 'value': '2026-12-12T19:30:00+01:00'}]
                assert 'venue' not in event
                drift = read_agenda('13')
                assert drift['pages'][0]['listing_schema_status'] == 'layout_unverified'
                assert drift['items'][0]['title'] == 'Troisieme atelier'
                assert visits.count('/schema/agenda/2026/12/13?edition=fr') == 1
                assert 'listing_schema_status' not in read_agenda('12', edition='en')['pages'][0]
                assert 'listing_schema_status' not in read_agenda('12', principal='web:another')['pages'][0]
                assert not model_calls and context.pages == [own_tab]
                comparison = read([
                    {'url': base + '/schema/offer', 'read_kind': 'detail', 'expected_heading': 'Billets',
                     'detail_schema': {'row_selector': 'article', 'fields': {
                        'title': 'h1', 'price': '[itemprop=price]', 'availability': '[itemprop=availability]',
                        'ticket_url': '.ticket'}}},
                    {'url': base + '/schema/references', 'read_kind': 'text', 'selector': 'main'},
                ])
                assert comparison.output['completed_pages'] == 2, comparison
                [detail] = comparison.output['details']
                assert detail['record'] == {
                    'title': 'Billets', 'price': '$45.00', 'availability': 'Disponible',
                    'ticket_url': base + '/reserve?edition=fr', 'url': base + '/schema/offer',
                }
                [document] = comparison.output['documents']
                assert document['headings'] == [{'level': 2, 'text': 'Exposition'}]
                assert [(link['text'], link['url'], link.get('heading_link')) for link in document['links']] == [
                    ('Exposition', base + '/exhibit?edition=fr&slot=1', True),
                    ('Details', base + '/exhibit?edition=fr&slot=1', None),
                ]
                assert document['table_text'] == '004\t\tSalle A\n005\t20 h\tSalle B'
                assert document['table_headers'] == [{'offset': 0, 'columns': []}]
                assert 'reference_markup' not in document
                fresh = read([
                    {'url': base + '/semantic/agenda', 'read_kind': 'items', 'research_query': 'événements'},
                    {'url': base + '/semantic/offer', 'read_kind': 'detail', 'expected_heading': 'Billets'},
                    {'url': base + '/semantic/split-offer', 'read_kind': 'detail', 'expected_heading': 'Billets'},
                ])
                assert fresh.output['completed_pages'] >= 2, fresh
                assert fresh.output['pages'][0]['listing_schema_status'] == 'semantic'
                assert fresh.output['pages'][1]['detail_schema_status'] == 'semantic'
                assert 'detail_schema_status' not in fresh.output['pages'][2]
                event, exhibit = fresh.output['items']
                assert (event['title'], event['date_time'], event['venue']) == ('Fete du parc', '20 h', 'Parc Nord')
                assert exhibit['title'] == 'Exposition' and 'venue' not in exhibit
                assert event['source_index'] != exhibit['source_index'] and event['url'] == exhibit['url']
                assert exhibit['date_time'] == '21 h'
                assert fresh.output['details'][0]['record']['price'] == '$45.00'
                assert fresh.output['details'][0]['capture_id'] == fresh.output['pages'][1]['capture_id']
                assert fresh.output['details'][0]['record']['ticket_url'] == base + '/reserve?edition=fr'
                assert visits.count('/semantic/agenda') == visits.count('/semantic/offer') == 1
                snapshots = read([{'url': base + '/schema/linked', 'read_kind': 'listing', 'max_items': 2}])
                [snapshot] = snapshots.output['documents']
                assert snapshots.output['pages'][0]['atomic_listing_capture']
                assert [(row['text'], row['url']) for row in snapshot['links']] == [
                    ('Premier', base + '/a?edition=fr#detail'), ('Deuxieme', base + '/b'),
                ]
                assert not model_calls and context.pages == [own_tab]
                from nullion.source_context_projection import browser_listing_records

                followed = registry.invoke(ToolInvocation('playwright-follow', 'browser_read_pages',
                    'web:stagehand-public', {'pages': [{'url': base + '/document?lang=fr&edition=2',
                        'follow_link_text': 'Bande-annonce', 'read_kind': 'text'}]},
                    flow_context={'_public_research_page_read': True}))
                assert followed.status == 'completed', followed
                assert followed.output['browser_read_driver'] == 'playwright'
                [page] = followed.output['pages']
                assert page['followed_link'] == {
                    'source_url': base + '/document?lang=fr&edition=2',
                    'destination_url': base + '/video?v=abcd&lang=fr',
                }
                assert page['page_url'] == followed.output['documents'][0]['url'] == base + '/video'
                assert '/video?v=abcd&lang=fr' in visits and '/video' in visits
                assert context.pages == [own_tab]
                assert not model_calls
                mixed = registry.invoke(ToolInvocation('mixed-follow', 'browser_read_pages',
                    'web:stagehand-public', {'independent_pages': True, 'pages': [
                        {'url': base + '/document?lang=fr&edition=2', 'follow_link_text': 'Bande-annonce',
                         'read_kind': 'text'},
                        {'url': base + '/semantic/agenda', 'read_kind': 'text'}]},
                    flow_context={'_public_research_page_read': True}))
                first, second = mixed.output['pages']
                assert first['followed_link'] == page['followed_link']
                assert second['page_url'] == base + '/semantic/agenda'
                assert mixed.output['completed_pages'] == 2 and context.pages == [own_tab]
                from nullion.tool_batching import coalesce_independent_reads

                calls = [dict(id=str(i), name="browser_read_pages", type="tool_use",
                              input=dict(independent_pages=True, pages=[dict(
                                  url=base + "/guides", read_kind="text", follow_link_text=label)]))
                         for i, label in enumerate(("寸法", "製品"))]
                combined, plans = coalesce_independent_reads(calls, registry, principal_id="web:stagehand-public")
                assert len(combined) == len(plans) == 1
                parallel = read(combined[0]["input"]["pages"])
                assert parallel.output["parallel_limit"] == 2
                assert [row["followed_link"]["destination_url"] for row in parallel.output["pages"]] == [
                    base + "/mesures", base + "/variant"]
                left, right = parallel.output["documents"]
                assert "210 x 297" in left["text"] and "Studio 2100" in right["text"]
                assert visits.count("/guides") == 2 and context.pages == [own_tab]
                listing_provider_mode = 'slow'
                listing = registry.invoke(ToolInvocation('playwright-listing', 'browser_read_pages', 'web:stagehand-public',
                    {'pages': [{'url': base + '/listing', 'read_kind': 'text'}]}, flow_context={
                        '_public_research_page_read': True, '_browser_listing_extraction': True}))
                assert len(model_calls) == 1, listing.output
                [extraction] = listing.output['browser_listing_extractions']
                assert extraction['status'] == 'completed' and extraction['matched_links'] == 2, (
                    extraction, model_calls[0][0][-1]['content'][-1]['text'][-2800:])
                document, = listing.output['documents']
                assert [record[2] for record in browser_listing_records(document)] == ['Atelier Est', 'Atelier Ouest'], (
                    document['links'], '\n'.join(part['text'] for call in model_calls for message in call[0]
                                                 for part in message['content'])[-2600:])
                assert extraction['captured_details'] == 2, extraction
                assert 16_000 < extraction['model_ms'] < 30_000, extraction
                assert extraction['model_input_chars'] > 0 and extraction['input_tokens'] == 900
                [page] = listing.output['pages']
                assert 'read_timing' not in page
                timing = listing.response_requirements['_native_page_timings']['0']
                assert timing['read_ms'] >= extraction['model_ms']
                assert timing['navigation_ms'] < timing['read_ms']
                assert corrupt_progress
                section, other_section = document['section_records']
                assert other_section['detail'] == 'Vendredi 19 h.'
                assert section['title'] == 'Atelier Est' and section['detail'] == 'Jeudi 16 h.'
                assert section['url'] == base + '/fiche/est'
                [index] = section['listing_link_indices']
                assert document['links'][index]['url'] == section['url']
                assert document['links'][index]['text'] == section['title']
                assert not any(link.get('listing_heading_link') or 'listing_candidate_text' in link
                               for link in document['links'])
                assert not any(link.get('listing_model_item') and link['text'] == 'Lire la suite'
                               for link in document['links'])
                assert visits.count('/listing') == 1 and '/auteur' not in visits

                listing_provider_mode = 'partial'
                partial = registry.invoke(ToolInvocation('playwright-listing-partial', 'browser_read_pages',
                    'web:stagehand-public', {'pages': [{'url': base + '/listing-partial', 'read_kind': 'text'}]},
                    flow_context={'_public_research_page_read': True, '_browser_listing_extraction': True}))
                [partial_diagnostic] = partial.output['browser_listing_extractions']
                assert partial_diagnostic['captured_details'] == 1 and visits.count('/listing-partial') == 1
                [partial_document] = partial.output['documents']
                assert [row['detail'] for row in partial_document['section_records']] == ['Jeudi 16 h.', 'Vendredi 19 h.']
                assert all(row['listing_link_indices'] for row in partial_document['section_records'])

                listing_provider_mode = 'omitted'
                omitted = registry.invoke(ToolInvocation('playwright-listing-omitted', 'browser_read_pages',
                    'web:stagehand-public', {'pages': [{'url': base + '/listing-omitted', 'read_kind': 'text'}]},
                    flow_context={'_public_research_page_read': True, '_browser_listing_extraction': True}))
                [omission_diagnostic] = omitted.output['browser_listing_extractions']
                assert omission_diagnostic['matched_links'] == 1
                [omission_document] = omitted.output['documents']
                assert [record[2] for record in browser_listing_records(omission_document)] == [
                    'Atelier Est', 'Atelier Ouest']
                assert [row['detail'] for row in omission_document['section_records']] == ['Jeudi 16 h.', 'Vendredi 19 h.']
                assert visits.count('/listing-omitted') == 1

                listing_provider_mode = 'failure'
                recovered = registry.invoke(ToolInvocation('playwright-listing-fallback', 'browser_read_pages',
                    'web:stagehand-public', {'pages': [{'url': base + '/listing-fallback', 'read_kind': 'text'}]},
                    flow_context={'_public_research_page_read': True, '_browser_listing_extraction': True}))
                assert len(model_calls) == 4 and recovered.status == 'completed'
                [diagnostic] = recovered.output['browser_listing_extractions']
                assert diagnostic['status'] == 'unavailable'
                [fallback] = recovered.output['documents']
                assert [row['detail'] for row in fallback['section_records']] == ['Jeudi 16 h.', 'Vendredi 19 h.']
                assert 'listing_markup' not in fallback and visits.count('/listing-fallback') == 1
                cold = read([{'url': base + '/cold/agenda/2026/12/11', 'read_kind': 'items',
                              'layout_goal': 'Trouver les ateliers et leurs horaires.'}])
                assert cold.output['pages'][0]['listing_schema_status'] == 'learned', cold
                assert cold.output['pages'][0]['layout_discovery']['input_tokens'] == 420
                assert [item['date_time'] for item in cold.output['items']] == ['18 h', '20 h']
                assert 'venue' not in cold.output['items'][1]
                assert len(model_calls) == 5
                warm = read([{'url': base + '/cold/agenda/2026/12/12', 'read_kind': 'items',
                              'layout_goal': 'Trouver les ateliers et leurs horaires.'}])
                assert warm.output['pages'][0]['listing_schema_status'] == 'reused'
                assert len(model_calls) == 5

                limited = read([{'url': base + '/cold/agenda/2026/12/13?edition=other', 'read_kind': 'items',
                                 'layout_goal': 'Trouver trois ateliers.', 'layout_min_items': 3}])
                assert limited.status == 'completed' and len(limited.output['items']) == 2
                assert limited.output['pages'][0]['layout_discovery']['status'] == 'unverified'
                assert len(model_calls) == 6

                longer = read([{'url': base + '/long-reference', 'read_kind': 'text'}])
                [long_document] = longer.output['documents']
                assert len(long_document['text']) > 16000 and not long_document['truncated']
                assert 'Decision fact: installation is standalone.' in long_document['text']
                assert visits.count('/long-reference') == 1
                shorter = read([{'url': base + '/long-reference', 'read_kind': 'text', 'max_text_chars': 16000}])
                [short_document] = shorter.output['documents']
                assert len(short_document['text']) == 16000 and short_document['truncated']
                focused = read([{'url': base + '/long-french-reference', 'read_kind': 'text',
                                 'max_text_chars': 16000, 'research_query': 'billet adulte'}])
                assert focused.status == 'completed', focused
                [focused_document] = focused.output['documents']
                assert focused_document['url'] == base + '/long-french-reference'
                assert len(focused_document['text']) == 16000 and focused_document['truncated']
                first_passage = focused_document['research_passage_offsets'][0]
                assert focused_document['captured_text_offset'] + first_passage['start'] > 50000
                passage = focused_document['text'][first_passage['start']:first_passage['end']]
                assert 'Acheter un billet adulte au tarif de 30 euros.' in passage
                assert visits.count('/long-french-reference') == 1
                from nullion.source_context_projection import compact_native_document_evidence
                focused_evidence = compact_native_document_evidence(
                    focused.output, focus_terms={'billet', 'adulte'})['document_evidence'][0]
                selected = next(window for window in focused_evidence['text_windows']
                                if 'tarif de 30 euros' in window['value'])
                assert any('Billet famille disponible le dimanche.' in w['value']
                           for w in focused_evidence['text_windows'])
                assert selected['json_pointer'] == '/documents/0/text'
                assert focused_document['text'][selected['offset']:selected['offset'] + selected['length']] == selected['value']
                ranked = read([{'url': base + '/rank', 'read_kind': 'text', 'research_query': 'billet adulte'}])
                [ranked_page] = ranked.output['documents']
                first = ranked_page['research_link_order'][0]
                assert ranked_page['links'][first]['url'] == base + '/billets?edition=fr&groupe=1'
                assert len(ranked_page['links']) == 2 and '$30' in ranked_page['text']
                assert ranked_page['research_passage_offsets']
                evidence = compact_native_document_evidence(ranked.output)['document_evidence'][0]
                assert evidence['links'][0]['json_pointer'] == f'/documents/0/links/{first}/url'
                assert len(model_calls) == 6
                layout_urls = [base + '/cold/agenda/2026/12/14?edition=a',
                               base + '/cold/agenda/2026/12/14?edition=b']
                mixed_layout = read([{'url': url, 'read_kind': 'items',
                                      'layout_goal': 'Trouver les ateliers et leurs horaires.'} for url in layout_urls])
                assert mixed_layout.status == 'completed' and mixed_layout.output['completed_pages'] == 2, mixed_layout
                assert [page['page_url'] for page in mixed_layout.output['pages']] == layout_urls
                assert [row['source_page_url'] for row in mixed_layout.output['items']] == [
                    layout_urls[0], layout_urls[0], layout_urls[1], layout_urls[1]]
                assert all(visits.count(url.removeprefix(base)) == 1 for url in layout_urls)
                assert len(model_calls) == 7
                assert sum(page['layout_discovery'].get('model_calls', 0)
                           for page in mixed_layout.output['pages']) == 1
                assert context.pages == [own_tab]
                principal = 'web:explicit-listing'
                opened = registry.invoke(ToolInvocation('navigate-semantic', 'browser_navigate', principal,
                    {'url': base + '/semantic/agenda'}))
                assert opened.status == 'completed', opened
                session = {'session_id': opened.output['session_id']}
                try:
                    direct = registry.invoke(ToolInvocation('extract-semantic', 'browser_extract_items', principal,
                        {**session, 'fields': ['title', 'url']}))
                    assert direct.status == 'completed', direct
                    assert direct.output['listing_schema_status'] == 'semantic'
                    assert [(row['title'], row['url']) for row in direct.output['items']] == [
                        ('Fete du parc', base + '/fete'), ('Exposition', base + '/fete'),
                    ]
                    assert direct.output['session_id'] == session['session_id']
                    declaration, = direct.output['source_record_collections']
                    assert declaration['identity_fields'] == ['title', 'url']
                    assert len({item['source_index'] for item in direct.output['items']}) == 2
                    assert declaration['change_identity_fields'] == []
                    from nullion.source_context_projection import rendered_document
                    registry.invoke(ToolInvocation('navigate-scope', 'browser_navigate', principal,
                                                  {**session, 'url': base + '/visible-scope'}))
                    hidden = registry.invoke(ToolInvocation('hidden', 'browser_extract_text', principal,
                                             {**session, 'selector': '#concealed', 'include_links': False}))
                    assert not rendered_document(hidden.output) and "Private" not in str(hidden.output)
                    visible = registry.invoke(ToolInvocation('visible', 'browser_extract_text', principal,
                                              {**session, 'selector': 'h2:has-text("Agenda")'}))
                    assert rendered_document(visible.output)['text'] == 'Agenda'
                    assert visible.output['links'][0]['url'] == base + '/agenda'
                    detail_open = registry.invoke(ToolInvocation('navigate-offer', 'browser_navigate', principal,
                        {**session, 'url': base + '/semantic/offer'}))
                    assert detail_open.status == 'completed', detail_open
                    detail = registry.invoke(ToolInvocation('extract-offer', 'browser_extract_detail', principal, session))
                    assert detail.status == 'completed', detail
                    assert detail.output['detail_schema_status'] == 'semantic'
                    assert detail.output['record']['price'] == '$45.00'
                    assert detail.output['record']['ticket_url'] == base + '/reserve?edition=fr'
                    assert detail.output['session_id'] == session['session_id']
                    assert len(model_calls) == 7
                finally:
                    registry.invoke(ToolInvocation('close-semantic', 'browser_close', principal, session))

                listing_provider_mode = 'branch'
                branch = registry.invoke(ToolInvocation('branch', 'browser_read_pages', 'web:branch',
                    {'pages': [{'url': base + '/branch', 'read_kind': 'text'}]}, flow_context={
                        '_public_research_page_read': True, '_browser_listing_extraction': True}))
                [location] = branch.output['documents']
                assert location['listing_extraction']['status'] == 'completed', location
                assert not browser_listing_records(location)
                assert '4 rue des Fleurs' in location['text'] and len(model_calls) == 8
                assert visits.count('/branch') == 1 and context.pages == [own_tab]

            finally:
                context.close()
    finally:
        server.shutdown()
        server.server_close()


def test_learned_detail_rereads_the_current_offer_without_another_model_call(tmp_path, monkeypatch):
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolInvocation, ToolRegistry
    from tests.e2e.test_web_surface_contracts import _free_port

    offers = iter(("$45.00", "$52.00"))

    class Source(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/billets":
                self.send_error(404)
                return
            price = next(offers)
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(f'''<main><article><h1>Billets</h1>
                <p><s>$99.00</s></p><p class="prix">{price}</p>
                <p class="etat">Disponible</p><a href="/reserve?edition=fr">Reserver</a>
                </article></main>'''.encode())

        def log_message(self, *args):
            pass

    class Provider:
        def create(self, *, tools, **kwargs):
            calls.append(tools[0]["name"])
            return {"content": [{"type": "tool_use", "name": "select_visible_layout", "input": {
                "row_selector": "article", "fields": {"title": "h1", "price": ".prix", "availability": ".etat",
                                                      "ticket_url": "a[href]"},
            }}], "usage": {"input_tokens": 110, "output_tokens": 24}}

    server = ThreadingHTTPServer(("127.0.0.1", 0), Source)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    port = _free_port()
    url = f"http://127.0.0.1:{server.server_port}/billets"
    home = tmp_path / "runtime"
    monkeypatch.setenv("NULLION_HOME", str(home))
    monkeypatch.setenv("NULLION_CHECKPOINT_PATH", str(home / "runtime.db"))
    monkeypatch.setenv("NULLION_BROWSER_BACKEND", "cdp")
    monkeypatch.setenv("NULLION_BROWSER_CDP_URL", f"http://127.0.0.1:{port}")
    policy = BrowserPolicy()
    policy.block_private = False
    registry = ToolRegistry()
    calls = []
    register_browser_tools(registry, policy=policy, model_client_getter=Provider)
    try:
        with sync_playwright() as playwright:
            context = playwright.chromium.launch_persistent_context(tmp_path / "browser", headless=True,
                channel="chromium", args=[f"--remote-debugging-port={port}"])
            try:
                def read(identifier, **options):
                    return registry.invoke(ToolInvocation(identifier, "browser_read_pages", "web:ticket-detail",
                        {"pages": [{"url": url, "read_kind": "detail", "expected_heading": "Billets", **options}]},
                        flow_context={"_public_research_page_read": True}))

                first = read("learn", layout_goal="Prix actuel, disponibilite et lien de reservation.")
                assert first.status == "completed", first
                assert first.output["pages"][0]["detail_schema_status"] == "learned", first.output
                assert first.output["details"][0]["record"]["price"] == "$45.00"
                second = read("reuse")
                assert second.status == "completed", second
                assert second.output["pages"][0]["detail_schema_status"] == "reused", second.output
                assert second.output["details"][0]["record"]["price"] == "$52.00"
                assert calls == ["select_visible_layout"]
            finally:
                context.close()
    finally:
        registry.run_cleanup_hooks()
        server.shutdown()
        server.server_close()


def test_virtual_list_keeps_equal_labels_with_distinct_sourced_links():
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import VirtualItemsRead
    from nullion.plugins.browser_plugin.crawl4ai_records import (
        RenderedItemSchema, extract_virtual_items, virtual_items_snapshot,
    )

    schema = RenderedItemSchema(row_selector="article", fields={"title": "h2", "url": "a"})
    options = VirtualItemsRead(container_selector="#catalogue", scroll_count=4, wait_after_scroll=.08)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        url = "https://museum.example/catalogue"
        page.route(url, lambda route: route.fulfill(content_type="text/html; charset=utf-8",
                                                   body=_VIRTUAL_CATALOGUE_HTML))
        page.goto(url)
        capture = page.evaluate(virtual_items_snapshot(schema, "#catalogue", 12, options))
        page.set_content('<div id="catalogue">' + '<article><h2>同名</h2><a href="https://museum.example/b">資料</a></article>' * 2 + '</div>')
        siblings = page.evaluate(virtual_items_snapshot(schema, "#catalogue", 12, options))
        browser.close()

    shared = extract_virtual_items(siblings, BrowserPolicy(), 12)
    assert len({row["capture_row_id"] for row in shared["items"]}) == 2

    result = extract_virtual_items(capture, BrowserPolicy(), 12)
    assert [row["url"] for row in result["items"]] == [f"https://museum.example/item/{i}" for i in range(4)]
    assert {row["title"] for row in result["items"]} == {"展示"}
    assert result["coverage"]["sampled_windows"] == 4
    assert result["coverage"]["truncated"] is False


@pytest.mark.asyncio
async def test_public_read_keeps_visible_content_when_a_resource_stalls():
    import asyncio
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        page = await browser.new_page()
        backend = PublicReadBackend(None, None, False, None)
        backend.tabs['owned'] = ReadTab(page)
        await page.route('https://event.test/', lambda route: route.fulfill(
            content_type='text/html', body='<main>Atelier 18h</main><img src="/image">'))
        pending = asyncio.Event()

        async def stall(route):
            await pending.wait()
            await route.abort()

        await page.route('https://event.test/image', stall)
        try:
            await page.goto('https://event.test/', wait_until='domcontentloaded')
            await asyncio.wait_for(backend.wait_for_document_load('owned', .1), timeout=1)
            assert await backend.extract_text('owned', 'main') == 'Atelier 18h'
        finally:
            pending.set()
            await page.wait_for_load_state('load', timeout=2000)
            await browser.close()


@pytest.mark.asyncio
async def test_rendered_listing_price_is_scoped_to_one_destination():
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.browser_reads import text_links_script
    from nullion.plugins.browser_plugin.browser_tools import _browser_extract_items_script
    from nullion.plugins.browser_plugin.browser_policy import get_default_policy
    from nullion.plugins.browser_plugin.crawl4ai_records import (
        RenderedItemSchema, extract_item_schema, item_schema_snapshot, parse_page_references,
    )
    from nullion.plugins.browser_plugin.public_page_reads import ListingEntries, bind_listing_entries

    async with async_playwright() as pw:
        browser = await pw.chromium.launch()
        page = await browser.new_page()
        await page.route('https://maker.test/', lambda route: route.fulfill(content_type='text/html', body="""
            <meta charset="utf-8"><main>
              <article><a href="/1">機種 7001</a><p>販売中 ¥1200</p></article>
              <article><a href="/2">機種 7001e</a><p>販売中 ¥1800</p></article>
              <article><a href="/3">東</a><a href="/4">西</a><p>¥9999</p></article>
            </main>"""))
        await page.goto('https://maker.test/')
        doc = parse_page_references(await page.evaluate(text_links_script(
            capture_text=True, capture_sections=True, listing_candidates=True, capture_listing_details=True)))
        await page.locator('article p').first.evaluate("(p) => p.prepend('詳しい商品説明。'.repeat(55))")
        listing = await page.evaluate(_browser_extract_items_script())
        schema = RenderedItemSchema(row_selector='article', fields={'title': 'a', 'url': 'a'})
        for learned in (True, False):
            capture = await page.evaluate(item_schema_snapshot(schema, None, 2, include_row=learned))
            first, second = extract_item_schema(capture, get_default_policy())['items']
            if learned:
                assert '¥1200' in first['compact_text'] and '¥1800' not in first['compact_text']
                assert '¥1800' in second['compact_text'] and '¥1200' not in second['compact_text']
            else:
                assert 'compact_text' not in first
        await browser.close()

    card = next(item for item in listing['items'] if item['url'] == 'https://maker.test/1')
    assert '¥1200' in card['compact_text'] and '¥1800' not in card['compact_text']

    context = {i: row.pop('listing_candidate_text') for i, row in enumerate(doc['links'])}
    entries = ListingEntries(items=[{'source_index': i, 'detail': None} for i in context])
    bind_listing_entries(doc, entries, context)
    for link, price, other in zip(doc['links'][:2], ['¥1200', '¥1800'], ['¥1800', '¥1200']):
        fragment = doc['text'][slice(*link['listing_spans']['text'])]
        assert price in fragment and other not in fragment
    assert all('listing_spans' not in link for link in doc['links'][2:])


def test_hidden_children_do_not_erase_visible_listing_fields():
    from hypothesis import example, given, settings, strategies as st
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_policy import get_default_policy
    from nullion.plugins.browser_plugin.crawl4ai_records import (
        RenderedItemSchema, extract_item_schema, item_schema_snapshot,
    )

    schema = RenderedItemSchema(row_selector='article', fields={'title': 'a', 'url': 'a', 'compact_text': '.rating'})
    script = item_schema_snapshot(schema, None, 2, include_row=True)
    fields_only = item_schema_snapshot(schema, None, 2, include_row=False)
    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        page = browser.new_page()
        page.route('https://maker.test/', lambda route: route.fulfill(content_type='text/html', body='<main></main>'))
        page.goto('https://maker.test/')

        @settings(max_examples=24, deadline=None)
        @example(hidden='aria-hidden="true"', price=10, before=False)
        @given(hidden=st.sampled_from(['aria-hidden="true"', 'inert', 'hidden', 'style="display:none"']),
               price=st.integers(10, 9999), before=st.booleans())
        def check(hidden, price, before):
            excluded = f'<span {hidden}><b>除外</b></span>'
            shown = f'<div><span>価格 ¥</span><span>{price}</span></div><div><span>12月</span><br>15日</div>'
            page.set_content(f'<article><a href="/1">東{excluded}</a><span class="rating">4.8</span>'
                             f'{excluded + shown if before else shown + excluded}'
                             '</article><article><a href="/2">西</a><p>別の価格</p></article>')
            first, second = extract_item_schema(page.evaluate(script), get_default_policy())['items']
            assert first['title'] == '東'
            assert f'¥{price} 12月 15日' in ' '.join(first.get('compact_text', '').split())
            assert '除外' not in first['compact_text'] and '別の価格' not in first['compact_text']
            assert '¥' not in second['compact_text']
            assert '4.8' in first['compact_text']
            manual = extract_item_schema(page.evaluate(fields_only), get_default_policy())['items'][0]
            assert manual['compact_text'] == '4.8'
            assert 'selected_text' not in first
            page.set_content(f'<article><a href="/1">東</a><p>{"文" * 505}</p><span class="rating">{price}円</span>'
                             f'</article><article><a href="/2">西</a><span class="rating">別の価格</span></article>')
            first, second = extract_item_schema(page.evaluate(script), get_default_policy())['items']
            assert first['selected_text'] == f'{price}円'
            assert 'selected_text' not in second

            nested = RenderedItemSchema(row_selector='article', fields={
                'title': 'h2', 'date_time': 'time', 'venue': '.venue'})
            page.set_content(f'<article><h2>東</h2><div class="venue"><article><h2>西</h2><time>{price}</time>'
                             '<span class="venue">別館</span></article></div></article>')
            parent, child = extract_item_schema(
                page.evaluate(item_schema_snapshot(nested, None, 2)), get_default_policy())['items']
            assert parent == {'source_index': 0, 'title': '東'}
            assert child['date_time'] == str(price) and child['venue'] == '別館'

        check()
        browser.close()


@pytest.mark.asyncio
async def test_public_aliases_keep_both_receipts_and_one_rendered_document():
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch, execute_page_batch
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        context = await browser.new_context()
        destination = "https://shop.test/catalogue"

        async def respond(route):
            await route.fulfill(content_type="text/html; charset=utf-8",
                body="<script>history.replaceState(null, '', '/catalogue')</script><main>東京の書店</main>")

        await context.route("https://shop.test/**", respond)

        class RoutedBackend(PublicReadBackend):
            async def _open(self, session):
                self.tabs[session] = ReadTab(await context.new_page())
                return self.tabs[session]

        policy = BrowserPolicy()
        backend = RoutedBackend(context, policy, False, None)
        urls = ["https://shop.test/a", "https://shop.test/b"]
        batch = PageReadBatch.model_validate({"independent_pages": True,
            "pages": [{"url": url, "read_kind": "text"} for url in urls]})
        rows, _, _ = await execute_page_batch(backend, policy, batch, parent_session="public",
            invocation_id="aliases", reused_pages={}, allow_private=False, budget=20,
            flow_context={"_public_research_page_read": True}, focus_public_text=True)
        assert [row["requested_url"] for row in rows] == urls
        assert all(row.get("page_url") == destination for row in rows), rows
        assert sum(row.get("shared_capture", False) for row in rows) == 1
        assert [row["data"]["text"] for row in rows if "data" in row] == ["東京の書店"]
        assert not context.pages
        await browser.close()


@pytest.mark.asyncio
async def test_public_search_capture_exposes_destinations_without_promoting_query():
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch, execute_page_batch
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        context = await browser.new_context()
        destination = "https://shop.test/catalogue"

        async def respond(route):
            await route.fulfill(content_type="text/html; charset=utf-8",
                body=f"""<title>libros — resultados</title><main style="white-space:pre">\t</main>
                <script>setTimeout(() => document.querySelector("main").innerHTML =
                    '<h2><a href="{destination}">Librería</a></h2>', 400)</script>""")

        await context.route("https://www.google.com/**", respond)

        class RoutedBackend(PublicReadBackend):
            async def _open(self, session):
                self.tabs[session] = ReadTab(await context.new_page())
                return self.tabs[session]

        policy = BrowserPolicy()
        backend = RoutedBackend(context, policy, False, None)
        urls = ["https://www.google.com/search?q=libros"]
        batch = PageReadBatch.model_validate({"independent_pages": True,
            "pages": [{"url": url, "read_kind": "text"} for url in urls]})
        rows, _, _ = await execute_page_batch(backend, policy, batch, parent_session="public",
            invocation_id="aliases", reused_pages={}, allow_private=False, budget=20,
            flow_context={"_public_research_page_read": True}, focus_public_text=True)
        from nullion.search_coverage import browser_search_hits

        data = rows[0]["data"]
        assert data.get("publisher_collection"), data
        hits = browser_search_hits({"result_kind": "browser_page_collection", "documents": [data]})
        assert [hit["url"] for hit in hits] == [destination]
        assert not context.pages

        # The interactive reader captures a single page without batch metadata.
        from nullion.plugins.browser_plugin.browser_reads import text_links_script
        from nullion.plugins.browser_plugin.browser_tools import _project_text_capture_metadata
        from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

        tab = await context.new_page()
        await tab.goto(urls[0])
        await tab.get_by_role("link").wait_for()
        capture = parse_page_references(await tab.evaluate(text_links_script(capture_text=True)))
        single = {"result_kind": "browser_rendered_text", "page_url": capture["url"], "text": capture["text"]}
        _project_text_capture_metadata(single, capture, include_links=True)
        assert [hit["url"] for hit in browser_search_hits(single)] == [destination]
        await tab.close()
        await browser.close()


@pytest.mark.asyncio
async def test_independent_public_reads_overlap_three_hosts_and_release_tabs(record_property):
    import asyncio
    import time
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch, execute_page_batch
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        context = await browser.new_context()
        urls = [f'https://site{i}.test/detail' for i in range(3)]
        active = set()
        barrier = asyncio.Event()

        async def respond(route):
            active.add(route.request.url)
            if active == set(urls):
                barrier.set()
            await barrier.wait()
            await route.fulfill(content_type='text/html; charset=utf-8',
                                body=f'<main>記録 {urls.index(route.request.url)}</main>')

        await context.route('https://*.test/detail', respond)

        class RoutedBackend(PublicReadBackend):
            async def _open(self, session):
                self.tabs[session] = ReadTab(await context.new_page())
                return self.tabs[session]

        policy = BrowserPolicy()
        backend = RoutedBackend(context, policy, False, None)
        batch = PageReadBatch.model_validate({'independent_pages': True,
            'pages': [{'url': url, 'read_kind': 'text'} for url in urls]})
        started = time.monotonic()
        rows, _, _ = await execute_page_batch(backend, policy, batch, parent_session='public',
            invocation_id='parallel', reused_pages={}, allow_private=False, budget=10,
            flow_context={'_public_research_page_read': True}, focus_public_text=True)
        elapsed = time.monotonic() - started
        record_property('parallel_read_seconds', elapsed)
        assert barrier.is_set() and elapsed < 10, rows
        assert [row['requested_url'] for row in rows] == urls
        assert [row['data']['text'] for row in rows] == [f'記録 {i}' for i in range(3)]
        assert not context.pages
        await browser.close()


@pytest.mark.asyncio
async def test_empty_primary_region_waits_for_the_mount_and_visible_controls_survive_long_menus():
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab
    from nullion.plugins.browser_plugin.adaptive_browser import _CAPTURE
    from nullion.plugins.browser_plugin.browser_use_adapter import PageEvidence
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from types import SimpleNamespace

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        page = await browser.new_page()
        backend = PublicReadBackend(None, None, False, None)
        backend.tabs['owned'] = ReadTab(page)
        url = 'https://shop.test/list'
        html = '''<html><head><meta charset="utf-8"><title></title></head>
        <body><nav>''' + '<button>その他</button>' * 130 + '''</nav><main></main>
        <footer>資料</footer><script>
        setTimeout(() => {
           document.querySelector("main").innerHTML = '<h1>開館予定</h1><button aria-label="空席 19:30">入場</button>';
           document.title = "開館予定";
        }, 300);</script></body></html>'''
        await page.route(url, lambda route: route.fulfill(content_type="text/html", body=html))
        try:
            await page.goto(url, wait_until="domcontentloaded")
            await backend.wait_for_document_load("owned", 3)
            assert '開館予定' in await backend.extract_text("owned", "main")
            evidence = PageEvidence('operator', BrowserPolicy(), text_capture=lambda: page.evaluate(_CAPTURE))
            await evidence.capture(SimpleNamespace(url=url, title=await page.title(), dom_state=None, screenshot=None))
            [control] = evidence.page_state(query="19:30")["controls"]
            assert control['control_index'] >= 130 and control['label'] == "空席 19:30"
            assert not control['disabled']

            from nullion.plugins.browser_plugin.browser_tools import _browser_snapshot_script
            from nullion.search_coverage import observed_browser_controls

            await page.locator("main").evaluate("""node => node.innerHTML =
                '<button name="slot">19:00</button><button>19:30</button>' +
                '<fieldset disabled><button>20:00</button></fieldset>' +
                '<div inert><button>20:30</button></div>' +
                '<div aria-disabled="true"><button>21:00</button></div>' +
                '<div style="opacity:0"><button>21:30</button></div>'""")
            snapshot = await page.evaluate(_browser_snapshot_script(scope_selector="main"))
            actions = observed_browser_controls({"page_url": url, "snapshot": snapshot}, "browser_snapshot")
            assert [(field, value) for _, field, value in actions] == [("text", "19:00"), ("text", "19:30")]
        finally:
            await browser.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('shell', [True, False])
async def test_document_with_a_title_waits_for_the_visible_section_only(record_property, shell):
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab

    elapsed = []
    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        page = await browser.new_page()
        backend = PublicReadBackend(None, None, False, None)
        backend.tabs["owned"] = ReadTab(page)
        base = "https://example.test/catalog/"
        html = """<html><head><meta charset="utf-8"><title>資料</title></head>
        <body><main><h1>展示</h1><section id="results">   </section>
        <div style="display:none"><section id="other"></section></div>
        <div hidden><article aria-busy="true"></article></div>
        <div style="opacity:0"><section id="sponsor"> </section></div></main>
        <script>addEventListener("load", () => setTimeout(() => {
            document.getElementById("results").textContent = "夜の部 19:30";
        }, 275));</script></body></html>"""
        if shell:
            html = """<html><head><meta charset="utf-8"><title>資料</title></head>
                <body><nav><a href="/">案内</a></nav><main>1　選択　2　確認　3　完了</main>
                <script type="module">setTimeout(() => {
                    document.querySelector('main').innerHTML = '<h2>夜の部 19:30</h2>';
                }, 275)</script></body></html>"""
        await page.route(base + "*", lambda route: route.fulfill(content_type="text/html", body=html))
        try:
            for index in range(3):
                await page.goto(base + str(index), wait_until="domcontentloaded")
                started = time.monotonic()
                await backend.wait_for_document_load("owned", 3)
                elapsed.append(time.monotonic() - started)
                assert "夜の部 19:30" in await backend.extract_text("owned", "main")
            record_property("document_ready_ms", [round(n * 1000) for n in elapsed])
            assert sum(elapsed) / len(elapsed) < 1, elapsed
            assert max(elapsed) < 2, elapsed
        finally:
            await browser.close()


def test_table_schedule_survives_browser_capture():
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

    with sync_playwright() as engine:
        browser = engine.chromium.launch()
        page = browser.new_page()
        page.route('**/*', lambda route: route.fulfill(content_type='text/html; charset=utf-8', body="""
            <table><tr><td><a href="/a">映画</a><a href="/rating">R</a></td>
            <td><a href="/buy">券</a><a href="/t?at=2026-12-18+16:00">4:00</a></td></tr>
            <tr><td><a href="/b">Étoile</a></td>
            <td><a href="/t?at=2026-12-18+7:00">7:00a</a></td></tr></table>"""))
        page.goto('https://example.org/list?day=2026-12-18')
        capture = page.evaluate(text_links_script(capture_text=True, capture_sections=True, capture_metadata=True))
        browser.close()
    parse_page_references(capture)
    # Each time stays in the row of its own title, with the link that holds its date.
    assert [line.split() for line in capture['text'].splitlines()] == [['映画R', '券4:00'], ['Étoile', '7:00a']]
    assert {link['text']: link['url'].partition('?at=')[2] for link in capture['links'] if '?at=' in link['url']} == {
        '4:00': '2026-12-18+16:00', '7:00a': '2026-12-18+7:00'}


def test_link_row_schedule_survives_browser_capture():
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import text_links_script, _parse_captured_listings
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

    url = 'https://example.org/list?day=2026-12-18'
    with sync_playwright() as engine:
        browser = engine.chromium.launch()
        page = browser.new_page()
        page.route('**/*', lambda route: route.fulfill(content_type='text/html; charset=utf-8', body="""
            <main><a href="?day=2026-12-18">Dec 18</a>
            <article><h2>映画</h2><div><a href="/a">9:30am</a><a hidden href="/b">6:00pm</a>
            <a href="/c">1:00pm</a></div>
            <div>Dec 18 <a href="/d"><time>10:30am</time></a> Dec 19 <a href="/e"><time>2:00pm</time></a></div>
            <div role="listitem"><div><a href="/f">4:00pm</a><a href="/g">5:00pm</a></div></div></article>
            <article><h2>Étoile</h2><time>4:30pm</time><time>8:00pm</time></article>
            <h4>北</h4><div role="heading" aria-level="5">南</div></main>"""))
        page.goto(url)
        capture = page.evaluate(text_links_script(capture_text=True, capture_sections=True, capture_metadata=True))
        browser.close()
    parse_page_references(capture)
    _parse_captured_listings(capture, url)
    assert capture['headings'][-2:] == [{'level': 4, 'text': '北'}, {'level': 5, 'text': '南'}]
    assert {row['title']: row['detail'] for row in capture['section_records']} == {
        '映画': '9:30am\n1:00pm', 'Étoile': '4:30pm\n8:00pm'}
    assert '6:00pm' not in str(capture['section_records'])


@pytest.mark.asyncio
async def test_supplied_page_content():
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_reads import PageReadBatch, execute_page_batch
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        context = await browser.new_context()
        url = "https://museum.test/guide"
        visits = []

        async def respond(route):
            visits.append(route.request.url)
            await route.fulfill(content_type="text/html; charset=utf-8",
                body=f'<main>展示 {len(visits)}<p hidden>Secret</p><article><h2><a href="/exposicion/a">Exposición de fotografía contemporánea</a></h2></article></main>')

        await context.route("https://museum.test/**", respond)

        class RoutedBackend(PublicReadBackend):
            async def _open(self, session):
                self.tabs[session] = ReadTab(await context.new_page())
                return self.tabs[session]

        policy = BrowserPolicy()
        backend = RoutedBackend(context, policy, False, None)
        for i, options in enumerate([{}, {}, {"read_kind": "items"}, {}], 1):
            batch = PageReadBatch.model_validate({"pages": [{"url": url, **options}]})
            rows, _, _ = await execute_page_batch(backend, policy, batch, parent_session="public",
                invocation_id=f"read-{i}", reused_pages={}, allow_private=False, budget=20,
                flow_context={"_supplied_page_content": i != 4})
            assert rows[0]["status"] == "completed", rows
            data = rows[0]["data"]
            assert any(item.get("url") == "https://museum.test/exposicion/a" for item in data["items"]), str(data)
            if i <= 2:
                doc = data["page_document"]
                assert doc["url"] == url and f"展示 {i}" in doc["text"] and "Secret" not in doc["text"]
            else:
                assert "page_document" not in data
        assert visits == [url] * 4
        assert not context.pages
        await browser.close()


def test_two_public_reads_overlap_and_only_close_owned_tabs(tmp_path, monkeypatch, record_property):
    from concurrent.futures import ThreadPoolExecutor
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolInvocation, ToolRegistry
    from tests.e2e.test_web_surface_contracts import _free_port

    # Both workers must reach their own resource while the other is still open.
    # Serializing the entire browser will break the barrier, regardless of CPU speed.
    gate = threading.Barrier(2, timeout=12)
    labels = {'/left': 'Exposition du jardin', '/right': '演奏会の予定'}

    class Page(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path not in labels:
                self.send_error(404)
                return
            try:
                gate.wait()
            except threading.BrokenBarrierError:
                self.send_error(503)
                return
            self.send_response(200)
            self.send_header('Content-Type', 'text/html; charset=utf-8')
            self.end_headers()
            title = ('別館|' if self.path == '/left' else '▶ ') + labels[self.path]
            self.wfile.write(f'<title>{title}</title><main><h1>{labels[self.path]}</h1></main>'.encode())

    home = tmp_path / 'runtime'
    port = _free_port()
    monkeypatch.setenv('NULLION_HOME', str(home))
    monkeypatch.setenv('NULLION_CHECKPOINT_PATH', str(home / 'runtime.db'))
    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'cdp')
    monkeypatch.setenv('NULLION_BROWSER_CDP_URL', f'http://127.0.0.1:{port}')
    monkeypatch.setenv('NULLION_BROWSER_WORKER_PYTHON', sys.executable)
    policy = BrowserPolicy()
    policy.block_private = False
    registry = ToolRegistry()
    register_browser_tools(registry, policy=policy)

    with ThreadingHTTPServer(('127.0.0.1', 0), Page) as server, sync_playwright() as pw:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        browser = pw.chromium.launch_persistent_context(tmp_path / 'browser', headless=True, channel='chromium',
            args=[f'--remote-debugging-port={port}'])
        try:
            user_page = browser.pages[0]
            user_page.goto('data:text/html,<title>Keep me</title>')

            def read(path):
                return registry.invoke(ToolInvocation(path[1:], 'browser_read_pages', 'web:two-workers', {
                    'pages': [{'url': f'http://127.0.0.1:{server.server_port}{path}', 'read_kind': 'text'}],
                }, flow_context={'_public_research_page_read': True, 'request_id': path[1:]}))

            started = time.monotonic()
            with ThreadPoolExecutor(max_workers=2) as pool:
                results = list(pool.map(read, labels))
            record_property('concurrent_public_read_seconds', time.monotonic() - started)
            for path, result in zip(labels, results, strict=True):
                assert result.status == 'completed' and result.output['documents'], result.output
                doc = result.output['documents'][0]
                assert doc['primary_heading'] == labels[path]
                assert not doc.get('observed_title')
                contents = doc['text']
                assert [value for value in labels.values() if value in contents] == [labels[path]]
            assert not gate.broken and user_page.title() == 'Keep me' and browser.pages == [user_page]
        finally:
            browser.close()
            server.shutdown()


@pytest.mark.asyncio
async def test_empty_adaptive_page_waits_for_visible_controls():
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.adaptive_browser import _capture_ready_page

    async with async_playwright() as pw:
        browser = await pw.chromium.launch()
        try:
            page = await browser.new_page()
            await page.set_content('<div role="main"><button hidden>Invisible</button></div>')
            await page.evaluate("""() => {setTimeout(() => {
                document.querySelector('main, [role="main"]').innerHTML = '<button>確認</button>';
            }, 150)}""")
            state = await _capture_ready_page(page)
            assert '確認' in state['text'] and len(state['controls']) == 1
        finally:
            await browser.close()


def test_control_values_survive_both_capture_paths():
    from hypothesis import example, given, settings, strategies as st
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.adaptive_browser import _CAPTURE
    from nullion.plugins.browser_plugin.browser_tools import _browser_snapshot_script

    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        try:
            page = browser.new_page()

            @settings(deadline=None, max_examples=16)
            @example(0, '選択')
            @given(st.integers(-1000, 1000), st.sampled_from(['表示', 'مدينة', 'Choix']))
            def check(number, label):
                page.set_content(f'''<main><ul><li role="option" value="{number}">{label}</li></ul>
                    <input type="password" value="private-one"><input autocomplete="one-time-code"
                    value="private-two"><input type="text" autocomplete="section-p billing cc-number"
                    value="private-card"><span hidden id="h">private-label</span>
                    <select style="display:none" id="covered"><option>à</option></select>
                    <select autocomplete="cc-exp-month"><option selected value="private-code">5</option></select>
                    <button aria-labelledby="h">続ける</button></main>''')
                adaptive = page.evaluate(_CAPTURE)['controls']
                assert next(x for x in adaptive if x.get("id") == "covered")["visible"] is False
                private, = [x for x in adaptive if x["tag"] == "SELECT" and x.get("id") != "covered"]
                assert private["text"] == "" and private["value"] is None and "options" not in private
                native = page.evaluate(_browser_snapshot_script(prefer_content_controls=True))['elements']
                for rows in (adaptive, native):
                    option, = [item for item in rows if item.get('role') == 'option']
                    assert option['value'] == str(number)
                    assert all(secret not in str(rows) for secret in ('private-one', 'private-two', 'private-card', 'private-code', 'private-label'))
                    assert any(row.get('text') == '続ける' for row in rows)

            check()
        finally:
            browser.close()


def test_open_components_keep_their_own_action_ids_and_selection_state():
    from hypothesis import example, given, settings, strategies as st
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.adaptive_browser import _CAPTURE
    from nullion.plugins.browser_plugin.browser_tools import (
        _browser_click_id_script, _browser_select_combobox_script, _browser_snapshot_script, _browser_type_id_script,
    )

    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        try:
            page = browser.new_page()

            @settings(deadline=None, max_examples=16)
            @example('進む', False, 1, False)
            @given(st.sampled_from(['تأكيد', 'Suite', '進む']), st.booleans(), st.integers(1, 3), st.booleans())
            def check(label, selected, depth, styled):
                page.set_content(f"""<main><button>{label}</button><outer-host></outer-host>
                    <x-hidden aria-hidden="true"></x-hidden><x-disabled aria-disabled="true"></x-disabled>
                    <x-closed></x-closed><x-wrap><button>blocked</button></x-wrap><output></output></main>""")
                page.evaluate("""([depth, selected, label, styled]) => {
                    document.querySelector('x-wrap').attachShadow({mode:'open'}).innerHTML =
                        '<div aria-disabled="true"><slot></slot></div>';
                    let node = document.querySelector('outer-host');
                    for (let i=1; i<depth; i++) {
                        const next = document.createElement('inner-host');
                        node.attachShadow({mode:'open'}).append(next);
                        node = next;
                    }
                    const root = node.attachShadow({mode:'open'});
                    root.innerHTML = '<div role="option">候補</div><label for="f">検索</label>' +
                        '<input id="f"><select><option>一</option><option>二</option></select>' +
                        '<inner-action></inner-action><input type="password" aria-label="秘密" value="private-value">';
                    const row = root.querySelector('div');
                    row.setAttribute('aria-selected', selected);
                    row.onclick = () => row.setAttribute('aria-selected', !selected);
                    const action = root.querySelector('inner-action');
                    action.innerHTML = styled ? '<b>' + label + '</b>' : label;
                    action.attachShadow({mode:'open'}).innerHTML =
                        '<button type="button"><slot name="icon"></slot><span><slot></slot></span></button>';
                    action.onclick = () => document.querySelector('output').textContent += '完';
                    for (const [name, mode] of [['x-closed','closed'],['x-hidden','open'],['x-disabled','open']])
                        document.querySelector(name).attachShadow({mode}).innerHTML = '<button>' + name + '</button>';
                }""", [depth, selected, label, styled])
                snap = _browser_snapshot_script(prefer_content_controls=True)
                rows = page.evaluate(snap)['elements']
                capture = page.evaluate(_CAPTURE)
                adaptive, rendered = capture['controls'], capture['actions']
                named = [item for item in rendered if item["name"] == label]
                assert len({item['target'] for item in named}) == len(named) == 2
                assert all(adaptive[item['control_index']]['text'] == label for item in named)
                assert all(item["name"] not in {"x-disabled", "blocked"} for item in rendered)
                for data in (rows, adaptive, rendered):
                    assert all(secret not in str(data) for secret in ('private-value', 'x-closed', 'x-hidden'))
                for group in (rows, adaptive):
                    assert any(item['text'] == 'x-disabled' and item['disabled'] for item in group)
                    assert sum(item.get('text') == label for item in group) == 2
                row, = [item for item in rows if item['role'] == 'option']
                assert row['selected'] is selected
                click = lambda item: json.loads(page.evaluate(_browser_click_id_script(item['element_id'])))
                assert click(row)['after']['selected'] is not selected
                one, two = [item for item in rows if item['text'] == label]
                assert one['element_id'] != two['element_id']
                blocked, = [item for item in rows if item['text'] == 'blocked']
                assert blocked['disabled'] and not click(blocked)['ok']
                private, = [item for item in rows if item['label'] == '秘密']
                for selector in ({'element_id': private['element_id']}, {'label': '秘密'}):
                    rejected = page.evaluate(_browser_select_combobox_script(
                        query='二', expected_text='二', **selector))
                    assert not rejected['ok'] and 'private-value' not in str(rejected)
                page.locator('inner-action button').evaluate("""button => {
                    const clone = button.cloneNode(true);
                    clone.onclick = () => document.querySelector('output').textContent += '誤';
                    document.body.prepend(clone);
                }""")
                page.locator('inner-action').evaluate("el => el.setAttribute('aria-hidden','true')")
                assert not click(two)['ok']
                page.locator('inner-action').evaluate("el => el.removeAttribute('aria-hidden')")
                assert click(two)['after']['text'] == label
                assert page.locator('output').inner_text() == '完'
                field, = [item for item in rows if item['label'] == '検索']
                assert page.evaluate(_browser_type_id_script(field['element_id'], label))['verified']
                assert page.locator('input#f').input_value() == label
                menu, = [item for item in rows if item['tag'] == 'select']
                assert page.evaluate(_browser_select_combobox_script(
                    query='二', expected_text='二', element_id=menu['element_id']))['verified']
                assert page.locator('select').input_value() == '二'
                newer = {item['element_id']: item for item in page.evaluate(snap)['elements']}
                assert newer[row['element_id']]['selected'] is not selected
                page.locator('inner-action').evaluate('host => host.remove()')
                assert click(two)['reason'] == 'element_not_found'
                assert page.locator('output').inner_text() == '完'

            check()
        finally:
            browser.close()


def test_adaptive_selection_follows_only_the_captured_component():
    from hypothesis import example, given, settings, strategies as st
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.adaptive_browser import _CAPTURE
    from nullion.plugins.browser_plugin.browser_use_adapter import _browser_control_preview

    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        try:
            page = browser.new_page()

            @settings(deadline=None, max_examples=14)
            @example("remove", 2)
            @example("reorder", 2)
            @example("multiple", 2)
            @example("unchanged", 2)
            @given(st.sampled_from(["reorder", "remove", "replace", "hidden", "changed", "multiple", "unchanged"]),
                   st.integers(2, 5))
            def check(action, count):
                page.set_content('<x-field></x-field>' * count)
                page.evaluate("""() => document.querySelectorAll('x-field').forEach(field => {
                    field.attachShadow({mode:'open'}).innerHTML =
                        '<select id="n" name="q" aria-label="件数"><option>一</option><option>二</option></select>';
                })""")
                data = page.evaluate(_CAPTURE)
                control = data["controls"][0]
                assert "node_ref" not in _browser_control_preview(control)
                page.evaluate("""action => {
                    const first = document.querySelector('x-field');
                    const select = first.shadowRoot.querySelector('select');
                    if (action === 'reorder') document.body.append(first);
                    if (action === 'remove') first.remove();
                    if (action === 'replace') select.replaceWith(select.cloneNode(true));
                    if (action === 'hidden') first.setAttribute('aria-hidden','true');
                    if (action === 'changed') select.options[1].disabled = true;
                    if (action === 'multiple') select.multiple = true;
                    window.events = 0;
                    select.addEventListener('change', () => window.events++);
                }""", action)
                result = page.evaluate(_CAPTURE, {"url": data["url"], "control": control,
                                                  "value": "一" if action == "unchanged" else "二"})
                assert page.evaluate('window.events') == int(action == 'reorder')
                selected = page.locator('select').evaluate_all('nodes => nodes.map(el => el.value)')
                if action == "reorder":
                    assert result == {"selected_value": "二"}
                    assert selected == ["一"] * (count - 1) + ["二"]
                else:
                    assert result == {"reason": {"unchanged": "already_selected",
                                                "multiple": "multiple_selection"}.get(action, "capture_changed")}
                    assert set(selected) == {"一"}

            check()
        finally:
            browser.close()


def test_post_action_records_match_only_the_observed_component_context():
    from hypothesis import example, given, settings, strategies as st
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import LinkSourceRecords, verified_items_script

    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        try:
            page = browser.new_page()

            @settings(deadline=None, max_examples=12)
            @example("二", "ordinary")
            @example("ثاني", "sibling")
            @example("Deux", "slotted")
            @example("二", "link")
            @given(st.sampled_from(["二", "ثاني", "Deux"]),
                   st.sampled_from(["ordinary", "open", "hidden", "duplicate", "sibling", "global"]))
            def check(label, kind):
                page.set_content('<main></main>')
                page.evaluate("""([label, kind]) => {
                    const main = document.querySelector('main');
                    const block = '<select id="group"><option>A</option><option>' + label + '</option></select>' +
                        '<article><b>19:30</b></article>';
                    const attach = () => {
                        const host = document.createElement("x-card");
                        main.append(host);
                        const root = kind === 'ordinary' ? host : host.attachShadow({mode:'open'});
                        root.innerHTML = block;
                        if (kind === 'hidden') host.setAttribute('aria-hidden', 'true');
                    };
                    attach();
                    if (kind === 'duplicate') attach();
                    if (kind === 'slotted') {
                        const host = main.firstElementChild;
                        host.append(host.shadowRoot.querySelector('select'));
                        host.shadowRoot.prepend(document.createElement('slot'));
                    }
                    if (kind === 'sibling' || kind === 'slotted') {
                        attach();
                        const other = main.lastElementChild.shadowRoot;
                        other.querySelector('select').id = "other";
                        other.querySelector('b').textContent = "20:30";
                    }
                    if (kind === 'global' || kind === 'link') {
                        const field = main.firstElementChild.shadowRoot.querySelector('select');
                        if (kind === 'global') main.prepend(field);
                        if (kind === 'link') {
                            field.removeAttribute('id');
                            const link = document.createElement('a');
                            link.href = 'https://example.test/filters';
                            link.innerHTML = '<span id="group">A</span>';
                            main.prepend(link);
                            field.onchange = () => link.firstElementChild.textContent = field.value;
                        }
                    }
                }""", [label, kind])
                plan = LinkSourceRecords(selector="main", row_selector="article", fields={"title": "b"},
                                         context=[{"selector": "#group", "text": label}])
                script = verified_items_script("{}", selector=plan.selector, verification=plan)
                assert page.evaluate(script)["verified_context"] is None
                page.locator("select").first.select_option(label=label)
                result = page.evaluate(script)
                if kind in {"ordinary", "open", "sibling", "slotted", "global", "link"}:
                    before = page.evaluate(verified_items_script(
                        "{}", selector=plan.selector, verification=plan, check_context=False))
                    assert before["verified_records"] == result["verified_records"]
                    assert result["verified_context"] == [label]
                    assert result["verified_records"] == [{"title": "19:30"}]
                else:
                    assert result["verified_context"] is None

            check()
        finally:
            browser.close()


@pytest.mark.asyncio
async def test_shared_listing_urls_keep_the_exact_captured_link_after_model_omission():
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.browser_reads import _parse_captured_listings, text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references
    from nullion.plugins.browser_plugin.public_page_reads import bind_listing_entries, generate_listing_entries

    class Provider:
        def create(self, **kwargs):
            text = kwargs["messages"][0]["content"][0]["text"]
            assert '"source_index":0' in text and '"source_index":1' in text
            return {"content": [{"type": "tool_use", "name": "select_listing_items",
                                 "input": {"items": [{"source_index": 1, "detail": "18:45"}]}}]}

    async with async_playwright() as pw:
        browser = await pw.chromium.launch()
        page = await browser.new_page()
        await page.set_content('<nav><a href="https://example.org/ticket">席</a></nav><main>' + ''.join(
            f'<article><h2><a href="https://example.org/ticket">席</a></h2><p>{clock}</p></article>'
            for clock in ['12:30', '18:45']) + '</main>')
        doc = parse_page_references(await page.evaluate(text_links_script(
            capture_text=True, capture_sections=True, listing_candidates=True, capture_listing_details=True)))
        await page.set_content('<main><article>' + ''.join(
            f'<h2><a href="https://example.org/ticket">{name}</a></h2><p>{clock}</p>'
            for name, clock in [('東', '12:30'), ('北', '18:45')]) + '</article></main>')
        shared = parse_page_references(await page.evaluate(text_links_script(
            capture_text=True, capture_sections=True, listing_candidates=True, capture_listing_details=True)))
        for markup in ['<h4>北</h4>', '<div role="heading">北</div>']:
            await page.locator('h2').last.evaluate('(node, html) => node.outerHTML=html', markup)
            mixed = parse_page_references(await page.evaluate(text_links_script(
                capture_text=True, capture_sections=True, listing_candidates=True, capture_listing_details=True)))
            assert mixed['links'][0]['listing_candidate_text'] == '東'
            await page.locator('h4,[role=heading]').evaluate('(node) => node.outerHTML="<h2>北</h2>"')
        await browser.close()
    from nullion.plugins.browser_plugin.public_page_reads import ListingEntries
    context = {i: link.pop('listing_candidate_text', '') for i, link in enumerate(shared['links'])}
    wrong = ListingEntries(items=[{'source_index': 0, 'detail': '18:45'}])
    assert bind_listing_entries(shared, wrong, context) == (1, 0)
    _parse_captured_listings(shared, shared['url'])
    assert [(r['detail'], r['listing_link_indices']) for r in shared['section_records']] == [
        ('12:30', [0]), ('18:45', [1])]
    context = {i: link.pop('listing_candidate_text', '') for i, link in enumerate(doc['links'])}
    entries = await generate_listing_entries(Provider(), doc, context, metrics={})
    assert bind_listing_entries(doc, entries, context) == (1, 1)
    _parse_captured_listings(doc, doc['url'], augment=True)
    assert [(r['detail'], r['listing_link_indices']) for r in doc['section_records']] == [
        ('18:45', [1]), ('12:30', [0])]
    assert not doc['links'][2].get('listing_model_item') and not doc['links'][2].get('listing_heading_link')


def test_snapshot_keeps_visible_status_separate_from_control_and_private_text():
    from hypothesis import example, given, settings, strategies as st
    from playwright.sync_api import sync_playwright
    from nullion.agent_turn.context import _compact_browser_snapshot_for_model_context
    from nullion.plugins.browser_plugin.browser_tools import _browser_snapshot_script
    from nullion.retained_work_context import browser_text_references
    from nullion.tools import ToolResult

    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        try:
            page = browser.new_page()
            url = "https://fixture.test/results"
            page.route(url, lambda route: route.fulfill(content_type="text/html", body="<main></main>"))
            page.goto(url)

            @settings(deadline=None, max_examples=40)
            @example("本日休業", "div", 42, True, True)
            @given(st.sampled_from(["本日休業", "لا توجد مواعيد", "Indisponible"]),
                   st.sampled_from(["div", "section", "p", "li"]), st.integers(0, 60), st.booleans(), st.booleans())
            def check(status, tag, controls, scoped, reverse):
                parts = [f"<{tag}><span>{status}</span><span hidden>private</span></{tag}>",
                         "<div><span>Casa</span> <b>Azul</b></div>"]
                if reverse:
                    parts.reverse()
                page.set_content('<header>private</header><main><nav>private</nav><section id="view">'
                    + '<button>choose</button>' * controls + "<h2>22-12-2026</h2>" + "".join(parts)
                    + '<label hidden>private</label><textarea>private</textarea><div contenteditable>private</div>'
                    + '<select><option>private</option></select><div aria-hidden="true"><span>private</span></div>'
                    + '<span style="opacity:0">private</span><div inert>private</div><p>€<b>37</b></p></section>'
                    + '<div>outside</div></main>')
                snap = page.evaluate(_browser_snapshot_script(scope_selector="#view" if scoped else None))
                view = {"snapshot": snap, "page_url": url}
                expected = ["22-12-2026", *(["Casa Azul", status] if reverse else [status, "Casa Azul"]), "€37"]
                if not scoped:
                    expected.append("outside")
                text = "\n".join(expected)
                assert snap["page_text_excerpt"] == text
                assert _compact_browser_snapshot_for_model_context(view)["page_text_excerpt"] == text
                receipt, = browser_text_references(ToolResult("r", "browser_snapshot", "completed", view))
                assert receipt["observed_text"] == text and receipt["invocation_id"] == "r" and receipt["evidence_ref"]

            check()

            @settings(deadline=None, max_examples=22)
            @given(st.sampled_from([("h1", "p"), ("h3", "address"), ("dt", "dd")]),
                   st.sampled_from(["", "<button>外</button>", "<br>"]), st.booleans())
            def check_groups(tags, barrier, reverse):
                title, detail = tags
                values = ["甲", "乙"]
                if reverse:
                    values.reverse()
                html = "".join(f"<article><{title}>🌿<b>緑</b></{title}>{barrier}"
                               f"<{detail}>{v}</{detail}></article>" for v in values)
                page.set_content(f"<main><div>🍊</div>{html}</main>")
                snap = page.evaluate(_browser_snapshot_script())
                spans = snap.get("text_records", {})
                assert sorted(snap["page_text_excerpt"][start:end] for start, end in spans.values()) == (
                    [] if barrier else sorted(f"🌿緑\n{v}" for v in values))
            check_groups()
            for role in ("link", "heading"):
                page.set_content(f"<main><h2>甲</h2><p role='{role}'>乙</p></main>")
                assert "text_records" not in page.evaluate(_browser_snapshot_script())
            page.set_content("<main><x-list><h2 slot='a'>甲</h2><p slot='b'>乙</p></x-list></main>")
            page.locator("x-list").evaluate("(el, html) => el.attachShadow({mode:'open'}).innerHTML = html",
                "<article><slot name='a'></slot></article><article><slot name='b'></slot></article>")
            assert "text_records" not in page.evaluate(_browser_snapshot_script())

            def assert_rows(expected):
                snap = page.evaluate(_browser_snapshot_script())
                assert "246810" not in str(snap)
                assert snap["page_text_excerpt"] == "\n".join(expected)
                read = ToolResult("r", "browser_snapshot", "completed", {"snapshot": snap, "page_url": url})
                refs = list(browser_text_references(read))
                # Lines that belong together now share one row, so only the text is fixed here.
                assert "\n".join(row["observed_text"] for row in refs) == "\n".join(expected)
                assert all(row["evidence_ref"] for row in refs)
                assert len({row["evidence_ref"] for row in refs}) == len(refs)

            @settings(deadline=None, max_examples=32)
            @example("pre-line", "disc", False, False)
            @example("pre-wrap", "circle", True, True)
            @example("normal", "square", False, True)
            @given(st.sampled_from(["normal", "nowrap", "pre", "pre-wrap", "pre-line", "break-spaces"]),
                   st.sampled_from(["circle", "square", "disc"]), st.booleans(), st.booleans())
            def rendered_lines(mode, mask, split, inherited):
                secret = "<span>246810</span>" if inherited else "246810"
                lines = ["甲 €37", "乙 €72"]
                markup = "\n".join(f"<span>{v}</span>" if split else v for v in lines)
                page.set_content(f'<main><div style="-webkit-text-security:{mask}">{secret}</div>'
                                 f'<div style="white-space:{mode}">{markup}</div></main>')
                assert_rows([" ".join(lines)] if mode in {"normal", "nowrap"} else lines)

            rendered_lines()
            for masked in (False, True):
                page.set_content('<main><x-card><span slot=a>甲 €37</span><span slot=b>乙 €72</span></x-card></main>')
                style = "-webkit-text-security:circle" if masked else ""
                shadow = f'<div style="{style}"><slot name=a></slot></div><div><slot name=b></slot></div>'
                page.locator("x-card").evaluate("(host, html) => host.attachShadow({mode:'open'}).innerHTML = html", shadow)
                assert_rows(["乙 €72"] if masked else ["甲 €37", "乙 €72"])

            page.set_content("<main><div><span>A</span><br><span>B</span></div></main>")
            assert page.evaluate(_browser_snapshot_script())["page_text_excerpt"].splitlines() == ["A", "B"]
            for shadow in ("<span>public</span>", "<slot hidden></slot>", '<slot aria-hidden="true"></slot>',
                           '<div style="opacity:0"><slot></slot></div>'):
                page.set_content('<main><x-card style="display:block;height:24px">private</x-card><p>public</p></main>')
                page.locator("x-card").evaluate("(host, html) => host.attachShadow({mode:'open'}).innerHTML = html", shadow)
                assert page.evaluate(_browser_snapshot_script())["page_text_excerpt"] == "public"
            for html in ("<div>葉</div>" * 500, "<section>" + "葉" * 2200 + "</section>"):
                page.set_content(f"<main>{html}</main>")
                text = page.evaluate(_browser_snapshot_script())["page_text_excerpt"]
                assert len(text) == 1800 or len(text.splitlines()) == 18
        finally:
            browser.close()


def test_browser_observation_uses_the_same_rendered_label_as_snapshot():
    from hypothesis import example, given, settings, strategies as st
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_observation import _PAGE_LANDMARK_STATE
    from nullion.plugins.browser_plugin.browser_reads import text_links_script
    from nullion.plugins.browser_plugin.browser_tools import _browser_snapshot_script

    with sync_playwright() as pw:
        browser = pw.chromium.launch()
        try:
            tab = browser.new_page()
            tab.route('https://fixture.invalid/', lambda route: route.fulfill(content_type='text/html', body='<main/>'))
            tab.goto('https://fixture.invalid/')

            @settings(max_examples=40, deadline=None)
            @example('雲海', '透明', True, True)
            @example('Azul', '表示', False, True)
            @example('ΟΣ', '表示', False, True)
            @given(st.sampled_from(['雲海', 'حمزة', 'Azul', 'ΟΣ']),
                   st.sampled_from(['表示', '透明', '非表示', '除外', '無効', '保護']),
                   st.booleans(), st.booleans())
            def check(label, mode, in_control, split):
                attr = {'表示': '', '透明': 'style="opacity:0"', '非表示': 'style="visibility:hidden"',
                        '除外': 'aria-hidden="true"', '無効': 'inert', '保護': 'style="-webkit-text-security:disc"'}[mode]
                tag = 'button' if in_control else 'p'
                body = (f'<span>{label[0]}</span><b>{label[1:]}</b>' if split
                        else f'<span style="display:contents">{label}</span>')
                tab.set_content(f'<main><div {attr}><{tag}>{body}</{tag}></div></main>')
                states = tab.evaluate(_PAGE_LANDMARK_STATE, [
                    {'ready_text': label}, {'ready_selector': 'main', 'ready_contains': label}])
                read = tab.evaluate(text_links_script(ready_text=label, capture_text=True))
                snapshot = tab.evaluate(_browser_snapshot_script())
                expected = mode == '表示'
                assert list(map(bool, states)) == [expected, expected]
                assert read['readiness_matched'] == expected
                assert (label in snapshot['page_text_excerpt']) == (expected and not in_control)

            check()

            tab.set_content('<main><button>続き <span hidden>古い</span>こちら</button>'
                            '<i style="opacity:0">前</i></main>')
            conditions = [{'ready_text': '続き こちら'}, {'ready_selector': 'main', 'ready_contains': '続き こちら'},
                          {'ready_selector': 'main'}]
            before = tab.evaluate(_PAGE_LANDMARK_STATE, conditions)
            assert all(before)
            tab.eval_on_selector('i', "node => node.textContent = '後'")
            assert tab.evaluate(_PAGE_LANDMARK_STATE, conditions) == before
            tab.eval_on_selector('i', "node => node.style.opacity = '1'")
            after = tab.evaluate(_PAGE_LANDMARK_STATE, conditions)
            assert after[1] != before[1] and after[2] != before[2]

            tab.set_content('<main>' + '<p>未入荷</p>' * 1000 +
                            '<p style="opacity:0">新着</p><p>新<span>刊</span></p><p>一覧</p></main>')
            result = tab.evaluate("""() => {
                const original = Range.prototype.getClientRects;
                let calls = 0;
                Range.prototype.getClientRects = function() { calls++; return original.call(this); };
                try {
                  const poll = (""" + _PAGE_LANDMARK_STATE + """);
                  const states = poll([{ready_text:"新着"}, {ready_text:"新刊"}, {ready_text:"未着"}]);
                  return [states.map(Boolean), calls];
                } finally { Range.prototype.getClientRects = original; }
            }""")
            assert result[0] == [False, True, False] and result[1] < 10
            assert tab.evaluate(_PAGE_LANDMARK_STATE, [{'ready_text': '新刊\n一覧'}])[0]

            tab.set_content('<main>日<span style="opacity:0"></span>本</main>')
            conditions = [{'ready_text': '日本'}, {'ready_selector': 'main', 'ready_contains': '日本'},
                          {'ready_selector': 'main'}]
            before = tab.evaluate(_PAGE_LANDMARK_STATE, conditions)
            assert all(before)
            for hidden in ['古い', '  ', '']:
                tab.eval_on_selector('span', '(node, value) => node.textContent = value', hidden)
                assert tab.evaluate(_PAGE_LANDMARK_STATE, conditions) == before
                assert tab.evaluate(_browser_snapshot_script())['page_text_excerpt'] == '日本'
        finally:
            browser.close()


@pytest.mark.asyncio
async def test_interactive_and_public_text_waits_reach_visible_content(record_property):
    import time
    from types import SimpleNamespace
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.backends.cdp_backend import CDPBackend
    from nullion.plugins.browser_plugin.backends.playwright_backend import PlaywrightBackend
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab

    async with async_playwright() as pw:
        browser = await pw.chromium.launch()
        try:
            tab = await browser.new_page()
            public = PublicReadBackend(None, None, False, None)
            public.tabs['one'] = ReadTab(tab)

            async def current_page(session):
                assert session == 'one'
                return tab

            durations = []
            for backend in (CDPBackend, PlaywrightBackend, PublicReadBackend):
                owner = public if backend is PublicReadBackend else SimpleNamespace(_get_page=current_page)
                await tab.set_content('<main><div style="opacity:0">予約可能</div></main>')
                await tab.evaluate("() => {setTimeout(() => document.querySelector('div').style.opacity = 1, 180)}")
                start = time.monotonic()
                await backend.wait_for(owner, 'one', None, None, '予約可能', 2)
                durations.append(time.monotonic() - start)
                assert await tab.locator('div').evaluate('node => node.checkVisibility({opacityProperty:true})')
            record_property('text_wait_max_seconds', max(durations))
            assert max(durations) < 1.5 and sum(durations) / len(durations) < 1
        finally:
            await browser.close()


def test_captured_destination_identity_is_independent_of_heading_length():
    from html import escape
    from hypothesis import example, given, settings, strategies as st
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references
    from nullion.source_context_projection import native_unique_primary_heading

    with sync_playwright() as engine:
        browser = engine.chromium.launch()
        page = browser.new_page()

        @settings(max_examples=25, deadline=None)
        @given(st.sampled_from(["月", "Árbol", "نجم", "Δ"]), st.integers(1, 29),
               st.sampled_from(["same", "other", "duplicate", "hidden"]))
        @example("月", 1, "same")
        @example("Δ", 23, "same")
        @example("Δ", 24, "same")
        def check(letter, size, mode):
            name = escape(letter * size)
            tab = name if mode != "other" else "北館"
            h1 = f"<h1>{name}</h1>"
            page.set_content(f"<title>▶ {tab} | ◇</title>" + h1 * (2 if mode == "duplicate" else 1)
                             + ("<h1 hidden>別</h1>" if mode == "hidden" else ""))
            doc = parse_page_references(page.evaluate(text_links_script(capture_text=True)))
            doc["atomic_text_capture"] = True
            assert native_unique_primary_heading(doc) == (name if mode in ("same", "hidden") else None)

        check()
        browser.close()


def test_document_readiness_follows_visible_content_across_handoffs():
    from hypothesis import given, settings, strategies as st
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_observation import _DOCUMENT_READY

    with sync_playwright() as driver:
        browser = driver.chromium.launch()
        page = browser.new_page()

        @settings(deadline=None, max_examples=12)
        @given(st.sampled_from(["hidden", "inert", 'style="display:none"', 'aria-hidden="true"']),
               st.sampled_from(["東京", "غدا", "mañana"]))
        def check(hidden, topic):
            page.set_content(f"<body {hidden}><main><p>{topic}</p></main></body>")
            assert not page.evaluate(_DOCUMENT_READY, False)
            page.set_content(f"<body><main><p>{topic}</p></main></body>")
            assert page.evaluate(_DOCUMENT_READY, False)

        check()
        browser.close()


@pytest.mark.asyncio
async def test_navigation_during_observation_recaptures_only_the_allowed_landing():
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy, BrowserPolicyViolation
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab

    async with async_playwright() as driver:
        browser = await driver.chromium.launch()
        page = await browser.new_page()
        from urllib.error import HTTPError
        from playwright.async_api import Error as PlaywrightError

        async def serve(route):
            await route.fulfill(content_type="text/html; charset=utf-8",
                                status=404 if route.request.url.endswith("/missing") else 200,
                                body="<p id='origin'>交接</p>" if "origin.test" in route.request.url else "<p>東京</p>")

        await page.route("**/*", serve)
        policy = BrowserPolicy()
        policy.block_private = False
        backend = PublicReadBackend(None, policy, False, None)
        backend.tabs["s"] = ReadTab(page)
        backend.tabs["s"].watch(page)
        for case in ("ok", "blocked", "missing", "guarded"):
            policy.blocked_domains = frozenset({"landing.test"}) if case == "blocked" else frozenset()
            await page.goto("https://origin.test/go#fragment")
            # Force the old JS context to disappear inside a read, before its result arrives.
            if case == "guarded":
                await backend.wait_for("s", "#origin", None, None, 1)
            await page.evaluate("""path => {
                window.waitForCapture = () => new Promise(() => location.replace('https://landing.test/' + path))
            }""", "missing" if case == "missing" else "page")
            capture = "() => window.waitForCapture?.() ?? document.body.innerText"
            if case != "ok":
                with pytest.raises({"blocked": BrowserPolicyViolation, "missing": HTTPError,
                                    "guarded": PlaywrightError}[case]):
                    await backend.run_js("s", capture)
            else:
                assert await backend.run_js("s", capture) == "東京"
                assert page.url == "https://landing.test/page"
        await page.wait_for_url("https://landing.test/page")
        with pytest.raises(RuntimeError, match="between requested conditions"):
            await backend.wait_for("s", None, None, "東京", 1)
        await browser.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("moves", [("second", "landing"), ("landing",), ("landing", "landing")])
async def test_read_survives_a_landing_page_that_moves_or_reloads_again(moves):
    """A redirect can land on a page that moves on, or reloads at the same address."""
    from playwright.async_api import Error as PlaywrightError, async_playwright
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab

    async with async_playwright() as driver:
        browser = await driver.chromium.launch()
        page = await browser.new_page()
        served = []

        async def serve(route):
            served.append(route.request.url)
            step = len(served) - 1
            target = f"https://{moves[step]}.test/" if step < len(moves) else None
            await route.fulfill(content_type="text/html; charset=utf-8", body="<p>東京</p>" + (
                f"<script>window.waitForCapture = () => new Promise(() => location.replace({target!r}))</script>"
                if target else ""))

        await page.route("**/*", serve)
        policy = BrowserPolicy()
        policy.block_private = False
        backend = PublicReadBackend(None, policy, False, None)
        tab = backend.tabs["s"] = ReadTab(page)
        tab.watch(page)
        await page.goto("https://landing.test/")
        assert await backend.run_js("s", "() => window.waitForCapture?.() ?? document.body.innerText") == "東京"
        assert len(served) == len(moves) + 1
        # An ordinary script failure on an unchanged document is not repeated.
        await page.evaluate("window.runs = 0")
        with pytest.raises(PlaywrightError):
            await backend.run_js("s", "() => { window.runs++; throw new Error('x') }")
        assert await page.evaluate("window.runs") == 1
        # Nor is one on a page whose navigation came back empty.
        await page.unroute("**/*")
        await page.route("**/*", lambda route: route.fulfill(status=204))
        await page.evaluate("window.runs = 0")
        with pytest.raises(PlaywrightError):
            await backend.run_js("s", "() => { window.runs++; location.assign('/empty'); throw new Error('x') }")
        assert await page.evaluate("window.runs") == 1
        await browser.close()


def test_timestamp_capture_preserves_visible_record_ownership():
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import (
        text_links_script, _parse_captured_listings, rendered_control_rows_script)
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references, parse_control_rows

    url = 'https://example.org/calendar'
    html = """<main><article><h2>Étoile</h2><time itemprop="startDate"
        datetime="2026-12-22T21:00:00-05:00">今夜</time>
        <time hidden datetime="2026-12-20">別</time>
        <time datetime="2026-02-30">Invalid</time></article>
        <article><h2>落語</h2><p><time itemprop="startDate"
        datetime="2026-12-23T13:00:00+09:00">明日</time></p></article>
        <article><h2>Artículo</h2><span itemprop="datePublished" content="2026-12-22">Hoy</span></article>
        </main>"""
    with sync_playwright() as engine:
        browser = engine.chromium.launch()
        page = browser.new_page()
        page.route('**/*', lambda route: route.fulfill(content_type='text/html; charset=utf-8', body=html))
        page.goto(url)
        capture = page.evaluate(text_links_script(capture_text=True, capture_sections=True, capture_metadata=True))
        controls = parse_control_rows(page.evaluate(rendered_control_rows_script("main", "article")))
        from nullion.plugins.browser_plugin.browser_tools import _browser_extract_items_script
        page.set_content("""<main><div><a href="/one/one">Première activité</a></div>
            <div><a href="/two/two">Deuxième activité</a><time datetime="2026-12-24">Jeudi</time></div></main>""")
        items = page.evaluate(_browser_extract_items_script())["items"]
        assert {row["url"]: row.get("timestamps") for row in items} == {
            "https://example.org/one/one": None,
            "https://example.org/two/two": [{"property": "datetime", "value": "2026-12-24"}]}
        assert "timestamps" not in page.evaluate(text_links_script(capture_text=True))
        page.evaluate("document.links[1].href = document.links[0].href")
        merged, = page.evaluate(_browser_extract_items_script())["items"]
        assert "timestamps" not in merged
        page.set_content("""<main><article><a href="/show/all">Spectacle du matin</a>
            <time datetime="09:00">09:00</time></article>
            <article><h2><a href="/show/all">Spectacle du soir</a></h2>
            <time datetime="21:00">21:00</time></article></main>""")
        selected, = page.evaluate(_browser_extract_items_script())["items"]
        assert selected["link_text"] == "Spectacle du soir"
        assert selected["timestamps"] == [{"property": "datetime", "value": "21:00"}]
        page.evaluate("document.querySelectorAll('time')[1].remove()")
        selected, = page.evaluate(_browser_extract_items_script())["items"]
        assert selected["link_text"] == "Spectacle du soir" and "timestamps" not in selected
        page.set_content('<main><div>Outer<div>Inner<time datetime="19:00">今夜</time></div></div></main>')
        outer, inner = parse_control_rows(page.evaluate(rendered_control_rows_script("main", "div")))["rows"]
        assert "timestamps" not in outer and inner["timestamps"][0]["value"] == "19:00"
        browser.close()
    parse_page_references(capture)
    _parse_captured_listings(capture, url)
    assert not capture.get("timestamps")
    records = capture["section_records"]
    for rows in (records, controls["rows"]):
        assert [row["timestamps"] for row in rows] == [
            [{"property": "startDate", "value": "2026-12-22T21:00:00-05:00"}],
            [{"property": "startDate", "value": "2026-12-23T13:00:00+09:00"}],
            [{"property": "datePublished", "value": "2026-12-22"}]]


@pytest.mark.asyncio
async def test_discovery_keeps_second_card_link_separate_from_citation_ownership():
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.browser_reads import text_links_script, _parse_captured_listings
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references
    from nullion.request_outcomes import _listing_link_records
    from nullion.tools import ToolResult

    async with async_playwright() as pw:
        browser = await pw.chromium.launch()
        try:
            page = await browser.new_page()
            html = "<main>" + "".join(
                f'<article><h2><a href="/{n}">音楽</a></h2><p>駅</p><a href="/{n}/b">時刻</a></article>'
                for n in range(2)) + '<article><h2>A</h2><h3>B</h3><a href="/x">X</a></article></main>'
            await page.route("**/*", lambda r: r.fulfill(content_type="text/html; charset=utf-8", body=html))
            await page.goto("https://example.test/")
            doc = parse_page_references(await page.evaluate(text_links_script(
                capture_text=True, capture_sections=True, listing_candidates=True)))
            _parse_captured_listings(doc, doc["url"])
            doc["atomic_text_capture"] = True
            receipt = ToolResult("r", "browser_read_pages", "completed", {"documents": [doc]})
            rows = {row["url"]: row for _, row in _listing_link_records(receipt, discovery=True)}
            assert len(rows) == 5
            for n in range(2):
                url = f"https://example.test/{n}"
                assert rows[url]["listing_record_ref"] == rows[url+"/b"]["listing_record_ref"]
                assert not rows[url+"/b"].get("listing_section")
            assert rows["https://example.test/0"]["listing_record_ref"] != rows["https://example.test/1"]["listing_record_ref"]
            assert not rows["https://example.test/x"].get("listing_record_ref")
            assert all(not row.get("listing_record_ref") for _, row in _listing_link_records(receipt))
        finally:
            await browser.close()


@pytest.mark.asyncio
async def test_a_slow_optional_look_for_details_cannot_hold_a_saved_page(monkeypatch):
    """The text is captured first. A script that never ends must not delay it or keep the tab open."""
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin import browser_reads, browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab

    monkeypatch.setattr(browser_reads, "OPTIONAL_DETAIL_SECONDS", .5)
    # Block the page's own thread, as a heavy script does on a very large page.
    monkeypatch.setattr(browser_tools, "_browser_extract_detail_script",
                        lambda **_: "(() => { const end = Date.now() + 8000; while (Date.now() < end); return null })()")
    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        page = await browser.new_page()
        await page.route("**/*", lambda route: route.fulfill(content_type="text/html; charset=utf-8", body=(
            "<title>嵐の最新情報：北部で大雨が続き、空港では欠航が相次いでいます</title><main><h1>嵐の最新情報：北部で大雨が続き、空港では欠航が相次いでいます</h1><p>北部で雨が続いています。</p></main>")))

        class Backend(PublicReadBackend):
            async def navigate(self, session, url):
                await page.goto(url)
                self.tabs[session] = ReadTab(page)

            async def wait_for_document_load(self, session, timeout):
                return None

        policy = BrowserPolicy()
        batch = browser_reads.PageReadBatch.model_validate({"independent_pages": True, "pages": [
            {"url": "https://example.com/live", "read_kind": "text"}]})
        started = time.monotonic()
        (row,), _, _ = await browser_reads.execute_page_batch(
            Backend(None, policy, False, None), policy, batch, parent_session="read", invocation_id="one",
            reused_pages={}, allow_private=False, flow_context={"_public_research_page_read": True}, budget=20,
            focus_public_text=True)
        elapsed = time.monotonic() - started
        assert row["status"] == "completed" and "北部で雨が続いています。" in row["data"]["text"]
        assert 400 <= row["read_timing"]["detail_ms"] < 2000
        assert elapsed < 5
        await browser.close()


FORWARDING_PAGE = """<!doctype html><title>Recherche</title><body>
    <main id="echec" hidden><h1>Ce lien n'a pas pu s'ouvrir</h1><p>Il a peut-être expiré.</p></main>
    <main id="verifier" hidden><h1>Vérifiez ce lien</h1></main>
    <script>if (DELAY >= 0) setTimeout(() => location.replace('TARGET'), DELAY)</script>"""


@pytest.mark.asyncio
@pytest.mark.parametrize("delay, answer_seconds, late_text, opened", [
    (0, 0, 0, True), (900, 0, 0, True), (900, 0, 700, True), (300, 3.2, 0, True), (2700, 0, 900, True), (-1, 0, 0, False)])
async def test_a_blank_page_that_forwards_by_script_is_read_where_it_leads(delay, answer_seconds, late_text, opened):
    """Its hidden error text is no content. A page that stays blank ends within its own allowance."""
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.browser_reads import text_links_script

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/article":
                time.sleep(answer_seconds)
                body = ("<!doctype html><title>展覧会</title><body><main></main><script>setTimeout(() => {"
                        f"document.querySelector('main').textContent = '美術館は開いています' }}, {late_text})</script>")
            else:
                body = FORWARDING_PAGE.replace("DELAY", str(delay)).replace("TARGET", "/article")
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(body.encode())

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Site)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch()
            page = await browser.new_page()
            backend, tab = page_backend(page)
            started = time.monotonic()
            await backend.navigate("owned", f"http://127.0.0.1:{server.server_port}/go#x")
            await backend.wait_for_document_load("owned", 3)
            captured = await backend.run_js("owned", text_links_script(capture_text=True))
            elapsed = time.monotonic() - started
            await browser.close()
    finally:
        server.shutdown()
    print("SECONDS", delay, answer_seconds, late_text, round(elapsed, 2))
    assert captured["url"].endswith("/article") is opened
    assert ("美術館は開いています" in captured["text"]) is opened
    assert elapsed < 7 if opened else elapsed < 4


@pytest.mark.asyncio
async def test_a_page_with_content_is_ready_at_once_beside_hidden_regions():
    from playwright.async_api import async_playwright

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        page = await browser.new_page()
        backend, _ = page_backend(page)
        for body in ("<main hidden>Erreur</main><p>Texte</p>", "<main>Texte</main>", "<main hidden>Erreur</main><main>Texte</main>",
                     "<main style='display:contents'><p>Texte</p></main>", "<main style='opacity:0'>Texte</main>", "<p>Texte</p>"):
            await page.goto("data:text/html;charset=utf-8,<title>T</title><body>" + body)
            started = time.monotonic()
            await backend.wait_for_document_load("owned", 3)
            print("READY", body, round(time.monotonic() - started, 3))
            assert time.monotonic() - started < 1
        await browser.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("region", ["<main hidden></main>", "<main style='display:contents'></main>",
                                    "<main style='opacity:0'></main>", "<main aria-hidden='true'></main>"])
async def test_a_menu_is_no_content_while_the_main_region_is_unfilled(region):
    from playwright.async_api import async_playwright

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        page = await browser.new_page()
        backend, _ = page_backend(page)
        await page.goto("data:text/html;charset=utf-8,<title>T</title><nav><a href='/a'>Menu</a></nav>" + region + """<script>
            setTimeout(() => { const main = document.querySelector('main'); main.textContent = 'Texte';
                main.removeAttribute('hidden'); main.removeAttribute('style'); main.removeAttribute('aria-hidden') }, 700)</script>""")
        await backend.wait_for_document_load("owned", 3)
        assert "Texte" in await page.inner_text("body")
        await browser.close()


def page_backend(page):
    from types import SimpleNamespace
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab

    backend = PublicReadBackend(None, SimpleNamespace(check_url=lambda *_, **__: None), True, None)
    tab = backend.tabs["owned"] = ReadTab(page)
    tab.watch(page)
    return backend, tab
