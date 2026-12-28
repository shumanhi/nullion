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
                whole = read([{'url': base + '/long-french-reference', 'read_kind': 'text'}]).output['documents'][0]
                assert not whole['truncated'] and len(whole['text']) == whole['text_length'] > 50000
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






















@pytest.mark.asyncio
@pytest.mark.parametrize("hidden_after_ms", [0, 80])
async def test_a_results_page_that_loads_itself_again_is_read_after_that(hidden_after_ms):
    """The first document shows stand-ins, hides them and loads the same search with a marker."""
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin.browser_reads import settled_results

    first = f"""<title>検索</title><nav><a href="/">案内</a></nav><main><h2><a href="https://wrong.test/">代わり</a></h2></main>
        <script>addEventListener("load", () => {{
            setTimeout(() => document.querySelector("main").style.display = "none", {hidden_after_ms});
            setTimeout(() => location.replace(location.href + "&rdr=1"), 900);
        }})</script>"""
    second = '<title>検索</title><main><h2><a href="https://right.test/">夜の部</a></h2></main>'
    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        page = await browser.new_page()
        await page.route("**/*", lambda route: route.fulfill(
            content_type="text/html; charset=utf-8", body=second if "rdr=1" in route.request.url else first))
        backend, _ = page_backend(page)
        backend.tabs["owned"].watch(page)
        try:
            await page.goto("https://engine.test/search?q=x", wait_until="domcontentloaded")
            await backend.wait_for_document_load("owned", 3)
            await settled_results(backend, "owned", 2)
            await backend.wait_for_document_load("owned", 3)
            assert "夜の部" in await backend.extract_text("owned", "main")
        finally:
            await browser.close()






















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




















@pytest.mark.asyncio
@pytest.mark.parametrize("shell, later, expected", [
    ('<a href="javascript:void(0)">Aller au contenu</a><div id="app"></div>', "<main><h1>Offres</h1><p>Deux offres</p></main>", "Deux offres"),
    ('<div id="app"><p>Un instant</p></div>', "<main><h1>Offres</h1><p>Deux offres</p></main>", "Deux offres"),
    ('<a href="#contenu">Aller au contenu</a><div id="app"></div>', "<p>Une panne technique de notre site.</p>", "Une panne technique"),
    ('<a href="javascript:void(0)">Aller au contenu</a><div id="app"></div>', None, None),
    ('<a href="#contenu">Aller au contenu</a><div id="app"></div>', None, None),
    ('<p>Fermé aujourd’hui.</p>', None, "Fermé aujourd’hui."),
    ('<a href="/agenda">Agenda</a><div id="app"></div>', None, "Agenda"),
], ids=["skip-link", "waiting-note", "own-error", "stays-empty", "stays-empty-anchor", "short-page", "real-link"])
async def test_a_page_its_scripts_have_not_filled_is_no_completed_read(shell, later, expected):
    """A skip link alone is no content. What a page itself says, also about its own fault, is kept."""
    from playwright.async_api import async_playwright
    from nullion.plugins.browser_plugin import browser_reads
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab

    # Later than the wait for the document, which a visible link or note already ends.
    script = (f"setTimeout(() => {{ document.querySelector('#app').innerHTML = {json.dumps(later)} }}, 2200)"
              if later else "window.started = true")
    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch()
        context = await browser.new_context()
        await context.route("**/*", lambda route: route.fulfill(content_type="text/html; charset=utf-8", body=(
            f"<!doctype html><title>Offres</title><body>{shell}<script>{script}</script>")))

        class RoutedBackend(PublicReadBackend):
            async def _open(self, session):
                self.tabs[session] = ReadTab(await context.new_page())
                return self.tabs[session]

        policy = BrowserPolicy()
        batch = browser_reads.PageReadBatch.model_validate({"independent_pages": True, "pages": [
            {"url": "https://example.com/offres", "read_kind": "text"}]})
        started = time.monotonic()
        (row,), _, _ = await browser_reads.execute_page_batch(
            RoutedBackend(context, policy, False, None), policy, batch, parent_session="read", invocation_id="one",
            reused_pages={}, allow_private=False, flow_context={"_public_research_page_read": True}, budget=20,
            focus_public_text=True)
        elapsed = time.monotonic() - started
        await browser.close()
    assert elapsed < 9
    if expected is None:
        assert (row["status"], row["failure_reason"]) == ("failed", "source_empty")
    else:
        assert row["status"] == "completed" and expected in row["data"]["text"]


FORWARDING_PAGE = """<!doctype html><title>Recherche</title><body>
    <main id="echec" hidden><h1>Ce lien n'a pas pu s'ouvrir</h1><p>Il a peut-être expiré.</p></main>
    <main id="verifier" hidden><h1>Vérifiez ce lien</h1></main>
    <script>if (DELAY >= 0) setTimeout(() => location.replace('TARGET'), DELAY)</script>"""








def page_backend(page):
    from types import SimpleNamespace
    from nullion.plugins.browser_plugin.public_page_reads import PublicReadBackend, ReadTab

    backend = PublicReadBackend(None, SimpleNamespace(check_url=lambda *_, **__: None), True, None)
    tab = backend.tabs["owned"] = ReadTab(page)
    tab.watch(page)
    return backend, tab
