"""The declared fields of a page read, compared with real pages in Chromium. Only the site is made up."""
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from tests.output_fields import missing_fields

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')
PAGE = ('<title>一覧</title><main>' + ''.join(
    f'<article><h2><a href="/item-{at}">Entry {at}</a></h2><p>Item {at} costs ${at}7.</p></article>' for at in range(1, 5)) + '</main>').encode()


def test_a_page_read_has_the_fields_it_declares(monkeypatch):
    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.tools import ToolInvocation, ToolRegistry

    monkeypatch.setenv('NULLION_BROWSER_BACKEND', 'playwright')
    monkeypatch.setenv('NULLION_BROWSER_HEADLESS', 'true')
    monkeypatch.setenv('NULLION_BROWSER_BLOCK_PRIVATE', 'false')

    class Site(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200); self.send_header('Content-Type', 'text/html; charset=utf-8'); self.end_headers()
            self.wfile.write(PAGE)
        def log_message(self, *args): pass

    site = ThreadingHTTPServer(('127.0.0.1', 0), Site)
    threading.Thread(target=site.serve_forever, daemon=True).start()
    registry = ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy())
    try:
        spec = registry.get_spec('browser_read_pages')
        for extra, paths in (({'read_kind': 'text'}, {'documents[]', 'documents[].links[]'}), ({}, {'items[]'})):
            result = registry.invoke(ToolInvocation('read', 'browser_read_pages', 'operator', {
                'pages': [{'url': f'http://localhost:{site.server_port}/', **extra}]}))
            assert result.status == 'completed', result
            assert not missing_fields(spec, result.output, only=paths)
            # A page names an error only when it has one.
            assert missing_fields(spec, result.output, only={'pages[]'}) == ['pages[].error']
    finally:
        site.shutdown()
