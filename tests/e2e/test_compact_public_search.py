"""Exercise native discovery through the chat route without network access."""
from datetime import UTC, datetime

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, quoted_item, workflow_provider_reply


def _article_read(invocation, url, *, body="El museo cierra el miércoles a las 13:45.", article=True, foreign=False):
    from nullion.plugins.browser_plugin.browser_reads import read_pages
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    class Browser:
        async def navigate(self, session, target):
            assert target == url

        async def run_js(self, session, script):
            if script == "() => location.href":
                return url
            result = {"url": url, "items": [{"title": "著者", "url": url + "/author", "source_index": 1}]}
            if "event_page:" in script:
                result["event_page"] = {
                    "url": url + "/other" if foreign else url, "document_title": "Artículo", "links": [],
                    "open_graph_markup": '<meta property="og:type" content="article">' if article else "",
                    "text": body if '"captureText": true' in script else "",
                }
            return result

        async def close_session(self, session):
            pass

    owner = BrowserTools(backend=Browser(), pool=BrowserSessionPool(), policy=BrowserPolicy())
    return read_pages(owner, invocation)
