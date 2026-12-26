"""A real page load keeps the page's own dates when its structured data is over the size limit."""
import asyncio
import json

import pytest
from playwright.async_api import async_playwright

from nullion.plugins.browser_plugin.browser_reads import execute_page_batch, PageReadBatch
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

URL = "https://news.example.com/a/1"
PUBLISHED = "2026-12-18T01:00:00Z"
START = "2026-12-31T20:00:00-05:00"


def read_page(markup, opened):
    async def load():
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch()
            page = await browser.new_page()
            await page.route(URL + "*", lambda route: route.fulfill(content_type="text/html; charset=utf-8", body=markup))
            await page.goto(opened)

            class Backend:
                async def run_js(self, _session, script):
                    return await page.evaluate(script)

            pages, _, _ = await execute_page_batch(
                Backend(), BrowserPolicy(), PageReadBatch.model_validate({"pages": [{"read_kind": "text"}]}),
                parent_session="fixture", invocation_id="read", reused_pages={}, allow_private=False,
                flow_context={"_public_research_page_read": True}, budget=5)
            await browser.close()
            return pages[0]

    return asyncio.run(load())


@pytest.mark.parametrize("entity,opened,expected", [
    ({"@type": "NewsArticle", "mainEntityOfPage": {"@id": URL}, "datePublished": PUBLISHED}, URL, PUBLISHED),
    ({"@type": "BlogPosting", "url": URL + "#p1", "datePublished": PUBLISHED}, URL, None),
    ({"@type": "MusicEvent", "url": URL, "startDate": START, "datePublished": PUBLISHED}, URL + "?ref=x", None),
    ({"@type": "NewsArticle", "url": URL + "0", "datePublished": PUBLISHED}, URL, None),
])
@pytest.mark.parametrize("size", [10, 30_000])
def test_a_page_load_keeps_its_own_dates(entity, opened, expected, size):
    body = {"@context": "https://schema.org", **entity, "articleBody": "文" * size,
            "comment": [{"@type": "Comment", "datePublished": "2020-01-01"}] * 40}
    markup = (f'<meta property="og:type" content="article"><link rel="canonical" href="http://bad host/"><script type="application/ld+json">{{oops</script>'
              f'<script type="application/ld+json">{json.dumps(body, ensure_ascii=False)}</script>'
              '<title>冬の記事</title><main><h1>冬の記事</h1><p>本文です。</p></main>')

    page = read_page(markup, opened)
    assert page["status"] == "completed", page
    assert page["data"].get("article_published_at") == expected
    # Markup under the limit can already give the page's own facts, never through this date.
    assert size < 30_000 or not page["data"].get("structured_metadata")
    assert "文文文" not in json.dumps(page["data"], ensure_ascii=False)


@pytest.mark.parametrize("opened,name,kept", [
    (URL + "?aff=search", "冬の催し", True), (URL + "?aff=search", None, False), (URL + "0?aff=search", "冬の催し", False),
])
def test_a_followed_link_keeps_the_event_of_its_page_for_date_checks_only(opened, name, kept):
    event = {"@context": "https://schema.org", "@type": "MusicEvent", "url": URL, "startDate": START, "name": name}
    page = read_page(f'<script type="application/ld+json">{json.dumps(event)}</script><title>冬の催し</title>'
                     '<main><h1>冬の催し</h1><p>December 31 • 8 PM</p></main>', opened)
    assert page["status"] == "completed", page
    assert page["data"].get("followed_event") == ({"start": START, "name": name} if kept else None)
    assert START not in json.dumps(page["data"].get("structured_metadata") or [])
