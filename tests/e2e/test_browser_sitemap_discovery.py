"""Exercise the registered public sitemap tool with a controlled HTTP boundary."""
import pytest

from nullion.plugins.browser_plugin import register_browser_tools
from nullion.tools import ToolInvocation, ToolRegistry


@pytest.mark.parametrize("root", ["https://museum.example", "https://museum.example/sitemap.xml"])
def test_sitemap_returns_candidates_without_opening_them(monkeypatch, root):
    origin = "https://museum.example"
    index = origin + "/sitemap.xml"
    child = origin + "/calendar.xml"
    visited = []
    xml = {
        index: b"""<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
          <sitemap><loc>/calendar.xml</loc></sitemap>
          <sitemap><loc>https://other.example/private.xml</loc></sitemap>
        </sitemapindex>""",
        child: b"""<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">
          <url><loc>/expositions/photographie?edition=fr&amp;slot=1</loc></url>
          <url><loc>/expositions/sculpture</loc></url>
          <url><loc>/restaurant</loc></url>
          <url><loc>https://other.example/expositions/billets</loc></url>
        </urlset>""",
    }

    def fetch(url, timeout, *, allow_redirects, raw_body):
        assert not allow_redirects and raw_body and 0 < timeout <= 4
        visited.append(url)
        return {"_body_bytes": xml[url], "body_truncated": False}

    monkeypatch.setattr("nullion.tools._fetch_web_url_once", fetch)
    registry = ToolRegistry()
    register_browser_tools(registry)
    result = registry.invoke(ToolInvocation("discovery", "browser_discover_urls", "web:test", {
        "url": root, "pattern": "/expositions/*", "query": "photographie",
    }))
    assert result.status == "completed", result
    assert visited == [index, child]
    assert result.output["candidates"] == [
        {"url": origin + "/expositions/photographie?edition=fr&slot=1", "listed_in": child},
        {"url": origin + "/expositions/sculpture", "listed_in": child},
    ]
    assert result.output["sitemaps_checked"] == 2
