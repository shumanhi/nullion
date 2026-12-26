"""Exercise image candidates and link previews at their registered tool boundaries."""

from pathlib import Path

from PIL import Image

from nullion.plugins.browser_plugin import register_browser_tools
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.tools import ToolInvocation, ToolRegistry, register_browser_image_collect_tool


def test_public_image_collection_uses_publisher_images_and_downloads_one(tmp_path, monkeypatch):
    import io

    page_url = "https://museum.example/exhibits"
    hero_url = "https://museum.example/hero.webp?width=1440"
    download = io.BytesIO()
    Image.new("RGB", (1000, 700), "#224488").save(download, format="PNG")
    binary = download.getvalue()
    requested = []

    def fetch_image(url, timeout_seconds):
        requested.append(url)
        return {"source_url": url, "final_url": url, "content_type": "image/png", "data": binary}

    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.setattr("nullion.tools._fetch_browser_image_binary", fetch_image)
    registry = ToolRegistry()
    register_browser_image_collect_tool(registry)
    source = '''<html><head><meta property="og:image" content="/poster.png">
       <script type="application/ld+json">{"@type":"Organization","sameAs":["https://museum.example/social"],
          "url":"https://museum.example/about","image":{"@type":"ImageObject","contentUrl":"/publisher.jpg"}}</script>
       </head><body>
       <picture><source srcset="/hero.webp?width=1440 2x" width="1440" height="800">
       <img data-src="/cover.png" width="1000" height="700" alt="Galerie Nord"></picture>
       <div style="background-image:url(/hall.jpg)">Salle</div></body></html>'''
    from nullion.plugins.browser_plugin.browser_media import image_candidates_from_html

    candidates = {row["source_url"] for row in image_candidates_from_html(source, page_url=page_url)}
    assert candidates == {hero_url, "https://museum.example/poster.png", "https://museum.example/cover.png",
                          "https://museum.example/hall.jpg", "https://museum.example/publisher.jpg"}
    result = registry.invoke(ToolInvocation("image", "browser_image_collect", "web:media",
        {"page_url": page_url, "html": source, "image_urls": [hero_url], "max_images": 1, "quality_profile": "any"}))
    assert result.status == "completed", result
    assert requested == [hero_url]
    assert result.output["candidate_count"] == 3
    image, = result.output["images"]
    assert image["source_url"] == hero_url and Path(image["local_path"]).read_bytes() == binary


def test_previews_rank_public_page_metadata_and_keep_unavailable_candidates(monkeypatch):
    site = "https://museum.example"
    home, tickets, blocked = [site + path for path in ("/about", "/billets?edition=fr", "/indisponible")]
    calls = []

    def fetch(url, timeout, *, raw_body, max_body_bytes, redirect_allowed):
        calls.append(url)
        assert raw_body and max_body_bytes == 65536 and timeout == 4
        if url == blocked:
            raise TimeoutError("no preview")
        head = b"<title>Informations du musee</title>" if url == home else (
            b'<title>Visiter</title><meta property="og:title" content="Billet adulte">'
            b'<meta name="description" content="Billet adulte pour la prochaine exposition">')
        return {"page_url": url, "content_type": "text/html",
                "_body_bytes": b"<html><head>" + head + b"</head><body>unverified $999</body>"}

    monkeypatch.setattr("nullion.tools._fetch_web_url_once", fetch)
    registry = ToolRegistry()
    register_browser_tools(registry)
    result = registry.invoke(ToolInvocation("preview", "browser_preview_links", "web:preview", {
        "urls": [home, tickets, blocked], "query": "billet adulte",
    }))
    assert result.status == "completed", result
    assert set(calls) == {home, tickets, blocked}
    assert [row["url"] for row in result.output["previews"]] == [home, tickets, blocked]
    best = result.output["previews"][result.output["ranked_indices"][0]]
    assert best["url"] == tickets and best["title"] == "Billet adulte"
    assert result.output["previews"][2]["status"] == "unavailable"
    assert "$999" not in str(result.output)


def test_preview_blocks_redirect_before_resolution(monkeypatch):
    from email.message import Message
    from io import BytesIO
    from urllib.error import HTTPError
    from urllib.request import Request

    from nullion.tools import _SafeWebFetchRedirectHandler

    source = "https://museum.example/exhibits"
    destination = "https://forbidden.example/exhibits"
    monkeypatch.setenv("NULLION_BROWSER_BLOCKED_DOMAINS", "forbidden.example")

    def unexpected_resolution(url):
        raise AssertionError(f"Attempted to resolve blocked redirect {url}")

    def fetch(url, timeout, *, raw_body, max_body_bytes, redirect_allowed):
        request = Request(url)
        request._nullion_redirect_allowed = redirect_allowed
        headers = Message()
        headers["Location"] = destination
        with BytesIO() as body:
            redirect = _SafeWebFetchRedirectHandler().http_error_302(request, body, 302, "Found", headers)
            assert redirect is None
            raise HTTPError(url, 302, "Found", headers, None)

    monkeypatch.setattr("nullion.tools._resolve_web_fetch_resolution", unexpected_resolution)
    monkeypatch.setattr("nullion.tools._fetch_web_url_once", fetch)
    registry = ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy())
    result = registry.invoke(ToolInvocation("preview", "browser_preview_links", "web:preview", {"urls": [source]}))
    assert result.status == "completed", result
    assert result.output["previews"] == [{"url": source, "status": "unavailable"}]


def test_preview_cancellation_stops_new_reads(monkeypatch):
    from threading import Event

    from nullion.tools import tool_execution_cancellation_scope

    cancelled = Event()
    calls = []
    urls = [f"https://museum.example/{index}" for index in range(8)]

    def fetch(url, timeout, *, raw_body, max_body_bytes, redirect_allowed):
        calls.append(url)
        cancelled.set()
        assert not redirect_allowed("https://museum.example/exhibits")
        return {"page_url": url, "content_type": "text/html", "_body_bytes": b"<title>Musee</title>"}

    monkeypatch.setattr("nullion.tools._fetch_web_url_once", fetch)
    registry = ToolRegistry()
    register_browser_tools(registry)
    with tool_execution_cancellation_scope(cancelled.is_set):
        result = registry.invoke(ToolInvocation("preview", "browser_preview_links", "web:preview", {"urls": urls}))
    assert result.status == "completed", result
    assert 1 <= len(calls) <= 3
    assert result.output["previews"][-1] == {"url": urls[-1], "status": "cancelled"}


def test_sitemap_policy_block_has_a_structured_reason(monkeypatch):
    monkeypatch.setenv("NULLION_BROWSER_BLOCKED_DOMAINS", "museum.example")
    registry = ToolRegistry()
    register_browser_tools(registry, policy=BrowserPolicy())
    result = registry.invoke(ToolInvocation(
        "sitemap", "browser_discover_urls", "web:sitemap", {"url": "https://museum.example"},
    ))
    assert result.status == "failed", result
    assert result.output["reason"] == "browser_policy_blocked"
