from __future__ import annotations

import ssl
from types import SimpleNamespace
import urllib.error

from nullion.tools import _default_web_fetcher


def test_web_fetch_retries_same_url_over_http_after_https_transport_eof(monkeypatch) -> None:
    calls: list[str] = []

    class FakeResponse:
        status = 200

        def __init__(self) -> None:
            self.headers = SimpleNamespace(get_content_type=lambda: "text/xml")

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def read(self, size):
            return b"<?xml version='1.0'?><rss><channel><title>Noticias</title></channel></rss>"

        def geturl(self):
            return "http://feeds.example.test/redirected.xml"

    class FakeOpener:
        def open(self, request, timeout):
            calls.append(request.full_url)
            if request.full_url.startswith("https://"):
                raise urllib.error.URLError(
                    ssl.SSLEOFError(8, "[SSL: UNEXPECTED_EOF_WHILE_READING] EOF occurred in violation of protocol")
                )
            return FakeResponse()

    monkeypatch.setattr(
        "nullion.tools._resolve_web_fetch_resolution",
        lambda url: SimpleNamespace(host="feeds.example.test", address_infos=()),
    )
    monkeypatch.setattr("nullion.tools._build_web_fetch_opener", lambda: FakeOpener())

    result = _default_web_fetcher("https://feeds.example.test/noticias.xml", 5)

    assert calls == [
        "https://feeds.example.test/noticias.xml",
        "http://feeds.example.test/noticias.xml",
    ]
    assert result["url"] == "http://feeds.example.test/noticias.xml"
    assert result["page_url"] == "http://feeds.example.test/redirected.xml"
    assert result["requested_url"] == "https://feeds.example.test/noticias.xml"
    assert result["transport_fallback"] == {
        "from_scheme": "https",
        "to_scheme": "http",
        "reason": "https_transport_eof",
    }
    assert "Noticias" in result["text"]
    assert result["title"] == "Noticias"


def test_web_fetch_extracts_article_without_changing_download_body(monkeypatch) -> None:
    from nullion.tools import _fetch_web_url_once

    body = b"""<html><head><title>Metro &amp; Accessibility</title></head>
    <body><nav>Subscriber resources</nav><article><h1>New access ramps</h1>
    <p>The downtown transit station is adding three ramps and automatic doors for wheelchair users.
    Construction starts next Monday and ends in September. The north entrance will remain open during construction.</p>
    <p>Passengers can use the existing elevator and the temporary route through the east concourse.</p>
    </article><aside>Visitor desk closes at 6 PM.</aside><footer>Subscribe to our newsletter</footer><script>privateScript()</script></body></html>"""

    class Response:
        headers = SimpleNamespace(get_content_type=lambda: "text/html")

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

        def read(self, size):
            return body[:size]

        def geturl(self):
            return "https://news.example.test/transit"

    monkeypatch.setattr("nullion.tools._resolve_web_fetch_resolution", lambda url: object())
    monkeypatch.setattr("nullion.tools._build_web_fetch_opener", lambda: SimpleNamespace(
        open=lambda request, timeout: Response()))

    result = _fetch_web_url_once("https://news.example.test/brief", 5)

    assert result["page_url"] == "https://news.example.test/transit"
    assert result["title"] == "Metro & Accessibility"
    assert "temporary route through the east concourse" in result["text"]
    assert "Subscriber resources" not in result["text"]
    assert "privateScript" not in result["text"]
    assert "Visitor desk closes at 6 PM." in result["full_page_text"]
    assert result["body"] == body.decode()
