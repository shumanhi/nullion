"""Exercise image candidates and link previews at their registered tool boundaries."""


from nullion.plugins.browser_plugin import register_browser_tools
from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
from nullion.tools import ToolInvocation, ToolRegistry, register_browser_image_collect_tool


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
