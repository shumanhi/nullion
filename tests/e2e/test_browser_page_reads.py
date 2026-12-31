"""Real chat/SQLite and shared Chromium page reads with external provider fixtures."""
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')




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


STORIES = "".join(f"<article><h2><a href='/news/{n}'>第{n}報 港の再開</a></h2></article>" for n in range(1, 4))
WINDOW = "<div class='notice' role='{role}'><h2>規約</h2><a href='/terms'>規約を読む</a><button>同意する</button></div>"


@pytest.mark.parametrize("body,links", [
    # The page behind the window keeps its links, however the site makes it unusable and whatever it calls the window.
    (WINDOW.format(role="dialog") + f"<div inert><main>{STORIES}</main></div>", ["/terms", "/news/1", "/news/2", "/news/3"]),
    (WINDOW.format(role="none") + f"<div aria-hidden='true'><main>{STORIES}</main></div>", ["/terms", "/news/1", "/news/2", "/news/3"]),
    # A window can set aside each of its neighbours, so the main content itself has the mark.
    (WINDOW.format(role="dialog") + f"<header aria-hidden='true'>港</header><main aria-hidden='true'>{STORIES}</main>",
     ["/terms", "/news/1", "/news/2", "/news/3"]),
    # A closed menu comes last. What is only decoration or not shown stays out.
    (f"<nav inert><a href='/menu'>目次</a></nav><main>{STORIES}</main>", ["/news/1", "/news/2", "/news/3", "/menu"]),
    (f"<main>{STORIES}<span aria-hidden='true'><a href='/copy'>複製</a></span><div hidden inert><a href='/no'>無</a></div>"
     "<div inert style='display:none'><a href='/no'>無</a></div></main>", ["/news/1", "/news/2", "/news/3"]),
])
def test_links_behind_a_window_are_read_like_the_text_there_and_nothing_is_pressed(body, links):
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import listing_snapshot_script, observed_link_script, text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_linked_listing, parse_page_references

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.route("**/*", lambda route: route.fulfill(content_type="text/html; charset=utf-8", body=(
            "<title>港の新聞</title><style>.notice{position:fixed;inset:0;background:white}</style>" + body
            + "<script>onclick = () => { document.title = 'pressed'; }</script>")))
        page.goto("https://paper.example/")
        capture = page.evaluate(text_links_script(capture_text=True, capture_sections=True))
        listing = page.evaluate(listing_snapshot_script(None))
        followed = page.evaluate(observed_link_script("第2報 港の再開"))
        assert page.title() == "港の新聞" and page.url == "https://paper.example/"
        browser.close()
    parse_page_references(capture)
    assert [link["url"].removeprefix("https://paper.example") for link in capture["links"]] == links
    assert "第3報" in capture["text"] and {"第1報 港の再開", "第2報 港の再開", "第3報 港の再開"} <= {
        row["text"] for row in capture["headings"]}
    assert parse_linked_listing(listing, 5)["observed_count"] == 3
    # Following a link by its label is a press, so it stays as it was.
    assert bool(followed["links"]) == ("inert><main>" not in body), followed























@pytest.mark.parametrize("entries,cut", [(150, False), (230, True)])
def test_a_long_page_keeps_the_links_of_its_entries_before_menus_and_adverts(entries, cut):
    from playwright.sync_api import sync_playwright
    from nullion.plugins.browser_plugin.browser_reads import text_links_script
    from nullion.plugins.browser_plugin.crawl4ai_records import parse_page_references

    menu = "".join(f"<a href='/menu/{n}'>目次{n}</a> " for n in range(120))
    shelf = "".join(f"<div><a href='/ware/{n}'><h2>商品 {n}</h2></a><a href='/ware/{n}#sterne'>{n} Sterne</a></div>" for n in range(entries))
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.route("**/*", lambda route: route.fulfill(content_type="text/html; charset=utf-8", body=menu + shelf))
        page.goto("https://laden.test/")
        capture = parse_page_references(page.evaluate(text_links_script(capture_text=True, capture_sections=True, listing_candidates=True)))
        browser.close()
    paths = [link["url"].removeprefix("https://laden.test") for link in capture["links"]]
    wanted = [f"/ware/{n}" for n in range(entries)][:200]
    assert [path for path in paths if path in wanted] == wanted and len(paths) == 200
    assert paths == wanted or paths[:50] == [f"/menu/{n}" for n in range(50)]
    assert capture["link_coverage"]["truncated"] is True and capture["link_coverage"]["entries_truncated"] is cut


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
