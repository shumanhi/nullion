"""A ticket list stood in a page embedded in the event page. The answer said that it couldn't be found (2026-12-29)."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
import sys
from threading import Thread

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker Chromium E2E")

# The list comes a moment after the page. One price stands twice, once with a line through it.
TICKETS = """<title>券</title><div id="list"></div><script>setTimeout(() => {
    list.innerHTML = `<ul><li style="text-decoration:line-through"><b>早割</b><p>40 €</p></li>
        <li data-original-title="販売は終了しました"><b>前売</b><p>40 €</p></li>
        <li aria-disabled="true"><b>学生</b><p>20 €</p></li><li><b>当日</b><p>55 €</p><button>選ぶ</button></li></ul>`; }, 300)</script>"""
BOXES = {
    "tickets": '<iframe src="/tickets?k=1" width="600" height="300"></iframe>',
    "small": '<iframe src="{other}/ad" width="300" height="250"></iframe>',
    "booking": '<iframe src="{other}/booking" width="320" height="300"></iframe>',
    "large": '<iframe src="{other}/calendar" width="1200" height="650"></iframe>',
    "hidden": '<div style="visibility:hidden"><iframe src="/secret" width="600" height="300"></iframe></div>'
              '<iframe src="/secret" width="1" height="1"></iframe>',
    "days": '<iframe src="/days" width="400" height="300"></iframe>',
    "menu": '<iframe src="/menu" width="400" height="300"></iframe>',
    "form": '<iframe src="/form" width="400" height="300"></iframe>',
    "long": '<iframe src="/long" width="400" height="300"></iframe>',
    "moving": '<iframe id="box" src="/tickets?k=1" width="600" height="300"></iframe>'
              '<script>onload = () => setTimeout(() => { box.src = "/secret" }, 200)</script>',
    "own": '<iframe src="/settings" width="600" height="300"></iframe>',
    "empty": '<iframe src="/nothing" width="600" height="300"></iframe>',
}


DAYS = """<table><tr><th>Lun</th><th>Mar</th><th>Mer</th></tr>
    <tr><td><button disabled>12</button></td><td><button>13</button></td><td><button>14</button></td></tr>
    <tr><td role="gridcell" aria-disabled="true">19</td><td role="gridcell" aria-disabled="true">20</td></tr></table>"""
MENU = """<style>.old {text-decoration: line-through}</style><h2>Mittagskarte</h2><dl><dt>Suppe</dt><dd>6 €</dd></dl>
    <p>Fisch <span class="old">19 €</span> <span>14 €</span></p>"""
FORM = """<form><label>Straße <input value="Weg 1"></label><fieldset disabled><legend>Zustellung</legend><button>Heute</button></fieldset>
    <button>Weiter</button></form>"""


class Site(BaseHTTPRequestHandler):
    boxes = ()

    def do_GET(self):
        path = self.path.partition("?")[0]
        if path == "/api/session":
            return self.send_error(404)
        other = f"http://localhost:{self.server.server_port}"
        body = {"/tickets": TICKETS, "/ad": "<a href=/x>広告 9 €</a><button>×</button>", "/booking": "<select><option>2人</select><p>19:30</p>", "/calendar": "<p>空席 19:30</p>", "/secret": "秘密", "/nothing": "<p></p>",
                "/settings": "設定",
                "/days": DAYS, "/menu": MENU, "/form": FORM, "/long": "<p>行</p>" * 3000 + "<p>最後</p>"}.get(path) or "<title>祭</title><main><h1>夜の祭</h1><p>入場 23時</p></main>" + "".join(
                    BOXES[name].replace("{other}", other) for name in self.boxes)
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.end_headers()
        self.wfile.write(("<!doctype html>" + body).encode())

    def log_message(self, *_):
        pass


@pytest.fixture
def site(tmp_path, monkeypatch):
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "state"))
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    monkeypatch.delenv("NULLION_BROWSER_NAVIGATION_ENGINE", raising=False)
    policy = BrowserPolicy()
    policy.block_private = False
    with ThreadingHTTPServer(("127.0.0.1", 0), Site) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        yield f"http://127.0.0.1:{server.server_port}/", policy
        server.shutdown()


async def _boxes(url, allowed=None, times=1):
    import time

    from playwright.async_api import async_playwright

    from nullion.plugins.browser_plugin.embedded_pages import embedded_text

    async def everything(_):
        return True

    async with async_playwright() as playwright:
        browser = await playwright.chromium.launch(channel="chromium")
        page = await browser.new_page(viewport={"width": 1280, "height": 720})
        await page.goto(url)
        empty, found = set(), []
        for _ in range(times):
            started = time.monotonic()
            found.append((*await embedded_text(page, allowed or everything, empty), time.monotonic() - started))
        await browser.close()
        return found


def test_a_ticket_list_says_what_is_crossed_out_or_closed(site, monkeypatch):
    import asyncio

    monkeypatch.setattr(Site, "boxes", ("tickets",))
    (text, *_), = asyncio.run(_boxes(site[0]))
    assert text.strip().splitlines() == [
        f'[Box inside this page "券", from {site[0]}tickets]', "早割 [crossed out]", "40 € [crossed out]",
        "前売", "40 €", "[marked on the page: 販売は終了しました]", "学生 [marked as not available]", "20 € [marked as not available]",
        "当日", "55 €", "選ぶ"]


@pytest.mark.parametrize("name,lines", [
    ("days", ["Lun Mar Mer", "12 13 14 [marked as not available: 12]", "19 20 [marked as not available]"]),
    ("menu", ["Mittagskarte", "Suppe", "6 €", "Fisch 19 € 14 € [crossed out: 19 €]"]),
    ("form", ["Straße", "Zustellung [marked as not available]", "Heute [marked as not available]", "Weiter"]),
])
def test_other_kinds_of_boxes_are_read_the_same_way(site, monkeypatch, name, lines):
    import asyncio

    monkeypatch.setattr(Site, "boxes", (name,))
    (text, *_), = asyncio.run(_boxes(site[0]))
    assert text.strip().splitlines()[1:] == lines


def test_only_boxes_that_belong_to_the_page_are_read(site, monkeypatch):
    import asyncio

    monkeypatch.setattr(Site, "boxes", ("small", "hidden", "booking", "large"))
    (text, *_), = asyncio.run(_boxes(site[0]))
    assert "空席 19:30" in text and "/booking]\n" in text and "広告" not in text and "秘密" not in text, text

    async def refused(url):
        return "calendar" not in url

    assert "空席" not in asyncio.run(_boxes(site[0], refused))[0][0]


def test_a_box_that_moves_on_after_the_check_is_not_read(site, monkeypatch):
    import asyncio

    asked = []

    async def slow(url):
        asked.append(url)
        await asyncio.sleep(0.6)
        return True

    monkeypatch.setattr(Site, "boxes", ("moving",))
    (text, missing, _), = asyncio.run(_boxes(site[0], slow))
    assert asked == [site[0] + "tickets?k=1"] and not text and missing, (asked, text)


def _read(url, policy, tmp_path, monkeypatch):
    """The page read as research uses it: a separate worker beside an open browser."""
    from playwright.sync_api import sync_playwright

    from nullion.plugins.browser_plugin import register_browser_tools
    from nullion.tools import ToolInvocation, ToolRegistry
    from tests.e2e.test_web_surface_contracts import _free_port

    port = _free_port()
    monkeypatch.setenv("NULLION_BROWSER_BACKEND", "cdp")
    monkeypatch.setenv("NULLION_BROWSER_CDP_URL", f"http://127.0.0.1:{port}")
    monkeypatch.setenv("NULLION_BROWSER_WORKER_PYTHON", sys.executable)
    registry = ToolRegistry()
    register_browser_tools(registry, policy=policy)
    with sync_playwright() as playwright:
        context = playwright.chromium.launch_persistent_context(
            tmp_path / "browser", headless=True, channel="chromium", args=[f"--remote-debugging-port={port}"])
        try:
            read = registry.invoke(ToolInvocation(
                "read", "browser_read_pages", "web:boxes", {"pages": [{"url": url, "read_kind": "text"}]},
                flow_context={"_public_research_page_read": True}))
        finally:
            context.close()
    assert read.status == "completed", read
    return read.output["documents"][0]


def test_a_page_with_a_shortened_box_is_not_complete(site, tmp_path, monkeypatch):
    monkeypatch.setattr(Site, "boxes", ("long",))
    data = _read(*site, tmp_path, monkeypatch)
    assert "行" in data["text"] and "最後" not in data["text"], data
    assert data["truncated"] is True and data["text_length"] > len(data["text"]), data


def test_a_page_of_nullion_stays_closed_inside_a_box(site, monkeypatch):
    import asyncio

    from nullion.plugins.browser_plugin import embedded_pages

    async def own_page(url):
        return "refused" if url.endswith("/settings") else ""

    monkeypatch.setattr(Site, "boxes", ("own", "tickets"))
    monkeypatch.setattr(embedded_pages, "find_own_page_refusal", own_page)
    (text, *_), = asyncio.run(_boxes(site[0]))
    assert "設定" not in text and "当日" in text, text


def test_boxes_cost_little_time(site, monkeypatch, record_property):
    """A page without a box, one with an advertisement, and an empty box, which is waited for only once."""
    import asyncio

    took = {}
    for name in ((), ("small",), ("empty",)):
        monkeypatch.setattr(Site, "boxes", name)
        took[name] = [seconds for *_, seconds in asyncio.run(_boxes(site[0], times=4))]
    record_property("seconds", str(took))
    print("BOX SECONDS", took)
    assert max(took[()]) < 0.02 and took[("small",)][0] < 0.6 and max(took[("small",)][1:]) < 0.25, took
    assert took[("empty",)][0] < 1.3 and max(took[("empty",)][1:]) < 0.25, took


def test_a_page_read_and_a_visit_both_show_the_list(site, tmp_path, monkeypatch):
    import asyncio

    from nullion.plugins.browser_plugin.adaptive_browser import run_adaptive_browser_task
    from nullion.plugins.browser_plugin.browser_use_adapter import BrowserTask

    monkeypatch.setattr(Site, "boxes", ("tickets",))
    url, policy = site
    text = _read(url, policy, tmp_path, monkeypatch)["text"]
    assert "入場 23時" in text and "早割 [crossed out]" in text and "55 €" in text, text

    class Provider:
        model = "boxes-fixture"

        def create(self, *, messages, tools, **_):
            assert "[crossed out]" in str(messages), messages
            return {"content": [{"type": "tool_use", "id": "1", "name": "record_browser_evidence", "input": {
                "goal_status": "answered", "next_action": "report", "observations": [
                    {"label": "当日", "value": "55 €", "quote": "55 €"}]}}]}

    out = asyncio.run(run_adaptive_browser_task(
        BrowserTask(task="券はまだありますか", url=url, max_steps=3), client=Provider(), principal_id="fixture", policy=policy,
        browser_mode="headless", timeout=60))
    assert [row["value"] for row in out["observations"]] == ["55 €"], out
