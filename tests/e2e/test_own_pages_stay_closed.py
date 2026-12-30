"""A real browser and the real web app: no way leads the browser tools to Nullion's own pages."""
import os
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from tests.e2e.test_http_connection_reuse import product, serve

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container browser E2E")


@pytest.fixture
def places(tmp_path, monkeypatch):
    """The web app and another local page that leads to it in several ways."""
    app, _runtime = product(tmp_path, monkeypatch)
    asked = []

    @app.middleware("http")
    async def note(request, call_next):
        if request.headers.get("sec-fetch-mode"):  # Only a browser sends this.
            asked.append(request.url.path)
        return await call_next(request)

    with serve(app) as (own_port, _opened, _active):
        own = f"http://localhost:{own_port}/"

        class Local(BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path == "/redirect":
                    self.send_response(302)
                    self.send_header("Location", own)
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write(f"""<title>Local project</title><h1>Local project</h1>
                    <a id=link href="{own}">Next</a> <a id=tab target=_blank href="{own}">New tab</a>
                    <a id=local href="/second">Second page</a><div id=frames></div>""".encode())

            def log_message(self, *args):
                pass

        local = ThreadingHTTPServer(("127.0.0.1", 0), Local)
        threading.Thread(target=local.serve_forever, daemon=True).start()
        try:
            yield own, f"http://localhost:{local.server_port}/", asked
        finally:
            local.shutdown()
            local.server_close()


@pytest.fixture(params=["playwright", "cdp", "raw_cdp"])
def browser(request, tmp_path, monkeypatch):
    from playwright.sync_api import sync_playwright

    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy
    from nullion.plugins.browser_plugin.browser_session import BrowserSessionPool
    from nullion.plugins.browser_plugin.browser_tools import BrowserTools, _run
    from nullion.tools import ToolInvocation
    from tests.e2e.test_web_surface_contracts import _free_port

    monkeypatch.setenv("NULLION_BROWSER_BLOCK_PRIVATE", "true")

    def connect(backend, context=None):
        tools = BrowserTools(backend, BrowserSessionPool(), BrowserPolicy())

        def call(name, session="own-pages", **arguments):
            return getattr(tools, name)(ToolInvocation(f"{name}-{time.monotonic_ns()}", name, "web:operator",
                                                       {"session_id": session, **arguments}))
        call.context, call.backend = context, backend
        return call

    if request.param == "playwright":
        from nullion.plugins.browser_plugin.backends.playwright_backend import PlaywrightBackend

        backend = PlaywrightBackend(headless=True)
        try:
            yield connect(backend)
        finally:
            _run(backend.close_session("own-pages"))
        return

    from nullion.plugins.browser_plugin.backends import cdp_backend

    port = _free_port()
    monkeypatch.setenv("NULLION_BROWSER_CDP_URL", f"http://127.0.0.1:{port}")
    with sync_playwright() as playwright:
        context = playwright.chromium.launch_persistent_context(
            str(tmp_path / "profile"), headless=True, args=[f"--remote-debugging-port={port}"],
            # A normal browser keeps earlier pages in memory. Playwright's own start switches that off.
            ignore_default_args=["--disable-back-forward-cache"])
        try:
            backend = cdp_backend.CDPBackend()
            if request.param == "raw_cdp":
                backend._ensure_browser = backend._ensure_raw_browser
            yield connect(backend, context)
            _run(backend.close_session("own-pages"))
        finally:
            context.close()


def page_text(call):
    return str(call("browser_run_js", script="() => document.title").output)


def test_no_way_leads_to_the_own_pages(places, browser):
    own, local, asked = places

    for address in (own, own.replace("localhost", "127.0.0.1"), local + "redirect"):
        assert browser("browser_navigate", url=address).status == "failed"

    ways = {
        "link": lambda: browser("browser_click", selector="#link"),
        "script": lambda: browser("browser_run_js", script=f"() => {{ location.href = '{own}'; return 1 }}"),
        "later": lambda: browser("browser_run_js", script=f"() => {{ setTimeout(() => location.href = '{own}', 50); return 1 }}"),
    }
    for name, go in ways.items():
        opened = browser("browser_navigate", url=local)
        assert opened.status == "completed", (name, opened.error)
        go()
        time.sleep(.5)
        assert "Nulli" not in page_text(browser), name
        assert browser("browser_click", selector="button").status == "failed", name

    assert browser("browser_navigate", url=local).status == "completed"
    browser("browser_run_js", script=f"() => {{ const f = document.createElement('iframe'); f.src = '{own}';"
                                     " document.querySelector('#frames').append(f); return 1 }")
    time.sleep(.5)
    assert "Local project" in page_text(browser)
    assert not [path for path in asked if path.startswith("/api/")]


def test_other_local_pages_work_as_before(places, browser):
    _own, local, _asked = places
    assert browser("browser_navigate", url=local).status == "completed"
    assert browser("browser_click", selector="#local").status == "completed"
    assert "Local project" in page_text(browser)


@pytest.mark.parametrize("browser", ["cdp", "raw_cdp"], indirect=True)
def test_the_users_own_open_page_is_left_alone(places, browser, monkeypatch):
    """Nullion may be open in the user's browser. No session takes that tab, and it keeps working."""
    from nullion.plugins.browser_plugin import own_pages
    from nullion.plugins.browser_plugin.browser_config import DEFAULT_AGENT_BROWSER_SESSION_ID

    own, local, _asked = places
    users_page = browser.context.pages[0]
    users_page.goto(own)
    title = users_page.title()

    asked = []
    find_refusal = own_pages.find_own_page_refusal
    monkeypatch.setattr(own_pages, "find_own_page_refusal", lambda url: asked.append(url) or find_refusal(url))
    result = browser("browser_run_js", session=DEFAULT_AGENT_BROWSER_SESSION_ID, script="() => document.title")
    assert title not in str(result.output)
    assert asked.count(own) == 1  # The refused tab isn't tried again and again.
    opened = browser("browser_navigate", session=DEFAULT_AGENT_BROWSER_SESSION_ID, url=local)
    assert opened.status == "completed", opened.error
    assert users_page.url == own and users_page.title() == title


@pytest.mark.parametrize("browser", ["cdp", "raw_cdp"], indirect=True)
def test_a_task_goes_on_after_the_user_opens_nullion_in_its_tab(places, browser):
    from nullion.plugins.browser_plugin.browser_config import DEFAULT_AGENT_BROWSER_SESSION_ID

    own, local, _asked = places
    users_page = browser.context.pages[0]
    users_page.goto(local)
    assert "Local project" in str(browser("browser_run_js", session=DEFAULT_AGENT_BROWSER_SESSION_ID,
                                          script="() => document.title").output)
    try:
        users_page.goto(own)
    except Exception:
        pass  # The tab that a task works in can refuse Nullion. The user has it in any other tab.
        # A person needs longer than a moment, too: the error page still replaces a page that is opened at once.
        users_page.wait_for_url("chrome-error://**")
    opened = browser("browser_navigate", session=DEFAULT_AGENT_BROWSER_SESSION_ID, url=local)
    assert opened.status == "completed", opened.error
    assert "Local project" in str(browser("browser_run_js", session=DEFAULT_AGENT_BROWSER_SESSION_ID,
                                          script="() => document.title").output)
    other_tab = browser.context.new_page()
    other_tab.goto(own)
    assert "Nulli" in other_tab.title()


def test_a_new_tab_is_never_used_for_the_own_pages(places, browser):
    own, local, asked = places
    assert browser("browser_navigate", url=local).status == "completed"
    browser("browser_click", selector="#tab")
    time.sleep(1)
    for session in ("own-pages", "another-task"):
        assert "Nulli" not in str(browser("browser_run_js", session=session, script="() => document.title").output)
    if browser.context is not None:
        from nullion.plugins.browser_plugin.browser_config import DEFAULT_AGENT_BROWSER_SESSION_ID

        # This session takes the newest tab of the user.
        assert "Nulli" not in str(browser("browser_run_js", session=DEFAULT_AGENT_BROWSER_SESSION_ID,
                                          script="() => document.title").output)


@pytest.mark.parametrize("browser", ["cdp"], indirect=True)
def test_going_back_to_the_own_page_by_a_script_gives_no_press(places, browser):
    """The browser can show an earlier page again without asking for it."""
    from nullion.plugins.browser_plugin.browser_config import DEFAULT_AGENT_BROWSER_SESSION_ID

    own, local, _asked = places
    session = DEFAULT_AGENT_BROWSER_SESSION_ID
    users_page = browser.context.pages[0]
    users_page.goto(own)
    users_page.evaluate("""() => {
        window.pressed = 0; document.addEventListener('click', () => window.pressed++, true);
        addEventListener('pageshow', event => { document.title = event.persisted ? 'shown again' : document.title });
    }""")
    users_page.goto(local)
    assert browser("browser_run_js", session=session, script="() => { setTimeout(() => history.back(), 300); return 1 }").status == "completed"
    started = time.monotonic()
    pressed = browser("browser_click", session=session, selector="button")  # The other local page has no button.
    assert pressed.status == "failed" and time.monotonic() - started > .5, pressed
    # Reading the tab first: its `url` only follows once something is asked of it.
    assert users_page.evaluate("() => location.href") != local, "The page never went back, so this proved nothing."
    assert users_page.title() != "shown again", "The browser showed the earlier page without asking for it."
    assert not users_page.evaluate("() => window.pressed || 0")


@pytest.mark.parametrize("browser", ["cdp"], indirect=True)
def test_the_own_page_asks_the_browser_not_to_keep_it(places, browser):
    """This browser keeps no page in memory at all, so its own list of reasons shows that the header counts, too."""
    own, local, _asked = places
    page, reasons = browser.context.new_page(), []
    connection = browser.context.new_cdp_session(page)
    connection.send("Page.enable")
    connection.on("Page.backForwardCacheNotUsed", lambda event: reasons.extend(
        why["reason"] for why in event["notRestoredExplanations"]))
    page.goto(own)
    page.wait_for_timeout(1500)
    page.goto(local)
    page.evaluate("() => { setTimeout(() => history.back(), 50) }")
    page.wait_for_url(own)
    page.wait_for_timeout(300)
    # Tried in Brave: the header alone is not enough there, nor is the page's live connection. Both together are.
    assert {"MainResourceHasCacheControlNoStore", "WebSocketUsedWithCCNS"} <= set(reasons)


def test_the_worker_never_works_on_the_own_pages(places, monkeypatch):
    """A redirect and a new tab can load them before the worker's rules apply. It must not go on there."""
    import asyncio
    from types import SimpleNamespace

    from playwright.async_api import async_playwright

    from nullion.plugins.browser_plugin.adaptive_browser import _Visit
    from nullion.plugins.browser_plugin.browser_policy import BrowserPolicy, BrowserPolicyViolation
    from nullion.plugins.browser_plugin.browser_tabs import TaskTabs
    from nullion.plugins.browser_plugin.sent_requests import SentRequests

    _own, local, _asked = places
    monkeypatch.setenv("NULLION_BROWSER_BLOCK_PRIVATE", "false")
    policy = BrowserPolicy()

    async def keep(*_args, **_options):
        pass

    async def work():
        async with async_playwright() as playwright:
            browser = await playwright.chromium.launch()
            try:
                page = await (context := await browser.new_context()).new_page()
                evidence = SimpleNamespace(page_code_refused=False, pages=[], capture=keep)
                tabs = TaskTabs(policy, evidence, lambda: True, SentRequests(None))
                await tabs.start(context, SimpleNamespace(record=lambda target: None), page)
                worker = SimpleNamespace(tabs=tabs, evidence=evidence, empty_boxes=set(), policy=policy, progress=lambda _name: None,
                                         model=SimpleNamespace(performance={"capture_ms": 0}))

                await page.goto(local)
                before = await _Visit._capture(worker)
                assert "Local project" in str(before)

                await page.click("#tab")
                await asyncio.sleep(1)
                opened, _left = await tabs.opened_by_step(before, True)
                assert opened is None

                try:
                    await page.goto(local + "redirect")
                except Exception:
                    return  # The page stayed closed.
                with pytest.raises(BrowserPolicyViolation):
                    await _Visit._capture(worker)
            finally:
                await browser.close()

    asyncio.run(work())


def test_the_check_before_each_step_is_quick(browser):
    from statistics import median

    from nullion.plugins.browser_plugin.browser_tools import _run

    async def measure():
        await browser.backend.navigate("own-pages", "data:text/html,<title>Elsewhere</title>")
        taken = []
        for _ in range(100):
            started = time.perf_counter()
            await browser.backend._get_page("own-pages")
            taken.append((time.perf_counter() - started) * 1000)
        return median(taken)

    taken = _run(measure())
    print(f"check before a step: {taken:.2f} ms")
    assert taken < 20
