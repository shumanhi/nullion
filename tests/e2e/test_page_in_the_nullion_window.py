"""The page as the Nullion window shows it: real page and real server, only the window itself is recorded."""

from __future__ import annotations

import os

import pytest

from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page, _web_app

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="set NULLION_RUN_E2E=1")

RECORDER = """
window.told = [];
window.pywebview = { state: new Proxy({}, { set(_target, name, value) { told.push([name, value]); return true; } }) };
window.webkit = { messageHandlers: { nullionHeader: { postMessage: clicks => told.push(['header', clicks]) } } };
"""


def _in_window(page, base_url: str, kind: str) -> None:
    page.add_init_script(RECORDER)
    page.goto(f"{base_url}/?window={kind}&theme=light")
    page.wait_for_function("() => told.some(([name]) => name === 'page')")
    page.wait_for_function('() => _chatSaveEnabled')  # The first load of the chat is over and replaces nothing any more.


def test_mac_window_shares_the_header_of_the_page(tmp_path) -> None:
    from playwright.sync_api import expect

    app, _runtime, _registry = _web_app(tmp_path)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            expect(page.locator("html")).not_to_have_attribute("data-window", "mac")
            assert page.locator(".brand-mark").bounding_box()["x"] < 60
            _in_window(page, server.base_url, "mac")
            mark, bar = page.locator(".brand-mark").bounding_box(), page.locator("#topbar").bounding_box()
            assert mark["x"] >= 76, "the buttons of the window need this room"
            assert abs(mark["y"] + mark["height"] / 2 - 26) <= 1 and bar["height"] <= 54

            presses = "told.filter(([name]) => name === 'header').length"
            page.mouse.click(bar["x"] + bar["width"] / 2, 26)
            assert page.evaluate(presses) == 1
            page.locator("#chat-menu summary").click()  # A button in the header stays a button.
            expect(page.locator("#chat-menu .pop-menu")).to_be_visible()
            page.mouse.click(bar["x"] + bar["width"] / 2, 400)
            assert page.evaluate(presses) == 1

            page.evaluate("void windowCommand('trackers')")
            expect(page.locator("#dash-title")).to_have_text("Trackers")
            page.evaluate("void windowCommand('new-chat')")
            expect(page.locator("#confirm-overlay")).to_be_visible()
            page.locator("#confirm-cancel").click()

            page.set_viewport_size({"width": 700, "height": 800})  # Like a window with enlarged text.
            page.evaluate("void windowCommand('chat')")
            assert page.locator("#menu-btn").bounding_box()["x"] >= 76
            for view in ("trackers", "settings"):
                page.evaluate("name => { windowCommand(name) }", view)
                assert page.locator(".page:visible .page-top").locator("button:visible").first.bounding_box()["x"] >= 76
            page.goto(server.base_url)  # Another page of Nullion that forgets the address part.
            expect(page.locator("html")).to_have_attribute("data-window", "mac")
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_window_hears_of_the_look_and_of_new_cards_and_offers_to_start(tmp_path) -> None:
    from playwright.sync_api import expect

    app, _runtime, _registry = _web_app(tmp_path)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            _in_window(page, server.base_url, "plain")
            last = "(name => told.filter(entry => entry[0] === name).at(-1)?.[1])"
            assert page.evaluate(f"{last}('page').theme") == "light"
            page.evaluate("setTheme('dark')")
            assert page.evaluate(f"{last}('page').theme") == "dark"
            assert page.evaluate(f"{last}('notice')") is None

            # The page's own refresh can replace the data at any time, so everything is read in one step.
            heard = page.evaluate("""() => {
              document.hasFocus = () => false;
              const before = attentionTotal(_lastDashboardData);
              _lastDashboardData = { ..._lastDashboardData, approvals: [{ approval_id: 'x', status: 'pending', tool_name: 'email_send' }] };
              const total = attentionTotal(_lastDashboardData), last = name => told.filter(entry => entry[0] === name).at(-1)?.[1];
              tellWindow();
              return { grew: total - before, total, needs: last('page').needs_you, notice: last('notice') };
            }""")
            assert heard["grew"] == 1 and heard["needs"] == heard["total"]
            assert isinstance(heard["notice"], (int, float)), "the window hears nothing about the content"

            page.keyboard.press("Control+4")
            expect(page.locator("#dash-title")).to_have_text("Tasks")
            page.keyboard.press("Control+1")
            expect(page.locator("#dash-panel")).to_be_hidden()

            strip = page.locator("#window-offline")
            expect(strip).to_be_hidden()
            page.clock.install()
            page.evaluate("setStatus(false)")
            page.clock.run_for(14_000)
            expect(strip).to_be_hidden()  # A restart takes a few seconds.
            page.evaluate("setStatus(false)")
            page.clock.run_for(2_000)
            expect(strip).to_be_visible()
            strip.get_by_role("button", name="Start Nullion").click()
            assert page.evaluate(f"{last}('start')")
            page.evaluate("setStatus(true, 'Connected')")
            expect(strip).to_be_hidden()
            page.reload()  # The look of the address was only for the first time.
            expect(page.locator("html")).to_have_attribute("data-theme", "dark")
            assert not errors
        finally:
            browser.close()
            playwright.stop()


def test_other_sites_and_dropped_files_never_replace_the_page(tmp_path) -> None:
    app, _runtime, _registry = _web_app(tmp_path)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, _errors = _open_page(server.base_url)
        try:
            _in_window(page, server.base_url, "plain")
            page.context.route("https://example.com/**", lambda route: route.fulfill(body="other site"))
            page.evaluate("""() => {
              const link = Object.assign(document.createElement('a'), { href: 'https://example.com/a', id: 'other', textContent: 'other' });
              document.getElementById('messages').append(link);
            }""")
            with page.context.expect_page() as opened:
                page.locator("#other").click()
            assert opened.value.url.startswith("https://example.com/")
            assert page.url.startswith(server.base_url)
            assert page.evaluate("""() => {
              const files = new DataTransfer();
              files.items.add(new File(['x'], 'x.txt'));
              const drop = new DragEvent('drop', { dataTransfer: files, bubbles: true, cancelable: true });
              document.getElementById('sidebar').dispatchEvent(drop);
              return drop.defaultPrevented;
            }""")
            answer = page.request.get(f"{server.base_url}/api/health")
            assert answer.headers["cache-control"] == "no-store"
        finally:
            browser.close()
            playwright.stop()
