"""A message that arrives while the page still loads, or has no connection, is there without a reload."""
import asyncio
from dataclasses import replace

import httpx
import pytest

FIXED_CHAT = """localStorage.setItem('nullion_conv_id', 'web:garten');
localStorage.removeItem('nullion_chat_restore_suppressed');"""
NOTE = "Bitte die Tomaten gießen."
OTHER = "Das Tor ist noch offen."


@pytest.fixture
def lane(tmp_path, monkeypatch):
    from nullion import reminder_delivery, web_app
    from nullion.tools import ToolRegistry
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port

    runtime, senders = isolate(tmp_path, monkeypatch), []

    async def keep_sender(_runtime, *, send, **_):
        senders.append(send)

    monkeypatch.setattr(reminder_delivery, "run_reminder_delivery_loop", keep_sender)

    def remind(text=NOTE):
        asyncio.run_coroutine_threadsafe(senders[-1]("web:garten", text), web_app._WEB_DELIVERY_LOOP).result(10)

    with _UvicornThread(web_app.create_app(runtime, None, ToolRegistry()), _free_port()) as server:
        yield server, remind


def open_page(server, prepare):
    from tests.e2e.test_web_surface_contracts import _open_page

    def configure(page):
        page.add_init_script(FIXED_CHAT)
        prepare(page)

    return _open_page(server.base_url, configure_page=configure)


def notes(page, text=NOTE):
    return page.locator("#messages .msg.bot .bubble").filter(has_text=text)


@pytest.mark.parametrize("saved_chat_has_it", [False, True])
def test_a_message_during_loading_is_shown_once(lane, saved_chat_has_it):
    from playwright.sync_api import expect

    server, remind = lane
    held = []

    def hold(route):
        if held:
            return route.continue_()
        held.append((route, None if saved_chat_has_it else route.fetch()))

    playwright, browser, page, errors = open_page(
        server, lambda page: page.route("**/api/chat/history/web*garten*", hold))
    try:
        page.wait_for_function("() => ws && ws.readyState === WebSocket.OPEN")
        while not held:
            page.wait_for_timeout(50)
        remind()
        page.wait_for_timeout(500)
        route, response = held[0]
        route.fulfill(response=response) if response else route.continue_()
        expect(notes(page)).to_have_count(1, timeout=10000)
        page.wait_for_timeout(1000)
        expect(notes(page)).to_have_count(1)
        page.reload(wait_until="domcontentloaded")
        expect(notes(page)).to_have_count(1, timeout=10000)
        assert errors == []
    finally:
        browser.close()
        playwright.stop()


def test_messages_without_a_connection_come_with_the_next_one(lane):
    """The same reminder again later is a message of its own."""
    from playwright.sync_api import expect

    server, remind = lane
    allowed = []

    def socket(ws):
        ws.connect_to_server() if allowed else ws.close()

    playwright, browser, page, _errors = open_page(
        server, lambda page: page.route_web_socket(lambda url: "/ws/chat" in url, socket))
    try:
        page.wait_for_function("() => !_chatRestoration && _newestSavedMessageId !== null")
        remind()
        remind(OTHER)
        remind()
        expect(notes(page)).to_have_count(0)
        allowed.append(True)
        expect(notes(page)).to_have_count(2, timeout=30000)
        expect(notes(page, OTHER)).to_have_count(1)
        page.reload(wait_until="domcontentloaded")
        expect(notes(page)).to_have_count(2, timeout=10000)
    finally:
        browser.close()
        playwright.stop()


def test_an_answered_email_approval_says_what_it_was(tmp_path, monkeypatch):
    from playwright.sync_api import expect
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page

    runtime = isolate(tmp_path, monkeypatch)
    from nullion.approvals import create_approval_request
    from nullion.runtime import deny_approval_request

    asked = create_approval_request(requested_by="telegram:4711", action="use_tool", resource="email_send",
                                    request_kind="tool", context={"tool_name": "email_send", "tool_arguments": {
                                        "to": ["ana@example.com"], "subject": "Gartentag", "body": "Hallo"}})
    runtime.store.add_approval_request(asked)
    deny_approval_request(runtime.store, asked.approval_id, actor="operator")
    with _UvicornThread(create_app(runtime, None, ToolRegistry()), _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.evaluate("openPanel('control'); showControlPane('decisions')")
            shown = page.locator("#decision-history-list")
            for words in ("ana@example.com", "Gartentag", "in Telegram"):
                expect(shown).to_contain_text(words, timeout=10000)
            expect(shown).not_to_contain_text("4711")
            expect(shown).not_to_contain_text("email_send")

            # A failure behind the page is told in plain words, without the file it was about.
            def refused(*_args, **_kwargs):
                open(tmp_path / "secret-folder" / "x").close()

            monkeypatch.setattr(type(runtime), "deny_approval_request", refused)
            runtime.store.add_approval_request(replace(asked, approval_id="second"))
            reply = httpx.post(server.base_url + "/api/reject/second", timeout=10)
            assert reply.status_code == 500 and "secret-folder" not in reply.text and "log" in reply.json()["error"]
            assert errors == []
        finally:
            browser.close()
            playwright.stop()
