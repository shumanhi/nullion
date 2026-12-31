"""In the web app a person replies to one message, and Nullion knows which one. Also what a message may link to. Only the model is a fixture."""
import json
import os
import re

import pytest

from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E only")


@pytest.fixture
def web(tmp_path, monkeypatch):
    from nullion import chat_store, web_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate
    from test_web_surface_contracts import _free_port, _UvicornThread

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setattr(chat_store, "_store", chat_store.ChatStore(tmp_path / "chat_history.db", key_path=tmp_path / "chat_history.key"))
    got = []

    class Model:
        def create(self, **kwargs):
            if (reply := workflow_provider_reply(kwargs, completion=True)) is not None:
                return reply
            got.append(json.dumps([kwargs.get("system"), kwargs["messages"]], ensure_ascii=False))
            content = next(m["content"] for m in reversed(kwargs["messages"]) if m["role"] == "user")
            words = content if isinstance(content, str) else " ".join(block.get("text", "") for block in content)
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": f"Antwort auf: {words.strip()[-40:]}"}]}

    app = web_app.create_app(runtime, orchestrator=AgentOrchestrator(model_client=Model()), registry=ToolRegistry())
    with _UvicornThread(app, _free_port()) as server:
        yield server.base_url, got


@pytest.mark.parametrize("transport", ["websocket", "http"])
def test_the_reply_button_quotes_the_message_and_the_model_gets_it(web, transport):
    from playwright.sync_api import expect, sync_playwright

    address, got = web
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(viewport={"width": 1100, "height": 800})
        if transport == "http":
            page.add_init_script("window.WebSocket = class { static OPEN = 1; static CONNECTING = 0; constructor() { throw new Error('Not here'); } };")
        page.goto(address)
        if transport == "websocket":
            expect(page.locator("#status-dot")).to_have_class("connected", timeout=10000)
        answers = page.locator(".msg.bot .bubble[data-turn-id]")
        for i, words in enumerate(("Welche Äpfel sind rot?", "青い花はどれ？", "Quel pain est chaud ?")):
            page.fill("#user-input", words)
            page.press("#user-input", "Enter")
            expect(answers.nth(i)).to_contain_text(words, timeout=20000)
        first = answers.nth(0)
        expect(first).to_have_attribute("data-message-id", re.compile(r"\d+"))
        first.hover()
        first.locator(".reply-btn").click()
        expect(page.locator("#reply-bar .reply-quote")).to_contain_text("Äpfel")
        expect(page.locator("#user-input")).to_be_focused()
        before = len(got)
        page.fill("#user-input", "Warum?")
        page.press("#user-input", "Enter")
        expect(page.locator("#reply-bar")).to_be_hidden()
        sent = page.locator(".msg.user .bubble", has_text="Warum?")
        expect(sent.locator(".reply-quote")).to_contain_text("Äpfel")
        expect(answers.nth(3)).to_contain_text("Warum?", timeout=20000)
        assert "Äpfel" in got[before] and "青い花" not in got[before] and "Quel pain" not in got[before]
        page.reload()
        expect(sent.locator(".reply-quote")).to_contain_text("Äpfel", timeout=20000)
        sent.locator(".reply-quote").click()
        expect(page.locator(".bubble.found")).to_contain_text("Äpfel")
        page.locator(".msg.user .bubble").first.hover()
        page.locator(".msg.user .bubble").first.locator(".reply-btn").click()
        expect(page.locator("#reply-bar .reply-quote")).to_have_text("Welche Äpfel sind rot?")
        page.keyboard.press("Escape")
        expect(page.locator("#reply-bar")).to_be_hidden()
        browser.close()


CONTACTS = ("Call [(212) 665-0009](tel:+12126650009) or [_write_ us](mailto:front_desk@example.com). "
            "[a](javascript:alert(1)) [b](data:text/html,x) [c](mailto:x@example.com?bcc=y@example.com) [d](sms:+12126650009) "
            "[e](tel:*21*5551234#) [f](mailto:x\"onclick=alert`1`@example.com)")


def test_a_phone_number_and_a_mail_address_are_links_and_nothing_else_is(web):
    from playwright.sync_api import sync_playwright

    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.goto(web[0])
        assert page.evaluate("""words => { const node = document.createElement('div'); node.innerHTML = renderMessageText(words);
            return [...node.querySelectorAll('*')].filter(n => n.attributes.length).map(n => [n.textContent, ...n.getAttributeNames(), n.getAttribute('href')]); }""", CONTACTS) == [
                ["(212) 665-0009", "href", "tel:+12126650009"], ["write us", "href", "mailto:front_desk@example.com"]]
        browser.close()
