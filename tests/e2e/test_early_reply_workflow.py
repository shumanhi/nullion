"""A longer answer of an ordinary chat appears in the web chat while the model still writes it, and the finished one replaces it."""
import os
import threading

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")
FIRST = "Ein Absatz über den Mond, der lang genug ist. " * 6
WHOLE = f"{FIRST.strip()}\n\nEin zweiter Absatz.\n\nDer Schluss."


@pytest.mark.parametrize("then", ["answer", "nothing told", "tool", "words and a tool"])
def test_the_first_paragraph_arrives_before_the_answer_is_finished(tmp_path, monkeypatch, then):
    from fastapi.testclient import TestClient
    from nullion import model_clients
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_WEB_CHAT_STREAMING_ENABLED", "true")
    seen, waited, shows = threading.Event(), [], then in {"answer", "words and a tool"}

    class Model:
        def create(self, **kw):
            if (reply := workflow_provider_reply(kw, completion=True)) is not None:
                return reply
            if not waited:
                tell = model_clients._tell_argument_reader
                tell("start")
                if then == "tool":
                    tell("feed", "request_tool_scope", "{")
                if then != "nothing told":
                    tell("feed", None, FIRST + "\n\nEin zwei")
                waited.append(seen.wait(5 if shows else .5))  # The rest is not written yet.
                if then == "words and a tool":
                    return call("request_tool_scope", {"capabilities": []})
            return text(WHOLE)

    previews, whole = [], ""
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), ToolRegistry())) as client:
        with client.websocket_connect("/ws/chat") as socket:
            socket.send_json({"type": "chat", "text": "Erzähl mir vom Mond.", "conversation_id": "web:mond", "turn_id": "t1"})
            while True:
                event = socket.receive_json()
                if event.get("type") == "preview":
                    previews.append(event["text"])
                    seen.set()
                elif event.get("type") == "chunk":
                    whole += event["text"]
                elif event.get("type") in {"done", "error"}:
                    break
    assert whole.strip() == WHOLE, (whole, event)
    assert waited == [shows]
    # A beginning that was not the answer is taken back, and nothing else is shown early afterwards.
    assert previews == ([FIRST.strip()] if shows else []) + ([""] if then == "words and a tool" else [])


def test_after_a_beginning_is_taken_back_the_newest_status_stands_there(tmp_path, monkeypatch):
    from playwright.sync_api import expect
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page

    class Model:
        def create(self, **kw):
            return text("Ja.")

    app = create_app(isolate(tmp_path, monkeypatch), AgentOrchestrator(model_client=Model()), ToolRegistry())
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.wait_for_function("() => _chatSaveEnabled")  # The page has loaded its chat and won't replace it any more.
            # The page's own handlers, in the order in which the server's messages call them.
            page.evaluate("""() => { setBotProgress('Schritt eins', 't1'); setBotPreview('Der Mond.', 't1');
                                     setBotProgress('Schritt zwei', 't1'); }""")
            bubble = page.locator("#messages .msg.bot .bubble").last
            expect(bubble).to_contain_text("Der Mond.")
            page.evaluate("() => setBotPreview('', 't1')")
            expect(bubble).to_contain_text("Schritt zwei")
            assert not {"Der Mond.", "Schritt eins"} & set(bubble.inner_text().splitlines()) and not errors
            expect(bubble.locator(".answer-preview-status")).to_have_count(0)
        finally:
            browser.close()
            playwright.stop()
