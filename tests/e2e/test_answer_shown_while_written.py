"""The web chat shows the finished paragraphs of an answer while the ChatGPT connection still writes the rest."""
from datetime import UTC, datetime
import json
import os
import threading

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")
PAGE = "https://haus.test/zeiten"


@pytest.mark.parametrize(("refused", "reloaded"), [(False, False), (True, False), (False, True)])
def test_paragraphs_appear_first_and_the_finished_answer_replaces_them(tmp_path, monkeypatch, refused, reloaded):
    from playwright.sync_api import expect
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.agent_turn import reply as reply_step
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app
    from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page
    from tests.test_provider_stream_deadline import Response, adapter, stream_client
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://suche.test/finden?q={searchTerms}")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Read pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 5,
                               capability_tags=("web",), independent_batch=("pages", "independent_pages"),
                               input_schema=page_read_batch_schema()),
                      lambda call_: ToolResult(call_.invocation_id, call_.tool_name, "completed", {
                          "status": "completed", "result_kind": "browser_page_collection",
                          "pages": [{"status": "completed", "requested_url": PAGE, "page_url": PAGE, "read_kind": "text"}],
                          "documents": [{"url": PAGE, "text": "Sonntag 10-17 Uhr. Der Garten ist frei.", "links": []}]}))
    go_on, forms = threading.Event(), []
    # The writer could still ask for a page or a search, and doesn't.
    raw = json.dumps({"open_first": [], "search_first": [], "answer": "Sonntag 10-17 Uhr. [P1]\n\nDer Garten ist frei. [P1]", "outcomes": [
        {"id": "zeiten", "complete": True, "evidence": [{"page": "P1", "quote": "Sonntag 10-17 Uhr"}]}]})
    cut = raw.index("Garten")

    class Form(Response):
        def iter_text(self):
            events = [{"type": "response.output_item.added", "output_index": 0,
                       "item": {"type": "function_call", "call_id": "c", "name": "present_research_answer", "arguments": ""}},
                      {"type": "response.function_call_arguments.delta", "output_index": 0, "delta": raw[:cut]},
                      None,
                      {"type": "response.function_call_arguments.delta", "output_index": 0, "delta": raw[cut:]},
                      {"type": "response.output_item.done", "output_index": 0,
                       "item": {"type": "function_call", "call_id": "c", "name": "present_research_answer", "arguments": raw}},
                      {"type": "response.completed", "response": {"status": "completed"}}]
            for event in events:
                if event is None:
                    go_on.wait(20)
                else:
                    yield f"data: {json.dumps(event)}\n\n"

    class Model:
        def create(self, **kw):
            offered = {tool["name"]: list(tool["input_schema"]["properties"]) for tool in kw.get("tools") or ()}
            if "present_research_answer" in offered:
                forms.append(offered)
                stream_client(monkeypatch, Form, [])
                kw.pop("text_delta_callback", None)
                return adapter().create(**kw)
            if (reply := workflow_provider_reply(kw, completion=True)) is not None:
                return reply
            return call("request_tool_scope", {"capabilities": ["web"], "tool_names": ["browser_read_pages"],
                "required_tool_names": ["browser_read_pages"], "evidence_policy": "fresh", "named_site_search_pages": [PAGE],
                "initial_public_search": ["Haus Zeiten"],
                "required_outcomes": [{"id": "zeiten", "kind": "fact", "description": "Zeiten am Sonntag"}]})

    if refused:
        # The check turns down the first submission, after its beginning was on the screen.
        real, turned_down = reply_step._ResearchReply._apply, []
        monkeypatch.setattr(reply_step._ResearchReply, "_apply", lambda self, proposal: real(self, proposal)
                            if turned_down else turned_down.append(1) or False)
    app = create_app(runtime, AgentOrchestrator(model_client=Model()), registry)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.locator("#user-input").fill("Wann ist das Haus offen?")
            page.locator("#send-btn").click()
            bubble = page.locator("#messages .msg.bot .bubble")
            expect(bubble.filter(has_text="Sonntag 10-17 Uhr")).to_have_count(1, timeout=20000)
            # Still being written: the line says so, no page mark shows, and nothing is saved.
            expect(bubble.locator(".answer-preview-status")).to_contain_text("Writing your answer")
            assert "P1" not in bubble.last.inner_text() and "Garten" not in bubble.last.inner_text()
            assert not [e for e in runtime.store.list_conversation_events() if e.get("event_type") == "conversation.chat_turn"]
            if reloaded:
                # The unfinished text was never saved. The whole answer is, whether or not somebody watches.
                page.reload()
                expect(page.locator("#user-input")).to_be_visible()
                expect(bubble.filter(has_text="Sonntag 10-17 Uhr")).to_have_count(0)
                go_on.set()
                for _ in range(40):
                    if saved := [e for e in runtime.store.list_conversation_events() if e.get("event_type") == "conversation.chat_turn"]:
                        break
                    page.wait_for_timeout(250)
                assert "Garten ist frei" in saved[0]["assistant_reply"], saved
                return
            go_on.set()
            page.wait_for_function("() => _activeSendTurnIds.size === 0", timeout=20000)
            expect(bubble.filter(has_not_text="I’m Nullion")).to_have_count(1)  # One answer beside the welcome.
            expect(bubble.locator(".answer-preview-status")).to_have_count(0)
            text = bubble.last.inner_text()
            # Never both texts: a refused beginning is gone or stands once, inside the final message.
            assert text.count("Sonntag 10-17") <= 1 and (refused or "Garten ist frei" in text), text
            assert not errors, errors
        finally:
            go_on.set()
            browser.close()
            playwright.stop()
    turn, = [e for e in runtime.store.list_conversation_events() if e.get("event_type") == "conversation.chat_turn"]
    said = " ".join(turn["assistant_reply"].split())
    assert said.count("Sonntag 10-17") <= 1 and (refused or "Der Garten ist frei." in said), said
    assert list(forms[0]) == ["present_research_answer"], forms
