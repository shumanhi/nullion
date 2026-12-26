"""A slow second round never keeps the user waiting. No request leaves the container."""
from dataclasses import dataclass
from datetime import UTC, datetime
import os
import threading
import time

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, quoted_item, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

SHOP = "https://shop.test/list"
FOUND = "屋外の部品に向いています。"
ROWS = [("樹脂 白", "$25.99", "https://shop.test/a", "食品容器向け"), ("Éco noir", "$25.99", "https://shop.test/b", "Pour charnières"),
        ("Plain Roll", "$27.06", "https://shop.test/c", "Made for brackets")]
OWN = ROWS[0][2]


@pytest.mark.parametrize("missing", ["found", "unconfirmed", "partial", "none"])
def test_a_full_answer_is_sent_without_waiting_for_more(tmp_path, monkeypatch, missing):
    from fastapi.testclient import TestClient
    from nullion import research_budget
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import (ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec,
                               register_search_plugin)
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setattr(research_budget, "SECOND_ROUND_SECONDS", 30. if missing == "found" else 3.)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    body = "\n".join(f"{name}\n{price}\n{use}\nAdd to cart" for name, price, _, use in ROWS)
    links = [link for name, price, url, _ in ROWS for link in ({"text": name, "url": url}, {"text": price, "url": url})]
    shop = {"url": SHOP, "document_title": "一覧", "text": body, "atomic_text_capture": True, "links": links}

    guide = {"url": OWN, "document_title": ROWS[0][0], "observed_title": ROWS[0][0], "text": f"{ROWS[0][0]}\n{FOUND}",
             "atomic_text_capture": True, "links": []}
    answers, opened_again = [], []

    def read(invocation):
        url = invocation.arguments["pages"][0]["url"]
        if answers:
            opened_again.append(url)
        shown = {SHOP: shop, OWN: guide}[url]
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [shown],
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url}]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    monkeypatch.setattr("nullion.providers.resolve_plugin_provider_kwargs", lambda **_: {"web_searcher": lambda *_: []})
    register_search_plugin(registry, web_searcher=lambda query, limit: [])
    later, opened, released = [], [], threading.Event()

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            if not options.get("tools"):
                return text("[]")
            if answers and missing == "found":
                later.append(options)
                if not opened_again:
                    return call("present_research_answer", {"items": [], "destination_checks": [
                        {"outcome": "rolls", "url": OWN}]})
                item = quoted_item(options, "rolls", ROWS[0][0], fit=FOUND)
                return call("present_research_answer", {"items": [{**item, "retained_item": 1}]})
            if answers:
                # Improving the answer takes far longer than the round may last.
                later.append(options)
                released.wait(60)
                return text("[]")
            if not opened:
                opened.append(None)
                return call("request_tool_scope", {"capabilities": ["web"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages", "web_search"], "required_tool_names": ["browser_read_pages"],
                    "required_outcomes": [{"id": "rolls", "kind": "fact", "description": "樹脂", "itemized": {
                        "allow_alternative_items": True, "minimum": 3, "fields": [
                            {"id": "price", "label": "価格"}, {"id": "fit", "label": "用途"}]}}]})
            if len(opened) == 1:
                opened.append(SHOP)
                return call("browser_read_pages", {"pages": [{"url": SHOP, "read_kind": "text"}]})
            answers.append(time.monotonic())
            status = "partial" if missing == "partial" else "supported"
            items = [quoted_item(options, "rolls", name, price=f"{name}\n{price}", fit={"quote": use, "status": status})
                     for name, price, _, use in ROWS]
            for item, (_, price, *_rest) in zip(items, ROWS):
                item["facts"][0]["text"] = price
                if missing in ("found", "unconfirmed"):
                    item["facts"][1]["quote"] = "not on this page"
            return call("present_research_answer", {"items": items})

    try:
        with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
            response = client.post("/api/chat", json={"conversation_id": f"web:{missing}", "text": "樹脂を三つ教えてください。"})
            waited = time.monotonic() - answers[0]
    finally:
        released.set()
    assert response.status_code == 200
    reply = response.json()["text"]
    assert all(name in reply for name, *_ in ROWS), reply
    assert reply.count("$25.99") == 2 and "$27.06" in reply, reply
    assert len(answers) == 1 and waited < 15, (waited, reply)
    assert bool(later) is (missing in ("found", "unconfirmed")), reply
    # The one extra round opens the page it planned to, and shows what that page says.
    assert (FOUND in reply) is (missing == "found"), (opened_again, reply)
    assert opened_again == ([OWN] if missing == "found" else []), (opened_again, reply)
    marks = {"found": "**Not confirmed:** 用途", "unconfirmed": "**Details not confirmed:** 用途",
             "partial": "(I couldn’t confirm this on the page)"}
    assert {case for case, mark in marks.items() if mark in reply} == {missing} - {"none"}, reply
