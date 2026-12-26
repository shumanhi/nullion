"""Compared details that only the items' own pages state are read there before the answer."""
from dataclasses import dataclass
from datetime import datetime
import os
import time

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, quoted_item, shown_pages, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

CHART = "https://laden.test/bestseller"
NAMES = ("プリンター一", "Drucker Zwei")


def test_the_compared_details_are_read_on_the_product_pages(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now().astimezone()))
    own = [f"https://laden.test/p/{at}" for at in range(2)]

    def page(url, title, words, links=()):
        return {"url": url, "document_title": title, "text": words, "atomic_text_capture": True, "links": list(links),
                "captured_at": time.time()}

    pages = {CHART: page(CHART, "Meistverkaufte Drucker", "Liste. " * 100 + "".join(
                f"\n#{at + 1}\n{name}\n{at + 4}9,99 €" for at, name in enumerate(NAMES)),
                [{"url": url, "text": name, "listing_content_link": True} for url, name in zip(own, NAMES)]),
             **{url: page(url, name, "Details. " * 60 + f"\n{name}\nTempo: {at + 7} Seiten je Minute")
                for at, (url, name) in enumerate(zip(own, NAMES))}}
    read_urls, requests, schemas = [], [], []

    def read(invocation):
        urls = [row["url"] for row in invocation.arguments["pages"]]
        read_urls.extend(urls)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [pages[url] for url in urls if url in pages],
            "pages": [{"status": "completed" if url in pages else "failed", "read_kind": "text", "page_url": url,
                       "requested_url": url} for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    itemized = {"allow_alternative_items": True, "timing": [],
                "answer": {"id": "price", "label": "Preis", "kind": "fact"},
                "fields": [{"id": "speed", "label": "Tempo", "kind": "fact", "role": "requested_fact"},
                           {"id": "page", "label": "Produkt", "kind": "source_link", "link_authority": "item_page",
                            "role": "optional_if_available"}]}

    @dataclass
    class Model:
        model: str = "compare"
        reasoning_effort: str = "medium"

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            if not options.get("tools"):
                return text("[]")
            requests.append(options)
            if len(requests) == 1:
                scope, = (tool for tool in options["tools"] if tool["name"] == "request_tool_scope")
                plan = scope["input_schema"]["properties"]["required_outcomes"]["items"]["properties"]["itemized"]
                schemas.append(plan["properties"]["fields"]["description"])
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_pages": [CHART], "required_outcomes": [
                        {"id": "printers", "kind": "fact", "description": "Drucker im Vergleich", "itemized": itemized}]})
            seen = "".join(shown_pages(options).values())
            tool, = [tool for tool in options["tools"] if tool["name"] == "present_research_answer"]
            return call(tool["name"], {"items": [quoted_item(options, "printers", name, price=f"{at + 4}9,99 €", **(
                {"speed": f"Tempo: {at + 7} Seiten je Minute"} if f"Tempo: {at + 7}" in seen else {}))
                for at, name in enumerate(NAMES)]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        answer = client.post("/api/chat", json={"conversation_id": "web:compare",
                             "text": "Vergleiche die zwei meistverkauften Drucker."}).json()["text"]
    assert "one general comparison field is not enough" in schemas[0] and "names what to compare" in schemas[0]
    assert set(own) <= set(read_urls), (read_urls, answer)
    assert all(f"{at + 7} Seiten je Minute" in answer for at in range(2)), answer
