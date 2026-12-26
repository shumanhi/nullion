"""A finished list reads an item's own page without a planning call, or stops. No request leaves the container."""
from dataclasses import dataclass
from datetime import UTC, datetime
import os

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, quoted_item, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

SITE = "https://films.test/"
FILMS = [("夜の川", "静かな旅の物語。"), ("Älv", "En stilla resa."), ("The Long Field", "A quiet journey.")]


@pytest.mark.parametrize("linked", [True, False])
def test_a_finished_list_opens_named_pages_itself_or_stops(tmp_path, monkeypatch, linked):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    own = {f"{SITE}{number}": name for number, (name, _) in enumerate(FILMS)}
    listing = {"url": SITE, "document_title": "一覧", "text": "\n".join(f"{name}\n{why}" for name, why in FILMS),
               "atomic_text_capture": True,
               "links": [{"text": name if linked else "More", "url": url} for url, name in own.items()]}
    reads, calls = [], []

    def page(url):
        if url == SITE:
            return listing
        return {"url": url, "document_title": own[url], "observed_title": own[url], "atomic_text_capture": True, "links": [],
                "text": f"{own[url]}\nReleased 4 December 2026"}

    def read(invocation):
        urls = [row["url"] for row in invocation.arguments["pages"]]
        reads.append(urls)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [page(url) for url in urls],
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url} for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)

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
            calls.append(options)
            if len(calls) == 1:
                return call("request_tool_scope", {"capabilities": ["web"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "required_outcomes": [{"id": "films", "kind": "fact", "description": "映画", "itemized": {
                        "allow_alternative_items": True, "minimum": 3,
                        "timing": [{"id": "day", "label": "公開日", "event": "release", "mode": "rank",
                                    "order_by_date": "newest_first"}],
                        "fields": [{"id": "why", "label": "見どころ"}]}}]})
            if len(calls) == 2:
                return call("browser_read_pages", {"pages": [{"url": SITE, "read_kind": "text"}]})
            if len(calls) == 3:
                return call("present_research_answer", {"items": [
                    quoted_item(options, "films", name, why=why) for name, why in FILMS]})
            return call("present_research_answer", {"items": []})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": f"web:{linked}", "text": "新しい映画を三つ教えてください。"})
    assert response.status_code == 200
    reply = response.json()["text"]
    assert all(name in reply and why.rstrip(".") in reply for name, why in FILMS), reply
    # Scope, listing and answer. A read of the items' own pages adds one rewrite and no planning call.
    assert len(calls) == (4 if linked else 3), (len(calls), reads, reply)
    assert reads[0] == [SITE] and len(reads) == (2 if linked else 1), reads
    assert set(sum(reads[1:], [])) <= set(own), reads
