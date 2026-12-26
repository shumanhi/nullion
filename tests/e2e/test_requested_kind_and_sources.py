"""A reply leaves out another kind of item, keeps an unstated one and names a service that gave nothing."""
from dataclasses import dataclass
from datetime import UTC, datetime
import os
import time

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, quoted_item, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

LISTING = "https://guide.test/new"
# Name, stated kind, service. The last row states no kind.
ROWS = [("光の庭", "長編映画", "北館"), ("海の声", "連続ドラマ", "北館"), ("Éclats", "", "北館")]


@pytest.mark.parametrize("second", ["南館", "北館"])
def test_the_reply_respects_the_named_kind_and_services(tmp_path, monkeypatch, second):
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
    services = [service for _, _, service in ROWS[:2]] + [second]
    table = "作品\t種類\t視聴\n" + "".join(
        f"{name}\t{kind}\t{service}\n" for (name, kind, _), service in zip(ROWS, services))
    document = {"url": LISTING, "document_title": "新作案内", "text": "案内。" * 800, "table_text": table,
                "table_headers": [{"offset": 0, "columns": ["作品", "種類", "視聴"]}], "atomic_text_capture": True,
                "captured_at": time.time(), "links": []}

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [document] if LISTING in urls else [],
            "pages": [{"status": "completed" if url == LISTING else "failed", "read_kind": "text", "page_url": url,
                       "requested_url": url} for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    itemized = {"allow_alternative_items": True, "minimum": 2, "timing": [],
                "answer": {"id": "name", "label": "作品", "kind": "fact", "presentation": "item_identity"},
                "fields": [{"id": "service", "label": "視聴", "role": "requested_fact", "request_excerpt": "北館か南館"}],
                "requested_details": [], "requested_kind": [{"quote": "映画", "label": "長編映画"}],
                "named_sources": [{"quote": "北館", "name": "北館"}, {"quote": "南館", "name": "南館"}]}
    requests, planned = [], []

    @dataclass
    class Model:
        model: str = "kinds"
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
                scope = next(tool for tool in options["tools"] if tool["name"] == "request_tool_scope")
                plan = scope["input_schema"]["properties"]["required_outcomes"]["items"]["properties"]["itemized"]
                planned.append({"requested_kind", "named_sources"} <= set(plan["required"]))
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "required_outcomes": [{"id": "films", "kind": "fact", "description": "映画", "itemized": itemized}]})
            if len(requests) == 2:
                return call("browser_read_pages", {"pages": [{"url": LISTING, "read_kind": "text"}],
                                                   "independent_pages": True})
            tool, = [tool for tool in options["tools"] if tool["name"] == "present_research_answer"]
            items = []
            for (name, kind, _), service in zip(ROWS, services):
                row = f"{name}\t{kind}\t{service}"
                facts = {"requested_kind": {"quote": row, "text": kind,
                                            "status": "supported" if kind == "長編映画" else "contradicted"}} if kind else {}
                items.append(quoted_item(options, "films", name, service={"quote": row, "text": service}, **facts))
            return call(tool["name"], {"items": items})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": f"web:kinds-{second}", "text":
            f"{LISTING} から北館か南館で見られる映画を二つ教えてください。"})
    assert response.status_code == 200
    answer = response.json()["text"]
    assert planned == [True] and len(requests) == 3, (planned, len(requests))
    assert "光の庭" in answer and "Éclats" in answer and "海の声" not in answer, answer
    # The kind is Nullion's own check, so a row that states none stays without being called open.
    assert "Not confirmed" not in answer and "長編映画" not in answer, answer
    assert ("I found no picks from:** 南館" in answer) is (second == "北館"), answer
