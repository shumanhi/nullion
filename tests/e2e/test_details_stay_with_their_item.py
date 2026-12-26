"""The answer in the chat takes no detail from another item's row and no date from the heading of the next day."""
from dataclasses import dataclass
from datetime import datetime
import os
from zoneinfo import ZoneInfo

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


def test_each_item_keeps_its_own_detail_and_its_own_day(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    now = datetime.now(ZoneInfo("Europe/Paris"))
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", now))
    names = ["Schau Nord", "Schau Süd"]
    texts = {"https://programm.test/": "Programm\n25 December 2026\nSchau Nord 19:00\n26 December 2026\nSchau Süd 20:00\n"
                                       "Orte\nSchau Nord, Birkenweg 1\nSchau Süd, Eichenweg 9"}
    documents = [{"url": url, "document_title": "Programm", "text": page, "text_length": len(page), "truncated": False,
                  "atomic_text_capture": True, "links": [], "capture_id": url} for url, page in texts.items()]

    def read(invocation):
        urls = [row["url"] for row in invocation.arguments["pages"]]
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [row for row in documents if row["url"] in urls],
            "pages": [{"status": "completed" if url in texts else "failed", "read_kind": "text", "page_url": url,
                       "requested_url": url} for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    itemized = {"minimum": 1, "requested_subjects": [], "requested_details": [], "timing": [], "fields": [
        {"id": "day", "label": "Datum", "role": "required_detail", "request_excerpt": "Datum", "order_by_date": "earliest_first"},
        {"id": "place", "label": "Ort", "role": "required_detail", "request_excerpt": "Ort"}]}
    written = []

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text('{"capabilities":[],"confidence":1}')
            offered = {tool["name"] for tool in options.get("tools") or ()}
            if "present_research_answer" in offered:
                written.append(True)
                # Both facts of the first show belong to the second one.
                items = [{"outcome": "shows", "name": name, "links": [], "facts": [
                    {"field": "day", "text": quote, "page": "P1", "quote": quote, "start": "2026-12-26"},
                    {"field": "place", "text": "Eichenweg 9", "page": "P1", "quote": "Schau Süd, Eichenweg 9"}]}
                    for name, quote in zip(names, ("Schau Nord 19:00", "Schau Süd 20:00"))]
                return call("present_research_answer", {"headline": "Schauen", "items": items})
            if "request_tool_scope" in offered:
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_pages": list(texts), "required_outcomes": [
                        {"id": "shows", "kind": "fact", "description": "Schauen", "answer_language": "Deutsch", "itemized": itemized}]})
            return text("[]")

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"conversation_id": "web:operator:shows", "text": "Welche Schauen gibt es, mit Datum und Ort?"}).json()["text"]
    print(reply)
    first, found, second = reply.partition(names[1])
    assert found and names[0] in first and "Eichenweg" not in first and "26" not in first, reply
    assert "Eichenweg 9" in second and "26" in second, reply
    assert written, reply
