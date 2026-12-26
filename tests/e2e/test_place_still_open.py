"""A place that no page shows to be running stays in the list with a note, and costs no extra model call."""
from dataclasses import dataclass
from datetime import datetime
import json
import os
from zoneinfo import ZoneInfo

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("language,note", [("English", "Not confirmed to still be open"), ("日本語", "今も営業しているか確認できませんでした")])
def test_a_place_without_a_sign_of_life_gets_a_note(tmp_path, monkeypatch, language, note):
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
    home = "https://tables.test/liste"
    page = "Mesa Clara\nOpens Saturday 11:00 AM\n古い食堂\nA quiet room, one visitor wrote"
    document = {"url": home, "document_title": "Tables", "text": page, "text_length": len(page), "truncated": False,
                "atomic_text_capture": True, "links": [], "capture_id": "list"}

    def read(invocation):
        urls = [row["url"] for row in invocation.arguments["pages"]]
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [document] if home in urls else [],
            "pages": [{"status": "completed" if url == home else "failed", "read_kind": "text", "page_url": url,
                       "requested_url": url} for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    itemized = {"minimum": 2, "allow_alternative_items": True, "answer": {"id": "why", "label": "Why", "presentation": "synthesis"},
                "timing": [], "fields": [], "requested_details": []}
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
            names = {tool["name"] for tool in options.get("tools") or ()}
            if "present_research_answer" in names:
                form, = (tool for tool in options["tools"] if tool["name"] == "present_research_answer")
                written.append("maybe_closed" in json.dumps(form))
                return call("present_research_answer", {"headline": "Tables", "captions": {"maybe_closed": note}, "items": [
                    {"outcome": "tables", "name": "Mesa Clara", "links": [], "facts": [
                        {"field": "why", "text": "Opens Saturday", "page": "P1", "quote": "Opens Saturday 11:00 AM"}]},
                    {"outcome": "tables", "name": "古い食堂", "links": [], "maybe_closed": True, "facts": [
                        {"field": "why", "text": "A quiet room", "page": "P1", "quote": "A quiet room"}]}]})
            if "request_tool_scope" in names:
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_pages": [home], "required_outcomes": [
                        {"id": "tables", "kind": "fact", "description": "Tables", "answer_language": language, "itemized": itemized}]})
            return text("[]")

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"conversation_id": "web:operator:places", "text": "どこで食べる？"}).json()["text"]
    listed, found, named = reply.partition(note)
    assert found and "Mesa Clara" in listed and "古い食堂" in listed and reply.count(note) == 1, reply
    assert "古い食堂" in named and "Mesa Clara" not in named, reply
    assert written == [True], written
