"""Events from two lists of one site each get the link to their own page, and the lists get none below the answer."""
from dataclasses import dataclass
from datetime import datetime
import os
import re
from zoneinfo import ZoneInfo

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("asked_for_source", [False, True])
def test_events_with_their_own_links_need_no_links_to_their_lists(tmp_path, monkeypatch, asked_for_source):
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
    day = str(now.date())
    names = ["Schau Nord", "Schau Süd"]
    texts = {f"https://programm.test/{at}": f"Programm\n{now:%d %B %Y}\n{name} 19:00" for at, name in enumerate(names)}
    documents = [{"url": url, "document_title": "Programm", "text": page, "text_length": len(page), "truncated": False,
                  "atomic_text_capture": True, "capture_id": url,
                  "links": [{"url": f"{url}/eigene", "text": name}]}
                 for (url, page), name in zip(texts.items(), names)]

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
    itemized = {"minimum": 1, "allow_alternative_items": True, "requested_subjects": [], "requested_details": [], "timing": [],
        "fields": [
        {"id": "day", "label": "Datum", "role": "required_for_inclusion", "request_excerpt": "heute", "event": "schedule",
         "date_window": {"start": day, "end": day, "match": "schedule", "timezone": "Europe/Paris"}},
        {"id": "page", "label": "Seite", "kind": "source_link", "role": "optional_if_available", "request_excerpt": "Links", "link_authority": "item_page"}]}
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
                items = [{"outcome": "shows", "name": name, "links": [{"link": f"P{at}-1", "field": "page"}], "facts": [
                    {"field": "day", "text": f"{name} 19:00", "page": f"P{at}", "quote": f"{name} 19:00", "start": f"{day}T19:00"}]} for at, name in enumerate(names, 1)]
                return call("present_research_answer", {"headline": "Schauen", "items": items, **({"outcome_updates": [
                    {"id": "source", "status": "verified", "evidence": [{"page": "P1"}]}]} if asked_for_source else {})})
            if "request_tool_scope" in offered:
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_pages": list(texts), "required_outcomes": [
                        {"id": "shows", "kind": "fact", "description": "Schauen", "answer_language": "Deutsch", "itemized": itemized},
                        *([{"id": "source", "kind": "source_link", "description": "Quelle"}] if asked_for_source else [])]})
            return text("[]")

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"conversation_id": "web:operator:shows", "text": "Welche Feiern gibt es heute, mit Links?"}).json()["text"]
    assert written and all(name in reply for name in names), reply
    links = [f"{url}/eigene" for url in texts] + (list(texts)[:1] if asked_for_source else [])
    assert re.findall(r"\]\((https?://[^)]+)\)", reply) == links, reply
    assert not any(line.strip() in texts for line in reply.splitlines()), reply
