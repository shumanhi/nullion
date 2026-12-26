"""On a holiday, the hours of a list are shown as an open question, not as "open today"."""
from dataclasses import dataclass
from datetime import datetime
import json
import os
from zoneinfo import ZoneInfo

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("special,named", [("Jour férié", False), ("Jour férié", True), (None, False)])
def test_usual_hours_never_open_a_place_on_a_holiday(tmp_path, monkeypatch, special, named):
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
    home, name = "https://tables.test/liste", "Bistrot du Nord"
    hours = f"{now:%B} {now.day}, {now.year}: 12:00 PM - 10:00 PM" if named else "Open until 10:00 PM"
    page = f"{name}\nGrillades\n{hours}"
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
    day = now.date().isoformat()
    window = {"start": day, "end": day, "match": "opening_hours", **({"special_day": special} if special else {})}
    itemized = {"minimum": 1, "allow_alternative_items": True,
                "answer": {"id": "why", "label": "Pourquoi", "presentation": "synthesis"},
                "timing": [{"id": "ouvert", "label": "Ouvert", "mode": "window", "event": "other", "precision": "day",
                            "role": "required_for_inclusion", "date_window": window}],
                "fields": [], "requested_details": []}

    asked = []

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
                return call("present_research_answer", {"items": [{"outcome": "tables", "name": name, "links": [{"link": "P1"}], "facts": [
                    {"field": "why", "text": "Grillades", "page": "P1", "quote": "Grillades", "status": "supported"},
                    {"field": "ouvert", "text": f"Oui, ouvert ({hours})", "page": "P1", "quote": hours, "status": "supported"}]}]})
            if "request_tool_scope" in names:
                # The planner is asked about a holiday for every period. Left optional, it was forgotten on Christmas.
                scope, = (tool for tool in options["tools"] if tool["name"] == "request_tool_scope")
                asked.append(json.dumps(scope).count('"required": ["start", "end", "special_day"]'))
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_pages": [home], "required_outcomes": [
                        {"id": "tables", "kind": "fact", "description": "Tables", "itemized": itemized}]})
            return text("[]")

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        body = client.post("/api/chat", json={"conversation_id": "web:operator:holiday", "text": "Où dîner aujourd'hui ?"}).json()
    reply = body["text"]
    unsure = bool(special) and not named
    assert name in reply and hours in reply, reply
    assert ("Oui, ouvert" in reply) != unsure and (f"(Not confirmed: {special})" in reply) == unsure, reply
    assert asked and all(asked), asked
