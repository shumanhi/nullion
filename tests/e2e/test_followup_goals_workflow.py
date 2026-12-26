"""A follow-up is judged by what it asks. An earlier question's open goal counts only if the new plan names it again."""
from dataclasses import dataclass
from datetime import UTC, datetime
import json
import os

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, turn_relationship_reply, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")
LIST, OWN = "https://tables.test/liste", "https://tables.test/nord"
NAMES = ("Bistrot du Nord", "Table du Sud")


@pytest.mark.parametrize("asks", ["another", "the_same", "both"])
def test_only_what_the_follow_up_asks_is_required(tmp_path, monkeypatch, asks):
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
    pages = {LIST: "Tables\n" + "\n".join(f"{name}\nGrillades" for name in NAMES), OWN: f"{NAMES[0]}\nTerrasse chauffée\n12 rue Haute"}

    def read(invocation):
        urls = [row["url"] for row in invocation.arguments["pages"]]
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection",
            "documents": [{"url": url, "document_title": "Tables", "text": pages[url], "text_length": len(pages[url]), "truncated": False,
                           "atomic_text_capture": True, "links": [], "capture_id": url} for url in urls if url in pages],
            "pages": [{"status": "completed" if url in pages else "failed", "read_kind": "text", "page_url": url,
                       "requested_url": url} for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    # The address is asked for and not on the list, so the first answer leaves its goal open.
    tables = {"id": "tables", "kind": "fact", "description": "Tables", "itemized": {
        "minimum": 1, "allow_alternative_items": True, "answer": {"id": "why", "label": "Pourquoi", "presentation": "synthesis"},
        "timing": [], "fields": [{"id": "ou", "label": "Adresse", "role": "requested_fact"}], "requested_details": []}}
    terrace = {"id": "terrasse", "kind": "fact", "description": "La terrasse est-elle chauffée ?"}
    asked, seen = [], []

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"

        def create(self, **options):
            if reply := turn_relationship_reply(options, "follow_up", effect="continue"):
                return reply
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text(json.dumps({"evidence_policy": "mixed", "web_action": "live_research", "confidence": 1,
                    "requested_tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"]} if asked[1:]
                    else {"capabilities": [], "confidence": 1}))
            names = {tool["name"] for tool in options.get("tools") or ()}
            answers = [tool for tool in options.get("tools") or () if tool["name"] == "present_research_answer"]
            second = len(asked) > 1
            if answers:
                seen.append(json.dumps(answers[0]["input_schema"]))
                items = [{"outcome": "tables", "name": name, "links": [], "facts": [
                    {"field": "why", "text": "Grillades", "page": "P1", "quote": f"{name}\nGrillades", "status": "supported"}]} for name in NAMES]
                if not second:
                    return call("present_research_answer", {"items": items})
                if asks == "the_same":
                    return call("present_research_answer", {"items": [{"outcome": "tables", "name": NAMES[0], "links": [], "facts": [
                        {"field": "ou", "text": "12 rue Haute", "page": page, "quote": "12 rue Haute", "status": "supported"}]}
                        for page in ("P1", "P2")]})
                return text("La terrasse est chauffée.")
            if "request_tool_scope" in names:
                if second:
                    asked.append(json.dumps(options["messages"], ensure_ascii=False) + str(options.get("system")))
                goals = [tables] if not second or asks == "the_same" else [terrace] if asks == "another" else [tables, terrace]
                return call("request_tool_scope", {"capabilities": ["web"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_pages": [OWN if second else LIST], "required_outcomes": goals})
            return text("La terrasse est chauffée." if second else "[]")

    chat = "web:operator:goals"
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        for words in ("Où dîner ?", "Et la terrasse ?" if asks != "the_same" else "Et l'adresse ?"):
            asked.append(words)
            reply = client.post("/api/chat", json={"conversation_id": chat, "text": words}).json()["text"]
            for role, line in (("user", words), ("bot", reply)):
                client.post(f"/api/chat/history/{chat}/message", json={"role": role, "text": line})
    events = [row for row in runtime.store.list_recent_conversation_events(chat, event_type="conversation.chat_turn", limit=9)]
    first, last = ({row["id"]: row for result in event["tool_results"] if result["tool_name"] == "request_tool_scope"
                    for row in result["output"]["request_outcomes"]["outcomes"]} for event in (events[0], events[-1]))
    assert first["tables"]["required"] and first["tables"]["status"] != "verified"
    # The planner sees the open goal and its ID.
    assert '"tables"' in asked[2].replace("\\", "") and "repeat the ID" in asked[2], asked[2][-1500:]
    # It stays available, and it is required only if the follow-up asks for it.
    assert last["tables"]["required"] is (asks != "another"), last
    assert ("terrasse" in last) is (asks != "the_same") and all(row["required"] for name, row in last.items() if name != "tables")
    if asks == "another":
        assert "chauffée" in reply and not any(name in reply for name in NAMES), reply
    if asks == "the_same":
        assert "12 rue Haute" in reply, reply
