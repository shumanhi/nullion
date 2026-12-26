"""A question, a pick from its menu, and the same question again: the last one is planned from its own words."""
from dataclasses import dataclass
from datetime import datetime
import json
import os
import re
from zoneinfo import ZoneInfo

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, turn_relationship_reply, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

SEARCH = "https://search.brave.com/search?q=schauen"


@pytest.mark.parametrize("question,menu,follow_up", [
    ("Welche Schauen gibt es heute Abend?", "Nur Bärenfeste", "Welche davon sind günstiger?"),
    ("今夜はどんな催しがありますか？", "熊の催しだけ", "もっと安いのは？")])
def test_the_same_question_after_a_pick_is_planned_without_the_earlier_answers(tmp_path, monkeypatch, question, menu, follow_up):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_BROWSER_SEARCH_ENGINES", "https://search.brave.com/search?q={searchTerms}")
    now = datetime.now(ZoneInfo("Europe/Paris"))
    day = str(now.date())
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", now))
    names = ["Schau Nord", "Schau Süd"]
    listing = "https://programm.test/heute"
    pages = {listing: f"Programm\n{now:%d %B %Y}\n" + "\n".join(f"{name} 19:00" for name in names), SEARCH: "Programm\nSchau Nord 19:00"}

    def read(invocation):
        urls = [row["url"] for row in invocation.arguments["pages"]]
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection",
            "documents": [{"url": url, "document_title": "Programm", "text": pages[url], "text_length": len(pages[url]), "truncated": False,
                           "atomic_text_capture": True, "capture_id": f"{invocation.invocation_id}{url}", "links": []} for url in urls],
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url} for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"), input_schema=page_read_batch_schema()), read)
    itemized = {"minimum": 1, "allow_alternative_items": True, "requested_subjects": [], "requested_details": [], "timing": [],
        "fields": [{"id": "day", "label": "Datum", "role": "required_for_inclusion", "request_excerpt": question, "event": "schedule",
                    "date_window": {"start": day, "end": day, "match": "schedule", "timezone": "Europe/Paris"}}]}
    turn = {"at": 0}
    seen = {}

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"

        def create(self, **options):
            at = turn["at"]
            if reply := turn_relationship_reply(options, "follow_up" if at == 4 else "separate"):
                return reply
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                return text(json.dumps({"capabilities": ["web"], "requested_tool_names": ["browser_read_pages"],
                                        "required_tool_names": ["browser_read_pages"], "evidence_policy": "fresh",
                                        "web_action": "live_research", "confidence": 1}))
            offered = {tool["name"] for tool in options.get("tools") or ()}
            if not offered:
                return text("[]")
            if "present_research_answer" in offered:
                if at in (2, 4):
                    return call("present_research_answer", {"headline": "Auswahl", "follow_up": None, "outcomes": [
                        {"id": "pick", "complete": True, "evidence": [{"page": "P1", "quote": "Schau Nord 19:00"}]}],
                        "answer": "Schau Nord beginnt um 19:00. [P1, P2]\n\nSie steht im Programm von heute. [P1]\n\nSonst nichts. [P2]"})
                return call("present_research_answer", {"headline": "Schauen", "follow_up": {"question": "Mehr?", "options": [menu, "Alle"]},
                    "items": [{"outcome": "shows", "name": name, "facts": [{"field": "day", "text": f"{name} 19:00", "page": "P1",
                                "quote": f"{name} 19:00", "start": f"{day}T19:00"}]} for name in names]})
            seen.setdefault(at, json.dumps([options.get("system"), options["messages"]], ensure_ascii=False))
            if "request_tool_scope" not in offered:
                return text("Schau Nord")
            wanted = {"id": "shows", "itemized": itemized} if at in (1, 3) else {"id": "pick"}
            return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                "initial_public_pages": [listing] if at in (1, 3) else [listing, SEARCH],
                "required_outcomes": [{"kind": "fact", "description": "Schauen", "answer_language": "Deutsch", **wanted}]})

    replies = {}
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        for at, message in enumerate((question, "1", question, follow_up), 1):
            turn["at"] = at
            replies[at] = client.post("/api/chat", json={"conversation_id": "web:operator:shows", "text": message}).json()["text"]
            print("REPLY", at, replies[at], "\n--")
    assert all(name in replies[1] for name in names) and menu in replies[1], replies[1]
    # The pick is read together with the answer it belongs to, and so is a real follow-up.
    assert menu in seen[2] and question in seen[2]
    assert "Schau Nord" in seen[4]
    # The same question again knows nothing of the earlier answers or the pick, and gets the same list.
    assert not any(word in seen[3] for word in (*names, menu, listing)), seen[3]
    assert replies[3] == replies[1]
    # A results page is no source, and the page behind the answer is linked once.
    assert re.findall(r"\]\(([^)]+)\)", replies[2]) == [listing], replies[2]
