"""Opening hours are not confirmed when the page names the requested day elsewhere."""
from dataclasses import dataclass
from datetime import datetime, timedelta
import os
import time
from zoneinfo import ZoneInfo

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, quoted_item, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

PAGE = "https://museum.test/visit"
NAME = "市立美術館"
HOURS = "Monday - Sunday 9 AM - 5 PM"


@pytest.mark.parametrize("closed", [True, False])
def test_a_dated_notice_reaches_the_reply(tmp_path, monkeypatch, closed):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    zone = ZoneInfo("Asia/Tokyo")
    now = datetime.now(zone)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", now))
    today = now.date()
    day = today + timedelta(days=3 if closed else 5)
    notice = f"{today + timedelta(days=3):%B} {(today + timedelta(days=3)).day} 休館"
    document = {"url": PAGE, "document_title": NAME, "primary_heading": NAME, "atomic_text_capture": True, "links": [],
                "text": f"{NAME}\n{HOURS}\n{notice}\n", "captured_at": time.time()}

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [document] if PAGE in urls else [],
            "pages": [{"status": "completed" if url == PAGE else "failed", "read_kind": "text", "page_url": url,
                       "requested_url": url} for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    prompt = f"{PAGE} の美術館は{day.month}月{day.day}日に開いていますか。"
    itemized = {"allow_alternative_items": True, "minimum": 1,
                "answer": {"id": "name", "label": "施設", "kind": "fact", "presentation": "item_identity"},
                "timing": [{"id": "when", "label": "開館時間", "mode": "window", "event": "other",
                            "role": "required_for_inclusion", "precision": "day", "request_excerpt": f"{day.month}月{day.day}日",
                            "date_window": {"start": day.isoformat(), "end": day.isoformat(), "match": "opening_hours"}}],
                "fields": [], "requested_details": []}
    requests = []

    @dataclass
    class Model:
        model: str = "complete"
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
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_urls": [PAGE],
                    "required_outcomes": [{"id": "visit", "kind": "fact", "description": "開館時間",
                                           "itemized": itemized}]})
            answers = [tool for tool in options["tools"] if tool["name"] == "present_research_answer"]
            if not answers:
                return call("browser_read_pages", {"pages": [{"url": PAGE, "read_kind": "text"}]})
            return call("present_research_answer", {"items": [quoted_item(options, "visit", NAME, when=HOURS)]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": f"web:hours-{closed}", "text": prompt})
    assert response.status_code == 200
    answer = response.json()["text"]
    # The scope, the read and the answer. A notice does not start another lookup.
    assert len(requests) == 3
    assert HOURS in answer and (notice in answer) == closed, answer
    assert (f"**開館時間:** {HOURS} · {notice} (I couldn’t confirm this on the page)" in answer) == closed, answer
