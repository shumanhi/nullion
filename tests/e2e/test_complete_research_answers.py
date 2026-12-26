"""A list completes page dates, keeps unopened listing links and says what it left out."""
from dataclasses import dataclass
from datetime import datetime, timedelta
import os
import time
from zoneinfo import ZoneInfo

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, quoted_item, shown_pages, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

LISTING = "https://venue.test/events"
GUIDE = "https://guide.test/tips"
NAMES = ["月の劇", "Taller nocturno", "معرض الليل"]


def test_an_item_from_several_pages_has_its_links_on_one_line(tmp_path, monkeypatch):
    test_listed_events_reach_the_reply(tmp_path, monkeypatch, False, guide=True)


@pytest.mark.parametrize("asked", [True, False])
def test_listed_events_reach_the_reply(tmp_path, monkeypatch, asked, guide=False):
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
    # The last row has a day without a year, and nothing on the page settles it.
    old = today - timedelta(days=20)
    shown = f"{today:%b} {today.day}, {today.year}"
    whens = [f"{shown} 7:00 PM", f"{shown} 8:30 PM", f"{old:%b} {old.day} • 9 PM"]
    table = "催し\t時刻\n" + "".join(f"{name}\t{when}\n" for name, when in zip(NAMES, whens))
    document = {"url": LISTING, "document_title": "催しの案内", "text": "案内。" * 800, "table_text": table,
                "table_headers": [{"offset": 0, "columns": ["催し", "時刻"]}], "atomic_text_capture": True,
                "captured_at": time.time(),
                "links": [{"url": f"https://venue.test/e/{n}", "text": name, "listing_content_link": True}
                          for n, name in enumerate(NAMES)]}

    tips = {"url": GUIDE, "document_title": "おすすめ", "atomic_text_capture": True, "links": [], "captured_at": time.time(),
            "text": "案内。" * 200 + "".join(f"\n{name}は席が近い" for name in NAMES)}
    pages = {LISTING: document, GUIDE: tips} if guide else {LISTING: document}

    def read(invocation):
        urls = [page["url"] for page in invocation.arguments["pages"]]
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [pages[url] for url in urls if url in pages],
            "pages": [{"status": "completed" if url in pages else "failed", "read_kind": "text", "page_url": url,
                       "requested_url": url} for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    prompt = f"{LISTING} から今夜の催しを二つ、車椅子で入れるものを教えてください。"
    itemized = {"allow_alternative_items": True, "minimum": 2,
                "answer": {"id": "name", "label": "催し", "kind": "fact", "presentation": "item_identity"},
                "timing": [{"id": "when", "label": "開始時刻", "mode": "window", "event": "schedule",
                            "role": "required_for_inclusion", "precision": "time", "request_excerpt": "今夜",
                            "date_window": {"start": today.isoformat(), "end": today.isoformat(), "match": "schedule",
                                            "start_time": "17:00", "end_time": "23:59", "timezone": "Asia/Tokyo"}}],
                "fields": [{"id": "page", "label": "詳細", "kind": "source_link", "link_authority": "item_page",
                            "role": "optional_if_available"}],
                "requested_details": [{"quote": "車椅子で入れる", "field_id": "access"}] if asked else []}
    if guide:
        # The two pages come from the plan, not from an address in the question.
        prompt = prompt.removeprefix(f"{LISTING} から")
        itemized["fields"].insert(0, {"id": "why", "label": "理由", "kind": "fact", "role": "optional_if_available"})
    requests, planned = [], []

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
                scope = next(tool for tool in options["tools"] if tool["name"] == "request_tool_scope")
                plan = scope["input_schema"]["properties"]["required_outcomes"]["items"]["properties"]["itemized"]
                planned.append("requested_details" in plan["required"])
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    **({"initial_public_pages": list(pages)} if guide else {"initial_public_urls": [LISTING]}),
                    "required_outcomes": [{"id": "events", "kind": "fact", "description": "今夜の催し",
                                           "itemized": itemized}]})
            key, shown = next((key, page) for key, page in shown_pages(options).items() if LISTING in page)
            assert all(f"{key}-{number} {name}" in shown for number, name in enumerate(NAMES, 1)), shown
            starts = [{"start": f"{today}T19:00"}, {"start": f"{today}T20:30"}, {}]
            tool, = [tool for tool in options["tools"] if tool["name"] == "present_research_answer"]
            return call(tool["name"], {"items": [
                {**quoted_item(options, "events", name, when={"quote": when, "text": when, **start},
                               **({"why": f"{name}は席が近い"} if guide else {})),
                 "links": [{"link": f"{key}-{number}", "field": "page"}]}
                for number, (name, when, start) in enumerate(zip(NAMES, whens, starts), 1)]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": f"web:complete-{asked}", "text": prompt})
    assert response.status_code == 200
    answer = response.json()["text"]
    assert planned == [True]
    for name, clock, link in zip(NAMES[:2], ("7:00 PM", "8:30 PM"), ("e/0", "e/1")):
        assert name in answer and clock in answer, answer
        assert f"(https://venue.test/{link})" in answer and answer.count("I haven’t opened") == 1, answer
    if guide:
        for name in NAMES[:2]:
            item, = [part for part in answer.split("\n\n") if f"**{name}**" in part]
            *words, last = item.splitlines()
            assert f"{name}は席が近い" in item and "https://" not in "".join(words) and f"]({GUIDE})" in last, answer
    if asked:
        # The plan left out what the user asked for, so the reply names it as open.
        assert "車椅子で入れる" in answer, answer
    else:
        assert len(requests) == 2
        assert NAMES[2] not in answer and "Also found" not in answer, answer
