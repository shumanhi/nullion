"""An answer about a page of headlines sees all of its stories and links each one it names."""
from dataclasses import dataclass
from datetime import UTC, datetime
import os
import re

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, shown_pages, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("request_text,promo,story", [
    ("Whats latest on example?", "Watch our streaming shows", "Storm closes the northern airport number"),
    ("今日のニュースは?", "配信番組の一覧を見る", "北部の空港が嵐のため閉鎖された件"),
    ("¿Qué hay de nuevo?", "Mira nuestros programas", "La tormenta cierra el aeropuerto del norte"),
])
def test_headline_page_answer_names_stories_with_links(tmp_path, monkeypatch, request_text, promo, story):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    home = "https://news.test/"
    # Promotions fill the first lines. The stories follow in the middle of the page.
    labels = [f"{promo} {n}" for n in range(12)] + [f"{story} {n}\n{n} min" for n in range(30)] + [
        f"{promo} {n}" for n in range(12, 180)]
    links = [{"url": f"{home}p/{n}", "text": label, "listing_content_link": True, "listing_candidate": True}
             for n, label in enumerate(labels)]
    page_text = "\n".join(labels) + "\nTerms of use"
    document = {"url": home, "document_title": "News", "text": page_text, "text_length": len(page_text),
                "truncated": False, "atomic_text_capture": True, "listing_candidate_capture": True, "links": links,
                "capture_id": "home"}
    # The real reader describes its records, so the raw page is summarized for the model.
    records = [{"path": ["documents"], "identity_fields": ["capture_id"], "cardinality": "many",
                "context_fields": ["text", "links", "url"]}]

    def read(invocation):
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [document], "completed_pages": 1,
            "requested_pages": 1, "source_record_collections": records, "pages": [{"status": "completed", "read_kind": "text", "page_url": home,
                                             "requested_url": home}]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    requests, shown = [], {}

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
            requests.append(options)
            if len(requests) == 1:
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_pages": [home], "required_outcomes": [
                        {"id": "latest", "kind": "fact", "description": request_text, "required": True},
                        {"id": "page", "kind": "source_link", "description": home, "required": False}]})
            (page, seen), = shown_pages(options).items()
            shown.update({label: mark for mark, label in re.findall(rf"^({page}-\d+) (.+)$", seen, re.M)})
            marks = [next(mark for label, mark in shown.items() if label.startswith(f"{story} {n} ")) for n in (0, 1, 2)]
            return call("present_research_answer", {
                "answer": f"- [{story} 0]({marks[0]})\n- [{story} 1]({marks[1]})\n"
                          f"- {story} 2 [{marks[2]}, P9-1]\n- {promo} [P9]",
                "outcomes": [{"id": "latest", "complete": True, "evidence": [
                    {"page": page, "quote": f"{story} {n}"} for n in (0, 1, 2)]}]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        body = client.post("/api/chat", json={"conversation_id": "web:operator:headlines", "text": request_text}).json()
    reply = body["text"]
    assert len(requests) == 2, reply
    assert all(any(label.startswith(f"{story} {n} ") for label in shown) for n in range(30)), shown
    assert all(f"({home}p/{12 + n})" in reply for n in (0, 1, 2)), reply
    assert "()" not in reply and "(, " not in reply and ", )" not in reply and "[[E" not in reply and "P9" not in reply, reply
