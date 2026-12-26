"""Chat answers about several items from one page. No request leaves the container."""
from dataclasses import dataclass
from datetime import UTC, datetime
import os

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, quoted_item, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

GUIDE = "https://guide.test/new"
BOOKS = {"光の庭": ("山田", "北館で本が消える。"), "Éclats": ("Dupont", "Une ville sans ombre."),
         "Night Port": ("Bell", "A harbour hides a door.")}


def test_books_from_one_section_keep_their_own_author_and_plot(tmp_path, monkeypatch):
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
    detail = "\n\n".join(f"{name} — {author}\n{plot}" for name, (author, plot) in BOOKS.items())
    guide = {"url": GUIDE, "document_title": "新刊案内", "text": "1\n" + detail, "atomic_text_capture": True, "links": [],
             "section_records": [{"title": "1", "detail": detail}, {"title": "2", "detail": "お知らせ"}]}

    def read(invocation):
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection", "documents": [guide],
            "pages": [{"status": "completed", "read_kind": "text", "page_url": GUIDE, "requested_url": GUIDE}]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    answers = []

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
            if "present_research_answer" not in {tool["name"] for tool in options["tools"]}:
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_pages": [GUIDE],
                    "required_outcomes": [{"id": "books", "kind": "fact", "description": "新刊", "itemized": {
                        "allow_alternative_items": True, "minimum": 3, "fields": [
                            {"id": "author", "label": "著者"}, {"id": "plot", "label": "内容"}]}}]})
            answers.append(options)
            return call("present_research_answer", {"items": [
                quoted_item(options, "books", name, author={"quote": f"{name} — {author}", "text": author}, plot=plot)
                for name, (author, plot) in BOOKS.items()]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        response = client.post("/api/chat", json={"conversation_id": "web:one-section", "text": "新刊を三冊教えてください。"})
    assert response.status_code == 200
    reply = response.json()["text"]
    assert len(answers) == 1, reply
    places = {name: reply.index(f"**{name}**") for name in BOOKS}
    order = sorted(places, key=places.get)
    for name, end in zip(order, [*(places[key] for key in order[1:]), len(reply)]):
        own = reply[places[name]:end]
        assert all(part.rstrip(".") in own for part in BOOKS[name]), reply
        assert not any(part in own for other in BOOKS if other != name for part in (row.rstrip(".") for row in BOOKS[other])), reply
