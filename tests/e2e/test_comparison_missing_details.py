"""A comparison keeps a product whose page writes its name with marks, and names what no page gave."""
from dataclasses import dataclass
from datetime import datetime
import os
from zoneinfo import ZoneInfo

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("read_both", [True, False])
@pytest.mark.parametrize("language,note", [("English", "Not confirmed"), ("日本語", "確認できず")])
def test_a_comparison_shows_what_is_known_and_names_what_is_missing(tmp_path, monkeypatch, language, note, read_both):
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
    names = ["Kochtopf Duo Mini", "Dampfer Foodi 5 L"]
    texts = {"https://topf.test/mini": "Kochtopf® Duo™ Mini 3QT\nBreite 20 cm\nGewicht 3 kg",
             "https://dampfer.test/foodi": "Dampfer® Foodi® 5 L\nBreite 35 cm"}
    documents = [{"url": url, "document_title": page.split("\n")[0], "text": page, "text_length": len(page), "truncated": False,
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
    itemized = {"minimum": 2, "requested_subjects": [{"name": names[0], "evidence_name": "Duo Mini"}, {"name": names[1], "evidence_name": "Foodi"}],
                "timing": [], "requested_details": [], "fields": [
                    {"id": key, "label": label, "role": "required_detail", "request_excerpt": label} for key, label in (("width", "Breite"), ("weight", "Gewicht"))]}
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
                items = [
                    {"outcome": "pots", "name": "Kochtopf® Duo™ Mini 3QT", "links": [], "facts": [
                        {"field": "width", "text": "20 cm", "page": "P1", "quote": "Breite 20 cm"},
                        {"field": "weight", "text": "3 kg", "page": "P1", "quote": "Gewicht 3 kg"}]},
                    {"outcome": "pots", "name": "Dampfer® Foodi®", "links": [], "facts": [
                        {"field": "width", "text": "35 cm", "page": "P2", "quote": "Breite 35 cm"}]}]
                return call("present_research_answer", {"headline": "Töpfe", "captions": {"missing": note},
                                                        "items": items if read_both else items[:1]})
            if "request_tool_scope" in offered:
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_pages": list(texts), "required_outcomes": [
                        {"id": "pots", "kind": "fact", "description": "Töpfe", "answer_language": language, "itemized": itemized}]})
            return text("[]")

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"conversation_id": "web:operator:pots", "text": f"{names[0]} oder {names[1]}: Breite, Gewicht?"}).json()["text"]
    first, found, second = reply.partition(f"**{names[1]}**")
    assert found and names[0] in first and "20 cm" in first and "3 kg" in first and note not in first, reply
    assert f"**{note}:** " + ("Gewicht" if read_both else "Breite · Gewicht") in second and ("35 cm" in second) is read_both, reply
    assert reply.count(note) == 1 and written == [True], (reply, written)
