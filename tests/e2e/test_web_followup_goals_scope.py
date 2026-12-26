"""A follow-up that refines a finished web question starts with the main model, not with a separate scope call."""
from dataclasses import dataclass, field
from datetime import UTC, datetime
import json
import os

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("relation, finished, scope_calls", [
    ("background_follow_up", True, 0), ("revise", True, 0), ("revise", False, 1),
], ids=["related", "refined", "refined-unfinished"])
def test_refined_web_question_reaches_the_main_model_without_a_scope_call(
        tmp_path, monkeypatch, relation, finished, scope_calls):
    from fastapi.testclient import TestClient
    from nullion import chat_operator
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.connections import workspace_id_for_principal
    from nullion.conversation_runtime import ConversationTurnDisposition
    from nullion.plugins.browser_plugin.browser_reads import page_read_batch_schema
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    now = datetime.now(UTC)
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.OUTBOUND_NETWORK, PolicyMode.ALLOW, "*", "fixture", now))
    conversation, old, new = "web:operator:refined", "https://tables.test/midi", "https://tables.test/soir"
    name, dish = "Bistrot du Nord", "Grillades au feu de bois"
    page = f"{name}\n{dish}"
    reads = []

    def read(invocation):
        urls = [row["url"] for row in invocation.arguments["pages"]]
        reads.extend(urls)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "result_kind": "browser_page_collection",
            "documents": [{"url": url, "document_title": "Tables", "text": page, "text_length": len(page),
                           "truncated": False, "atomic_text_capture": True, "links": [], "capture_id": url} for url in urls],
            "pages": [{"status": "completed", "read_kind": "text", "page_url": url, "requested_url": url} for url in urls]})

    registry = ToolRegistry()
    registry.register(ToolSpec("browser_read_pages", "Pages", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("web",), independent_batch=("pages", "independent_pages"),
        input_schema=page_read_batch_schema()), read)
    itemized = {"minimum": 1, "allow_alternative_items": True,
                "answer": {"id": "why", "label": "Pourquoi", "presentation": "synthesis"},
                "timing": [], "fields": [], "requested_details": []}

    @dataclass
    class Model:
        model: str = "saved"
        reasoning_effort: str = "medium"
        scope_calls: int = 0
        first_messages: list = field(default_factory=list)

        def create(self, **options):
            if reply := workflow_provider_reply(options, completion=True):
                return reply
            if is_tool_scope_request(options):
                self.scope_calls += 1
                return text('{"capabilities":[],"confidence":1}')
            names = {tool["name"] for tool in options.get("tools") or ()}
            if "present_research_answer" in names:
                return call("present_research_answer", {"items": [{"outcome": "tables", "name": name,
                    "links": [{"link": "P1"}], "facts": [{"field": "why", "text": dish, "page": "P1",
                                                          "quote": dish, "status": "supported"}]}]})
            if "request_tool_scope" in names:
                self.first_messages.append(json.dumps(options["messages"], ensure_ascii=False))
                return call("request_tool_scope", {"capabilities": ["browser"], "evidence_policy": "fresh",
                    "tool_names": ["browser_read_pages"], "required_tool_names": ["browser_read_pages"],
                    "initial_public_pages": [new], "required_outcomes": [
                        {"id": "tables", "kind": "fact", "description": "Tables", "itemized": itemized}]})
            return text("[]")

    model = Model()
    parent = runtime.process_conversation_message(conversation_id=conversation, chat_id=conversation,
        user_message="Où déjeuner ?", turn_id="lunch").turn
    runtime.store.add_conversation_event({
        "event_type": "conversation.chat_turn", "conversation_id": conversation, "turn_id": parent.turn_id,
        "workspace_id": workspace_id_for_principal(conversation), "created_at": now.isoformat(),
        "user_message": parent.user_message, "assistant_reply": name, "response_fulfilled": finished,
        "tool_results": [{"invocation_id": "lunch-read", "tool_name": "browser_read_pages", "status": "completed",
            "output": {"result_kind": "browser_page_collection",
                       "pages": [{"status": "completed", "read_kind": "text", "page_url": old}],
                       "documents": [{"url": old, "text": page}]}}],
    })
    decision = TurnDispatchDecision(TurnDispatchPolicy.WAIT_FOR_ACTIVE, (parent.turn_id,),
        ConversationTurnDisposition(relation), "model_structured_" + relation)
    render = chat_operator._render_chat_turn
    monkeypatch.setattr(chat_operator, "_render_chat_turn",
                        lambda *args, **kwargs: render(*args, **{**kwargs, "turn_dispatch_decision": decision}))
    with TestClient(create_app(runtime, AgentOrchestrator(model_client=model), registry)) as client:
        reply = client.post("/api/chat", json={"conversation_id": conversation, "text": "Et le soir ?"}).json()["text"]

    assert model.scope_calls == scope_calls
    # The lunch page is offered as a reference. It does not replace reading the page for tonight.
    assert old in model.first_messages[0]
    assert name in reply and dish in reply and new in reply, reply
    assert reads == [new]
