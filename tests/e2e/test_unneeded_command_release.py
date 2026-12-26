"""A planned command is let go only when the plan's other look-ups proved the whole answer."""
from dataclasses import dataclass
from datetime import UTC, datetime
import json
import os
import re

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")
UNFINISHED = "couldn't complete the request"


def ask(tmp_path, monkeypatch, *, required, outcomes=("fact",), proofs=True, command=None, planned=None,
        source_tags=("account_read",)):
    """Run one real chat turn. The plan requires a command and the calendar holds the answer."""
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.ACCOUNT_ACCESS, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    registry, ran, answers = ToolRegistry(), [], []

    def register(name, tags, effect, handler):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, effect, False, 3, capability_tags=tags,
                                   input_schema={"type": "object"}), handler)

    def read(invocation):
        ran.append(invocation.tool_name)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", {
            "results": [{"id": "a", "summary": "Baazi", "start": "2026-12-21T18:30:00-05:00"}], "result_count": 1,
            "window_complete": True, "source_record_collections": [
                {"path": ["results"], "identity_fields": ["id"], "cardinality": "many"}]})

    def run(invocation):
        ran.append(invocation.tool_name)
        return ToolResult(invocation.invocation_id, invocation.tool_name, "failed", {"exit_code": 1}, "exit code 1")

    register("calendar_list", ("calendar", "explicit_scope_only", *source_tags), ToolSideEffectClass.READ, read)
    register("email_search", ("email", "explicit_scope_only"), ToolSideEffectClass.READ, read)
    register("terminal_exec", ("local_shell",), ToolSideEffectClass.DANGEROUS_EXEC, run)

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
            if not names:
                return text("[]")
            seen = json.dumps(options["messages"], ensure_ascii=False)
            if "request_tool_scope-id" not in seen:
                return call("request_tool_scope", {"capabilities": ["calendar", "email", "local_shell"],
                    "tool_names": planned or ["calendar_list", *required], "required_tool_names": list(required),
                    "required_outcomes": [{"id": f"o{n}", "kind": kind, "description": "予定", "required": True}
                                          for n, kind in enumerate(outcomes)]})
            if command and "terminal_exec" not in ran and "terminal_exec" in names:
                return call("terminal_exec", {"command": "true"})
            if "Baazi" not in seen and "calendar_list" in names:
                return call("calendar_list", {})
            answers.append(names)
            refs = list(dict.fromkeys(re.findall(r"\bE[0-9a-f]{16}\b", seen)))[:3]
            if "present_research_answer" in names:
                return call("present_research_answer", {"answer": f"Baazi 18:30 [[{refs[0]}]]" if refs and proofs else "Baazi 18:30",
                    **({"proofs": [{"outcomes": ["o0"], "refs": refs}]} if refs and proofs else {"outcome_updates": []})})
            return text("Baazi 18:30")

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"conversation_id": "web:operator:week", "text": "今週の予定は?"}).json()["text"]
    turn = runtime.store.list_recent_conversation_events("web:operator:week", event_type="conversation.chat_turn")[-1]
    scope = [row["output"] for row in turn["tool_results"] if row["tool_name"] == "request_tool_scope"][-1]
    return reply, turn, scope, ran, answers


def test_a_proven_answer_does_not_wait_for_an_unused_command(tmp_path, monkeypatch):
    reply, turn, scope, ran, answers = ask(tmp_path, monkeypatch, required=["terminal_exec"])
    assert "Baazi 18:30" in reply and UNFINISHED not in reply, reply
    assert turn["response_fulfilled"] is True and "terminal_exec" not in ran
    assert scope["required_tool_names"] == [] and scope["released_required_tools"] == {
        "terminal_exec": "answered_by_planned_reads"}
    assert len(answers) == 1  # The proven answer isn't written a second time.


@pytest.mark.parametrize("case", ["no proof", "command failed", "other look-up missing", "an action is open", "proof from outside the plan",
                                  "a calculation", "proof from a local source"])
def test_anything_less_than_a_proven_answer_stays_marked(tmp_path, monkeypatch, case):
    options = {
        "no proof": {"required": ["terminal_exec"], "proofs": False},
        "command failed": {"required": ["terminal_exec"], "command": True},
        "other look-up missing": {"required": ["terminal_exec", "email_search"]},
        "an action is open": {"required": ["terminal_exec"], "outcomes": ("fact", "action")},
        "proof from outside the plan": {"required": ["terminal_exec"], "planned": ["terminal_exec", "email_search"]},
        "a calculation": {"required": ["terminal_exec"], "outcomes": ("computation",)},
        "proof from a local source": {"required": ["terminal_exec"], "source_tags": ()},
    }[case]
    reply, turn, scope, ran, _ = ask(tmp_path, monkeypatch, **options)
    assert turn["response_fulfilled"] is False, (reply, ran)
    if case != "other look-up missing":
        assert "released_required_tools" not in scope
