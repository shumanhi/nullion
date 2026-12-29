"""A calendar answer shows no trace of private source IDs in any chat app."""
import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime
import json
import os
import re
from types import SimpleNamespace

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")

EVENTS = [{"id": "a", "summary": "Reservation at Baazi", "start": "2026-12-21T18:30:00-05:00"},
          {"id": "b", "summary": "定例会議", "start": "2026-12-22T09:00:00-05:00"}]


def deliver(surface, reply, monkeypatch):
    """Send the finished reply through the app's own delivery code and return what goes on the wire."""
    wire = []
    if surface == "telegram":
        from tests.e2e.test_scheduled_report_completion import telegram_boundary

        deliveries, send = telegram_boundary(monkeypatch)
        assert send(SimpleNamespace(), "telegram", "2222", reply)
        wire.extend(row["text"] for row in deliveries)
    elif surface == "slack":
        from slack_sdk.web.async_client import AsyncWebClient
        from nullion.slack_app import send_slack_platform_delivery

        async def post(self, **kwargs):
            wire.append(kwargs["text"])
            return {"ok": True, "ts": "1"}

        monkeypatch.setattr(AsyncWebClient, "chat_postMessage", post)
        assert asyncio.run(send_slack_platform_delivery(bot_token="fixture", channel="C-fixture", text=reply))
    elif surface == "discord":
        import httpx
        from nullion.discord_app import send_discord_platform_delivery

        class Remote:
            def __init__(self, **kwargs): pass
            async def __aenter__(self): return self
            async def __aexit__(self, *args): pass
            async def post(self, url, **kwargs):
                wire.append(kwargs["json"]["content"])
                return SimpleNamespace(raise_for_status=lambda: None)

        monkeypatch.setattr(httpx, "AsyncClient", Remote)
        assert asyncio.run(send_discord_platform_delivery(bot_token="fixture", channel_id="2222", text=reply))
    else:
        wire.append(reply)
    return "\n".join(wire)


@pytest.mark.parametrize("surface", ["web", "telegram", "slack", "discord"])
def test_calendar_answer_has_no_empty_brackets(tmp_path, monkeypatch, surface):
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
    registry = ToolRegistry()
    registry.register(ToolSpec("calendar_list", "Calendar", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("calendar", "explicit_scope_only"), input_schema={"type": "object"}), lambda invocation: ToolResult(
            invocation.invocation_id, invocation.tool_name, "completed", {
                "results": EVENTS, "result_count": 2, "window_complete": True, "source_record_collections": [
                    {"path": ["results"], "identity_fields": ["id"], "cardinality": "many"}]}))
    cited = []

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
            if "Baazi" not in seen:
                return (call("calendar_list", {}) if "calendar_list" in names and "request_tool_scope-id" in seen else
                        call("request_tool_scope", {"capabilities": ["calendar"], "tool_names": ["calendar_list"],
                             "required_tool_names": ["calendar_list"], "source_user_requested": True,
                             "source_evidence": "予定", "connector_app_ids": ["google-calendar"], "required_outcomes": [
                                 {"id": "week", "kind": "fact", "description": "予定", "required": True}]}))
            refs = list(dict.fromkeys(re.findall(r"\bE[0-9a-f]{16}\b", seen)))[:3]
            first = refs[0]
            cited.append(refs)
            two, three, four = (", ".join(f"[[{(refs * 4)[n]}]]" for n in range(count)) for count in (2, 3, 4))
            answer = (f"- **18:30** — Reservation at Baazi. [{three}]\n- **9:00** — 定例会議. [{two}]\n\n"
                      f"Both remain this week. [{four}]\n\nBaazi ([[{first}]]) is first. {two}")
            if "present_research_answer" in names:
                return call("present_research_answer", {"answer": answer, "proofs": [{"outcomes": ["week"], "refs": refs}],
                    "next_steps": {"question": "次は？", "options": ["取り消す", "来週を見る"]}})
            return text(answer)

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"conversation_id": "web:operator:week", "text": "今週の予定は?"}).json()["text"]
    visible = deliver(surface, reply, monkeypatch)
    # A general answer ends with its menu too, and a number means one of these options.
    assert reply.endswith("次は？\n\n1. 取り消す\n2. 来週を見る") and "来週を見る" in visible and "⟦" not in visible, reply
    turn = runtime.store.list_recent_conversation_events("web:operator:week", event_type="conversation.chat_turn", limit=1)[-1]
    assert list(turn["numbered_choices"]) == ["取り消す", "来週を見る"], turn
    assert cited and "Baazi" in visible and "定例会議" in visible, visible
    assert "[" not in visible and "()" not in visible and not re.search(r"[,(]\s*[,)]|,\s*$", visible, re.M), visible


def test_an_answer_that_cites_too_much_still_arrives(tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec
    from nullion.web_app import create_app

    events = [{"id": f"e{day}", "summary": f"Baazi {day}", "start": f"2026-12-{day}T18:30:00-05:00"} for day in range(1, 29)]
    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("read", GLOBAL_PERMISSION_PRINCIPAL,
        BoundaryKind.ACCOUNT_ACCESS, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    registry = ToolRegistry()
    registry.register(ToolSpec("calendar_list", "Calendar", ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 3,
        capability_tags=("calendar", "explicit_scope_only"), input_schema={"type": "object"}), lambda invocation: ToolResult(
            invocation.invocation_id, invocation.tool_name, "completed", {
                "results": events, "result_count": len(events), "window_complete": True, "source_record_collections": [
                    {"path": ["results"], "identity_fields": ["id"], "cardinality": "many"}]}))
    cited = []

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
            if "Baazi" not in seen:
                return (call("calendar_list", {}) if "calendar_list" in names and "request_tool_scope-id" in seen else
                        call("request_tool_scope", {"capabilities": ["calendar"], "tool_names": ["calendar_list"],
                             "required_tool_names": ["calendar_list"], "source_user_requested": True,
                             "source_evidence": "予定", "connector_app_ids": ["google-calendar"], "required_outcomes": [
                                 {"id": "week", "kind": "fact", "description": "予定", "required": True}]}))
            refs = list(dict.fromkeys(re.findall(r"\bE[0-9a-f]{16}\b", seen)))
            cited.append(refs)
            return call("present_research_answer", {"answer": f"Baazi 18:30. [[{refs[0]}]]",
                "outcome_updates": [{"id": "week", "status": "verified", "evidence": [{"evidence_ref": ref} for ref in refs[:12]]}],
                "proofs": [{"outcomes": ["week"], "refs": refs[8:24]}]})

    with TestClient(create_app(runtime, AgentOrchestrator(model_client=Model()), registry)) as client:
        reply = client.post("/api/chat", json={"conversation_id": "web:operator:week", "text": "今週の予定は?"}).json()["text"]
    # 12 references and 16 more, 8 of them new. The answer is kept, whatever it cites.
    assert cited and len({*cited[0][:24]}) > 16, cited
    assert "Baazi 18:30" in reply, reply
    turn = runtime.store.list_recent_conversation_events("web:operator:week", event_type="conversation.chat_turn")[-1]
    assert turn["response_fulfilled"] is True and len(cited) == 1, turn
