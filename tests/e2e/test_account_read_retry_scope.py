"""A public follow-up must not fall back to a connected inbox."""
import asyncio
import json
import os
import time
from types import SimpleNamespace

import pytest

from tests.e2e.test_scheduled_report_completion import setup_runtime, text_response, tool_response
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply


pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker API and SQLite E2E")


@pytest.mark.parametrize("follow_up", ["¿Hay mesa en Casa Azul?", "青い家に空席はありますか？"])
def test_public_follow_up_keeps_account_source_out_of_recovery(tmp_path, monkeypatch, follow_up):
    from nullion import turn_context_policy
    from nullion.config import load_settings
    from nullion.telegram_app import ChatOperatorService
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry, ToolResult, ToolRiskLevel, ToolSideEffectClass, ToolSpec

    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "0")
    monkeypatch.setenv("NULLION_TASK_PLANNER_FEED_MODE", "off")
    runtime = setup_runtime(tmp_path, monkeypatch)
    parent = "Read my calendar and suggest a dinner option."
    parent_reply = "Casa Azul (青い家) is a dinner option."
    unavailable = "I couldn’t verify a table at Casa Azul (青い家)."
    active_providers = [{
        "provider_id": "custom_connector_provider", "display_name": "Fixture accounts",
        "active_app_ids": ["google-calendar", "google-mail"],
        "structured_tools": ["calendar_list", "email_search"],
    }]
    monkeypatch.setattr(turn_context_policy, "_active_connector_provider_context", lambda: active_providers)
    monkeypatch.setattr(turn_context_policy, "cached_active_connector_app_id_providers", lambda **_: active_providers)
    calls = []
    registry = ToolRegistry()

    def account_read(invocation):
        calls.append((invocation.tool_name, invocation.arguments))
        output = ({"results": []} if invocation.tool_name == "calendar_list"
                  else {"results": [{"id": "fixture-inbox", "subject": "Unrelated fixture inbox message"}]})
        return ToolResult(invocation.invocation_id, invocation.tool_name, "completed", output)

    for name, family in (("calendar_list", "calendar"), ("email_search", "email")):
        registry.register(ToolSpec(name, name, ToolRiskLevel.LOW, ToolSideEffectClass.READ, False, 2,
                                   capability_tags=("connector", "account_read", family)), account_read)

    class Provider:
        follow_up = False
        follow_up_calls = 0

        def create(self, **kwargs):
            system = str(kwargs.get("system", ""))
            if "relationship must be one of" in system:
                return text_response(json.dumps({"relationship": "follow_up", "effect": "continue",
                    "target_index": 0, "target_is_explicit": True, "plausible_target_indexes": [0], "confidence": 1}))
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            if is_tool_scope_request(kwargs):
                packet = json.loads(kwargs["messages"][0]["content"][0]["text"])
                if self.follow_up:
                    if not packet.get("assistant_no_tool_draft"):
                        return text_response("{}")
                    # Reproduce the wrong model decision that relies on an older
                    # connected source. It carries no current-turn source quote.
                    return text_response(json.dumps({"skill_pack_action": "connector",
                        "connector_app_ids": ["google-mail"], "connector_source_user_requested": True,
                        "requested_tool_names": ["email_search"], "confidence": 1}))
                return text_response(json.dumps({"skill_pack_action": "connector",
                    "connector_app_ids": ["google-calendar"], "connector_source_user_requested": True,
                    "connector_source_evidence": parent, "requested_tool_names": ["calendar_list"], "confidence": 1}))
            names = {tool["name"] for tool in kwargs.get("tools", ())}
            if self.follow_up:
                self.follow_up_calls += 1
                return text_response(unavailable)
            if calls:
                return text_response(parent_reply)
            if "calendar_list" in names:
                return tool_response("calendar_list", {"start": "2026-11-24", "end": "2026-11-27"})
            return tool_response("request_tool_scope", {"capabilities": ["connector"],
                "source_user_requested": True, "source_evidence": parent,
                "tool_names": ["calendar_list"], "connector_app_ids": ["google-calendar"]})

    provider = Provider()
    runtime.model_client = provider
    runtime.active_tool_registry = registry
    settings = load_settings(env={"NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
        "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "77", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
    service = ChatOperatorService(runtime=runtime, settings=settings, bot_token=settings.telegram.bot_token,
        operator_chat_id="77", model_client=provider, agent_orchestrator=AgentOrchestrator(model_client=provider))
    sent = []
    chat = SimpleNamespace(id=77, send_action=lambda **_: asyncio.sleep(0))

    async def send(message_id, prompt, quote=None):
        async def reply_text(value, **_):
            reply_id = 200 + len(sent)
            sent.append((reply_id, value))
            return SimpleNamespace(message_id=reply_id)
        msg = SimpleNamespace(text=prompt, chat=chat, chat_id=77, message_id=message_id,
            from_user=SimpleNamespace(id=77), reply_to_message=quote, reply_text=reply_text)
        await service.on_message(SimpleNamespace(update_id=message_id, message=msg), SimpleNamespace(bot=None))

    async def exchange():
        await send(100, parent)
        reply_id, reply = sent[-1]
        assert "Casa Azul" in reply, sent
        quote = SimpleNamespace(message_id=reply_id, text=reply, caption=None,
            from_user=SimpleNamespace(is_bot=True, username="fixture"))
        provider.follow_up = True
        start = time.monotonic()
        await send(101, follow_up, quote)
        return time.monotonic() - start

    elapsed = asyncio.run(exchange())
    assert unavailable in sent[-1][1], sent
    conversation_id = "telegram:77"
    turns = [event for event in runtime.store.list_conversation_events(conversation_id)
             if event.get("event_type") == "conversation.chat_turn"]
    initial, follow = sorted(turns, key=lambda event: event["created_at"])
    assert follow.get("parent_turn_id") == initial["turn_id"], follow
    assert [name for name, _ in calls] == ["calendar_list"]
    assert not {item["tool_name"] for item in follow["tool_results"]} & {"email_search", "calendar_list"}
    assert provider.follow_up_calls == 1
    assert elapsed < 2.5
