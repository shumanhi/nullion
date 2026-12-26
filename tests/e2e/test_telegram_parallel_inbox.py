"""Real Telegram handler and SQLite, with simulated model, mailbox and Telegram transport."""
import asyncio
from datetime import UTC, datetime
import os
import threading
from types import SimpleNamespace

import pytest

from tests.e2e.test_quoted_reply_review_and_cleanup import call, isolate, text
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("question", ["Can u check my latest emails?", "新着メールを確認して"])
@pytest.mark.parametrize("mode", ["direct", "late", "malformed", "echo"])
def test_parallel_mail_read_preserves_running_turn(tmp_path, monkeypatch, question, mode):
    late = mode == "late"
    from nullion import connections, connector_prompt_context, telegram_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import load_settings
    from nullion.policy import BoundaryKind, BoundaryPolicyRule, GLOBAL_PERMISSION_PRINCIPAL, PolicyMode
    from nullion.tools import ToolRegistry, register_email_plugin

    runtime = isolate(tmp_path, monkeypatch)
    monkeypatch.setenv("NULLION_CODE_MODE", "off")
    monkeypatch.setattr(connections, "_CONNECTIONS_PATH", tmp_path / "connections.json")
    connections.save_connection_registry({"connections": [{"connection_id": "fixture-account",
        "workspace_id": "workspace_admin", "provider_id": "fixture_connector_provider",
        "display_name": "Fixture account", "active": True, "permission_mode": "read"}]})
    for prefix in ("_ACTIVE_CONNECTOR_APP_ID_MEMORY_CACHE", "_ACTIVE_CONNECTOR_PROVIDER_CONTEXT_MEMORY_CACHE"):
        monkeypatch.setattr(connector_prompt_context, prefix, None)
        monkeypatch.setattr(connector_prompt_context, prefix + "_EXPIRES_AT", 0.0)
    for kind in (BoundaryKind.OUTBOUND_NETWORK, BoundaryKind.ACCOUNT_ACCESS):
        runtime.store.add_boundary_policy_rule(BoundaryPolicyRule("fixture-" + kind.value,
            GLOBAL_PERMISSION_PRINCIPAL, kind, PolicyMode.ALLOW, "*", "fixture", datetime.now(UTC)))
    searches = []
    started, release = threading.Event(), threading.Event()

    def search(query, limit):
        searches.append(query)
        return [{"id": "mail-1", "subject": "Atlas meeting", "from": "A <a@example.test>",
                 "snippet": "New agenda", "date": "2026-12-19"}]

    registry = ToolRegistry()
    register_email_plugin(registry, email_searcher=search)
    runtime.active_tool_registry = registry

    class Model:
        step = -1 if late else 0
        classifications = 0

        def create(self, **kwargs):
            if any(t["name"] == "SelectTurnRelationship" for t in kwargs.get("tools", [])):
                self.classifications += 1
                if mode == "echo":
                    return call("SelectTurnRelationship", {"relationship":"follow_up",
                        "effect":"background_follow_up", "confidence":0.95, "target_index":0,
                        "target_is_explicit":False, "background_reference":question})
                if mode == "malformed":
                    return text('SelectTurnRelationship{effect:<|"|>separate<|"|>,relationship:<|"|>separate<|"|>}')
                if late:
                    return call("SelectTurnRelationship", {"relationship": "ambiguous", "confidence": 0.9,
                                                           "plausible_target_indexes": [0, 1]})
                return call("SelectTurnRelationship", {
                    "relationship": "separate", "effect": "separate", "confidence": 0.95,
                    "plausible_target_indexes": [], "target_index": None,
                    "background_reference": None, "target_is_explicit": False})
            if not kwargs.get("tools") and "SelectTurnRelationship" in kwargs.get("system", ""):
                self.classifications += 1
                return text('{"relationship":"separate","effect":null,"confidence":0.9,"target_index":null}')
            if reply := workflow_provider_reply(kwargs, completion=True):
                return reply
            if not kwargs.get("tools"):
                return text("{}")
            self.step += 1
            if self.step == 0:
                return text("A previous topic.")
            if self.step == 1:
                started.set()
                assert release.wait(15)
                return text("News response complete.\n1. World\n2. Local\n3. Travel")
            if self.step == 2:
                return call("request_tool_scope", {"capabilities": ["connector"],
                    "tool_names": ["email_search"], "required_tool_names": ["email_search"],
                    "source_user_requested": True, "source_evidence": question})
            if self.step == 3:
                return call("email_search", {"query": "in:inbox", "limit": 5})
            return text("Atlas meeting — New agenda")

    model = Model()
    settings = load_settings(env={"NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz", "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
    service = telegram_app.ChatOperatorService(runtime=runtime, settings=settings, bot_token=settings.telegram.bot_token,
                                               operator_chat_id="123", model_client=model,
                                               agent_orchestrator=AgentOrchestrator(model_client=model))
    sent = []

    class Message:
        caption = None
        from_user = SimpleNamespace(id=123, first_name="Ada", last_name="", username="ada")
        reply_to_message = None

        def __init__(self, text, message_id):
            self.text, self.message_id = text, message_id
            self.chat = SimpleNamespace(id=123, send_action=self.send_action)

        async def send_action(self, action):
            return None

        async def reply_text(self, text, **kwargs):
            sent.append((self.message_id, text))
            return SimpleNamespace(message_id=1000 + len(sent))

    async def run():
        async def deliver(text, mid):
            await service.on_message(SimpleNamespace(update_id=mid, message=Message(text, mid)), SimpleNamespace(bot=None))

        if late:
            await deliver("Tell me a fact", 10)
        news = asyncio.create_task(deliver("Whsts the latest on cnn.com?", 1))
        try:
            assert await asyncio.to_thread(started.wait, 8)
            baseline = model.classifications
            await asyncio.wait_for(deliver(question, 2), 8)
            assert not news.done()
            if late:
                assert any(mid == 2 and "3. A separate request" in body for mid, body in sent), sent
                assert not searches
                release.set()
                await news
                await asyncio.wait_for(deliver("3", 3), 8)
            assert model.classifications == baseline + (2 if mode == "malformed" else 1)
            assert any(mid == (3 if late else 2) and "Atlas meeting" in body for mid, body in sent), sent
        finally:
            release.set()
            await news

    asyncio.run(run())
    assert searches == ["in:inbox"]
    assert any(mid == 1 and "News response complete" in body for mid, body in sent)
    identity = "telegram-update:3" if late else "telegram-update:2"
    child = runtime.store.get_conversation_turn(identity)
    assert child.parent_turn_id is None
    if mode == "echo":
        assert child.disposition_reason == "dispatch:model_structured_unanchored_background_request"
    else:
        assert child.disposition_reason == ("dispatch:numbered_dispatch_choice" if late else "dispatch:model_structured_separate")
    events = runtime.store.list_conversation_events("telegram:123")
    choices = [e["status"] for e in events if e["event_type"] == "conversation.dispatch_choice"]
    assert choices == (["pending", "selected"] if late else [])
    turn = next(e for e in events if e["event_type"] == "conversation.chat_turn"
                and e["turn_id"] == identity)
    assert turn["response_fulfilled"] and any(r["tool_name"] == "email_search" and r["status"] == "completed"
                                              for r in turn["tool_results"])
