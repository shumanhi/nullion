"""Admin settings through real Web chat, approval, and durable settings stores."""

import os

import pytest

from tests.e2e.test_scheduled_report_completion import setup_runtime, text_response, tool_response
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply


pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E only")


@pytest.mark.parametrize("confirmation", ["number", "button"])
def test_web_settings_chat_reads_previews_updates_and_verifies_capacity(tmp_path, monkeypatch, confirmation):
    from fastapi.testclient import TestClient

    from nullion.admin_settings import register_admin_settings_tools
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry
    from nullion.web_app import create_app

    monkeypatch.setenv("NULLION_TASK_PLANNER_FEED_MODE", "off")
    monkeypatch.setenv("NULLION_CODE_MODE", "on" if confirmation == "button" else "off")
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "false")
    monkeypatch.setenv("NULLION_ENV_FILE", str(tmp_path / ".env"))
    runtime = setup_runtime(tmp_path, monkeypatch)
    registry = ToolRegistry()
    register_admin_settings_tools(registry)
    runtime.active_tool_registry = registry

    class Model:
        operation = "settings_read"

        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs)
            if protocol is not None:
                return protocol
            if is_tool_scope_request(kwargs):
                return text_response("{}")
            names = {row["name"] for row in kwargs.get("tools", ())}
            if self.operation not in names:
                if "request_tool_scope" not in names:
                    return text_response("{}")
                return tool_response("request_tool_scope", {
                    "capabilities": ["settings"], "tool_names": [self.operation],
                    "required_tool_names": [self.operation],
                })
            if any(block.get("type") == "tool_result" and self.operation in str(block.get("tool_use_id"))
                   for message in kwargs.get("messages", []) if isinstance(message.get("content"), list)
                   for block in message["content"]):
                return text_response("The current live tracker concurrency limit is 4.")
            args = {"settings": ["live_tracker_concurrency"]} if self.operation == "settings_read" else {
                "setting": "live_tracker_concurrency", "value": 6}
            return tool_response(self.operation, args)

    model = Model()
    orchestrator = AgentOrchestrator(model_client=model)
    runtime.model_client = model
    conversation = "web:verified-settings"
    with TestClient(create_app(runtime, orchestrator, registry)) as client:
        def chat(text):
            response = client.post("/api/chat", json={"conversation_id": conversation, "text": text})
            assert response.status_code == 200, response.text
            return response.json()

        existing = chat("同時に実行できる監視はいくつ？")
        assert "limit is 4" in existing["text"], existing
        assert not runtime.store.list_approval_requests()
        model.operation = "settings_update"
        proposal = chat("同時に実行できる監視を6件にしてください。")
        assert proposal["type"] == "approval_required", proposal
        assert "4 → 6" in proposal["tool_detail"], proposal
        assert client.get("/api/live-trackers").json()["max_parallel_jobs"] == 4
        denied = client.post("/api/approve/" + proposal["approval_id"], json={"mode": "always"})
        assert denied.status_code >= 400, denied.text
        if confirmation == "number":
            applied = chat("1")
            assert "Live tracker concurrency is now 6" in applied["text"], applied
        else:
            response = client.post("/api/approve/" + proposal["approval_id"], json={"mode": "once"})
            assert response.status_code == 200 and "Live tracker concurrency is now 6" in response.text, response.text
        assert client.get("/api/live-trackers").json()["max_parallel_jobs"] == 6
        assert len([event for event in runtime.store.events if event.event_type == "settings.admin_updated"]) == 1


@pytest.mark.parametrize("surface,confirmation", [
    ("telegram", "unquoted"), ("telegram", "quoted_preview"), ("telegram", "quoted_tracker"),
    ("slack", "unquoted"), ("discord", "unquoted"),
])
def test_messaging_admin_settings_preview_and_numbered_confirmation(tmp_path, monkeypatch, surface, confirmation):
    import asyncio
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from nullion.admin_settings import register_admin_settings_tools
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import load_settings
    from nullion.live_tracking_tools import tracker_store_for_registry
    from nullion.messaging_adapters import MessagingIngress, handle_messaging_ingress_result
    from nullion.telegram_app import ChatOperatorService
    from nullion.tools import ToolRegistry

    env_key = {"telegram": "NULLION_TELEGRAM_OPERATOR_CHAT_ID", "slack": "NULLION_SLACK_OPERATOR_USER_ID",
               "discord": "NULLION_DISCORD_OPERATOR_USER_ID"}[surface]
    token = "123456:abcdefghijklmnopqrstuvwxyz"
    monkeypatch.setenv(env_key, "202")
    for key, value in {
        "NULLION_TELEGRAM_CHAT_ENABLED": "true", "NULLION_SLACK_ENABLED": "true",
        "NULLION_DISCORD_ENABLED": "true", "NULLION_TELEGRAM_BOT_TOKEN": token,
        "NULLION_MEMORY_ENABLED": "false", "NULLION_TASK_PLANNER_FEED_MODE": "off",
        "NULLION_ENV_FILE": str(tmp_path / ".env"),
    }.items():
        monkeypatch.setenv(key, value)
    runtime = setup_runtime(tmp_path, monkeypatch)
    registry = ToolRegistry()
    registry.live_tracker_store_path = tmp_path / "runtime.db"
    register_admin_settings_tools(registry)
    runtime.active_tool_registry = registry

    class Model:
        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs)
            if protocol is not None:
                return protocol
            if is_tool_scope_request(kwargs):
                return text_response("{}")
            names = {item["name"] for item in kwargs.get("tools", [])}
            if "settings_update" in names:
                return tool_response("settings_update", {"setting": "live_tracker_concurrency", "value": 9})
            if "request_tool_scope" in names:
                return tool_response("request_tool_scope", {"capabilities": ["settings"],
                    "tool_names": ["settings_update"], "required_tool_names": ["settings_update"]})
            return text_response("{}")

    model = Model()
    runtime.model_client = model
    service = ChatOperatorService(runtime=runtime, settings=load_settings(), bot_token=token,
        operator_chat_id="202" if surface == "telegram" else None, model_client=model,
        agent_orchestrator=AgentOrchestrator(model_client=model), chat_channels=(surface,))
    conversation = f"{surface}:202"
    texts = []
    if surface == "telegram":
        from telegram import Bot, Message, Update

        async def reply(message, text, **kwargs):
            texts.append(text)
            return SimpleNamespace(message_id=900 + len(texts))

        async def typing(*args, **kwargs):
            return True

        monkeypatch.setattr(Message, "reply_text", reply)
        monkeypatch.setattr(Bot, "send_chat_action", typing)
        bot = Bot(token)
        def quoted(number, text):
            return {"message_id": number, "date": int(datetime.now(UTC).timestamp()), "text": text,
                    "chat": {"id": 202, "type": "private"},
                    "from": {"id": 123456, "is_bot": True, "first_name": "Nullion"}}

        async def send(number, text, *, reply_to=None):
            message = {"message_id": number, "date": int(datetime.now(UTC).timestamp()), "text": text,
                     "chat": {"id": 202, "type": "private"},
                     "from": {"id": 202, "is_bot": False, "first_name": "Fixture"}}
            if reply_to is not None:
                message["reply_to_message"] = reply_to
            update = Update.de_json({"update_id": number, "message": message}, bot)
            await service.on_message(update, SimpleNamespace(bot=None))

        async def telegram_conversation():
            tracker_quote = None
            if confirmation == "quoted_tracker":
                from datetime import timedelta

                from nullion.chat_store import get_chat_store
                from nullion.live_tracking import utcnow

                store = tracker_store_for_registry(registry)
                now = utcnow()
                job = store.create(name="Fixture tracker", principal_id=conversation, conversation_id=conversation,
                    workspace_id="workspace_admin", probe=[], matcher={}, interval_seconds=5,
                    expires_at=now + timedelta(seconds=30), request_key="expiry-choice", now=now)
                later = now + timedelta(seconds=31)
                store.expire(later)
                notice = store.claim_notice(later)
                store.finish_notice(notice, True, later)
                offer = store.get(job["id"])["extension_offer_id"]
                get_chat_store().save_message(conversation, "bot", notice["text"], channel="telegram",
                    metadata={"live_tracker_extension_choice": offer})
                tracker_quote = quoted(800, notice["text"])

            await send(1, "Cambia el límite de monitores simultáneos a nueve.")
            assert tracker_store_for_registry(registry).capacity() == 4
            previews = [(901 + index, text) for index, text in enumerate(texts)
                        if "4 → 9" in text and "1. Apply once" in text]
            assert len(previews) == 1, texts
            if tracker_quote is not None:
                await send(2, "1", reply_to=tracker_quote)
                assert any("active again until" in text for text in texts), texts
                assert store.get(job["id"])["state"] == "active"
            else:
                await send(2, "1", reply_to=quoted(*previews[0]) if confirmation == "quoted_preview" else None)
        asyncio.run(telegram_conversation())
    else:
        def send(number, text):
            result = handle_messaging_ingress_result(service, MessagingIngress(
                surface, "202", text, request_id=f"test-{number}", message_id=f"message-{number}",
                is_private=True))
            texts.append(result.reply)
        send(1, "Cambia el límite de monitores simultáneos a nueve.")
        assert tracker_store_for_registry(registry).capacity() == 4
        assert any("4 → 9" in text and "1. Apply once" in text for text in texts), texts
        send(2, "1")

    matches = [approval for approval in runtime.store.list_approval_requests()
               if approval.request_kind == "admin_settings_update"]
    if confirmation == "quoted_tracker":
        from nullion.approvals import ApprovalStatus

        assert tracker_store_for_registry(registry).capacity() == 4
        assert len(matches) == 1 and matches[0].status is ApprovalStatus.PENDING
        return

    assert any("Live tracker concurrency is now 9" in text for text in texts), texts
    assert tracker_store_for_registry(registry).capacity() == 9
    assert len(matches) == 1 and matches[0].context["settings_approved_by"] == conversation
