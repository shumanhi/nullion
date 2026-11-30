"""Exercise Telegram location shares with real chat ingress and synthetic model replies."""

import asyncio
import json
import os
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from tests.e2e.test_scheduled_report_completion import setup_runtime, text_response
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply


pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E only")

COORDINATES = {"latitude": 12.345678, "longitude": -45.123456}
WITH_LOCATION = "The shared point is near the fixture café."
WITHOUT_LOCATION = "Please share a location."


@pytest.fixture
def location_chat(tmp_path, monkeypatch):
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.tools import ToolRegistry

    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "false")
    monkeypatch.setenv("NULLION_ACTIVITY_TRACE_ENABLED", "false")
    monkeypatch.setenv("NULLION_TASK_PLANNER_FEED_MODE", "off")
    runtime = setup_runtime(tmp_path, monkeypatch)
    runtime.active_tool_registry = ToolRegistry()

    class Model:
        replies = []

        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs)
            if protocol is not None:
                return protocol
            if is_tool_scope_request(kwargs):
                return text_response("{}")
            prompt = json.dumps([kwargs.get("system"), kwargs.get("messages")], ensure_ascii=False)
            has_location = "latitude 12.345678, longitude -45.123456" in prompt
            self.replies.append(has_location)
            return text_response(WITH_LOCATION if has_location else WITHOUT_LOCATION)

    model = Model()
    return runtime, model, AgentOrchestrator(model_client=model)


@pytest.fixture
def telegram_location_chat(location_chat, monkeypatch):
    from telegram import Bot, Message, Update

    from nullion.config import load_settings
    from nullion.telegram_app import ChatOperatorService

    runtime, model, orchestrator = location_chat
    token = "123456:abcdefghijklmnopqrstuvwxyz"
    settings = load_settings(env={
        "NULLION_TELEGRAM_BOT_TOKEN": token,
        "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "202",
        "NULLION_TELEGRAM_CHAT_ENABLED": "true",
    })
    service = ChatOperatorService(runtime=runtime, settings=settings, bot_token=token,
                                  operator_chat_id="202", model_client=model, agent_orchestrator=orchestrator)
    wire = []

    async def reply(message, text, **_):
        wire.append((message.message_id, text))
        return SimpleNamespace(message_id=900 + len(wire))

    async def send_chat_action(*_, **__):
        return True

    monkeypatch.setattr(Message, "reply_text", reply)
    monkeypatch.setattr(Bot, "send_chat_action", send_chat_action)
    bot = Bot(token)

    async def send(msg_id, *, update_id=None, sender=17, edited=False, date=None, **content):
        message = {"message_id": msg_id, "date": int((date or datetime.now(UTC)).timestamp()),
                   "chat": {"id": 202, "type": "supergroup"},
                   "from": {"id": sender, "is_bot": False, "first_name": "Fixture"}, **content}
        update = Update.de_json({"update_id": update_id or msg_id,
                                 "edited_message" if edited else "message": message}, bot)
        await service.on_message(update, SimpleNamespace(bot=None))

    return runtime, model, wire, send


def test_telegram_shared_pin_is_acknowledged_and_applied_only_to_the_senders_next_request(telegram_location_chat):
    runtime, model, wire, send = telegram_location_chat

    async def conversation():
        await send(1, location={**COORDINATES, "live_period": 60})
        assert any("Location received" in text for _, text in wire)
        assert model.replies == []
        await send(1, update_id=101, location=COORDINATES)
        await send(2, sender=18, text="¿Qué cafetería queda cerca?")
        await send(3, text="近くのカフェはどこですか？")
        await send(1, update_id=102, edited=True, location=COORDINATES)
        await send(4, text="もう一度、近くのカフェは？")
        await send(5, location=COORDINATES, date=datetime.now(UTC) - timedelta(minutes=11))
        await send(6, text="Qu'est-ce qui se trouve à proximité ?")

    asyncio.run(conversation())
    assert [row for row in wire if "Location received" in row[1]] == [(1, "Location received. Send your request within 10 minutes to use it.")]
    assert (2, WITHOUT_LOCATION) in wire and (3, WITH_LOCATION) in wire, wire
    assert (4, WITHOUT_LOCATION) in wire and (6, WITHOUT_LOCATION) in wire, wire
    assert (5, "Please share a fresh location pin.") in wire
    events = runtime.store.list_conversation_events("telegram:202")
    assert sum(row.get("event_type") == "conversation.chat_turn" for row in events) == 4
    assert "12.345678" not in json.dumps(events) and "-45.123456" not in json.dumps(events)


def test_telegram_pin_stays_with_the_next_request_when_its_attachment_download_is_slow(telegram_location_chat, monkeypatch):
    from telegram import Bot

    _, _, wire, send = telegram_location_chat

    async def conversation():
        downloading = asyncio.Event()
        release_download = asyncio.Event()

        async def download():
            downloading.set()
            await release_download.wait()
            return bytearray(b"Cafe neighborhood notes\n")

        async def get_file(*args, **kwargs):
            return SimpleNamespace(download_as_bytearray=download)

        monkeypatch.setattr(Bot, "get_file", get_file)
        await send(1, location=COORDINATES)
        first = asyncio.create_task(send(2, caption="¿Qué cafetería está cerca del punto que compartí?",
            document={"file_id": "fixture", "file_unique_id": "fixture", "file_name": "notes.txt",
                      "mime_type": "text/plain"}))
        try:
            await asyncio.wait_for(downloading.wait(), timeout=2)
            await asyncio.wait_for(send(3, text="近くに何がありますか？"), timeout=5)
            assert (3, WITHOUT_LOCATION) in wire, wire
        finally:
            release_download.set()
            await asyncio.wait_for(first, timeout=5)

    asyncio.run(conversation())
    assert (2, WITH_LOCATION) in wire, wire
