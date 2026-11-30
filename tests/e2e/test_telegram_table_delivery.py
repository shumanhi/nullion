"""The real Telegram foreground handler delivers formats from saved table rows."""

import asyncio
from datetime import UTC, datetime
import os
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

from nullion.agent_orchestrator import AgentOrchestrator
from nullion.config import load_settings
from nullion.messaging_adapters import list_platform_delivery_receipts
from nullion.runtime import bootstrap_persistent_runtime
from nullion.table_delivery import TableDeliveryScope
from nullion.telegram_app import ChatOperatorService
from tests.e2e.test_tracker_status_delivery import setup
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.asyncio
@pytest.mark.parametrize(("selection", "extension", "restart", "busy"), [
    ("1", None, False, None),
    ("2", ".html", True, None),
    ("2", ".html", False, "choice"),
    ("2", ".html", True, "offer"),
    (".csv", ".csv", False, None),
    (".xlsx", ".xlsx", False, None),
])
async def test_telegram_delivers_selected_format_without_running_the_model_again(
    tmp_path, monkeypatch, selection, extension, restart, busy,
):
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    authored = "確認済みの結果\n\n| 地域 | 値 | 状態 | 注記 |\n|---|---|---|---|\n" + "\n".join(
        f"| 地点 {index:02} | {index + 42} | 確認済み | " + "観測データ " * 24 + "|"
        for index in range(24)
    )
    model_calls = []

    class Model:
        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            model_calls.append(kwargs)
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": authored}]}

    model = Model()
    _, runtime, db = setup(tmp_path, monkeypatch, model)
    settings = load_settings(env={
        "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "42",
        "NULLION_TELEGRAM_CHAT_ENABLED": "true",
        "NULLION_TASK_PLANNER_FEED_MODE": "off",
    })

    def make_service(runtime):
        return ChatOperatorService(runtime=runtime, settings=settings, bot_token="123456:fixture",
            operator_chat_id="42", model_client=model, agent_orchestrator=AgentOrchestrator(model_client=model))

    service = make_service(runtime)
    actor = SimpleNamespace(id=42, is_bot=False)
    bot = SimpleNamespace(id=123456, is_bot=True)
    chat = SimpleNamespace(id=42, type="private")
    sent, documents = [], []

    async def send_action(*args, **kwargs):
        return True

    chat.send_action = send_action

    from nullion.runtime_persistence import runtime_store_file_lock
    from nullion.runtime_receipts import checkpoint_runtime_receipts

    held, release = threading.Event(), threading.Event()

    def hold_runtime_lock():
        with runtime_store_file_lock(db):
            held.set()
            release.wait(5)

    holder = threading.Thread(target=hold_runtime_lock)

    class Message:
        def __init__(self, text, identity, *, reply=None):
            self.text = text
            self.message_id = identity
            self.chat = chat
            self.from_user = actor
            self.reply_to_message = reply

        async def reply_text(self, text, **kwargs):
            if busy == "offer" and "HTML file" in text:
                holder.start()
                assert await asyncio.to_thread(held.wait, 2)
                asyncio.get_running_loop().call_later(.35, release.set)
            published = SimpleNamespace(message_id=100 + len(sent), text=text, chat=chat, from_user=bot)
            sent.append(published)
            return published

        async def reply_document(self, document, **kwargs):
            documents.append((Path(document.name).name, document.read()))
            return SimpleNamespace(message_id=500 + len(documents), chat=chat, from_user=bot)

    async def send(text, identity, *, reply=None):
        message = Message(text, identity, reply=reply)
        await service.on_message(SimpleNamespace(update_id=identity, message=message,
            effective_chat=chat, effective_user=actor), SimpleNamespace(bot=bot))

    try:
        await send("調査結果の一覧をお願いします。", 10)
    finally:
        if busy == "offer" and holder.ident is not None:
            release.set()
            await asyncio.to_thread(holder.join)
    offer_message, = [message for message in sent if "HTML file" in message.text]
    assert "地点 00" in offer_message.text and "地点 23" not in offer_message.text
    assert "1. Show the rows in chat" in offer_message.text

    scope = TableDeliveryScope("telegram", "42", "42")
    conversation = "telegram:42"
    before = runtime.store.latest_conversation_event_after_reset(conversation, scope.event_type())
    assert before["status"] == "offered"
    assert before["message_id"] == str(offer_message.message_id)

    if restart:
        runtime = bootstrap_persistent_runtime(db)
        service = make_service(runtime)
    if busy == "choice":
        holder.start()
        try:
            assert await asyncio.to_thread(held.wait, 2)
            assert not await asyncio.to_thread(checkpoint_runtime_receipts, runtime, conversation_events=({
                "event_type": "conversation.test_secondary_receipt",
                "conversation_id": conversation,
                "created_at": datetime.now(UTC).isoformat(),
            },))
            # The real chooser must survive the active receipt queue rather
            # than treating a deferred secondary write as a failed claim.
            asyncio.get_running_loop().call_later(.35, release.set)
            await send(selection, 11, reply=offer_message)
        finally:
            release.set()
            await asyncio.to_thread(holder.join)
    else:
        await send(selection, 11, reply=offer_message if restart else None)
    after = runtime.store.latest_conversation_event_after_reset(conversation, scope.event_type())
    assert after["status"] == "delivered"
    assert len(model_calls) == 1

    receipt = next(row for row in list_platform_delivery_receipts()
        if row["request_id"] == "telegram-update:11")
    assert receipt["status"] == "succeeded"
    if extension is None:
        assert not documents and receipt["text_delivered"]
        assert len(receipt["delivery_progress"]["message_ids"]) > 1
        assert "地点 23" in receipt["delivered_text"]
    else:
        (name, data), = documents
        assert name == "results-table" + extension
        assert receipt["attachment_count"] == 1
        if extension == ".xlsx":
            from io import BytesIO
            from openpyxl import load_workbook
            workbook = load_workbook(BytesIO(data), read_only=True)
            rows = list(workbook.active.values)
            assert len(rows) == 25 and rows[-1][0] == "地点 23"
        else:
            assert "地点 23".encode() in data
            if extension == ".html":
                assert data.count(b"<tr>") == 25
