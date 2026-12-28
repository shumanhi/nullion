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


@pytest.mark.asyncio
@pytest.mark.parametrize("table_arrives", ["last", "first"])
@pytest.mark.parametrize("selection", ["1", "2"])
async def test_choice_reaches_its_table_although_another_request_began_meanwhile(
    tmp_path, monkeypatch, selection, table_arrives,
):
    """Two requests overlap. The full answer ends with its own numbered list, which the person never sees."""
    import json

    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    rows = "確認済みの結果\n\n| 列車 | 発 | 着 | 注記 |\n|---|---|---|---|\n" + "\n".join(
        f"| 列車 {index:02} | 9:{index:02} | 11:{index:02} | " + "観測データ " * 24 + "|" for index in range(28)
    ) + "\n\n1. 帰りの列車を表示\n2. 切符の買い方を説明"
    release = {"列車": threading.Event(), "天気": threading.Event()}
    calls = []

    class Model:
        def create(self, **kwargs):
            context = json.dumps(kwargs.get("messages", []), ensure_ascii=False)
            if "allowed_target_indexes" in context:
                return {"content": [{"type": "text", "text": '{"relationship":"separate","confidence":1}'}]}
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            subject = "天気" if "天気" in context else "列車"
            calls.append(subject)
            assert release[subject].wait(20)
            return {"stop_reason": "end_turn", "content": [{"type": "text",
                "text": rows if subject == "列車" else "晴れです。"}]}

    model = Model()
    _, runtime, _db = setup(tmp_path, monkeypatch, model)
    settings = load_settings(env={"NULLION_TELEGRAM_OPERATOR_CHAT_ID": "42", "NULLION_TELEGRAM_CHAT_ENABLED": "true",
        "NULLION_TASK_PLANNER_FEED_MODE": "off"})
    service = ChatOperatorService(runtime=runtime, settings=settings, bot_token="123456:fixture",
        operator_chat_id="42", model_client=model, agent_orchestrator=AgentOrchestrator(model_client=model))
    actor, bot = SimpleNamespace(id=42, is_bot=False), SimpleNamespace(id=123456, is_bot=True)
    chat = SimpleNamespace(id=42, type="private")
    sent, documents = [], []

    async def nothing(*args, **kwargs):
        return True

    chat.send_action = nothing

    class Message:
        reply_to_message = None

        def __init__(self, text, identity):
            self.text, self.message_id, self.chat, self.from_user = text, identity, chat, actor

        async def reply_text(self, text, **kwargs):
            published = SimpleNamespace(message_id=100 + len(sent), text=text, chat=chat, from_user=bot,
                                        edit_text=nothing, delete=nothing)
            sent.append(published)
            return published

        async def reply_document(self, document, **kwargs):
            documents.append((Path(document.name).name, document.read()))
            return SimpleNamespace(message_id=500 + len(documents), chat=chat, from_user=bot)

    def send(text, identity):
        return asyncio.create_task(service.on_message(SimpleNamespace(update_id=identity, message=Message(text, identity),
            effective_chat=chat, effective_user=actor), SimpleNamespace(bot=bot)))

    async def working_on(subject):
        for _ in range(400):
            if subject in calls:
                return
            await asyncio.sleep(.05)
        pytest.fail(f"The request about {subject} never reached the model")

    try:
        trains = send("列車の一覧をお願いします。", 10)
        await working_on("列車")
        weather = send("天気はどうですか。", 11)
        await working_on("天気")
        for subject, task in ((("天気", weather), ("列車", trains)) if table_arrives == "last"
                              else (("列車", trains), ("天気", weather))):
            release[subject].set()
            await asyncio.wait_for(task, 30)
        assert any("HTML file" in message.text for message in sent)
        assert not any("切符の買い方" in message.text for message in sent)
        before = len(sent), len(calls)
        await asyncio.wait_for(send(selection, 12), 30)
    finally:
        for event in release.values():
            event.set()
    assert len(calls) == before[1], "The choice is read from the saved rows, not by the model"
    if selection == "1":
        assert "列車 27" in "".join(message.text for message in sent[before[0]:]) and not documents
    else:
        (name, data), = documents
        assert name == "results-table.html" and data.count(b"<tr>") == 29 and "列車 27".encode() in data
