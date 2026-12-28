import asyncio
from types import SimpleNamespace

import pytest


@pytest.mark.asyncio
async def test_finish_waits_for_unacknowledged_draft_and_edits_same_message():
    from nullion.telegram_app import _TelegramTextDeltaStreamer
    wire = []
    release = asyncio.Event()
    class Draft:
        async def edit_text(self, text, **kwargs):
            wire[0] = text
    class Message:
        text = '確認して'
        async def reply_text(self, text, **kwargs):
            wire.append(text)
            await release.wait()
            return Draft()
    streamer = _TelegramTextDeltaStreamer(loop=asyncio.get_running_loop(), message=Message())
    emit = asyncio.create_task(asyncio.to_thread(streamer.emit, '**完了**'))
    await emit  # Transport remains in flight without blocking the producer.
    await asyncio.sleep(.01)
    assert not streamer.has_sent_message and len(wire) == 1
    finishing = asyncio.create_task(streamer.finish('**完了**'))
    await asyncio.sleep(.01)
    assert not finishing.done()
    release.set()
    assert await finishing
    assert wire == ['<b>完了</b>']


@pytest.mark.asyncio
async def test_failed_pending_send_does_not_poison_finalization(monkeypatch):
    from nullion import telegram_app as t
    class Message:
        text = 'α'
        async def reply_text(self, text, **kwargs):
            from telegram.error import BadRequest
            raise BadRequest('Definite SDK rejection')
    streamer = t._TelegramTextDeltaStreamer(loop=asyncio.get_running_loop(), message=Message())
    await asyncio.to_thread(streamer.emit, 'α')
    assert not await streamer.finish('α')
    assert streamer._updates._worker is None


@pytest.mark.asyncio
@pytest.mark.parametrize("update", [
    lambda message: {"message": message, "effective_message": message},
    lambda message: {"message": None, "edited_message": message, "effective_message": message},
])
async def test_the_answer_to_an_edited_message_is_delivered(tmp_path, monkeypatch, update):
    from nullion import telegram_app
    from nullion.config import load_settings
    from nullion.runtime import bootstrap_persistent_runtime

    settings = load_settings(env={"NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
                                  "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
    service = telegram_app.ChatOperatorService(
        runtime=bootstrap_persistent_runtime(tmp_path / "edited.db"), bot_token="123456:abcdefghijklmnopqrstuvwxyz",
        operator_chat_id="123", settings=settings)

    async def nothing(*args, **kwargs):
        return None

    async def no_files(*args, **kwargs):
        return []

    async def sent(*args, **kwargs):
        return SimpleNamespace(message_id=88)

    replies, reports = [], []

    async def deliver(message, reply, **kwargs):
        replies.append((message.chat.id, reply))

    monkeypatch.setattr(telegram_app, "_download_telegram_attachments", no_files)
    monkeypatch.setattr(telegram_app, "_run_typing_keepalive", nothing)
    monkeypatch.setattr(telegram_app, "_deliver_reply", deliver)
    monkeypatch.setattr(telegram_app, "_call_handle_update_with_activity", lambda service, update, **kwargs: "Drei Lampen.")
    monkeypatch.setattr(telegram_app, "_report_runner_health_issue", lambda runtime, **kwargs: reports.append(kwargs["stage"]))
    message = SimpleNamespace(text="Wie viele Lampen?", caption=None, message_id=42, reply_text=sent,
                              from_user=SimpleNamespace(id=123, first_name="Ada", last_name="", username=None),
                              chat=SimpleNamespace(id=123, send_action=nothing))
    await service.on_message(SimpleNamespace(update_id=99, **update(message)), SimpleNamespace(bot=None))
    assert replies == [(123, "Drei Lampen.")] and not reports


@pytest.mark.asyncio
async def test_an_edit_that_leaves_the_text_alone_gets_no_second_answer(tmp_path, monkeypatch):
    from nullion import telegram_app
    from nullion.config import load_settings
    from nullion.runtime import bootstrap_persistent_runtime

    settings = load_settings(env={"NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
                                  "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
    runtime = bootstrap_persistent_runtime(tmp_path / "edited.db")
    service = telegram_app.ChatOperatorService(runtime=runtime, bot_token="123456:abcdefghijklmnopqrstuvwxyz",
                                               operator_chat_id="123", settings=settings)
    runtime.process_conversation_message(conversation_id="telegram:123", chat_id="123", user_message="Wie viele Lampen?",
        request_id="telegram-update:98", message_id="telegram-message:123:42", turn_id="telegram-update:98", checkpoint=False)

    async def no_files(*args, **kwargs):
        return []

    asked = []
    monkeypatch.setattr(telegram_app, "_download_telegram_attachments", no_files)
    monkeypatch.setattr(telegram_app, "_call_handle_update_with_activity", lambda *args, **kwargs: asked.append(1))
    message = SimpleNamespace(text="Wie viele Lampen?", caption=None, message_id=42,
                              from_user=SimpleNamespace(id=123, first_name="Ada", last_name="", username=None),
                              chat=SimpleNamespace(id=123))
    await service.on_message(SimpleNamespace(update_id=99, message=None, edited_message=message,
                                             effective_message=message), SimpleNamespace(bot=None))
    assert not asked



def test_a_chat_only_gets_cards_for_its_own_reminders(tmp_path):
    from datetime import UTC, datetime

    from nullion import telegram_app
    from nullion.reminders import ReminderRecord
    from nullion.runtime import bootstrap_persistent_runtime

    runtime = bootstrap_persistent_runtime(tmp_path / "cards.db")
    runtime.store.add_reminder(ReminderRecord("owner-1", "123", "Geschenk für Ada", datetime(2026, 12, 30, tzinfo=UTC)))
    assert telegram_app._check_new_reminder_card(runtime, frozenset(), chat_id="456") is None
    assert "Geschenk" in telegram_app._check_new_reminder_card(runtime, frozenset(), chat_id="123").text
    runtime.store.add_reminder(ReminderRecord("ada-1", "telegram:456", "Tee", datetime(2026, 12, 30, tzinfo=UTC)))
    assert "Tee" in telegram_app._check_new_reminder_card(runtime, frozenset(), chat_id="456").text
