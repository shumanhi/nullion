"""Every chat app shows the words it understood from a voice message, and works on them."""
from __future__ import annotations

import asyncio
import threading
from types import SimpleNamespace

import pytest

from nullion import discord_app, slack_app, telegram_app
from nullion.config import DiscordSettings, NullionSettings, SlackSettings, load_settings
from nullion.runtime import bootstrap_persistent_runtime
from nullion.tools import ToolResult
from nullion.voice_messages import show_voice_message_text, voice_message_text

WORDS = "Перенеси стрижку на 15:00"


class Registry:
    def __init__(self, status="completed", text=WORDS):
        self.status, self.text, self.calls = status, text, []

    def get_spec(self, name):
        return object()

    def invoke(self, call):
        self.calls.append(call)
        return ToolResult(call.invocation_id, call.tool_name, self.status, {"text": self.text})


@pytest.mark.parametrize("text, words", [
    ("[BLANK_AUDIO]", None), (" (wind blowing) [Music]\n", None), ("[Music] Turn it off", "[Music] Turn it off"), ("Call Ana (my sister)", "Call Ana (my sister)")])
def test_sounds_without_words_are_no_request(voice, text, words):
    assert voice_message_text([voice], registry=Registry(text=text)) == words


class Registered(Exception):
    """Ends a request once the app has handed it over."""


@pytest.fixture
def voice(tmp_path):
    path = tmp_path / "clip.ogg"
    path.write_bytes(b"voice")
    return {"name": "clip.ogg", "path": str(path), "media_type": "audio/ogg", "source_kind": "voice"}


@pytest.fixture
def requests(monkeypatch):
    seen = []

    class Tracker:
        async def register(self, conversation_id, text, **kwargs):
            seen.append((text, list(kwargs["attachments"]), kwargs["sent_without_words"]))
            raise Registered

    for app in (slack_app, discord_app):
        monkeypatch.setattr(app, "GLOBAL_TURN_DISPATCH_TRACKER", Tracker())
    return seen


async def _slack(monkeypatch, registry, attachment, sent):
    async def download(*args, **kwargs):
        return (attachment,)

    async def say(text, **kwargs):
        sent.append((text, kwargs))
        return {"ok": True, "ts": "2"}

    monkeypatch.setattr(slack_app, "_download_slack_attachments", download)
    with pytest.raises(Registered):
        await slack_app.handle_slack_message(
            SimpleNamespace(runtime=SimpleNamespace(active_tool_registry=registry), model_client=None),
            NullionSettings(slack=SlackSettings(operator_user_id="U1")),
            event={"user": "U1", "channel": "D1", "channel_type": "im", "ts": "1", "thread_ts": "0", "text": ""},
            say=say)
    await asyncio.sleep(0)


async def _discord(monkeypatch, registry, attachment, sent):
    async def download(*args, **kwargs):
        return (attachment,)

    async def send(text, **kwargs):
        sent.append((text, kwargs))
        return SimpleNamespace(id=2)

    monkeypatch.setattr(discord_app, "_download_discord_attachments", download)
    message = SimpleNamespace(id=1, content="", author=SimpleNamespace(id="U1", bot=False),
                              channel=SimpleNamespace(id=5, send=send), created_at=None)
    with pytest.raises(Registered):
        await discord_app.handle_discord_message(
            SimpleNamespace(runtime=SimpleNamespace(active_tool_registry=registry), model_client=None),
            NullionSettings(discord=DiscordSettings(operator_user_id="U1")), message)
    await asyncio.sleep(0)


@pytest.mark.asyncio
@pytest.mark.parametrize("app", [_slack, _discord])
async def test_app_shows_and_uses_the_words(app, monkeypatch, voice, requests):
    sent = []
    await app(monkeypatch, Registry(), voice, sent)
    assert [text for text, _ in sent] == [f"🎤 “{WORDS}”"]
    assert requests == [(WORDS, [], False)]
    if app is _slack:
        assert sent[0][1]["thread_ts"] == "0"


@pytest.mark.asyncio
@pytest.mark.parametrize("app", [_slack, _discord])
@pytest.mark.parametrize("change", ["uploaded_file", "failed"])
async def test_other_audio_stays_an_attachment(app, change, monkeypatch, voice, requests):
    sent = []
    registry = Registry(status="failed" if change == "failed" else "completed")
    if change == "uploaded_file":
        voice.pop("source_kind")
    await app(monkeypatch, registry, voice, sent)
    assert sent == []
    assert requests[0][1:] == ([voice], True)


@pytest.mark.asyncio
@pytest.mark.parametrize("replies_to_photo", [False, True])
async def test_telegram_shows_the_words_before_the_answer(monkeypatch, tmp_path, voice, replies_to_photo):
    runtime = bootstrap_persistent_runtime(tmp_path / "voice.db")
    runtime.active_tool_registry = Registry()
    service = telegram_app.ChatOperatorService(
        runtime=runtime, bot_token="123456:abcdefghijklmnopqrstuvwxyz", operator_chat_id="123",
        settings=load_settings(env={
            "NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
            "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123", "NULLION_TELEGRAM_CHAT_ENABLED": "true"}))
    sent, handled = [], []

    async def download(*args, **kwargs):
        return [voice]

    photo = {"name": "photo.png", "path": str(tmp_path / "photo.png"), "media_type": "image/png", "source_kind": "photo"}

    async def quoted(*args, **kwargs):
        return [photo] if replies_to_photo else []

    async def deliver(message, reply, **kwargs):
        sent.append(reply)

    async def reply_text(text, **kwargs):
        sent.append(text)
        assert kwargs["do_quote"] is True and "parse_mode" not in kwargs
        return SimpleNamespace(message_id=9)

    async def send_action(*args, **kwargs):
        return None

    def handle(service, update, **kwargs):
        handled.append(kwargs)
        return "Moved."

    monkeypatch.setattr(telegram_app, "_download_telegram_attachments", download)
    monkeypatch.setattr(telegram_app, "_telegram_reply_attachments", quoted)
    monkeypatch.setattr(telegram_app, "_deliver_reply", deliver)
    monkeypatch.setattr(telegram_app, "_call_handle_update_with_activity", handle)
    message = SimpleNamespace(
        text=None, caption=None, message_id=42, date=None, reply_text=reply_text,
        from_user=SimpleNamespace(id=123, first_name="Ada", last_name="", username=None),
        chat=SimpleNamespace(id=123, type="private", send_action=send_action))
    update = SimpleNamespace(update_id=7, message=message)
    # Telegram may deliver one update twice at the same moment, and the chat must not stand still meanwhile.
    loop_ran = threading.Event()

    def slow_invoke(call):
        assert loop_ran.wait(5), "the event loop was blocked by the transcription"
        return Registry().invoke(call)

    runtime.active_tool_registry.invoke = slow_invoke

    async def other_chat():
        await asyncio.sleep(0.05)
        loop_ran.set()

    await asyncio.gather(service.on_message(update, SimpleNamespace(bot=None)),
                         service.on_message(update, SimpleNamespace(bot=None)), other_chat())
    assert sent == [f"🎤 “{WORDS}”", "Moved."]
    assert handled[0]["text_override"] == WORDS
    assert list(handled[0]["attachments"] or []) == ([photo] if replies_to_photo else [])

    # A later copy changes nothing either.
    await service.on_message(update, SimpleNamespace(bot=None))
    assert len(sent) == 2


def test_a_failed_notice_never_reaches_the_request():
    async def run():
        async def send(text):
            raise RuntimeError("offline")

        await show_voice_message_text(WORDS, send)

    asyncio.run(run())


def test_only_a_single_voice_message_becomes_the_request(voice):
    registry = Registry()
    assert voice_message_text([voice], registry=registry, principal_id="user:7") == WORDS
    assert registry.calls[0].principal_id == "user:7"
    assert voice_message_text([voice, voice], registry=registry) is None
    assert voice_message_text([voice], registry=Registry(text=" ")) is None
    assert voice_message_text([voice], registry=None) is None
