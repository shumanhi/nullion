"""The line about a running request is small in each chat app and never doubles."""
import asyncio
from types import SimpleNamespace

import pytest

from nullion.discord_app import _discord_status_line
from nullion.slack_app import _slack_status_line
from nullion.telegram_transport import TelegramStatusLine


class Chat:
    """A Telegram message whose bot answers a rich message with a receipt or the given error."""

    def __init__(self, error=None, topic=None):
        self.chat, self.error, self.calls = SimpleNamespace(id=77), error, []
        self.message_thread_id, self.is_topic_message = topic, topic is not None

    def get_bot(self):
        return self

    async def do_api_request(self, endpoint, *, api_kwargs, return_type):
        self.calls.append((endpoint, api_kwargs))
        if self.error is not None:
            raise self.error
        return self

    async def reply_text(self, text, **options):
        self.calls.append((text, options))
        return self

    async def edit_text(self, text, **options):
        self.calls.append((text, options))


def rich(words):
    return {"html": f"<footer><sub>{words}</sub></footer>", "skip_entity_detection": True}


def test_telegram_line_is_small_and_silent_and_shows_words_literally():
    chat = Chat(topic=5)
    line = TelegramStatusLine(chat)

    async def run():
        sent = await line.send("🔔 確認中 · 1")
        assert await line.edit(sent, "🔔 “a < b & c”\n二")
    asyncio.run(run())

    assert chat.calls == [
        ("sendRichMessage", {"chat_id": 77, "rich_message": rich("確認中 · 1"), "disable_notification": True,
                             "message_thread_id": 5}),
        (None, {"api_kwargs": {"rich_message": rich("“a &lt; b &amp; c”<br>二")}})]


@pytest.mark.parametrize("error", ["BadRequest", "EndPointNotFound", "InvalidToken"])
def test_refused_telegram_line_becomes_one_ordinary_silent_message(error):
    import telegram.error
    chat = Chat(getattr(telegram.error, error)("refused"))
    line = TelegramStatusLine(chat)

    async def run():
        await line.edit(await line.send("🔔 確認中"), "🔔 確認中 · 2")
    asyncio.run(run())

    assert [call[0] for call in chat.calls] == ["sendRichMessage", "🔔 確認中", "🔔 確認中 · 2"]
    assert chat.calls[1][1]["disable_notification"] is True


def test_unclear_telegram_failure_sends_no_second_message():
    from telegram.error import TimedOut
    chat = Chat(TimedOut())
    with pytest.raises(TimedOut):
        asyncio.run(TelegramStatusLine(chat).send("🔔 確認中"))
    assert len(chat.calls) == 1


def test_slack_and_discord_use_their_own_small_style():
    assert _slack_status_line("🔔 **確認中** · 1") == {"text": "🔔 *確認中* · 1", "blocks": [
        {"type": "context", "elements": [{"type": "mrkdwn", "text": "*確認中* · 1"}]}]}
    assert _discord_status_line("🔔 **確認中**\n\n二") == "-# **確認中**\n\n-# 二"
