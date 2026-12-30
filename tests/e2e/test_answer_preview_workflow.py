"""A longer answer appears in Slack and Discord while the model still writes it. The apps are made up, the rest is real."""
import asyncio
import os
import threading
import time
from types import SimpleNamespace

import pytest

from tests.test_answer_preview import Chat

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")
FIRST = ("Ein Absatz über den Mond, der lang genug ist. " * 6).strip()
WHOLE = f"{FIRST}\n\nEin zweiter Absatz.\n\nDer Schluss."


@pytest.mark.parametrize("surface", ["slack", "discord"])
def test_the_first_paragraph_is_there_before_the_answer_is_finished(tmp_path, monkeypatch, surface):
    from nullion import discord_app, model_clients, slack_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import DiscordSettings, NullionSettings, SlackSettings
    from nullion.telegram_app import ChatOperatorService
    from tests.e2e.test_quoted_reply_review_and_cleanup import isolate, text
    from tests.workflow_provider_protocol import workflow_provider_reply

    runtime = isolate(tmp_path, monkeypatch)
    settings = NullionSettings(slack=SlackSettings(enabled=True, operator_user_id="U1"),
                               discord=DiscordSettings(enabled=True, operator_user_id="123456789012345678"))
    chat, waits, early = Chat(), threading.Event(), []

    class Model:
        def create(self, **kw):
            if (reply := workflow_provider_reply(kw, completion=True)) is not None:
                return reply
            tell = model_clients._tell_argument_reader
            tell("start")
            tell("feed", None, FIRST + "\n\nEin zwei")
            end = time.monotonic() + (5 if not early else 1)  # The rest is not written yet.
            while FIRST not in chat.seen.values() and time.monotonic() < end:
                waits.wait(.01)
            early.append(FIRST in chat.seen.values())
            return text(WHOLE)

    model = Model()
    service = ChatOperatorService(runtime=runtime, bot_token="123456:synthetic", operator_chat_id="123", settings=settings,
                                  model_client=model, agent_orchestrator=AgentOrchestrator(model_client=model))

    async def ask(number, words):
        if surface == "slack":
            await slack_app.handle_slack_message(service, settings, say=chat.say, client=chat,
                event={"user": "U1", "text": words, "channel": "D1", "channel_type": "im", "ts": f"{number}.1"})
        else:
            await discord_app.handle_discord_message(service, settings, SimpleNamespace(
                author=SimpleNamespace(id="123456789012345678", bot=False), content=words, id=str(number), channel=chat,
                attachments=[], guild=None))

    asyncio.run(ask(1, "Erzähl mir vom Mond."))
    assert early == [True] and list(chat.seen.values()) == [WHOLE]
    asyncio.run(ask(2, "/streaming off"))
    chat.seen.clear()
    asyncio.run(ask(3, "Erzähl mir noch einmal vom Mond."))
    assert early == [True, False] and list(chat.seen.values()) == [WHOLE]
