"""Slack and Discord show the beginning of an answer, and the finished one arrives once and whole whatever the app does."""
import asyncio
from itertools import count
from types import SimpleNamespace
import time

import httpx
import pytest

from nullion import answer_preview, discord_app, messaging_adapters, slack_app
from nullion.config import NullionSettings, SlackSettings
from tests.test_slack_discord_platform_delivery import FakeDispatchTracker

FIRST, MORE, WHOLE = "Erster Absatz.", "Erster Absatz.\n\nZweiter.", "Erster Absatz.\n\nZweiter.\n\nSchluss."


class Refused(RuntimeError):
    status_code = 400


class Chat:
    """What a reader sees, by message, behind the calls of either app."""

    def __init__(self, on_edit=None):
        self.seen, self.sent, self.edits, self.topics = {}, [], 0, []
        self.on_edit, self.ids = on_edit, count(1)
        self.id = "C1"

    async def _put(self, text):
        self.seen[key := str(next(self.ids))] = text
        self.sent.append(text)
        return key

    async def _change(self, key, text):
        self.edits += 1
        if self.on_edit is not None:
            await self.on_edit()
        self.seen[key] = text

    async def _take(self, key):
        del self.seen[key]

    async def chat_postMessage(self, *, text, **options):
        self.topics.append(options.get("thread_ts"))
        return {"ok": True, "ts": await self._put(text)}

    async def chat_update(self, *, ts, text, **_):
        await self._change(ts, text)
        return {"ok": True}

    async def chat_delete(self, *, ts, **_):
        await self._take(ts)
        return {"ok": True}

    async def say(self, text, **options):
        return await self.chat_postMessage(text=text, **options)

    async def send(self, text):
        key = await self._put(text)

        async def edit(*, content):
            await self._change(key, content)

        async def delete():
            await self._take(key)
        return SimpleNamespace(id=key, edit=edit, delete=delete)


async def ask(surface, monkeypatch, chat, work, reply=WHOLE):
    """Run one request. ``work`` gets a function that shows a text and one that waits for what the reader sees."""
    app, tracker = {"slack": slack_app, "discord": discord_app}[surface], FakeDispatchTracker()

    async def no_files(*args, **kwargs):
        return []

    def run(service, ingress, *, activity_callback, **kwargs):
        def until(there):
            end = time.monotonic() + 8
            while not there():
                assert time.monotonic() < end, chat.seen
                time.sleep(.005)
        work(lambda text: activity_callback({"status_kind": "answer_preview", "text": text}), until, tracker.registration)
        return SimpleNamespace(reply=reply, delivery_contract=None)

    monkeypatch.setattr(app, "GLOBAL_TURN_DISPATCH_TRACKER", tracker)
    monkeypatch.setattr(app, f"_download_{surface}_attachments", no_files)
    monkeypatch.setattr(app, "handle_messaging_ingress_result", run)
    monkeypatch.setattr(messaging_adapters, "record_platform_delivery_receipt", lambda receipt: None)
    if surface == "slack":
        await app.handle_slack_message(SimpleNamespace(), NullionSettings(slack=SlackSettings(operator_user_id="U1")),
            event={"user": "U1", "text": "Frage", "channel": "C1", "ts": "1.1", "thread_ts": "1.0"}, say=chat.say, client=chat)
    else:
        monkeypatch.setattr(app, "require_authorized_ingress", lambda ingress, settings: True)
        await app.handle_discord_message(SimpleNamespace(), NullionSettings(), SimpleNamespace(
            author=SimpleNamespace(id="D1", bot=False), content="Frage", id="M1", channel=chat, attachments=[]))


def shown(chat, text):
    return lambda: text in chat.seen.values()


both = pytest.mark.parametrize("surface", ["slack", "discord"])


@both
@pytest.mark.asyncio
async def test_one_message_grows_into_the_finished_answer(surface, monkeypatch):
    chat = Chat()

    def work(show, until, _):
        for text in (FIRST, MORE):
            show(text)
            until(shown(chat, text))
    await ask(surface, monkeypatch, chat, work)
    assert list(chat.seen.values()) == [WHOLE] and chat.sent == [FIRST] and chat.edits == 2
    assert surface == "discord" or chat.topics == ["1.0"]


@both
@pytest.mark.asyncio
async def test_an_answer_too_long_for_one_message_arrives_as_usual_and_the_beginning_goes(surface, monkeypatch):
    chat, long = Chat(), FIRST + "\n\n" + "Wort " * 900 + "Ende."

    def work(show, until, _):
        show(FIRST)
        until(shown(chat, FIRST))
        show(long)  # Too long to change the message to it, so the beginning stays for now.
    await ask(surface, monkeypatch, chat, work, reply=long)
    assert chat.edits == 0 and FIRST not in chat.seen.values()
    assert " ".join(" ".join(chat.seen.values()).split()) == " ".join(long.split())


@both
@pytest.mark.parametrize("problem", [Refused("no"), httpx.ReadTimeout("The answer to the change got lost")])
@pytest.mark.asyncio
async def test_a_failed_change_ends_the_preview_and_the_answer_arrives_once(surface, problem, monkeypatch):
    async def fail():
        raise problem
    chat = Chat(fail)

    def work(show, until, _):
        show(FIRST)
        until(shown(chat, FIRST))
        show(MORE)
        until(lambda: chat.edits)
        show(MORE + "\n\nDritter.")
    await ask(surface, monkeypatch, chat, work)
    # One more try for the finished answer, then a message of its own.
    assert chat.edits == 2 and list(chat.seen.values()) == [WHOLE]


@pytest.mark.asyncio
async def test_slack_says_no_to_the_change_and_to_the_removal_and_the_whole_answer_still_arrives_once(monkeypatch):
    from slack_sdk.errors import SlackApiError
    from slack_sdk.web import SlackResponse

    async def refuse(**_):
        raise SlackApiError("no", SlackResponse(client=None, http_verb="POST", api_url="", req_args={}, headers={},
                                                data={"ok": False, "error": "cant_update_message"}, status_code=200))
    chat = Chat(refuse)
    monkeypatch.setattr(chat, "chat_delete", refuse)

    def work(show, until, _):
        show(FIRST)
        until(shown(chat, FIRST))
    await ask("slack", monkeypatch, chat, work)
    assert chat.edits == 1 and list(chat.seen.values()) == [FIRST, WHOLE]


@both
@pytest.mark.asyncio
async def test_a_change_that_hangs_neither_holds_the_answer_back_nor_overwrites_it(surface, monkeypatch):
    release = asyncio.Event()
    chat = Chat(release.wait)
    monkeypatch.setattr(answer_preview, "_WAIT_SECONDS", .05)

    def work(show, until, _):
        show(FIRST)
        until(shown(chat, FIRST))
        show(MORE)
        until(lambda: chat.edits)
    await ask(surface, monkeypatch, chat, work)
    assert list(chat.seen.values()) == [FIRST, WHOLE]
    release.set()
    while answer_preview._REMOVALS:
        await asyncio.sleep(.01)
    assert list(chat.seen.values()) == [WHOLE]


@both
@pytest.mark.asyncio
async def test_a_beginning_that_was_not_the_answer_is_taken_back(surface, monkeypatch):
    chat = Chat()

    def work(show, until, _):
        show(FIRST)
        until(shown(chat, FIRST))
        show("")
        until(lambda: not chat.seen)
        show(MORE)
    await ask(surface, monkeypatch, chat, work)
    assert chat.sent == [FIRST, WHOLE] and list(chat.seen.values()) == [WHOLE]


@both
@pytest.mark.asyncio
async def test_a_request_that_another_one_replaced_leaves_nothing_behind(surface, monkeypatch):
    chat = Chat()

    def work(show, until, registration):
        show(FIRST)
        until(shown(chat, FIRST))
        registration.superseded = True
        registration.publication_gate.revoke()
    await ask(surface, monkeypatch, chat, work)
    assert not chat.seen and chat.sent == [FIRST]
