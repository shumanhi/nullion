"""The real Telegram handler: a change stops the running request, and its notice says so."""
import asyncio
import json
import os
import threading
from types import SimpleNamespace

import pytest

from nullion.agent_orchestrator import AgentOrchestrator
from nullion.config import load_settings
from nullion.telegram_app import ChatOperatorService
from tests.e2e.test_tracker_status_delivery import setup
from tests.telegram_status_line import edited_words, status_line_bot
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


def changing_model(change, first, second, calls, *, named=True, effect="revise", seen=None):
    class Model:
        def create(self, **kwargs):
            context = json.dumps(kwargs.get("messages", []), ensure_ascii=False)
            if "allowed_target_indexes" in context:
                return {"content": [{"type": "text", "text": json.dumps({"effect": effect, "confidence": .94,
                    "relationship": "follow_up", "target_index": 0, "target_is_explicit": named})}]}
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            changed = change in context
            if "列車" not in context:
                return {"stop_reason": "end_turn", "content": [{"type": "text", "text": "こんにちは。"}]}
            calls.append(changed)
            if seen is not None:
                seen.append(json.dumps(kwargs.get("system", ""), ensure_ascii=False, default=str) + context)
            (second if changed else first).wait(30)
            return {"stop_reason": "end_turn", "content": [{"type": "text",
                "text": "NEW_ANSWER 10:12" if changed else "OLD_ANSWER 9:47"}]}

    return Model()


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["For tomorw", "Für morgen", "明日"])
@pytest.mark.parametrize("named", [True, False])
@pytest.mark.parametrize("effect,working", [("revise", False), ("continue", False), ("continue", True),
    ("continue", "answered")])
async def test_only_the_changed_request_answers(tmp_path, monkeypatch, change, named, effect, working):
    """A change stops the running request, and an addition joins it. Once work has begun, an addition waits instead."""
    from nullion import request_progress, turn_dispatch_graph

    if working is True:
        class Work(turn_dispatch_graph.RunningWork):
            def __init__(self):
                super().__init__()
                self.begin_work()

        monkeypatch.setattr(turn_dispatch_graph, "RunningWork", Work)

    monkeypatch.setattr(request_progress, "STOPPED_STATUS_SECONDS", 1)
    first, second = threading.Event(), threading.Event()
    calls, seen, sending = [], [], asyncio.Event()
    if working == "answered":
        first.set()

    model = changing_model(change, first, second, calls, named=named, effect=effect, seen=seen)
    _, runtime, _db = setup(tmp_path, monkeypatch, model)
    settings = load_settings(env={"NULLION_TELEGRAM_OPERATOR_CHAT_ID": "42", "NULLION_TELEGRAM_CHAT_ENABLED": "true",
        "NULLION_TASK_PLANNER_FEED_MODE": "off"})
    service = ChatOperatorService(runtime=runtime, settings=settings, bot_token="123456:fixture",
        operator_chat_id="42", model_client=model, agent_orchestrator=AgentOrchestrator(model_client=model))
    actor, bot = SimpleNamespace(id=42, is_bot=False), SimpleNamespace(id=123456, is_bot=True)
    chat = SimpleNamespace(id=42, type="private")

    async def nothing(*args, **kwargs):
        return True

    chat.send_action = nothing
    screen = []

    class Shown:
        def __init__(self, owner, text):
            self.owner, self.text, self.message_id, self.chat, self.from_user = owner, text, 100 + len(screen), chat, bot

        async def edit_text(self, text, **kwargs):
            self.text = edited_words(text, kwargs)
            return self

        async def delete(self):
            screen.remove(self)

    class Message:
        reply_to_message = None
        is_topic_message = False

        def get_bot(self):
            return status_line_bot(self.reply_text)

        def __init__(self, text, identity):
            self.text, self.message_id, self.chat, self.from_user = text, identity, chat, actor

        async def reply_text(self, text, **kwargs):
            if working == "answered" and "OLD_ANSWER" in text:
                sending.set()
                await asyncio.sleep(1)
            shown = Shown(self.message_id, text)
            screen.append(shown)
            return shown

    def send(text, identity):
        return asyncio.create_task(service.on_message(SimpleNamespace(update_id=identity, message=Message(text, identity),
            effective_chat=chat, effective_user=actor), SimpleNamespace(bot=bot)))

    async def until(condition):
        for _ in range(300):
            if condition():
                return
            await asyncio.sleep(.05)
        pytest.fail(str([(shown.owner, shown.text) for shown in screen]))

    def of(owner):
        return [shown.text for shown in screen if shown.owner == owner]

    try:
        if not named:
            await asyncio.wait_for(send("こんにちは", 9), 30)
        trains = send("今日の列車", 10)
        if working == "answered":
            # The finished answer is on its way to the chat when the message comes, and it stays.
            await asyncio.wait_for(sending.wait(), 30)
            second.set()
            await asyncio.wait_for(asyncio.gather(trains, send(change, 11)), 30)
            assert any("OLD_ANSWER" in text for text in of(10)) and any("NEW_ANSWER" in text for text in of(11))
            return
        await until(lambda: calls and of(10))
        changed = send(change, 11)
        if working:
            await until(lambda: any("finish the current request first" in text for text in of(11)))
            assert True not in calls
            first.set()
            await until(lambda: True in calls)
            second.set()
            await asyncio.wait_for(asyncio.gather(trains, changed), 30)
            assert any("OLD_ANSWER" in text for text in of(10)) and any("NEW_ANSWER" in text for text in of(11))
            assert "without knowing its answer" in seen[-1]
            return
        # At once: the model call of the old request has not even returned yet.
        await until(lambda: change in of(10)[0])
        assert not first.is_set()
        await until(lambda: True in calls and of(11))
        second.set()
        await asyncio.wait_for(asyncio.gather(trains, changed), 30)
        # Then the old notice goes, and only the changed request is left.
        await until(lambda: not of(10))
    finally:
        first.set()
        second.set()
    assert any("NEW_ANSWER" in text for text in of(11))
    assert not any("OLD_ANSWER" in shown.text for shown in screen)


def test_web_shows_the_status_for_a_moment_and_then_only_the_changed_request(tmp_path, monkeypatch):
    from playwright.sync_api import expect

    from nullion import request_progress
    from tests.e2e.test_web_surface_contracts import _UvicornThread, _free_port, _open_page

    monkeypatch.setattr(request_progress, "STOPPED_STATUS_SECONDS", 2)
    first, second, calls, change = threading.Event(), threading.Event(), [], "明日"
    model = changing_model(change, first, second, calls)
    app, _runtime, _db = setup(tmp_path, monkeypatch, model)
    with _UvicornThread(app, _free_port()) as server:
        playwright, browser, page, errors = _open_page(server.base_url)
        try:
            page.wait_for_function("() => _chatSaveEnabled === true", timeout=10000)
            rows = page.locator("#messages .msg.bot")
            before = rows.count()

            def send(text):
                page.locator("#user-input").fill(text)
                page.locator("#user-input").press("Enter")

            def until(condition):
                for _ in range(400):
                    if condition():
                        return
                    page.wait_for_timeout(50)
                pytest.fail(str((calls, rows.all_text_contents())))

            send("今日の列車")
            until(lambda: calls)
            send(change)
            until(lambda: True in calls)
            first.set()
            status = page.locator("#messages .msg.bot", has_text="Stopped.")
            expect(status).to_have_count(1, timeout=10000)
            expect(status).to_contain_text(change)
            expect(status).to_have_count(0, timeout=10000)
            second.set()
            expect(page.locator("#messages")).to_contain_text("NEW_ANSWER", timeout=20000)
            expect(rows).to_have_count(before + 1)
            assert "OLD_ANSWER" not in page.locator("#messages").inner_text()
            assert not errors
        finally:
            first.set()
            second.set()
            browser.close()
            playwright.stop()
