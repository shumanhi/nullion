"""Discord table selections through native messages and attachment delivery."""

import asyncio
import csv
import io
import json
import os
from types import SimpleNamespace

import pytest

from tests.e2e.test_tracker_status_delivery import setup
from tests.workflow_provider_protocol import is_tool_scope_request, workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize(("choice", "format_name"), [
    ("3", "csv"), (".json", "json"), ("1", "chat"), ("1", "partial_chat"),
])
def test_discord_table_choice_binds_the_acknowledged_offer(tmp_path, monkeypatch, choice, format_name):
    from nullion import discord_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.config import load_settings
    from nullion.messaging_adapters import list_platform_delivery_receipts
    from nullion.table_delivery import TableDeliveryScope
    from nullion.telegram_app import ChatOperatorService
    from nullion.turn_dispatch_graph import AsyncTurnDispatchTracker

    reject_later_chunk = format_name == "partial_chat"
    suffix = " " + "記録" * 70 if reject_later_chunk else ""
    authored = "| 区域 | 値 |\n|---|---|\n" + "\n".join(
        f"| 試料 {index} | {index + 42}{suffix} |" for index in range(20)
    )

    class Model:
        answer_calls = 0

        def create(self, **kwargs):
            if protocol := workflow_provider_reply(kwargs, completion=True):
                return protocol
            if is_tool_scope_request(kwargs):
                return {"stop_reason": "end_turn", "content": [{"type": "text", "text": '{"confidence":1}'}]}
            self.answer_calls += 1
            if self.answer_calls == 1:
                if callback := kwargs.get("text_delta_callback"):
                    callback("暫定結果")
                text = authored
            else:
                text = "そのメッセージには表の選択肢がありません。"
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": text}]}

    model = Model()
    _, runtime, _ = setup(tmp_path, monkeypatch, model)
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    settings = load_settings(env={
        "NULLION_DISCORD_OPERATOR_USER_ID": "123",
        "NULLION_DISCORD_ENABLED": "true",
    })
    service = ChatOperatorService(
        runtime=runtime, settings=settings, bot_token="123456:fixture", operator_chat_id="1",
        model_client=model, agent_orchestrator=AgentOrchestrator(model_client=model),
    )
    monkeypatch.setattr(discord_app, "GLOBAL_TURN_DISPATCH_TRACKER", AsyncTurnDispatchTracker())
    bot = SimpleNamespace(id=888, bot=True)
    user = SimpleNamespace(id=123, bot=False)

    class Sent:
        def __init__(self, channel, content):
            self.id = channel.id * 100 + len(channel.sent)
            self.channel = channel
            self.author = bot
            self.content = content
            self.deleted = False

        async def edit(self, *, content):
            self.content = content

        async def delete(self):
            self.deleted = True

    class RejectedDiscordMessage(RuntimeError):
        status = 403

    class Channel:
        def __init__(self, identity):
            self.id = identity
            self.sent = []
            self.uploads = []
            self.reject_after = None

        async def send(self, content=None, *, file=None):
            if self.reject_after is not None and len(self.sent) >= self.reject_after:
                raise RejectedDiscordMessage()
            sent = Sent(self, content)
            self.sent.append(sent)
            if file is not None:
                self.uploads.append((sent.id, file.filename, file.fp.read()))
            return sent

    origin, other = Channel(77), Channel(78)
    scope = TableDeliveryScope("discord", str(origin.id), str(user.id))

    def current_offer():
        return runtime.store.latest_conversation_event_after_reset(f"discord:{origin.id}:user:123", scope.event_type())

    def reference(sent):
        return SimpleNamespace(message_id=sent.id, channel_id=sent.channel.id, type=0, resolved=sent)

    async def turn(message_id, content, channel=origin, *, reply=None):
        message = SimpleNamespace(id=message_id, author=user, content=content, channel=channel, attachments=(),
                                  reference=reference(reply) if reply else None)
        await discord_app.handle_discord_message(service, settings, message, bot_user_id=bot.id)

    async def run():
        await turn(701, "結果一覧をお願いします。")
        prompt, = [message for message in origin.sent if not message.deleted]
        assert "1. Show the rows in chat" in prompt.content and "3. CSV file" in prompt.content
        assert "暫定結果" not in prompt.content and not origin.uploads
        offered = current_offer()
        assert offered["status"] == "offered" and offered["message_id"] == str(prompt.id)
        assert offered["request_id"] == "701" and str(prompt.id) != "701"

        unrelated = await other.send("別のメッセージ")
        await turn(702, choice, reply=unrelated)
        assert not origin.uploads and current_offer()["status"] == "offered"

        first_result = len(origin.sent)
        if reject_later_chunk:
            origin.reject_after = first_result + 1
        model_calls = model.answer_calls
        await turn(703, choice, reply=prompt)
        assert model.answer_calls == model_calls
        assert current_offer()["status"] == ("unconfirmed" if reject_later_chunk else "delivered")
        assert not other.uploads
        return origin.sent[first_result:]

    replies = asyncio.run(run())
    receipts = {row["request_id"]: row for row in list_platform_delivery_receipts() if row["channel"] == "discord"}
    assert receipts["701"]["message_id"] == current_offer()["message_id"]
    delivered = receipts["703"]
    if format_name in {"chat", "partial_chat"}:
        assert not origin.uploads and delivered["attachment_count"] == 0
        if reject_later_chunk:
            first, = replies
            assert delivered["status"] == "partial" and not delivered["text_delivered"]
            assert delivered["delivery_progress"]["message_ids"] == [str(first.id)]
        else:
            assert delivered["status"] == "succeeded" and delivered["text_delivered"]
            assert "試料 19" in "\n".join(message.content for message in replies)
        return

    (upload_id, filename, contents), = origin.uploads
    assert filename == f"results-table.{format_name}"
    expected_rows = [[f"試料 {index}", str(index + 42)] for index in range(20)]
    if format_name == "csv":
        assert list(csv.reader(io.StringIO(contents.decode()))) == [["区域", "値"], *expected_rows]
    else:
        assert json.loads(contents) == {"tables": [{"headers": ["区域", "値"], "rows": expected_rows}]}
    assert delivered["message_id"] == str(upload_id) and delivered["attachment_count"] == 1
