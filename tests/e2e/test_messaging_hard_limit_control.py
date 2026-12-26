import asyncio
import os
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from tests.e2e.test_scheduled_report_completion import setup_runtime

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")


@pytest.mark.parametrize("platform", ["slack", "discord"])
@pytest.mark.parametrize("card_ack", ["confirmed", "unknown", "rejected"])
def test_native_hard_limit_card_keeps_the_completed_file_and_its_own_message_id(
        tmp_path, monkeypatch, platform, card_ack):
    from nullion import discord_app, slack_app
    from nullion.agent_orchestrator import TurnResult
    from nullion.agent_turn_limits import store_hard_limit_approval
    from nullion.approval_markers import TOOL_APPROVAL_REQUESTED_MARKER
    from nullion.artifacts import artifact_root_for_principal
    from nullion.chat_operator import handle_chat_operator_message
    from nullion.config import load_settings
    from nullion.messaging_adapters import list_platform_delivery_receipts
    from nullion.messaging_turn_graph import PlatformChatResponse
    from nullion.research_budget import capture_research_scope
    from nullion.tools import ToolRegistry
    from nullion.turn_dispatch_graph import AsyncTurnDispatchTracker

    runtime = setup_runtime(tmp_path, monkeypatch)
    settings = load_settings(env={"NULLION_SLACK_OPERATOR_USER_ID": "U1", "NULLION_SLACK_ENABLED": "true",
                                  "NULLION_DISCORD_OPERATOR_USER_ID": "123", "NULLION_DISCORD_ENABLED": "true"})
    user_id = "U1" if platform == "slack" else "123"
    principal = f"{platform}:{user_id}"
    source = Path(artifact_root_for_principal(principal)) / "findings.txt"
    source.parent.mkdir(parents=True, exist_ok=True)
    source.write_text("確認済みの成果物")
    request = "確認済みの資料をまとめてください。"
    progress = "既に確認した記録 " * 280
    approval_id = None

    def respond(text, chat_id, message_id, request_id, table_delivery_scope=None, reply_context=None, **kwargs):
        nonlocal approval_id
        if text != request:
            reply = handle_chat_operator_message(runtime, text, chat_id=chat_id, settings=settings,
                message_id=message_id, request_id=request_id, reply_context=reply_context,
                delivery_scope=table_delivery_scope)
            return PlatformChatResponse(reply)
        result = TurnResult(message_id, None, budget_continuation_scope=capture_research_scope(ToolRegistry()),
            budget_continuation_request=request, response_presentation={"tool_limit_evidence": progress})
        approval_id = store_hard_limit_approval(runtime, result=result, conversation_id=chat_id,
            message=f"/chat {request}", tool_result_count=1, current_max_iterations=2, request_id=request_id,
            messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": request}]}],
            resume_state={"conversation_turn_id": message_id})
        runtime.store.add_conversation_event({"conversation_id": chat_id, "event_type": "conversation.chat_turn",
            "turn_id": message_id, "user_message": request, "response_fulfilled": False})
        marker = f"{TOOL_APPROVAL_REQUESTED_MARKER}: {approval_id}"
        return PlatformChatResponse(marker, artifact_paths=[str(source)], suspended_for_approval=True,
                                    approval_id=approval_id)

    service = SimpleNamespace(runtime=runtime, settings=settings, handle_text_request=respond)
    monkeypatch.setattr(slack_app, "GLOBAL_TURN_DISPATCH_TRACKER", AsyncTurnDispatchTracker())
    monkeypatch.setattr(discord_app, "GLOBAL_TURN_DISPATCH_TRACKER", AsyncTurnDispatchTracker())
    bot = SimpleNamespace(id=888, bot=True)
    wire = []
    uploads = []

    class Rejected(RuntimeError):
        status = 400

    def record(text):
        sent = SimpleNamespace(id=800 + len(wire), content=text, author=bot, channel=channel)
        wire.append(sent)
        if text and "This request reached its tool limit." in text:
            assert uploads, "The continuation must not appear before the retained file is sent."
            if card_ack == "unknown":
                raise httpx.ReadTimeout("Card accepted before its response was lost")
            if card_ack == "rejected":
                raise Rejected()
        return sent

    class Channel:
        id = 77
        type = "private"

        async def send(self, content=None, *, file=None):
            if file is not None:
                uploads.append((file.fp.read(), content))
            assert len(content or "") <= 2000
            return record(content)

    channel = Channel()

    async def say(text, **kwargs):
        assert kwargs.get("thread_ts") == "10.5"
        sent = record(text)
        return {"ok": True, "ts": str(sent.id)}

    async def upload(**kwargs):
        uploads.append((Path(kwargs["file"]).read_bytes(), kwargs.get("initial_comment")))
        return {"ok": True, "files": [{"id": "separate-file"}]}

    slack_client = SimpleNamespace(files_upload_v2=upload)

    async def turn(text, message_id, *, reply_to=None):
        if platform == "slack":
            await slack_app.handle_slack_message(service, settings, say=say, client=slack_client,
                event={"user": user_id, "channel": "D1", "text": text, "ts": message_id, "thread_ts": "10.5"})
        else:
            reference = (SimpleNamespace(message_id=reply_to.id, channel_id=channel.id, type=0, resolved=reply_to)
                         if reply_to else None)
            await discord_app.handle_discord_message(service, settings, bot_user_id=bot.id,
                message=SimpleNamespace(id=message_id, author=SimpleNamespace(id=123, bot=False),
                    content=text, channel=channel, guild=None, attachments=(), reference=reference))

    async def run():
        await turn(request, "501")
        card, = [sent for sent in wire if "This request reached its tool limit." in (sent.content or "")]
        assert "1. Continue" in card.content and "2. Stop" in card.content
        assert len(card.content) < 1000 and "既に確認した記録" not in card.content
        uploaded, = uploads
        assert uploaded[0] == source.read_bytes()
        if platform == "slack":
            assert uploaded[1].count("既に確認した記録") == 280
        else:
            assert uploaded[1] is None
            assert "".join(sent.content or "" for sent in wire).count("既に確認した記録") == 280
        bound = [row for row in list_platform_delivery_receipts() if row.get("hard_limit_approval_id") == approval_id]
        if card_ack == "confirmed":
            receipt, = bound
            assert receipt["message_id"] == str(card.id) and receipt["attachment_count"] == 0
            if platform == "slack":
                assert receipt["hard_limit_topic_id"] == "10.5"
            await turn("2", "502", reply_to=card if platform == "discord" else None)
        else:
            assert not bound
            recovery, = [sent for sent in wire if "The budget card could not be confirmed." in (sent.content or "")]
            assert f"/approve {approval_id}" in recovery.content
            await turn(f"/approve {approval_id} 2", "502")
        assert runtime.store.get_approval_request(approval_id).status.value == "denied"
        assert runtime.store.get_suspended_turn(approval_id) is None

    asyncio.run(run())
