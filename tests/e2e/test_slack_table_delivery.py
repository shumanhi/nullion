"""Slack table presentation through the real chat and delivery workflow."""

import asyncio
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from tests.e2e.test_tracker_status_delivery import setup
from tests.workflow_provider_protocol import workflow_provider_reply

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E")


@pytest.mark.parametrize("delivery", [
    "native", "native_large", "native_format_rejected", "existing_thread_export", "offer_thread_export", "partial_rows",
])
def test_slack_table_delivery_reaches_the_original_channel_and_thread(tmp_path, monkeypatch, delivery):
    from nullion import slack_app
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.chat_store import get_chat_store
    from nullion.config import load_settings
    from nullion.messaging_adapters import list_platform_delivery_receipts
    from nullion.table_delivery import TableDeliveryScope
    from nullion.telegram_app import ChatOperatorService
    from nullion.turn_dispatch_graph import AsyncTurnDispatchTracker

    native_accepted = delivery in {"native", "native_large"}
    row_count = {"native": 2, "partial_rows": 70}.get(delivery, 20)
    repeated_text = {"native": 0, "native_large": 100, "native_format_rejected": 100}
    extra = "記録" * repeated_text.get(delivery, 400)
    authored = "| 区域 | 値 |\n|---|---|\n" + "\n".join(
        f"| 試料 {index} | {index + 42} {extra} |" for index in range(row_count)
    )
    answers = []

    class Model:
        def create(self, **kwargs):
            protocol = workflow_provider_reply(kwargs, completion=True)
            if protocol is not None:
                return protocol
            answers.append(kwargs)
            return {"stop_reason": "end_turn", "content": [{"type": "text", "text": authored}]}

    model = Model()
    _, runtime, _ = setup(tmp_path, monkeypatch, model)
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    settings = load_settings(env={"NULLION_SLACK_OPERATOR_USER_ID": "U1", "NULLION_SLACK_ENABLED": "true"})
    service = ChatOperatorService(
        runtime=runtime, settings=settings, bot_token="123456:fixture", operator_chat_id="1",
        model_client=model, agent_orchestrator=AgentOrchestrator(model_client=model),
    )
    monkeypatch.setattr(slack_app, "GLOBAL_TURN_DISPATCH_TRACKER", AsyncTurnDispatchTracker())
    posts = []
    replies = []
    uploads = []

    async def post(**kwargs):
        posts.append(kwargs)
        if kwargs.get("blocks") and delivery == "native_format_rejected":
            return {"ok": False, "error": "invalid_blocks"}
        return {"ok": True, "ts": "10.120"}

    async def say(text, **kwargs):
        replies.append((text, kwargs))
        if delivery == "partial_rows" and len(replies) > 1:
            if len(replies) == 2:
                return {"ok": True, "ts": "10.122"}
            return {"ok": False, "error": "msg_too_long"}
        return {"ok": True, "ts": "10.121"}

    async def upload(**kwargs):
        uploads.append({**kwargs, "bytes": Path(kwargs["file"]).read_bytes()})
        return {"ok": True, "files": [{"id": "F1"}]}

    client = SimpleNamespace(chat_postMessage=post, files_upload_v2=upload)
    origin_thread = None if delivery == "offer_thread_export" else "10.100"
    scope = TableDeliveryScope("slack", "C1", "U1", origin_thread)

    async def send(turn, message, thread):
        event = {"user": "U1", "channel": "C1", "text": message, "ts": turn, "event_ts": turn}
        if thread:
            event["thread_ts"] = thread
        await slack_app.handle_slack_message(service, settings, event=event, say=say, client=client)

    async def run():
        await send("10.101", "結果一覧をお願いします。", origin_thread)
        if native_accepted:
            return
        offer = runtime.store.latest_conversation_event_after_reset("slack:C1:user:U1", scope.event_type())
        assert offer and offer["status"] == "offered" and offer["message_id"] == "10.121", replies
        shown = [event for event in runtime.store.list_conversation_events("slack:C1:user:U1",
            event_types=(scope.event_type(),)) if event["status"] == "prepared"]
        assert len(shown) == 1 and "HTML file" in shown[0]["shown_text"]
        selection = "1" if delivery == "partial_rows" else "2"
        await send("10.102", selection, origin_thread or offer["message_id"])

    asyncio.run(run())

    receipts = list_platform_delivery_receipts()
    history = get_chat_store().load_messages("slack:C1:user:U1")
    assert len(answers) == 1
    native_posts = [post for post in posts if post.get("blocks")]
    if native_accepted:
        native_post, = native_posts
        assert native_post["channel"] == "C1" and native_post["thread_ts"] == origin_thread
        block, = native_post["blocks"]
        assert block["type"] == "markdown" and "| 試料 1 | 43" in block["text"]
        if delivery == "native":
            assert "試料 1" in native_post["text"] and "43" in native_post["text"]
        else:
            assert "HTML file" not in (native_post.get("text") or "")
        assert runtime.store.latest_conversation_event_after_reset("slack:C1:user:U1", scope.event_type()) is None
        assert not replies and not uploads
        receipt, = receipts
        assert receipt["status"] == "succeeded" and receipt["message_id"] == "10.120"
        assert receipt["delivered_text"] == block["text"].strip()
        assert [row["text"] for row in history if row["role"] == "bot"] == [receipt["delivered_text"]]
    elif delivery == "partial_rows":
        assert len(replies) == 3 and not native_posts and not uploads
        assert "試料 0" in replies[1][0] and "試料 69" in replies[2][0]
        assert all(reply[1] == {"thread_ts": origin_thread} for reply in replies)
        receipt = receipts[0]
        assert receipt["status"] == "partial" and receipt["message_id"] == "10.122"
        choice = runtime.store.latest_conversation_event_after_reset("slack:C1:user:U1", scope.event_type())
        assert choice["status"] == "unconfirmed"
    else:
        assert len(native_posts) == int(delivery == "native_format_rejected")
        reply, = replies
        assert "1. Show the rows in chat" in reply[0] and "2. HTML file" in reply[0]
        assert reply[1] == ({"thread_ts": origin_thread} if origin_thread else {})
        attachment, = uploads
        assert attachment["channel"] == "C1" and attachment["thread_ts"] == (origin_thread or "10.121")
        assert attachment["filename"].endswith(".html") and b"<table>" in attachment["bytes"]
        assert "試料 19".encode() in attachment["bytes"]
        assert receipts[0]["status"] == "succeeded" and receipts[0]["attachment_count"] == 1
        choice = runtime.store.latest_conversation_event_after_reset("slack:C1:user:U1", scope.event_type())
        assert choice["status"] == "delivered"
        if delivery == "native_format_rejected":
            prompt = receipts[1]["delivered_text"]
            assert [row["text"] for row in history if row["role"] == "bot"].count(prompt) == 1
