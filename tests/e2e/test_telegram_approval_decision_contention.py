"""Telegram approval card recovery through the real SQLite runtime."""

import asyncio
from datetime import UTC, datetime
import os
import sqlite3
from types import SimpleNamespace

import pytest

from tests.e2e.test_approval_exact_action_boundaries import email_fixture


pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Container E2E")


@pytest.mark.parametrize("other_turn_active", [False, True])
def test_telegram_keeps_approval_card_when_decision_cannot_be_saved(tmp_path, monkeypatch, other_turn_active):
    from nullion import runtime_persistence, telegram_app
    from nullion.approval_resume import approval_resume_claimed
    from nullion.approvals import ApprovalStatus
    from nullion.config import NullionSettings, TelegramSettings
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.runtime_store import SuspendedTurn

    sent = []
    card_edits = []
    notices = []
    views = []

    def sender(message, attachments):
        sent.append(message.get_body(preferencelist=("html",)).get_content())
        return {"message": "Sent approved email", "message_id": "native-fixture-message"}

    runtime, _, executor, invocation, _ = email_fixture(tmp_path, monkeypatch, sender, "telegram")
    consumer = bootstrap_persistent_runtime(runtime.checkpoint_path) if other_turn_active else runtime
    consumer.active_tool_registry = runtime.active_tool_registry
    approval_id = executor.invoke(invocation).output["approval_id"]
    runtime.store.add_suspended_turn(SuspendedTurn(
        approval_id=approval_id, conversation_id=invocation.principal_id,
        chat_id="123", message="資料を送ってください。", request_id=None, message_id=None,
        created_at=datetime.now(UTC),
    ))
    runtime.checkpoint()
    runtime = consumer
    assert runtime_persistence.read_approval_checkpoint(runtime.checkpoint_path, approval_id).get_approval_request(approval_id)

    class Notice:
        async def edit_text(self, text, **kwargs):
            views.append(text)

        async def delete(self):
            pass

    class Message:
        chat = SimpleNamespace(id=123, send_action=lambda **_: asyncio.sleep(0))
        message_id = 7

        async def edit_text(self, text, **kwargs):
            card_edits.append(text)

        async def reply_text(self, text, **kwargs):
            views.append(text)
            return Notice()

    class Query:
        message = Message()
        from_user = SimpleNamespace(id=123)
        data = telegram_app._build_callback_data(kind="approval", action="allow_once", record_id=approval_id)

        async def answer(self, text, **kwargs):
            notices.append((text, kwargs.get("show_alert")))

    settings = NullionSettings(telegram=TelegramSettings(
        bot_token="123456:synthetic", operator_chat_id="123", chat_enabled=True,
    ))
    service = telegram_app.ChatOperatorService(runtime, "123456:synthetic", "123", settings)

    def tap_card():
        asyncio.run(service.on_callback_query(SimpleNamespace(callback_query=Query()), None))

    if other_turn_active:
        assert runtime.store.get_approval_request(approval_id) is None
        runtime._active_requests = 1
        with monkeypatch.context() as patch:
            patch.setattr(Query, "data", telegram_app._build_callback_data(
                kind="approval", action="allow_once", record_id="unknown"))
            tap_card()
        assert notices.pop()[1] and not card_edits and not views and not sent

        assert Query.data.endswith(approval_id)
        assert runtime_persistence.read_approval_checkpoint(runtime.checkpoint_path, approval_id).get_approval_request(approval_id)
    connection = sqlite3.connect(runtime.checkpoint_path, timeout=0)
    try:
        connection.execute("BEGIN IMMEDIATE")
        with monkeypatch.context() as patch:
            patch.setattr(runtime_persistence, "_APPROVAL_DECISION_FIRST_WAIT", 0)
            patch.setattr(runtime_persistence, "_APPROVAL_DECISION_RETRY_WAIT", 0)
            tap_card()
        assert len(notices) == 1 and notices[0][1] is True
        assert "try the same decision again" in notices[0][0].lower()
        assert not card_edits and not views and not sent
        assert runtime.store.get_approval_request(approval_id).status is ApprovalStatus.PENDING
    finally:
        connection.close()

    assert runtime.store.get_suspended_turn(approval_id).message == "資料を送ってください。"
    reloaded = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert reloaded.store.get_approval_request(approval_id).status is ApprovalStatus.PENDING
    assert not approval_resume_claimed(reloaded, "tool-use:" + approval_id)

    tap_card()
    assert len(sent) == 1 and "承認された本文" in sent[0], (notices, card_edits, views)
    assert card_edits and any("email sent" in text.lower() for text in views)
    assert bootstrap_persistent_runtime(runtime.checkpoint_path).store.get_approval_request(
        approval_id,
    ).status is ApprovalStatus.APPROVED

    tap_card()
    assert len(sent) == 1
