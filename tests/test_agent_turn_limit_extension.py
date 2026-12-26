from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace

import pytest

from nullion import chat_operator, telegram_app, web_app
from nullion.agent_turn_limits import AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND, max_iterations_from_resume_token
from nullion.approval_decisions import approve_request_with_mode
from nullion.runtime import PersistentRuntime
from nullion.runtime_store import RuntimeStore
from nullion.suspended_turns import SuspendedTurn
from nullion.tools import ToolRegistry
from nullion.turn_context_policy import ScopedTurnToolRegistry, TurnToolEvidence, TurnToolScopeDecision


def _runtime(tmp_path):
    return PersistentRuntime(
        store=RuntimeStore(),
        checkpoint_path=tmp_path / "runtime.db",
        started_at=datetime(2026, 6, 5, tzinfo=UTC),
    )


def test_chat_operator_stores_doctor_limit_extension_approval(tmp_path) -> None:
    runtime = _runtime(tmp_path)

    approval_id = chat_operator._store_agent_turn_limit_extension_suspended_turn(
        runtime,
        conversation_id="telegram:123",
        chat_id="123",
        message="/chat build the workbook",
        request_id="req-1",
        message_id="msg-1",
        messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "build the workbook"}]}],
        current_max_iterations=12,
        tool_results=[],
        required_attachment_extensions=("xlsx",),
    )

    approval = runtime.store.get_approval_request(approval_id)
    suspended = runtime.store.get_suspended_turn(approval_id)

    assert approval is not None
    assert approval.request_kind == AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND
    assert approval.context["presented_by"] == "doctor"
    assert suspended is not None
    assert suspended.resume_token["current_max_iterations"] == 12


def test_telegram_limit_extension_callback_sets_resume_budget(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    approval_id = chat_operator._store_agent_turn_limit_extension_suspended_turn(
        runtime,
        conversation_id="telegram:123",
        chat_id="123",
        message="/chat build the workbook",
        request_id="req-1",
        message_id="msg-1",
        messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "build the workbook"}]}],
        current_max_iterations=12,
        tool_results=[],
    )
    service = SimpleNamespace(runtime=runtime)

    acknowledgement, reply = telegram_app._execute_decision_action(
        service,
        kind="approval",
        action="extend_limit_5x",
        record_id=approval_id,
    )
    suspended = runtime.store.get_suspended_turn(approval_id)

    assert acknowledgement == "Continuing"
    assert "Continuing" in reply
    assert "Approved continuation budget: 12 model rounds" in reply
    assert "Previous budget: 12 model rounds" in reply
    assert "Current turn budget: 12" not in reply
    assert runtime.store.get_approval_request(approval_id).context["approved_max_iterations"] == 12
    assert max_iterations_from_resume_token(suspended.resume_token) == 12
    assert runtime.store.get_approval_request(approval_id).status.value == "approved"


def test_browser_scoped_limit_extension_uses_larger_resume_baseline(tmp_path, monkeypatch) -> None:
    monkeypatch.delenv("NULLION_AGENT_TURN_MAX_ITERATIONS", raising=False)
    monkeypatch.delenv("NULLION_BROWSER_AGENT_TURN_MAX_ITERATIONS", raising=False)
    runtime = _runtime(tmp_path)
    browser_registry = ScopedTurnToolRegistry(
        ToolRegistry(),
        evidence=TurnToolEvidence(),
        tool_scope_decision=TurnToolScopeDecision(
            web_action="browser_interaction",
            requested_tool_names=("browser_navigate", "browser_extract_text"),
            confidence=1.0,
            valid=True,
        ),
    )
    approval_id = chat_operator._store_agent_turn_limit_extension_suspended_turn(
        runtime,
        conversation_id="telegram:browser",
        chat_id="123",
        message="/chat check https://example.test/orders",
        request_id="req-browser",
        message_id="msg-browser",
        messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "check https://example.test/orders"}]}],
        current_max_iterations=chat_operator._chat_agent_turn_max_iterations(browser_registry),
        tool_results=[],
    )
    service = SimpleNamespace(runtime=runtime)

    acknowledgement, reply = telegram_app._execute_decision_action(
        service,
        kind="approval",
        action="extend_limit_2x",
        record_id=approval_id,
    )
    suspended = runtime.store.get_suspended_turn(approval_id)

    assert chat_operator._chat_agent_turn_max_iterations(ToolRegistry()) == 48
    assert acknowledgement == "Continuing"
    assert "Continuing" in reply
    assert suspended.resume_token["current_max_iterations"] == 48
    assert max_iterations_from_resume_token(suspended.resume_token) == 48


def test_multi_artifact_scope_gets_complex_turn_budget_without_slowing_plain_turns(monkeypatch) -> None:
    monkeypatch.setenv("NULLION_AGENT_TURN_MAX_ITERATIONS", "2")
    monkeypatch.delenv("NULLION_COMPLEX_AGENT_TURN_MAX_ITERATIONS", raising=False)
    artifact_registry = ScopedTurnToolRegistry(
        ToolRegistry(),
        evidence=TurnToolEvidence(requested_extensions=(".xlsx", ".pdf", ".html")),
        tool_scope_decision=TurnToolScopeDecision(
            requested_artifact_extensions=(".xlsx", ".pdf", ".html"),
            confidence=1.0,
            valid=True,
        ),
    )

    assert chat_operator._chat_agent_turn_max_iterations(ToolRegistry()) == 2
    assert chat_operator._chat_agent_turn_max_iterations(artifact_registry) == 48


def test_consumed_telegram_limit_extension_callback_is_idempotent(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    approval_id = chat_operator._store_agent_turn_limit_extension_suspended_turn(
        runtime,
        conversation_id="telegram:123",
        chat_id="123",
        message="/chat build the workbook",
        request_id="req-1",
        message_id="msg-1",
        messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "build the workbook"}]}],
        current_max_iterations=12,
        tool_results=[],
    )
    approve_request_with_mode(runtime, approval_id, mode="limit_10x", source="Telegram")
    runtime.store.remove_suspended_turn(approval_id)
    service = SimpleNamespace(runtime=runtime)

    acknowledgement, reply = telegram_app._execute_decision_action(
        service,
        kind="approval",
        action="extend_limit_10x",
        record_id=approval_id,
    )

    assert acknowledgement == "Already handled"
    assert "already approved" in reply
    assert runtime.store.get_suspended_turn(approval_id) is None


def test_consumed_limit_extension_does_not_replay_active_prompt(tmp_path, monkeypatch) -> None:
    runtime = _runtime(tmp_path)
    approval_id = chat_operator._store_agent_turn_limit_extension_suspended_turn(
        runtime,
        conversation_id="telegram:123",
        chat_id="123",
        message="/chat build the workbook",
        request_id="req-1",
        message_id="msg-1",
        messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "build the workbook"}]}],
        current_max_iterations=12,
        tool_results=[],
    )
    approve_request_with_mode(runtime, approval_id, mode="limit_10x", source="Telegram")
    runtime.store.remove_suspended_turn(approval_id)
    monkeypatch.setattr(chat_operator, "_active_task_frame_prompt", lambda *args, **kwargs: "build the workbook")

    def forbidden_replay(*args, **kwargs):
        raise AssertionError("consumed tool-budget approval must not replay active prompt")

    monkeypatch.setattr(chat_operator, "_render_chat_turn", forbidden_replay)

    assert chat_operator.resume_approved_telegram_request(
        runtime,
        approval_id=approval_id,
        chat_id="123",
    ) is None


def test_web_consumed_limit_extension_returns_already_handled(tmp_path) -> None:
    from fastapi.testclient import TestClient

    from nullion.tools import ToolRegistry

    runtime = _runtime(tmp_path)
    approval_id = chat_operator._store_agent_turn_limit_extension_suspended_turn(
        runtime,
        conversation_id="web:operator",
        chat_id=None,
        message="/chat build the workbook",
        request_id="req-1",
        message_id="msg-1",
        messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "build the workbook"}]}],
        current_max_iterations=12,
        tool_results=[],
    )
    approve_request_with_mode(runtime, approval_id, mode="limit_10x", source="web UI")
    runtime.store.remove_suspended_turn(approval_id)
    app = web_app.create_app(runtime, orchestrator=object(), registry=ToolRegistry())

    response = TestClient(app).post(f"/api/approve/{approval_id}", json={"mode": "limit_10x"})

    assert response.status_code == 200
    payload = response.json()
    assert payload["ok"] is True
    assert payload["already_handled"] is True
    assert payload["resume"] is None
    assert payload["resumed_text"] is None


def test_web_limit_extension_payload_preserves_request_kind() -> None:
    payload = web_app._web_approval_required_payload(
        {
            "approval_id": "approval-limit",
            "tool_name": "doctor_extend_agent_turn_limit",
            "tool_detail": "Current turn budget: 12",
            "request_kind": AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND,
        }
    )

    assert payload["type"] == "approval_required"
    assert payload["request_kind"] == AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND
    assert payload["text"]
    assert "tool budget" in payload["text"]


def test_resume_token_without_multiplier_does_not_extend() -> None:
    suspended = SuspendedTurn(
        approval_id="approval-limit",
        conversation_id="telegram:123",
        chat_id="123",
        message="/chat build the workbook",
        request_id="req-1",
        message_id="msg-1",
        created_at=datetime(2026, 6, 5, tzinfo=UTC),
        resume_token={"reason": AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND, "current_max_iterations": 12},
    )

    assert max_iterations_from_resume_token(suspended.resume_token) is None


def test_repeated_budget_decision_preserves_approved_budget_and_confirmation(tmp_path) -> None:
    runtime = _runtime(tmp_path)
    approval_id = chat_operator._store_agent_turn_limit_extension_suspended_turn(
        runtime, conversation_id="telegram:budget", chat_id="budget", message="次へ", request_id="budget",
        message_id="budget", messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": "次へ"}]}],
        current_max_iterations=24, tool_results=[])
    service = SimpleNamespace(runtime=runtime)
    telegram_app._execute_decision_action(service, kind="approval", action="extend_limit_5x", record_id=approval_id)
    _, repeated_reply = telegram_app._execute_decision_action(service, kind="approval", action="extend_limit_2x", record_id=approval_id)
    assert max_iterations_from_resume_token(runtime.store.get_suspended_turn(approval_id).resume_token) == 24
    assert "Continuing with one more portion" in repeated_reply
    assert "Approved continuation budget: 24 model rounds" in repeated_reply
    approval = runtime.store.get_approval_request(approval_id)
    web_reply = web_app._approval_confirmation_text_for_web(approval, action="approve", mode="limit_2x")
    assert "Continuing with one more portion" in web_reply
    assert "Approved continuation budget: 24 model rounds" in web_reply


def test_bound_hard_limit_keeps_owned_code_journal_and_artifact_requirements(tmp_path):
    from nullion.agent_orchestrator import TurnResult
    from nullion.agent_turn_limits import restore_hard_limit_approval, store_hard_limit_approval
    from nullion.code_mode_sessions import SessionJournal
    from nullion.research_budget import capture_research_scope
    from nullion.runtime import bootstrap_persistent_runtime

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    registry = ToolRegistry()
    request = "依頼の続きとして報告書を作成してください。"
    identity = {"conversation_id": "web:source", "principal_id": "web:source", "user_message": request}
    journal = SessionJournal({**identity, "runtime_store": runtime.store})
    session_to_resume = journal.create()
    session_to_stop = journal.create()

    def pause(session):
        result = TurnResult("original", None, code_mode_session_id=session["id"], required_artifact_extensions=[".pdf"],
                            budget_continuation_scope=capture_research_scope(registry),
                            budget_continuation_request=request)
        return store_hard_limit_approval(runtime, result=result, conversation_id="web:source",
            principal_id="web:source", message="/chat 報告書", tool_result_count=0, current_max_iterations=2,
            messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": request}]}])

    approved_id, denied_id = pause(session_to_resume), pause(session_to_stop)
    reopened = bootstrap_persistent_runtime(runtime.checkpoint_path)
    approve_request_with_mode(reopened, approved_id, mode="limit_2x", source="fixture")
    saved = reopened.store.get_suspended_turn(approved_id)
    restored, _, principal, effective_request = restore_hard_limit_approval(reopened, saved, registry)
    assert restored.required_artifact_extensions == [".pdf"]
    assert restored.code_mode_session_id == session_to_resume["id"]
    assert (principal, effective_request) == ("web:source", request)

    reopened.deny_approval_request(denied_id)
    after_stop = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert after_stop.store.get_suspended_turn(denied_id) is None
    final_journal = SessionJournal({**identity, "runtime_store": after_stop.store})
    assert final_journal.read(session_to_stop["id"])["phase"] == "closed"
    assert final_journal.read(session_to_resume["id"])["phase"] == "idle"


@pytest.mark.parametrize("channel", ["discord", "slack"])
@pytest.mark.parametrize("with_attachment", [False, True])
def test_repeated_hard_limit_numeric_quote_selects_only_the_current_card(tmp_path, monkeypatch, channel, with_attachment):
    import asyncio

    from nullion.agent_orchestrator import TurnResult
    from nullion.agent_turn_limits import store_hard_limit_approval
    from nullion.approvals import ApprovalStatus
    from nullion.messaging_adapters import (
        MessagingIngress, execute_platform_reply_delivery, list_platform_delivery_receipts, owned_hard_limit_control,
    )
    from nullion.research_budget import capture_research_scope
    from nullion.table_delivery import TableDeliveryScope

    monkeypatch.setenv("NULLION_DATA_DIR", str(tmp_path / "data"))
    runtime = _runtime(tmp_path)
    cid = f"{channel}:77"
    attachments = ()
    if with_attachment:
        from pathlib import Path
        from nullion.artifacts import artifact_root_for_principal
        root = Path(artifact_root_for_principal(cid))
        root.mkdir(parents=True, exist_ok=True)
        artifact = root / "completed.txt"
        artifact.write_text("Completed verified output")
        attachments = (str(artifact),)
    request = "資料を確認してください。"
    result = TurnResult("original", None, budget_continuation_scope=capture_research_scope(ToolRegistry()),
                        budget_continuation_request=request)
    runtime.store.add_conversation_event({"conversation_id": cid, "event_type": "conversation.chat_turn",
                                         "turn_id": "original", "user_message": request, "response_fulfilled": False})

    def emit_card(ingress_id, message_id):
        approval_id = store_hard_limit_approval(runtime, result=result, conversation_id=cid,
            message=f"/chat {request}", tool_result_count=0, current_max_iterations=2, request_id="original-ingress",
            messages_snapshot=[{"role": "user", "content": [{"type": "text", "text": request}]}],
            resume_state={"conversation_turn_id": "original"})
        ingress = MessagingIngress(channel, "77", "1", request_id=ingress_id, delivery_target_id="channel",
                                   is_private=True)
        pending = runtime.store.get_approval_request(approval_id)
        control = owned_hard_limit_control(runtime, approval_id, ingress)
        assert control.approval_id == approval_id and runtime.store.get_approval_request(approval_id) is pending

        async def accept_control(text):
            assert "1. Continue" in text and "2. Stop" in text and f"/approve {approval_id}" in text
            if ingress_id == "original-ingress":
                # An explicit decision can win between formatting and receipt.
                approve_request_with_mode(runtime, approval_id, mode="limit_2x", source="fixture")
            return message_id

        async def no_extra_text(text):
            pytest.fail(f"Unexpected separate reply: {text}")

        async def accept_file(caption, paths):
            assert caption == "Prepared summary"
            assert len(paths) == 1 and paths[0].read_text() == "Completed verified output"
            return True

        delivery = asyncio.run(execute_platform_reply_delivery("Prepared summary" if with_attachment else None, channel=channel,
            target_id="channel", request_id=ingress_id, message_id=f"inbound-{message_id}",
            delivered_message_id=lambda: f"file-{message_id}", exact_artifact_paths=attachments,
            delivery_topic_id="thread" if channel == "slack" else None,
            send_text=no_extra_text, send_attachments=accept_file, hard_limit_control=control,
            send_control=accept_control))
        assert delivery.ok and delivery.attachments_sent == with_attachment
        matching = [row for row in list_platform_delivery_receipts() if row.get("hard_limit_approval_id") == approval_id]
        receipt, = matching
        assert receipt["message_id"] == message_id and receipt["attachment_count"] == 0
        return approval_id

    old_id = emit_card("original-ingress", "old-card")
    assert runtime.store.get_approval_request(old_id).status is ApprovalStatus.APPROVED
    new_id = emit_card("next-ingress", "new-card")
    assert runtime.store.get_suspended_turn(new_id).request_id == "original-ingress"

    def select(message_id=None, channel_id="channel", topic_id=None):
        reply_context = ({"reply_to_from_bot": True, "reply_to_message_id": message_id,
                          "reply_to_channel_id": channel_id} if message_id else {})
        return chat_operator._messaging_hard_limit_choice(runtime, channel=channel, conversation_id=cid,
            message="1", reply_context=reply_context,
            delivery_scope=TableDeliveryScope(channel, channel_id, "77", topic_id))

    if channel == "slack":
        assert select(topic_id="wrong-thread") is None
        assert select(channel_id="another-channel", topic_id="thread") is None
        approval, number = select(topic_id="thread")
    else:
        assert select("old-card") is None
        assert select("file-new-card") is None
        assert select("new-card", "another-channel") is None
        approval, number = select("new-card")
    assert approval.approval_id == new_id and number == "1"


@pytest.mark.asyncio
async def test_accepted_file_does_not_establish_delivery_of_the_limit_control(tmp_path, monkeypatch):
    from nullion import messaging_adapters as delivery
    from nullion.delivery_acknowledgement import UnconfirmedDelivery

    monkeypatch.setenv("NULLION_DATA_DIR", str(tmp_path / "data"))
    document = tmp_path / "finished.txt"
    document.write_text("確認済み")
    prepared = delivery.PlatformDelivery(text="確認済みの内容", attachments=(document,))
    monkeypatch.setattr(delivery, "prepare_reply_for_platform_delivery", lambda *args, **kwargs: prepared)
    attempts = []

    async def upload(caption, files):
        attempts.append((caption, files))
        return True

    async def send_control(text):
        attempts.append(text)
        if len(attempts) == 2:
            raise UnconfirmedDelivery()
        return "recovery-message"

    async def send_text(text):
        pytest.fail(f"Unexpected text send: {text}")

    result = await delivery.execute_platform_reply_delivery(prepared.text, channel="slack", target_id="C1",
        send_text=send_text, send_attachments=upload, send_control=send_control,
        hard_limit_control=delivery.HardLimitControl("approval-fixture", ("Continue", "Stop")))

    assert result.attachments_sent and result.text_sent and not result.ok
    assert result.receipt.status == "succeeded" and result.hard_limit_control_receipt.status == "unknown"
    assert result.hard_limit_control_receipt.hard_limit_approval_id is None
    assert len(attempts) == 3 and "Use /approve approval-fixture" in attempts[2]
    with pytest.raises(UnconfirmedDelivery):
        result.require_delivery_acknowledgement()
