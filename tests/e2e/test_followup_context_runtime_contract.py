"""Real Telegram handler, routing, LangGraph tools, SQLite and PDF delivery.

Only the external model and flight search service are deterministic fixtures.
"""
from tests.workflow_provider_protocol import workflow_provider_reply
import json
import os
import time
from datetime import UTC, datetime

import pytest

pytestmark = pytest.mark.skipif(os.environ.get("NULLION_RUN_E2E") != "1", reason="Docker E2E only")


def text_response(text):
    return {"stop_reason": "end_turn", "content": [{"type": "text", "text": text}]}


@pytest.mark.parametrize("prompt,answer", [("こんにちは", "確認しました。"), ("Bonjour", "Bien reçu.")])
def test_scheduled_approval_receipts_keep_execution_packets_out_of_telegram_models(
    tmp_path, monkeypatch, record_property, prompt, answer,
):
    from nullion import chat_operator
    from nullion.agent_orchestrator import AgentOrchestrator
    from nullion.approvals import create_approval_request
    from nullion.config import NullionSettings, TelegramSettings
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry

    chat_id, conversation = "90600", "telegram:90600"
    monkeypatch.setenv("NULLION_MEMORY_ENABLED", "0")
    monkeypatch.setenv("NULLION_WORKSPACE_STORAGE_ROOT", str(tmp_path / "workspaces"))
    runtime = bootstrap_persistent_runtime(tmp_path / "history.db")
    expected = []
    for index in range(2):
        title = f"定期報告 {index}"
        receipt = "送信完了"
        packet = f"runtime-packet-{index} " * 1200
        approval = create_approval_request(conversation, "use_tool", "fixture_delivery", context={
            "trigger_flow": {"scheduled_task_run": True, "conversation_id": conversation, "cron_name": title},
        })
        runtime.store.add_approval_request(approval)
        runtime.approve_approval_request(approval.approval_id, principal_id=conversation, permissions=())
        turn_id = "approval-resume:" + approval.approval_id
        chat_operator._remember_chat_turn(
            runtime, chat_id=chat_id, conversation_id=conversation, conversation_turn_id=turn_id,
            user_message=packet, assistant_reply=receipt, history_state="terminal",
            response_fulfilled=bool(index),
            approval_resume_projection={"approval_id": approval.approval_id, "kind": "approval_continuation"},
        )
        expected.append((title, receipt, packet, turn_id))
    runtime.checkpoint(force=True)
    runtime = bootstrap_persistent_runtime(runtime.checkpoint_path)
    runtime.active_tool_registry = ToolRegistry()
    settings = NullionSettings(telegram=TelegramSettings(operator_chat_id=chat_id, chat_enabled=True))
    payloads = []

    class Model:
        def create(self, **kwargs):
            if (protocol := workflow_provider_reply(kwargs, completion=True)) is not None:
                return protocol
            payload = json.dumps(kwargs.get("messages", ()), ensure_ascii=False)
            payloads.append(payload)
            assert "runtime-packet-" not in payload
            return text_response(answer)

    model = Model()
    orchestrator = AgentOrchestrator(model_client=model)
    started = time.perf_counter()
    reply = chat_operator.handle_chat_operator_message(
        runtime, prompt, chat_id=chat_id, settings=settings, model_client=model,
        agent_orchestrator=orchestrator, append_activity_trace=False, allow_mini_agents=False,
    )
    elapsed = time.perf_counter() - started
    assert reply == answer and payloads
    assert all(title in payloads[-1] and receipt in payloads[-1] for title, receipt, _, _ in expected)
    assert len(payloads[-1]) < sum(len(packet) for _, _, packet, _ in expected)
    record_property("model_messages_chars", len(payloads[-1]))
    record_property("elapsed_seconds", elapsed)
    assert elapsed < 3

    title, receipt, _, turn_id = expected[0]
    anchored = chat_operator._reply_context_anchor_chat_turns(
        runtime, conversation_id=conversation, reply_context_text=receipt, reply_turn_ids=(turn_id,),
    )
    assert anchored == [{"user": f"Scheduled task approval — {title}", "assistant": receipt}]
    assert not chat_operator._reply_context_anchor_chat_turns(
        runtime, conversation_id=conversation, reply_context_text=receipt,
        reply_turn_ids=("telegram-update:unknown-delivery",),
    )
    reply = chat_operator.handle_chat_operator_message(
        runtime, prompt, chat_id=chat_id, settings=settings, model_client=model,
        agent_orchestrator=orchestrator, append_activity_trace=False, allow_mini_agents=False,
        reply_context={"platform": "telegram", "reply_to_text": receipt, "reply_to_from_bot": True,
                       "reply_to_turn_id": turn_id},
    )
    assert reply == answer and title in payloads[-1] and receipt in payloads[-1]
    from nullion.conversation_history_tools import with_conversation_history_tool
    from nullion.tools import ToolInvocation
    history = with_conversation_history_tool(ToolRegistry(), runtime=runtime, conversation_id=conversation)
    saved = history.invoke(ToolInvocation("history", "chat_history_search", conversation, {"read_turn_id": turn_id}))
    assert saved.status == "completed", saved
    assert saved.output["matches"][0]["user_message"] == f"Scheduled task approval — {title}"
    raw_events = {event.get("turn_id"): event for event in runtime.store.list_conversation_events(conversation)
                  if event.get("event_type") == "conversation.chat_turn"}
    assert all(raw_events[key]["user_message"] == packet for _, _, packet, key in expected)
