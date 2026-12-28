from __future__ import annotations

from tests.workflow_provider_protocol import workflow_provider_reply
import json
import os
from types import SimpleNamespace

import pytest


pytestmark = pytest.mark.skipif(
    os.environ.get("NULLION_RUN_E2E") != "1",
    reason="set NULLION_RUN_E2E=1 to run language-neutral routing e2e contracts",
)


class _StructuredDispatchModel:
    def __init__(
        self,
        *,
        relationship: str = "follow_up",
        effect: str = "continue",
        target_index: int | None = 0,
        confidence: float = 0.97,
        scheduler_action: str = "none",
        scheduler_toggle_enabled: bool | None = None,
        requested_tool_names: tuple[str, ...] = (),
        required_tool_names: tuple[str, ...] = (),
    ) -> None:
        self.relationship = relationship
        self.effect = effect
        self.target_index = target_index
        self.confidence = confidence
        self.scheduler_action = scheduler_action
        self.scheduler_toggle_enabled = scheduler_toggle_enabled
        self.requested_tool_names = requested_tool_names
        self.required_tool_names = required_tool_names
        self.calls: list[dict[str, object]] = []

    def create(self, **kwargs):  # noqa: ANN003
        protocol_reply = workflow_provider_reply(kwargs, completion=True)
        if protocol_reply is not None: return protocol_reply
        self.calls.append(kwargs)
        system = str(kwargs.get("system") or "")
        if "relationship" in system and "target_index" in system:
            return {
                "content": [
                    {
                        "type": "text",
                        "text": json.dumps(
                            {
                                "relationship": self.relationship,
                                "effect": self.effect,
                                "confidence": self.confidence,
                                "target_index": self.target_index,
                                "target_is_explicit": self.relationship == "follow_up",
                                "plausible_target_indexes": [],
                            }
                        ),
                    }
                ]
            }
        if "web_action" in system and "scheduler_action" in system:
            return {
                "content": [
                    {
                        "type": "text",
                        "text": json.dumps(
                            {
                                "web_action": "none",
                                "scheduler_action": self.scheduler_action,
                                "scheduler_toggle_enabled": self.scheduler_toggle_enabled,
                                "skill_pack_action": "none",
                                "requested_tool_names": list(self.requested_tool_names),
                                "required_tool_names": list(self.required_tool_names),
                                "confidence": 0.9,
                            }
                        ),
                    }
                ]
            }
        return {"content": [{"type": "text", "text": "{}"}]}


class _SequentialOrchestrator:
    def __init__(self, model_client, replies: tuple[str, ...]) -> None:  # noqa: ANN001
        self.model_client = model_client
        self.replies = replies
        self.calls: list[dict[str, object]] = []

    def run_turn(self, **kwargs):  # noqa: ANN003
        self.calls.append(kwargs)
        index = min(len(self.calls) - 1, len(self.replies) - 1)
        return SimpleNamespace(
            suspended_for_approval=False,
            approval_id=None,
            tool_results=[],
            final_text=self.replies[index],
            artifacts=[],
            thinking_text="",
            reached_iteration_limit=False,
        )


def _patch_chat_operator_for_direct_turn(monkeypatch, chat_operator) -> None:  # noqa: ANN001
    monkeypatch.setattr(chat_operator, "_telegram_screenshot_reply_if_requested", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        chat_operator,
        "run_pre_chat_artifact_workflow",
        lambda *args, **kwargs: SimpleNamespace(kind="none", image_result=None),
    )
    monkeypatch.setattr(chat_operator, "_chat_capability_inventory_prompt", lambda runtime, **kwargs: None)
    monkeypatch.setattr(chat_operator, "_enabled_skill_pack_prompt", lambda settings: None)
    monkeypatch.setattr(chat_operator, "_broadcast_new_workspace_approvals", lambda *args, **kwargs: None)
    monkeypatch.setattr(chat_operator, "_needs_required_attachment_repair", lambda *args, **kwargs: False)
    monkeypatch.setattr(chat_operator, "_enforce_chat_response_fulfillment", lambda runtime, **kwargs: kwargs["reply"])
    monkeypatch.setattr(chat_operator, "_try_builder_reflection", lambda *args, **kwargs: None)


def _history_text_sequence(history: list[dict[str, object]]) -> list[tuple[str, str]]:
    return [
        (str(item.get("role") or ""), str(item.get("content", [{}])[0].get("text") or ""))
        for item in history
        if item.get("role") in {"user", "assistant"}
    ]


def test_telegram_reply_anchor_blocks_saved_history_retry_to_unrelated_tool_e2e(tmp_path, monkeypatch) -> None:
    from nullion import chat_operator
    from nullion.config import load_settings
    from nullion.conversation_runtime import ConversationTurnDisposition
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.turn_dispatch_graph import TurnDispatchDecision, TurnDispatchPolicy

    runtime = bootstrap_persistent_runtime(tmp_path / "telegram-reply-anchor-saved-history-runtime.db")
    settings = load_settings(env={"NULLION_TELEGRAM_OPERATOR_CHAT_ID": "100001", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
    model = _StructuredDispatchModel(relationship="follow_up", target_index=0)
    quoted_browser_reply = (
        "I opened the conversation entry, but I still need to read the live thread. "
        "If you want, I can keep trying to open that thread."
    )
    unrelated_email_reply = "I checked your inbox for unread updates."
    ambiguous_first_model_reply = "Which saved item should I use?\n1. Email receipt\n2. Prior file"
    stale_retry_reply = "WRONG: I used the stale email search target."
    orchestrator = _SequentialOrchestrator(
        model,
        (
            quoted_browser_reply,
            unrelated_email_reply,
            ambiguous_first_model_reply,
            stale_retry_reply,
        ),
    )
    stale_history_context = "\n".join(
        [
            "Automatic saved-chat lookup for this turn found candidate prior turns.",
            "Recent runtime-evidence-backed saved turns (ranked by relevance and recency):",
            "Evidence 1. tool=email_search status=completed",
            "Structured saved reference candidates (ranked by relevance and recency):",
            'Target 1: {"tool": "email_search", "type": "connector"}',
            "Target source assistant: I checked your inbox for unread updates.",
            "Candidate prior turns:",
        ]
    )
    monkeypatch.setattr(
        chat_operator,
        "_automatic_saved_chat_history_prompt",
        lambda *args, **kwargs: stale_history_context,
    )
    _patch_chat_operator_for_direct_turn(monkeypatch, chat_operator)

    first = chat_operator._render_chat_turn(
        runtime,
        message="/chat Open this app thread and summarize the last message.",
        chat_id="100001",
        settings=settings,
        model_client=model,
        agent_orchestrator=orchestrator,
        append_activity_trace=False,
    )
    quoted_turn_id = runtime.store.get_conversation_head("telegram:100001")["active_turn_id"]
    second = chat_operator._render_chat_turn(
        runtime,
        message="/chat Check unread inbox updates.",
        chat_id="100001",
        settings=settings,
        model_client=model,
        agent_orchestrator=orchestrator,
        append_activity_trace=False,
    )
    third = chat_operator._render_chat_turn(
        runtime,
        message="/chat Check again",
        chat_id="100001",
        settings=settings,
        model_client=model,
        agent_orchestrator=orchestrator,
        append_activity_trace=False,
        reply_context={
            "platform": "telegram",
            "reply_to_message_id": 17285,
            "reply_to_from_bot": True,
            "reply_to_text": first,
        },
        turn_dispatch_decision=TurnDispatchDecision(
            policy=TurnDispatchPolicy.PARALLEL,
            disposition=ConversationTurnDisposition.INDEPENDENT,
            reason="explicit_reply_context",
        ),
    )
    reply_turn = runtime.store.get_conversation_turn(runtime.store.get_conversation_head("telegram:100001")["active_turn_id"])
    third_history = orchestrator.calls[-1]["conversation_history"]
    history_sequence = _history_text_sequence(third_history)

    assert first == quoted_browser_reply
    assert second == unrelated_email_reply
    assert third == ambiguous_first_model_reply
    assert len(orchestrator.calls) == 3
    assert reply_turn is not None
    assert reply_turn.parent_turn_id == quoted_turn_id
    assert reply_turn.disposition is ConversationTurnDisposition.CONTINUE
    assert reply_turn.disposition_reason == "dispatch:explicit_reply_context"
    assert ("assistant", unrelated_email_reply) not in history_sequence
    assert history_sequence[-1] == ("assistant", quoted_browser_reply)


def test_telegram_reply_to_scheduled_task_card_delete_requires_approval_e2e(tmp_path, monkeypatch) -> None:
    from nullion import chat_operator, crons
    from nullion.config import load_settings
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.tools import ToolRegistry, register_cron_tools

    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "crons.db")
    runtime = bootstrap_persistent_runtime(tmp_path / "telegram-cron-reply-runtime.db")
    registry = ToolRegistry()
    register_cron_tools(registry)
    runtime.active_tool_registry = registry
    target = crons.add_cron(
        "Peak Design shipment tracker",
        "0 21 * * *",
        "Check shipment status.",
        workspace_id="workspace_admin",
    )
    crons.add_cron(
        "Email deadline triage",
        "0 8 * * *",
        "Check email deadlines.",
        workspace_id="workspace_admin",
    )
    settings = load_settings(env={"NULLION_TELEGRAM_OPERATOR_CHAT_ID": "100001", "NULLION_TELEGRAM_CHAT_ENABLED": "true"})
    model = _StructuredDispatchModel(
        relationship="follow_up",
        target_index=0,
        scheduler_action="mutate",
        requested_tool_names=("delete_cron",),
        required_tool_names=("delete_cron",),
    )
    orchestrator = _SequentialOrchestrator(model, ("The model should not ask which cron.",))
    _patch_chat_operator_for_direct_turn(monkeypatch, chat_operator)

    reply = chat_operator._render_chat_turn(
        runtime,
        message="/chat Delete this cron",
        chat_id="100001",
        settings=settings,
        model_client=model,
        agent_orchestrator=orchestrator,
        append_activity_trace=False,
        reply_context={
            "platform": "telegram",
            "reply_to_message_id": "telegram-message-1",
            "reply_to_from_bot": True,
            "reply_to_text": (
                "⏰ **SCHEDULED TASK**\n"
                "For: Peak Design shipment tracker\n"
                "◑ Running: Manual scheduled task run started.\n"
                "  Result will be delivered to this chat when ready."
            ),
        },
    )
    assert "approval before deleting" in reply
    assert "Peak Design shipment tracker" in reply
    assert crons.get_cron(target.id) is not None
    approvals = runtime.store.list_approval_requests()
    assert len(approvals) == 1
    assert approvals[0].action == "use_tool"
    assert approvals[0].resource == "delete_cron"
    assert [job.name for job in crons.list_crons(workspace_id="workspace_admin")] == [
        "Peak Design shipment tracker",
        "Email deadline triage",
    ]
    assert orchestrator.calls == []
