from __future__ import annotations

import asyncio
import os
from pathlib import Path
import time
from types import SimpleNamespace

import pytest


pytestmark = pytest.mark.skipif(
    os.environ.get("NULLION_RUN_E2E") != "1",
    reason="set NULLION_RUN_E2E=1 to run Telegram runtime performance e2e tests",
)


def test_telegram_chat_turn_persists_dedupe_and_ignores_retry_without_extra_user_reply(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from nullion import chat_operator, chat_store as chat_store_module, telegram_app
    from nullion.config import load_settings
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.runtime_persistence import load_runtime_store
    from nullion.tools import ToolResult

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "nullion-home"))
    monkeypatch.setenv("NULLION_CHAT_TURN_SLOW_LOG_MS", "999999")
    monkeypatch.setenv("NULLION_TELEGRAM_TURN_SLOW_LOG_MS", "999999")
    chat_store_module._store = None

    checkpoint = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(checkpoint)
    settings = load_settings(
        env={
            "NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
            "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123",
            "NULLION_TELEGRAM_CHAT_ENABLED": "true",
        }
    )

    class FakeOrchestrator:
        model_client = SimpleNamespace(name="fake")

        def run_turn(self, **kwargs):  # noqa: ANN001
            assert kwargs["conversation_id"] == "telegram:123"
            return SimpleNamespace(
                final_text="返信できました",
                tool_results=[],
                artifacts=[],
                suspended_for_approval=False,
                approval_id=None,
                thinking_text=None,
            )

    class Message:
        text = "こんにちは"
        caption = None
        message_id = 42
        from_user = SimpleNamespace(id=123, first_name="Ada", last_name="", username="ada")

        async def send_action(self, action):  # noqa: ANN001
            return None

        chat = SimpleNamespace(id=123, send_action=send_action)

    deliveries: list[str] = []

    async def no_download(message, context, settings=None):  # noqa: ANN001
        return []

    async def no_typing(message, runtime, text):  # noqa: ANN001, ANN003
        return None

    async def stop_typing(task):  # noqa: ANN001
        return None

    async def capture_reply(message, reply, **kwargs) -> None:  # noqa: ANN001, ANN003
        deliveries.append(str(reply))

    monkeypatch.setattr(telegram_app, "_download_telegram_attachments", no_download)
    monkeypatch.setattr(telegram_app, "_run_typing_keepalive", no_typing)
    monkeypatch.setattr(telegram_app, "_stop_typing_keepalive", stop_typing)
    monkeypatch.setattr(telegram_app, "_deliver_reply", capture_reply)
    monkeypatch.setattr(chat_operator, "_broadcast_new_workspace_approvals", lambda *args, **kwargs: None)
    monkeypatch.setattr(chat_operator, "_append_chat_artifacts_to_reply", lambda runtime, **kwargs: kwargs["reply"])
    monkeypatch.setattr(chat_operator, "_enforce_chat_response_fulfillment", lambda runtime, **kwargs: kwargs["reply"])
    monkeypatch.setattr(
        chat_operator,
        "format_tool_results_activity_detail",
        lambda tool_results: "",
    )

    service = telegram_app.ChatOperatorService(
        runtime=runtime,
        bot_token="123456:abcdefghijklmnopqrstuvwxyz",
        operator_chat_id="123",
        settings=settings,
        agent_orchestrator=FakeOrchestrator(),
    )
    update = SimpleNamespace(update_id=99, message=Message())

    asyncio.run(service.on_message(update, SimpleNamespace(bot=None)))
    asyncio.run(service.on_message(update, SimpleNamespace(bot=None)))

    assert deliveries == ["返信できました"]
    loaded = load_runtime_store(checkpoint)
    assert loaded.has_conversation_ingress_id("telegram:123", "telegram-update:99")
    assert [event["user_message"] for event in loaded.list_conversation_events("telegram:123") if event["event_type"] == "conversation.chat_turn"] == [
        "こんにちは"
    ]

    store = chat_store_module.get_chat_store()
    assert [(message["role"], message["text"]) for message in store.load_messages("telegram:123")] == [
        ("user", "こんにちは"),
        ("bot", "返信できました"),
    ]


def test_telegram_planner_command_renders_task_status_card_not_plain_reply(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from nullion import telegram_app
    from nullion.config import load_settings
    from nullion.runtime import bootstrap_persistent_runtime

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "nullion-home"))
    monkeypatch.setenv("NULLION_TASK_PLANNER_FEED_MODE", "task")
    monkeypatch.setenv("NULLION_TELEGRAM_TURN_SLOW_LOG_MS", "999999")

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    settings = load_settings(
        env={
            "NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
            "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123",
            "NULLION_TELEGRAM_CHAT_ENABLED": "true",
            "NULLION_TASK_PLANNER_FEED_MODE": "task",
        }
    )
    service = telegram_app.ChatOperatorService(
        runtime=runtime,
        bot_token="123456:abcdefghijklmnopqrstuvwxyz",
        operator_chat_id="123",
        settings=settings,
    )

    class Message:
        text = "/planner Build the requested planner PDF"
        caption = None
        message_id = 42
        from_user = SimpleNamespace(id=123, first_name="Ada", last_name="", username="ada")
        replies: list[str] = []

        async def send_action(self, action):  # noqa: ANN001
            return None

        async def reply_text(self, text, **kwargs):  # noqa: ANN001, ANN003
            self.replies.append(text)
            return None

        chat = SimpleNamespace(id=123, send_action=send_action)

    status_messages: list[dict[str, object]] = []

    async def no_download(message, context, settings=None):  # noqa: ANN001
        return []

    async def no_typing(message, runtime, text):  # noqa: ANN001, ANN003
        return None

    async def stop_typing(task):  # noqa: ANN001
        return None

    def fake_handle_update(service, update, **kwargs):  # noqa: ANN001, ANN003
        assert kwargs["activity_callback"] is not None
        assert kwargs["append_activity_trace"] is False
        return (
            "Planner: Single Turn • 1 task\n"
            "For: Build the requested planner PDF\n"
            "→ Working on 1 task:\n"
            "  ☐ Build requested PDF"
        )

    async def capture_status(bot, status_store, **kwargs):  # noqa: ANN001, ANN003
        status_messages.append({"bot": bot, "status_store": status_store, **kwargs})
        return True

    async def fail_plain_reply(*_args, **_kwargs):  # noqa: ANN002, ANN003
        raise AssertionError("/planner should not be delivered as a normal chat reply")

    monkeypatch.setattr(telegram_app, "_download_telegram_attachments", no_download)
    monkeypatch.setattr(telegram_app, "_run_typing_keepalive", no_typing)
    monkeypatch.setattr(telegram_app, "_stop_typing_keepalive", stop_typing)
    monkeypatch.setattr(telegram_app, "_call_handle_update_with_activity", fake_handle_update)
    monkeypatch.setattr(telegram_app, "_send_or_edit_telegram_task_status_message", capture_status)
    monkeypatch.setattr(telegram_app, "_deliver_reply", fail_plain_reply)

    message = Message()
    asyncio.run(service.on_message(SimpleNamespace(update_id=99, message=message), SimpleNamespace(bot=None)))

    assert message.replies == [
        "Activity\n→ Planner — Building and running the plan",
    ]
    assert len(status_messages) == 1
    assert status_messages[0]["chat_id"] == "123"
    assert status_messages[0]["group_id"]
    assert "🎯 **PLANNER" in str(status_messages[0]["text"])
    assert "SINGLE TURN" in str(status_messages[0]["text"])
    assert "Build the requested planner PDF" in str(status_messages[0]["text"])


@pytest.mark.parametrize("channel,user_id", [("telegram", "123"), ("slack", "U1"), ("discord", "D1")])
def test_plain_chat_turn_latency_budget_for_messaging_surfaces(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    channel: str,
    user_id: str,
) -> None:
    from nullion import chat_operator, chat_store as chat_store_module, crons, telegram_app, turn_context_policy
    from nullion.config import load_settings
    from nullion.messaging_adapters import MessagingIngress
    from nullion.messaging_turn_graph import run_messaging_turn_graph
    from nullion.runtime import bootstrap_persistent_runtime

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / f"{channel}-home"))
    monkeypatch.setenv("NULLION_CHAT_TURN_SLOW_LOG_MS", "999999")
    monkeypatch.setenv("NULLION_TELEGRAM_TURN_SLOW_LOG_MS", "0")
    chat_store_module._store = None

    runtime = bootstrap_persistent_runtime(tmp_path / f"{channel}-runtime.db")
    settings = load_settings(
        env={
            "NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
            "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123",
            "NULLION_TELEGRAM_CHAT_ENABLED": str(channel == "telegram").lower(),
            "NULLION_SLACK_ENABLED": str(channel == "slack").lower(),
            "NULLION_DISCORD_ENABLED": str(channel == "discord").lower(),
        }
    )

    model_start_ms: list[float] = []
    total_ms: list[float] = []
    scoped_tool_counts: list[int] = []
    turn_started_at = 0.0

    class InstantOrchestrator:
        model_client = SimpleNamespace(name="instant-e2e")

        def run_turn(self, **kwargs):  # noqa: ANN001
            model_start_ms.append((time.perf_counter() - turn_started_at) * 1000)
            scoped_tool_counts.append(len(kwargs["tool_registry"].list_tool_definitions()))
            return SimpleNamespace(
                final_text="hello",
                tool_results=[],
                artifacts=[],
                suspended_for_approval=False,
                approval_id=None,
                thinking_text=None,
                reached_iteration_limit=False,
            )

    def fail_plain_chat_checkpoint_refresh(*_args, **_kwargs):  # noqa: ANN002, ANN003
        raise AssertionError("plain chat must not block on runtime checkpoint refresh")

    async def no_download(message, context, settings=None):  # noqa: ANN001
        return []

    async def no_typing(message, runtime, text):  # noqa: ANN001, ANN003
        return None

    async def stop_typing(task):  # noqa: ANN001
        return None

    async def capture_reply(message, reply, **kwargs) -> None:  # noqa: ANN001, ANN003
        assert str(reply).strip()

    monkeypatch.setattr(telegram_app, "_refresh_runtime_from_checkpoint", fail_plain_chat_checkpoint_refresh)
    monkeypatch.setattr(telegram_app, "_download_telegram_attachments", no_download)
    monkeypatch.setattr(telegram_app, "_run_typing_keepalive", no_typing)
    monkeypatch.setattr(telegram_app, "_stop_typing_keepalive", stop_typing)
    monkeypatch.setattr(telegram_app, "_deliver_reply", capture_reply)
    monkeypatch.setattr(chat_operator, "is_authorized_messaging_identity", lambda *args, **kwargs: True)
    monkeypatch.setattr(chat_operator, "_broadcast_new_workspace_approvals", lambda *args, **kwargs: None)
    monkeypatch.setattr(chat_operator, "_append_chat_artifacts_to_reply", lambda runtime, **kwargs: kwargs["reply"])
    monkeypatch.setattr(crons, "list_crons", lambda *args, **kwargs: [])

    def fail_slow_scope_dependency() -> list[dict[str, object]]:
        raise AssertionError("plain independent turns must not enter the tool-scope classifier path")

    def fail_plain_capability_context(*_args, **_kwargs):  # noqa: ANN002, ANN003
        raise AssertionError("plain independent turns must not build live capability/tool context")

    def fail_plain_fulfillment_evaluation(*_args, **_kwargs):  # noqa: ANN002, ANN003
        raise AssertionError("plain independent turns must not run deliverable fulfillment evaluation")

    monkeypatch.setattr(turn_context_policy, "_active_connector_provider_context", fail_slow_scope_dependency)
    monkeypatch.setattr(chat_operator, "_chat_capability_inventory_prompt", fail_plain_capability_context)
    monkeypatch.setattr(chat_operator, "_enabled_skill_pack_index_prompt", fail_plain_capability_context)
    monkeypatch.setattr(chat_operator, "_enabled_skill_pack_prompt", fail_plain_capability_context)
    monkeypatch.setattr(chat_operator, "_builder_route_hints_prompt", fail_plain_capability_context)
    monkeypatch.setattr(chat_operator, "evaluate_response_execution_outcome", fail_plain_fulfillment_evaluation)

    service = telegram_app.ChatOperatorService(
        runtime=runtime,
        bot_token="123456:abcdefghijklmnopqrstuvwxyz",
        operator_chat_id="123" if channel == "telegram" else None,
        settings=settings,
        agent_orchestrator=InstantOrchestrator(),
    )

    class Message:
        text = "hi"
        caption = None
        from_user = SimpleNamespace(id=int(user_id) if user_id.isdigit() else 123, first_name="Ada", last_name="", username="ada")

        def __init__(self, message_id: int) -> None:
            self.message_id = message_id
            self.chat = SimpleNamespace(id=int(user_id) if user_id.isdigit() else 123, send_action=self.send_action)

        async def send_action(self, action):  # noqa: ANN001
            return None

    conversation_id = f"{channel}:{'123' if channel == 'telegram' else user_id}"
    runtime.store.add_conversation_event(
        {
            "conversation_id": conversation_id,
            "event_type": "conversation.chat_turn",
            "user_message": "prior structured tool turn",
            "assistant_reply": "done",
            "tool_results": [{"tool_name": "connector_request", "status": "completed", "output": {}}],
        }
    )

    for index in range(5):
        turn_started_at = time.perf_counter()
        if channel == "telegram":
            update = SimpleNamespace(update_id=10_000 + index, message=Message(200 + index))
            asyncio.run(service.on_message(update, SimpleNamespace(bot=None)))
        else:
            ingress = MessagingIngress(
                channel=channel,
                user_id=user_id,
                text="hi",
                request_id=f"{channel}-latency-{index}",
                message_id=f"{channel}-message-{index}",
                delivery_target_id=user_id,
            )
            result = run_messaging_turn_graph(service, ingress)
            assert result.reply == "hello"
        total_ms.append((time.perf_counter() - turn_started_at) * 1000)

    if channel == "telegram":
        from nullion.runtime_receipts import wait_runtime_receipts
        from nullion.runtime_persistence import load_runtime_store

        assert wait_runtime_receipts(runtime, timeout=3)
        durable = load_runtime_store(runtime.checkpoint_path)
        from nullion.saved_history import recent_timings, saved_events
        rows = [row for row in recent_timings(durable, "conversation.latency_timing", 50)
                if row.get("conversation_id") == conversation_id and row.get("surface") == channel]
        events = saved_events(durable, "telegram.turn_timing")
        assert len(rows) == len(events) == 5
        assert {row["message_id"] for row in rows} == {e.payload["message_id"] for e in events}

    average_model_start_ms = sum(model_start_ms) / len(model_start_ms)
    average_total_ms = sum(total_ms) / len(total_ms)
    assert average_model_start_ms < 350, (
        f"{channel} plain-chat app pre-model latency regressed: "
        f"avg={average_model_start_ms:.1f}ms samples={model_start_ms!r}"
    )
    assert max(model_start_ms) < 700, f"{channel} plain-chat pre-model spike: samples={model_start_ms!r}"
    assert average_total_ms < 650, f"{channel} plain-chat average latency regressed: avg={average_total_ms:.1f}ms samples={total_ms!r}"
    assert max(total_ms) < 1200, f"{channel} plain-chat latency spike: samples={total_ms!r}"
    assert max(scoped_tool_counts) <= 10, f"{channel} plain-chat carried too many tools: {scoped_tool_counts!r}"


@pytest.mark.parametrize("channel,user_id", [("slack", "U1"), ("discord", "D1")])
def test_shared_messaging_surfaces_coalesce_ingress_marker_into_chat_save(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    channel: str,
    user_id: str,
) -> None:
    from nullion import chat_operator, chat_store as chat_store_module
    from nullion.config import load_settings
    from nullion.messaging_adapters import MessagingIngress
    from nullion.messaging_turn_graph import run_messaging_turn_graph
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.runtime_persistence import load_runtime_store
    from nullion.telegram_app import ChatOperatorService

    monkeypatch.setenv("NULLION_HOME", str(tmp_path / "nullion-home"))
    monkeypatch.setenv("NULLION_CHAT_TURN_SLOW_LOG_MS", "999999")
    chat_store_module._store = None

    checkpoint = tmp_path / f"{channel}-runtime.db"
    runtime = bootstrap_persistent_runtime(checkpoint)
    settings = load_settings(env={
        "NULLION_TELEGRAM_CHAT_ENABLED": str(channel == "telegram").lower(),
        "NULLION_SLACK_ENABLED": str(channel == "slack").lower(),
        "NULLION_DISCORD_ENABLED": str(channel == "discord").lower(),
    })

    class FakeOrchestrator:
        model_client = SimpleNamespace(name="fake")

        def run_turn(self, **kwargs):  # noqa: ANN001
            assert kwargs["conversation_id"] == f"{channel}:{user_id}"
            return SimpleNamespace(
                final_text=f"{channel} reply",
                tool_results=[],
                artifacts=[],
                suspended_for_approval=False,
                approval_id=None,
                thinking_text=None,
            )

    monkeypatch.setattr(chat_operator, "is_authorized_messaging_identity", lambda *args, **kwargs: True)
    monkeypatch.setattr(chat_operator, "_broadcast_new_workspace_approvals", lambda *args, **kwargs: None)
    monkeypatch.setattr(chat_operator, "_append_chat_artifacts_to_reply", lambda runtime, **kwargs: kwargs["reply"])
    monkeypatch.setattr(chat_operator, "_enforce_chat_response_fulfillment", lambda runtime, **kwargs: kwargs["reply"])

    service = ChatOperatorService(
        runtime=runtime,
        bot_token="unused",
        operator_chat_id=None,
        settings=settings,
        agent_orchestrator=FakeOrchestrator(),
    )
    request_id = f"{channel}-request-1"
    ingress = MessagingIngress(
        channel=channel,
        user_id=user_id,
        text="hola",
        request_id=request_id,
        message_id=f"{channel}-message-1",
        delivery_target_id=user_id,
        is_private=True,
    )

    result = run_messaging_turn_graph(service, ingress)

    assert result.reply == f"{channel} reply"
    loaded = load_runtime_store(checkpoint)
    assert loaded.has_conversation_ingress_id(f"{channel}:{user_id}", request_id)
    assert [event["user_message"] for event in loaded.list_conversation_events(f"{channel}:{user_id}") if event["event_type"] == "conversation.chat_turn"] == [
        "hola"
    ]


@pytest.mark.parametrize("checkpoint_kind", ["sqlite", "json", "locked"])
def test_status_reads_committed_state_without_reloading_conversation_history(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    checkpoint_kind: str,
) -> None:
    from contextlib import nullcontext

    from fastapi.testclient import TestClient

    from nullion import telegram_app, web_app
    from nullion.config import load_settings
    from nullion.model_clients import AnthropicMessagesModelClient
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.runtime_persistence import save_runtime_store
    from nullion.runtime_store import RuntimeStore
    from nullion.sqlite_connections import sqlite_connection
    from nullion.tools import ToolRegistry

    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    env_path = tmp_path / ".env"
    env_path.write_text("NULLION_TELEGRAM_OPERATOR_CHAT_ID=123\n", encoding="utf-8")
    env_path.chmod(0o600)
    monkeypatch.setenv("NULLION_ENV_FILE", str(env_path))
    checkpoint = tmp_path / ("runtime.json" if checkpoint_kind == "json" else "runtime.db")
    runtime = bootstrap_persistent_runtime(checkpoint)
    runtime.model_client = AnthropicMessagesModelClient(client=None, model="configured-model")
    monkeypatch.delenv("NULLION_MODEL_PROVIDER", raising=False)
    monkeypatch.delenv("NULLION_MODEL", raising=False)
    monkeypatch.setattr("nullion.runtime_config._CREDENTIALS_CACHE_KEY", None)
    settings = load_settings(env={
        "NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
        "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123",
    })
    service = telegram_app.ChatOperatorService(
        runtime=runtime,
        bot_token=settings.telegram.bot_token,
        operator_chat_id="123",
        settings=settings,
    )

    # Another service committed an action after this Telegram process started.
    other = RuntimeStore()
    other.add_doctor_action({
        "action_id": "status-check",
        "owner": "operator",
        "status": "pending",
        "action_type": "diagnosis",
        "recommendation_code": "inspect",
        "summary": "Check current runtime status",
        "severity": "low",
    })
    save_runtime_store(other, runtime.checkpoint_path, merge_existing=False)
    assert not runtime.store.list_doctor_actions()

    def slow_history(*args, **kwargs):
        time.sleep(5)
        raise AssertionError("A status summary tried to load conversation history")

    monkeypatch.setattr(telegram_app, "load_runtime_store", slow_history)
    monkeypatch.setattr(RuntimeStore, "list_conversation_events", slow_history)
    deliveries: list[str] = []

    class Message:
        caption = None
        chat = SimpleNamespace(id=123)
        from_user = SimpleNamespace(id=123, first_name="Ada", last_name="", username="ada")

        def __init__(self, text, message_id):
            self.text = text
            self.message_id = message_id

        async def reply_text(self, text, **kwargs):
            deliveries.append(text)
            return SimpleNamespace(message_id=self.message_id + 100, chat=self.chat)

    async def submit_status_commands():
        durations = []
        for index, command in enumerate(("/status", "/status@NullionBot"), start=1):
            update = SimpleNamespace(update_id=index, message=Message(command, index))
            started = time.monotonic()
            await service.on_message(update, SimpleNamespace(bot=None))
            durations.append(time.monotonic() - started)
        return durations

    def unexpected_credentials():
        raise AssertionError("A status summary tried to load model credentials")

    lock = sqlite_connection(checkpoint) if checkpoint_kind == "locked" else nullcontext()
    with lock as writer, monkeypatch.context() as status_context:
        status_context.setattr("nullion.settings._load_credentials", unexpected_credentials)
        if writer is not None:
            writer.execute("PRAGMA journal_mode=DELETE")
            writer.execute("BEGIN EXCLUSIVE")
        durations = asyncio.run(submit_status_commands())
    assert sum(durations) / len(durations) < 2, durations
    assert len(deliveries) == 2
    assert all("anthropic / configured-model" in message for message in deliveries), deliveries
    expected = (
        "Showing local status while the shared runtime snapshot is unavailable."
        if checkpoint_kind == "locked" else "Doctor: 1 pending action"
    )
    assert all(expected in message for message in deliveries), deliveries
    assert not runtime.store.list_doctor_actions(), "The read must not replace the live runtime store"

    env_path.write_text("NULLION_TELEGRAM_OPERATOR_CHAT_ID=456\n", encoding="utf-8")
    update = SimpleNamespace(update_id=3, message=Message("/status", 3))
    asyncio.run(service.on_message(update, SimpleNamespace(bot=None)))
    assert deliveries[-1] == "Unauthorized messaging identity."

    with TestClient(web_app.create_app(runtime, None, ToolRegistry())) as client:
        started = time.monotonic()
        response = client.post("/api/chat", json={"text": "/status", "conversation_id": "web:status-summary"})
        assert time.monotonic() - started < 2
    assert response.status_code == 200
    assert "Doctor: 1 pending action" in response.json()["text"]


def test_telegram_access_commands_refresh_saved_records_without_loading_history(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from dataclasses import replace

    from nullion import telegram_app
    from nullion.approvals import ApprovalStatus, create_approval_request
    from nullion.config import load_settings
    from nullion.runtime import bootstrap_persistent_runtime
    from nullion.runtime_persistence import read_runtime_status_store
    from nullion.sqlite_connections import sqlite_connection

    monkeypatch.setenv("NULLION_HOME", str(tmp_path))
    env_path = tmp_path / ".env"
    env_path.write_text("NULLION_TELEGRAM_OPERATOR_CHAT_ID=123\n", encoding="utf-8")
    env_path.chmod(0o600)
    monkeypatch.setenv("NULLION_ENV_FILE", str(env_path))
    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    settings = load_settings(env={
        "NULLION_TELEGRAM_BOT_TOKEN": "123456:abcdefghijklmnopqrstuvwxyz",
        "NULLION_TELEGRAM_OPERATOR_CHAT_ID": "123",
    })
    service = telegram_app.ChatOperatorService(
        runtime=runtime,
        bot_token=settings.telegram.bot_token,
        operator_chat_id="123",
        settings=settings,
    )

    other = bootstrap_persistent_runtime(runtime.checkpoint_path)
    approval = create_approval_request("telegram:123", "use_tool", "fixture")
    other.store.add_approval_request(approval)
    other.checkpoint(force=True)
    assert not runtime.store.list_approval_requests()

    def slow_history(*args, **kwargs):
        time.sleep(5)
        raise AssertionError("Access controls must not load conversation history")

    original_loader = telegram_app.load_runtime_store
    monkeypatch.setattr(telegram_app, "load_runtime_store", slow_history)
    deliveries: list[str] = []

    class Message:
        caption = None
        chat = SimpleNamespace(id=123)
        from_user = SimpleNamespace(id=123, first_name="Ada", last_name="", username="ada")

        def __init__(self, text, message_id):
            self.text = text
            self.message_id = message_id

        async def reply_text(self, text, **kwargs):
            deliveries.append(text)
            return SimpleNamespace(message_id=self.message_id + 100, chat=self.chat)

    async def submit(commands, *, start=1):
        durations = []
        for index, text in enumerate(commands, start=start):
            update = SimpleNamespace(update_id=index, message=Message(text, index))
            started = time.monotonic()
            await service.on_message(update, SimpleNamespace(bot=None))
            durations.append(time.monotonic() - started)
        return durations

    durations = asyncio.run(submit(("/approvals@NullionBot", "/approval 1", "/grants", "/status")))
    assert sum(durations) / len(durations) < 2, durations
    assert "Approval inbox" in deliveries[0] and "fixture" in deliveries[0]
    assert approval.approval_id in deliveries[1]
    assert "No active permission grants" in deliveries[2]
    assert "Nulliøn status" in deliveries[3]

    with sqlite_connection(runtime.checkpoint_path) as writer:
        writer.execute("PRAGMA journal_mode=DELETE")
        writer.execute("BEGIN EXCLUSIVE")
        durations = asyncio.run(submit(("/approvals",), start=5))
    assert max(durations) < 2, durations
    assert "temporarily unavailable" in deliveries[-1]
    assert read_runtime_status_store(runtime.checkpoint_path).get_approval_request(approval.approval_id).status is ApprovalStatus.PENDING

    assert not runtime.store.list_approval_requests(), "Read-only commands replaced live authority state"
    earlier = create_approval_request("a:another", "use_tool", "competing")
    other.store.add_approval_request(earlier)
    other.checkpoint(force=True)
    monkeypatch.setattr(telegram_app, "load_runtime_store", original_loader)

    asyncio.run(submit(("/deny 1", "/approvals"), start=6))
    assert "fixture" in deliveries[-2] and approval.approval_id not in deliveries[-2]
    assert "competing" in deliveries[-1]
    current = read_runtime_status_store(runtime.checkpoint_path)
    assert current.get_approval_request(approval.approval_id).status is ApprovalStatus.DENIED
    assert current.get_approval_request(earlier.approval_id).status is ApprovalStatus.PENDING

    call_handler = telegram_app._call_handle_update_with_activity

    def changed_review_between_delivery_and_decision(*args, **kwargs):
        with sqlite_connection(runtime.checkpoint_path) as writer:
            writer.execute(
                "UPDATE approvals SET payload=json_set(payload,'$.context',json(?)) "
                "WHERE collection='approval_requests' AND item_key=?",
                ('{"revision": "new-saved-content"}', earlier.approval_id),
            )
        runtime.store.add_approval_request(replace(earlier, context={"revision": "new-saved-content"}))
        return call_handler(*args, **kwargs)

    monkeypatch.setattr(telegram_app, "_call_handle_update_with_activity", changed_review_between_delivery_and_decision)
    asyncio.run(submit(("/deny 1@NullionBot",), start=8))
    assert "changed" in deliveries[-1].lower()
    assert read_runtime_status_store(runtime.checkpoint_path).get_approval_request(
        earlier.approval_id).status is ApprovalStatus.PENDING

    await_list = ("/approvals",)
    asyncio.run(submit(await_list, start=9))
    list_key = ("123", None, "approval")
    assert list_key in service._access_lists

    async def unconfirmed_list(message, reply, *, receipt_callback=None, **kwargs):
        receipt_callback(SimpleNamespace(status="partial", text_delivered=True, message_id="109"))

    monkeypatch.setattr(telegram_app, "_deliver_reply", unconfirmed_list)
    asyncio.run(submit(await_list, start=10))
    assert list_key not in service._access_lists
