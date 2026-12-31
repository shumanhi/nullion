from __future__ import annotations

from nullion.sqlite_connections import sqlite_connection

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime
from functools import lru_cache
import json
import logging
from pathlib import Path
import threading
from typing import Any, TypedDict

from langgraph.graph import END, START, StateGraph

from nullion.chat_text import presentation_prefix
from nullion.config import NullionSettings, load_settings
from nullion.delivery_acknowledgement import UnconfirmedDelivery
from nullion.connections import workspace_id_for_principal
from nullion.scheduler import disable_task, mark_task_ran
from nullion.users import MessagingDeliveryTarget, messaging_delivery_targets_for_workspace, resolve_telegram_user


logger = logging.getLogger(__name__)
ReminderSend = Callable[[str, str], Awaitable[bool]]
_REMINDER_DELIVERY_CLAIM_LOCK = threading.Lock()


def _settings_for_reminder_delivery(settings: NullionSettings | None) -> NullionSettings | None:
    if settings is not None:
        return settings
    try:
        return load_settings()
    except Exception:
        logger.debug("Could not load settings for workspace reminder fanout", exc_info=True)
        return None


def _target_key_for_chat_id(chat_id: object) -> str:
    text = str(chat_id or "").strip()
    if not text:
        return ""
    from nullion.users import parse_messaging_chat

    if (chat := parse_messaging_chat(text)) is not None:
        return f"{chat.channel}:{chat.target_id}"
    if ":" in text:
        channel, target_id = text.split(":", 1)
        return f"{channel.strip().lower()}:{target_id.strip()}"
    return f"telegram:{text}"


def _target_key(target: MessagingDeliveryTarget) -> str:
    return f"{target.channel}:{target.target_id}"


def _workspace_id_for_reminder_chat_id(chat_id: object, settings: NullionSettings | None) -> str:
    text = str(chat_id or "").strip()
    if not text or ":" in text:
        return workspace_id_for_principal(text)
    try:
        user = resolve_telegram_user(text, settings)
        return user.workspace_id or "workspace_admin"
    except Exception:
        logger.debug("Could not resolve Telegram reminder workspace for chat_id=%s", text, exc_info=True)
        return workspace_id_for_principal(text)


def _target_has_delivery_credentials(target: MessagingDeliveryTarget, settings: NullionSettings | None) -> bool:
    if settings is None:
        return False
    if target.channel == "telegram":
        return bool(getattr(getattr(settings, "telegram", None), "bot_token", None))
    if target.channel == "slack":
        return bool(getattr(getattr(settings, "slack", None), "bot_token", None))
    if target.channel == "discord":
        return bool(getattr(getattr(settings, "discord", None), "bot_token", None))
    return target.channel == "phone"  # A phone is only a target once it is paired.


async def _send_workspace_reminder_target(
    target: MessagingDeliveryTarget,
    text: str,
    *,
    settings: NullionSettings | None,
    metadata: dict | None = None,
) -> bool:
    if settings is None:
        return False
    if target.channel == "telegram":
        bot_token = getattr(getattr(settings, "telegram", None), "bot_token", None)
        if not bot_token:
            return False
        from nullion.telegram_entrypoint import _send_operator_telegram_delivery

        return await _send_operator_telegram_delivery(
            bot_token,
            target.target_id,
            text,
            principal_id=target.principal_id,
            suppress_link_preview=True,
        )
    if target.channel == "slack":
        bot_token = getattr(getattr(settings, "slack", None), "bot_token", None)
        if not bot_token:
            return False
        from nullion.slack_app import send_slack_platform_delivery

        return await send_slack_platform_delivery(
            bot_token=bot_token,
            channel=target.target_id,
            text=text,
            principal_id=target.principal_id,
        )
    if target.channel == "discord":
        bot_token = getattr(getattr(settings, "discord", None), "bot_token", None)
        if not bot_token:
            return False
        from nullion.discord_app import send_discord_platform_delivery

        return await send_discord_platform_delivery(
            bot_token=bot_token,
            channel_id=target.target_id,
            text=text,
            principal_id=target.principal_id,
        )
    if target.channel == "phone":
        from nullion.phone_chat import send_phone_platform_delivery

        return await send_phone_platform_delivery(user_id=target.target_id, text=text, principal_id=target.principal_id,
                                                  metadata=metadata)
    return False


async def _deliver_reminder(
    reminder,
    text: str,
    *,
    send: ReminderSend,
    settings: NullionSettings | None,
    runtime: Any = None,
) -> bool:
    resolved_settings = _settings_for_reminder_delivery(settings)
    workspace_id = _workspace_id_for_reminder_chat_id(getattr(reminder, "chat_id", None), resolved_settings)
    targets = tuple(
        target
        for target in messaging_delivery_targets_for_workspace(workspace_id, settings=resolved_settings)
        if _target_has_delivery_credentials(target, resolved_settings)
    )
    delivered_targets: set[str] = set()
    uncertain_targets: set[str] = set()
    target_keys = {_target_key(target) for target in targets}

    from nullion.delivered_notices import reminder_notice_metadata, save_reminder_notice

    notice = reminder_notice_metadata(getattr(reminder, "task_id", None))
    for target in targets:
        try:
            if await _send_workspace_reminder_target(target, text, settings=resolved_settings, metadata=notice):
                delivered_targets.add(_target_key(target))
        except UnconfirmedDelivery:
            uncertain_targets.add(_target_key(target))
        except Exception:
            logger.warning("Workspace reminder delivery failed for %s", target.channel, exc_info=True)

    origin_key = _target_key_for_chat_id(getattr(reminder, "chat_id", None))
    if origin_key and origin_key not in delivered_targets | uncertain_targets:
        try:
            if await send(getattr(reminder, "chat_id", ""), text):
                delivered_targets.add(origin_key)
        except UnconfirmedDelivery:
            uncertain_targets.add(origin_key)
        except Exception:
            logger.warning(
                "Reminder delivery failed (chat_id=%s, task_id=%s)",
                getattr(reminder, "chat_id", None),
                getattr(reminder, "task_id", None),
                exc_info=True,
            )

    for key in delivered_targets:
        # The web chat and the phone app save their own copy before they show the reminder.
        if not key.startswith(("web:", "phone:")):
            await asyncio.to_thread(save_reminder_notice, key, text, getattr(reminder, "task_id", None))

    if runtime is not None and await asyncio.to_thread(
            _share_reminder, runtime, reminder, text, workspace_id, target_keys, delivered_targets, uncertain_targets):
        # An app that can't be reached now catches up later. Trying again would repeat the reminder in the others.
        return True
    if uncertain_targets:
        exc = UnconfirmedDelivery()
        exc.confirmed_text = bool(delivered_targets)
        raise exc
    if origin_key:
        return origin_key in delivered_targets
    if target_keys:
        return target_keys.issubset(delivered_targets)
    return False


def _share_reminder(runtime, reminder, text, workspace_id, tried, delivered, uncertain) -> bool:
    from nullion.app_deliveries import DELIVERED, OPEN, UNKNOWN, SharedResult, app_deliveries_for, app_of_chat
    from nullion.delivered_notices import reminder_notice_metadata

    def outcome(key):
        return DELIVERED if key in delivered else UNKNOWN if key in uncertain else OPEN

    task_id, chat_id = str(getattr(reminder, "task_id", "") or ""), str(getattr(reminder, "chat_id", "") or "")
    due = getattr(reminder, "due_at", None)
    return app_deliveries_for(runtime).share(
        SharedResult(id=f"reminder:{task_id}:{due.isoformat() if due else ''}", workspace_id=workspace_id, text=text,
                     kind="reminder", facts={"chat_metadata": reminder_notice_metadata(task_id)}),
        came_from=chat_id, state=outcome(_target_key_for_chat_id(chat_id)),
        settled={app: outcome(app) for app in tried if app != app_of_chat(chat_id)},
        conversation_id=chat_id if chat_id.startswith("web:") else None)


async def deliver_due_reminders_once(
    runtime,
    *,
    send: ReminderSend,
    now: datetime | None = None,
    settings: NullionSettings | None = None,
) -> int:
    final_state = await _compiled_due_reminder_delivery_graph().ainvoke(
        {
            "runtime": runtime,
            "send": send,
            "settings": settings,
            "now": now,
            "due_time": None,
            "due_tasks": [],
            "task_index": 0,
            "delivered": 0,
            "task": None,
            "reminder": None,
            "sent": False,
        },
        config={"recursion_limit": 10000},
    )
    return int(final_state.get("delivered") or 0)


class _DueReminderDeliveryState(TypedDict, total=False):
    runtime: Any
    send: ReminderSend
    settings: NullionSettings | None
    now: datetime | None
    due_time: datetime | None
    due_tasks: list[Any]
    task_index: int
    delivered: int
    task: Any | None
    reminder: Any | None
    sent: bool
    claimed: bool


def _normalize_due_time(value: datetime | None) -> datetime:
    due_time = value or datetime.now(UTC)
    if due_time.tzinfo is None:
        due_time = due_time.replace(tzinfo=UTC)
    return due_time.astimezone(UTC)


def _claim_due_reminder(runtime: Any, task: Any, due_time: datetime):
    persistent_claim = _claim_due_reminder_persistently(runtime, task, due_time)
    if persistent_claim is not None:
        return persistent_claim
    with _REMINDER_DELIVERY_CLAIM_LOCK:
        reminder = runtime.store.get_reminder(task.task_id)
        current_task = (
            runtime.store.get_scheduled_task(task.task_id)
            if hasattr(runtime.store, "get_scheduled_task")
            else task
        )
        if reminder is None or reminder.delivered_at is not None:
            return None, None
        claimed_task = disable_task(mark_task_ran(current_task or task, due_time))
        runtime.store.add_reminder(replace(reminder, delivered_at=due_time))
        runtime.store.add_scheduled_task(claimed_task)
        runtime.checkpoint()
        return reminder, current_task or task


def _claim_due_reminder_persistently(runtime: Any, task: Any, due_time: datetime):
    checkpoint_path = Path(getattr(runtime, "checkpoint_path", "") or "")
    if checkpoint_path.suffix.lower() not in {".db", ".sqlite", ".sqlite3"} or not checkpoint_path.exists():
        return None
    task_id = str(getattr(task, "task_id", "") or "")
    if not task_id:
        return None
    try:
        with sqlite_connection(str(checkpoint_path), timeout=10, isolation_level=None) as conn:
            conn.execute("BEGIN IMMEDIATE")
            reminder_row = conn.execute(
                "SELECT payload FROM reminders_crons WHERE collection = ? AND item_key = ?",
                ("reminders", task_id),
            ).fetchone()
            if reminder_row is None:
                conn.execute("ROLLBACK")
                return (None, None)
            reminder_payload = json.loads(str(reminder_row[0]))
            if reminder_payload.get("delivered_at"):
                _sync_claimed_reminder_from_payload(runtime, task, reminder_payload)
                conn.execute("ROLLBACK")
                return (None, None)
            task_row = conn.execute(
                "SELECT payload FROM reminders_crons WHERE collection = ? AND item_key = ?",
                ("scheduled_tasks", task_id),
            ).fetchone()
            from nullion.runtime_persistence import _deserialize_reminder, _deserialize_scheduled_task
            persisted_reminder = _deserialize_reminder(reminder_payload)
            task_payload = json.loads(str(task_row[0])) if task_row is not None else {}
            if (not task_payload.get("enabled") or persisted_reminder.due_at > due_time):
                conn.execute("ROLLBACK")
                return (None, None)
            persisted_task = _deserialize_scheduled_task(task_payload)
            now = datetime.now(UTC).isoformat()
            claimed_reminder_payload = {**reminder_payload, "delivered_at": due_time.isoformat()}
            claimed_task_payload = {
                **task_payload,
                "task_id": task_id,
                "enabled": False,
                "last_run_at": due_time.isoformat(),
            }
            conn.execute(
                """UPDATE reminders_crons
                   SET payload = ?, updated_at = ?
                   WHERE collection = ? AND item_key = ? AND json_extract(payload, '$.delivered_at') IS NULL""",
                (json.dumps(claimed_reminder_payload, sort_keys=True), now, "reminders", task_id),
            )
            if conn.total_changes < 1:
                conn.execute("ROLLBACK")
                return (None, None)
            if task_row is not None:
                conn.execute(
                    """UPDATE reminders_crons
                       SET payload = ?, updated_at = ?
                       WHERE collection = ? AND item_key = ?""",
                    (json.dumps(claimed_task_payload, sort_keys=True), now, "scheduled_tasks", task_id),
                )
            conn.execute("INSERT OR REPLACE INTO runtime_meta (key,value) VALUES (?,?)",
                ("native_reminder:" + task_id, now))
            conn.execute("COMMIT")
    except Exception:
        logger.debug("Persistent reminder claim failed; skipping this delivery attempt", exc_info=True)
        return (None, None)
    claimed_task = disable_task(mark_task_ran(persisted_task, due_time))
    runtime.store.add_reminder(replace(persisted_reminder, delivered_at=due_time))
    runtime.store.add_scheduled_task(claimed_task)
    return persisted_reminder, persisted_task


def _sync_claimed_reminder_from_payload(runtime: Any, task: Any, reminder_payload: dict[str, object]) -> None:
    task_id = str(reminder_payload.get("task_id") or getattr(task, "task_id", "") or "")
    if not task_id:
        return
    reminder = runtime.store.get_reminder(task_id)
    delivered_at_raw = reminder_payload.get("delivered_at")
    if reminder is not None and delivered_at_raw:
        try:
            delivered_at = datetime.fromisoformat(str(delivered_at_raw).replace("Z", "+00:00"))
            if delivered_at.tzinfo is None:
                delivered_at = delivered_at.replace(tzinfo=UTC)
            runtime.store.add_reminder(replace(reminder, delivered_at=delivered_at.astimezone(UTC)))
        except ValueError:
            pass
    current_task = (
        runtime.store.get_scheduled_task(task_id)
        if hasattr(runtime.store, "get_scheduled_task")
        else task
    )
    if current_task is not None:
        runtime.store.add_scheduled_task(disable_task(current_task))


def _rollback_due_reminder_claim(runtime: Any, task: Any, reminder: Any) -> None:
    with _REMINDER_DELIVERY_CLAIM_LOCK:
        current = runtime.store.get_reminder(reminder.task_id)
        if current is not None and current.delivered_at is None:
            return
        commit = getattr(runtime, "commit_reminder_change", None)
        if callable(commit):
            # A delivery failure cannot undo a concurrent edit or deletion.
            if current is None or (current.text, current.chat_id, current.due_at) != (
                    reminder.text, reminder.chat_id, reminder.due_at):
                return
            try:
                commit(reminder.task_id, task=task, reminder=replace(reminder, delivered_at=None),
                    previous_reminder=current)
            except ValueError:
                logger.debug("Reminder changed before claim rollback", exc_info=True)
            return
        runtime.store.add_reminder(replace(reminder, delivered_at=None))
        runtime.store.add_scheduled_task(task)
        runtime.checkpoint()


async def _due_reminder_load_tasks_node(state: _DueReminderDeliveryState) -> dict[str, object]:
    due_time = _normalize_due_time(state.get("now"))
    refresh = getattr(state["runtime"], "refresh_reminders", None)
    if callable(refresh):
        await asyncio.to_thread(refresh)
    if hasattr(state["runtime"].store, "list_scheduled_tasks"):
        from nullion.runtime import run_due_scheduled_tasks

        due_tasks = await asyncio.to_thread(run_due_scheduled_tasks, state["runtime"].store, due_time)
    else:
        due_tasks = await asyncio.to_thread(state["runtime"].run_due_scheduled_tasks, now=due_time)
    return {"due_time": due_time, "due_tasks": list(due_tasks or ()), "task_index": 0, "delivered": 0}


def _due_reminder_select_task_node(state: _DueReminderDeliveryState) -> dict[str, object]:
    due_tasks = list(state.get("due_tasks") or [])
    task_index = int(state.get("task_index") or 0)
    if task_index >= len(due_tasks):
        return {"task": None, "reminder": None, "sent": False, "claimed": False}
    task = due_tasks[task_index]
    due_time = state.get("due_time")
    if due_time is None:
        return {"task": task, "reminder": None, "sent": False, "claimed": False}
    reminder, original_task = _claim_due_reminder(state["runtime"], task, due_time)
    if reminder is None or original_task is None:
        return {"task": task, "reminder": None, "sent": False, "claimed": False}
    return {"task": original_task, "reminder": reminder, "sent": False, "claimed": True}


def _due_reminder_route_selected(state: _DueReminderDeliveryState) -> str:
    if state.get("task") is None:
        return END
    if state.get("reminder") is None:
        return "advance"
    return "deliver"


async def _due_reminder_deliver_node(state: _DueReminderDeliveryState) -> dict[str, object]:
    reminder = state.get("reminder")
    if reminder is None:
        return {"sent": False}
    try:
        sent = await _deliver_reminder(
            reminder,
            f"{presentation_prefix('scheduled')}Reminder: {reminder.text}",
            send=state["send"],
            settings=state.get("settings"),
            runtime=state["runtime"],
        )
    except UnconfirmedDelivery as exc:
        # Keep the durable claim. Rolling it back would resend a message that
        # may already be visible, including through the origin fallback.
        from nullion.events import make_event
        runtime = state["runtime"]
        runtime.store.add_event(make_event(event_type="reminder.delivery.unknown", actor="runtime",
            payload={"task_id": reminder.task_id, "delivery_progress": exc.progress()}))
        runtime.checkpoint()
        return {"sent": False, "claimed": False}
    return {"sent": bool(sent)}


def _due_reminder_mark_delivered_node(state: _DueReminderDeliveryState) -> dict[str, object]:
    if not state.get("sent"):
        task = state.get("task")
        reminder = state.get("reminder")
        if state.get("claimed") and task is not None and reminder is not None:
            _rollback_due_reminder_claim(state["runtime"], task, reminder)
        return {}
    task = state.get("task")
    reminder = state.get("reminder")
    due_time = state.get("due_time")
    if task is None or reminder is None or due_time is None:
        return {}
    return {"delivered": int(state.get("delivered") or 0) + 1}


def _due_reminder_advance_node(state: _DueReminderDeliveryState) -> dict[str, object]:
    return {"task_index": int(state.get("task_index") or 0) + 1, "task": None, "reminder": None, "sent": False, "claimed": False}


@lru_cache(maxsize=1)
def _compiled_due_reminder_delivery_graph():
    graph = StateGraph(_DueReminderDeliveryState)
    graph.add_node("load_tasks", _due_reminder_load_tasks_node)
    graph.add_node("select_task", _due_reminder_select_task_node)
    graph.add_node("deliver", _due_reminder_deliver_node)
    graph.add_node("mark_delivered", _due_reminder_mark_delivered_node)
    graph.add_node("advance", _due_reminder_advance_node)
    graph.add_edge(START, "load_tasks")
    graph.add_edge("load_tasks", "select_task")
    graph.add_conditional_edges("select_task", _due_reminder_route_selected, {"deliver": "deliver", "advance": "advance", END: END})
    graph.add_edge("deliver", "mark_delivered")
    graph.add_edge("mark_delivered", "advance")
    graph.add_edge("advance", "select_task")
    return graph.compile()


async def run_reminder_delivery_loop(
    runtime,
    *,
    send: ReminderSend,
    interval_seconds: float = 15.0,
    settings: NullionSettings | None = None,
) -> None:
    from nullion.app_deliveries import app_deliveries_for

    while True:
        try:
            await deliver_due_reminders_once(runtime, send=send, settings=settings)
            await asyncio.to_thread(app_deliveries_for(runtime).stand_in_for_web)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.warning("Reminder delivery loop failed; will retry.", exc_info=True)
        await asyncio.sleep(interval_seconds)


__all__ = ["deliver_due_reminders_once", "run_reminder_delivery_loop"]
