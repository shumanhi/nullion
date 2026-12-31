"""Workspace-scoped notification fanout for approvals and scheduled work."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import threading
from datetime import UTC, datetime
from functools import lru_cache
from typing import Any, Iterable, TypedDict

from langgraph.graph import END, START, StateGraph

from nullion.approval_display import (
    approval_display_from_request,
    numbered_approval_message,
    format_approval_detail_markdown,
)
from nullion.approvals import ApprovalRequest, ApprovalStatus, has_numbered_choices
from nullion.config import NullionSettings
from nullion.connections import workspace_id_for_principal
from nullion.events import make_event
from nullion.saved_history import saved_events
from nullion.users import messaging_delivery_targets_for_workspace

log = logging.getLogger(__name__)


def approval_workspace_id(approval: ApprovalRequest) -> str:
    context = approval.context if isinstance(approval.context, dict) else {}
    raw_workspace = context.get("workspace_id")
    if isinstance(raw_workspace, str) and raw_workspace.strip():
        return raw_workspace.strip()
    return workspace_id_for_principal(approval.requested_by)


def approval_notification_text(approval: ApprovalRequest) -> str:
    if has_numbered_choices(approval):
        # Sent outside a chat turn, so a bare number could belong to another request.
        return numbered_approval_message(approval, reply_here=False)
    workspace_id = approval_workspace_id(approval)
    display = approval_display_from_request(approval)
    from nullion.member_approvals import requester_line

    requester = requester_line(approval)
    lines = [
        f"{display.title}",
        requester or f"Workspace: {workspace_id}",
        f"Request: {display.label}",
    ]
    if display.detail:
        lines.append(format_approval_detail_markdown(display.detail))
    context = approval.context if isinstance(approval.context, dict) else {}
    html_preview_path = str(context.get("html_preview_path") or "").strip()
    if html_preview_path:
        lines.append(f"MEDIA:{html_preview_path}")
    lines.append(f"Approval ID: {approval.approval_id}")
    lines.append(
        f"Allow it: /approve {approval.approval_id}\nDeny it: /deny {approval.approval_id}" if requester
        else "Open the web dashboard or use the originating chat approval controls to decide.")
    return "\n".join(lines)


def _approval_broadcast_event_exists(store, approval_id: str) -> bool:
    try:
        return any(
            isinstance(event.payload, dict) and event.payload.get("approval_id") == approval_id
            for event in saved_events(store, "approval.notification.broadcasted")
        )
    except Exception:
        return False


def _record_approval_broadcast_event(store, approval: ApprovalRequest, *, workspace_id: str, targets: Iterable[str]) -> None:
    try:
        store.add_event(
            make_event(
                "approval.notification.broadcasted",
                "workspace_notifications",
                {
                    "approval_id": approval.approval_id,
                    "workspace_id": workspace_id,
                    "targets": list(targets),
                    "created_at": datetime.now(UTC).isoformat(),
                },
            )
        )
    except Exception:
        log.debug("Could not record approval notification event", exc_info=True)


def _run_delivery(coro) -> bool:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return bool(asyncio.run(coro))

    result: list[bool] = []
    errors: list[BaseException] = []

    def _runner() -> None:
        try:
            result.append(bool(asyncio.run(coro)))
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=_runner, name="nullion-approval-notification-delivery", daemon=True)
    thread.start()
    thread.join()
    if errors:
        raise errors[0]
    return bool(result[0]) if result else False


def _approval_origin_delivery_target(store, approval: ApprovalRequest) -> tuple[str, str] | None:
    try:
        suspended_turn = store.get_suspended_turn(approval.approval_id)
    except Exception:
        suspended_turn = None
    if suspended_turn is None:
        return None
    conversation_id = str(getattr(suspended_turn, "conversation_id", "") or "")
    channel, separator, identity = conversation_id.partition(":")
    channel = channel.strip().lower()
    from nullion.users import parse_messaging_chat

    if (chat := parse_messaging_chat(conversation_id)) is not None and (chat.place or chat.chat):
        return chat.channel, chat.target_id
    target_id = str(getattr(suspended_turn, "chat_id", "") or identity or "").strip()
    if target_id.startswith(f"{channel}:"):
        target_id = target_id.split(":", 1)[1].strip()
    if not separator or not channel or not target_id:
        return None
    return channel, target_id


def _is_origin_delivery_target(target, origin: tuple[str, str] | None) -> bool:
    if origin is None:
        return False
    origin_channel, origin_target_id = origin
    target_channel = str(getattr(target, "channel", "") or "").strip().lower()
    target_id = str(getattr(target, "target_id", "") or "").strip()
    if target_id.startswith(f"{target_channel}:"):
        target_id = target_id.split(":", 1)[1].strip()
    return target_channel == origin_channel and target_id == origin_target_id


class _ApprovalBroadcastState(TypedDict, total=False):
    runtime: Any
    approval: ApprovalRequest
    settings: NullionSettings | None
    store: Any
    workspace_id: str
    text: str
    targets: tuple[Any, ...]
    origin: tuple[str, str] | None
    delivered: tuple[str, ...]
    skipped_origin: bool
    skip_reason: str
    include_origin: bool


def _deliver_approval_notification_target(
    target,
    *,
    approval: ApprovalRequest,
    settings: NullionSettings | None,
    text: str,
    receipt_callback=None,
) -> bool:
    reply_markup = None
    if target.channel == "phone":
        from nullion.phone_store import PhoneStore

        PhoneStore().announce(target.user_id)  # Its app shows the request as a card.
        return True
    if target.channel == "telegram":
        from nullion.telegram_app import _approval_card_text, _build_approval_markup

        text, reply_markup = _approval_card_text(approval), _build_approval_markup(approval=approval)
    return deliver_text_to_target(target, text, settings=settings, reply_markup=reply_markup,
                                  receipt_callback=receipt_callback)


def _show_approval(deliveries, target, approval, *, text: str, settings) -> bool:
    """Send a card and note where it is, so that it closes once it was answered in another app."""
    receipts: list[Any] = []
    sent = _deliver_approval_notification_target(target, approval=approval, settings=settings, text=text,
                                                 receipt_callback=receipts.append)
    if sent and receipts and target.channel == "telegram":
        deliveries.remember_card("approval", approval.approval_id, f"{target.channel}:{target.target_id}",
                                 receipts[-1].message_id)
    return sent


def send_waiting_approval(deliveries, target, approval_id: str, *, settings) -> str:
    """Bring a card to an app that could not be reached before, unless it was answered meanwhile."""
    from nullion.runtime_persistence import read_approval_checkpoint

    # Another process may have asked, or taken the answer. Only what is saved counts.
    try:
        approval = read_approval_checkpoint(deliveries.runtime.checkpoint_path, approval_id).get_approval_request(approval_id)
    except (OSError, sqlite3.Error):
        return "pending"  # The database is busy, and nothing was sent.
    if approval is None:
        return "pending"  # Not saved yet.
    if approval.status is not ApprovalStatus.PENDING:
        return "obsolete"
    sent = _show_approval(deliveries, target, approval, text=approval_notification_text(approval), settings=settings)
    return "sent" if sent else "pending"


def deliver_text_to_target(target, text: str, *, settings: NullionSettings | None, reply_markup=None,
                           exact_artifact_paths: tuple[str, ...] | None = None, receipt_callback=None,
                           chat_metadata: dict[str, object] | None = None) -> bool:
    """Send one message to one app. ``chat_metadata`` is for an app whose delivery also saves the message in its chat."""
    files = {} if exact_artifact_paths is None else {"exact_artifact_paths": exact_artifact_paths}
    if target.channel == "telegram":
        bot_token = getattr(getattr(settings, "telegram", None), "bot_token", None)
        if not bot_token:
            return False
        from nullion.telegram_entrypoint import _send_operator_telegram_delivery

        return _run_delivery(_send_operator_telegram_delivery(
            bot_token,
            target.target_id,
            text,
            principal_id=target.principal_id,
            reply_markup=reply_markup,
            suppress_link_preview=True,
            **({"receipt_callback": receipt_callback} if receipt_callback is not None else {}),
            **files,
        ))
    if target.channel == "slack":
        bot_token = getattr(getattr(settings, "slack", None), "bot_token", None)
        if not bot_token:
            return False
        from nullion.slack_app import send_slack_platform_delivery

        return _run_delivery(send_slack_platform_delivery(
            bot_token=bot_token,
            channel=target.target_id,
            text=text,
            principal_id=target.principal_id,
            **files,
        ))
    if target.channel == "discord":
        bot_token = getattr(getattr(settings, "discord", None), "bot_token", None)
        if not bot_token:
            return False
        from nullion.discord_app import send_discord_platform_delivery

        return _run_delivery(send_discord_platform_delivery(
            bot_token=bot_token,
            channel_id=target.target_id,
            text=text,
            principal_id=target.principal_id,
            **files,
        ))
    if target.channel == "phone":
        from nullion.phone_chat import send_phone_platform_delivery

        return _run_delivery(send_phone_platform_delivery(
            user_id=target.target_id, text=text, principal_id=target.principal_id, metadata=chat_metadata,
            receipt_callback=receipt_callback, **files))
    return False


def _approval_broadcast_prepare_node(state: _ApprovalBroadcastState) -> dict[str, object]:
    approval = state["approval"]
    from nullion.admin_settings import SETTINGS_REQUEST_KIND
    from nullion.agent_turn_limits import is_bound_hard_limit, is_research_pause

    if approval.request_kind == SETTINGS_REQUEST_KIND:
        return {"delivered": (), "skip_reason": "settings_requester_only"}
    if is_bound_hard_limit(approval, None) or is_research_pause(approval):
        return {"delivered": (), "skip_reason": "tool_limit_requester_only"}
    from nullion.member_approvals import is_memory_card

    if is_memory_card(approval):
        return {"delivered": (), "skip_reason": "memory_requester_only"}
    if approval.status is not ApprovalStatus.PENDING:
        return {"delivered": (), "skip_reason": "approval_not_pending"}
    runtime = state.get("runtime")
    store = getattr(runtime, "store", None)
    if store is None:
        return {"delivered": (), "skip_reason": "store_unavailable"}
    if _approval_broadcast_event_exists(store, approval.approval_id):
        return {"delivered": (), "skip_reason": "already_broadcasted"}
    from nullion.member_approvals import approval_member

    # Only the admin can allow something for a member, so only the admin is asked.
    workspace_id = "workspace_admin" if approval_member(approval) else approval_workspace_id(approval)
    settings = state.get("settings")
    return {
        "store": store,
        "workspace_id": workspace_id,
        "text": approval_notification_text(approval),
        "targets": tuple(messaging_delivery_targets_for_workspace(workspace_id, settings=settings)),
        "origin": _approval_origin_delivery_target(store, approval),
        "delivered": (),
        "skipped_origin": False,
        "skip_reason": "",
    }


def _approval_broadcast_route_prepared(state: _ApprovalBroadcastState) -> str:
    return END if state.get("skip_reason") else "deliver"


def _approval_broadcast_deliver_node(state: _ApprovalBroadcastState) -> dict[str, object]:
    approval = state["approval"]
    settings = state.get("settings")
    text = str(state.get("text") or "")
    origin = state.get("origin")
    delivered: list[str] = []
    skipped_origin = False
    include_origin = bool(state.get("include_origin"))
    if include_origin:
        from nullion.member_approvals import tell_member, waiting_text

        # A scheduled job has no reply of its own that says why it paused.
        tell_member(approval, waiting_text(approval), settings=settings)
    from nullion.app_deliveries import SharedResult, app_deliveries_for
    from nullion.delivery_acknowledgement import UnconfirmedDelivery

    deliveries = app_deliveries_for(state["runtime"])
    for target in state.get("targets") or ():
        if not include_origin and _is_origin_delivery_target(target, origin):
            skipped_origin = True
            continue
        try:
            app = f"{target.channel}:{target.target_id}"
            if _show_approval(deliveries, target, approval, text=text, settings=settings):
                delivered.append(app)
            elif getattr(getattr(settings, target.channel, None), "bot_token", None):
                deliveries.wait_for(app, SharedResult(
                    id=f"approval:{approval.approval_id}:{app}", workspace_id=str(state.get("workspace_id") or ""), text=text,
                    kind="approval", principal_id=target.principal_id, facts={"approval_id": approval.approval_id}))
        except UnconfirmedDelivery:
            log.warning("Whether an approval card arrived in %s is unknown", target.channel)
        except Exception:
            log.warning("Workspace approval notification failed for %s", target.channel, exc_info=True)
    return {"delivered": tuple(delivered), "skipped_origin": skipped_origin}


def _approval_broadcast_finalize_node(state: _ApprovalBroadcastState) -> dict[str, object]:
    approval = state["approval"]
    delivered = tuple(state.get("delivered") or ())
    workspace_id = str(state.get("workspace_id") or approval_workspace_id(approval))
    store = state.get("store")
    if delivered and store is not None:
        _record_approval_broadcast_event(store, approval, workspace_id=workspace_id, targets=delivered)
    elif state.get("skipped_origin"):
        log.debug("Skipped approval notification back to originating chat for approval_id=%s", approval.approval_id)
    else:
        log.warning("Approval notification was not delivered for approval_id=%s workspace_id=%s", approval.approval_id, workspace_id)
    return {}


@lru_cache(maxsize=1)
def _compiled_approval_broadcast_graph():
    graph = StateGraph(_ApprovalBroadcastState)
    graph.add_node("prepare", _approval_broadcast_prepare_node)
    graph.add_node("deliver", _approval_broadcast_deliver_node)
    graph.add_node("finalize", _approval_broadcast_finalize_node)
    graph.add_edge(START, "prepare")
    graph.add_conditional_edges("prepare", _approval_broadcast_route_prepared, {"deliver": "deliver", END: END})
    graph.add_edge("deliver", "finalize")
    graph.add_edge("finalize", END)
    return graph.compile()


def broadcast_approval_request(
    runtime,
    approval: ApprovalRequest,
    *,
    settings: NullionSettings | None,
    include_origin: bool = False,
) -> tuple[str, ...]:
    final_state = _compiled_approval_broadcast_graph().invoke(
        {
            "runtime": runtime,
            "approval": approval,
            "settings": settings,
            "delivered": (),
            "include_origin": include_origin,
        },
        config={"configurable": {"thread_id": f"approval-broadcast:{approval.approval_id}"}},
    )
    return tuple(final_state.get("delivered") or ())


def broadcast_new_pending_approvals(
    runtime,
    *,
    before_ids: Iterable[str],
    settings: NullionSettings | None,
    include_origin: bool = False,
) -> tuple[str, ...]:
    store = getattr(runtime, "store", None)
    if store is None:
        return ()
    before = {str(item) for item in before_ids}
    delivered: list[str] = []
    for approval in store.list_approval_requests():
        if approval.status is not ApprovalStatus.PENDING:
            continue
        if approval.approval_id in before:
            continue
        delivered.extend(broadcast_approval_request(
            runtime,
            approval,
            settings=settings,
            include_origin=include_origin,
        ))
    return tuple(delivered)


def broadcast_pending_approval(
    runtime,
    approval_id: str | None,
    *,
    settings: NullionSettings | None,
    include_origin: bool = False,
) -> tuple[str, ...]:
    if not approval_id:
        return ()
    store = getattr(runtime, "store", None)
    if store is None:
        return ()
    approval = store.get_approval_request(str(approval_id))
    if approval is None:
        return ()
    return broadcast_approval_request(runtime, approval, settings=settings, include_origin=include_origin)


__all__ = [
    "approval_notification_text",
    "approval_workspace_id",
    "broadcast_approval_request",
    "broadcast_pending_approval",
    "broadcast_new_pending_approvals",
]
