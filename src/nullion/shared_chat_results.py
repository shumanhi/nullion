"""Results of requests made in a channel that other people can read.

The answer becomes part of that channel's conversation, so it is always shown
there, wherever the request was approved.
"""

from __future__ import annotations

from nullion.users import MessagingChat, parse_messaging_chat, shared_chat_id


def asking_channel(runtime, approval_id: str) -> tuple[str, MessagingChat] | None:
    """Return the shared conversation that waits for this approval, if it is one."""
    from nullion.scheduled_budget import is_scheduled_budget_turn

    suspended = runtime.store.get_suspended_turn(approval_id)
    # Delegated and scheduled work deliver their own results.
    if suspended is None or suspended.task_id or is_scheduled_budget_turn(suspended):
        return None
    approval = runtime.store.get_approval_request(approval_id)
    flow = (getattr(approval, "context", None) or {}).get("trigger_flow")
    if isinstance(flow, dict) and flow.get("scheduled_task_run") is True:
        return None
    conversation_id = str(suspended.conversation_id or "")
    chat = parse_messaging_chat(conversation_id)
    if chat is None or chat.place is None:
        return None
    # Only the exact ID: a background run's ID never equals the chat it belongs to.
    exact = conversation_id == shared_chat_id(chat.channel, chat.place, chat.person)
    return (conversation_id, chat) if exact else None


def resume_in_asking_channel(runtime, approval_id: str, *, orchestrator=None, model_client=None, settings=None,
                             activity_callback=None) -> str | None:
    """Continue the request, show the result in its channel and return a note for whoever approved it."""
    from nullion.chat_operator import resume_approved_telegram_request
    from nullion.config import load_settings
    from nullion.member_approvals import approval_member
    from nullion.messaging_adapters import _approval_text_fallback_for_marker, split_tool_approval_marker
    from nullion.chat_text import finish_chat_reply
    from nullion.connections import workspace_id_for_principal
    from nullion.users import MessagingDeliveryTarget
    from nullion.workspace_notifications import broadcast_pending_approval, deliver_text_to_target

    asked = asking_channel(runtime, approval_id)
    if asked is None:
        return None
    conversation_id, chat = asked
    settings = settings or load_settings()
    reply = resume_approved_telegram_request(
        runtime, approval_id=approval_id, chat_id=conversation_id, settings=settings, model_client=model_client,
        agent_orchestrator=orchestrator, activity_callback=activity_callback)
    if not reply:
        return None
    marker = split_tool_approval_marker(reply)
    if marker is not None and marker.approval_id:
        if approval_member(runtime.store.get_approval_request(marker.approval_id)):
            broadcast_pending_approval(runtime, marker.approval_id, settings=settings)
            return "The request needs another permission. I sent it to the admin."
        reply = "\n\n".join(_approval_text_fallback_for_marker(
            runtime, marker.approval_id, conversation_id=conversation_id)) or reply
    else:
        reply = finish_chat_reply(reply)
    sent = deliver_text_to_target(MessagingDeliveryTarget(
        channel=chat.channel, target_id=chat.target_id, principal_id=conversation_id,
        workspace_id=workspace_id_for_principal(conversation_id), user_id="", display_name=""), reply, settings=settings)
    return ("The result is in the channel where the request was made." if sent
            else "I couldn't post the result in the channel where the request was made. Please ask again there.")


__all__ = ["asking_channel", "resume_in_asking_channel"]
