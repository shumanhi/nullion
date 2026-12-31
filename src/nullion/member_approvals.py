"""Requests from members that only the admin can decide."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from contextvars import ContextVar
import logging
import threading

from nullion.approval_display import approval_display_from_request

log = logging.getLogger(__name__)
_ANSWERING: ContextVar[str | None] = ContextVar("answering_principal", default=None)


def is_memory_card(approval) -> bool:
    """A question before memories are deleted. It grants no access: the person decides about their own data."""
    return approval is not None and approval.action == "use_tool" and approval.resource == "memory_forget"


def own_memory_member(approval) -> str | None:
    """The member whose memories this card is about. Only they see it and answer it."""
    from nullion.users import member_principal

    return member_principal(approval.requested_by) if is_memory_card(approval) else None


def decided_by_member(approval) -> bool:
    """Whether a member decides this themselves: a paused request, or their own memories."""
    return approval is not None and (is_member_limit_card(approval) or own_memory_member(approval) is not None)


def is_the_member(approval, principal: str | None) -> bool:
    """Whether this person made a member's request. Two unknown people are never the same."""
    from nullion.users import UNKNOWN_MEMBER_PRINCIPAL, member_principal

    asking = member_principal(approval.requested_by)
    return asking not in {None, UNKNOWN_MEMBER_PRINCIPAL} and asking == member_principal(principal)


@contextmanager
def answering_as(principal: str | None):
    """Name who presses or types the answer. Without it, a member's memory card takes no answer."""
    token = _ANSWERING.set(principal)
    try:
        yield
    finally:
        _ANSWERING.reset(token)


def require_own_answer(approval) -> None:
    from nullion.approvals import ApprovalDecisionConflict

    if own_memory_member(approval) is not None and not is_the_member(approval, _ANSWERING.get()):
        raise ApprovalDecisionConflict("Only the person who asked can answer this, in their own chat.")


def approval_member(approval) -> str | None:
    """Return the member who needs the admin's decision, or None for the admin's own request."""
    from nullion.admin_settings import SETTINGS_REQUEST_KIND
    from nullion.agent_turn_limits import is_bound_hard_limit
    from nullion.users import member_principal

    # A tool budget continues the person's own request; it grants no access.
    if (approval is None or approval.action not in {"use_tool", "allow_boundary"}
            or approval.request_kind == SETTINGS_REQUEST_KIND or is_bound_hard_limit(approval, None)
            or is_memory_card(approval)):
        return None
    return member_principal(approval.requested_by)


def is_member_limit_card(approval) -> bool:
    """A paused request of a member. It holds their answer and only they decide it."""
    from nullion.agent_turn_limits import is_agent_turn_limit_extension_request, is_scheduled_limit_request
    from nullion.users import member_principal

    return (is_agent_turn_limit_extension_request(approval) and not is_scheduled_limit_request(approval)
            and member_principal(approval.requested_by) is not None)


def member_display_name(member: str | None) -> str:
    from nullion.users import users_for_member_principal

    return " and ".join(user.display_name for user in users_for_member_principal(member)) or "Someone without access"


def requester_line(approval) -> str:
    member = approval_member(approval)
    if member is None:
        return ""
    shared = (approval.action == "allow_boundary"
              and (approval.context or {}).get("boundary_kind", "outbound_network") == "outbound_network")
    return f"{member_display_name(member)} is asking. " + (
        "Web access is shared, so your yes counts for everyone who uses Nullion." if shared
        else "This applies only to them.")


def waiting_text(approval) -> str:
    label = approval_display_from_request(approval).label
    return (f"This needs the admin's permission: {label}.\n\n"
            "I've asked them. I'll continue here if they allow it.")


def member_targets(approval, *, settings) -> tuple:
    """Return the member's own chats."""
    from nullion.users import messaging_delivery_targets_for_workspace, users_for_member_principal, workspace_id_for_user

    users = users_for_member_principal(approval_member(approval), settings=settings)
    ids = {user.user_id for user in users}
    return tuple(target for workspace_id in dict.fromkeys(map(workspace_id_for_user, users))
                 for target in messaging_delivery_targets_for_workspace(workspace_id, settings=settings)
                 if target.user_id in ids)


def tell_member(approval, text: str, *, settings=None) -> bool:
    """Send a short update to the member's chat. A failed send never changes the decision."""
    from nullion.config import load_settings
    from nullion.workspace_notifications import deliver_text_to_target

    if approval_member(approval) is None:
        return False
    sent = False
    try:
        settings = settings or load_settings()
        for target in member_targets(approval, settings=settings):
            sent = deliver_text_to_target(target, text, settings=settings) or sent
    except Exception:
        log.warning("Could not tell a member about approval %s", approval.approval_id, exc_info=True)
    return sent


def tell_member_denied(approval) -> bool:
    label = approval_display_from_request(approval).label
    return tell_member(approval, f"The admin didn't allow this: {label}.")


async def resume_member_request(runtime, approval, *, orchestrator=None, model_client=None, settings=None) -> str | None:
    """Continue an approved request and deliver its result to the member, not to the admin.

    Returns a note for the admin if the result belongs to a shared channel instead.
    """
    from nullion.approval_resume import approval_resume_claimed
    from nullion.chat_operator import resume_approved_telegram_request
    from nullion.config import load_settings
    from nullion.messaging_adapters import split_tool_approval_marker

    if await asyncio.to_thread(approval_resume_claimed, runtime, approval.approval_id):
        return  # Already continuing or finished.
    settings = settings or load_settings()
    label = approval_display_from_request(approval).label
    retry_text = f"The admin allowed this: {label}. Please send your request again."
    suspended = runtime.store.get_suspended_turn(approval.approval_id)
    if suspended is None:
        await asyncio.to_thread(tell_member, approval, retry_text, settings=settings)
        return
    from nullion.shared_chat_results import asking_channel, resume_in_asking_channel

    if asking_channel(runtime, approval.approval_id) is not None:
        note = await asyncio.to_thread(
            resume_in_asking_channel, runtime, approval.approval_id, orchestrator=orchestrator,
            model_client=model_client, settings=settings)
        await asyncio.to_thread(tell_member, approval, note or retry_text, settings=settings)
        return note or "I couldn't continue their request. I asked them to send it again."
    channel, _, target = str(suspended.conversation_id or "").partition(":")
    # Any other saved chat belongs to someone else. The result then goes to the member's own.
    if channel == "telegram" and target in {
            own.target_id for own in member_targets(approval, settings=settings) if own.channel == channel}:
        from nullion.web_app import _resume_telegram_turn_from_web_approval

        payload = await _resume_telegram_turn_from_web_approval(
            runtime, approval_id=approval.approval_id, suspended_turn=suspended, orchestrator=orchestrator,
            bot_token=getattr(getattr(settings, "telegram", None), "bot_token", None), model_client=model_client,
            settings=settings)
        if payload is None:
            await asyncio.to_thread(tell_member, approval, retry_text, settings=settings)
        return
    reply = await asyncio.to_thread(
        resume_approved_telegram_request, runtime, approval_id=approval.approval_id,
        chat_id=suspended.conversation_id or suspended.chat_id, settings=settings,
        model_client=model_client, agent_orchestrator=orchestrator)
    marker = split_tool_approval_marker(reply) if isinstance(reply, str) else None
    if marker is not None and marker.approval_id:
        await asyncio.to_thread(ask_admin, runtime, marker.approval_id, settings=settings)
        return
    await asyncio.to_thread(tell_member, approval, reply or retry_text, settings=settings)


def continue_other_members(runtime, approval_ids, *, orchestrator=None, model_client=None, settings=None):
    """Continue, in the background, members' requests that one decision allowed together with another."""
    waiting = [approval for approval in map(runtime.store.get_approval_request, approval_ids)
               if approval_member(approval) is not None]
    if not waiting:
        return None

    def run():
        for approval in waiting:
            try:
                asyncio.run(resume_member_request(
                    runtime, approval, orchestrator=orchestrator, model_client=model_client, settings=settings))
            except Exception:
                log.exception("Failed to continue a member's approved request (approval_id=%s)", approval.approval_id)
                label = approval_display_from_request(approval).label
                tell_member(approval, f"The admin allowed this: {label}. Please send your request again.",
                            settings=settings)

    thread = threading.Thread(target=run, name="nullion-member-approvals", daemon=True)
    thread.start()
    return thread


def ask_admin(runtime, approval_id: str, *, settings=None) -> None:
    """Send a member's request to the admin and tell the member that it is waiting."""
    from nullion.config import load_settings
    from nullion.workspace_notifications import broadcast_pending_approval

    settings = settings or load_settings()
    broadcast_pending_approval(runtime, approval_id, settings=settings)
    approval = runtime.store.get_approval_request(approval_id)
    if approval is not None:
        tell_member(approval, waiting_text(approval), settings=settings)


__all__ = [
    "answering_as",
    "approval_member",
    "ask_admin",
    "continue_other_members",
    "decided_by_member",
    "is_memory_card",
    "member_display_name",
    "requester_line",
    "resume_member_request",
    "tell_member",
    "tell_member_denied",
    "waiting_text",
]
