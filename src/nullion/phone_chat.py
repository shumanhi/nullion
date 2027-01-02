"""The chat of a person with a paired phone: takes their messages, and saves what goes to them.

The encrypted chat history is what the phone shows. So a message counts as sent when it is saved there: the phone
service shows it at once or, while the phone is away, keeps it for the next time. This module knows nothing about
the connection, so every part of Nullion can deliver to a phone without loading it.
"""
from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from dataclasses import dataclass, replace
import logging
from pathlib import Path

from nullion.agent_turn_limits import is_agent_turn_limit_extension_request
from nullion.answer_preview import AnswerPreview
from nullion.approval_context import approval_belongs_to_conversation
from nullion.approval_display import approval_display_from_request
from nullion.approval_resume import ScheduledReportPublication
from nullion.approvals import is_calendar_change_approval
from nullion.chat_attachments import FILES_WITHOUT_WORDS
from nullion.chat_text import strip_emoji_characters
from nullion.chat_store import get_chat_store
from nullion.config import NullionSettings, load_settings
from nullion.delivery_acknowledgement import UnconfirmedDelivery, deliver_attachment_batch
from nullion.member_approvals import approval_member, is_member_limit_card, requester_line
from nullion.messaging_adapters import (
    DeliveryContract,
    MessagingIngress,
    VerifiedUploadChanged,
    execute_platform_reply_delivery,
    handle_messaging_ingress_result,
    save_messaging_attachment,
    principal_id_for_messaging_identity,
    require_authorized_ingress,
)
from nullion.messaging_turn_graph import publish_approval_review
from nullion.operator_commands import is_stop_command_text
from nullion.phone_history import page, shown_message
from nullion.phone_store import PhoneStore, users_with_phones
from nullion.phone_voice import can_take_voice, words_of
from nullion.reply_to import quote_to_show, quoted_files, quoted_message, reply_context
from nullion.request_progress import RequestProgressDelivery
from nullion.shared_location import SharedLocation
from nullion.session_stop import stop_session_async, stop_session_reply
from nullion.turn_dispatch_graph import GLOBAL_TURN_DISPATCH_TRACKER
from nullion.turn_relationship_evidence import has_structured_turn_relationship_evidence
from nullion.users import is_authorized_messaging_identity, parse_messaging_chat, phone_chat_id
from nullion.voice_messages import NotHeard

logger = logging.getLogger(__name__)
NEWS_MESSAGES = 100
_listener = ThreadPoolExecutor(1, "phone-voice")     # One voice message at a time. It can take minutes, so not in the shared pool.
NOT_SAVED = "This message couldn’t be saved yet. Your phone sends it again by itself the next time it connects."
INTERRUPTED = "Nullion was restarted while it worked on this. Please send it again."


@dataclass(frozen=True, slots=True)
class Upload:
    """A file that has arrived completely from the phone, but belongs to no message yet."""

    path: Path
    name: str
    media_type: str


def save_phone_message(store: PhoneStore, user_id: str, role: str, text: str, *, request: str | None = None,
                       files=(), is_error: bool = False, choices=(), metadata: dict | None = None,
                       chat: str | None = None) -> int:
    """Save a message in the person's chat, the present one if none is named, and tell the phone service about it."""
    from nullion.users import display_name_for_user_id

    metadata = {**(metadata or {}), **{key: value for key, value in (
        ("phone_request", request), ("phone_files", list(files)), ("phone_choices", list(choices))) if value}}
    message = get_chat_store().save_message(
        chat or store.current_chat(user_id), role, text, is_error=is_error, metadata=metadata or None,
        channel=phone_chat_id(user_id), channel_label=f"Phone · {display_name_for_user_id(user_id)}")
    store.announce(user_id, message)
    return message


class _Publication:
    """How the shared delivery puts one answer into the chat."""

    def __init__(self, store: PhoneStore, user_id: str, request: str | None = None, choices=lambda: (),
                 metadata: dict | None = None, chat: str | None = None):
        self.store, self.user_id, self.request, self.choices, self.metadata = store, user_id, request, choices, metadata
        self.chat = chat
        self.message_id: str | None = None

    async def _save(self, text: str, files=()) -> bool:
        saved = await asyncio.to_thread(
            save_phone_message, self.store, self.user_id, "bot", text, request=self.request, files=files,
            choices=self.choices(), metadata=self.metadata, chat=self.chat)
        self.message_id = str(saved)
        return saved > 0

    async def send_text(self, text: str) -> bool:
        return await self._save(text)

    async def send_files(self, caption: str | None, paths) -> bool:
        kept = []

        async def keep(_index, path):
            kept.append(await asyncio.to_thread(self.store.keep_file, self.user_id, Path(path), self.chat))

        await deliver_attachment_batch(paths, keep)
        return await self._save(caption or ", ".join(file["name"] for file in kept), kept)


async def send_phone_platform_delivery(
    *, user_id: str, text: str, principal_id: str | None = None, message_only: bool = False,
    exact_artifact_paths: tuple[str, ...] | None = None, verified_artifact_digests: dict[str, str] | None = None,
    receipt_callback=None, metadata: dict | None = None,
) -> bool:
    """Deliver a report, reminder or notice to every phone of one person. Works from any Nullion program.

    True means that it is saved for them, not that a phone has shown it. Without a phone, with the phone app off, or
    for somebody who may not use Nullion any more, it is refused.
    """
    try:
        settings = await asyncio.to_thread(load_settings)
        if (user_id not in await asyncio.to_thread(users_with_phones, settings)
                or not await asyncio.to_thread(is_authorized_messaging_identity, "phone", user_id, settings)):
            return False
        store = await asyncio.to_thread(PhoneStore)
        publication = _Publication(store, user_id, metadata=metadata)
        result = await execute_platform_reply_delivery(
            text, channel="phone", target_id=user_id, principal_id=principal_id,
            delivery_contract=DeliveryContract.message_only() if message_only else None,
            exact_artifact_paths=exact_artifact_paths, verified_artifact_digests=verified_artifact_digests,
            delivered_message_id=lambda: publication.message_id,
            send_text=publication.send_text, send_attachments=publication.send_files,
        )
        if receipt_callback is not None:
            receipt_callback(result.publication_receipt)
        return result.require_delivery_acknowledgement()
    except (UnconfirmedDelivery, VerifiedUploadChanged):
        raise
    except Exception:
        logger.warning("Phone delivery failed", exc_info=True)
        return False


# ── Requests for the person's OK ───────────────────────────────────────────
@dataclass(frozen=True, slots=True)
class Decision:
    label: str
    command: str


def _decisions(approval) -> list[Decision]:
    """What a card offers. The words say what the command really allows."""
    from nullion.admin_settings import SETTINGS_REQUEST_KIND
    from nullion.approval_decisions import is_outbound_boundary_approval

    approve, deny = f"/approve {approval.approval_id}", f"/deny {approval.approval_id}"
    labels = approval_display_from_request(approval).choices
    if is_calendar_change_approval(approval) or is_agent_turn_limit_extension_request(approval):
        return [Decision(label, f"{approve} {number}") for number, label in enumerate(labels, 1)]
    if len(labels) == 2:
        return [Decision(labels[0], approve), Decision(labels[1], deny)]
    if approval.request_kind == SETTINGS_REQUEST_KIND:
        return [Decision("Apply once", approve), Decision("Cancel", deny)]
    allow = "Allow all websites" if is_outbound_boundary_approval(approval) else "Allow once"
    return [Decision(allow, approve), Decision("Deny", deny)]


def _open_approvals(runtime, user_id: str) -> list:
    """The requests this person decides. A member decides only about more work on their own question."""
    from nullion.approvals import ApprovalStatus

    pending = [approval for approval in runtime.store.list_approval_requests() if approval.status is ApprovalStatus.PENDING]
    if user_id == "admin":
        return [approval for approval in pending if not is_member_limit_card(approval)]
    return [approval for approval in pending if approval_member(approval) is None
            and _asked_on_the_phone(runtime, approval, user_id)]


def _asked_on_the_phone(runtime, approval, user_id: str) -> bool:
    """Whether one of the person's phone chats asked, also one that was put away since."""
    suspended = runtime.store.get_suspended_turn(approval.approval_id)
    return any(chat is not None and chat.channel == "phone" and chat.person == user_id for chat in (
        parse_messaging_chat(approval.requested_by), parse_messaging_chat(getattr(suspended, "conversation_id", None))))


def _own_approvals(runtime, user_id: str, chat: str) -> set[str]:
    return {approval.approval_id for approval in _open_approvals(runtime, user_id)
            if approval_belongs_to_conversation(runtime.store, approval, chat)}


def approval_cards(runtime, user_id: str, chat: str) -> list[dict]:
    """The open requests, oldest first. ``here`` marks those that this chat asked for."""
    cards = []
    for approval in sorted(_open_approvals(runtime, user_id), key=lambda item: item.created_at):
        display = approval_display_from_request(approval)
        cards.append({      # The app has an icon of its own in front of the title.
            "approval": approval.approval_id, "title": strip_emoji_characters(display.title).strip(), "detail": display.detail,
            "here": approval_belongs_to_conversation(runtime.store, approval, chat),
            "written": is_agent_turn_limit_extension_request(approval),
            "text": "\n\n".join(filter(None, (requester_line(approval), display.copy))),
            "choices": [decision.label for decision in _decisions(approval)]})
    return cards


def decision_command(runtime, user_id: str, approval_id: str, choice: int) -> Decision | None:
    """What a pressed button stands for, if the card is still open for this person."""
    approval = next((item for item in _open_approvals(runtime, user_id) if item.approval_id == approval_id), None)
    offered = _decisions(approval) if approval is not None else ()
    return offered[choice] if type(choice) is int and 0 <= choice < len(offered) else None


def paused_choice(runtime, store: PhoneStore, user_id: str, number: int) -> str | None:
    """The command for a typed number, when the last thing in the chat is one card that waits for it."""
    rows = get_chat_store().load_messages(store.current_chat(user_id), limit=1)
    if not rows or rows[0]["role"] != "user":
        return None                      # An answer came after the card, so the number is about that answer.
    asked = store.approval_of((rows[0].get("metadata") or {}).get("phone_request"))
    decision = decision_command(runtime, user_id, asked, number - 1) if asked else None
    return decision.command if decision is not None else None


# ── What the phone shows ───────────────────────────────────────────────────
def history(runtime, store: PhoneStore, user_id: str, ids=None) -> dict:
    """The newest messages of the present chat, or only those in ``ids``, with everything that is still open."""
    chat, messages = store.current_chat(user_id), get_chat_store()
    if ids is None:
        shown = page(chat)
    else:
        shown = {"messages": [shown_message(row) for row in messages.load_messages(chat, limit=NEWS_MESSAGES)
                              if row["id"] in ids] if ids else []}
    rows = messages.load_messages(chat, limit=1)
    newest = (rows[-1].get("metadata") or {}) if rows else {}
    return {"t": "history" if ids is None else "news", "chat": chat, **shown, "approvals": approval_cards(runtime, user_id, chat),
            "voice": can_take_voice(runtime.active_tool_registry),
            "running": [request for request, _ in store.open_requests(user_id)],
            "choices": newest.get("phone_choices") or [], "can_reply": True}


def close_interrupted_requests(store: PhoneStore) -> None:
    """After a restart nobody works on these any more. The person learns it instead of waiting.

    A message that wasn't saved yet is still on the phone, which sends it again."""
    store.forget_unsaved()
    for request, user_id in store.open_requests():
        store.finish(request)
        save_phone_message(store, user_id, "bot", INTERRUPTED, request=request, is_error=True)


def _numbered_choices(runtime, conversation: str, request: str) -> list[str]:
    """The options of the answer to this request, unless a question took their numbers. The phone shows them as buttons."""
    from nullion.turn_dispatch_choices import last_answer

    latest = last_answer(runtime.store, conversation)
    if request not in (latest.get("turn_id"), latest.get("request_id"), latest.get("ingress_id")):
        return []
    return list(latest.get("numbered_choices") or [])


# ── A message from the phone ───────────────────────────────────────────────
def _take_uploads(store: PhoneStore, user_id: str, principal: str, uploads, chat: str) -> tuple[tuple[dict, ...], list[dict]]:
    """Give the files to the request, like files from any other app, and keep a copy that the phone can show again."""
    attachments, files = [], []
    for upload in uploads:
        saved = save_messaging_attachment(filename=upload.name, data=upload.path.read_bytes(), media_type=upload.media_type,
                                          principal_id=principal)
        if saved is None:
            raise ValueError("A file from the phone could not be saved")
        attachments.append(saved)
        files.append({**store.keep_file(user_id, Path(saved["path"]), chat), "name": upload.name})
    return tuple(attachments), files


def _files_again(store: PhoneStore, user_id: str, principal: str, quoted: dict) -> tuple[dict, ...]:
    """The files of the message that somebody replies to, so that a question about a photo has the photo."""
    found = ((file.get("name"), file.get("media_type"), store.file(user_id, str(file.get("id")))) for file in quoted_files(quoted, "phone_files"))
    saved = (save_messaging_attachment(filename=name, data=path.read_bytes(), media_type=media_type, principal_id=principal)
             for name, media_type, path in found if path is not None)
    return tuple(file for file in saved if file is not None)


async def handle_phone_message(service, settings: NullionSettings, store: PhoneStore, *, user_id: str, request: str,
                               text: str, uploads: tuple[Upload, ...] = (), location: SharedLocation | None = None,
                               shown_text: str | None = None, reply: int | None = None, voice: bool = False,
                               accepted=lambda: None, unheard=lambda: None, show=lambda event: None) -> None:
    """Answer one message. ``accepted`` is called once the message is saved, ``unheard`` if a voice message couldn't become words. ``show`` gets what only matters while the phone looks: progress and the growing answer."""
    if not await asyncio.to_thread(store.begin, request, user_id):
        if await asyncio.to_thread(store.is_saved, request):
            accepted()  # The phone sent it again because it missed the receipt.
        return
    chat = await asyncio.to_thread(store.current_chat, user_id)
    ingress = MessagingIngress(
        channel="phone", user_id=user_id, text=text or FILES_WITHOUT_WORDS, request_id=request, message_id=request,
        delivery_target_id=user_id, is_private=True, conversation_id=chat, shared_location=location)
    save = partial(save_phone_message, store, user_id, request=request, chat=chat)
    registration = result = None
    reports = ScheduledReportPublication("phone", user_id)
    preview = progress = None
    saved = not_heard = False
    try:
        if not require_authorized_ingress(ingress, settings):
            return
        principal = principal_id_for_messaging_identity("phone", user_id, settings)
        if voice:
            try:
                text, uploads = await asyncio.get_running_loop().run_in_executor(
                    _listener, words_of, service.runtime.active_tool_registry, principal, uploads[0].path, store.sounds) or "", ()
            except NotHeard:
                logger.warning("A voice message from the phone could not be turned into words", exc_info=True)
                not_heard = True        # The phone still has it and asks the person.
                return
            ingress = replace(ingress, text=text)
        attachments, files = await asyncio.to_thread(_take_uploads, store, user_id, principal, uploads, chat)
        context = None
        if (quoted := await asyncio.to_thread(quoted_message, chat, reply)) is not None:
            again = await asyncio.to_thread(_files_again, store, user_id, principal, quoted)
            attachments, context = (*attachments, *again), reply_context(quoted, "phone", has_files=bool(again))
        ingress = replace(ingress, attachments=attachments, reply_context=context)
        await asyncio.to_thread(
            save, "user", shown_text or text or ", ".join(file["name"] for file in files) or "Voice message", files=files,
            metadata={**({"phone_no_words": True} if not text else {}), **({"phone_location": True} if location else {}),
                      **({"phone_voice": True} if voice else {}), **({"reply_to": quote_to_show(quoted)} if quoted else {})})
        await asyncio.to_thread(store.saved, request)
        saved = True
        accepted()
        if voice and not text:
            await asyncio.to_thread(save, "bot", "I couldn’t turn this voice message into text. Please try again, or type it.")
            return
        waiting = await asyncio.to_thread(_own_approvals, service.runtime, user_id, chat)
        if is_stop_command_text(text):
            stopped = await stop_session_async(
                conversation_id=chat, runtime=service.runtime,
                agent_orchestrator=service.agent_orchestrator, turn_tracker=GLOBAL_TURN_DISPATCH_TRACKER)
            await asyncio.to_thread(save, "bot", stop_session_reply(stopped))
            return
        registration = await GLOBAL_TURN_DISPATCH_TRACKER.register(
            chat, ingress.text, turn_id=request, runtime_store=service.runtime.store,
            model_client=service.model_client,
            active_turn_followup_evidence=has_structured_turn_relationship_evidence(ingress.text, attachments=attachments),
            attachments=attachments, sent_without_words=not text, reply_context=context)
        gate, loop = registration.publication_gate, asyncio.get_running_loop()

        async def tell(kind, words):
            show({"t": kind, "turn": request, "text": words})
            return request

        async def edit(kind, _handle, words):
            await tell(kind, words)

        async def clear(kind, _handle):
            await tell(kind, "")

        progress = RequestProgressDelivery(loop=loop, delay=0.5, interval=0.5, publication_gate=gate,
            send=partial(tell, "status"), edit=partial(edit, "status"), remove=partial(clear, "status"))
        preview = AnswerPreview(loop=loop, interval=0.3, publication_gate=gate, fits=lambda words: True, service=service,
            chat_id=chat,
            send=partial(tell, "draft"), edit=partial(edit, "draft"), remove=partial(clear, "draft"))
        await registration.wait_for_dependencies()
        turn = await asyncio.to_thread(
            reports.run, handle_messaging_ingress_result, service, ingress,
            turn_dispatch_decision=registration.decision, cancellation_checker=registration.is_cancelled,
            text_delta_callback=preview.emit, activity_callback=preview.activity_callback(progress.emit))
        await progress.freeze()
        if await registration.is_superseded():
            return
        new = await asyncio.to_thread(_own_approvals, service.runtime, user_id, chat) - waiting
        if len(new) == 1:
            await asyncio.to_thread(store.wait_for_approval, request, *new)
        publication = _Publication(
            store, user_id, request,
            lambda: _numbered_choices(service.runtime, chat, request), chat=chat)
        if turn.reply or turn.artifact_paths or reports.files:
            # An open request for an OK is no message: the phone shows its card as long as it is open.
            result = await execute_platform_reply_delivery(
                turn.reply, channel="phone", **reports.upload_options, tool_results=turn.tool_results, target_id=user_id,
                principal_id=principal,
                delivery_contract=reports.delivery_contract(turn.delivery_contract), artifact_paths=turn.artifact_paths,
                request_id=request, message_id=request, delivered_message_id=lambda: publication.message_id,
                publication_gate=gate, send_text=publication.send_text, send_attachments=publication.send_files)
            publish_approval_review(service, ingress, turn, result.publication_receipt)
    except Exception:
        logger.exception("A phone message could not be answered")
        if saved:
            await asyncio.to_thread(save, "bot", "Something went wrong with this request. Please try again.", is_error=True)
        elif not await asyncio.to_thread(store.is_told, request):
            # The phone keeps it and sends it again. Asking for that here would get it done twice.
            await asyncio.to_thread(save, "bot", NOT_SAVED, is_error=True)
            await asyncio.to_thread(store.tell, request)
    finally:
        await asyncio.to_thread(store.finish, request)
        if not_heard:
            unheard()
        for part, end in ((preview, "discard"), (progress, "finish"), (registration, "finish")):
            if part is not None:
                await getattr(part, end)()
        await reports.finish(result.publication_receipt if result is not None else None)
