"""Durable format choices for tables already prepared for a chat reply."""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
import hashlib
import logging
import shlex
import sqlite3
from threading import Event, Lock
from uuid import uuid4

from nullion.artifacts import artifact_path_for_generated_workspace_file

logger = logging.getLogger(__name__)

_choice_lock = Lock()
_NUMBERED_FORMATS = ("chat", "html", "csv", "xlsx", "pdf")
_OTHER_FORMATS = "You can also reply with a format such as .docx, .json, .md, .tsv, or .txt."
_CHOICE_LIFETIME = timedelta(hours=1)
_OFFER_EVENTS = "conversation.table_delivery."


class TableChoiceAlreadyHandled(RuntimeError):
    """A replay or concurrent selection must leave the active claim alone."""


class TableChoiceUnavailable(RuntimeError):
    """The saved choice could not be atomically committed for delivery."""


@dataclass(frozen=True, slots=True)
class TableDeliveryScope:
    channel: str
    target_id: str
    actor_id: str
    topic_id: str | None = None

    def event_type(self) -> str:
        digest = hashlib.sha256(repr(self).encode()).hexdigest()
        return f"{_OFFER_EVENTS}{digest}"


@dataclass(frozen=True, slots=True)
class TableDeliveryState:
    scope: TableDeliveryScope
    conversation_id: str
    offer_id: str
    source_turn_id: str
    markdown: str
    request_id: str | None
    extension: str | None = None
    claim_event: dict[str, object] | None = None
    # Set if the whole answer is shown with the file formats below it. Their numbers go on after its own menu.
    first_file_number: int | None = None
    # For a question: the whole answer with its first file number, if a table of it is already on the screen.
    whole: tuple[str, int] | None = None


_pending_offers: dict[tuple[int, TableDeliveryScope, str], tuple[Event, list[str]]] = {}


def table_choice_prompt(answer) -> str:
    noun = "row" if answer.row_count == 1 else "rows"
    # What the answer says before its table stays. Only the table waits for a choice.
    paragraphs = [answer.introduction] if answer.introduction else []
    paragraphs.append(f"The results table has {answer.row_count} {noun}. How would you like to see it?")
    if answer.first_row_preview:
        paragraphs.append(f"Preview: {answer.first_row_preview}")
    paragraphs.extend(("1. Show the rows in chat\n" + _file_choices(2), _OTHER_FORMATS))
    return "\n\n".join(paragraphs)


def _file_choices(first: int) -> str:
    return "\n".join(f"{number}. {label}" for number, label in enumerate(("HTML file", "CSV file", "Excel file", "PDF"), first))


def with_file_choices(answer: str) -> tuple[str, int] | None:
    """The answer with the file formats below it and the first of their numbers.

    They go on after every numbered list of the answer, so that no number means two things. None if they get too high to pick.
    """
    from nullion.markdown_tables import markdown_numbered_groups

    groups, _ = markdown_numbered_groups(answer)
    first = max((int(number) for group in groups for number in group), default=0) + 1
    if first + len(_NUMBERED_FORMATS) - 2 > 99:
        return None
    return "\n\n".join((answer, "You can also get this table as a file:", _file_choices(first), _OTHER_FORMATS)), first


def answer_for_screen(text: str, state: TableDeliveryState | None, shown: str) -> tuple[str, TableDeliveryState | None]:
    """What to send when ``shown`` is already on the screen. No question takes the place of a table the person sees."""
    from nullion.table_presentation import inspect_table_answer

    if state is None or state.whole is None or inspect_table_answer(shown) is None:
        return text, state
    whole, first = state.whole
    return whole, replace(state, first_file_number=first, whole=None)


def table_delivery_selection(text: str, first_file_number: int | None = None) -> str | None:
    value = str(text or "").strip().lower()
    if value.isdecimal() and len(value) <= 2:
        # Without a first number, the list starts with showing the rows.
        at = int(value) - (1 if first_file_number is None else first_file_number - 1)
        return _NUMBERED_FORMATS[at] if (0 if first_file_number is None else 1) <= at < len(_NUMBERED_FORMATS) else None
    if value.startswith("/table "):
        try:
            command = shlex.split(value)
        except ValueError:
            return None
        if len(command) != 2:
            return None
        value = command[1]
    elif not value.startswith("."):
        return None
    from nullion.table_exports import TABLE_EXPORT_EXTENSIONS
    extension = value.removeprefix(".")
    return extension if f".{extension}" in TABLE_EXPORT_EXTENSIONS else None


def propose_table_delivery(
    *, scope: TableDeliveryScope, conversation_id: str, source_turn_id: str,
    markdown: str, request_id: str | None, first_file_number: int | None = None,
    whole: tuple[str, int] | None = None,
) -> TableDeliveryState:
    return TableDeliveryState(scope, conversation_id, uuid4().hex, source_turn_id, markdown, request_id,
                              first_file_number=first_file_number, whole=whole)


def replace_answer_with_offer(store, state: TableDeliveryState, prompt: str) -> None:
    """Save that the person gets this question instead of the full answer, before it is sent.

    The saved answer can end with a numbered list of its own. Nobody saw that list, so no number may pick from it.
    An answer that is shown whole is not replaced.
    """
    if state.first_file_number is not None:
        return
    store.add_conversation_event({
        "event_type": state.scope.event_type(), "conversation_id": state.conversation_id,
        "event_id": uuid4().hex, "offer_id": state.offer_id, "source_turn_id": state.source_turn_id,
        "shown_text": prompt, "status": "prepared", "created_at": datetime.now(UTC).isoformat()})


def _offers(store, conversation_id, scope=None):
    """The present state of each offer since the last reset, in the order in which the person got them."""
    read = getattr(store, "list_recent_conversation_events_after_reset", None)
    if not callable(read):
        return []
    offers = {}
    for event_type in ((scope.event_type(),) if scope is not None
                       else store.conversation_event_types(conversation_id, _OFFER_EVENTS)):
        for event in read(conversation_id, event_type=event_type, limit=50):
            before = offers.get(event.get("offer_id"), {})
            offers[event.get("offer_id")] = {
                **event, "shown_text": event.get("shown_text") or before.get("shown_text"),
                "offered_at": before.get("offered_at") or event.get("offered_at") or (
                    event["created_at"] if event.get("status") != "prepared" else None)}
    return sorted(offers.values(), key=lambda offer: offer["offered_at"] or offer["created_at"])


def _offer(store, scope, conversation_id, offer_id):
    return next((offer for offer in _offers(store, conversation_id, scope) if offer["offer_id"] == offer_id), None)


def text_shown_instead(store, conversation_id, turn_id):
    """The question the person got in place of this answer, until they chose to see its rows in the chat."""
    offer = next((offer for offer in reversed(_offers(store, conversation_id))
                  if offer.get("source_turn_id") == turn_id), None)
    if offer is None or offer.get("first_file_number") is not None or offer.get("status") == "delivered" and offer.get("extension") == "chat":
        return None
    return offer["shown_text"]


def _expired(offer):
    try:
        return datetime.fromisoformat(offer["expires_at"]) <= datetime.now(UTC)
    except (KeyError, TypeError, ValueError):
        return True


def _newest_offer(offers, store, conversation_id, text):
    """The newest offer, unless a later reply takes this number."""
    from nullion.turn_dispatch_choices import number_belongs_to_later_reply

    offer = offers[-1] if offers else None
    if offer is None or number_belongs_to_later_reply(store, conversation_id, text, offer):
        return None
    return offer


def _can_pick(text):
    value = str(text or "").strip()
    return value.isdecimal() and len(value) <= 2 or table_delivery_selection(value) is not None


def is_table_choice(store, conversation_id, text) -> bool:
    """Whether this message picks a format, so that nobody has to be asked which request it belongs to."""
    if not _can_pick(text):
        return False
    offer = _newest_offer(_offers(store, conversation_id), store, conversation_id, text)
    return offer is not None and table_delivery_selection(text, offer.get("first_file_number")) is not None and (
        offer["status"] == "prepared" or offer["status"] == "offered" and not _expired(offer))


def _offer_source(store, conversation_id, source_turn_id):
    """The answered request, if the chat was not reset since. Other requests may have started or ended meanwhile."""
    return next((row for row in reversed(store.list_recent_conversation_events_after_reset(
        conversation_id, event_type="conversation.chat_turn", limit=50)) if row.get("turn_id") == source_turn_id), None)


def table_offer_source_is_current(runtime, state: TableDeliveryState) -> bool:
    return _offer_source(runtime.store, state.conversation_id, state.source_turn_id) is not None


def table_offer_was_saved(runtime, state: TableDeliveryState) -> bool:
    current = _offer(runtime.store, state.scope, state.conversation_id, state.offer_id)
    return current is not None and current["status"] != "prepared"


def _reply_matches(choice, reply_context):
    return (reply_context.get("reply_to_own_bot") is True
            and str(reply_context.get("reply_to_message_id") or "") in (choice.get("message_ids") or [choice["message_id"]]))


def _receipt_ids(receipt):
    """Every message of a long answer. The person can quote any of them."""
    return [str(each) for each in (receipt.delivery_progress or {}).get("message_ids") or (receipt.message_id,)]


def _sent_offers(store, scope, conversation_id):
    return [offer for offer in _offers(store, conversation_id, scope) if offer["status"] != "prepared"]


def claim_table_delivery(
    runtime, *, scope: TableDeliveryScope, conversation_id: str, text: str,
    request_id: str | None, reply_context: dict | None,
) -> TableDeliveryState | None:
    store = getattr(runtime, "store", None)
    if not _can_pick(text) or store is None or not request_id:
        return None
    with _choice_lock:
        pending = _pending_offers.get((id(runtime), scope, conversation_id))
    if pending and (not reply_context or _reply_matches({"message_ids": pending[1]}, reply_context)):
        # The prompt may already be visible while its acknowledgement is
        # committing. This worker can wait for that bounded write off-loop.
        pending[0].wait()
    with _choice_lock:
        store = runtime.store
        offers = _sent_offers(store, scope, conversation_id)
        if reply_context:
            choice = next((offer for offer in offers if _reply_matches(offer, reply_context)), None)
        elif offers or scope.channel != "slack" or not scope.topic_id:
            choice = _newest_offer(offers, store, conversation_id, text)
        else:
            # The first reply in a Slack thread answers the message that the thread hangs on.
            choice = next((offer for offer in _sent_offers(store, replace(scope, topic_id=None), conversation_id)
                           if offer["message_id"] == scope.topic_id), None)
        if not choice or not (extension := table_delivery_selection(text, choice.get("first_file_number"))):
            return None
        if choice.get("request_id") == request_id:
            raise TableChoiceAlreadyHandled
        if _expired(choice):
            return None
        if choice.get("status") == "sending":
            raise TableChoiceAlreadyHandled
        if choice.get("status") != "offered":
            return None
        fields = {**choice, "event_id": uuid4().hex, "status": "sending", "request_id": request_id,
                  "extension": extension, "created_at": datetime.now(UTC).isoformat()}
        if getattr(runtime, "checkpoint_path", None) is None:
            store.add_conversation_event(fields)
    from nullion.runtime_persistence import ConversationEventConflict

    try:
        _commit_choice(runtime, fields, expected_previous=choice, allow_pending_previous=True)
    except ConversationEventConflict:
        raise TableChoiceAlreadyHandled from None
    except (OSError, RuntimeError, sqlite3.Error):
        logger.warning("Unable to commit table format selection", exc_info=True)
        raise TableChoiceUnavailable from None
    _remember_committed_choice(runtime, fields)
    return TableDeliveryState(scope, conversation_id, choice["offer_id"], choice["source_turn_id"],
                              choice["markdown"], request_id, extension, fields, choice.get("first_file_number"))


def _commit_choice(runtime, event, *, expected_previous=None, allow_pending_previous=False,
                   expected_source=None, new_event_only=False):
    from nullion.runtime_persistence import checkpoint_runtime_conversation_events

    checkpoint_path = getattr(runtime, "checkpoint_path", None)
    if checkpoint_path is None:
        runtime.checkpoint()
        return
    checkpoint_runtime_conversation_events(
        runtime.store, checkpoint_path, conversation_events=(event,), expected_previous=expected_previous,
        allow_pending_previous=allow_pending_previous, expected_source=expected_source,
        new_event_only=new_event_only,
    )


def _remember_committed_choice(runtime, record):
    with _choice_lock:
        store = runtime.store
        conversation_id = str(record["conversation_id"])
        latest = next((event for event in reversed(store.list_recent_conversation_events_after_reset(
            conversation_id, event_type=str(record["event_type"]), limit=50))
            if event.get("offer_id") == record["offer_id"]), None)
        if latest and (latest.get("event_id") == record["event_id"]
                        or str(latest.get("created_at") or "") > record["created_at"]):
            return
        for kind in ("conversation.session_reset", "conversation.session_stopped"):
            boundary = store.list_recent_conversation_events(conversation_id, event_type=kind, limit=1)
            if boundary and str(boundary[0].get("created_at") or "") >= record["created_at"]:
                return
        store.add_conversation_event(record)


def settle_table_delivery(runtime, state: TableDeliveryState | None, receipt) -> None:
    """Offer a choice only after a native acknowledgement, or settle a send."""
    store = getattr(runtime, "store", None)
    if state is None or store is None:
        return
    if (receipt is not None and (receipt.channel != state.scope.channel
            or str(receipt.target_id) != state.scope.target_id
            or receipt.request_id != state.request_id)):
        return
    now = datetime.now(UTC)
    from nullion.runtime_persistence import ConversationEventConflict

    source = None
    pending = None
    scope_key = (id(runtime), state.scope, state.conversation_id)
    with _choice_lock:
        if state.extension is None:
            if (receipt is None or receipt.status != "succeeded" or not receipt.text_delivered
                    or not receipt.message_id):
                return
            source = _offer_source(store, state.conversation_id, state.source_turn_id)
            if not source or table_offer_was_saved(runtime, state):
                return
            expected = None
            prepared = _offer(store, state.scope, state.conversation_id, state.offer_id)
            event = {
                "shown_text": prepared["shown_text"] if prepared else None,
                "event_type": state.scope.event_type(),
                "conversation_id": state.conversation_id,
                "offer_id": state.offer_id,
                "source_turn_id": state.source_turn_id,
                "markdown": state.markdown,
                "message_id": str(receipt.message_id),
                "message_ids": _receipt_ids(receipt),
                "request_id": state.request_id,
                "status": "offered",
                **({"first_file_number": state.first_file_number} if state.first_file_number is not None else {}),
                "expires_at": (now + _CHOICE_LIFETIME).isoformat(),
            }
        else:
            expected = state.claim_event
            if not expected:
                return
            if getattr(runtime, "checkpoint_path", None) is None:
                latest = _offer(store, state.scope, state.conversation_id, state.offer_id)
                if not latest or latest.get("event_id") != expected["event_id"]:
                    return
            event = dict(expected)
            if receipt is None or (receipt.status == "failed"
                                   and not receipt.attachment_count and not receipt.delivery_progress
                                   and (state.extension != "chat" or not receipt.text_delivered)):
                event["status"] = "offered"
            elif (receipt.status == "succeeded" and
                    (receipt.text_delivered if state.extension == "chat" else receipt.attachment_count == 1)):
                event["status"] = "delivered"
            else:
                event["status"] = "unconfirmed"
            if event["status"] in {"delivered", "unconfirmed"}:
                event.pop("markdown", None)
        record = {**event, "event_id": state.offer_id if expected is None else uuid4().hex,
                  "created_at": now.isoformat()}
        if expected is None:
            pending = (Event(), event["message_ids"])
            _pending_offers[scope_key] = pending
    try:
        _commit_choice(runtime, record, expected_previous=expected, expected_source=source,
            new_event_only=expected is None)
        _remember_committed_choice(runtime, record)
    except ConversationEventConflict:
        return
    except (OSError, RuntimeError, sqlite3.Error):
        logger.warning("Unable to settle acknowledged table delivery", exc_info=True)
        if expected is None:
            # The person already sees the question. Its numbers work until a restart, and the pick saves it again.
            _remember_committed_choice(runtime, record)
    finally:
        if pending:
            with _choice_lock:
                if _pending_offers.get(scope_key) is pending:
                    _pending_offers.pop(scope_key, None)
                pending[0].set()


def table_delivery_contract(state: TableDeliveryState):
    from nullion.messaging_adapters import DeliveryContract
    if state.extension is None or state.extension == "chat":
        return DeliveryContract.message_only()
    return DeliveryContract.attachment_required(
        source="table_choice", allow_plain_paths=True, required_attachment_extensions=(f".{state.extension}",),
    )


def write_table_export(answer, extension: str, *, principal_id: str | None):
    from nullion.table_exports import render_table_export
    data = render_table_export(answer, f".{extension}")
    path = artifact_path_for_generated_workspace_file(
        principal_id=principal_id, suffix=f".{extension}", filename=f"results-table.{extension}",
    )
    with path.open("xb") as output:
        output.write(data)
    return path
