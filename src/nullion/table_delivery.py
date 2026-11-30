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
_CHOICE_LIFETIME = timedelta(hours=1)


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
        return f"conversation.table_delivery.{digest}"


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


_pending_offers: dict[tuple[int, TableDeliveryScope, str], tuple[Event, str]] = {}


def table_choice_prompt(answer) -> str:
    noun = "row" if answer.row_count == 1 else "rows"
    paragraphs = [f"The results table has {answer.row_count} {noun}. How would you like to see it?"]
    if answer.first_row_preview:
        paragraphs.append(f"Preview: {answer.first_row_preview}")
    paragraphs.extend((
        "1. Show the rows in chat\n2. HTML file\n3. CSV file\n4. Excel file\n5. PDF",
        "You can also reply with a format such as .docx, .json, .md, .tsv, or .txt.",
    ))
    return "\n\n".join(paragraphs)


def table_delivery_selection(text: str) -> str | None:
    value = str(text or "").strip().lower()
    if value in {"1", "2", "3", "4", "5"}:
        return _NUMBERED_FORMATS[int(value) - 1]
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
    markdown: str, request_id: str | None,
) -> TableDeliveryState:
    return TableDeliveryState(scope, conversation_id, uuid4().hex, source_turn_id, markdown, request_id)


def _latest_choice(store, scope, conversation_id):
    latest = getattr(store, "latest_conversation_event_after_reset", None)
    return latest(conversation_id, scope.event_type()) if callable(latest) else None


def _choice_source(store, conversation_id, source_turn_id):
    latest = store.latest_conversation_event_after_reset(conversation_id, "conversation.chat_turn")
    if not latest or latest.get("turn_id") != source_turn_id:
        return None
    head = store.get_conversation_head(conversation_id)
    if head is not None and head.get("active_turn_id") not in {None, source_turn_id}:
        return None
    turn = store.get_conversation_turn(source_turn_id)
    return {"turn_id": source_turn_id, "created_at": latest["created_at"],
            "started_at": turn.created_at.isoformat() if turn else latest["created_at"]}


def table_offer_source_is_current(runtime, state: TableDeliveryState) -> bool:
    return _choice_source(runtime.store, state.conversation_id, state.source_turn_id) is not None


def table_offer_was_saved(runtime, state: TableDeliveryState) -> bool:
    current = _latest_choice(runtime.store, state.scope, state.conversation_id)
    return current is not None and current.get("offer_id") == state.offer_id


def _reply_matches(choice, reply_context):
    return (reply_context.get("reply_to_own_bot") is True
            and str(reply_context.get("reply_to_message_id") or "") == choice["message_id"])


def claim_table_delivery(
    runtime, *, scope: TableDeliveryScope, conversation_id: str, text: str,
    request_id: str | None, reply_context: dict | None,
) -> TableDeliveryState | None:
    extension = table_delivery_selection(text)
    store = getattr(runtime, "store", None)
    if not extension or store is None or not request_id:
        return None
    with _choice_lock:
        pending = _pending_offers.get((id(runtime), scope, conversation_id))
    if pending and (not reply_context or _reply_matches({"message_id": pending[1]}, reply_context)):
        # The prompt may already be visible while its acknowledgement is
        # committing. This worker can wait for that bounded write off-loop.
        pending[0].wait()
    with _choice_lock:
        store = runtime.store
        choice = _latest_choice(store, scope, conversation_id)
        slack_root_reply = False
        if choice is None and scope.channel == "slack" and scope.topic_id:
            root_scope = replace(scope, topic_id=None)
            root = _latest_choice(store, root_scope, conversation_id)
            if root and root.get("message_id") == scope.topic_id:
                choice = root
                slack_root_reply = True
        if not choice:
            return None
        if choice.get("request_id") == request_id:
            raise TableChoiceAlreadyHandled
        try:
            if datetime.fromisoformat(choice["expires_at"]) <= datetime.now(UTC):
                return None
        except (KeyError, TypeError, ValueError):
            return None
        source = None
        if reply_context:
            if not _reply_matches(choice, reply_context):
                return None
        elif not slack_root_reply:
            source = _choice_source(store, conversation_id, choice["source_turn_id"])
            if not source:
                return None
        if choice.get("status") == "sending":
            raise TableChoiceAlreadyHandled
        if choice.get("status") != "offered":
            return None
        fields = {**choice, "event_id": uuid4().hex, "status": "sending", "request_id": request_id,
                  "created_at": datetime.now(UTC).isoformat()}
        if getattr(runtime, "checkpoint_path", None) is None:
            store.add_conversation_event(fields)
    from nullion.runtime_persistence import ConversationEventConflict

    try:
        _commit_choice(runtime, fields, expected_previous=choice, allow_pending_previous=True,
            expected_source=source)
    except ConversationEventConflict:
        raise TableChoiceAlreadyHandled from None
    except (OSError, RuntimeError, sqlite3.Error):
        logger.warning("Unable to commit table format selection", exc_info=True)
        raise TableChoiceUnavailable from None
    _remember_committed_choice(runtime, fields)
    return TableDeliveryState(scope, conversation_id, choice["offer_id"], choice["source_turn_id"],
                              choice["markdown"], request_id, extension, fields)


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
        latest = store.latest_conversation_event_after_reset(conversation_id, str(record["event_type"]))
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
            source = _choice_source(store, state.conversation_id, state.source_turn_id)
            if not source:
                return
            current = _latest_choice(store, state.scope, state.conversation_id)
            if current and current.get("offer_id") == state.offer_id:
                return
            expected = None
            event = {
                "event_type": state.scope.event_type(),
                "conversation_id": state.conversation_id,
                "offer_id": state.offer_id,
                "source_turn_id": state.source_turn_id,
                "markdown": state.markdown,
                "message_id": str(receipt.message_id),
                "request_id": state.request_id,
                "status": "offered",
                "expires_at": (now + _CHOICE_LIFETIME).isoformat(),
            }
        else:
            expected = state.claim_event
            if not expected:
                return
            if getattr(runtime, "checkpoint_path", None) is None:
                latest = store.latest_conversation_event_after_reset(
                    state.conversation_id, str(expected["event_type"]))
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
            pending = (Event(), str(event["message_id"]))
            _pending_offers[scope_key] = pending
    try:
        _commit_choice(runtime, record, expected_previous=expected, expected_source=source,
            new_event_only=expected is None)
        _remember_committed_choice(runtime, record)
    except ConversationEventConflict:
        return
    except (OSError, RuntimeError, sqlite3.Error):
        logger.warning("Unable to settle acknowledged table delivery", exc_info=True)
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
