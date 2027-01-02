"""Remove messages from the runtime database, so that no running process writes them back.

Every process keeps chats in memory and saves them again when the database differs. So the database itself
remembers which messages were deleted, without their text, and refuses them. That memory is made with the first
deletion. A database in which nothing was deleted does not change.
"""
from __future__ import annotations

from collections.abc import Callable, Collection
from dataclasses import replace
from datetime import UTC, datetime
import json
import logging
from pathlib import Path
import sqlite3
from typing import NamedTuple

from nullion.chat_row_encryption import readable_or_stored
from nullion.sqlite_connections import sqlite_connection, table_exists

logger = logging.getLogger(__name__)

# Rows that exist only for the words of a message. What Nullion did for it is recorded elsewhere and stays.
_MESSAGE_EVENTS = ("conversation.chat_turn", "conversation.message_received", "conversation.turn_recorded",
                   "conversation.attachment_received", "conversation.source_attachments",
                   "conversation.reply_shown")
_IS_MESSAGE = f"IN ({', '.join(repr(name) for name in _MESSAGE_EVENTS)})"
# What a scheduled job sent. The job still reads it, so that it does not report the same thing again.
DELETED_DELIVERY = "conversation.deleted_delivery"
_TEXT_FIELDS = ("user_message", "reply_context")
# Records that stay, but without the message: (table, where its type is, where its facts are).
_RECORDS = (("runtime_events", "event_type", "payload"), ("runtime_audit_records", "action", "details"))


class DeletedMessages(NamedTuple):
    count: int = 0  # Questions with their answers.
    turns: frozenset[tuple[str, str]] = frozenset()  # (conversation, turn) that are gone.
    kept: frozenset[tuple[str, str]] = frozenset()  # Those looked at that stay.


def _refused(name: str, table: str, condition: str) -> tuple[str, str]:
    # Made anew each time, because one from an earlier version knows fewer kinds of messages.
    return f"DROP TRIGGER IF EXISTS {name}", (f"CREATE TRIGGER {name} BEFORE INSERT ON {table} WHEN {condition} "
                                              "BEGIN SELECT RAISE(IGNORE); END")


def _schema() -> list[str]:
    def deleted(facts: str, mark: str) -> str:
        return (f"EXISTS (SELECT 1 FROM deleted_messages WHERE conversation_id = json_extract(NEW.payload, '{facts}.conversation_id') "
                f"AND mark = json_extract(NEW.payload, '{facts}.{mark}'))")

    return [
        "CREATE TABLE IF NOT EXISTS deleted_messages "
        "(conversation_id TEXT NOT NULL, mark TEXT NOT NULL, PRIMARY KEY (conversation_id, mark))",
        *_refused("refuse_deleted_messages", "conversation_events",
                 f"NEW.collection = 'conversation_events' AND json_extract(NEW.payload, '$.event_type') {_IS_MESSAGE} "
                 f"AND {deleted('$', 'created_at')}"),
        *_refused("refuse_deleted_questions", "conversation_events",
                 "NEW.collection = 'conversation_turns' AND json_extract(NEW.payload, '$.user_message') <> '' "
                 f"AND {deleted('$', 'turn_id')}"),
        *(statement for table, kind, facts in _RECORDS for statement in _refused(f"refuse_deleted_text_in_{table}", table,
                   f"json_extract(NEW.payload, '$.{kind}') {_IS_MESSAGE} AND ("
                   + " OR ".join(f"json_extract(NEW.payload, '$.{facts}.{field}') IS NOT NULL" for field in _TEXT_FIELDS)
                   + f") AND {deleted(f'$.{facts}', 'turn_id')}")),
    ]


def delete_messages(path: str | Path, belongs: Callable[[datetime], bool] | None = None, *,
                    conversation_ids: Collection[str] | None = None) -> DeletedMessages:
    """Remove each question with its answer if the question's time belongs, or everything in these conversations."""
    if belongs is None and conversation_ids is None:
        raise ValueError("Say which messages to delete.")
    from nullion.runtime_persistence import _sqlite_runtime_ddl, runtime_store_file_lock

    if conversation_ids is not None and not conversation_ids:
        return DeletedMessages()
    target = Path(path)
    chosen_chats, values = "", []
    if conversation_ids is not None:
        chosen_chats = f" AND json_extract(payload, '$.conversation_id') IN ({', '.join('?' * len(conversation_ids))})"
        values.extend(conversation_ids)
    with runtime_store_file_lock(target, timeout_seconds=10), sqlite_connection(str(target), timeout=10) as conn:
        conn.executescript(_sqlite_runtime_ddl())
        conn.execute("PRAGMA secure_delete=ON")
        conn.execute("BEGIN IMMEDIATE")
        fields = ", ".join(f"json_extract(payload, '$.{name}')" for name in ("conversation_id", "created_at", "turn_id"))
        questions = conn.execute(f"SELECT rowid, {fields} FROM conversation_events WHERE collection = 'conversation_turns' "
                                 f"AND json_extract(payload, '$.event_type') IS NULL{chosen_chats}", values).fetchall()
        messages = conn.execute(f"SELECT rowid, {fields}, json_extract(payload, '$.event_type'), "
                                "COALESCE(json_extract(payload, '$.cron_id'), '') <> '', item_key FROM conversation_events "
                                f"WHERE collection = 'conversation_events' AND json_extract(payload, '$.event_type') {_IS_MESSAGE}"
                                f"{chosen_chats}", values).fetchall()
        # An answer belongs to the day of its question, also when it was written after midnight.
        asked = {(chat, turn): created for _, chat, created, turn in questions}

        def is_chosen(chat, created, turn) -> bool:
            if belongs is None:
                return True
            moment = _moment(asked.get((chat, turn), created))
            return moment is not None and belongs(moment)

        gone = [row for row in messages if is_chosen(*row[1:4])]
        deliveries = {row[0]: row[6] for row in gone if row[5]}
        turns = frozenset((chat, turn) for _, chat, created, turn in (*questions, *(row[:4] for row in gone))
                          if turn and is_chosen(chat, created, turn))
        kept = frozenset((chat, turn) for _, chat, _, turn, kind, *_ in messages
                         if turn and kind == "conversation.chat_turn") - turns
        if not gone and not turns:
            return DeletedMessages(kept=kept)
        for statement in _schema():
            conn.execute(statement)
        conn.executemany("INSERT OR IGNORE INTO deleted_messages VALUES (?, ?)",
                         sorted({*turns, *((row[1], row[2]) for row in gone)}))
        conn.executemany("DELETE FROM conversation_events WHERE rowid = ?", [row[:1] for row in gone if row[0] not in deliveries])
        for rowid, key in deliveries.items():
            # Without an ID of its own, its key would come from its content and change with it.
            # An encrypted row stays encrypted: both of these fields are readable in it.
            conn.execute("UPDATE conversation_events SET payload = json_set(payload, '$.event_type', ?, '$.event_id', "
                         "COALESCE(json_extract(payload, '$.event_id'), ?)) WHERE rowid = ?", (DELETED_DELIVERY, key, rowid))
        for rowid, chat, _, turn in questions:
            if (chat, turn) in turns:
                _rewrite(conn, target, "conversation_events", rowid, lambda row: {**row, "user_message": ""})
        if turns:
            _remove_text_from_records(conn, target, turns)
    return DeletedMessages(sum(row[4] == "conversation.chat_turn" for row in gone), turns, kept)


def _moment(value: object) -> datetime | None:
    try:
        moment = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return moment.replace(tzinfo=UTC) if moment.tzinfo is None else moment


def _rewrite(conn: sqlite3.Connection, path: Path, table: str, rowid: int, change: Callable[[dict], dict]) -> None:
    raw, = conn.execute(f"SELECT payload FROM {table} WHERE rowid = ?", (rowid,)).fetchone()
    # Written the way every save writes it, so that the next one finds nothing to change.
    row = json.dumps(change(json.loads(readable_or_stored(path, raw))), sort_keys=True)
    conn.execute(f"UPDATE {table} SET payload = ? WHERE rowid = ?", (row, rowid))


def _remove_text_from_records(conn: sqlite3.Connection, path: Path, turns: Collection[tuple[str, str]]) -> None:
    for table, kind, facts in _RECORDS:
        for rowid, chat, turn in conn.execute(
                f"SELECT rowid, json_extract(payload, '$.{facts}.conversation_id'), json_extract(payload, '$.{facts}.turn_id') "
                f"FROM {table} WHERE json_extract(payload, '$.{kind}') {_IS_MESSAGE}").fetchall():
            if (chat, turn) in turns:
                _rewrite(conn, path, table, rowid, lambda row: {
                    **row, facts: {name: value for name, value in row[facts].items() if name not in _TEXT_FIELDS}})


def forget_deleted_messages(store, path: str | Path) -> None:
    """Drop from this process's memory what any process has deleted since the last look."""
    if not Path(path).exists():
        return
    with sqlite_connection(str(path), timeout=10) as conn:
        if not table_exists(conn, "deleted_messages"):
            return
        count, = conn.execute("SELECT COUNT(*) FROM deleted_messages").fetchone()
        if count == store._deleted_messages:
            return
        deleted = set(conn.execute("SELECT conversation_id, mark FROM deleted_messages"))
    store.remove_conversation_events(lambda row: row.get("event_type") in _MESSAGE_EVENTS
                                     and (row.get("conversation_id"), row.get("created_at")) in deleted)
    for turn_id, turn in list(store.conversation_turns.items()):
        if turn.user_message and (turn.conversation_id, turn_id) in deleted:
            store.conversation_turns[turn_id] = replace(turn, user_message="")
    store._deleted_messages = count


def has_runtime_database(runtime) -> bool:
    path = getattr(runtime, "checkpoint_path", None)
    return path is not None and Path(path).suffix.lower() in {".db", ".sqlite", ".sqlite3"} and Path(path).exists()


def delete_runtime_messages(runtime, belongs=None, *, conversation_ids=None):
    """Remove messages where they are saved, and from the memory of this process."""
    from nullion.history_index import forget_history_indexes

    if not has_runtime_database(runtime):
        return DeletedMessages()
    runtime.checkpoint()  # What only this process knows so far goes with the rest.
    deleted = delete_messages(runtime.checkpoint_path, belongs, conversation_ids=conversation_ids)
    forget_deleted_messages(runtime.store, runtime.checkpoint_path)
    forget_history_indexes()
    return deleted


def delete_chat(runtime, delete_from_list, conversation_id: str) -> None:
    from nullion.app_deliveries import app_deliveries_for
    from nullion.phone_store import forget_files_of_chats

    # The list goes last: if the database is busy, the chat stays visible and can be deleted again.
    delete_runtime_messages(runtime, conversation_ids=[conversation_id])
    end_waiting_requests(runtime, [conversation_id])
    app_deliveries_for(runtime).forget_chats(lambda _moment: True, conversation_ids=[conversation_id])
    forget_files_of_chats(lambda _moment: True, [conversation_id])
    delete_from_list(conversation_id)
    record_conversation_reset(runtime, conversation_id)


def end_waiting_requests(runtime, conversation_ids, belongs=lambda _moment: True, *, turns=None) -> None:
    """End what waits for a yes in deleted chats. It holds their words, and an answer would bring them back.

    Not every request knows its question. Then the time of the request decides.
    """
    from nullion.approval_resume import end_request
    from nullion.approvals import ApprovalStatus

    for held in runtime.store.list_suspended_turns():
        asked = held.created_at if held.created_at.tzinfo else held.created_at.replace(tzinfo=UTC)
        question = held.conversation_id, (held.resume_token or {}).get("conversation_turn_id")
        known = turns is not None and question[1]
        if held.conversation_id not in conversation_ids or not (question in turns if known else belongs(asked)):
            continue
        approval = runtime.store.get_approval_request(held.approval_id)
        try:
            if approval is not None and approval.status is ApprovalStatus.PENDING:
                runtime.deny_approval_request(held.approval_id, actor="runtime", reason="Its chat was deleted.")
            elif approval is None or approval.status is ApprovalStatus.DENIED:
                end_request(runtime, held.approval_id)
        except (KeyError, ValueError):  # Somebody answered it at the same moment. What was allowed goes on.
            logger.info("A request of a deleted chat was answered already", exc_info=True)


def record_conversation_reset(runtime, conversation_id: str, *, history_retained: bool = False) -> None:
    from nullion.session_stop import reset_conversation_session

    reset_conversation_session(runtime, conversation_id, history_retained=history_retained, checkpoint=False)
    if not history_retained:
        from nullion.history_index import forget_history_indexes

        forget_history_indexes()  # Its rows come from the store that just let go of this chat.
    checkpoint_events = getattr(runtime, "checkpoint_conversation_events", None)
    if callable(checkpoint_events):
        try:
            checkpoint_events(conversation_id=conversation_id, timeout_seconds=0.1)
        except Exception:
            logger.debug("Conversation reset checkpoint deferred", exc_info=True)
            from nullion.runtime_checkpoints import schedule_runtime_checkpoint

            schedule_runtime_checkpoint(runtime)
    else:
        checkpoint = getattr(runtime, "checkpoint", None)
        if callable(checkpoint):
            checkpoint()
