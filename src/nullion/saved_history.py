"""History that stays in the database.

A long-used Nullion has hundreds of thousands of events, audit records and timings. Almost nothing reads them again, but
kept in memory they took two thirds of each process. So a start loads none of them, and code that needs an old one asks here.
What this process has added since its start is in the store as before, whether it is saved yet or not.
"""

from __future__ import annotations

import contextlib
import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path

from nullion.events import Event
from nullion.sqlite_connections import sqlite_connection

TIMING_EVENTS = ("conversation.model_timing", "conversation.tool_timing", "conversation.latency_timing")


def loaded_rows(collection: str, table: str | None = None) -> tuple[str, tuple[str, ...]]:
    """The condition, with its values, for the rows of a collection that a start loads.

    With the table that holds them, its index names the many large timing rows, so that none of them is read. Older SQLite
    versions read every row for a condition on anything but the indexed value itself.
    """
    if collection in {"events", "audit_records"}:
        return "0", ()
    if collection == "conversation_events" and table:
        return (f"rowid NOT IN (SELECT rowid FROM {table} INDEXED BY idx_conversation_events_type_created "
                f"WHERE json_extract(payload, '$.event_type') IN ({','.join('?' * len(TIMING_EVENTS))}))"), TIMING_EVENTS
    if collection == "conversation_events":
        return f"coalesce(json_extract(payload, '$.event_type'), '') NOT IN ({','.join('?' * len(TIMING_EVENTS))})", TIMING_EVENTS
    return "1", ()


def stays_on_disk(collection: str, row: dict[str, object]) -> bool:
    """Whether a row that another process saved is left out of memory, too."""
    return collection in {"events", "audit_records"} or (
        collection == "conversation_events" and row.get("event_type") in TIMING_EVENTS)


def _database(store) -> str | None:
    from nullion.runtime_persistence import _is_sqlite_runtime_path

    path = getattr(store, "_memory_checkpoint_path", None)
    if path is None or not _is_sqlite_runtime_path(Path(path)) or not Path(path).exists():
        return None
    return Path(path).resolve().as_uri() + "?mode=ro"


def _read(store, statement: str, values: tuple[object, ...], *, timeout_seconds: float = 10) -> list[tuple]:
    if (uri := _database(store)) is None:
        return []
    with sqlite_connection(uri, uri=True, timeout=timeout_seconds) as conn:
        try:
            return conn.execute(statement, values).fetchall()
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc):
                return []  # Nothing has been saved yet.
            raise


def saved_events(store, event_type: str, *, prefix: bool = False, since: datetime | None = None) -> list[Event]:
    """Every event of this type, or of all types that begin with it, oldest first. Ask with `since` for the latest ones only."""
    from nullion.runtime_persistence import _deserialize_event

    kind = "json_extract(payload, '$.event_type')"
    condition, values = (f"{kind} >= ? AND {kind} < ?", (event_type, event_type + "\U0010ffff")) if prefix else (f"{kind} = ?", (event_type,))
    if since is not None:
        condition, values = f"{condition} AND json_extract(payload, '$.created_at') >= ?", (*values, since.astimezone(UTC).isoformat())
    # The plus sign keeps SQLite on the index of the types.
    found = []
    for (payload,) in _read(
        store, f"SELECT payload FROM runtime_events WHERE +collection = 'events' AND {condition} "
        "ORDER BY json_extract(payload, '$.created_at'), rowid", values):
        with contextlib.suppress(ValueError, TypeError, KeyError):  # One damaged row must not hide the others.
            found.append(_deserialize_event(json.loads(payload)))
    known = {event.event_id for event in found}
    return found + [event for event in store.list_events() if event.event_id not in known and (
        event.event_type.startswith(event_type) if prefix else event.event_type == event_type)
        and (since is None or event.created_at >= since)]


def is_saved(store, collection: str, identity: str, *, timeout_seconds: float = 10) -> bool:
    """Whether this event or audit record exists, in memory or in the database. Raises if the database can't be read."""
    rows, table, field = ((store.list_events(), "runtime_events", "event_id") if collection == "events"
                          else (store.list_audit_records(), "runtime_audit_records", "record_id"))
    return any(getattr(row, field) == identity for row in rows) or bool(_read(
        store, f"SELECT 1 FROM {table} WHERE collection = ? AND item_key = ?", (collection, identity),
        timeout_seconds=timeout_seconds))


def recent_timings(store, event_type: str, limit: int) -> list[dict[str, object]]:
    """The newest timings of one type, oldest first."""
    saved = [json.loads(payload) for (payload,) in _read(
        store, "SELECT payload FROM conversation_events WHERE json_extract(payload, '$.event_type') = ? AND collection = 'conversation_events' "
        "ORDER BY json_extract(payload, '$.created_at') DESC LIMIT ?", (event_type, limit))]
    rows = {json.dumps(row, sort_keys=True, default=str): row
            for row in (*saved, *store.list_recent_conversation_events(event_type=event_type, limit=limit))}
    return sorted(rows.values(), key=lambda row: str(row.get("created_at") or ""))[-limit:]


def not_saved(store, collection: str, items: list) -> list:
    """Those of these history items that are neither in memory nor in the database, for an import that must not repeat itself."""
    from nullion.runtime_persistence import (
        _encode_sqlite_runtime_payload, _saved_history_rows, _serialize_audit, _serialize_event, _sqlite_collection_item_key)

    serialize = {"events": _serialize_event, "audit_records": _serialize_audit}.get(collection, dict)

    def by_key(records):
        return {_sqlite_collection_item_key(collection, index, row): (row, record) for index, record in enumerate(records)
                for row in (serialize(record),)}

    known, found = by_key(getattr(store, collection)) if items else {}, by_key(items)
    found = {key: value for key, value in found.items() if key not in known}
    if found and (uri := _database(store)) is not None:
        path = Path(store._memory_checkpoint_path)
        with sqlite_connection(uri, uri=True, timeout=10) as conn:
            saved = _saved_history_rows(conn, collection, {
                key: _encode_sqlite_runtime_payload(collection, path, row) for key, (row, _) in found.items()})
        found = {key: value for key, value in found.items() if key not in saved}
    return [record for _, record in found.values()]
