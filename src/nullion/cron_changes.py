"""A record of every change to a scheduled job, live tracker or reminder, wherever it was made.

The record is written in the same transaction as the change, so neither can
exist without the other. It holds the name and which settings changed, never
their content. A reminder has no name, so the start of its text is used.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from functools import wraps
import json
from pathlib import Path
import sqlite3
import uuid

COLLECTION = "cron_changes"
TRACKER_COLLECTION = "tracker_changes"
REMINDER_COLLECTION = "reminder_changes"
COLLECTIONS = (COLLECTION, TRACKER_COLLECTION, REMINDER_COLLECTION)
_TRACKER_FIELDS = ("name", "matcher", "interval_seconds", "stop_after_match", "expires_at")
_TRACKER_STATES = {"active": "resumed", "stopped": "stopped", "blocked": "paused", "expired": "ended",
                   "matched": "stopped_after_match"}
_NAME_CHARS = 120
_FIELDS = ("name", "schedule", "task", "enabled", "workspace_id", "delivery_channel", "delivery_target",
           "html_image_delivery_mode", "artifact_delivery_options", "execution_window", "schedule_timezone")
_GROUP_SECONDS = 60
_DEFAULT_GROUPS = 12
_MAX_GROUPS = 60
_MAX_CHARS = 8000
_DEFAULT_CHARS = 2500
_origin: ContextVar[str] = ContextVar("cron_change_origin", default="nullion")


@contextmanager
def cron_changes_from(origin: str):
    """Name where changes in this block come from: a chat, the app or Nullion itself."""
    token = _origin.set(origin)
    try:
        yield
    finally:
        _origin.reset(token)


def recorded_from(origin: str, handler):
    @wraps(handler)
    def handle(*args, **kwargs):
        if _origin.get() == "app":  # The app may use the same tool as a chat.
            return handler(*args, **kwargs)
        with cron_changes_from(origin):
            return handler(*args, **kwargs)
    return handle


def _job(payload):
    from nullion.crons import CronJob, _payload_is_deleted

    if payload is None or _payload_is_deleted(payload):
        return None
    try:
        return CronJob.from_dict(json.loads(payload))
    except (AttributeError, TypeError, ValueError, KeyError):
        return None


def record_cron_change(conn, *, before: str | None, after: str | None, at: str) -> None:
    """Compare the stored job with the new one. Run times and results are not changes."""
    old, new = _job(before), _job(after)
    if old is None and new is None:
        return
    fields: list[str] = []
    if old is None:
        change = "created"
    elif new is None:
        change = "deleted"
    else:
        fields = [name for name in _FIELDS if getattr(old, name, None) != getattr(new, name, None)]
        if not fields:
            return
        change = "edited"
        if "enabled" in fields:
            change = "turned_on" if new.enabled else "turned_off"
            fields.remove("enabled")
    job = new or old
    row = {"job_id": job.id, "name": job.name, "at": at, "change": change, "fields": fields, "from": _origin.get(),
           "workspaces": sorted({row.workspace_id for row in (old, new) if row is not None})}
    _add(conn, COLLECTION, row)


def _add(conn, collection, row):
    conn.execute("INSERT INTO reminders_crons (collection, item_key, payload, updated_at) VALUES (?, ?, ?, ?)",
                 (collection, uuid.uuid4().hex, json.dumps(row, sort_keys=True), row["at"]))


def record_tracker_change(conn, *, before: dict | None, after: dict | None) -> None:
    """Checks and results are not changes. Pausing and ending are, also when Nullion does it."""
    fields: list[str] = []
    if before is None:
        change = "created"
    elif after is None:
        change = "deleted"
    else:
        fields = [name for name in _TRACKER_FIELDS if before.get(name) != after.get(name)]
        change = "edited"
        if before["state"] != after["state"]:
            change = _TRACKER_STATES.get(after["state"], after["state"])
        elif not fields:
            return
    job = after or before
    _add(conn, TRACKER_COLLECTION, {
        "job_id": job["id"], "name": job["name"], "at": datetime.now(UTC).isoformat(), "change": change,
        "fields": fields, "from": _origin.get(), "workspaces": [job["workspace_id"]]})


def record_reminder_change(conn, *, before, after) -> None:
    """Delivering a reminder is not a change."""
    fields: list[str] = []
    if before is None:
        change = "created"
    elif after is None:
        change = "deleted"
    else:
        fields = [name for name in ("text", "due_at", "chat_id") if getattr(before, name) != getattr(after, name)]
        if not fields:
            return
        change = "edited"
    row = after or before
    _add(conn, REMINDER_COLLECTION, {
        "job_id": row.task_id, "name": " ".join(row.text.split())[:_NAME_CHARS], "at": datetime.now(UTC).isoformat(),
        "change": change, "fields": fields, "from": _origin.get(), "chat_id": row.chat_id})


def _bound(value: object, zone, *, end: bool = False) -> datetime | None:
    """A plain date covers the whole local day."""
    if not value:
        return None
    text = str(value).strip()
    stamp = datetime.fromisoformat(text)
    if end and len(text) == 10:
        stamp += timedelta(days=1)
    return stamp if stamp.tzinfo else stamp.replace(tzinfo=zone)


def recent_cron_changes(*, workspace_id: str | None = None, job_id: str | None = None,
                        since: object = None, until: object = None) -> dict[str, object]:
    from nullion.crons import _runtime_db_path

    return recent_changes(COLLECTION, _runtime_db_path(), since=since, until=until, visible=lambda row: (
        (workspace_id is None or workspace_id in row["workspaces"]) and (not job_id or row["job_id"] == job_id)))


def recent_changes(collection: str, path, *, visible, since: object = None, until: object = None,
                   names: str = "jobs") -> dict[str, object]:
    """Newest changes first. Items changed together share one entry."""
    from nullion.crons import cron_display_timezone
    from nullion.sqlite_connections import sqlite_connection

    zone = cron_display_timezone()
    start, stop = _bound(since, zone), _bound(until, zone, end=True)
    rows = []
    path = Path(path)
    if path.exists():
        with sqlite_connection(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=10) as conn:
            if conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='reminders_crons'").fetchone():
                rows = [json.loads(row[0]) for row in conn.execute(
                    "SELECT payload FROM reminders_crons WHERE collection = ? ORDER BY updated_at DESC, rowid DESC",
                    (collection,))]
    recorded_since = datetime.fromisoformat(rows[-1]["at"]).astimezone(zone).isoformat(timespec="minutes") if rows else None
    groups: list[dict[str, object]] = []
    limit, budget = ((_MAX_GROUPS, _MAX_CHARS) if start is not None or stop is not None
                     else (_DEFAULT_GROUPS, _DEFAULT_CHARS))
    more, size = False, 0
    for row in rows:
        at = datetime.fromisoformat(row["at"])
        if start is not None and at < start:
            break
        if stop is not None and at >= stop:
            continue
        if not visible(row):
            continue
        size += len(json.dumps(row["name"], ensure_ascii=False))
        if size > budget:
            more = True
            break
        last = groups[-1] if groups else None
        if (last is not None and last["_at"] - at <= timedelta(seconds=_GROUP_SECONDS)
                and (last["change"], last["changed_from"], last.get("fields", [])) == (row["change"], row["from"], row["fields"])
                and row["job_id"] not in last["_ids"]):
            last["_at"] = at
            last["_ids"].add(row["job_id"])
            last[names].insert(0, row["name"])
            continue
        if len(groups) == limit:
            more = True
            break
        size += 150
        groups.append({"_at": at, "_ids": {row["job_id"]}, "at": at.astimezone(zone).isoformat(timespec="seconds"),
                       "change": row["change"], "changed_from": row["from"], names: [row["name"]],
                       **({"fields": row["fields"]} if row["fields"] else {})})
    for group in groups:
        del group["_at"], group["_ids"]
    return {"changes": groups, "recorded_since": recorded_since, "older_changes_not_shown": more,
            "note": ("Every change since recorded_since is recorded, from chats, the app and Nullion itself. "
                     "Changes before that were not recorded, so do not say that none were made. "
                     "When older_changes_not_shown is true, ask for a shorter period.")}


CHANGE_PERIOD_PROPERTIES = {
    "changes_since": {"type": "string", "description": "List every recorded change from this local date (YYYY-MM-DD) or ISO time on."},
    "changes_until": {"type": "string", "description": "End of that period. A plain date includes the whole local day."},
}


def inventory_changes(collection: str, path, arguments, *, visible, names: str) -> dict[str, object]:
    """The changes for a list tool. A date that cannot be read raises ValueError."""
    try:
        return recent_changes(collection, path, visible=visible, names=names,
                              since=arguments.get("changes_since"), until=arguments.get("changes_until"))
    except (TypeError, OverflowError) as exc:
        raise ValueError("Invalid changes_since or changes_until date") from exc
    except (KeyError, OSError, sqlite3.Error):
        return {"changes": [], "unavailable": True, "note": "The recorded changes could not be read."}
