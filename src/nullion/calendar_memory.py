"""Project native calendar observations into expiring workspace context."""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, time, timedelta
from hashlib import sha256
import json
import logging
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from nullion.memory import UserMemoryEntry, UserMemoryKind, _SECRET_OR_TOKEN_RE

logger = logging.getLogger(__name__)
_WINDOW_SOURCE = "calendar_observation_window"
_WINDOW_RETENTION = timedelta(minutes=10)


@dataclass(frozen=True, slots=True)
class _ObservedEvent:
    identity: str
    title: str = ""
    location: str = ""
    start: datetime | None = None
    end: datetime | None = None
    cancelled: bool = False

    @property
    def usable(self) -> bool:
        return bool(self.title and self.start and self.end)


@dataclass(frozen=True, slots=True)
class CalendarMemoryObservation:
    owner: str
    provider: str
    binding: str
    started_at: datetime
    events: tuple[_ObservedEvent, ...]
    selected_ids: frozenset[str]
    complete_window: tuple[datetime, datetime] | None


def calendar_connection_binding(connection) -> str | None:
    if not getattr(connection, 'active', False):
        return None
    from nullion.tools import _connector_credential_value

    try:
        credential = _connector_credential_value(connection, connection.provider_id)
    except RuntimeError:
        return None
    fields = (connection.connection_id, connection.workspace_id, connection.provider_id,
              connection.provider_profile, connection.credential_ref, credential)
    return sha256(repr(fields).encode()).hexdigest()


def filter_calendar_memory_for_owner(
    store, entries: list[UserMemoryEntry], owner: str, *, principal_id: str | None, query: str | None,
) -> list[UserMemoryEntry]:
    from nullion.connections import connection_for_workspace
    from nullion.tools import ToolExecutor, ToolInvocation, ToolRegistry, _tool_blocked_for_principal
    from nullion.policy import BoundaryPolicyRequest, PolicyDecision, boundary_permission_principal, evaluate_boundary_request
    from nullion.tool_boundaries import extract_boundary_facts
    from nullion.users import workspace_users

    if query:
        from nullion.recall_text import search_tokens

        query_tokens = set(search_tokens(query))
        entries = [entry for entry in entries if not entry.calendar_provider
                   or (entry.calendar_start and query_tokens.intersection(search_tokens(entry.value)))]
        if not any(entry.calendar_provider for entry in entries):
            return entries
    workspace = owner.removeprefix("workspace:")
    if principal_id is None and workspace != "workspace_admin":
        users = workspace_users(workspace)
        if any(_tool_blocked_for_principal(f"user:{user.user_id}", "calendar_list") for user in users):
            return [entry for entry in entries if not entry.calendar_provider]
    principal = principal_id or owner
    if _tool_blocked_for_principal(principal, "calendar_list"):
        return [entry for entry in entries if not entry.calendar_provider]
    executor = ToolExecutor(store=store, registry=ToolRegistry())
    bindings: dict[str, str | None] = {}
    visible = []
    for entry in entries:
        provider = entry.calendar_provider
        if provider is None:
            visible.append(entry)
            continue
        if entry.calendar_start is None or entry.source == _WINDOW_SOURCE:
            continue
        if provider not in bindings:
            try:
                connection = connection_for_workspace(workspace, provider)
                scope = ToolInvocation("calendar-recall", "calendar_read", principal, {"provider_id": provider})
                fact, = extract_boundary_facts(scope)
                decision = evaluate_boundary_request(
                    BoundaryPolicyRequest(principal_id=boundary_permission_principal(principal, fact.kind), boundary=fact),
                    rules=executor._boundary_rules_for_fact(scope, fact=fact),
                )
                bindings[provider] = calendar_connection_binding(connection) if decision is not PolicyDecision.DENY else None
            except Exception:
                logger.debug("Calendar memory binding could not be verified", exc_info=True)
                bindings[provider] = None
        if entry.calendar_binding and entry.calendar_binding == bindings[provider]:
            visible.append(entry)
    return visible


def _event_time(value: object, default_zone: object = None) -> datetime | None:
    try:
        if isinstance(value, dict):
            if value.get("dateTime"):
                value = value["dateTime"]
            else:
                return datetime.combine(date.fromisoformat(value["date"]), time.min,
                                        ZoneInfo(value.get("timeZone") or default_zone))
        if isinstance(value, str):
            stamp = datetime.fromisoformat(value)
            return stamp if stamp.tzinfo is not None else None
    except (KeyError, TypeError, ValueError, ZoneInfoNotFoundError):
        pass
    return None


def calendar_memory_observation(
    invocation, connection, *, started_at: datetime, source_binding: str | None,
    rows: list[dict[str, object]], selected: list[dict[str, object]] | None, timezone: object = None,
    complete_window: tuple[str, str] | None = None,
) -> CalendarMemoryObservation | None:
    from nullion.connections import connection_for_principal, workspace_id_for_principal
    from nullion.memory import memory_owner_for_workspace

    try:
        if not source_binding:
            return None
        current = connection_for_principal(invocation.principal_id, connection.provider_id)
        if calendar_connection_binding(current) != source_binding:
            return None
        owner = memory_owner_for_workspace(workspace_id_for_principal(invocation.principal_id))
    except Exception:
        logger.debug("Calendar memory source unavailable", exc_info=True)
        return None
    events = []
    for row in rows:
        identity = row.get("id")
        if not isinstance(identity, str) or not identity:
            continue
        cancelled = row.get("status") == "cancelled"
        title = " ".join(str(row.get("summary") or "").split())[:160]
        location = " ".join(str(row.get("location") or "").split())[:160]
        if _SECRET_OR_TOKEN_RE.search(f"{title} {location}"):
            title = location = ""
        events.append(_ObservedEvent(identity, title, location, _event_time(row.get("start"), timezone),
                                     _event_time(row.get("end"), timezone), cancelled))
    window = None
    if complete_window and len(events) == len(rows):
        start, end = map(_event_time, complete_window)
        if start is not None and end is not None and start < end:
            window = (start, end)
    if selected is None and window and window[1] - window[0] <= timedelta(days=7) and len(events) <= 5:
        selected = rows
    return CalendarMemoryObservation(
        owner=owner,
        provider=connection.provider_id,
        binding=source_binding,
        started_at=started_at,
        events=tuple(events),
        selected_ids=frozenset(row["id"] for row in (selected or []) if isinstance(row.get("id"), str)),
        complete_window=window,
    )


def remember_calendar_observation(store, observation: CalendarMemoryObservation) -> None:
    from nullion.runtime_persistence import (
        _is_sqlite_runtime_path,
        _runtime_store_file_lock,
        read_persisted_memory_entries,
        save_user_memory_entries,
    )

    checkpoint_path = getattr(store, "_memory_checkpoint_path", None)
    if not checkpoint_path or not _is_sqlite_runtime_path(checkpoint_path):
        for entry in _calendar_observation_changes(store.list_user_memory_entries(), observation):
            store.add_user_memory_entry(entry)
        return
    # SQLite checkpoint and scoped memory writers share this lock. Reconcile
    # against the committed snapshot and write before releasing it.
    with _runtime_store_file_lock(checkpoint_path, timeout_seconds=0.25):
        entries = read_persisted_memory_entries(checkpoint_path)
        if entries is None and checkpoint_path.exists():
            return
        changes = _calendar_observation_changes(entries or [], observation)
        if changes:
            save_user_memory_entries(changes, checkpoint_path, preserve_newer=True)


def _calendar_observation_changes(
    entries: list[UserMemoryEntry], observation: CalendarMemoryObservation,
) -> list[UserMemoryEntry]:
    owner = observation.owner
    now = datetime.now(UTC)
    changes: list[UserMemoryEntry] = []
    existing = {
        entry.entry_id: entry for entry in entries
        if entry.owner == owner and entry.calendar_provider == observation.provider
        and entry.calendar_binding == observation.binding
    }
    prefix = f"{owner}:calendar:"
    window_id = f"{prefix}window:{observation.binding}"
    previous_window = existing.pop(window_id, None)
    windows = []
    if previous_window and previous_window.expires_at > now:
        try:
            windows = [
                (datetime.fromisoformat(start), datetime.fromisoformat(end), datetime.fromisoformat(observed))
                for start, end, observed in json.loads(previous_window.value)
            ]
        except (TypeError, ValueError):
            logger.debug("Calendar observation windows could not be restored", exc_info=True)
    observed_ids = set()

    def overtaken(start: datetime, end: datetime) -> bool:
        return any(observed > observation.started_at and start < window_end and end > window_start
                   for window_start, window_end, observed in windows)

    def invalidate(entry: UserMemoryEntry) -> None:
        changes.append(replace(
            entry, value="", updated_at=observation.started_at, expires_at=now + timedelta(days=1),
            calendar_start=None, calendar_end=None,
        ))

    for event in observation.events:
        fingerprint = sha256(f"{observation.binding}:{event.identity}".encode()).hexdigest()
        identity = f"{prefix}{fingerprint}"
        observed_ids.add(identity)
        previous = existing.get(identity)
        if previous and previous.updated_at and previous.updated_at > observation.started_at:
            continue
        if not previous and event.identity not in observation.selected_ids:
            continue
        if (event.cancelled or not event.usable or event.end < event.start
                or event.end + timedelta(days=1) <= now or event.start > now + timedelta(days=90)):
            if previous:
                invalidate(previous)
            elif event.cancelled:
                changes.append(UserMemoryEntry(
                    entry_id=identity, owner=owner, kind=UserMemoryKind.FACT, key="calendar_plan", value="",
                    source="calendar_observation", created_at=now, updated_at=observation.started_at,
                    expires_at=now + timedelta(days=1), calendar_provider=observation.provider,
                    calendar_binding=observation.binding,
                ))
            continue
        if overtaken(event.start, event.end):
            continue
        value = f"{event.title} | {event.start.isoformat()} to {event.end.isoformat()}"
        if event.location:
            value = f"{value} | {event.location}"
        changes.append(UserMemoryEntry(
            entry_id=identity, owner=owner,
            kind=UserMemoryKind.FACT if event.start <= now + timedelta(days=7) else UserMemoryKind.ENVIRONMENT_FACT,
            key="calendar_plan", value=value, source="calendar_observation",
            created_at=previous.created_at if previous else now, updated_at=observation.started_at,
            expires_at=event.end + timedelta(days=1), calendar_provider=observation.provider,
            calendar_binding=observation.binding, calendar_start=event.start, calendar_end=event.end,
        ))
    if observation.complete_window:
        start, end = observation.complete_window
        for identity, entry in existing.items():
            if (identity not in observed_ids and entry.calendar_start and entry.calendar_end
                    and entry.calendar_start < end and entry.calendar_end > start
                    and (entry.updated_at is None or entry.updated_at <= observation.started_at)
                    and not overtaken(entry.calendar_start, entry.calendar_end)):
                invalidate(entry)
        windows.append((start, end, observation.started_at))
        recent = sorted((window for window in windows if window[2] > now - _WINDOW_RETENTION),
                        key=lambda window: window[2], reverse=True)[:16]
        if recent:
            changes.append(UserMemoryEntry(
                entry_id=window_id, owner=owner, kind=UserMemoryKind.FACT, key="calendar_observation",
                value=json.dumps([[stamp.isoformat() for stamp in window] for window in recent]),
                source=_WINDOW_SOURCE, created_at=previous_window.created_at if previous_window else now,
                updated_at=recent[0][2], expires_at=recent[0][2] + _WINDOW_RETENTION,
                calendar_provider=observation.provider, calendar_binding=observation.binding,
            ))

    return changes
