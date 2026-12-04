"""Cron job management for Nullion.

Jobs are persisted in the active Nullion runtime DB.
A CronScheduler background thread ticks every 30 s, fires due jobs by
calling the caller-supplied fire_fn(job), then updates last_run / next_run.

Usage
-----
    from nullion.crons import add_cron, load_crons, CronScheduler

    scheduler = CronScheduler(fire_fn=lambda job: orchestrator.send(job.task))
    scheduler.start()

next_run calculation uses ``croniter`` if installed; falls back to a
lightweight built-in parser that handles the most common expressions.
"""
from __future__ import annotations

from nullion.sqlite_connections import sqlite_connection

import json
import logging
import os
import re
import sqlite3
import threading
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone, tzinfo
from pathlib import Path
from typing import Callable

log = logging.getLogger(__name__)

_DOW_NAMES = ("Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday")
_MONTH_NAMES = (
    "",
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
)

def _nullion_home() -> Path:
    configured = str(os.environ.get("NULLION_HOME") or "").strip()
    return Path(configured).expanduser() if configured else Path.home() / ".nullion"


_RUNTIME_DB_PATH: Path | None = None
_DEFAULT_WORKSPACE_ID = "workspace_admin"
_CRON_COLLECTION = "cron_jobs"
_CRON_TABLE = "reminders_crons"
_LOCAL_CRON_SCHEDULE_CUTOFF = datetime(2026, 5, 15, 12, 45, tzinfo=timezone.utc)
_CRON_DELETED_MARKER = "_deleted"

def _normalized_cron_creator(value: object) -> str | None:
    return (value.strip() or None) if isinstance(value, str) else None


# ── Data model ─────────────────────────────────────────────────────────────────

@dataclass
class CronJob:
    id:          str
    name:        str
    schedule:    str          # 5-field cron expression, e.g. "0 9 * * 1-5"
    task:        str          # natural-language instruction sent to the agent
    workspace_id: str = _DEFAULT_WORKSPACE_ID
    delivery_channel: str = "" # web | telegram; blank means legacy/default routing
    delivery_target: str = ""  # chat id, conversation id, or other channel-specific target
    html_image_delivery_mode: str = ""  # linked | auto | self_contained (blank keeps runtime default)
    artifact_delivery_options: dict[str, object] = field(default_factory=dict)
    execution_window: dict[str, object] = field(default_factory=dict)
    schedule_timezone: str = "" # blank means legacy UTC schedule for pre-local-time jobs
    enabled:     bool  = True
    created_at:  str   = ""
    last_run:    str | None = None
    last_result: str | None = None
    next_run:    str | None = None
    creator_user_id: str | None = None

    # ── convenience ──────────────────────────────────────────────────────────

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "CronJob":
        from nullion.cron_delivery import normalize_html_image_delivery_mode

        known = {f for f in cls.__dataclass_fields__}
        payload = {k: v for k, v in d.items() if k in known}
        payload["workspace_id"] = str(payload.get("workspace_id") or _DEFAULT_WORKSPACE_ID).strip() or _DEFAULT_WORKSPACE_ID
        options = payload.get("artifact_delivery_options")
        payload["artifact_delivery_options"] = dict(options) if isinstance(options, dict) else {}
        mode_value = payload.get("html_image_delivery_mode")
        if mode_value in {None, ""} and d.get("html_image_mode") is not None:
            mode_value = d.get("html_image_mode")
        payload["html_image_delivery_mode"] = normalize_html_image_delivery_mode(mode_value)
        payload["creator_user_id"] = _normalized_cron_creator(payload.get("creator_user_id"))
        return cls(**payload)

    def next_run_dt(self) -> datetime | None:
        if not self.next_run:
            return None
        try:
            dt = datetime.fromisoformat(self.next_run)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt
        except Exception:
            return None


# ── Helpers ────────────────────────────────────────────────────────────────────

def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _cron_timezone() -> tzinfo:
    try:
        from nullion.preferences import load_preferences, resolve_timezone

        saved_timezone = str(load_preferences().timezone or "").strip()
        return resolve_timezone(saved_timezone)
    except Exception:
        log.debug("Could not resolve cron timezone; falling back to UTC.", exc_info=True)
        return timezone.utc


def cron_display_timezone() -> tzinfo:
    return _cron_timezone()


def _cron_base_time(after: datetime | None = None, *, tz: tzinfo | None = None) -> tuple[datetime, tzinfo]:
    tz = tz or _cron_timezone()
    if after is None:
        after = datetime.now(timezone.utc)
    if after.tzinfo is None:
        after = after.replace(tzinfo=tz)
    return after.astimezone(tz), tz


def _cron_fire_time_iso(dt: datetime, tz: tzinfo) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=tz)  # type: ignore[arg-type]
    return dt.astimezone(timezone.utc).isoformat(timespec="seconds")


def _compute_next_run(schedule: str, after: datetime | None = None, *, tz: tzinfo | None = None) -> str | None:
    """Return ISO-8601 string for the next fire time, or None on error."""
    local_after, cron_tz = _cron_base_time(after, tz=tz)
    # 1. Try croniter (best accuracy)
    try:
        from croniter import croniter          # type: ignore[import]
        cron = croniter(schedule, local_after)
        return _cron_fire_time_iso(cron.get_next(datetime), cron_tz)
    except ImportError:
        pass
    except Exception as exc:
        log.debug("croniter failed for %r: %s — falling back", schedule, exc)

    # 2. Lightweight fallback: parse and advance minute-by-minute (max 1 week)
    return _fallback_next_run(schedule, local_after, tz=cron_tz)


_CRON_RE = re.compile(
    r"^(\S+)\s+(\S+)\s+(\S+)\s+(\S+)\s+(\S+)$"
)

def _field_matches(spec: str, value: int, lo: int, hi: int) -> bool:
    """Check whether a cron field spec matches an integer value."""
    if spec == "*":
        return True
    for part in spec.split(","):
        if "-" in part and "/" not in part:
            a, b = part.split("-", 1)
            if int(a) <= value <= int(b):
                return True
        elif part.startswith("*/"):
            step = int(part[2:])
            if (value - lo) % step == 0:
                return True
        elif "-" in part and "/" in part:
            rng, step = part.split("/", 1)
            a, b = rng.split("-", 1)
            if int(a) <= value <= int(b) and (value - int(a)) % int(step) == 0:
                return True
        else:
            try:
                if int(part) == value:
                    return True
            except ValueError:
                pass
    return False


def _fallback_next_run(schedule: str, after: datetime, *, tz: tzinfo | None = None) -> str | None:
    m = _CRON_RE.match(schedule.strip())
    if not m:
        return None
    if tz is None:
        tz = after.tzinfo or timezone.utc
    if after.tzinfo is None:
        after = after.replace(tzinfo=tz)  # type: ignore[arg-type]
    min_spec, hr_spec, dom_spec, mon_spec, dow_spec = m.groups()
    # Advance minute by minute; cap at 1 week to avoid infinite loops
    dt = after.replace(second=0, microsecond=0) + timedelta(minutes=1)
    limit = after + timedelta(days=7)
    while dt <= limit:
        cron_dow = int(dt.strftime("%w"))
        if (
            _field_matches(mon_spec, dt.month,  1, 12)
            and _field_matches(dom_spec, dt.day,   1, 31)
            and _field_matches(dow_spec, cron_dow, 0, 7)
            and _field_matches(hr_spec,  dt.hour,  0, 23)
            and _field_matches(min_spec, dt.minute, 0, 59)
        ):
            return _cron_fire_time_iso(dt, tz)
        dt += timedelta(minutes=1)
    return None


def _timezone_display_name(tz: tzinfo) -> str:
    return str(getattr(tz, "key", None) or tz.tzname(datetime.now(tz)) or "local time")


def _format_local_time(hour: int, minute: int, *, time_format: str = '12h') -> str:
    from nullion.preferences import format_clock_time
    return format_clock_time(hour, minute, time_format=time_format)


def _parse_cron_field_values(spec: str, lo: int, hi: int) -> list[int] | None:
    spec = str(spec or "").strip()
    if not spec:
        return None
    if spec == "*":
        return list(range(lo, hi + 1))
    values: set[int] = set()
    for part in spec.split(","):
        part = part.strip()
        if not part:
            return None
        step = 1
        if "/" in part:
            base, step_text = part.split("/", 1)
            try:
                step = int(step_text)
            except ValueError:
                return None
            if step <= 0:
                return None
        else:
            base = part
        if base == "*":
            start, end = lo, hi
        elif "-" in base:
            start_text, end_text = base.split("-", 1)
            try:
                start, end = int(start_text), int(end_text)
            except ValueError:
                return None
        else:
            try:
                start = end = int(base)
            except ValueError:
                return None
        if start < lo or end > hi or start > end:
            return None
        values.update(range(start, end + 1, step))
    return sorted(values)


def _join_words(items: list[str]) -> str:
    if not items:
        return ""
    if len(items) == 1:
        return items[0]
    if len(items) == 2:
        return f"{items[0]} and {items[1]}"
    return f"{', '.join(items[:-1])}, and {items[-1]}"


def _parse_job_created_at(job: CronJob) -> datetime | None:
    try:
        dt = datetime.fromisoformat(str(job.created_at or ""))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def _resolve_timezone_name(name: str) -> tzinfo | None:
    try:
        from nullion.preferences import resolve_timezone

        return resolve_timezone(name)
    except Exception:
        return None


def _job_schedule_timezone(job: CronJob) -> tzinfo:
    configured = str(getattr(job, "schedule_timezone", "") or "").strip()
    if configured:
        return _resolve_timezone_name(configured) or timezone.utc
    created_at = _parse_job_created_at(job)
    if created_at is None or created_at < _LOCAL_CRON_SCHEDULE_CUTOFF:
        return timezone.utc
    return _cron_timezone()


def _validated_schedule_timezone(value: object) -> str:
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
    if not isinstance(value, str) or not value.strip():
        raise ValueError("schedule_timezone must name a valid timezone")
    try:
        ZoneInfo(value.strip())
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise ValueError("schedule_timezone must name a valid timezone") from exc
    return value.strip()


def _cron_expression_for_display(schedule: str, *, source_tz: tzinfo, display_tz: tzinfo,
                                 reference: datetime | None = None) -> str | None:
    """Convert the upcoming weekly pattern only when it stays representable.

    Monthly boundaries and DST transition weeks cannot always be described by
    another five-field expression. Return unknown rather than invent local runs;
    the next-run instant remains the authoritative local display in that case.
    """
    if source_tz == display_tz:
        return schedule
    m = _CRON_RE.match(str(schedule or "").strip())
    if not m:
        return None
    min_spec, hr_spec, dom_spec, mon_spec, dow_spec = m.groups()
    minutes = _parse_cron_field_values(min_spec, 0, 59)
    hours = _parse_cron_field_values(hr_spec, 0, 23)
    dows = _parse_cron_field_values(dow_spec, 0, 7)
    if minutes is None or hours is None or dows is None or dom_spec != "*" or mon_spec != "*":
        return None
    anchor = reference or datetime.now(timezone.utc)
    if anchor.tzinfo is None:
        anchor = anchor.replace(tzinfo=timezone.utc)
    first = anchor.astimezone(source_tz).replace(hour=0, minute=0, second=0, microsecond=0)
    source_dows = {0 if day == 7 else day for day in dows}
    observed = set()
    for offset in range(7):
        source_date = first + timedelta(days=offset)
        if int(source_date.strftime("%w")) not in source_dows:
            continue
        for hour in hours:
            for minute in minutes:
                local = source_date.replace(hour=hour, minute=minute).astimezone(display_tz)
                observed.add((int(local.strftime("%w")), local.hour, local.minute))
    if not observed:
        return None
    local_dows = {d for d, h, m in observed}
    local_hours = {h for d, h, m in observed}
    local_minutes = {m for d, h, m in observed}
    if observed != {(d, h, m) for d in local_dows for h in local_hours for m in local_minutes}:
        return None
    def field(values, total):
        return "*" if len(values) == total else ",".join(str(v) for v in sorted(values))
    return f"{field(local_minutes, 60)} {field(local_hours, 24)} * * {field(local_dows, 7)}"


def describe_cron_schedule(schedule: str, *, tz: tzinfo | None = None, time_format: str | None = None) -> str:
    """Return a user-facing schedule summary for a 5-field cron expression."""
    if time_format is None:
        from nullion.preferences import time_presentation_context
        time_format = time_presentation_context()['time_format']
    m = _CRON_RE.match(str(schedule or "").strip())
    if not m:
        return "Custom schedule"
    min_spec, hr_spec, dom_spec, mon_spec, dow_spec = m.groups()
    minutes = _parse_cron_field_values(min_spec, 0, 59)
    hours = _parse_cron_field_values(hr_spec, 0, 23)
    doms = _parse_cron_field_values(dom_spec, 1, 31)
    months = _parse_cron_field_values(mon_spec, 1, 12)
    dows = _parse_cron_field_values(dow_spec, 0, 7)
    if None in (minutes, hours, doms, months, dows):
        return "Custom schedule"
    assert minutes is not None and hours is not None and doms is not None and months is not None and dows is not None

    every_minute = len(minutes) == 60
    every_hour = len(hours) == 24
    every_day = len(doms) == 31 and len(dows) >= 7
    every_month = len(months) == 12
    if every_minute and every_hour:
        phrase = "Every minute"
    elif min_spec.startswith("*/") and every_hour:
        phrase = f"Every {min_spec[2:]} minutes"
    elif len(minutes) == 1 and every_hour:
        phrase = "Every hour"
        if minutes[0]:
            phrase += f" at :{minutes[0]:02d}"
    elif len(minutes) == 1 and len(hours) == 1:
        phrase = f"At {_format_local_time(hours[0], minutes[0], time_format=time_format)}"
    elif len(minutes) == 1 and len(hours) <= 4:
        phrase = "At " + _join_words([_format_local_time(hour, minutes[0], time_format=time_format) for hour in hours])
    else:
        phrase = "Custom schedule"

    qualifiers: list[str] = []
    if len(dows) < 7:
        normalized_dows = sorted({0 if day == 7 else day for day in dows})
        qualifiers.append("on " + _join_words([_DOW_NAMES[day] for day in normalized_dows]))
    elif len(doms) < 31:
        qualifiers.append("on day " + _join_words([str(day) for day in doms]))
    if len(months) < 12:
        qualifiers.append("in " + _join_words([_MONTH_NAMES[month] for month in months]))
    if qualifiers:
        phrase += " " + " ".join(qualifiers)
    tz_name = _timezone_display_name(tz or _cron_timezone())
    return f"{phrase} ({tz_name})"


def describe_cron_next_run(next_run: str | None, *, tz: tzinfo | None = None, time_format: str | None = None) -> str:
    if not next_run:
        return ""
    try:
        if time_format is None:
            from nullion.preferences import time_presentation_context
            time_format = time_presentation_context()['time_format']
        dt = datetime.fromisoformat(str(next_run))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        local_dt = dt.astimezone(tz or _cron_timezone())
        return f"{local_dt.strftime('%b')} {local_dt.day}, {local_dt.year} at {_format_local_time(local_dt.hour, local_dt.minute, time_format=time_format)}"
    except Exception:
        return ""


def cron_display_fields(job: CronJob, *, tz: tzinfo | None = None) -> dict[str, str]:
    from nullion.preferences import time_presentation_context
    policy = time_presentation_context()
    tz = tz or _cron_timezone()
    schedule_tz = _job_schedule_timezone(job)
    display_schedule = _cron_expression_for_display(job.schedule, source_tz=schedule_tz, display_tz=tz,
        reference=job.next_run_dt())
    return {
        "schedule_description": (describe_cron_schedule(display_schedule, tz=tz, time_format=policy['time_format'])
            if display_schedule is not None else "Custom schedule (next check shown in your local time)"),
        "next_run_description": describe_cron_next_run(job.next_run, tz=tz, time_format=policy['time_format']),
    }


def cron_schedule_state(job: CronJob) -> str:
    if not job.enabled:
        return "disabled"
    if job.next_run_dt() is not None:
        return "scheduled"
    try:
        from croniter import croniter

        valid = croniter.is_valid(job.schedule)
    except ImportError:
        valid = bool(_CRON_RE.fullmatch(job.schedule.strip()))
    return "no_next_run" if valid else "invalid_schedule"


def _compute_job_next_run(job: CronJob, *, after: datetime | None = None) -> str | None:
    return _compute_next_run(job.schedule, after=after, tz=_job_schedule_timezone(job))


def _refresh_future_next_runs_for_timezone(jobs: list[CronJob]) -> bool:
    now = datetime.now(timezone.utc)
    changed = False
    for job in jobs:
        if not str(getattr(job, "schedule_timezone", "") or "").strip():
            job.schedule_timezone = _timezone_display_name(_job_schedule_timezone(job))
            changed = True
        if not job.enabled:
            continue
        current_next = job.next_run_dt()
        if current_next is not None and current_next.astimezone(timezone.utc) <= now:
            continue
        expected_next = _compute_job_next_run(job, after=now)
        if expected_next and expected_next != job.next_run:
            job.next_run = expected_next
            changed = True
    return changed


def _return_crons(jobs: list[CronJob], *, persist_refreshed: bool = True) -> list[CronJob]:
    if persist_refreshed and _refresh_future_next_runs_for_timezone(jobs):
        _save_crons_db(jobs)
    return jobs


# ── Storage ────────────────────────────────────────────────────────────────────

def _runtime_db_path() -> Path:
    if _RUNTIME_DB_PATH is not None:
        return _RUNTIME_DB_PATH
    return _nullion_home() / "runtime.db"


def _parse_store_timestamp(value: object) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(str(value))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def _cron_delivery_started_since(cron_id: str, scheduled_for: datetime, *, now: datetime, db_path: Path | None = None) -> str | None:
    """Return the first recorded delivery start for this scheduled occurrence."""
    cron_id = str(cron_id or "").strip()
    if not cron_id:
        return None
    if scheduled_for.tzinfo is None:
        scheduled_for = scheduled_for.replace(tzinfo=timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    scheduled_iso = scheduled_for.astimezone(timezone.utc).isoformat()
    now_iso = now.astimezone(timezone.utc).isoformat()
    try:
        with sqlite_connection(str(db_path or _runtime_db_path()), timeout=10) as conn:
            row = conn.execute(
                """
                SELECT json_extract(payload, '$.created_at')
                FROM runtime_events
                WHERE collection = 'events'
                  AND json_extract(payload, '$.event_type') = 'cron.delivery.started'
                  AND json_extract(payload, '$.payload.cron_id') = ?
                  AND json_extract(payload, '$.created_at') >= ?
                  AND json_extract(payload, '$.created_at') <= ?
                ORDER BY json_extract(payload, '$.created_at') ASC
                LIMIT 1
                """,
                (cron_id, scheduled_iso, now_iso),
            ).fetchone()
    except sqlite3.Error:
        return None
    if not row:
        return None
    started_at = str(row[0] or "").strip()
    return started_at or None


def _ensure_cron_table(conn: sqlite3.Connection) -> None:
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {_CRON_TABLE} (
            collection TEXT NOT NULL,
            item_key   TEXT NOT NULL,
            payload    TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (collection, item_key)
        )
        """
    )
    conn.execute(
        f"CREATE INDEX IF NOT EXISTS idx_{_CRON_TABLE}_collection ON {_CRON_TABLE} (collection)"
    )


def _load_crons_db_snapshot(*, require_readable: bool = False) -> tuple[list[CronJob], datetime | None] | None:
    db_path = _runtime_db_path()
    if not db_path.exists():
        return None
    try:
        with sqlite_connection(str(db_path), timeout=10) as conn:
            conn.row_factory = sqlite3.Row
            _ensure_cron_table(conn)
            rows = conn.execute(
                f"SELECT payload, updated_at FROM {_CRON_TABLE} WHERE collection = ? ORDER BY rowid",
                (_CRON_COLLECTION,),
            ).fetchall()
    except sqlite3.Error as exc:
        log.warning("Failed to load crons from runtime DB %s: %s", db_path, exc)
        if require_readable:
            raise
        return None
    jobs: list[CronJob] = []
    for row in rows:
        payload = json.loads(str(row["payload"]))
        if isinstance(payload, dict) and payload.get(_CRON_DELETED_MARKER) is True:
            continue
        job = CronJob.from_dict(payload)
        job._persisted_updated_at = str(row["updated_at"] or "")
        jobs.append(job)
    updated_at = max(
        (dt for dt in (_parse_store_timestamp(row["updated_at"]) for row in rows) if dt is not None),
        default=None,
    )
    return jobs, updated_at


def _load_crons_db() -> list[CronJob] | None:
    snapshot = _load_crons_db_snapshot()
    if snapshot is None:
        return None
    return snapshot[0]


def load_crons(*, refresh_next_runs: bool = True) -> list[CronJob]:
    db_snapshot = _load_crons_db_snapshot()
    if db_snapshot is None:
        return []
    return _return_crons(db_snapshot[0], persist_refreshed=refresh_next_runs)


def list_crons(*, workspace_id: str | None = None, refresh_next_runs: bool = True,
               require_readable: bool = False) -> list[CronJob]:
    if require_readable:
        snapshot = _load_crons_db_snapshot(require_readable=True)
        jobs = _return_crons(snapshot[0], persist_refreshed=refresh_next_runs) if snapshot is not None else []
    else:
        jobs = load_crons(refresh_next_runs=refresh_next_runs)
    if workspace_id is None:
        return jobs
    requested_workspace = str(workspace_id or _DEFAULT_WORKSPACE_ID).strip() or _DEFAULT_WORKSPACE_ID
    return [job for job in jobs if (job.workspace_id or _DEFAULT_WORKSPACE_ID) == requested_workspace]


def _cron_deleted_payload(cron_id: str, *, deleted_at: str) -> str:
    return json.dumps(
        {
            "id": str(cron_id or "").strip(),
            _CRON_DELETED_MARKER: True,
            "deleted_at": deleted_at,
        },
        sort_keys=True,
    )


def _payload_is_deleted(value: object) -> bool:
    try:
        payload = json.loads(str(value or "{}"))
    except Exception:
        return False
    return isinstance(payload, dict) and payload.get(_CRON_DELETED_MARKER) is True


def _save_crons_db(
    jobs: list[CronJob],
    *,
    deleted_ids: tuple[str, ...] = (),
    replace_missing: bool = False,
    require_existing_deletions: bool = False,
) -> bool:
    db_path = _runtime_db_path()
    try:
        db_path.parent.mkdir(parents=True, exist_ok=True)
        from nullion.runtime_persistence import runtime_store_replacement_lock

        job_ids = {str(job.id or "").strip() for job in jobs if str(job.id or "").strip()}
        with runtime_store_replacement_lock(db_path):
            if require_existing_deletions and not db_path.exists():
                return False
            with sqlite_connection(str(db_path), timeout=10) as conn:
                conn.execute("BEGIN IMMEDIATE")
                _ensure_cron_table(conn)
                now = datetime.now(timezone.utc).isoformat()
                effective_deleted_ids = {
                    str(cron_id or "").strip()
                    for cron_id in deleted_ids
                    if str(cron_id or "").strip()
                }
                if replace_missing:
                    rows = conn.execute(
                        f"SELECT item_key, payload FROM {_CRON_TABLE} WHERE collection = ?",
                        (_CRON_COLLECTION,),
                    ).fetchall()
                    effective_deleted_ids.update(
                        str(row[0] or "").strip()
                        for row in rows
                        if str(row[0] or "").strip()
                        and str(row[0] or "").strip() not in job_ids
                        and not _payload_is_deleted(row[1])
                    )
                if require_existing_deletions:
                    for cron_id in effective_deleted_ids:
                        existing = conn.execute(
                            f"SELECT payload FROM {_CRON_TABLE} WHERE collection = ? AND item_key = ?",
                            (_CRON_COLLECTION, cron_id),
                        ).fetchone()
                        if existing is None or _payload_is_deleted(existing[0]):
                            return False
                for cron_id in sorted(effective_deleted_ids):
                    conn.execute(
                        f"""INSERT OR REPLACE INTO {_CRON_TABLE}
                            (collection, item_key, payload, updated_at)
                            VALUES (?, ?, ?, ?)""",
                        (
                            _CRON_COLLECTION,
                            cron_id,
                            _cron_deleted_payload(cron_id, deleted_at=now),
                            now,
                        ),
                    )
                for job in jobs:
                    existing = conn.execute(
                        f"SELECT payload, updated_at FROM {_CRON_TABLE} WHERE collection = ? AND item_key = ?",
                        (_CRON_COLLECTION, job.id),
                    ).fetchone()
                    existing_payload = json.loads(existing[0]) if existing is not None else None
                    if isinstance(existing_payload, dict) and existing_payload.get(_CRON_DELETED_MARKER) is True:
                        raise RuntimeError(f"Scheduled task {job.id} was deleted during this update; reload before trying again.")
                    expected_updated_at = str(getattr(job, "_persisted_updated_at", "") or "")
                    existing_updated_at = str(existing[1] or "") if existing is not None else ""
                    if expected_updated_at and existing_updated_at != expected_updated_at:
                        raise RuntimeError(f"Scheduled task {job.id} changed during this update; reload before trying again.")
                    if isinstance(existing_payload, dict):
                        job.creator_user_id = _normalized_cron_creator(existing_payload.get("creator_user_id"))
                    conn.execute(
                        f"""INSERT INTO {_CRON_TABLE}
                            (collection, item_key, payload, updated_at)
                            VALUES (?, ?, ?, ?)
                            ON CONFLICT(collection, item_key) DO UPDATE SET
                                payload=excluded.payload, updated_at=excluded.updated_at""",
                        (_CRON_COLLECTION, job.id, json.dumps(job.to_dict(), sort_keys=True), now),
                    )
            for job in jobs:
                job._persisted_updated_at = now
            return True
    except sqlite3.Error as exc:
        log.warning("Failed to save crons to runtime DB %s: %s", db_path, exc)
        return False


def _persisted_cron_count() -> int:
    snapshot = _load_crons_db_snapshot()
    return 0 if snapshot is None else len(snapshot[0])


def save_crons(jobs: list[CronJob], *, allow_empty: bool = False) -> None:
    if not jobs and not allow_empty and _persisted_cron_count() > 0:
        log.error("Refusing to overwrite existing cron store with an implicit empty cron list.")
        raise RuntimeError("Refusing to overwrite existing cron store with an implicit empty cron list.")
    saved_to_db = _save_crons_db(jobs, replace_missing=allow_empty)
    if not saved_to_db:
        raise RuntimeError("The scheduled-task change could not be saved. No successful change was confirmed.")
    log.debug("Saved %d cron(s) to runtime DB.", len(jobs))


# ── Constants ─────────────────────────────────────────────────────────────────

# Maximum length for a cron task string. Longer strings are rejected to prevent
# stored prompt-injection payloads from accumulating unbounded context in the
# LLM turn triggered on each scheduled fire. Keep this aligned with the cron
# delivery artifact threshold so detailed report instructions can be stored
# without forcing a fail-then-retry tool loop.
_MAX_TASK_LEN = 12_000
_MAX_NAME_LEN = 200
_MAX_SCHEDULE_LEN = 64


def _validate_cron_fields(name: str, schedule: str, task: str) -> None:
    if len(name) > _MAX_NAME_LEN:
        raise ValueError(f"Cron name too long (max {_MAX_NAME_LEN} chars)")
    if len(schedule) > _MAX_SCHEDULE_LEN:
        raise ValueError(f"Cron schedule too long (max {_MAX_SCHEDULE_LEN} chars)")
    if len(task) > _MAX_TASK_LEN:
        raise ValueError(f"Cron task too long (max {_MAX_TASK_LEN} chars)")
    if not task.strip():
        raise ValueError("Cron task must not be empty")


# ── CRUD ───────────────────────────────────────────────────────────────────────

def add_cron(
    name: str,
    schedule: str,
    task: str,
    enabled: bool = True,
    delivery_channel: str = "",
    delivery_target: str = "",
    html_image_delivery_mode: str = "",
    artifact_delivery_options: dict[str, object] | None = None,
    workspace_id: str = _DEFAULT_WORKSPACE_ID,
    execution_window: dict[str, object] | None = None,
    schedule_timezone: str | None = None,
    *,
    creator_user_id: str | None = None,
) -> CronJob:
    """Create and persist a new cron job. Returns the saved CronJob."""
    from nullion.cron_delivery import normalize_cron_delivery_channel, normalize_html_image_delivery_mode

    from nullion.workflow_validity import validate_execution_window
    execution_window = validate_execution_window(execution_window)
    from nullion.workflow_validity import execution_window_context
    window = execution_window_context(execution_window)
    if window and window["status"] == "expired":
        raise ValueError("The fixed workflow window has already ended. Choose a future fixed window or explicitly request a rolling range.")
    _validate_cron_fields(name, schedule, task)
    _validate_tracker_options(artifact_delivery_options)
    job = CronJob(
        id=str(uuid.uuid4())[:8],
        name=name,
        schedule=schedule,
        task=task,
        workspace_id=str(workspace_id or _DEFAULT_WORKSPACE_ID).strip() or _DEFAULT_WORKSPACE_ID,
        delivery_channel=normalize_cron_delivery_channel(delivery_channel),
        delivery_target=str(delivery_target or "").strip(),
        html_image_delivery_mode=normalize_html_image_delivery_mode(html_image_delivery_mode),
        artifact_delivery_options=dict(artifact_delivery_options or {}),
        execution_window=execution_window,
        schedule_timezone=(_validated_schedule_timezone(schedule_timezone) if schedule_timezone is not None
                           else _timezone_display_name(_cron_timezone())),
        enabled=enabled,
        created_at=_now_iso(),
        next_run=None,
        creator_user_id=creator_user_id,
    )
    job.next_run = _compute_job_next_run(job) if enabled else None
    save_crons([job])
    log.info("Cron created: %r (%s) schedule=%r", job.name, job.id, job.schedule)
    return job


def remove_cron(cron_id: str) -> bool:
    """Delete a cron by id. Returns True if removed."""
    cron_id = str(cron_id or "").strip()
    if not cron_id:
        return False
    saved = _save_crons_db([], deleted_ids=(cron_id,), require_existing_deletions=True)
    if not saved:
        return False
    log.info("Cron deleted: %s", cron_id)
    return True


def toggle_cron(cron_id: str, enabled: bool) -> CronJob | None:
    """Enable or disable a cron. Returns updated job or None if not found."""
    jobs = load_crons()
    for job in jobs:
        if job.id == cron_id:
            job.enabled = enabled
            job.next_run = _compute_job_next_run(job) if enabled else None
            save_crons([job])
            return job
    return None


def update_cron(cron_id: str, **kwargs) -> CronJob | None:
    """Update mutable fields (name, schedule, task, enabled). Recomputes next_run."""
    from nullion.cron_delivery import normalize_cron_delivery_channel, normalize_html_image_delivery_mode

    if "execution_window" in kwargs:
        from nullion.workflow_validity import validate_execution_window
        kwargs["execution_window"] = validate_execution_window(kwargs["execution_window"])
        from nullion.workflow_validity import execution_window_context
        window = execution_window_context(kwargs["execution_window"])
        if window and window["status"] == "expired":
            raise ValueError("The fixed workflow window has already ended. Choose a future fixed window or explicitly request a rolling range.")
    _validate_tracker_options(kwargs.get("artifact_delivery_options"))
    if "schedule_timezone" in kwargs:
        kwargs["schedule_timezone"] = _validated_schedule_timezone(kwargs["schedule_timezone"])

    jobs = load_crons()
    for job in jobs:
        if job.id == cron_id:
            from nullion.scheduled_browser_action import OPTION as guarded_browser_option
            current_guard = (job.artifact_delivery_options or {}).get(guarded_browser_option)
            if current_guard:
                options = kwargs.get("artifact_delivery_options", job.artifact_delivery_options)
                new_guard = (options or {}).get(guarded_browser_option)
                identity_changed = (kwargs.get("task", job.task) != job.task
                    or kwargs.get("workspace_id", job.workspace_id) != job.workspace_id)
                if not new_guard or (identity_changed and new_guard == current_guard):
                    raise ValueError("Changing the guarded action requires a new explicit browser contract.")
            mutable = {
                "name",
                "schedule",
                "task",
                "enabled",
                "delivery_channel",
                "delivery_target",
                "workspace_id",
                "html_image_delivery_mode",
                "artifact_delivery_options",
                "execution_window",
                "schedule_timezone",
            }
            for k, v in kwargs.items():
                if k in mutable:
                    if k == "delivery_channel":
                        v = normalize_cron_delivery_channel(v)
                    elif k == "html_image_delivery_mode":
                        v = normalize_html_image_delivery_mode(v)
                    elif k == "artifact_delivery_options":
                        v = dict(v) if isinstance(v, dict) else {}
                    setattr(job, k, v)
            if "schedule" in kwargs and "schedule_timezone" not in kwargs:
                job.schedule_timezone = _timezone_display_name(_cron_timezone())
            job.workspace_id = str(job.workspace_id or _DEFAULT_WORKSPACE_ID).strip() or _DEFAULT_WORKSPACE_ID
            # Validate after applying changes so we check the final state.
            _validate_cron_fields(job.name, job.schedule, job.task)
            if "schedule" in kwargs or "enabled" in kwargs or "schedule_timezone" in kwargs:
                job.next_run = _compute_job_next_run(job) if job.enabled else None
            save_crons([job])
            return job
    return None


def _validate_tracker_options(options: object) -> None:
    if isinstance(options, dict):
        from nullion.scheduled_browser_action import OPTION as guarded_browser_option, GuardedBrowserAction
        if guarded_browser_option in options:
            if options.get("alert_delivery_mode") != "verified_matches_only":
                raise ValueError("Guarded browser actions require verified-matches-only delivery.")
            GuardedBrowserAction.model_validate(options[guarded_browser_option])
        if "artifact_deliverables" in options:
            from nullion.scheduled_artifact_contract import normalize_deliverables
            normalize_deliverables(options["artifact_deliverables"])
        for key in ("tracker_status_notifications", "tracker_health_notifications",
                    "tracker_no_match_notifications", "doctor_monitoring_enabled"):
            if key in options and type(options[key]) is not bool:
                raise ValueError(f"{key} must be a boolean")
        limit = options.get("doctor_streak_limit",12)
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("doctor_streak_limit must be an integer from 1 to 1000")


def get_cron(cron_id: str, *, refresh_next_runs: bool = True) -> CronJob | None:
    for job in load_crons(refresh_next_runs=refresh_next_runs):
        if job.id == cron_id:
            return job
    return None


# ── Scheduler ──────────────────────────────────────────────────────────────────

class CronScheduler:
    """Bounded scheduled workers; due jobs remain visible until capacity is free."""

    def __init__(self,fire_fn: Callable[[CronJob],object],tick_interval: float=30.0,
                 status_fn=None,max_parallel_jobs: int | None=None,store_path: Path | None=None):
        from nullion.cron_scheduler_state import read_limit,validate_limit
        self._store_path=Path(store_path) if store_path is not None else _runtime_db_path()
        self._fire=fire_fn;self._tick_interval=tick_interval;self._status_fn=status_fn
        self._default_limit=validate_limit(max_parallel_jobs) if max_parallel_jobs is not None else None
        self.max_parallel_jobs=read_limit(self._store_path,self._default_limit)
        self._stop=threading.Event();self._wake=threading.Event();self._lock=threading.RLock()
        self._running={}
        self._thread=threading.Thread(target=self._loop,daemon=True,name='nullion-cron-scheduler')
        self._status_thread=threading.Thread(target=self._status_loop,daemon=True,name='nullion-tracker-status')

    def start(self):
        # Reconcile persisted health before the first dashboard snapshot. This
        # does not run jobs or send notices; live execution leases remain valid.
        try:
            from nullion.cron_scheduler_state import load_jobs,reclaim_stale_execution_leases
            from nullion.tracker_status import tracker_statuses
            reclaim_stale_execution_leases(self._store_path)
            tracker_statuses(self._store_path, load_jobs(self._store_path))
        except Exception:
            log.warning('Cron health startup reconciliation deferred', exc_info=True)
        self._thread.start()
        if self._status_fn is not None:self._status_thread.start()

    def stop(self):
        self._stop.set();self._wake.set()

    def set_max_parallel_jobs(self,value):
        from nullion.cron_scheduler_state import write_limit
        self.max_parallel_jobs=write_limit(self._store_path,value);self._wake.set()
        return self.max_parallel_jobs

    def snapshot(self,jobs=None):
        from nullion.cron_scheduler_state import leases,read_limit
        active=leases(self._store_path)
        limit=read_limit(self._store_path,self._default_limit)
        count=sum(token.startswith('scheduler:') for token in active.values())
        states={}
        for job in jobs or []:
            due=job.next_run_dt()
            states[job.id]=('paused' if not job.enabled else 'running' if job.id in active else
                           'waiting_for_capacity' if due and due<=datetime.now(timezone.utc) and count>=limit else
                           'due' if due and due<=datetime.now(timezone.utc) else 'scheduled')
        return {'max_parallel_jobs':limit,'running_jobs':count,'jobs':states}

    def _status_loop(self):
        while not self._stop.wait(self._tick_interval):
            try:
                from nullion.cron_scheduler_state import load_jobs
                self._status_fn(load_jobs(self._store_path),datetime.now(timezone.utc))
            except Exception:log.warning('Tracker status tick failed',exc_info=True)

    def _loop(self):
        while not self._stop.is_set():
            self._wake.wait(self._tick_interval);self._wake.clear()
            if self._stop.is_set():break
            try:self._tick()
            except Exception:log.exception('CronScheduler tick failed')

    def _tick(self):
        from nullion.cron_scheduler_state import claim_scheduled,read_limit,renew,load_jobs,update_schedule_fields
        if self._stop.is_set():return
        with self._lock:
            self.max_parallel_jobs=read_limit(self._store_path,self._default_limit)
            for job_id,(_thread,token) in tuple(self._running.items()):
                renew(self._store_path,job_id,token)
            jobs=load_jobs(self._store_path)
            # Oldest due first; no unbounded executor queue or pre-claimed backlog.
            jobs.sort(key=lambda j:j.next_run_dt() or datetime.min.replace(tzinfo=timezone.utc))
            for job in jobs:
                if self._stop.is_set() or len(self._running)>=self.max_parallel_jobs:break
                if not job.enabled or job.id in self._running:continue
                if not job.next_run_dt():
                    update_schedule_fields(self._store_path,job,next_run=_compute_job_next_run(job));continue
                if job.next_run_dt()>datetime.now(timezone.utc):continue
                existing=_cron_delivery_started_since(job.id,job.next_run_dt(),now=datetime.now(timezone.utc),db_path=self._store_path)
                if existing:
                    update_schedule_fields(self._store_path,job,last_run=existing,next_run=_compute_job_next_run(job));continue
                claim=claim_scheduled(self._store_path,job,self.max_parallel_jobs)
                if claim is None:continue
                claimed,token=claim
                thread=threading.Thread(target=self._run_job,args=(claimed,token),daemon=True,name='nullion-cron-'+job.id)
                self._running[job.id]=(thread,token)
                try:thread.start()
                except Exception:
                    from nullion.cron_scheduler_state import release
                    from nullion.cron_scheduler_state import update_schedule_fields
                    self._running.pop(job.id,None)
                    update_schedule_fields(self._store_path,claimed,next_run=job.next_run,last_run=job.last_run)
                    release(self._store_path,job.id,token)
                    raise

    def _run_job(self, job, token):
        from nullion.cron_scheduler_state import (
            checkpoint_lease_release, checkpoint_run_outcome, execution_result_label, load_jobs, scheduled_token,
        )
        try:
            try:
                current = next((candidate for candidate in load_jobs(self._store_path) if candidate.id == job.id), None)
                if current is None or not current.enabled or any(
                        getattr(current, key) != getattr(job, key)
                        for key in ('task', 'workspace_id', 'delivery_channel', 'delivery_target')):
                    return
                with scheduled_token(token):
                    result = self._fire(job)
                if isinstance(result, dict) and (result.get('cron_run_skipped') or result.get('cron_web_publication_pending')):
                    return
                outcome = execution_result_label(result)
            except Exception as error:
                log.warning('Cron %s failed: %s', job.id, error)
                outcome = 'error: ' + str(error)
            checkpoint_run_outcome(self._store_path, job, outcome)
        finally:
            try:
                checkpoint_lease_release(self._store_path, job.id, token)
            finally:
                with self._lock:
                    self._running.pop(job.id, None)
                self._wake.set()
