"""Durable scheduled-check health and notifications, without another source check.

Only the stored conditional-alert policy opts a job into tracker notifications.
Run outcomes are typed producer facts; neither task prose nor reply prose routes
this feature. Notification claims are shared by processes using the same DB.
"""
from __future__ import annotations

from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
from pathlib import Path
import sqlite3
from time import monotonic
import unicodedata
from typing import Callable, Iterable
from zoneinfo import ZoneInfo
from nullion.delivery_acknowledgement import UnconfirmedDelivery
from nullion.sqlite_connections import sqlite_connection

log = logging.getLogger(__name__)
DAY = timedelta(days=1)
# A little under a week, so a daily job's reminder keeps its weekday when a run ends earlier.
FAILURE_REMINDER = timedelta(days=6, hours=12)
MISSED_CHECK_GRACE = timedelta(minutes=10)
SUCCESS = frozenset({"match", "no_match", "succeeded"})
NO_OUTPUT_FAILURES = frozenset({"no_output"})


def _utc(value: datetime | None = None) -> datetime:
    value = value or datetime.now(timezone.utc)
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def _date(value: object) -> datetime | None:
    try:
        return _utc(datetime.fromisoformat(str(value))) if value else None
    except (TypeError, ValueError):
        return None


def is_tracker(job: object) -> bool:
    options = getattr(job, "artifact_delivery_options", {})
    return isinstance(options, dict) and str(options.get("alert_delivery_mode") or "").strip().lower() == "verified_matches_only"


def notifications_enabled(job: object) -> bool:
    options = getattr(job, "artifact_delivery_options", {})
    return isinstance(options, dict) and options.get("doctor_monitoring_enabled", options.get("tracker_status_notifications", True)) is not False


def health_notifications_enabled(job: object) -> bool:
    return notifications_enabled(job)


def _own_streak_limit(job: object) -> int | None:
    value = (getattr(job, "artifact_delivery_options", {}) or {}).get("doctor_streak_limit")
    return value if type(value) is int and 1 <= value <= 1000 else None


def _each_failure_told(job: object, *, alert: bool) -> bool:
    """Whether every failed run is told: the job runs at most once a day and nobody chose another number.

    An alert job already tells its first failed check, and a website that stays closed isn't news every day.
    """
    from nullion.crons import runs_at_most_daily

    return not alert and _own_streak_limit(job) is None and runs_at_most_daily(getattr(job, "schedule", None))


def _streak_limit(job: object, *, failure: bool = False, alert: bool = False) -> int:
    from nullion.doctor_crons import (ALERT_FAILURE_STREAK_LIMIT, DAILY_FAILURE_STREAK_LIMIT, FAILURE_STREAK_LIMIT,
                                      STREAK_LIMIT)

    if (own := _own_streak_limit(job)) is not None:
        return own
    if not failure:
        return STREAK_LIMIT
    return (ALERT_FAILURE_STREAK_LIMIT if alert else
            DAILY_FAILURE_STREAK_LIMIT if _each_failure_told(job, alert=alert) else FAILURE_STREAK_LIMIT)


def _route_scope(route: tuple[str, str, str]) -> str:
    return "recipient:" + hashlib.sha256(json.dumps(route).encode()).hexdigest()


def _scope(job: object) -> str:
    # Editing the monitored condition or recipient invalidates prior checks.
    descriptor = {key: getattr(job, key, None) for key in
                  ("id", "workspace_id", "task", "delivery_channel", "delivery_target")}
    descriptor["tracker"] = is_tracker(job)
    descriptor["requirements"] = {k: v for k, v in (getattr(job, "artifact_delivery_options", {}) or {}).items()
                                  if k not in {"tracker_status_notifications", "tracker_health_notifications",
                                               "tracker_no_match_notifications", "doctor_monitoring_enabled", "doctor_streak_limit",
                                               "research_model_calls"}}
    return hashlib.sha256(json.dumps(descriptor, sort_keys=True).encode()).hexdigest()


@contextmanager
def _db(path: Path, *, write: bool = True, timeout_seconds: float = 5):
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), timeout=timeout_seconds)
    try:
        conn.row_factory = sqlite3.Row
        conn.execute("CREATE TABLE IF NOT EXISTS cron_tracker_runs (run_id TEXT PRIMARY KEY, scope TEXT NOT NULL, started_at TEXT NOT NULL, finished_at TEXT, status TEXT NOT NULL)")
        conn.execute("CREATE INDEX IF NOT EXISTS cron_tracker_runs_scope_time ON cron_tracker_runs(scope, started_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS cron_tracker_runs_scope_finished ON cron_tracker_runs(scope, finished_at)")
        conn.execute("CREATE INDEX IF NOT EXISTS cron_tracker_runs_started ON cron_tracker_runs(started_at)")
        conn.execute("CREATE TABLE IF NOT EXISTS cron_tracker_owners (run_id TEXT PRIMARY KEY, cron_id TEXT NOT NULL, lease_token TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS cron_tracker_state (scope TEXT PRIMARY KEY, payload TEXT NOT NULL)")
        conn.execute("CREATE TABLE IF NOT EXISTS cron_tracker_notices (notice_key TEXT PRIMARY KEY, payload TEXT NOT NULL)")
        conn.commit()
        conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        yield conn
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()


def health_store_path(runtime: object) -> Path | None:
    path = getattr(runtime, "checkpoint_path", None)
    if path is None:
        return None
    path = Path(path)
    return path if path.suffix.lower() in {".db", ".sqlite", ".sqlite3"} else None


def _state(conn: sqlite3.Connection, scope: str) -> dict:
    row = conn.execute("SELECT payload FROM cron_tracker_state WHERE scope=?", (scope,)).fetchone()
    return json.loads(row[0]) if row else {}


def _save(conn: sqlite3.Connection, scope: str, state: dict) -> None:
    conn.execute("INSERT INTO cron_tracker_state VALUES (?,?) ON CONFLICT(scope) DO UPDATE SET payload=excluded.payload", (scope, json.dumps(state)))


def start_check(path: Path, job: object, run_id: str, *, now: datetime | None = None) -> None:
    now = _utc(now)
    with _db(path) as conn:
        conn.execute("INSERT OR IGNORE INTO cron_tracker_runs VALUES (?,?,?,NULL,'running')", (run_id, _scope(job), now.isoformat()))
        from nullion.cron_scheduler_state import current_execution_token
        token = current_execution_token()
        if token:
            conn.execute("INSERT OR IGNORE INTO cron_tracker_owners VALUES (?,?,?)", (run_id, str(job.id), token))


def finish_check(path: Path, job: object, run_id: str, result: dict, *, now: datetime | None = None,
                 defer_if_busy: bool = False, timeout_seconds: float = 5,
                 settle_failure_notice: bool = False) -> None:
    now = _utc(now)
    scope = _scope(job)
    outcome = result.get("execution_outcome")
    presentation = result.get("response_presentation") or {}
    verified = (isinstance(outcome, dict) and outcome.get("execution_succeeded") is True
                and ("report_content_status" not in outcome or outcome.get("completion_verified") is True)
                and result.get("response_fulfilled") is not False
                and not any(result.get(k) for k in ("cron_report_failed", "cron_run_failed", "cron_delivery_failed"))
                and (result.get("cron_source_verification_required") is not True
                     or result.get("cron_source_verification_satisfied") is True))
    if (presentation.get('outcome_review_role') == 'helper'
            and presentation.get('outcome_review_status') in {'unavailable', 'advice'}):
        verified = False
    if result.get("suspended_for_approval"):
        status = "waiting_for_approval"
    elif result.get("reason") == "cron_execution_lease_lost":
        status = "interrupted"
    elif result.get("cron_run_cancelled"):
        status = "cancelled"
    elif result.get("cron_delivery_failed"):
        status = "delivery_failed"
    elif (not verified and isinstance(outcome, dict) and outcome.get('delivery_succeeded') is True
            and outcome.get('status') in {'succeeded','partially_succeeded'}
            and not outcome.get('failure_reason') and not outcome.get('missing_requirements')
            and result.get('response_fulfilled') is not False and not result.get('cron_report_partial')
            and presentation.get('outcome_review_role') == 'helper'
            and presentation.get('outcome_review_status') in {'unavailable', 'advice'}
            and not is_tracker(job) and result.get('cron_alert_delivery_mode') != 'verified_matches_only'
            and not any(result.get(key) for key in ('cron_report_failed','cron_run_failed'))):
        # An unavailable editor neither proves task completion nor establishes
        # a failed execution. Keep the delivery and diagnostic facts distinct.
        status = 'delivered'
    elif verified and (is_tracker(job) or result.get("cron_alert_delivery_mode") == "verified_matches_only"):
        reason = result.get("cron_alert_delivery_reason")
        decision = result.get("cron_alert_delivery_decision")
        status = ("match" if decision == "send" and reason == "verified_match" else
                  "no_match" if decision == "silent" and reason == "no_verified_match" else
                  # The message itself says that the check stayed undecided, so Doctor doesn't report it a second time.
                  "delivered" if decision == "send" and reason == "insufficient_evidence" else "incomplete")
    else:
        status = "succeeded" if verified else "incomplete"
    mode = result.get("cron_delivery_mode") or result.get("cron_alert_delivery_mode")
    delivery_status = result.get("cron_delivery_status")
    progress = result.get("cron_delivery_progress") or {}
    delivered = delivery_status != "silent" and (
        delivery_status in {"sent", "saved", "partial_success"}
        or result.get("cron_user_output_delivered") is True
        or result.get("cron_failure_notice_sent") is True
        or progress.get("confirmed_text") is True or progress.get("any_output_confirmed") is True
        or bool(progress.get("confirmed_artifacts"))
        or (isinstance(outcome, dict) and outcome.get("delivery_succeeded") is True))
    failure = status in {"incomplete", "delivery_failed"}
    # Keep execution and delivery grades distinct. Older incomplete rows did
    # not distinguish missing output from acknowledged partial delivery.
    run_status = (
        "incomplete_with_output" if delivered else
        "delivery_unknown" if (delivery_status == "unknown" or progress.get("status") == "unknown"
                               or result.get("cron_failure_notice_pending") is True) else
        "no_output"
    ) if failure else status
    file_issue = result.get("cron_artifact_failure_stage")
    partial_delivered = (delivered and not result.get("cron_failure_notice")
                         and isinstance(outcome, dict) and outcome.get("status") == "partially_succeeded")
    issue = (None if status in SUCCESS or status == 'delivered' else
             "delivery_failed" if status == "delivery_failed" else
             file_issue if file_issue in {"file_not_created", "file_not_verified", "file_stage_unknown"} else
             "partial_delivered" if partial_delivered else
             ("review_timeout" if presentation.get("outcome_review_timeout") is True else "review_unavailable")
             if presentation.get("outcome_review_status") == "unavailable" and presentation.get('outcome_review_role') != 'helper' else
             "model_timeout" if result.get("reason") == "cron_run_model_timeout" or result.get("model_timed_out") is True else
             "source_unverified" if status == "incomplete" and result.get("cron_unread_sites") else
             "empty_answer" if status == "incomplete" and presentation.get("empty_answer") is True else
             "source_unverified" if (result.get("cron_source_verification_required") is True
                 and result.get("cron_source_verification_satisfied") is not True
                 or status == "incomplete" and result.get("cron_alert_delivery_reason") == "insufficient_evidence") else
             "incomplete" if status == "incomplete" else None)
    unread_sites = tuple(result.get("cron_unread_sites") or ())
    if defer_if_busy:
        from functools import partial
        from nullion.cron_scheduler_state import _STATUS_WRITE_SECONDS, _checkpoint_status_write

        path = path.resolve()
        _checkpoint_status_write(path, ('tracker-outcome', run_id), partial(
            _persist_finished_check, path, scope, run_id, status, run_status, now, mode, delivered, issue,
            timeout_seconds=_STATUS_WRITE_SECONDS, settle_failure_notice=settle_failure_notice, unread_sites=unread_sites,
        ))
    else:
        _persist_finished_check(path, scope, run_id, status, run_status, now, mode, delivered, issue,
                                timeout_seconds=timeout_seconds, settle_failure_notice=settle_failure_notice,
                                unread_sites=unread_sites)


def _queue_failure_recovery(conn, scope, state, outcome, now):
    failure_keys = set(state.pop("pending_failure_notices", ()))
    if episode := state.get("failure_since"):
        # An active warning can already have a receipt from an older version.
        prefix = f"{scope}:recipient:"
        suffix = f":doctor:failure:{episode}"
        failures = conn.execute(
            """SELECT notice_key FROM cron_tracker_notices
               WHERE notice_key >= ? AND notice_key < ? AND substr(notice_key, ?) = ?""",
            (prefix, f"{scope}:recipient;", -len(suffix), suffix),
        )
        failure_keys.update(row["notice_key"] for row in failures)
    # Each told run of a daily job has a key of its own. The job works again only once, after the last one that arrived.
    last = {}
    for failure_key in sorted(failure_keys, key=lambda key: (bool(_notice_receipt(conn, key).get("sent_at")), key)):
        last[failure_key.partition(":doctor:failure:")[0]] = failure_key
    for failure_key in last.values():
        recovery_key = failure_key.replace(":doctor:failure:", ":doctor:recovery:", 1)
        conn.execute("INSERT OR IGNORE INTO cron_tracker_notices VALUES (?,?)", (recovery_key, json.dumps({
            "failure_notice_key": failure_key,
            "recovery_outcome": outcome,
            "completed_at": now.isoformat(),
        })))


def _persist_finished_check(path, scope, run_id, status, run_status, now, mode, delivered, issue, *,
                           timeout_seconds=5, settle_failure_notice=False, unread_sites=()):
    with _db(path, timeout_seconds=timeout_seconds) as conn:
        _write_finished_check(conn, scope, run_id, status, run_status, now, mode, delivered, issue,
                              settle_failure_notice=settle_failure_notice, unread_sites=unread_sites)


def check_waiting_for_approval(conn, job, run_id):
    return conn.execute("SELECT 1 FROM cron_tracker_runs WHERE run_id=? AND scope=? AND status=?",
                        (run_id, _scope(job), "waiting_for_approval")).fetchone() is not None


def record_approval_state(conn, job, run_id, state):
    """Commit health and the job result together in the caller's transaction."""
    scope = _scope(job)
    conn.row_factory = sqlite3.Row
    waiting = state == "waiting_for_approval"
    _write_finished_check(conn, scope, run_id, "incomplete" if state == "delivery_unknown" else state,
                          state, _utc(), None, state == "succeeded",
                          "delivery_unknown" if state == "delivery_unknown" else None, approved_send=not waiting)
    return not waiting or check_waiting_for_approval(conn, job, run_id)


def _write_finished_check(conn, scope, run_id, status, run_status, now, mode, delivered, issue, *,
                          settle_failure_notice=False, approved_send=False, unread_sites=()):
    row = conn.execute("SELECT started_at,finished_at,status FROM cron_tracker_runs WHERE run_id=? AND scope=?", (run_id, scope)).fetchone()
    if not row:
        return
    # Older workers graded queued, notice-only publications as unknown.
    # Their exact outbox receipt can settle that previous observation.
    replaceable = row["status"] == "interrupted" or (settle_failure_notice and row["status"] == "delivery_unknown")
    if approved_send:
        if row["status"] != "waiting_for_approval":
            return
    elif row["finished_at"] and not replaceable:
        return
    # Lease expiry is a provisional observation. The owning execution can
    # still return a real terminal result after a delayed checkpoint. Keep
    # that fact (including approval pauses) rather than a stale interruption.
    # The started_at guard below still protects a newer attempt's state.
    conn.execute("UPDATE cron_tracker_runs SET finished_at=?,status=? WHERE run_id=?", (now.isoformat(), run_status, run_id))
    state = _state(conn, scope)
    _initialize_output_failure_tracking(state)
    # Concurrent manual/automatic checks must not overwrite a newer attempt.
    if row["started_at"] >= str(state.get("last_attempt_at") or ""):
        state.update(last_attempt_at=row["started_at"], last_finished_at=now.isoformat(), outcome=status)
        # Legacy task policy can be resolved from a validated execution
        # contract. Preserve that typed result for Doctor/UI without editing
        # the saved job or changing the scope halfway through this run.
        if mode in {"report_each_run", "verified_matches_only"}:
            state["resolved_tracker"] = mode == "verified_matches_only"
        if status == "no_match":
            state["consecutive_no_matches"] = int(state.get("consecutive_no_matches", 0)) + 1
            state["no_match_since"] = state.get("no_match_since") or row["started_at"]
        else:
            state.update(consecutive_no_matches=0, no_match_since=None)
        state["last_delivery_succeeded"] = delivered
        state["last_issue"] = issue
        state["last_unread_sites"] = list(unread_sites)
        if status in SUCCESS:
            _queue_failure_recovery(conn, scope, state, status, now)
            state.update(last_success_at=now.isoformat(), consecutive_failures=0, failure_since=None)
        elif run_status == "no_output":
            state["consecutive_failures"] = int(state.get("consecutive_failures", 0)) + 1
            state.setdefault("failure_since", row["started_at"])
            if not state.get("failure_since"):
                state["failure_since"] = row["started_at"]
        else:
            state.update(consecutive_failures=0, failure_since=None)
            if delivered:
                state.pop("pending_failure_notices", None)
        _save(conn, scope, state)
    # Count completed runs in start order, including late completions. Keep
    # the latest 1000 per scope so sparse schedules aren't cut off at 30 days.
    history = conn.execute("SELECT status,started_at FROM cron_tracker_runs WHERE scope=? AND finished_at IS NOT NULL ORDER BY started_at DESC,run_id DESC LIMIT 1000", (scope,)).fetchall()
    for field, anchor, outcomes in (("consecutive_no_matches", "no_match_since", {"no_match"}),
                                    ("consecutive_failures", "failure_since", NO_OUTPUT_FAILURES)):
        count = 0
        since = None
        for item in history:
            if item["status"] not in outcomes:
                break
            count += 1
            since = item["started_at"]
        previous_count = int(state.get(field, 0))
        if count and previous_count and count >= previous_count and state.get(anchor):
            since = state[anchor]
        state[field] = count
        state[anchor] = since
    _save(conn,scope,state)
    conn.execute("DELETE FROM cron_tracker_runs WHERE scope=? AND finished_at IS NOT NULL AND run_id NOT IN (SELECT run_id FROM cron_tracker_runs WHERE scope=? ORDER BY started_at DESC,run_id DESC LIMIT 1000)", (scope,scope))


def _initialize_output_failure_tracking(state):
    if state.get("output_failure_tracking") is not True:
        state.update(output_failure_tracking=True, consecutive_failures=0, failure_since=None)


def _reconcile_interrupted_checks(conn: sqlite3.Connection, path: Path, job: object, now: datetime) -> None:
    scope = _scope(job)
    rows = conn.execute("""SELECT r.run_id,r.started_at,o.cron_id,o.lease_token FROM cron_tracker_runs r
        LEFT JOIN cron_tracker_owners o ON r.run_id=o.run_id
        WHERE r.scope=? AND r.finished_at IS NULL ORDER BY r.started_at""", (scope,)).fetchall()
    leases_exist = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='cron_execution_leases'").fetchone()
    state = _state(conn, scope)
    changed = False
    for row in rows:
        if row["lease_token"]:
            active = leases_exist and conn.execute(
                "SELECT 1 FROM cron_execution_leases WHERE cron_id=? AND token=? AND expires_at>?",
                (row["cron_id"], row["lease_token"], now.isoformat())).fetchone()
            from nullion.cron_scheduler_state import lease_owner_alive
            if active and lease_owner_alive(row["lease_token"]) is not False:
                continue
        elif now - _date(row["started_at"]) < MISSED_CHECK_GRACE:
            # Legacy/manual fixtures without ownership get a bounded startup grace.
            continue
        from nullion.web_cron_publication import web_cron_publication_pending
        if web_cron_publication_pending(path, run_id=row["run_id"]) is not False:
            continue
        conn.execute("UPDATE cron_tracker_runs SET status='interrupted',finished_at=? WHERE run_id=? AND finished_at IS NULL",
                     (now.isoformat(), row["run_id"]))
        changed = True
        _initialize_output_failure_tracking(state)
        if row["started_at"] >= str(state.get("last_attempt_at") or ""):
            state.update(last_attempt_at=row["started_at"], last_finished_at=now.isoformat(), outcome="interrupted",
                         last_issue="interrupted", last_delivery_succeeded=False,
                         consecutive_no_matches=0, no_match_since=None,
                         consecutive_failures=0, failure_since=None)
    if changed:
        _save(conn, scope, state)


def _statuses(conn, jobs, now):
    # A single read snapshot and three set queries regardless of scheduler size.
    scopes = {job.id: _scope(job) for job in jobs}
    values = json.dumps(list(scopes.values()))
    states, counts, running = {}, {}, {}
    if conn is not None:
        for scope, payload in conn.execute(
            "SELECT scope,payload FROM cron_tracker_state WHERE scope IN (SELECT value FROM json_each(?))",
            (values,),
        ):
            states[scope] = json.loads(payload)
        for scope, status, total in conn.execute(
            "SELECT scope,status,COUNT(*) FROM cron_tracker_runs "
            "WHERE scope IN (SELECT value FROM json_each(?)) AND finished_at>=? GROUP BY scope,status",
            (values, (now - DAY).isoformat()),
        ):
            counts.setdefault(scope, {})[status] = total
        running = dict(conn.execute(
            "SELECT scope,MAX(started_at) FROM cron_tracker_runs "
            "WHERE scope IN (SELECT value FROM json_each(?)) AND finished_at IS NULL GROUP BY scope",
            (values,),
        ))
    return {str(job.id): _status_snapshot(job, now, states.get(scope, {}), counts.get(scope, {}),
                                           running.get(scope)) for job in jobs for scope in (scopes[job.id],)}


def _status_snapshot(job, now, state, counts, running):
    if running and running <= str(state.get("last_attempt_at") or ""):
        # A newer completed check supersedes an orphan left by a prior process.
        running = None
    last_attempt = max(filter(None, (state.get("last_attempt_at"), running)), default=None)
    next_check = _date(getattr(job, "next_run", None))
    overdue = ((running and now - _date(running) >= MISSED_CHECK_GRACE)
               or (next_check and now - next_check >= MISSED_CHECK_GRACE))
    failures = int(state.get("consecutive_failures", 0)) if state.get("output_failure_tracking") is True else 0
    # Some alert jobs carry no saved policy. Their runs established it.
    alert = is_tracker(job) or state.get("resolved_tracker") is True
    failure_limit = _streak_limit(job, failure=True, alert=alert)
    if not getattr(job, "enabled", False):
        health = "paused"
    elif state.get("outcome") == "waiting_for_approval" and not running:
        health = "waiting_for_approval"
    elif running:
        # Elapsed time is not evidence that an active source check failed.
        health = "running"
    elif failures >= failure_limit:
        health = "needs_attention"
    elif overdue:
        # A due occurrence can be waiting behind another scheduled job.
        # Keep the delay observable without turning it into a failure episode.
        health = "delayed"
    else:
        health = str(state.get("outcome") or "not_checked")
    return {"is_tracker": alert, "notifications_enabled": notifications_enabled(job),
            "health_notifications_enabled": health_notifications_enabled(job),
            "doctor_streak_limit": _streak_limit(job),
            "doctor_failure_streak_limit": failure_limit,
            "each_failure_told": _each_failure_told(job, alert=alert),
            "state": health, "last_attempt_at": last_attempt, "last_finished_at": state.get("last_finished_at"),
            "last_success_at": state.get("last_success_at"),
            "next_check_at": getattr(job, "next_run", None) if getattr(job, "enabled", False) else None,
            "successful_checks_24h": sum(counts.get(s, 0) for s in SUCCESS),
            "no_match_checks_24h": counts.get("no_match", 0), "matches_24h": counts.get("match", 0),
            "incomplete_checks_24h": sum(counts.get(status, 0) for status in ("incomplete", "delivery_failed", "interrupted", "no_output",
                                                                          "incomplete_with_output", "delivery_unknown")),
            "consecutive_failures": failures,
            "consecutive_no_matches": int(state.get("consecutive_no_matches", 0)),
            "no_match_since": state.get("no_match_since"), "failure_since": state.get("failure_since"),
            "last_issue": state.get("last_issue"), "last_unread_sites": state.get("last_unread_sites") or [],
            "last_delivery_succeeded": state.get("last_delivery_succeeded") is True,
            "overdue": bool(overdue), "next_check_due": bool(next_check and next_check <= now),
            "last_outcome": state.get("outcome")}


def tracker_statuses(path: Path | None, jobs: Iterable[object], *, now: datetime | None = None,
                     reconcile: bool = True) -> dict[str, dict]:
    """One batched read for the requested scheduler/UI/tool surface only."""
    jobs = tuple(jobs)
    if not jobs or path is None:
        return {}
    current = _utc(now)
    if reconcile:
        with _db(path) as conn:
            for job in jobs:
                _reconcile_interrupted_checks(conn, path, job, current)
            return _statuses(conn, jobs, current)
    # A list operation cannot create a database, take the writer lock, or
    # silently reconcile other workers' runs.
    if not Path(path).is_file():
        return _statuses(None, jobs, current)
    with sqlite_connection(Path(path).resolve().as_uri() + "?mode=ro", uri=True) as conn:
        conn.execute("BEGIN")
        tables = conn.execute("SELECT count(*) FROM sqlite_master WHERE type='table' "
                              "AND name IN ('cron_tracker_state','cron_tracker_runs')").fetchone()[0]
        return _statuses(conn if tables == 2 else None, jobs, current)


def _label(value: object) -> str:
    label = " ".join(str(value or "Tracker").split())[:120]
    label = "".join(c for c in label if unicodedata.category(c) not in {"Cc", "Cf"})
    # Render punctuation as data even in transports with inline directive syntax.
    label = label.replace(":", "：")
    # The shared presentation layer owns Markdown escaping. Re-escaping here
    # introduces visible backslashes after multiple platform preparation passes.
    return label


def _time(value: object, job: object) -> str:
    dt = _date(value)
    if dt is None:
        return "Not yet"
    from nullion.preferences import format_user_datetime
    return format_user_datetime(dt)


def _notice_receipt(conn: sqlite3.Connection, key: str) -> dict:
    row = conn.execute("SELECT payload FROM cron_tracker_notices WHERE notice_key=?", (key,)).fetchone()
    return json.loads(row[0]) if row else {}


def _last_notified(receipt: dict) -> datetime | None:
    """When a notice was last delivered, or may have been."""
    return max(filter(None, (_date(receipt.get("sent_at")), _date(receipt.get("attempted_at")))), default=None)


def claim_changed_note(path: Path, job_id: str, note: str, now: datetime) -> bool:
    """A job that has nothing else to say repeats the same note at most once a day."""
    key, digest = f"changed-note:{job_id}", hashlib.sha256(note.encode()).hexdigest()
    with _db(path) as conn:
        last = _notice_receipt(conn, key)
        said_at = _date(last.get("said_at"))
        if last.get("note") == digest and said_at and now - said_at < timedelta(days=1):
            return False
        conn.execute("INSERT INTO cron_tracker_notices VALUES (?,?) ON CONFLICT(notice_key) DO UPDATE SET payload=excluded.payload",
                     (key, json.dumps({"note": digest, "said_at": now.isoformat()})))
    return True


def _claim(conn: sqlite3.Connection, key: str, now: datetime, *, repeat: bool = False) -> bool:
    payload = _notice_receipt(conn, key)
    if payload.get("sent_at") or payload.get("delivery_status") == "unknown":
        last = _last_notified(payload)
        if not repeat or last is None or now - last < FAILURE_REMINDER:
            return False
    if (_date(payload.get("retry_at")) or now) > now:
        return False
    payload["retry_at"] = (now + timedelta(minutes=5)).isoformat()
    payload.setdefault("first_tried_at", now.isoformat())
    conn.execute("INSERT INTO cron_tracker_notices VALUES (?,?) ON CONFLICT(notice_key) DO UPDATE SET payload=excluded.payload", (key, json.dumps(payload)))
    return True


# A run started by hand that is still without its end after this time was cut off.
_BY_HAND_LIMIT = timedelta(hours=2)


def run_started_by_hand(path: Path, job: object) -> Callable[[bool], None]:
    """Whoever starts a job by hand sees its end, so that run needs no notice. Returns what to call at the end: was it shown?"""
    key = f"{_scope(job)}:by-hand"

    def note(**payload):
        with _db(path) as conn:
            conn.execute("INSERT INTO cron_tracker_notices VALUES (?,?) ON CONFLICT(notice_key) DO UPDATE SET payload=excluded.payload",
                         (key, json.dumps(payload)))

    note(running_since=_utc().isoformat())
    return lambda shown: note(**({"sent_at": _utc().isoformat()} if shown else {}))


def _run_already_told(conn, scope, route, notice_prefix, status, now):
    """Whether someone was told about the latest failed run in another way, or is about to be."""
    by_hand = _notice_receipt(conn, f"{scope}:by-hand")
    if (since := _date(by_hand.get("running_since"))) and now - since < _BY_HAND_LIMIT:
        return True
    finished = _date(status["last_finished_at"])
    if finished is None:
        return False
    if (_last_notified(by_hand) or finished) > finished or _notified_since(conn, notice_prefix, finished):
        return True
    # It was called interrupted, and then its worker did come back with a failure.
    run = conn.execute("SELECT run_id FROM cron_tracker_runs WHERE scope=? AND started_at=? ORDER BY finished_at DESC LIMIT 1",
                       (scope, status["last_attempt_at"])).fetchone()
    return run is not None and _last_notified(
        _notice_receipt(conn, f"{scope}:{_route_scope(route)}:interrupted:{run['run_id']}")) is not None


def _notified_since(conn, notice_prefix, since):
    prefix = f"{notice_prefix}:failure:"
    return conn.execute(
        """SELECT 1 FROM cron_tracker_notices WHERE notice_key >= ? AND notice_key < ?
           AND max(coalesce(json_extract(payload, '$.sent_at'), ''),
                   coalesce(json_extract(payload, '$.attempted_at'), '')) > ? LIMIT 1""",
        (prefix, f"{notice_prefix}:failure;", since.isoformat()),
    ).fetchone() is not None


def _failure_notice_lost(path, job, notice, destination, now) -> bool:
    """Whether a job's failure notice has no chat, is not known to have arrived, or keeps failing.

    A connection error is not a loss: the notice is sent again every five minutes. Telegram
    stays out of the last case, because Doctor itself could not get through there either.
    """
    channel, target = destination
    if not channel or not target:
        return True
    key = f"{_scope(job)}:{_route_scope((str(job.workspace_id), channel, target))}:doctor:failure:{notice.episode}"
    with _db(path, write=False) as conn:
        receipt = _notice_receipt(conn, key)
    if receipt.get("sent_at"):
        return False
    first = _date(receipt.get("first_tried_at"))
    return (receipt.get("delivery_status") == "unknown"
            or channel != "telegram" and first is not None and now - first >= timedelta(hours=1))


def _claim_recovery(conn, notice_prefix, now):
    updates = conn.execute(
        """SELECT recovery.notice_key
           FROM cron_tracker_notices AS recovery
           JOIN cron_tracker_notices AS failure
             ON failure.notice_key = json_extract(recovery.payload, '$.failure_notice_key')
           WHERE recovery.notice_key >= ? AND recovery.notice_key < ?
             AND json_extract(failure.payload, '$.sent_at') IS NOT NULL
           ORDER BY recovery.notice_key""",
        (f"{notice_prefix}:recovery:", f"{notice_prefix}:recovery;"),
    ).fetchall()
    return next((row["notice_key"] for row in updates if _claim(conn, row["notice_key"], now)), None)


def dispatch_tracker_updates(path: Path | None, jobs: Iterable[object], *,
                             resolve_route: Callable[[object], tuple[str, str]],
                             send: Callable[[object, str, str, str, str, str], bool],
                             current_jobs: Callable[[], Iterable[object]] | None = None,
                             now: datetime | None = None,
                             observe: Callable | None = None) -> int:
    """Deliver streak notices and close notified failures after a verified check.

    Failed deliveries retry after five minutes. Claims prevent concurrent sends;
    an interrupted remote send can be retried because platforms offer no shared
    exactly-once receipt.
    """
    from nullion.crons import cron_display_fields
    from nullion.doctor_crons import FAILURE_STREAK_LIMIT, cron_notice, cron_recovery_notice, scheduled_check_summary
    from nullion.web_cron_publication import web_cron_publication_pending

    def notice_for(job, status):
        return cron_notice(job, status, label=_label(job.name),
            schedule=cron_display_fields(job)["schedule_description"],
            last_success=_time(status["last_success_at"], job), next_check=_time(status["next_check_at"], job))

    now = _utc(now)
    started = monotonic()
    all_jobs = tuple(jobs)
    if path is None:
        return 0
    inactive = tuple(j for j in all_jobs if not getattr(j,"enabled",False) or not notifications_enabled(j))
    observations = list(inactive)

    def observe_current_jobs():
        if observe is None or not observations:
            return
        observed_ids = {job.id for job in observations}
        current = tuple(job for job in (current_jobs() if current_jobs is not None else observations)
                        if job.id in observed_ids)
        facts = tracker_statuses(path, current, now=now + timedelta(seconds=monotonic() - started),
                                 reconcile=False)
        for job in current:
            status = facts[job.id]
            notice = notice_for(job, status) if notifications_enabled(job) else None
            if notice is not None and notice.kind == "failure":
                status["failure_notice_lost"] = _failure_notice_lost(path, job, notice, resolve_route(job), now)
            observe(job, status, notice, _scope(job))

    jobs = tuple(j for j in all_jobs if getattr(j,"enabled",False) and notifications_enabled(j))
    if not jobs:
        observe_current_jobs()
        return 0
    groups = defaultdict(list)
    for job in jobs:
        channel, target = resolve_route(job)
        if channel and target:
            groups[(str(job.workspace_id), channel, target)].append(job)
        else:
            # Nobody can be told in a chat, so Doctor has to know.
            observations.append(job)
    pending = []
    with _db(path) as conn:
        for route, group in groups.items():
            for job in group:
                _reconcile_interrupted_checks(conn, path, job, now)
            statuses = _statuses(conn, group, now)
            for job in group:
                status = statuses[job.id]
                scope = _scope(job)
                notice = notice_for(job, status)
                observations.append(job)
                notice_prefix = f"{scope}:{_route_scope(route)}:doctor"
                if status["last_outcome"] in SUCCESS and health_notifications_enabled(job):
                    recovery_key = _claim_recovery(conn, notice_prefix, now)
                    if recovery_key:
                        pending.append((recovery_key, "recovery", None, job, route))
                        continue
                interrupted = None
                if status["last_outcome"] == "interrupted" and status["state"] != "running":
                    interrupted = conn.execute(
                        """SELECT r.run_id,r.started_at FROM cron_tracker_runs r
                        JOIN cron_tracker_owners o ON o.run_id=r.run_id
                        WHERE r.scope=? AND r.status='interrupted' AND r.started_at=? AND r.finished_at>=?
                        ORDER BY r.finished_at DESC LIMIT 1""",
                        (scope, status["last_attempt_at"], (now - DAY).isoformat()),
                    ).fetchone()
                if interrupted is not None:
                    key = f"{scope}:{_route_scope(route)}:interrupted:{interrupted['run_id']}"
                    if _claim(conn, key, now):
                        pending.append((key, "interrupted", interrupted, job, route))
                elif notice and health_notifications_enabled(job):
                    key = f"{notice_prefix}:{notice.kind}:{notice.episode}"
                    failure = notice.kind == "failure"
                    early = (failure and not status["each_failure_told"]
                             and status["consecutive_failures"] < (_own_streak_limit(job) or FAILURE_STREAK_LIMIT))
                    # A job that often switches between failing and working gets one early notice a day.
                    if early and _notified_since(conn, notice_prefix, now - DAY):
                        continue
                    if failure and _run_already_told(conn, scope, route, notice_prefix, status, now):
                        continue
                    # A reminder follows a check that failed again, not the passing of time alone.
                    checked = _date(status["last_attempt_at"])
                    repeat = failure and status["is_tracker"] and checked is not None and now - checked < DAY
                    if _claim(conn, key, now, repeat=repeat):
                        if notice.kind == "failure":
                            state = _state(conn, scope)
                            active = state.setdefault("pending_failure_notices", [])
                            if key not in active:
                                active.append(key)
                                _save(conn, scope, state)
                        pending.append((key, notice.kind, notice.episode, job, route))
    sent = 0
    for key, kind, episode, job, route in pending:
        if current_jobs is not None:
            current = tuple(j for j in current_jobs() if getattr(j, "enabled", False) and notifications_enabled(j)
                            and (str(j.workspace_id), *resolve_route(j)) == route)
            latest_job = next((j for j in current if _scope(j) == _scope(job)), None)
            if latest_job is None:
                continue
            job = latest_job
        if not health_notifications_enabled(job):
            continue
        send_now = now + timedelta(seconds=monotonic() - started)
        with _db(path,write=False) as conn:
            latest = _statuses(conn, (job,), send_now)[str(job.id)]
            receipt = _notice_receipt(conn, key)
            recovery = receipt if kind == "recovery" else None
        if kind == "recovery":
            if latest["last_outcome"] not in SUCCESS:
                continue
            text = cron_recovery_notice(label=_label(job.name), outcome=recovery["recovery_outcome"],
                completed_at=_time(recovery["completed_at"], job))
        elif kind == "interrupted":
            if (latest["last_attempt_at"] != episode["started_at"] or latest["last_outcome"] != "interrupted"
                    or latest["state"] == "running"
                    or web_cron_publication_pending(path, run_id=episode["run_id"]) is not False):
                continue
            from nullion.chat_text import UserMessage, render_user_message

            text = render_user_message(UserMessage(
                kind="error",
                title=f"Scheduled task interrupted: {_label(job.name)}",
                summary="The worker stopped or lost its execution lease before a final result was recorded. "
                        "No completed report could be confirmed for this run.",
                footer="Actions completed before the interruption may still apply. "
                       "Ask me to run this task again when you are ready. "
                       + scheduled_check_summary(latest, _time(latest["next_check_at"], job)),
            ))
        else:
            notice = notice_for(job, latest)
            if notice is None or notice.kind != kind or notice.episode != episode:
                continue
            text = notice.message
        try:
            # A weekly reminder is a message of its own, a retry is not.
            previous = _last_notified(receipt)
            notice_id = "doctor-cron-" + hashlib.sha256(
                (key + (previous.isoformat() if previous else "")).encode()).hexdigest()
            delivered = send(job, route[1], route[2], text, kind, notice_id) is True
        except UnconfirmedDelivery as exc:
            # An unclear reminder doesn't undo the notice that did arrive before it.
            earlier = {"sent_at": receipt["sent_at"]} if receipt.get("sent_at") else {}
            with _db(path) as conn:
                conn.execute("UPDATE cron_tracker_notices SET payload=? WHERE notice_key=?",
                    (json.dumps({**earlier, "delivery_status": "unknown", "attempted_at": now.isoformat(),
                        "delivery_progress": exc.progress()}), key))
            log.warning("Tracker status acknowledgement is unknown; not replaying")
            continue
        except Exception:
            log.warning("Tracker status delivery failed", exc_info=True)
            delivered = False
        if delivered:
            with _db(path) as conn:
                conn.execute("UPDATE cron_tracker_notices SET payload=? WHERE notice_key=?",
                    (json.dumps({"sent_at": send_now.isoformat()}), key))
            sent += 1
    observe_current_jobs()
    return sent
