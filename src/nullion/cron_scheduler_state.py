"""Transactional scheduled-run claims, leases and runtime capacity settings."""
from __future__ import annotations

from nullion.sqlite_connections import is_storage_busy, sqlite_connection
from tenacity import Retrying, retry_if_exception, stop_before_delay, wait_random_exponential
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from copy import copy
from datetime import datetime,timedelta,timezone
from functools import partial
import hashlib
from pathlib import Path
import json
import logging
import os
import sqlite3
import threading
import time
from typing import Callable
import uuid

logger = logging.getLogger(__name__)
_local=threading.local()
LEASE_SECONDS=120
_UNCLAIMED_READ_SECONDS = 2
_STATUS_WRITE_SECONDS = .1
# After an approved action, the caller waits this long for a busy database. A result that waits only
# in memory is lost if Nullion stops, and the job would still say that it needs an approval.
_APPROVED_RESULT_SECONDS = 2
_status_write_lock = threading.Lock()
_pending_status_writes: dict[Path, dict[tuple[object, ...], Callable[[], None]]] = {}


def execution_result_label(result, *, failed_to_run=False):
    """One stored outcome policy for scheduled, manual and resumed executions."""
    if failed_to_run:
        return 'error: manual run failed'
    if not isinstance(result, dict):
        return 'ok'
    if result.get('suspended_for_approval'):
        return 'waiting_for_approval'
    if result.get('cron_run_cancelled'):
        return 'cancelled'
    outcome = result.get('execution_outcome') or {}
    if not isinstance(outcome, dict):
        return 'error: invalid execution outcome'
    failures = any(result.get(key) for key in ('cron_run_failed', 'cron_report_failed', 'cron_delivery_failed'))
    if outcome.get('status') == 'partially_succeeded' and not failures:
        return 'partial_success'
    if failures or outcome.get('execution_succeeded') is False:
        return 'error: ' + str(result.get('reason') or 'scheduled task incomplete')
    if result.get('reached_iteration_limit') and outcome.get('execution_succeeded') is not True:
        return 'error: cron_run_reached_iteration_limit'
    if result.get('cron_delivery_partial_success'):
        return 'partial_success'
    return 'ok'

def validate_limit(value):
    if type(value) is not int or not 1 <= value <= 32:
        raise ValueError('max_parallel_jobs must be an integer from 1 to 32')
    return value

@contextmanager
def connection(path, *, timeout_seconds=None):
    from nullion.runtime_persistence import runtime_store_replacement_lock
    Path(path).parent.mkdir(parents=True,exist_ok=True)
    deadline = time.monotonic() + timeout_seconds if timeout_seconds is not None else None
    # The SQLite transaction serializes scheduler state. The file lock only
    # needs to keep recovery from replacing the database during that write.
    with runtime_store_replacement_lock(path, timeout_seconds=timeout_seconds):
        remaining = 10 if deadline is None else max(0.0, deadline - time.monotonic())
        with sqlite_connection(str(path), timeout=remaining) as conn:
            conn.execute('CREATE TABLE IF NOT EXISTS cron_execution_leases (cron_id TEXT PRIMARY KEY, token TEXT NOT NULL, expires_at TEXT NOT NULL)')
            conn.execute('CREATE TABLE IF NOT EXISTS cron_scheduler_settings (key TEXT PRIMARY KEY, payload TEXT NOT NULL)')
            conn.commit()
            conn.execute('BEGIN IMMEDIATE')
            yield conn

def now():return datetime.now(timezone.utc)
def expiry():return (now()+timedelta(seconds=LEASE_SECONDS)).isoformat()

def lease_owner_alive(token):
    """Legacy tokens have unknown ownership and keep their expiry grace."""
    parts = str(token).split(':')
    if len(parts) != 3 or parts[0] not in {'scheduler', 'manual'} or not parts[1].isdecimal():
        return None
    pid = int(parts[1])
    if pid <= 0:
        return None
    if os.name != 'posix':
        # signal 0 is not a portable liveness probe (notably on Windows).
        # Unknown ownership keeps the existing bounded lease-expiry grace.
        return None
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True

def _prune_execution_leases(conn, path, stamp):
    from nullion.crons import _CRON_COLLECTION, _payload_is_deleted
    from nullion.web_cron_publication import web_cron_publication_pending

    reclaimed = set()
    has_jobs = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='reminders_crons'"
    ).fetchone()
    for job_id, token, expires_at in conn.execute('SELECT cron_id,token,expires_at FROM cron_execution_leases').fetchall():
        if expires_at > stamp and lease_owner_alive(token) is not False:
            continue
        data = None
        pending = False
        if has_jobs:
            row = conn.execute('SELECT payload FROM reminders_crons WHERE collection=? AND item_key=?',
                               (_CRON_COLLECTION, job_id)).fetchone()
            if row and not _payload_is_deleted(row[0]):
                data = json.loads(row[0])
                if data.get('last_result') == 'running' and data.get('last_run'):
                    pending = web_cron_publication_pending(path, job_id=job_id, run_stamp=data['last_run'])
                    if pending is None:
                        # Leave the stale lease for the next reclaim attempt.
                        continue
        conn.execute('DELETE FROM cron_execution_leases WHERE cron_id=? AND token=?', (job_id, token))
        reclaimed.add(job_id)
        if data is not None and data.get('last_result') == 'running' and not pending:
            data['last_result'] = 'error: execution_interrupted'
            conn.execute('UPDATE reminders_crons SET payload=?,updated_at=? WHERE collection=? AND item_key=?',
                         (json.dumps(data), stamp, _CRON_COLLECTION, job_id))
    return reclaimed


def reclaim_stale_execution_leases(path):
    with connection(path) as conn:
        return _prune_execution_leases(conn, path, now().isoformat())

def read_limit(path,default=None):
    if default is None:
        try:default=validate_limit(int(os.environ.get('NULLION_CRON_MAX_PARALLEL_JOBS','4')))
        except ValueError:default=4
    try:
        with sqlite_connection(Path(path).resolve().as_uri()+"?mode=ro",uri=True,timeout=10) as conn:
            row=conn.execute("SELECT payload FROM cron_scheduler_settings WHERE key='max_parallel_jobs'").fetchone()
        return validate_limit(json.loads(row[0])) if row else default
    except sqlite3.OperationalError:
        return default


def write_limit(path,value):
    value=validate_limit(value)
    with connection(path) as conn:
        conn.execute("INSERT OR REPLACE INTO cron_scheduler_settings VALUES ('max_parallel_jobs',?)",(json.dumps(value),))
    return value

def _waiting_to_publish_web_match(path, job):
    from nullion.cron_delivery import _cron_alert_delivery_mode
    from nullion.web_cron_publication import web_cron_publication_pending

    if job.delivery_channel not in {"", "web"} or _cron_alert_delivery_mode(job) != "verified_matches_only":
        return False
    return web_cron_publication_pending(path, job_id=job.id, matches_only=True) is not False


# An update holds this row in the lease table while it replaces the code, so that no job starts on half old and half new code.
UPDATE_HOLD = 'nullion:update'
# An update can take this long. After a finished one, the restart gets the shorter time.
_UPDATE_SECONDS, _RESTART_SECONDS = 1800, 120


def _update_holds(conn):
    return conn.execute('SELECT 1 FROM cron_execution_leases WHERE cron_id=?', (UPDATE_HOLD,)).fetchone() is not None


def begin_update(path):
    """Let no further job start. False if an update in another process has the hold already."""
    token = f'manual:{os.getpid()}:{uuid.uuid4().hex}'
    with connection(path) as conn:
        _prune_execution_leases(conn, path, now().isoformat())
        until = (now() + timedelta(seconds=_UPDATE_SECONDS)).isoformat()
        taken = conn.execute('INSERT OR IGNORE INTO cron_execution_leases VALUES (?,?,?)', (UPDATE_HOLD, token, until)).rowcount
    return taken == 1


def end_update(path, *, restart_follows):
    """Let jobs start again after the update of this process. If a restart follows, the hold ends with this process, or
    after a short time if the restart never comes."""
    until = now() + timedelta(seconds=_RESTART_SECONDS if restart_follows else 0)
    with connection(path) as conn:
        conn.execute('UPDATE cron_execution_leases SET expires_at=? WHERE cron_id=? AND token LIKE ?',
                     (until.isoformat(), UPDATE_HOLD, f'manual:{os.getpid()}:%'))


def take_over_update(path):
    """Continue the hold of the update that started this process, or begin one."""
    token = f'manual:{os.getpid()}:{uuid.uuid4().hex}'
    with connection(path) as conn:
        conn.execute('INSERT INTO cron_execution_leases VALUES (?,?,?) ON CONFLICT(cron_id) DO UPDATE SET '
                     'token=excluded.token, expires_at=excluded.expires_at',
                     (UPDATE_HOLD, token, (now() + timedelta(seconds=_UPDATE_SECONDS)).isoformat()))


def update_running(path):
    return UPDATE_HOLD in leases(path)


def running_jobs(path):
    return [job_id for job_id in leases(path) if job_id != UPDATE_HOLD]


def claim_scheduled(path,job,limit):
    from nullion.crons import CronJob,_CRON_COLLECTION,_compute_job_next_run,_payload_is_deleted
    with connection(path) as conn:
        stamp=now().isoformat()
        _prune_execution_leases(conn, path, stamp)
        if _update_holds(conn):return None
        if conn.execute('SELECT 1 FROM cron_execution_leases WHERE cron_id=?',(job.id,)).fetchone():return None
        if _waiting_to_publish_web_match(path, job):
            return None
        setting=conn.execute("SELECT payload FROM cron_scheduler_settings WHERE key='max_parallel_jobs'").fetchone()
        if setting:limit=validate_limit(json.loads(setting[0]))
        running=conn.execute("SELECT COUNT(*) FROM cron_execution_leases WHERE token LIKE 'scheduler:%'").fetchone()[0]
        if running>=limit:return None
        row=conn.execute('SELECT payload FROM reminders_crons WHERE collection=? AND item_key=?',(_CRON_COLLECTION,job.id)).fetchone()
        if not row or _payload_is_deleted(row[0]):return None
        data=json.loads(row[0]);current=CronJob.from_dict(data)
        if not current.enabled or current.next_run!=job.next_run or not current.next_run_dt() or current.next_run_dt()>now():return None
        token='scheduler:'+str(os.getpid())+':'+uuid.uuid4().hex
        conn.execute('INSERT INTO cron_execution_leases VALUES (?,?,?)',(job.id,token,expiry()))
        current.last_run=stamp;current.next_run=_compute_job_next_run(current,after=now())
        current.last_result = 'running'
        data.update(last_run=current.last_run, next_run=current.next_run, last_result=current.last_result)
        conn.execute('UPDATE reminders_crons SET payload=?,updated_at=? WHERE collection=? AND item_key=?',(json.dumps(data),stamp,_CRON_COLLECTION,job.id))
        return current,token

def release(path,job_id,token,*,timeout_seconds=None):
    with connection(path, timeout_seconds=timeout_seconds) as conn:
        conn.execute('DELETE FROM cron_execution_leases WHERE cron_id=? AND token=?',(job_id,token))

def renew(path, job_id, token, *, timeout_seconds=None):
    with connection(path, timeout_seconds=timeout_seconds) as conn:
        return conn.execute('UPDATE cron_execution_leases SET expires_at=? '
                            'WHERE cron_id=? AND token=? AND expires_at>?',
                            (expiry(), job_id, token, now().isoformat())).rowcount == 1

def leases(path):
    try:
        with sqlite_connection(Path(path).resolve().as_uri()+"?mode=ro",uri=True,timeout=10) as conn:
            return {row[0]:row[1] for row in conn.execute('SELECT cron_id,token FROM cron_execution_leases WHERE expires_at>?',(now().isoformat(),)) if lease_owner_alive(row[1]) is not False}
    except sqlite3.OperationalError:
        return {}


def load_jobs(path):
    from nullion.crons import CronJob,_CRON_COLLECTION,_payload_is_deleted
    try:
        with sqlite_connection(Path(path).resolve().as_uri()+"?mode=ro",uri=True,timeout=10) as conn:
            rows=conn.execute('SELECT payload FROM reminders_crons WHERE collection=?',(_CRON_COLLECTION,)).fetchall()
        return [CronJob.from_dict(json.loads(row[0])) for row in rows if not _payload_is_deleted(row[0])]
    except sqlite3.OperationalError:
        return []


def load_job(path, job_id):
    from nullion.crons import CronJob, _CRON_COLLECTION, _payload_is_deleted
    with sqlite_connection(Path(path).resolve().as_uri() + "?mode=ro", uri=True, timeout=0.1) as conn:
        row = conn.execute("SELECT payload FROM reminders_crons WHERE collection=? AND item_key=?",
                           (_CRON_COLLECTION, job_id)).fetchone()
    return CronJob.from_dict(json.loads(row[0])) if row and not _payload_is_deleted(row[0]) else None


def update_schedule_fields(path,job,**fields):
    from nullion.crons import _CRON_COLLECTION,_payload_is_deleted
    with connection(path) as conn:
        row=conn.execute('SELECT payload FROM reminders_crons WHERE collection=? AND item_key=?',(_CRON_COLLECTION,job.id)).fetchone()
        if not row or _payload_is_deleted(row[0]):return
        data=json.loads(row[0])
        if data.get('next_run')!=job.next_run or not data.get('enabled'):return
        data.update(fields)
        conn.execute('UPDATE reminders_crons SET payload=?,updated_at=? WHERE collection=? AND item_key=?',(json.dumps(data),now().isoformat(),_CRON_COLLECTION,job.id))


def begin_manual_run(path, job):
    """Bind a manual run to one current job revision without replacing its settings."""
    from nullion.crons import _CRON_COLLECTION, _payload_is_deleted
    with connection(path) as conn:
        row = conn.execute('SELECT payload FROM reminders_crons WHERE collection=? AND item_key=?',
                           (_CRON_COLLECTION, job.id)).fetchone()
        if not row or _payload_is_deleted(row[0]):
            return None
        data = json.loads(row[0])
        reclaimed = _prune_execution_leases(conn, path, now().isoformat())
        if _update_holds(conn):
            return None
        if _waiting_to_publish_web_match(path, job):
            return None
        if conn.execute('SELECT 1 FROM cron_execution_leases WHERE cron_id=? AND expires_at>?',
                        (job.id, now().isoformat())).fetchone():
            return None
        if job.id not in reclaimed and data.get('last_result') == 'running' and data.get('last_run'):
            try:
                if (now() - datetime.fromisoformat(data['last_run'])).total_seconds() < LEASE_SECONDS:
                    return None
            except (ValueError, TypeError):
                return None
        if any(data.get(key) != getattr(job, key) for key in
               ('last_run', *EXECUTION_FIELDS)):
            return None
        stamp = now().isoformat()
        data.update(last_run=stamp, last_result='running')
        conn.execute('UPDATE reminders_crons SET payload=?,updated_at=? WHERE collection=? AND item_key=?',
                     (json.dumps(data), stamp, _CRON_COLLECTION, job.id))
    return stamp


# A schedule edit can keep the current result. Changing the work or its
# delivery owner invalidates both the running marker and the old writer.
EXECUTION_FIELDS = ("task", "workspace_id", "delivery_channel", "delivery_target")


def save_result(path,job,result,*,timeout_seconds=None):
    from nullion.crons import _CRON_COLLECTION,_payload_is_deleted
    with connection(path, timeout_seconds=timeout_seconds) as conn:
        row=conn.execute('SELECT payload FROM reminders_crons WHERE collection=? AND item_key=?',(_CRON_COLLECTION,job.id)).fetchone()
        if not row or _payload_is_deleted(row[0]):return
        data=json.loads(row[0])
        if data.get('last_run')!=job.last_run or any(data.get(k)!=getattr(job,k) for k in EXECUTION_FIELDS):return
        if result == 'waiting_for_approval' and data.get('last_result') not in {None, 'running'}:
            # Notification can complete the exact run before the scheduler unwinds.
            return
        data['last_result']=result
        conn.execute('UPDATE reminders_crons SET payload=?,updated_at=? WHERE collection=? AND item_key=?',(json.dumps(data),now().isoformat(),_CRON_COLLECTION,job.id))


def _bound_job(conn, job_id, binding):
    from nullion.crons import CronJob, _CRON_COLLECTION, _payload_is_deleted
    from nullion.scheduled_budget import job_binding

    row = conn.execute("SELECT payload FROM reminders_crons WHERE collection=? AND item_key=?",
                       (_CRON_COLLECTION, job_id)).fetchone()
    if row and not _payload_is_deleted(row[0]):
        data = json.loads(row[0])
        if isinstance(data, dict) and data.get("id") == job_id and data.get("last_run"):
            job = CronJob.from_dict(data)
            if job_binding(job) == binding:
                return job, data
    return None


def _record_bound_outcome(conn, job_id, data, outcome):
    from nullion.crons import _CRON_COLLECTION

    data["last_result"] = outcome
    conn.execute("UPDATE reminders_crons SET payload=?, updated_at=? WHERE collection=? AND item_key=?",
                 (json.dumps(data), now().isoformat(), _CRON_COLLECTION, job_id))


def pause_scheduled_run(path, job, run_id):
    """Make the exact check and job resumable before notifying any surface."""
    from nullion.scheduled_budget import job_binding
    from nullion.tracker_status import record_approval_state

    with connection(path) as conn:
        match = _bound_job(conn, job.id, job_binding(job))
        if match is None:
            return False
        current, data = match
        if not record_approval_state(conn, current, run_id, "waiting_for_approval"):
            return False
        _record_bound_outcome(conn, current.id, data, "waiting_for_approval")
        return True


def pending_approved_run(conn, job_id, binding, run_id):
    from nullion.tracker_status import check_waiting_for_approval

    match = _bound_job(conn, job_id, binding)
    if (match is not None and match[1].get("last_result") == "waiting_for_approval"
            and (not run_id or check_waiting_for_approval(conn, match[0], run_id))):
        return match
    return None


def checkpoint_approved_run(path, job_id, binding, *, run_id=None, succeeded=True, report_missing=False,
                            failure_reason=None):
    """Finish only this paused execution, including an unconfirmed send."""
    from nullion.tracker_status import record_approval_state

    path = Path(path).resolve()

    def write(timeout_seconds=_STATUS_WRITE_SECONDS):
        with connection(path, timeout_seconds=timeout_seconds) as conn:
            match = pending_approved_run(conn, job_id, binding, run_id)
            if match is None:
                return
            job, data = match
            if run_id:
                record_approval_state(conn, job, run_id, "succeeded" if succeeded else "delivery_unknown")
            reason = failure_reason or (
                "email sent, chat report unconfirmed" if report_missing else "approved send unconfirmed")
            _record_bound_outcome(conn, job_id, data, "ok" if succeeded else f"error: {reason}")

    deadline = time.monotonic() + _APPROVED_RESULT_SECONDS
    # An earlier status of this job can still be queued. It goes first, or it would replace this result.
    while path in _pending_status_writes and time.monotonic() < deadline:
        time.sleep(.02)
    if path in _pending_status_writes or not _try_status_write(
            partial(write, max(_STATUS_WRITE_SECONDS, deadline - time.monotonic()))):
        _checkpoint_status_write(path, ("approved", job_id, binding, run_id), write)


def _try_status_write(write):
    try:
        write()
    except sqlite3.OperationalError as error:
        code = getattr(error, 'sqlite_errorcode', None)
        if type(code) is int and (code & 255) in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
            return False
        logger.warning('Could not persist scheduled-run bookkeeping', exc_info=True)
    except Exception:
        logger.warning('Could not persist scheduled-run bookkeeping', exc_info=True)
    return True


def _drain_status_writes(path):
    delay = .05
    while True:
        with _status_write_lock:
            writes = _pending_status_writes[path]
            if not writes:
                del _pending_status_writes[path]
                return
            _pending_status_writes[path] = {}
        busy = {identity: write for identity, write in writes.items() if not _try_status_write(write)}
        if busy:
            with _status_write_lock:
                _pending_status_writes[path] = {**busy, **_pending_status_writes[path]}
            time.sleep(delay)
            delay = min(delay * 2, 1.0)
        else:
            delay = .05


def _checkpoint_status_write(path, identity, write):
    with _status_write_lock:
        if path in _pending_status_writes:
            _pending_status_writes[path][identity] = write
            return
    if _try_status_write(write):
        return
    with _status_write_lock:
        if path in _pending_status_writes:
            _pending_status_writes[path].setdefault(identity, write)
            return
        _pending_status_writes[path] = {identity: write}
        try:
            threading.Thread(target=_drain_status_writes, args=(path,), daemon=True,
                             name='cron-status-write').start()
        except RuntimeError:
            del _pending_status_writes[path]
            logger.warning('Could not defer scheduled-run bookkeeping', exc_info=True)


def checkpoint_run_outcome(path, job, outcome):
    """Save the outcome of this run without treating write contention as a delivery failure."""
    path = Path(path).resolve()
    run = copy(job)
    _checkpoint_status_write(path, ('outcome', run.id, run.last_run),
                             partial(save_result, path, run, outcome, timeout_seconds=_STATUS_WRITE_SECONDS))


_BROWSER_ACTION_REVISION_FIELDS = (
    *EXECUTION_FIELDS, "creator_user_id",
    "artifact_delivery_options",
)


def _browser_action_job(conn, job):
    from nullion.crons import CronJob, _CRON_COLLECTION, _payload_is_deleted

    row = conn.execute('SELECT payload FROM reminders_crons WHERE collection=? AND item_key=?',
                       (_CRON_COLLECTION, job.id)).fetchone()
    if not row or _payload_is_deleted(row[0]):
        return None
    data = json.loads(row[0])
    current = CronJob.from_dict(data)
    if any(getattr(current, field) != getattr(job, field) for field in _BROWSER_ACTION_REVISION_FIELDS):
        return None
    return data


def _browser_action_key(job):
    from nullion.scheduled_browser_action import OPTION

    revision = [job.workspace_id, job.creator_user_id, job.artifact_delivery_options[OPTION]]
    digest = hashlib.sha256(json.dumps(revision, sort_keys=True).encode()).hexdigest()
    return f"browser-action:{job.id}", digest


def begin_saved_browser_action(path, job, attempt_id):
    """Persist the dispatch boundary before the site can change state."""
    key, revision = _browser_action_key(job)
    try:
        with connection(path, timeout_seconds=_STATUS_WRITE_SECONDS) as conn:
            current = _browser_action_job(conn, job)
            if current is None or current.get("enabled") != job.enabled:
                return "saved_browser_action_changed"
            row = conn.execute("SELECT payload FROM cron_scheduler_settings WHERE key=?", (key,)).fetchone()
            previous = json.loads(row[0]) if row else {}
            if previous.get("revision") == revision:
                return "already_submitted" if previous.get("confirmed") else "prior_submission_unconfirmed"
            conn.execute("INSERT OR REPLACE INTO cron_scheduler_settings VALUES (?,?)",
                         (key, json.dumps({"revision":revision, "attempt_id":attempt_id})))
    except (sqlite3.Error, TimeoutError):
        return "submission_checkpoint_unavailable"
    return "claimed"


def _finish_saved_browser_action(path, job, attempt_id, *, confirmed, stop_after_success, timeout_seconds):
    from nullion.cron_changes import record_cron_change
    from nullion.crons import _CRON_COLLECTION

    key, _ = _browser_action_key(job)
    with connection(path, timeout_seconds=timeout_seconds) as conn:
        row = conn.execute("SELECT payload FROM cron_scheduler_settings WHERE key=?", (key,)).fetchone()
        record = json.loads(row[0]) if row else {}
        if record.get("attempt_id") != attempt_id:
            return
        if not confirmed or not stop_after_success:
            conn.execute("DELETE FROM cron_scheduler_settings WHERE key=?", (key,))
            return
        conn.execute("UPDATE cron_scheduler_settings SET payload=? WHERE key=?",
                     (json.dumps({**record, "confirmed": True}), key))
        data = _browser_action_job(conn, job)
        if data is None or not data.get("enabled"):
            return
        before = json.dumps(data)
        data.update(enabled=False, next_run=None)
        stamp = now().isoformat()
        record_cron_change(conn, before=before, after=json.dumps(data), at=stamp)
        conn.execute('UPDATE reminders_crons SET payload=?,updated_at=? WHERE collection=? AND item_key=?',
                     (json.dumps(data), stamp, _CRON_COLLECTION, job.id))


def checkpoint_saved_browser_action(path, job, attempt_id, *, confirmed, stop_after_success):
    _checkpoint_status_write(
        Path(path).resolve(), ('browser_action', job.id, attempt_id),
        partial(_finish_saved_browser_action, path, job, attempt_id, confirmed=confirmed,
                stop_after_success=stop_after_success, timeout_seconds=_STATUS_WRITE_SECONDS),
    )


def checkpoint_lease_release(path, job_id, token):
    """Retire only this execution's lease after its business work ends."""
    path = Path(path).resolve()
    _checkpoint_status_write(path, ('lease', job_id, token),
                             partial(release, path, job_id, token, timeout_seconds=_STATUS_WRITE_SECONDS))


@contextmanager
def scheduled_token(token):
    previous=getattr(_local,'token',None);_local.token=token
    try:yield
    finally:_local.token=previous

def current_execution_token():
    return getattr(_local, "token", None)


def _until_deadline(deadline, sleep):
    """Try again while another writer keeps the database busy, but never past the deadline."""
    return Retrying(retry=retry_if_exception(is_storage_busy), sleep=sleep,
                    wait=wait_random_exponential(multiplier=.1, max=1),
                    stop=stop_before_delay(max(0, deadline - time.monotonic())), reraise=True)


@dataclass
class _Lease:
    path: Path
    job_id: str
    token: str
    lost: threading.Event = field(default_factory=threading.Event)
    deadline: float = field(default_factory=lambda: time.monotonic() + LEASE_SECONDS)

    def cancelled(self):
        return self.lost.is_set() or time.monotonic() >= self.deadline

    def owns_claim(self):
        """Check at a write or delivery boundary, never on every model token."""
        if self.cancelled():
            return False

        def read():
            if self.cancelled():
                return None
            with sqlite_connection(Path(self.path).resolve().as_uri() + "?mode=ro",
                                   uri=True, timeout=1) as conn:
                return conn.execute("SELECT 1 FROM cron_execution_leases "
                    "WHERE cron_id=? AND token=? AND expires_at>?",
                    (self.job_id, self.token, now().isoformat())).fetchone()

        try:
            # A busy database says nothing about the claim. Nobody else can take it before the deadline.
            owned = _until_deadline(self.deadline, self.lost.wait)(read)
        except sqlite3.Error:
            logger.warning("Scheduled lease could not be read for %s", self.job_id, exc_info=True)
            return False
        if not owned:
            self.lost.set()
        return bool(owned) and not self.cancelled()


_active_lease: ContextVar[_Lease | None] = ContextVar("cron_active_lease", default=None)


def owns_current_execution():
    lease = _active_lease.get()
    return lease is None or lease.owns_claim()


def read_while_claimed(read):
    """Read, and try again while the database is busy: for as long as the claim is certain, or for a moment without one."""
    lease = _active_lease.get()
    if lease is None:
        return _until_deadline(time.monotonic() + _UNCLAIMED_READ_SECONDS, time.sleep)(read)
    return _until_deadline(lease.deadline, lease.lost.wait)(read)


def execution_cancellation_checker(checker):
    lease = _active_lease.get()
    if lease is None:
        return checker
    return lambda: lease.cancelled() or bool(checker and checker())


def _lease_heartbeat(done, path, job_id, token, lease=None):
    lease = lease or _Lease(path, job_id, token)
    interval = LEASE_SECONDS / 4
    while not done.wait(interval):
        # After one missed interval there can still be most of a lease left.
        # Retry only contention, bounded by the last successful renewal.
        def attempt():
            if done.is_set() or lease.cancelled():
                return False
            started = time.monotonic()
            if not renew(path, job_id, token, timeout_seconds=min(1, max(0, lease.deadline - started))):
                return False
            lease.deadline = started + LEASE_SECONDS
            return True

        try:
            if _until_deadline(lease.deadline, done.wait)(attempt):
                continue
        except Exception:
            logger.exception("Scheduled run could not renew its lease for %s", job_id)
        if not done.is_set():
            lease.lost.set()
            logger.warning("Scheduled run lost its lease for %s", job_id)
        return


@contextmanager
def execution_lease(path,job_id,*,timeout_seconds=None):
    """Share the scheduled claim; gate manual runs at the same workflow boundary."""
    if path is None:
        yield True;return
    token=getattr(_local,'token',None)
    own=not token
    if own:
        token='manual:'+str(os.getpid())+':'+uuid.uuid4().hex
        with connection(path, timeout_seconds=timeout_seconds) as conn:
            _prune_execution_leases(conn, path, now().isoformat())
            acquired=not _update_holds(conn) and conn.execute('INSERT OR IGNORE INTO cron_execution_leases VALUES (?,?,?)',(job_id,token,expiry())).rowcount==1
        if not acquired:
            yield False;return
    elif not renew(path,job_id,token):
        yield False;return
    parent = _active_lease.get()
    if parent and (parent.path, parent.job_id, parent.token) == (path, job_id, token):
        yield parent.owns_claim()
        return
    lease = _Lease(path, job_id, token)
    done = threading.Event()
    thread = threading.Thread(target=_lease_heartbeat, args=(done, path, job_id, token, lease),
                              daemon=True, name='cron-lease-heartbeat')
    thread.start()
    previous = getattr(_local, "token", None)
    _local.token = token
    binding = _active_lease.set(lease)
    try:
        yield True
    finally:
        lease.lost.set()
        _active_lease.reset(binding)
        _local.token = previous
        done.set();thread.join(timeout=2)
        if own:
            checkpoint_lease_release(path, job_id, token)
