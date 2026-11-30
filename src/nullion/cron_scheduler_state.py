"""Transactional scheduled-run claims, leases and runtime capacity settings."""
from __future__ import annotations

from nullion.sqlite_connections import sqlite_connection
from contextlib import contextmanager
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
_STATUS_WRITE_SECONDS = .1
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
    from nullion.runtime_persistence import runtime_store_file_lock
    Path(path).parent.mkdir(parents=True,exist_ok=True)
    deadline = time.monotonic() + timeout_seconds if timeout_seconds is not None else None
    with runtime_store_file_lock(path, timeout_seconds=timeout_seconds):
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


def claim_scheduled(path,job,limit):
    from nullion.crons import CronJob,_CRON_COLLECTION,_compute_job_next_run,_payload_is_deleted
    with connection(path) as conn:
        stamp=now().isoformat()
        _prune_execution_leases(conn, path, stamp)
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
        data.update(last_run=current.last_run,next_run=current.next_run)
        conn.execute('UPDATE reminders_crons SET payload=?,updated_at=? WHERE collection=? AND item_key=?',(json.dumps(data),stamp,_CRON_COLLECTION,job.id))
        return current,token

def release(path,job_id,token,*,timeout_seconds=None):
    with connection(path, timeout_seconds=timeout_seconds) as conn:
        conn.execute('DELETE FROM cron_execution_leases WHERE cron_id=? AND token=?',(job_id,token))

def renew(path,job_id,token):
    with connection(path) as conn:
        return conn.execute('UPDATE cron_execution_leases SET expires_at=? WHERE cron_id=? AND token=?',(expiry(),job_id,token)).rowcount==1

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
               ('last_run', 'task', 'workspace_id', 'delivery_channel', 'delivery_target')):
            return None
        stamp = now().isoformat()
        data.update(last_run=stamp, last_result='running')
        conn.execute('UPDATE reminders_crons SET payload=?,updated_at=? WHERE collection=? AND item_key=?',
                     (json.dumps(data), stamp, _CRON_COLLECTION, job.id))
    return stamp


def save_result(path,job,result,*,timeout_seconds=None):
    from nullion.crons import _CRON_COLLECTION,_payload_is_deleted
    with connection(path, timeout_seconds=timeout_seconds) as conn:
        row=conn.execute('SELECT payload FROM reminders_crons WHERE collection=? AND item_key=?',(_CRON_COLLECTION,job.id)).fetchone()
        if not row or _payload_is_deleted(row[0]):return
        data=json.loads(row[0])
        if data.get('last_run')!=job.last_run or any(data.get(k)!=getattr(job,k) for k in ('task','workspace_id','delivery_channel','delivery_target')):return
        data['last_result']=result
        conn.execute('UPDATE reminders_crons SET payload=?,updated_at=? WHERE collection=? AND item_key=?',(json.dumps(data),now().isoformat(),_CRON_COLLECTION,job.id))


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
    "task", "workspace_id", "creator_user_id", "delivery_channel", "delivery_target",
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
        data.update(enabled=False, next_run=None)
        conn.execute('UPDATE reminders_crons SET payload=?,updated_at=? WHERE collection=? AND item_key=?',
                     (json.dumps(data), now().isoformat(), _CRON_COLLECTION, job.id))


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
            acquired=conn.execute('INSERT OR IGNORE INTO cron_execution_leases VALUES (?,?,?)',(job_id,token,expiry())).rowcount==1
        if not acquired:
            yield False;return
    elif not renew(path,job_id,token):
        yield False;return
    done=threading.Event()
    def heartbeat():
        while not done.wait(30):
            if not renew(path,job_id,token):return
    thread=threading.Thread(target=heartbeat,daemon=True,name='cron-lease-heartbeat');thread.start()
    previous = getattr(_local, "token", None)
    _local.token = token
    try:yield True
    finally:
        _local.token = previous
        done.set();thread.join(timeout=2)
        if own:
            checkpoint_lease_release(path, job_id, token)
