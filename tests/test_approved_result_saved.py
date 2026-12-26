"""The result of an approved step is in the database before the step counts as finished."""
import sqlite3
import threading
import time

import pytest

from nullion import cron_scheduler_state as scheduler, crons
from nullion.scheduled_budget import job_binding


@pytest.fixture
def job(tmp_path, monkeypatch):
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", tmp_path / "runtime.db")
    job = crons.add_cron("日次レポート", "0 9 * * *", "送信")
    job.last_run, job.last_result = "2026-12-26T09:00:00+00:00", "waiting_for_approval"
    assert crons._save_crons_db([job])
    return job


def result(path, job):
    return next(row for row in scheduler.load_jobs(path) if row.id == job.id).last_result


@pytest.mark.parametrize("busy_seconds", [0, .6])
def test_the_result_does_not_wait_only_in_memory(tmp_path, job, busy_seconds):
    path = tmp_path / "runtime.db"
    other = sqlite3.connect(path, check_same_thread=False)
    if busy_seconds:
        other.execute("BEGIN IMMEDIATE")
        release = threading.Timer(busy_seconds, other.rollback)
        release.start()
    scheduler.checkpoint_approved_run(path, job.id, job_binding(job))
    # A stop right here loses nothing.
    assert not scheduler._pending_status_writes
    assert result(path, job) == "ok"
    if busy_seconds:
        release.join()
    other.close()


def test_a_long_lock_still_leaves_the_result_to_the_retry(tmp_path, job, monkeypatch):
    monkeypatch.setattr(scheduler, "_APPROVED_RESULT_SECONDS", .05)
    path = tmp_path / "runtime.db"
    other = sqlite3.connect(path)
    other.execute("BEGIN IMMEDIATE")
    scheduler.checkpoint_approved_run(path, job.id, job_binding(job), succeeded=False)
    other.rollback()
    other.close()
    deadline = time.monotonic() + 10
    while scheduler._pending_status_writes and time.monotonic() < deadline:
        time.sleep(.02)
    assert result(path, job) == "error: approved send unconfirmed"


def test_a_status_that_is_still_queued_does_not_replace_the_result(tmp_path, job):
    path = tmp_path / "runtime.db"
    waiting, binding = crons.CronJob.from_dict(job.to_dict()), job_binding(job)
    job.last_result = "running"
    assert crons._save_crons_db([job])
    other = sqlite3.connect(path, check_same_thread=False)
    other.execute("BEGIN IMMEDIATE")
    scheduler.checkpoint_run_outcome(path, waiting, "waiting_for_approval")
    assert scheduler._pending_status_writes
    release = threading.Timer(.7, other.rollback)
    release.start()
    time.sleep(.6)
    scheduler.checkpoint_approved_run(path, job.id, binding)
    release.join()
    other.close()
    deadline = time.monotonic() + 10
    while scheduler._pending_status_writes and time.monotonic() < deadline:
        time.sleep(.02)
    assert result(path, job) == "ok"
