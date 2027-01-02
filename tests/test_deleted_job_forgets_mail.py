"""Deleting a job also deletes what it remembers about mails, and a run that is still at work doesn't bring it back."""
import sqlite3
from datetime import date
from types import SimpleNamespace

import pytest

from nullion import crons
from nullion.job_mail_memory import JobMailMemory

ROWS = {'m1': {'run': '1', 'seen': '2027-01-05', 'misses': 1, 'days': []}}


@pytest.fixture
def runtime(tmp_path, monkeypatch):
    path = tmp_path / 'runtime.db'
    monkeypatch.setattr(crons, '_RUNTIME_DB_PATH', path)
    return SimpleNamespace(checkpoint_path=path)


def memory(runtime, job):
    return JobMailMemory.load(runtime, job, run_id='1', today=date(2027, 1, 5))


def remembered(runtime):
    with sqlite3.connect(runtime.checkpoint_path) as connection:
        return {row[0] for row in connection.execute('SELECT cron_id FROM job_mail_memory')}


def two_jobs(runtime):
    jobs = [crons.add_cron(name, '0 9 * * *', task) for name, task in (('Fristen', 'Prüfe meine Mails.'), ('期限', 'メールを確認。'))]
    for job in jobs:
        memory(runtime, job).save(ROWS)
    return jobs


def test_only_the_deleted_job_forgets(runtime):
    first, second = two_jobs(runtime)
    assert crons.remove_cron(first.id)
    assert remembered(runtime) == {second.id} and memory(runtime, second).rows == ROWS


def test_deleting_all_jobs_forgets_all(runtime):
    two_jobs(runtime)
    crons.save_crons([], allow_empty=True)
    assert remembered(runtime) == set()


def test_a_run_that_ends_after_the_deletion_saves_nothing(runtime):
    first, second = two_jobs(runtime)
    running = memory(runtime, first)
    crons.remove_cron(first.id)
    running.save(ROWS)
    assert remembered(runtime) == {second.id}


def test_changing_or_switching_off_a_job_keeps_it(runtime):
    first, second = two_jobs(runtime)
    crons.toggle_cron(first.id, False)
    crons.update_cron(second.id, name='Neu')
    assert remembered(runtime) == {first.id, second.id}


def test_memories_of_jobs_deleted_earlier_are_left_alone(runtime):
    first, second = two_jobs(runtime)
    with sqlite3.connect(runtime.checkpoint_path) as connection:
        connection.execute("INSERT INTO job_mail_memory VALUES ('older','s','{}','2026-12-01')")
    crons.remove_cron(first.id)
    assert remembered(runtime) == {second.id, 'older'}


def test_deleting_works_without_any_memory(runtime):
    job = crons.add_cron('Wetter', '0 9 * * *', 'Wie wird das Wetter?')
    assert crons.remove_cron(job.id) and crons.get_cron(job.id) is None
