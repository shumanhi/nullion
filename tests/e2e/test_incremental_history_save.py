"""A save writes only new history, and nothing is lost by a crash or a second writer."""
import contextlib
import multiprocessing
import os
import signal
import sqlite3
import tempfile
from contextlib import closing
from pathlib import Path

import pytest
from hypothesis import given, settings, strategies as st

from nullion import runtime_persistence as persistence
from nullion.audit import make_audit_record
from nullion.events import make_event
from nullion.runtime import bootstrap_persistent_runtime

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')
TABLES = {'events': 'runtime_events', 'audit_records': 'runtime_audit_records', 'conversation_events': 'conversation_events'}


def _add(runtime, label):
    runtime.store.add_event(make_event(label, 'fixture'))
    runtime.store.add_audit_record(make_audit_record(label, 'fixture'))
    runtime.store.add_conversation_event({'event_type': 'conversation.chat_turn', 'conversation_id': 'web:1',
                                          'event_id': f'chat-{label}', 'turn_id': label, 'user_message': label, 'created_at': '2026-12-25T12:00:00+00:00'})


def _labels(path):
    store = persistence.load_runtime_store(path)
    return ([row.event_type for row in store.events], [row.action for row in store.audit_records],
            [row['turn_id'] for row in store.conversation_events])


def _assert_saved(path, *labels):
    for saved in _labels(path):
        assert sorted(saved) == sorted(labels)
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute('PRAGMA integrity_check').fetchone() == ('ok',)


@pytest.fixture
def runtime(tmp_path, monkeypatch):
    monkeypatch.setenv('NULLION_KEY_STORAGE', 'local')
    monkeypatch.setattr(persistence, '_HISTORY_RECHECK_ROWS', 4)
    current = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    for index in range(40):
        _add(current, f'old-{index}')
    current.checkpoint()
    return current


OLD = [f'old-{index}' for index in range(40)]


@pytest.mark.parametrize('reopened', [False, True])
def test_a_save_encodes_and_writes_only_what_is_new(runtime, monkeypatch, reopened):
    path = runtime.checkpoint_path
    if reopened:
        runtime = bootstrap_persistent_runtime(path)
    with closing(sqlite3.connect(path)) as conn:
        for table in TABLES.values():
            conn.execute(f"UPDATE {table} SET updated_at='untouched'")
        conn.commit()
    encoded, original = [], persistence._encode_sqlite_runtime_payload

    def encode(collection, *args):
        encoded.append(collection)
        return original(collection, *args)

    monkeypatch.setattr(persistence, '_encode_sqlite_runtime_payload', encode)
    _add(runtime, 'neu')
    runtime.checkpoint()
    for collection, table in TABLES.items():
        assert encoded.count(collection) == 5  # four checked again, one new
        with closing(sqlite3.connect(path)) as conn:
            changed = conn.execute(f"SELECT COUNT(*) FROM {table} WHERE collection=? AND updated_at<>'untouched'", (collection,))
            assert changed.fetchone() == (1,)
    _assert_saved(path, *OLD, 'neu')


def test_a_late_detail_is_saved(runtime):
    runtime.store.audit_records[-2].details['later'] = {'値': 1}
    runtime.store.conversation_events[-1]['delivered'] = True
    runtime.checkpoint()
    saved = persistence.load_runtime_store(runtime.checkpoint_path)
    assert {row.action: row.details.get('later') for row in saved.audit_records if 'later' in row.details} == {'old-38': {'値': 1}}
    assert [row['turn_id'] for row in saved.conversation_events if row.get('delivered')] == ['old-39']
    _assert_saved(runtime.checkpoint_path, *OLD)


def test_rows_of_another_process_are_kept_and_learned(runtime):
    path = runtime.checkpoint_path
    other = bootstrap_persistent_runtime(path)
    _add(other, 'other')
    other.checkpoint()
    _add(runtime, 'mine')
    runtime.checkpoint()
    _assert_saved(path, *OLD, 'other', 'mine')
    assert 'other' in {row.event_type for row in runtime.store.events}
    assert 'other' in {row['turn_id'] for row in runtime.store.list_conversation_events('web:1')}
    _add(other, 'other-2')
    other.checkpoint()
    _add(runtime, 'mine-2')
    runtime.checkpoint()
    _assert_saved(path, *OLD, 'other', 'mine', 'other-2', 'mine-2')


def _add_signal(runtime, label):
    from nullion.signals import SignalRoute, SignalTarget
    runtime.store.add_doctor_signal(SignalRoute(SignalTarget.DOCTOR, label, 'low'))


def _signals(path):
    with closing(sqlite3.connect(path)) as conn:
        return {row[0] for row in conn.execute("SELECT payload FROM doctor_actions WHERE collection='doctor_signals'")}


@pytest.mark.parametrize('full', [False, True])
def test_a_failed_merge_is_made_up_by_the_next_save(runtime, monkeypatch, full):
    path = runtime.checkpoint_path
    other = bootstrap_persistent_runtime(path)
    _add(other, 'other')
    _add_signal(other, 'theirs')
    other.checkpoint()
    _add(runtime, 'mine')
    if full:
        runtime.store._saved_history = None  # the next save has to compare everything
    original = persistence._merge_previous_checkpoint_records

    def busy(*args):
        raise sqlite3.OperationalError('database is locked')

    monkeypatch.setattr(persistence, '_merge_previous_checkpoint_records', busy)
    before = _signals(path)
    runtime.checkpoint()
    assert before and _signals(path) == before  # nothing of the other process was removed
    _assert_saved(path, *OLD, 'other', 'mine')
    assert full is False or 'other' not in {row.event_type for row in runtime.store.events}
    monkeypatch.setattr(persistence, '_merge_previous_checkpoint_records', original)
    _add(runtime, 'mine-2')
    runtime.checkpoint()
    for rows, field in ((runtime.store.events, 'event_type'), (runtime.store.audit_records, 'action')):
        assert 'other' in {getattr(row, field) for row in rows}
    assert 'other' in {row['turn_id'] for row in runtime.store.list_conversation_events('web:1')}
    _assert_saved(path, *OLD, 'other', 'mine', 'mine-2')
    assert _signals(path) == before and any(row.reason == 'theirs' for row in runtime.store.doctor_signals)
    assert runtime.store._merge_owed is False


def test_records_removed_on_purpose_stay_removed_and_saves_stay_small(runtime, monkeypatch):
    path = runtime.checkpoint_path
    # An old row whose key was its position, as earlier versions wrote it.
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("""INSERT INTO conversation_events (collection,item_key,payload,updated_at) VALUES
            ('conversation_events','000000000900',
             '{"conversation_id":"web:2","event_type":"conversation.chat_turn","turn_id":"position","created_at":"2026-01-01T00:00:00+00:00"}','')""")
        conn.commit()
    runtime = bootstrap_persistent_runtime(path)
    _add_signal(runtime, 'old-signal')
    runtime.checkpoint()
    runtime.store.set_conversation_events([row for row in runtime.store.conversation_events if row['turn_id'] != 'old-3'])
    runtime.store.doctor_signals.clear()
    modes, original = [], persistence._commit_runtime_store_sqlite

    def commit(*args, **kwargs):
        modes.append('new only' if kwargs.get('marks') is not None else 'full')
        return original(*args, **kwargs)

    monkeypatch.setattr(persistence, '_commit_runtime_store_sqlite', commit)
    for label in ('first', 'second'):
        _add(runtime, label)
        runtime.checkpoint()
    assert modes == ['full', 'new only']
    assert 'old-3' not in {row['turn_id'] for row in runtime.store.conversation_events}
    assert not runtime.store.doctor_signals and not _signals(path)


def test_turns_can_add_rows_while_others_are_indexed():
    from threading import Thread
    from nullion.runtime_store import RuntimeStore

    store = RuntimeStore()

    def row(name, minute):
        return {'event_id': name, 'event_type': 'conversation.chat_turn', 'conversation_id': 'web:1',
                'created_at': f'2026-12-25T{minute // 60:02d}:{minute % 60:02d}:00+00:00'}

    def turn():
        for index in range(600):
            store.add_conversation_event(row(f'turn-{index}', 700 + index))

    worker = Thread(target=turn)
    worker.start()
    for index in range(300):
        store.index_saved_conversation_events([row(f'saved-{index}', index)])
    worker.join()
    names = [item['event_id'] for item in store.list_conversation_events('web:1')]
    assert names == [f'saved-{index}' for index in range(300)] + [f'turn-{index}' for index in range(600)]
    assert store.latest_conversation_event_after_reset('web:1', 'conversation.chat_turn')['event_id'] == 'turn-599'


def test_an_older_row_of_another_process_never_counts_as_the_latest(runtime):
    def choose(current, value, minute):
        current.store.add_conversation_event({
            'event_id': value, 'event_type': 'conversation.session_settings', 'conversation_id': 'web:1',
            'activity_trace': value, 'created_at': f'2026-12-25T12:{minute}:00+00:00'})

    other = bootstrap_persistent_runtime(runtime.checkpoint_path)
    choose(other, 'older', 10)
    other.checkpoint()
    choose(runtime, 'newer', 20)
    runtime.checkpoint()
    recent = runtime.store.list_recent_conversation_events('web:1', event_type='conversation.session_settings')
    assert [row['event_id'] for row in recent] == ['older', 'newer']


STEPS = st.lists(st.tuples(st.sampled_from((0, 1)), st.sampled_from(('add', 'detail', 'save', 'fail', 'direct'))), max_size=25)


@settings(max_examples=25, deadline=None, derandomize=True)
@given(steps=STEPS)
def test_any_order_of_changes_and_failures_keeps_every_row(steps):
    from unittest.mock import patch

    def fail(*args):
        raise sqlite3.OperationalError('disk I/O error')

    with tempfile.TemporaryDirectory() as folder, patch.object(persistence, '_HISTORY_RECHECK_ROWS', 4):
        path = Path(folder) / 'runtime.db'
        bootstrap_persistent_runtime(path).checkpoint(force=True)
        runtimes = [bootstrap_persistent_runtime(path) for _ in range(2)]
        labels, details = [], {}
        for number, (which, step) in enumerate(steps):
            current = runtimes[which]
            if step == 'add':
                labels.append(f'row-{number}')
                _add(current, labels[-1])
            elif step == 'detail' and labels and current.store.events and current.store.events[-1].event_type == labels[-1]:
                current.store.audit_records[-1].details['later'] = number
                details[labels[-1]] = number
            elif step == 'direct' and current.store.events:
                persistence.checkpoint_runtime_events(current.store, path, (current.store.events[-1],))
            elif step == 'fail':
                with patch.object(persistence, '_measure_history', fail), contextlib.suppress(sqlite3.OperationalError):
                    current.checkpoint()
            elif step == 'save':
                current.checkpoint()
        for current in (*runtimes, *runtimes):
            current.checkpoint(force=True)
        _assert_saved(path, *labels)
        for current in runtimes:
            assert sorted(row.event_type for row in current.store.events) == sorted(labels)
            assert sorted(row.action for row in current.store.audit_records) == sorted(labels)
            assert sorted(row['turn_id'] for row in current.store.list_conversation_events('web:1')) == sorted(labels)
        saved = {row.action: row.details['later'] for row in persistence.load_runtime_store(path).audit_records
                 if 'later' in row.details}
        assert saved == details


@pytest.mark.parametrize('change', ['replaced', 'deleted', 'restored'])
def test_a_changed_saved_row_brings_back_the_full_comparison(runtime, change):
    path = runtime.checkpoint_path
    first = runtime.store.audit_records[0]
    if change == 'replaced':
        from dataclasses import replace
        persistence.checkpoint_runtime_events(runtime.store, path, (), audit_records=(replace(first, action='newer'),))
    elif change == 'deleted':
        with closing(sqlite3.connect(path)) as conn:
            conn.execute('DELETE FROM runtime_audit_records WHERE item_key=?', (first.record_id,))
            conn.commit()
    else:
        path.unlink()
    _add(runtime, 'neu')
    runtime.checkpoint()
    events, audits, chats = _labels(path)
    assert sorted(events) == sorted(chats) == sorted([*OLD, 'neu'])
    expected = [*OLD[1:], 'newer', 'neu'] if change == 'replaced' else [*OLD, 'neu']
    assert sorted(audits) == sorted(expected)


def test_a_failed_save_is_written_by_the_next_one(runtime, monkeypatch):
    _add(runtime, 'neu')
    original = persistence._measure_history

    def full_disk(*args):
        raise sqlite3.OperationalError('disk I/O error')

    monkeypatch.setattr(persistence, '_measure_history', full_disk)
    with pytest.raises(sqlite3.OperationalError):
        runtime.checkpoint()
    _assert_saved(runtime.checkpoint_path, *OLD)
    monkeypatch.setattr(persistence, '_measure_history', original)
    runtime.checkpoint()
    _assert_saved(runtime.checkpoint_path, *OLD, 'neu')


def _killed_while_saving(path):
    current = bootstrap_persistent_runtime(path)
    for index in range(3000):  # enough changed pages to reach the file before the commit
        _add(current, f'unsaved-{index}')
    persistence._measure_history = lambda *args: os.kill(os.getpid(), signal.SIGKILL)
    current.checkpoint()


def test_a_crash_in_the_middle_of_a_save_loses_nothing_saved(runtime):
    process = multiprocessing.get_context('spawn').Process(target=_killed_while_saving, args=(runtime.checkpoint_path,))
    process.start()
    process.join(60)
    assert process.exitcode == -signal.SIGKILL
    assert runtime.checkpoint_path.with_name('runtime.db-journal').exists()  # it really stopped inside the write
    _assert_saved(runtime.checkpoint_path, *OLD)
    restarted = bootstrap_persistent_runtime(runtime.checkpoint_path)
    _add(restarted, 'after')
    restarted.checkpoint()
    _assert_saved(runtime.checkpoint_path, *OLD, 'after')


def _save_many(path, name, barrier, through_lock):
    if not through_lock:
        # A writer that does not take the file lock still may not overwrite anything.
        persistence._runtime_store_file_lock = lambda *_a, **_k: contextlib.nullcontext()
    current = bootstrap_persistent_runtime(path)
    barrier.wait(60)
    for index in range(12):
        _add(current, f'{name}-{index}')
        current.checkpoint(force=index % 2 == 0)


@pytest.mark.parametrize('through_lock', [True, False])
def test_saves_at_the_same_moment_keep_every_row(runtime, through_lock):
    context = multiprocessing.get_context('spawn')
    barrier = context.Barrier(3)
    workers = [context.Process(target=_save_many, args=(runtime.checkpoint_path, name, barrier, through_lock))
               for name in ('a', 'b', 'c')]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(90)
    assert [worker.exitcode for worker in workers] == [0, 0, 0]
    _assert_saved(runtime.checkpoint_path, *OLD, *(f'{name}-{index}' for name in 'abc' for index in range(12)))
