"""Old history stays in the database: a start does not load it, a save never touches it, and code that needs it finds it."""
import contextlib
import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime, timedelta

import pytest

from nullion import runtime_persistence as persistence
from nullion.audit import make_audit_record
from nullion.events import make_event
from nullion.runtime import bootstrap_persistent_runtime
from nullion.saved_history import TIMING_EVENTS, is_saved, recent_timings, saved_events

CHAT = 'web:1'
TABLES = ('runtime_events', 'runtime_audit_records', 'conversation_events')


def add(runtime, label, *, at=None):
    at = at or datetime.now(UTC)
    event = make_event('tool.invocation.started', 'test', {'label': label})
    audit = make_audit_record('tool.invocation.started', 'test', {'label': label})
    event.event_id, audit.record_id = f'event-{label}', f'audit-{label}'
    event.created_at = audit.created_at = at
    runtime.store.add_event(event)
    runtime.store.add_audit_record(audit)
    for kind in ('conversation.chat_turn', *TIMING_EVENTS):
        runtime.store.add_conversation_event({'conversation_id': CHAT, 'event_type': kind, 'turn_id': label, 'created_at': at.isoformat()})


def rows(path):
    with closing(sqlite3.connect(path)) as conn:
        return {(table, collection, key): (payload, updated) for table in TABLES for collection, key, payload, updated in
                conn.execute(f'SELECT collection, item_key, payload, updated_at FROM {table}')}


def unchanged(path, before):
    after = rows(path)
    assert {key: after.get(key) for key in before} == before
    return {key for key in after if key not in before}


@pytest.fixture
def path(tmp_path):
    path = tmp_path / 'runtime.db'
    runtime = bootstrap_persistent_runtime(path)
    for number in range(12):
        add(runtime, f'old-{number}', at=datetime(2026, 1, 1, tzinfo=UTC) + timedelta(hours=number))
    runtime.checkpoint()
    # Rows of earlier versions without an id or a date, saved under their position. New positions start at the same numbers.
    with closing(sqlite3.connect(path)) as conn:
        for position in range(6):
            payload = {'conversation_id': CHAT, 'event_type': 'conversation.chat_turn', 'turn_id': f'undated-{position}'}
            conn.execute('INSERT INTO conversation_events VALUES (?,?,?,?)', (
                'conversation_events', f'{position:012d}', json.dumps(payload), 'then'))
            for table, collection, field in (('runtime_events', 'events', 'event_type'),
                                             ('runtime_audit_records', 'audit_records', 'action')):
                conn.execute(f'INSERT INTO {table} VALUES (?,?,?,?)', (collection, f'{position:012d}', json.dumps(
                    {field: 'old', 'actor': 'x', 'event_id': '', 'record_id': '', 'created_at': '2026-01-01T00:00:00+00:00',
                     'payload': {'n': position}, 'details': {'n': position}}), 'then'))
        conn.commit()
    return path


def test_a_start_leaves_the_old_history_on_disk(path):
    store = bootstrap_persistent_runtime(path).store
    assert store.events == [] and store.audit_records == []
    assert {row['event_type'] for row in store.conversation_events} == {'conversation.chat_turn'}
    assert len(store.conversation_events) == 18
    assert store._saved_history is not None


@pytest.mark.parametrize('merge', [True, False])
@pytest.mark.parametrize('save', ['new only', 'full', 'shorter list', 'after a lost row'])
def test_no_save_changes_or_removes_an_old_row(path, monkeypatch, save, merge):
    before, modes = rows(path), []
    runtime, original = bootstrap_persistent_runtime(path), persistence._commit_runtime_store_sqlite
    monkeypatch.setattr(persistence, '_commit_runtime_store_sqlite',
                        lambda *args, **kwargs: modes.append(kwargs.get('marks') is not None) or original(*args, **kwargs))
    if save == 'full':
        runtime.store._saved_history = None
    elif save == 'shorter list':
        runtime.store.set_conversation_events(runtime.store.conversation_events[-2:])
    elif save == 'after a lost row':
        gone = ('runtime_events', 'events', 'event-old-11')
        with closing(sqlite3.connect(path)) as conn:
            conn.execute("DELETE FROM runtime_events WHERE item_key = 'event-old-11'")
            conn.commit()
        del before[gone]
    add(runtime, 'new')
    for number in range(3):  # Without an id or a date, at the positions 0 to 2 of a list that starts empty.
        runtime.store.add_conversation_event({'conversation_id': CHAT, 'event_type': 'conversation.chat_turn', 'turn_id': f'new-undated-{number}'})
    event = make_event('new.without.id', 'test', {})
    event.event_id = ''
    runtime.store.add_event(event)
    persistence.save_runtime_store(runtime.store, path, merge_existing=merge)
    added = unchanged(path, before)
    assert len(added) == 6 + 3 + 1
    assert not {key for _, _, key in added if key.isdigit()}
    assert modes[0] is (save in {'new only', 'after a lost row'})
    # Saving again adds nothing, and neither does another start.
    everything = rows(path)
    persistence.save_runtime_store(runtime.store, path, merge_existing=merge)
    again = bootstrap_persistent_runtime(path)
    again.store._saved_history = None
    persistence.save_runtime_store(again.store, path, merge_existing=merge)
    assert unchanged(path, everything) == set()
    # A full save of what was loaded doesn't bring the old history into memory.
    assert again.store.events == [] and again.store.audit_records == []
    assert not {row['event_type'] for row in again.store.conversation_events} & set(TIMING_EVENTS)


def test_two_processes_keep_each_others_rows_and_a_small_memory(path):
    before = rows(path)
    telegram, web = bootstrap_persistent_runtime(path), bootstrap_persistent_runtime(path)
    for turn in range(3):
        add(telegram, f'telegram-{turn}')
        telegram.checkpoint()
        add(web, f'web-{turn}')
        web.checkpoint()
    telegram.checkpoint()
    assert len(unchanged(path, before)) == 6 * 6
    for runtime, own in ((telegram, 'telegram'), (web, 'web')):
        assert {event.payload['label'].split('-')[0] for event in runtime.store.events} == {own}
        assert {row['turn_id'].split('-')[0] for row in runtime.store.conversation_events
                if row['event_type'] in TIMING_EVENTS} == {own}
    assert {f'web-{turn}' for turn in range(3)} <= {row['turn_id'] for row in telegram.store.conversation_events}


def test_old_and_unsaved_records_are_found(path):
    runtime = bootstrap_persistent_runtime(path)
    add(runtime, 'unsaved')
    found = saved_events(runtime.store, 'tool.invocation.started')
    assert [event.payload['label'] for event in found] == [*(f'old-{number}' for number in range(12)), 'unsaved']
    assert len(saved_events(runtime.store, 'tool.', prefix=True)) == 13
    assert [event.payload['label'] for event in saved_events(
        runtime.store, 'tool.', prefix=True, since=datetime(2026, 1, 1, 11, tzinfo=UTC))] == ['old-11', 'unsaved']
    assert saved_events(runtime.store, 'tool') == []
    for collection, name in (('events', 'event'), ('audit_records', 'audit')):
        assert is_saved(runtime.store, collection, f'{name}-old-3') and is_saved(runtime.store, collection, f'{name}-unsaved')
        assert not is_saved(runtime.store, collection, f'{name}-nobody')
    for kind in TIMING_EVENTS:
        assert [row['turn_id'] for row in recent_timings(runtime.store, kind, 3)] == ['old-10', 'old-11', 'unsaved']
    runtime.checkpoint()
    assert len(saved_events(runtime.store, 'tool.invocation.started')) == 13
    assert [row['turn_id'] for row in recent_timings(runtime.store, TIMING_EVENTS[0], 2)] == ['old-11', 'unsaved']


def test_a_damaged_row_does_not_hide_the_others(path):
    with closing(sqlite3.connect(path)) as conn:
        conn.execute("UPDATE runtime_events SET payload = json_remove(payload, '$.actor') WHERE item_key = 'event-old-3'")
        conn.commit()
    assert len(saved_events(bootstrap_persistent_runtime(path).store, 'tool.invocation.started')) == 11


def test_an_old_json_file_beside_the_database_is_imported_only_once(path):
    from types import SimpleNamespace

    from nullion.runtime_store import RuntimeStore

    legacy = SimpleNamespace(store=RuntimeStore())
    add(legacy, 'from-json', at=datetime(2025, 6, 1, tzinfo=UTC))
    legacy.store.add_conversation_event({'conversation_id': CHAT, 'event_type': TIMING_EVENTS[0], 'turn_id': 'undated-json'})
    persistence.save_runtime_store(legacy.store, path.with_name('runtime-store.json'))
    before = rows(path)
    first = bootstrap_persistent_runtime(path)
    added = unchanged(path, before)
    assert len(added) == 6 + 1 + 2, sorted(added)  # The rows, the undated one, and the note about the import in both lists.
    assert is_saved(first.store, 'events', 'event-from-json')
    everything = rows(path)
    for _ in range(2):
        again = bootstrap_persistent_runtime(path)
        assert again.store.events == [] and again.store.audit_records == []
        assert unchanged(path, everything) == set()


def test_a_locked_database_answers_quickly_with_an_error(path):
    import time

    store = bootstrap_persistent_runtime(path).store
    with closing(sqlite3.connect(path)) as conn:
        conn.execute('BEGIN EXCLUSIVE')
        started = time.monotonic()
        with pytest.raises(sqlite3.OperationalError, match='locked'):
            is_saved(store, 'events', 'event-old-1', timeout_seconds=0.1)
        assert time.monotonic() - started < 2
        conn.rollback()


def test_a_store_without_a_database_answers_from_memory():
    from types import SimpleNamespace

    from nullion.runtime_store import RuntimeStore

    runtime = SimpleNamespace(store=RuntimeStore())
    add(runtime, 'only')
    assert len(saved_events(runtime.store, 'tool.invocation.started')) == 1
    assert is_saved(runtime.store, 'events', 'event-only') and len(recent_timings(runtime.store, TIMING_EVENTS[0], 5)) == 1


def test_an_approval_notice_from_before_the_start_is_not_sent_twice(path):
    from nullion.workspace_notifications import _approval_broadcast_event_exists

    runtime = bootstrap_persistent_runtime(path)
    runtime.store.add_event(make_event('approval.notification.broadcasted', 'test', {'approval_id': 'ap-1'}))
    runtime.checkpoint()
    store = bootstrap_persistent_runtime(path).store
    assert _approval_broadcast_event_exists(store, 'ap-1') and not _approval_broadcast_event_exists(store, 'ap-2')


def test_a_job_that_a_restart_interrupted_is_still_noticed(path):
    from nullion.cron_delivery import record_interrupted_cron_delivery_runs
    from nullion.web_app import _active_cron_delivery_tasks

    runtime = bootstrap_persistent_runtime(path)
    runtime.store.add_event(make_event('cron.delivery.started', 'cron_scheduler', {'cron_id': 'job', 'cron_name': 'Job'}))
    runtime.checkpoint()
    restarted = bootstrap_persistent_runtime(path)
    assert len(_active_cron_delivery_tasks(restarted.store)) == 1
    assert record_interrupted_cron_delivery_runs(restarted.store) == 1
    assert _active_cron_delivery_tasks(restarted.store) == []


@pytest.mark.parametrize('readable', [True, False])
def test_a_damaged_database_gets_its_old_history_back(path, readable):
    before = rows(path)
    runtime = bootstrap_persistent_runtime(path)
    (path.parent / 'runtime.db.bak').write_bytes(path.read_bytes())
    content = bytearray(path.read_bytes())
    if readable:
        # Damage only the part that says how the tables look like at the end of the file, as a cut write does.
        content[28:32] = (1).to_bytes(4, 'big')
    else:
        content[:100] = b'\0' * 100
    path.write_bytes(bytes(content))
    add(runtime, 'after')
    runtime.checkpoint()
    assert list(path.parent.glob('runtime.db.corrupt-*'))
    old = {key for key in before if key[1] in {'events', 'audit_records'} or 'timing' in before[key][0]}
    after = rows(path)
    assert {key: after.get(key, (None,))[0] for key in old} == {key: before[key][0] for key in old}
    assert ('runtime_events', 'events', 'event-after') in after


def test_a_start_reads_no_timing_rows_and_keeps_the_order_by_time(path, monkeypatch):
    """Timing rows can be half of a large database. The start took minutes on a busy disk because it read them all."""
    with sqlite3.connect(path) as conn:
        conn.execute("DELETE FROM conversation_events")
        for number, (kind, at) in enumerate([('conversation.chat_turn', '2027-01-02'), (TIMING_EVENTS[0], '2027-01-01'),
                                             ('conversation.chat_turn', None), ('conversation.session_reset', '2027-01-01'),
                                             ('conversation.chat_turn', '2027-01-02'), ('conversation.chat_turn', '2026-12-31')]):
            row = {'conversation_id': CHAT, 'turn_id': str(number), 'event_type': kind, 'created_at': at}
            conn.execute("INSERT INTO conversation_events (collection, item_key, payload, updated_at) VALUES (?, ?, ?, ?)",
                         ('conversation_events', str(number), json.dumps({key: value for key, value in row.items() if value}), '2027'))
    statements, connect = [], persistence.sqlite_connection

    @contextlib.contextmanager
    def watched(*args, **options):
        with connect(*args, **options) as conn:
            conn.set_trace_callback(statements.append)
            yield conn
    monkeypatch.setattr(persistence, 'sqlite_connection', watched)
    loaded = persistence._load_runtime_store_sqlite_payload(path, ('conversation_events',), timing_operation='test')
    assert [row['turn_id'] for row in loaded['conversation_events']] == ['2', '5', '3', '0', '4']
    with sqlite3.connect(path) as conn:
        plans = [' '.join(str(step[3]) for step in conn.execute('EXPLAIN QUERY PLAN ' + statement))
                 for statement in statements if 'AS created_at FROM conversation_events' in statement]
    assert len(plans) == 1 and 'SEARCH conversation_events USING INDEX idx_conversation_events_type_created' in plans[0].replace('COVERING ', '') and 'TEMP B-TREE' not in plans[0]
