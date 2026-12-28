"""Real runtime checkpoint and scheduler sidecar under a shared outer lock."""
import json
import os
import subprocess
import sys
from time import perf_counter, sleep

import pytest

pytestmark = pytest.mark.skipif(os.environ.get('NULLION_RUN_E2E') != '1', reason='Docker E2E')


def test_nested_checkpoint_and_scheduler_write_finish_and_survive_reload(tmp_path):
    script = '''
import json,sys
from pathlib import Path
from nullion.runtime import bootstrap_persistent_runtime
from nullion.runtime_persistence import runtime_store_file_lock, load_runtime_store
from nullion.cron_scheduler_state import write_limit,read_limit
from nullion.events import make_event
path=Path(sys.argv[1])
runtime=bootstrap_persistent_runtime(path)
with runtime_store_file_lock(path):
    with runtime_store_file_lock(path):
        runtime.store.add_event(make_event('checkpoint.regression','fixture',{'value':7}))
        runtime.checkpoint(force=True)
    write_limit(path,3)
restored=load_runtime_store(path)
from nullion.saved_history import saved_events
events=saved_events(restored,'checkpoint.regression')
assert len(events)==1 and events[0].payload=={'value':7}
assert read_limit(path)==3
print(json.dumps({'events':len(events),'limit':read_limit(path)}))
'''
    env = {**os.environ, 'NULLION_HOME': str(tmp_path / 'home'),
        'NULLION_DATA_DIR': str(tmp_path / 'data'), 'NULLION_MEMORY_ENABLED': '0'}
    result = subprocess.run([sys.executable, '-c', script, str(tmp_path / 'runtime.db')],
        env=env, capture_output=True, text=True, timeout=15)
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout.strip().splitlines()[-1]) == {'events': 1, 'limit': 3}


def test_checkpoints_load_changed_history_for_each_external_write(tmp_path, monkeypatch):
    from nullion import runtime_persistence as persistence
    from nullion.audit import make_audit_record
    from nullion.events import make_event
    from nullion.runtime import bootstrap_persistent_runtime

    checkpoint = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(checkpoint)
    conversation = "web:history"
    for index in range(1200):
        kind = f"known-{index}"
        runtime.store.add_event(make_event(kind, "fixture"))
        runtime.store.add_audit_record(make_audit_record(kind, "fixture"))
        runtime.store.add_conversation_event({
            "conversation_id": conversation, "event_type": kind,
            "created_at": "2026-01-01T00:00:00+00:00",
        })
    runtime.checkpoint(force=True)

    validate = persistence._validate_sqlite_runtime_row
    validated = []

    def costly_validation(collection, row):
        if collection in {"events", "audit_records", "conversation_events"}:
            sleep(0.001)
            validated.append(collection)
        return validate(collection, row)

    durations = []
    with monkeypatch.context() as patch:
        patch.setattr(persistence, "_validate_sqlite_runtime_row", costly_validation)
        for index in range(3):
            kind = f"external-{index}"
            persistence.checkpoint_runtime_events(runtime.store, checkpoint,
                                                 (make_event(kind, "external"),))
            persistence.checkpoint_runtime_conversation_events(
                runtime.store, checkpoint, conversation_events=({
                    "conversation_id": conversation, "event_type": kind,
                    "created_at": "2026-01-02T00:00:00+00:00",
                },),
            )
            started = perf_counter()
            runtime.checkpoint(force=True)
            durations.append(perf_counter() - started)
            assert runtime.store.conversation_events[-1]["event_type"] == kind

    assert validated == ["events", "conversation_events"] * 3
    assert sum(durations) / len(durations) < 1.5, durations
    restored = persistence.load_runtime_store(checkpoint)
    from nullion.saved_history import saved_events

    assert [row.event_type for row in saved_events(restored, "external-", prefix=True)] == [
        "external-0", "external-1", "external-2",
    ]
    assert [row["event_type"] for row in restored.list_recent_conversation_events(conversation, limit=3)] == [
        "external-0", "external-1", "external-2",
    ]
