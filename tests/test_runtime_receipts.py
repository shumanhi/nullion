import sqlite3
import threading
import time

import pytest

from nullion.runtime import bootstrap_persistent_runtime
from nullion.runtime_persistence import _runtime_store_file_lock
from nullion.runtime_receipts import checkpoint_runtime_receipts


@pytest.mark.parametrize('lock_kind', ['file', 'sqlite'])
def test_busy_history_is_retained_across_refresh_and_saved_once(tmp_path, lock_kind):
    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    runtime.checkpoint()
    original = runtime.store
    ready, release = threading.Event(), threading.Event()
    def hold():
        if lock_kind == 'file':
            with _runtime_store_file_lock(runtime.checkpoint_path):
                ready.set(); release.wait(5)
        else:
            with sqlite3.connect(runtime.checkpoint_path) as db:
                db.execute('BEGIN EXCLUSIVE')
                ready.set(); release.wait(5)
    thread = threading.Thread(target=hold)
    thread.start(); assert ready.wait(2)
    cid = 'telegram:fixture'
    try:
        started = time.monotonic()
        for index in range(3):
            original.add_conversation_event({'event_type': 'conversation.chat_turn',
                'conversation_id': cid, 'turn_id': str(index), 'assistant_reply': '記録済み'})
            assert checkpoint_runtime_receipts(runtime, conversation_id=cid) is False
        assert time.monotonic() - started < .8
        runtime.store = bootstrap_persistent_runtime(tmp_path / 'replacement.db').store
    finally:
        release.set(); thread.join(2)
    deadline = time.monotonic() + 4
    while True:
        with sqlite3.connect(runtime.checkpoint_path) as db:
            rows = db.execute("SELECT payload FROM conversation_events WHERE collection='conversation_events'").fetchall()
        if len(rows) == 3: break
        assert time.monotonic() < deadline, rows
        time.sleep(.03)
    restored = bootstrap_persistent_runtime(runtime.checkpoint_path)
    assert len(restored.store.list_conversation_events(cid)) == 3


def test_nonbusy_database_failure_is_not_silently_deferred(tmp_path):
    runtime = bootstrap_persistent_runtime(tmp_path / 'runtime.db')
    runtime.checkpoint_path.write_bytes(b'invalid database')
    with pytest.raises(sqlite3.DatabaseError):
        checkpoint_runtime_receipts(runtime, conversation_id='web:fixture')


def test_failed_conversation_receipt_rolls_back_admission_events_and_audit(tmp_path, monkeypatch):
    from nullion import runtime_persistence

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    runtime.checkpoint()
    conversation_id = "web:fixture"
    admission = runtime.process_conversation_message(
        user_message="こんにちは", conversation_id=conversation_id, checkpoint=False,
    )
    original = runtime_persistence._conversation_checkpoint_state_rows

    def fail_after_writing_receipts(*args, **kwargs):
        raise ValueError("Fixture state serialization failed")

    def save():
        return checkpoint_runtime_receipts(
            runtime, conversation_id=conversation_id,
            events=admission.admission_events, audit_records=admission.admission_audit_records,
        )

    with monkeypatch.context() as patch:
        patch.setattr(runtime_persistence, "_conversation_checkpoint_state_rows", fail_after_writing_receipts)
        with pytest.raises(ValueError, match="Fixture state serialization failed"):
            save()
    restored = runtime_persistence.load_runtime_store(runtime.checkpoint_path)
    assert not restored.events and not restored.audit_records and not restored.conversation_events
    assert save()
    with sqlite3.connect(runtime.checkpoint_path) as connection:
        connection.execute("UPDATE runtime_events SET updated_at='already committed'")
    assert save()
    with sqlite3.connect(runtime.checkpoint_path) as connection:
        assert connection.execute("SELECT DISTINCT updated_at FROM runtime_events").fetchall() == [
            ("already committed",),
        ]
    restored = runtime_persistence.load_runtime_store(runtime.checkpoint_path)
    assert len(restored.events) == len(restored.audit_records) == len(admission.admission_events)
    assert restored.get_conversation_turn(admission.turn.turn_id) is not None


def test_background_memory_diagnostic_does_not_checkpoint_full_runtime(tmp_path, monkeypatch):
    from nullion.builder_memory import record_turn_memory_capture_event
    from nullion.runtime import PersistentRuntime
    from nullion.runtime_persistence import load_runtime_store

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")

    def full_checkpoint(*args, **kwargs):
        pytest.fail("A memory diagnostic should only append its history row")

    monkeypatch.setattr(PersistentRuntime, "checkpoint", full_checkpoint)
    record_turn_memory_capture_event(
        runtime, conversation_id="web:fixture", owner="workspace:fixture",
        source="chat_no_tool_turn", status="skipped",
    )
    restored = load_runtime_store(runtime.checkpoint_path)
    assert restored.conversation_events[-1]["event_type"] == "conversation.memory_capture"
    assert restored.conversation_events[-1]["status"] == "skipped"


def test_stale_full_checkpoint_preserves_newer_head_turn_status_and_ingress(tmp_path):
    from dataclasses import replace
    from nullion.runtime_persistence import load_runtime_store

    checkpoint = tmp_path / "runtime.db"
    conversation_id = "web:fixture"
    runtime = bootstrap_persistent_runtime(checkpoint)
    first = runtime.process_conversation_message(
        user_message="先の質問", conversation_id=conversation_id, checkpoint=False,
    )
    runtime.store.add_conversation_ingress_id(conversation_id, "first")
    runtime.checkpoint()
    stale = bootstrap_persistent_runtime(checkpoint)

    runtime.store.add_conversation_turn(replace(first.turn, status="completed"))
    runtime.store.add_conversation_event({
        "conversation_id": conversation_id, "event_type": "conversation.chat_turn",
        "created_at": first.turn.created_at.isoformat(), "turn_id": first.turn.turn_id,
        "assistant_reply": "完了",
    })
    latest = runtime.process_conversation_message(
        user_message="新しい質問", conversation_id=conversation_id, checkpoint=False,
    )
    runtime.store.add_conversation_ingress_id(conversation_id, "latest")
    runtime.store.add_committed_idempotency_key(conversation_id, "latest-commit")
    checkpoint_runtime_receipts(runtime, conversation_id=conversation_id)

    stale.store.add_conversation_ingress_id(conversation_id, "other")
    stale.store.add_committed_idempotency_key(conversation_id, "other-commit")
    stale.checkpoint(force=True)

    restored = load_runtime_store(checkpoint)
    assert restored.get_conversation_turn(first.turn.turn_id).status == "completed"
    assert restored.get_conversation_turn(latest.turn.turn_id) is not None
    assert restored.get_conversation_head(conversation_id)["active_turn_id"] == latest.turn.turn_id
    assert restored.list_conversation_ingress_ids(conversation_id) == {"first", "latest", "other"}
    assert restored.list_committed_idempotency_keys(conversation_id) == {"latest-commit", "other-commit"}


def test_queued_receipt_retries_a_transient_nonbusy_sqlite_error(tmp_path, monkeypatch):
    from nullion import runtime_receipts
    from nullion.runtime_persistence import RuntimeStoreBusy, load_runtime_store

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    actual_save = runtime_receipts._ReceiptBatch.save
    attempts = []

    def fail_then_save(batch, timeout):
        attempts.append(timeout)
        if len(attempts) == 1:
            raise RuntimeStoreBusy("database is locked")
        if len(attempts) == 2:
            raise sqlite3.OperationalError("temporary I/O error")
        return actual_save(batch, timeout)

    monkeypatch.setattr(runtime_receipts._ReceiptBatch, "save", fail_then_save)
    event = {
        "event_id": "receipt-retry", "event_type": "conversation.chat_turn",
        "conversation_id": "web:fixture", "assistant_reply": "保存済み",
    }
    assert not checkpoint_runtime_receipts(runtime, conversation_events=(event,))
    assert runtime_receipts.wait_runtime_receipts(runtime, timeout=3)
    assert len(attempts) == 3
    restored = load_runtime_store(runtime.checkpoint_path)
    assert restored.conversation_events == [event]
