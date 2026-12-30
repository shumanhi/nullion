import sqlite3
import threading
import time

import pytest

from nullion.runtime import bootstrap_persistent_runtime
from tests.everything_saved import everything_saved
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
    restored = everything_saved(runtime.checkpoint_path)
    assert not restored.events and not restored.audit_records and not restored.conversation_events
    assert save()
    with sqlite3.connect(runtime.checkpoint_path) as connection:
        connection.execute("UPDATE runtime_events SET updated_at='already committed'")
    assert save()
    with sqlite3.connect(runtime.checkpoint_path) as connection:
        assert connection.execute("SELECT DISTINCT updated_at FROM runtime_events").fetchall() == [
            ("already committed",),
        ]
    restored = everything_saved(runtime.checkpoint_path)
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
    restored = everything_saved(runtime.checkpoint_path)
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

    restored = everything_saved(checkpoint)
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
    restored = everything_saved(runtime.checkpoint_path)
    assert restored.conversation_events == [event]


def _proposal(name, detail):
    from nullion.builder import BuilderDecisionType, BuilderProposal

    return BuilderProposal(BuilderDecisionType.SKILL_PROPOSAL, name, "Document the reusable procedure", 0.91,
                           "skill", name, "Repeat the procedure", (detail,), ("skill",))


def test_saving_a_skill_is_atomic_when_audit_storage_fails(tmp_path, monkeypatch):
    from nullion import runtime_persistence as db

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    runtime.checkpoint(force=True)
    original = db._write_runtime_event_rows

    def broken(connection, events, audits):
        assert events and audits
        original(connection, events, ())
        raise sqlite3.OperationalError("injected failure")

    monkeypatch.setattr(db, "_write_runtime_event_rows", broken)
    with pytest.raises(sqlite3.OperationalError):
        runtime.accept_builder_skill_proposal_result(_proposal("資料整理", "資料を読む"), actor="operator")
    for store in (runtime.store, everything_saved(runtime.checkpoint_path)):
        assert not store.skills
        assert not any(x.event_type.startswith("skill.") for x in store.events)


def test_newer_workflow_signals_survive_a_stale_full_checkpoint(tmp_path):
    from nullion.runtime_persistence import load_runtime_store

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    first = runtime.accept_builder_skill_proposal_result(
        _proposal("資料整理", "資料を読む"), actor="operator").skill
    stale = bootstrap_persistent_runtime(runtime.checkpoint_path)
    before = len(first.workflow_signals)
    assert runtime.accept_builder_skill_proposal_result(
        _proposal("資料整理", "資料を読む"), actor="operator").skill.skill_id == first.skill_id
    newest = len(runtime.store.skills[first.skill_id].workflow_signals)
    assert newest > before
    stale.checkpoint(force=True)
    restored = everything_saved(runtime.checkpoint_path)
    assert len(restored.skills[first.skill_id].workflow_signals) == newest


def test_request_tool_receipts_are_isolated_by_execution_and_store(tmp_path):
    from nullion.audit import make_audit_record
    from nullion.events import make_event
    from nullion.runtime_store import RuntimeStore, observe_runtime_records, request_runtime_records

    store, other = RuntimeStore(), RuntimeStore()
    event = make_event("tool.invocation.started", "tool", {"id": "one"})
    audit = make_audit_record("tool.invocation.started", "tool", {"id": "one"})
    with observe_runtime_records(store):
        store.add_event(event)
        other.add_event(make_event("tool.invocation.completed", "other", {}))
        with observe_runtime_records(other):
            store.add_event(make_event("other", "other", {}))
            other.add_audit_record(audit)
            assert request_runtime_records(store) == ((), ())
        store.add_audit_record(audit)
        assert request_runtime_records(store) == ([event], [audit])
    assert request_runtime_records(store) == ((), ())


def test_user_memory_change_does_not_read_all_of_history_or_resolve_a_key_per_row(tmp_path, monkeypatch):
    from nullion import runtime_persistence as db
    from nullion.memory import UserMemoryEntry, UserMemoryKind
    from nullion.runtime_store import RuntimeStore

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    entries = [UserMemoryEntry(str(i), "work", UserMemoryKind.FACT, str(i), "a") for i in range(32)]
    db.save_user_memory_entries(entries, runtime.checkpoint_path)
    calls = []
    old = db._runtime_memory_cipher_for

    def get_cipher(target):
        calls.append(target)
        return old(target)

    monkeypatch.setattr(db, "_runtime_memory_cipher_for", get_cipher)
    staged = RuntimeStore()
    for entry in entries:
        staged.add_user_memory_entry(entry)
    staged.remove_user_memory_entry(entries[0].entry_id)
    staged.add_user_memory_entry(UserMemoryEntry("1", "work", UserMemoryKind.FACT, "1", "b"))
    db.commit_builder_memory(runtime.store, runtime.checkpoint_path, entries, staged)
    assert len(calls) == 1
    saved = {row.entry_id: row.value for row in db.read_persisted_memory_entries(runtime.checkpoint_path)}
    assert len(saved) == 31 and saved["1"] == "b" and "0" not in saved


@pytest.mark.parametrize('surface', ['telegram', 'slack', 'discord'])
def test_surface_timing_receipts_are_bound_and_drained(surface):
    from tempfile import TemporaryDirectory
    from pathlib import Path
    from hypothesis import given, settings, strategies as st
    from nullion.latency_phases import record_surface_latency_timing
    from nullion.runtime_receipts import wait_runtime_receipts
    from nullion.runtime_persistence import load_runtime_store

    @settings(max_examples=10, deadline=None)
    @given(st.lists(st.sampled_from(['山', 'مساء', 'π']), min_size=1, max_size=5),
           st.booleans(), st.booleans())
    def exercise(labels, busy, missing):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "runtime.db"
            runtime = bootstrap_persistent_runtime(path)
            runtime.checkpoint()
            with sqlite3.connect(path) as db:
                if busy:
                    db.execute("BEGIN EXCLUSIVE")
                for i, label in enumerate(labels):
                    record_surface_latency_timing(
                        runtime, surface=surface, conversation_id=label, turn_id=None if missing else str(i),
                        outcome="completed", total_ms=80 + i, message_id=str(i), phases=["send:1ms"],
                        event_details={"channel_id": label})
                if busy:
                    assert not wait_runtime_receipts(runtime, timeout=.12)
            assert wait_runtime_receipts(runtime, timeout=4)
            disk = everything_saved(path)
            rows = [row for row in disk.list_conversation_events()
                    if row.get("event_type") == "conversation.latency_timing"]
            events = [e for e in disk.list_events() if e.event_type == f"{surface}.turn_timing"]
            assert len(events) == len(rows) == len(labels)
            assert {e.event_id for e in events} == {e.event_id for e in runtime.store.list_events()
                                                    if e.event_type == f"{surface}.turn_timing"}
            for row in rows:
                i = int(row["message_id"])
                assert row["conversation_id"] == labels[i]
                assert row["turn_id"] == (None if missing else str(i))
                assert row["surface"] == surface
                assert row["total_ms"] == 80 + i
            assert {e.payload["message_id"]: e.payload["channel_id"] for e in events} == {
                str(i): label for i, label in enumerate(labels)}
    exercise()
