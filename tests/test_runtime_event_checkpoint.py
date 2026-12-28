import sqlite3,threading,time
import pytest
from hypothesis import example, given, settings, strategies as st
from nullion.runtime import bootstrap_persistent_runtime
from tests.everything_saved import everything_saved, runtime_with_everything_saved
from nullion.events import make_event
from nullion.runtime_persistence import _runtime_store_file_lock

_PATIENCE = 60  # Seconds. A wait ends as soon as it can, and one save took 5 s on a busy machine.


def test_exact_event_checkpoint_preserves_other_process_events(tmp_path):
    path=tmp_path/'runtime.db';first=bootstrap_persistent_runtime(path);second=bootstrap_persistent_runtime(path)
    a=make_event('fixture.first','fixture',{'value':37});b=make_event('fixture.second','fixture',{'value':41})
    first.store.add_event(a);first.checkpoint_runtime_events((a,));second.store.add_event(b);second.checkpoint_runtime_events((b,));second.checkpoint_runtime_events((b,))
    restored=runtime_with_everything_saved(path)
    assert {event.event_id for event in restored.store.events}=={a.event_id,b.event_id}
    second.checkpoint()
    assert {event.event_id for event in everything_saved(path).events}=={a.event_id,b.event_id}


def test_event_checkpoint_has_bounded_lock_wait(tmp_path):
    path=tmp_path/'runtime.db';runtime=bootstrap_persistent_runtime(path);event=make_event('fixture','fixture',{})
    locked=threading.Event();release=threading.Event()
    def holder():
        with _runtime_store_file_lock(path):locked.set();release.wait(_PATIENCE)
    thread=threading.Thread(target=holder);thread.start();assert locked.wait(_PATIENCE)
    try:
        started=time.monotonic()
        with pytest.raises(sqlite3.OperationalError,match='locked'):runtime.checkpoint_runtime_events((event,),timeout_seconds=.05)
        assert time.monotonic()-started<.3
    finally:release.set();thread.join(_PATIENCE)
    runtime.checkpoint_runtime_events((event,));assert everything_saved(path).events[-1].event_id==event.event_id


def test_busy_cron_receipts_survive_store_refresh_without_full_snapshot(tmp_path,monkeypatch):
    from nullion.audit import make_audit_record
    from nullion.cron_delivery import checkpoint_cron_delivery_records,record_cron_delivery_chat_turn
    from nullion.runtime import PersistentRuntime
    from types import SimpleNamespace
    path=tmp_path/'runtime.db';runtime=bootstrap_persistent_runtime(path);source=runtime.store
    prior=make_event('prior','fixture',{});source.add_event(prior);runtime.checkpoint_runtime_events((prior,))
    event=make_event('cron.delivery.saved','fixture',{'cron_id':'owned'});audit=make_audit_record('cron.delivery.saved','fixture',{'cron_id':'owned'});source.add_event(event);source.add_audit_record(audit)
    turn=record_cron_delivery_chat_turn(source,SimpleNamespace(id='owned',name='Report'),conversation_id='web:owned',delivery_channel='web',delivered_text='Current value 37')
    monkeypatch.setattr(PersistentRuntime,'checkpoint',lambda *args,**kw:pytest.fail('Whole runtime checkpoint entered delivery'))
    locked=threading.Event();release=threading.Event()
    def holder():
        with _runtime_store_file_lock(path):locked.set();release.wait(_PATIENCE)
    thread=threading.Thread(target=holder);thread.start();assert locked.wait(_PATIENCE)
    try:
        started=time.monotonic();checkpoint_cron_delivery_records(runtime,store=source,events=(event,),audit_records=(audit,),conversation_events=(turn,));assert time.monotonic()-started<.4
        runtime.store=bootstrap_persistent_runtime(tmp_path/'replacement.db').store
    finally:release.set();thread.join(_PATIENCE)
    deadline=time.monotonic()+_PATIENCE
    while True:
        restored=runtime_with_everything_saved(path)
        if len(restored.store.events)==2 and restored.store.list_conversation_events('web:owned'):break
        assert time.monotonic()<deadline
        time.sleep(.03)
    assert {e.event_id for e in restored.store.events}=={prior.event_id,event.event_id}
    assert [a.record_id for a in restored.store.list_audit_records()]==[audit.record_id]
    assert restored.store.list_conversation_events('web:owned')[0]['assistant_reply']=='Current value 37'


@settings(max_examples=24, deadline=None)
@example("telegram", "東京", False, True, False)
@example("web", "نعم", True, False, True)
@given(st.sampled_from(["web", "telegram", "slack", "discord"]), st.sampled_from(["東京", "نعم", "sí"]),
       st.booleans(), st.booleans(), st.booleans())
def test_chat_receipts_stay_scoped_and_survive_retry(channel, label, full, busy, failed):
    from datetime import UTC, datetime
    from pathlib import Path
    from tempfile import TemporaryDirectory
    from types import SimpleNamespace
    from nullion.audit import make_audit_record
    from nullion.chat_operator import _checkpoint_conversation_events_after_chat_turn
    from nullion.runtime_receipts import wait_runtime_receipts
    from nullion.runtime_store import observe_runtime_records

    with TemporaryDirectory() as folder:
        path = Path(folder) / "runtime.db"
        runtime = bootstrap_persistent_runtime(path)
        conversation = channel + ":one"
        admission = make_event("fixture.admitted", "fixture", {"label": label})
        invocation = make_event("fixture.called", "fixture", {"label": label})
        audit = make_audit_record("fixture.called", "fixture", {"label": label})
        runtime.store.add_event(admission)
        base = {"event_type": "conversation.chat_turn", "created_at": datetime.now(UTC).isoformat(),
                "user_message": label, "assistant_reply": label, "turn_id": "one", "conversation_id": conversation,
                "tool_results": [{"invocation_id": "A", "status": "failed" if failed else "completed"}],
                "artifact_paths": [] if failed else ["A.png"]}
        runtime.store.add_conversation_event(base)
        runtime.store.add_conversation_event({**base, "conversation_id": "other", "turn_id": "two"})
        locked, release = threading.Event(), threading.Event()

        def holder():
            with _runtime_store_file_lock(path):
                locked.set()
                release.wait(_PATIENCE)

        with observe_runtime_records(runtime.store):
            runtime.store.add_event(invocation)
            runtime.store.add_audit_record(audit)
            if busy and not full:
                worker = threading.Thread(target=holder)
                worker.start()
                assert locked.wait(_PATIENCE)
            try:
                _checkpoint_conversation_events_after_chat_turn(
                    runtime, conversation, conversation_result=SimpleNamespace(admission_events=(admission,)),
                    full_checkpoint=full)
            finally:
                if busy and not full:
                    release.set()
                    worker.join(_PATIENCE)
            assert wait_runtime_receipts(runtime, timeout=_PATIENCE)
        saved = everything_saved(path)
        row, = saved.list_conversation_events(conversation)
        assert row["tool_results"] == base["tool_results"] and row["artifact_paths"] == base["artifact_paths"]
        assert bool(saved.list_conversation_events("other")) is full
        assert {r.event_id for r in saved.events} == {admission.event_id, invocation.event_id}
        assert [r.record_id for r in saved.list_audit_records()] == [audit.record_id]
