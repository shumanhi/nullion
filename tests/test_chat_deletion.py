"""Deleted messages are gone from the database, and no process that still holds them writes them back."""
from datetime import UTC, datetime, timedelta
import json
import sqlite3
from types import SimpleNamespace

import pytest

from nullion import chat_store as chat_store_module, cron_delivery, web_app
from nullion.chat_deletion import DELETED_DELIVERY, delete_messages
from nullion.chat_store import get_chat_store
from nullion.runtime import bootstrap_persistent_runtime

NOW = datetime(2026, 3, 10, 18, tzinfo=UTC)


@pytest.fixture
def database(tmp_path, monkeypatch):
    for name in ("HOME", "NULLION_HOME", "NULLION_DATA_DIR"):
        monkeypatch.setenv(name, str(tmp_path))
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    monkeypatch.setattr(chat_store_module, "_store", None)
    monkeypatch.setattr(chat_store_module, "_local_history_timezone", lambda: UTC)
    web_app._OLD_CHATS_DELETED.clear()
    return tmp_path / "runtime.db"


def say(runtime, words, at, chat="telegram:1", **extra):
    runtime.store.add_conversation_event({
        "event_type": "conversation.chat_turn", "conversation_id": chat, "turn_id": words, "created_at": at.isoformat(),
        "workspace_id": "workspace_admin", "user_message": f"{words}?", "assistant_reply": f"{words}!",
        "history_state": "terminal", **extra})


def saved(path, words):
    words = json.dumps(words)[1:-1]  # Letters such as "è" are escaped in the database.
    with sqlite3.connect(path) as conn:
        return [table for table in ("conversation_events", "runtime_events", "runtime_audit_records")
                for _ in conn.execute(f"SELECT 1 FROM {table} WHERE instr(payload, ?)", (words,))]


def listed(chat="telegram:1"):
    return {row["text"].rstrip("?!") for row in get_chat_store().load_messages(chat)}


def test_a_day_takes_only_its_own_messages(database):
    runtime = bootstrap_persistent_runtime(database)
    for words, days in (("avant", 2), ("jour", 1), ("après", 0)):
        say(runtime, words, NOW - timedelta(days=days))
    runtime.checkpoint()
    assert web_app._delete_chat_day(runtime, get_chat_store(), "telegram:1", "2026-03-09") == 2
    web_app._sync_runtime_chat_history_to_store(runtime, get_chat_store(), force=True)
    assert listed() == {"avant", "après"}
    assert not saved(database, "jour?") and saved(database, "avant?") and saved(database, "après?")
    assert {row["turn_id"] for row in runtime.store.list_recent_conversation_events("telegram:1")} == {"avant", "après"}


def test_a_day_is_the_day_of_the_question_in_the_persons_time_zone(database, monkeypatch):
    from zoneinfo import ZoneInfo

    monkeypatch.setattr(chat_store_module, "_local_history_timezone", lambda: ZoneInfo("Asia/Tokyo"))
    runtime = bootstrap_persistent_runtime(database)
    asked = datetime(2026, 3, 9, 14, 59, 50, tzinfo=UTC)  # 23:59:50 in Tokyo, answered after midnight.
    runtime.process_conversation_message(conversation_id="telegram:1", chat_id="1", user_message="minuit?",
                                         turn_id="minuit", received_at=asked)
    say(runtime, "minuit", asked + timedelta(seconds=20))
    say(runtime, "matin", asked + timedelta(seconds=40))
    runtime.checkpoint()
    web_app._delete_chat_day(runtime, get_chat_store(), "telegram:1", "2026-03-10")
    assert listed() == {"minuit"} and saved(database, "minuit!") and not saved(database, "matin!")


def test_another_process_does_not_write_deleted_messages_back(database):
    runtime = bootstrap_persistent_runtime(database)
    say(runtime, "parti", NOW)
    say(runtime, "reste", NOW, chat="web:b")
    runtime.checkpoint()
    other = bootstrap_persistent_runtime(database)
    web_app._delete_chat(runtime, get_chat_store().delete_conversation_permanently, "telegram:1")
    say(other, "nouveau", NOW + timedelta(minutes=1))
    other.checkpoint()
    other.checkpoint(force=True)
    runtime.checkpoint(force=True)
    for process in (runtime, other, bootstrap_persistent_runtime(database)):
        assert {row["turn_id"] for row in process.store.read_conversation_events(("conversation.chat_turn",))} == {"reste", "nouveau"}
    assert not saved(database, "parti?")


def test_the_words_leave_every_record_and_the_records_stay(database):
    runtime = bootstrap_persistent_runtime(database)
    result = runtime.process_conversation_message(conversation_id="web:a", chat_id="web:a", user_message="Geheimnis", turn_id="t")
    say(runtime, "Geheimnis", result.turn.created_at, chat="web:a", turn_id="t")
    runtime.checkpoint(force=True)
    held = runtime.store.events[:]
    assert set(saved(database, "Geheimnis")) == {"conversation_events", "runtime_events", "runtime_audit_records"}
    web_app._delete_chat(runtime, get_chat_store().clear_conversation, "web:a")
    assert not saved(database, "Geheimnis")
    runtime.store.events[:] = held  # A process with the old records in memory compares and saves all of them.
    runtime.store._saved_history = None
    runtime.checkpoint(force=True)
    assert not saved(database, "Geheimnis")
    assert runtime.store.get_conversation_turn("t").user_message == ""
    with sqlite3.connect(database) as conn:
        assert conn.execute("SELECT COUNT(*) FROM runtime_events WHERE json_extract(payload, '$.event_type') = "
                            "'conversation.message_received'").fetchone()[0] == 1


def test_a_job_still_knows_what_it_reported(database, monkeypatch):
    runtime = bootstrap_persistent_runtime(database)
    job = SimpleNamespace(id="alarm", name="Alarm", delivery_channel="telegram", delivery_target="1", workspace_id="workspace_admin")
    cron_delivery.record_cron_delivery_chat_turn(
        runtime.store, job, conversation_id="telegram:1", delivery_channel="telegram", delivery_target="1", delivered_text="Trouvé")
    runtime.checkpoint()
    web_app._delete_chat(runtime, get_chat_store().delete_conversation_permanently, "telegram:1")
    runtime = bootstrap_persistent_runtime(database)
    runtime.checkpoint(force=True)
    web_app._sync_runtime_chat_history_to_store(runtime, get_chat_store(), force=True)
    assert listed() == set()
    with sqlite3.connect(database) as conn:
        assert conn.execute("SELECT COUNT(*) FROM conversation_events WHERE json_extract(payload, '$.event_type') = ?",
                            (DELETED_DELIVERY,)).fetchone()[0] == 1
    monkeypatch.setattr(cron_delivery, "_cron_alert_delivery_mode",
                        lambda _job: cron_delivery.CRON_ALERT_DELIVERY_MODE_VERIFIED_MATCHES_ONLY)
    context = cron_delivery._cron_prior_delivery_context(job, runtime, "telegram:1")
    assert [row["report"] for row in context["receipts"]] == ["Trouvé"]


def test_the_age_limit_removes_old_chats_for_good(database, monkeypatch):
    runtime = bootstrap_persistent_runtime(database)
    say(runtime, "vieux", NOW - timedelta(days=40))
    say(runtime, "récent", NOW - timedelta(days=3))
    runtime.checkpoint()
    web_app._sync_runtime_chat_history_to_store(runtime, get_chat_store(), force=True)
    monkeypatch.setenv("NULLION_DATA_RETENTION_TYPES", "chat")
    monkeypatch.setenv("NULLION_DATA_RETENTION_DAYS", "")
    assert web_app._run_doctor_data_cleanup(runtime, now=NOW, force=True)["chat_events"] == 0
    monkeypatch.setenv("NULLION_DATA_RETENTION_DAYS", "30")
    for confirmed in ("", "60"):  # Never asked, or agreed to another age.
        monkeypatch.setenv("NULLION_CHAT_RETENTION_CONFIRMED_DAYS", confirmed)
        assert web_app._run_doctor_data_cleanup(runtime, now=NOW)["chat_events"] == 0
    assert listed() == {"récent", "vieux"}
    monkeypatch.setenv("NULLION_CHAT_RETENTION_CONFIRMED_DAYS", "30")
    assert web_app._run_doctor_data_cleanup(runtime, now=NOW)["chat_events"] == 1
    runtime = bootstrap_persistent_runtime(database)
    web_app._sync_runtime_chat_history_to_store(runtime, get_chat_store(), force=True)
    assert listed() == {"récent"} and not saved(database, "vieux?")


def test_the_age_limit_looks_once_a_day(database, monkeypatch):
    runtime = bootstrap_persistent_runtime(database)
    runtime.checkpoint()
    monkeypatch.setenv("NULLION_DATA_RETENTION_TYPES", "chat")
    monkeypatch.setenv("NULLION_DATA_RETENTION_DAYS", "30")
    monkeypatch.setenv("NULLION_CHAT_RETENTION_CONFIRMED_DAYS", "30")
    looks = []
    monkeypatch.setattr(web_app, "_delete_runtime_messages",
                        lambda *_args, **limits: looks.append(limits) or SimpleNamespace(count=0, turns=(), kept=()))
    for hours in (0, 1, 5, 7):
        web_app._run_doctor_data_cleanup(runtime, now=NOW + timedelta(hours=hours))
    assert len(looks) == 2


def test_a_late_answer_goes_with_its_old_question(database, monkeypatch):
    runtime = bootstrap_persistent_runtime(database)
    asked = NOW - timedelta(days=31)
    runtime.process_conversation_message(conversation_id="telegram:1", chat_id="1", user_message="tard?",
                                         turn_id="tard", received_at=asked)
    say(runtime, "tard", asked + timedelta(days=2))
    runtime.checkpoint()
    monkeypatch.setenv("NULLION_DATA_RETENTION_TYPES", "chat")
    monkeypatch.setenv("NULLION_DATA_RETENTION_DAYS", "30")
    monkeypatch.setenv("NULLION_CHAT_RETENTION_CONFIRMED_DAYS", "30")
    assert web_app._run_doctor_data_cleanup(runtime, now=NOW, force=True)["chat_events"] == 1
    web_app._sync_runtime_chat_history_to_store(runtime, get_chat_store(), force=True)
    assert listed() == set() and not saved(database, "tard?")


def wait_for_a_yes(runtime, chat, at, key):
    from nullion.approvals import create_approval_request
    from nullion.suspended_turns import SuspendedTurn
    from dataclasses import replace

    request = replace(create_approval_request(requested_by="operator", action="use_tool", resource="email_send"), approval_id=key)
    runtime.store.add_approval_request(request)
    runtime.store.add_suspended_turn(SuspendedTurn(approval_id=key, conversation_id=chat, chat_id=None, message=f"{key}?",
                                                   request_id=None, message_id=None, created_at=at))


def test_requests_of_a_deleted_chat_or_day_end(database):
    from nullion.approvals import ApprovalStatus

    runtime = bootstrap_persistent_runtime(database)
    say(runtime, "jour", NOW - timedelta(days=1))
    wait_for_a_yes(runtime, "telegram:1", NOW - timedelta(days=1), "hier")
    wait_for_a_yes(runtime, "telegram:1", NOW, "aujourdhui")
    wait_for_a_yes(runtime, "web:b", NOW, "ailleurs")
    runtime.checkpoint()
    web_app._delete_chat_day(runtime, get_chat_store(), "telegram:1", "2026-03-09")
    assert {held.approval_id for held in runtime.store.list_suspended_turns()} == {"aujourdhui", "ailleurs"}
    web_app._delete_chat(runtime, get_chat_store().delete_conversation_permanently, "telegram:1")
    runtime = bootstrap_persistent_runtime(database)
    assert [held.approval_id for held in runtime.store.list_suspended_turns()] == ["ailleurs"]
    assert runtime.store.get_approval_request("hier").status is ApprovalStatus.DENIED
    assert runtime.store.get_approval_request("ailleurs").status is ApprovalStatus.PENDING


def test_a_deleted_chat_takes_messages_without_a_readable_time(database):
    runtime = bootstrap_persistent_runtime(database)
    say(runtime, "sans", NOW)
    runtime.store.conversation_events[-1]["created_at"] = "?"
    runtime.checkpoint(force=True)
    web_app._delete_chat(runtime, get_chat_store().delete_conversation_permanently, "telegram:1")
    assert not saved(database, "sans?")


def test_a_yes_to_an_age_ends_with_the_setting(database, monkeypatch, tmp_path):
    from fastapi.testclient import TestClient
    from nullion.tools import ToolRegistry

    for name, value in (("DATA_RETENTION_DAYS", ""), ("DATA_RETENTION_TYPES", ""), ("CHAT_RETENTION_CONFIRMED_DAYS", ""),
                        ("ENV_FILE", str(tmp_path / "test.env"))):
        monkeypatch.setenv(f"NULLION_{name}", value)
    client = TestClient(web_app.create_app(bootstrap_persistent_runtime(database), None, ToolRegistry()))

    def save(days, types, **agreed):
        assert client.post("/api/config", json={"data_retention_days": days, "data_retention_types": types, **agreed}).status_code == 200
        config = client.get("/api/config").json()
        assert config["data_retention_types"] == types
        return config["chat_retention_confirmed_days"]

    assert save(30, ["chat"]) == ""
    assert save(30, ["chat"], chat_retention_confirmed=True) == "30"
    assert save(30, ["chat"]) == "30"  # Another setting was saved.
    assert save("", ["chat"]) == "" and save(30, ["chat"]) == ""
    assert save(30, ["chat"], chat_retention_confirmed=True) == "30"
    assert save(30, []) == "" and save(30, ["chat"]) == ""
    assert save(30, ["chat"], chat_retention_confirmed=True) == "30"
    assert save(60, ["chat"]) == "" and save(30, ["chat"]) == ""


def test_a_busy_database_deletes_nothing(database, monkeypatch):
    runtime = bootstrap_persistent_runtime(database)
    say(runtime, "reste", NOW)
    runtime.checkpoint()
    web_app._sync_runtime_chat_history_to_store(runtime, get_chat_store(), force=True)

    def busy(*_args, **_limits):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr("nullion.chat_deletion.delete_messages", busy)
    with pytest.raises(sqlite3.OperationalError):
        web_app._delete_chat(runtime, get_chat_store().delete_conversation_permanently, "telegram:1")
    assert listed() == {"reste"}


def test_a_database_without_deletions_does_not_change(database):
    runtime = bootstrap_persistent_runtime(database)
    say(runtime, "reste", NOW)
    runtime.checkpoint()
    assert delete_messages(database, lambda _moment: False).count == 0
    with sqlite3.connect(database) as conn:
        assert not conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'deleted_messages' OR type = 'trigger'").fetchall()


def test_a_waiting_alert_run_of_a_deleted_chat_does_not_look_like_nothing_found(database, monkeypatch):
    from nullion import cron_scheduler_state, crons, tracker_status

    runtime = bootstrap_persistent_runtime(database)
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", database)
    job = crons.CronJob(id="alarm", name="Alarm", schedule="0 8 * * *", task="Date due", last_result="running",
                        last_run=NOW.isoformat(), artifact_delivery_options={"alert_delivery_mode": "verified_matches_only"})
    assert crons._save_crons_db([job])
    tracker_status.start_check(database, job, "run")
    assert cron_scheduler_state.pause_scheduled_run(database, job, "run")
    say(runtime, "alarm", NOW)
    wait_for_a_yes(runtime, "telegram:1", NOW, "alarm")
    runtime.checkpoint()
    web_app._delete_chat(runtime, get_chat_store().delete_conversation_permanently, "telegram:1")
    assert runtime.store.list_suspended_turns() == []
    saved_job, = cron_scheduler_state.load_jobs(database)
    assert saved_job.last_result == "waiting_for_approval"
    status = tracker_status.tracker_statuses(database, [saved_job], reconcile=False)["alarm"]
    assert (status["last_outcome"], status["no_match_checks_24h"]) == ("waiting_for_approval", 0)


def test_the_shown_question_goes_too_also_where_an_earlier_version_deleted_something(database):
    from nullion.turn_dispatch_choices import record_shown_reply

    runtime = bootstrap_persistent_runtime(database)
    say(runtime, "ancien", NOW, chat="telegram:0")
    say(runtime, "parti", NOW)
    record_shown_reply(runtime.store, "telegram:1", "parti", "答え parti\n\n1. 圧縮する")
    runtime.checkpoint()
    delete_messages(database, conversation_ids=["telegram:0"])
    with sqlite3.connect(database) as conn:
        made, = conn.execute("SELECT sql FROM sqlite_master WHERE name = 'refuse_deleted_messages'").fetchone()
        assert ", 'conversation.reply_shown'" in made
        conn.execute("DROP TRIGGER refuse_deleted_messages")
        conn.execute(made.replace(", 'conversation.reply_shown'", ""))
    other = bootstrap_persistent_runtime(database)
    web_app._delete_chat(runtime, get_chat_store().delete_conversation_permanently, "telegram:1")
    say(other, "nouveau", NOW + timedelta(minutes=1))
    other.checkpoint(force=True)
    assert not saved(database, "答え parti") and saved(database, "nouveau!")
    assert not other.store.read_conversation_events(("conversation.reply_shown",))
