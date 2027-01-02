"""A saved paused request lives only as long as something can continue it."""
import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
import json
import sqlite3

from cryptography.fernet import Fernet
import pytest

from nullion import chat_row_encryption
from nullion.agent_turn_limits import AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND
from nullion.approval_decisions import approve_request_with_mode
from nullion.approval_resume import claim_approval_resume, clean_up_requests, tracks_approval_resume
from nullion.approvals import ApprovalStatus, create_approval_request
from nullion.runtime import bootstrap_persistent_runtime
from nullion.runtime_checkpoints import wait_runtime_checkpoints
from nullion.suspended_turns import SuspendedTurn


def _saved(path):
    with sqlite3.connect(path) as connection:
        return {key for key, in connection.execute("SELECT item_key FROM runtime_suspended_turns")}


def _pause(runtime, *, card=True, key=None, context=None, created_at=None, **fields):
    approval = create_approval_request(requested_by="web:a", action="use_tool", resource="email_send", context=context)
    if card:
        runtime.store.add_approval_request(approval)
    key = key or approval.approval_id
    runtime.store.add_suspended_turn(SuspendedTurn(
        key, "web:a", None, "/chat 確認。", None, None, created_at or datetime.now(UTC),
        messages_snapshot=[{"role": "user", "content": "確認。"}], pending_tool_calls=[], **fields))
    runtime.checkpoint(force=True)
    return key


def test_a_denied_request_goes_away_and_another_process_does_not_save_it_again(tmp_path):
    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    key = _pause(runtime)
    other = bootstrap_persistent_runtime(path)
    runtime.deny_approval_request(key)
    assert key not in _saved(path) and runtime.store.get_suspended_turn(key) is None
    other.checkpoint(force=True)
    assert key not in _saved(path) and other.store.get_suspended_turn(key) is None


def test_a_denied_delegated_request_stays_until_its_dispatcher_has_settled_the_task(tmp_path):
    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    key = _pause(runtime, task_id="task", group_id="group")
    runtime.deny_approval_request(key)
    assert key in _saved(path)
    runtime.store.remove_suspended_turn(key)
    runtime.checkpoint(force=True)
    assert key not in _saved(path)


def test_an_answered_question_does_not_come_back_but_the_next_one_is_saved(tmp_path):
    """A question of a task has no card, so only the task itself says that it ended."""
    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    question = dict(card=False, key="task:1", task_id="1", group_id="group", resume_token={"reason": "user_input"})
    _pause(runtime, **question)
    runtime.store.remove_suspended_turn("task:1")
    runtime.checkpoint(force=True)
    assert not _saved(path)
    _pause(runtime, **question)
    assert _saved(path) == {"task:1"}


def test_an_allowed_request_that_is_not_saved_yet_stays_until_its_run(tmp_path):
    """The decision can reach the database before the request itself."""
    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    approval = create_approval_request(requested_by="web:a", action="use_tool", resource="email_send")
    key = approval.approval_id
    runtime.store.add_approval_request(approval)
    approve_request_with_mode(runtime, key, mode="once", source="test")
    runtime.store.add_suspended_turn(SuspendedTurn(key, "web:a", None, "/chat 確認。", None, None, datetime.now(UTC)))
    runtime.checkpoint()
    assert key in _saved(path)

    # After another process claimed and finished it, an old copy here must not bring it back.
    other = bootstrap_persistent_runtime(path)
    assert claim_approval_resume(other, key)
    other.store.remove_suspended_turn(key)
    other.checkpoint(force=True)
    runtime.checkpoint(force=True)
    assert key not in _saved(path) and runtime.store.get_suspended_turn(key) is None


@pytest.mark.parametrize("fails", [False, True])
def test_the_saved_request_is_there_during_its_one_run_and_gone_after_it(tmp_path, fails):
    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    key = _pause(runtime)
    approve_request_with_mode(runtime, key, mode="once", source="test")
    assert key in _saved(path)
    during = []

    @tracks_approval_resume
    def resume(runtime):
        assert claim_approval_resume(runtime, key)
        runtime.checkpoint(force=True)
        during.append(runtime.store.get_suspended_turn(key) is not None)
        if fails:
            raise RuntimeError("the run broke")

    if fails:
        with pytest.raises(RuntimeError):
            resume(runtime)
    else:
        resume(runtime)
    wait_runtime_checkpoints(runtime)
    assert during == [True] and key not in _saved(path)


@pytest.mark.parametrize("known_key", [True, False])
def test_every_path_reads_an_encrypted_request(tmp_path, monkeypatch, known_key):
    """This version still writes them readable. The next one needs a version before it that can read them."""
    monkeypatch.setenv("NULLION_KEY_STORAGE", "local")
    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    own_key = chat_row_encryption._cipher(path)
    denied, allowed = _pause(runtime), _pause(runtime)
    expected = runtime.store.get_suspended_turn(allowed)
    cipher = own_key if known_key else Fernet(Fernet.generate_key())
    with sqlite3.connect(path) as connection:
        for key, raw in connection.execute("SELECT item_key,payload FROM runtime_suspended_turns").fetchall():
            row = json.loads(raw)
            visible = {name: row.pop(name) for name in ("approval_id", "created_at")}
            token = cipher.encrypt(json.dumps(row).encode()).decode()
            connection.execute("UPDATE runtime_suspended_turns SET payload=? WHERE item_key=?",
                               (json.dumps({**visible, "encrypted_text_v1": token}, sort_keys=True), key))
    reopened = bootstrap_persistent_runtime(path)
    reopened.deny_approval_request(denied)
    assert denied not in _saved(path)
    approve_request_with_mode(reopened, allowed, mode="once", source="test")
    assert reopened.store.get_suspended_turn(allowed) == (expected if known_key else None)


@pytest.mark.parametrize("name", ["runtime.db", "runtime.json"])
def test_a_card_without_an_answer_for_30_days_expires(tmp_path, name):
    path = tmp_path / name
    runtime = bootstrap_persistent_runtime(path)
    now = datetime.now(UTC)
    cards = {label: create_approval_request(requested_by="web:a", action="use_tool", resource="email_send")
             for label in ("old", "recent", "old card with new progress", "old, no request")}
    ids = {label: approval.approval_id for label, approval in cards.items()}
    for label, approval in cards.items():
        age = 29 if label == "recent" else 31
        runtime.store.add_approval_request(replace(approval, created_at=now - timedelta(days=age)))
        if label != "old, no request":
            progress = 1 if label == "old card with new progress" else age
            runtime.store.add_suspended_turn(SuspendedTurn(
                approval.approval_id, "web:a", None, "/chat 確認。", None, None, now - timedelta(days=progress)))
    runtime.checkpoint(force=True)

    # An Allow that comes before Doctor's next check is refused.
    with pytest.raises(ValueError, match="expired"):
        approve_request_with_mode(runtime, ids["old"], mode="once", source="test")
    assert runtime.store.get_suspended_turn(ids["old"]) is None and not runtime.store.list_permission_grants()

    started = bootstrap_persistent_runtime(path)
    clean_up_requests(started)
    status = {label: started.store.get_approval_request(key).status for label, key in ids.items()}
    assert status == {"old": ApprovalStatus.DENIED, "old, no request": ApprovalStatus.DENIED,
                      "recent": ApprovalStatus.PENDING, "old card with new progress": ApprovalStatus.PENDING}
    assert set(started.store.suspended_turns) == {ids["recent"], ids["old card with new progress"]}


def test_an_expired_research_pause_closes_like_a_no(tmp_path):
    from nullion.agent_turn_limits import store_budget_approval

    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    key = store_budget_approval(
        runtime, conversation_id="web:a", message="確認。", messages_snapshot=[], current_max_iterations=4,
        tool_result_count=1, context={"research_budget": {"reason": "research_deadline"}},
        resume_state={"research_execution": {"fixture": 1}}, doctor_reason="research_deadline")
    old = datetime.now(UTC) - timedelta(days=31)
    runtime.store.add_approval_request(replace(runtime.store.get_approval_request(key), created_at=old))
    runtime.store.add_suspended_turn(replace(runtime.store.get_suspended_turn(key), created_at=old))
    runtime.checkpoint(force=True)
    started = bootstrap_persistent_runtime(path)
    assert clean_up_requests(started) == (1, 0)
    assert started.store.get_approval_request(key).status is ApprovalStatus.DENIED
    assert key not in _saved(path)


def _job(path, job_id, last_run, last_result="ok"):
    from nullion.crons import _CRON_COLLECTION, _ensure_cron_table

    job = {"id": job_id, "name": job_id, "schedule": "0 9 * * *", "task": "確認。", "enabled": True,
           "last_run": last_run.isoformat(), "last_result": last_result}
    with sqlite3.connect(path) as connection:
        _ensure_cron_table(connection)
        connection.execute("INSERT INTO reminders_crons (collection,item_key,payload,updated_at) VALUES (?,?,?,?)",
                           (_CRON_COLLECTION, job_id, json.dumps(job), last_run.isoformat()))


def test_the_clean_up_removes_only_old_requests_that_nothing_can_continue(tmp_path):
    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    now = datetime.now(UTC)
    old = now - timedelta(days=2)
    _job(path, "ran again", now - timedelta(hours=1))
    _job(path, "same run", old - timedelta(minutes=1))
    _job(path, "runs now", now, "running")

    def run_of(job_id):
        return {"trigger_flow": {"scheduled_task_run": True, "cron_id": job_id}}

    def limit_of(job_id):
        return {"execution_scope": "scheduled_run", "cron_id": job_id}

    def decided(status, at):
        key = _pause(runtime, created_at=old)
        runtime.store.add_approval_request(replace(
            runtime.store.get_approval_request(key), status=status, decided_at=at))
        return key

    def job_card(context, created_at=old):
        """Continue or Stop at the limit of one run."""
        key = _pause(runtime, created_at=created_at, context=context)
        runtime.store.add_approval_request(replace(
            runtime.store.get_approval_request(key), request_kind=AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND))
        return key

    without_zone = _pause(runtime, created_at=old)
    runtime.store.add_suspended_turn(replace(
        runtime.store.get_suspended_turn(without_zone), created_at=old.replace(tzinfo=None)))
    # A newer run doesn't always ask again, so an approval of a job waits for its answer.
    kept = {_pause(runtime, created_at=old), decided(ApprovalStatus.APPROVED, now), without_zone,
            _pause(runtime, created_at=old, context=run_of("ran again")),
            _pause(runtime, created_at=old, context=run_of("deleted")),
            job_card(limit_of("same run")), job_card(limit_of("runs now")), job_card(limit_of("ran again"), created_at=now), _pause(runtime, card=False)}
    replaced = {job_card(limit_of("ran again")), job_card(limit_of("deleted"))}
    left_task = _pause(runtime, created_at=old, task_id="2", group_id="group")
    ended = {decided(ApprovalStatus.DENIED, old), decided(ApprovalStatus.APPROVED, old), left_task,
             _pause(runtime, card=False, created_at=old),
             _pause(runtime, card=False, created_at=old, key="task:1", task_id="1", group_id="group")}
    runtime.checkpoint(force=True)
    assert _saved(path) == kept | replaced | ended

    started = bootstrap_persistent_runtime(path)
    assert _saved(path) == kept | replaced | ended
    assert clean_up_requests(started) == (len(replaced) + 1, len(ended))
    assert _saved(path) == kept == set(started.store.suspended_turns)
    # A card without its request must not start the old action either.
    assert {started.store.get_approval_request(key).status for key in replaced | {left_task}} == {ApprovalStatus.DENIED}
    assert clean_up_requests(started) == (0, 0)
    runtime.checkpoint(force=True)
    assert _saved(path) == kept


def test_a_card_that_another_process_has_just_allowed_is_not_closed(tmp_path):
    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    old = datetime.now(UTC) - timedelta(days=2)
    key = _pause(runtime, created_at=old, task_id="1", group_id="group")
    doctor = bootstrap_persistent_runtime(path)
    approve_request_with_mode(runtime, key, mode="once", source="test")
    clean_up_requests(doctor)
    assert key in _saved(path)
    assert bootstrap_persistent_runtime(path).store.get_approval_request(key).status is ApprovalStatus.APPROVED


def test_doctor_cleans_up_once_an_hour_and_sends_no_message(tmp_path, monkeypatch):
    from nullion import health_monitor

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    key = _pause(runtime, card=False, created_at=datetime.now(UTC) - timedelta(days=2))
    clock = [10_000.0]
    monkeypatch.setattr(health_monitor.time, "monotonic", lambda: clock[0])
    monitor = health_monitor.HealthMonitor(runtime=runtime)
    asyncio.run(monitor._run_all_probes())
    assert key not in _saved(tmp_path / "runtime.db")
    second = _pause(runtime, card=False)
    # It gets old after it was saved. An ended one that was never saved counts as an old copy and is dropped at once.
    runtime.store.add_suspended_turn(replace(
        runtime.store.get_suspended_turn(second), created_at=datetime.now(UTC) - timedelta(days=2)))
    runtime.checkpoint(force=True)
    clock[0] += 60 * 60 - 1
    asyncio.run(monitor._run_all_probes())
    assert second in _saved(tmp_path / "runtime.db")
    clock[0] += 1
    asyncio.run(monitor._run_all_probes())
    assert second not in _saved(tmp_path / "runtime.db")
    assert not runtime.store.list_doctor_actions() and not runtime.store.list_doctor_signals()


def _delete_job(path, job_id):
    with sqlite3.connect(path) as connection:
        connection.execute("DELETE FROM reminders_crons WHERE item_key=?", (job_id,))


def test_the_card_of_a_deleted_task_closes_at_once_and_stays_closed(tmp_path, monkeypatch):
    from nullion import crons
    from nullion.approval_decisions import TASK_DELETED_REASON
    from nullion.approval_resume import close_cards
    from nullion.scheduled_budget import _current_job

    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    monkeypatch.setattr(crons, "get_cron", lambda key, **_: _current_job(runtime, key))
    for job_id in ("gone", "here"):
        _job(path, job_id, datetime.now(UTC) - timedelta(hours=1))

    def deletion_of(job_id):
        return _pause(runtime, context={"tool_name": "delete_cron", "scheduler_target": {"id": job_id, "name": job_id}})

    def limit_of(job_id):
        key = _pause(runtime, context={"execution_scope": "scheduled_run", "cron_id": job_id})
        runtime.store.add_approval_request(replace(
            runtime.store.get_approval_request(key), request_kind=AGENT_TURN_LIMIT_EXTENSION_REQUEST_KIND))
        return key

    gone = {deletion_of("gone"), limit_of("gone")}
    # A card without a saved target was never about a known task. Other approvals of a deleted job's run wait for their answer.
    kept = {deletion_of("here"), limit_of("here"), _pause(runtime), _pause(runtime, context={
        "tool_name": "delete_cron", "tool_arguments": {"id": "unknown"}}),
        _pause(runtime, context={"trigger_flow": {"scheduled_task_run": True, "cron_id": "gone"}})}
    runtime.checkpoint(force=True)
    assert close_cards(runtime) == 0
    _delete_job(path, "gone")
    assert close_cards(runtime) == len(gone) and close_cards(runtime) == 0
    assert _saved(path) == kept
    started = bootstrap_persistent_runtime(path)
    for key in gone:
        card = started.store.get_approval_request(key)
        assert (card.status, card.decision_reason) == (ApprovalStatus.DENIED, TASK_DELETED_REASON)
        with pytest.raises(ValueError, match="already deleted"):
            approve_request_with_mode(started, key, mode="once", source="test", allow_redecide_denied=True)
    assert all(started.store.get_approval_request(key).status is ApprovalStatus.PENDING for key in kept)
    assert not started.store.list_permission_grants()


def test_a_process_that_has_not_seen_the_closed_card_cannot_allow_it(tmp_path, monkeypatch):
    from nullion import crons
    from nullion.approval_resume import close_cards

    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    key = _pause(runtime, context={"tool_name": "delete_cron", "scheduler_target": {"id": "gone", "name": "日次"}})
    other = bootstrap_persistent_runtime(path)
    monkeypatch.setattr(crons, "get_cron", lambda *_, **__: None)
    assert close_cards(runtime) == 1
    with pytest.raises(ValueError, match="already deleted"):
        approve_request_with_mode(other, key, mode="once", source="test")
    assert not other.store.list_permission_grants()


def test_the_card_of_a_deleted_tracker_closes_but_not_while_it_cannot_be_read(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from nullion import live_tracking_tools
    from nullion.approval_resume import close_cards

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    key = _pause(runtime, context={"tool_name": "delete_live_tracker", "live_tracker_target": {"id": "t1", "name": "Concierto"}})
    saved = {"t1": {"id": "t1"}}

    def busy(_):
        raise sqlite3.OperationalError("database is locked")
    for read, closed in ((saved.get, 0), (busy, 0), ({}.get, 1)):
        monkeypatch.setattr(live_tracking_tools, "tracker_store_for_registry", lambda _, read=read: SimpleNamespace(get=read))
        assert close_cards(runtime) == closed
    assert runtime.store.get_approval_request(key).status is ApprovalStatus.DENIED


def test_doctor_looks_for_deleted_tasks_every_round_and_for_the_rest_once_an_hour(monkeypatch):
    from nullion import approval_resume
    from nullion.health_monitor import HealthMonitor

    calls = []
    monkeypatch.setattr(approval_resume, "clean_up_requests", lambda runtime: calls.append("all"))
    monkeypatch.setattr(approval_resume, "close_cards", lambda runtime: calls.append("deleted"))
    monitor = HealthMonitor.__new__(HealthMonitor)
    monitor._runtime, monitor._next_clean_up = object(), 0.0
    for _ in range(3):
        asyncio.run(monitor._clean_up())
    assert calls == ["all", "deleted", "deleted"]


@pytest.mark.parametrize("gone", [True, False])
@pytest.mark.parametrize("press", ["allow_once", "always_allow", "deny"])
def test_a_tap_in_telegram_on_the_card_of_a_deleted_task_says_so_and_runs_nothing(tmp_path, monkeypatch, gone, press):
    from types import SimpleNamespace

    from nullion import approval_resume, crons, telegram_app

    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    key = _pause(runtime, context={"tool_name": "delete_cron", "scheduler_target": {"id": "j1", "name": "日次"}})
    monkeypatch.setattr(crons, "get_cron", lambda *_, **__: None if gone else object())
    assert approval_resume.close_cards(runtime) == int(gone)
    shown, answered, continued = [], [], []

    async def nothing(*args, **kwargs):
        return None

    async def answer(*args, **kwargs):
        answered.append(kwargs.get("text") or args)

    async def show(message, acknowledgement, reply):
        shown.append((acknowledgement, reply))

    monkeypatch.setattr(telegram_app, "_run_typing_keepalive", nothing)
    monkeypatch.setattr(telegram_app, "_deliver_callback_action_result", show)
    monkeypatch.setattr(telegram_app, "_deliver_reply", nothing)
    monkeypatch.setattr(telegram_app, "_resume_delivery_channel_for_approval", lambda *_: continued.append(key) or "telegram")
    monkeypatch.setattr("nullion.admin_settings.telegram_settings_actor", lambda *args, **kwargs: None)
    settings = SimpleNamespace(telegram=SimpleNamespace(operator_chat_id="100001"))
    service = telegram_app.ChatOperatorService(runtime=runtime, bot_token="123456:made-up", operator_chat_id="100001", settings=settings)
    tap = SimpleNamespace(data=telegram_app._build_callback_data(kind="approval", action=press, record_id=key),
                          from_user=SimpleNamespace(id=100001), answer=answer,
                          message=SimpleNamespace(message_id=77, chat=SimpleNamespace(id=100001)))
    asyncio.run(service.on_callback_query(SimpleNamespace(callback_query=tap), None))
    if gone:
        assert [title for title, _ in shown] == ["Already deleted"] and answered
        assert runtime.store.get_approval_request(key).status is ApprovalStatus.DENIED
    assert bool(continued) is (not gone and press != "deny")
    assert not gone or not runtime.store.list_permission_grants()


@pytest.mark.parametrize("target", ["scheduler_target", "live_tracker_target"])
@pytest.mark.parametrize(("kinds", "told"), [
    ({"action": "pending"}, False), ({"action": "pending", "computation": "pending"}, True), ({"action": "pending", "fact": "verified"}, False),
    ({"action": "pending", "artifact": "blocked"}, True), ({}, False)])
def test_the_rest_of_a_message_does_not_end_without_a_word(tmp_path, monkeypatch, target, kinds, told):
    from nullion import approval_resume
    from nullion.app_deliveries import AppDeliveries

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    said = []
    monkeypatch.setattr(AppDeliveries, "share", lambda self, result, **options: said.append((result, options)) or True)
    monkeypatch.setattr(approval_resume, "deletion_target_is_gone", lambda *_: True)
    approval = create_approval_request(requested_by="web:a", action="use_tool", resource="delete_cron", context={
        "tool_name": "delete_cron", target: {"id": "j1", "name": "日次 レポート"}})
    runtime.store.add_approval_request(approval)
    goals = {str(number): {"kind": kind, "status": status, "required": False} for number, (kind, status) in enumerate(kinds.items())}
    runtime.store.add_suspended_turn(SuspendedTurn(
        approval.approval_id, "web:a", None, "/chat 削除して、計算して。", None, None, datetime.now(UTC), messages_snapshot=[],
        pending_tool_calls=[{"tool_name": "delete_cron", "workflow_checkpoint": {"outcomes": goals}}]))
    runtime.checkpoint(force=True)
    assert approval_resume.close_cards(runtime) == 1 and approval_resume.close_cards(runtime) == 0
    assert len(said) == told
    if told:
        (result, options), = said
        assert "“日次 レポート” was already deleted" in result.text and "The rest of that request isn’t done." in result.text
        # The same ID from two processes is one message.
        assert result.id == f"closed-card:{approval.approval_id}" and options["came_from"] == options["conversation_id"] == "web:a"
    assert runtime.store.get_approval_request(approval.approval_id).status is ApprovalStatus.DENIED


def test_a_failed_note_never_keeps_a_card_open(tmp_path, monkeypatch):
    from nullion import approval_resume

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    keys = [_pause(runtime, context={"scheduler_target": {"id": name, "name": name}}) for name in ("uno", "dos")]
    monkeypatch.setattr(approval_resume, "deletion_target_is_gone", lambda *_: True)
    monkeypatch.setattr(approval_resume, "_tell_what_stays_undone", lambda *_: 1 / 0)
    assert approval_resume.close_cards(runtime) == 2
    assert all(runtime.store.get_approval_request(key).status is ApprovalStatus.DENIED for key in keys)


def test_a_no_of_the_person_in_the_same_moment_needs_no_note(tmp_path, monkeypatch):
    from nullion import approval_resume

    runtime = bootstrap_persistent_runtime(tmp_path / "runtime.db")
    key = _pause(runtime, context={"scheduler_target": {"id": "j1", "name": "uno"}})
    told, close = [], type(runtime).deny_approval_request
    monkeypatch.setattr(approval_resume, "deletion_target_is_gone", lambda *_: True)
    monkeypatch.setattr(approval_resume, "_tell_what_stays_undone", lambda *args: told.append(args))
    monkeypatch.setattr(type(runtime), "deny_approval_request", lambda self, ident, **_: close(self, ident, actor="operator"))
    approval_resume.close_cards(runtime)
    assert not told and runtime.store.get_approval_request(key).status is ApprovalStatus.DENIED
