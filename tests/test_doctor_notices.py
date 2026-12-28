"""One rule decides which Doctor findings reach a person, on every surface."""
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from nullion.doctor_notices import DoctorAnnouncer, doctor_notice, finding_facts, needs_you, notice_text
from nullion.health import HealthIssueType
from nullion.runtime import bootstrap_persistent_runtime, report_health_issue
from nullion.runtime_persistence import load_runtime_store
from nullion.runtime_store import RuntimeStore

SECRET = "秘密の質問;source=web_app;stage=typing_indicator"


def _report(origin, issue=HealthIssueType.ISSUE, **details):
    store = RuntimeStore()
    report_health_issue(store, issue, origin, "Something happened.", details)
    return store, store.list_doctor_actions()[0]


@pytest.mark.parametrize("source,details", [
    ("telegram_app", {"source": "telegram_app", "stage": "typing_indicator", "detail": "TimedOut"}),
    ("web_app", {"source": "web_app", "elapsed_seconds": 45}),
    ("telegram_chat", {"source": "telegram_chat", "detail": "HTTP 503"}),
    ("manual_cron", {"recommendation_code": "monitor_manual_cron"}),
    ("research_budget", {"recommendation_code": "research_budget_paused"}),
])
def test_what_was_already_told_or_needs_nobody_is_only_noted(source, details):
    _store, action = _report(source, HealthIssueType.ERROR, **details)
    notice = doctor_notice(action)
    assert not notice.push and not notice.needs_you and not needs_you(action)
    assert notice.title and notice.happened


@pytest.mark.parametrize("stage", ["reply_dropped", "reply_delivery", "ack_delivery"])
def test_a_lost_answer_is_always_told_without_what_the_person_wrote(stage):
    store, action = _report("telegram_app", source="telegram_app", stage=stage, chat_id="77", message_text=SECRET)
    notice = doctor_notice(action)
    assert notice.push and notice.needs_you
    assert "秘密" not in repr(action) + repr(store.list_doctor_signals()) + repr(store.list_doctor_recommendations())
    assert "77" not in notice_text(notice) and "telegram_app" not in notice_text(notice)


def test_a_member_text_in_an_old_record_cannot_hide_a_lost_answer():
    action = {"status": "pending", "recommendation_code": "review_doctor_route", "severity": "high", "reason":
              f"health_alert routed to doctor;issue_type=issue;source=telegram_app;chat_id=77;message_text={SECRET}"
              ";source=telegram_app;stage=reply_dropped"}
    assert finding_facts(action)["stage"] == "reply_dropped"
    assert doctor_notice(action).push
    assert "秘密" not in notice_text(doctor_notice(action))


@pytest.mark.parametrize("severity", ["medium", "high", "critical", ""])
def test_an_unknown_finding_is_told(severity):
    notice = doctor_notice({"recommendation_code": "未知", "severity": severity, "summary": "要確認"})
    assert notice.push and notice.needs_you and "要確認" in notice.happened


def test_every_choice_is_numbered_and_does_what_it_says():
    from nullion import telegram_app

    codes = ["model_api_unreachable", "model_auth_failed", "model_quota_exhausted", "slack_bot_unreachable",
             "discord_bot_unreachable", "telegram_bot_unreachable", "plugin_unreachable", "investigate_stall",
             "investigate_timeout", "repair_missing_capsule_reference", "runtime_storage_issue", "unknown"]
    for code in codes:
        notice = doctor_notice({"recommendation_code": code, "summary": "x"})
        text = notice_text(notice)
        assert notice.choices[-1][1] == "dismiss"
        for index, (label, command, effect) in enumerate(notice.choices, 1):
            assert f"{index}. {label}: {effect}" in text
            assert command == "dismiss" or command in telegram_app._CALLBACK_ACTION_CODES


def test_details_and_sent_mark_survive_a_status_change():
    store, action = _report("telegram_app", source="telegram_app", stage="reply_dropped", chat_id="77")
    store.update_doctor_action({**action, "announced_at": "2026-12-26T00:00:00+00:00"})
    bare = {key: value for key, value in action.items() if key not in {"details", "announced_at"}}
    store.update_doctor_action({**bare, "status": "in_progress"})
    saved = store.get_doctor_action(action["action_id"])
    assert saved["details"]["stage"] == "reply_dropped" and saved["announced_at"]


class Sender:
    def __init__(self, *results):
        self.results, self.sent = list(results), []

    def __call__(self, action, notice):
        self.sent.append(notice.title)
        result = self.results.pop(0) if self.results else True
        if isinstance(result, Exception):
            raise result
        return result


@pytest.fixture
def runtimes(tmp_path):
    """Two programs, such as Telegram and Web, on one saved database."""
    path = tmp_path / "runtime.db"
    telegram, web = bootstrap_persistent_runtime(path), bootstrap_persistent_runtime(path)
    telegram.checkpoint(force=True)
    assert _announcer(path, Sender()).run() == 0
    return path, telegram, web


def _lose(runtime, **details):
    details = details or {"source": "telegram_app", "stage": "reply_dropped", "chat_id": "77"}
    runtime.report_health_issue(issue_type=HealthIssueType.ISSUE, source="telegram_app", message="Lost.", details=details)
    return runtime.store.list_doctor_actions()[-1]["action_id"]


def _saved(path, action_id):
    return load_runtime_store(path).get_doctor_action(action_id)


def _announcer(path, sender):
    return DoctorAnnouncer(path, settings=None, send=sender)


def test_a_finding_of_another_program_is_sent_and_survives_the_next_save(runtimes):
    path, telegram, web = runtimes
    announcer = _announcer(path, sender := Sender())
    action_id = _lose(web)
    assert announcer.run() == 1
    telegram.checkpoint(force=True)
    assert _saved(path, action_id)["announced_at"]
    assert len(sender.sent) == 1


def test_a_sent_notice_stays_sent_after_saves_and_a_restart(runtimes):
    path, telegram, web = runtimes
    action_id = _lose(web)
    telegram.checkpoint(force=True)
    sender = Sender()
    assert _announcer(path, sender).run() == 1
    for runtime in (web, telegram, web):
        runtime.checkpoint(force=True)
    assert _saved(path, action_id)["announced_at"]
    assert _announcer(path, sender).run() == 0


def test_a_closed_notice_is_not_opened_again_by_another_program(runtimes):
    path, telegram, web = runtimes
    action_id = _lose(web)
    telegram.checkpoint(force=True)
    web.cancel_doctor_action(action_id, reason="closed")
    telegram.store.update_doctor_action(telegram.store.get_doctor_action(action_id))
    telegram.checkpoint(force=True)
    assert _saved(path, action_id)["status"] == "cancelled"
    assert telegram.store.get_doctor_action(action_id)["status"] == "cancelled"
    assert _announcer(path, Sender()).run() == 0


def test_the_same_fault_after_a_closed_one_is_a_new_finding(runtimes):
    path, telegram, web = runtimes
    action_id = _lose(telegram)
    telegram.cancel_doctor_action(action_id, reason="closed")
    assert _lose(web) == action_id
    saved = {action["action_id"]: action["status"] for action in load_runtime_store(path).list_doctor_actions()}
    assert saved == {action_id: "cancelled", f"{action_id}-2": "pending"}
    telegram.checkpoint(force=True)
    web.checkpoint(force=True)
    assert {action["action_id"] for action in load_runtime_store(path).list_doctor_actions()} == set(saved)
    sender = Sender()
    assert _announcer(path, sender).run() == 1
    assert _announcer(path, sender).run() == 0


def test_the_same_open_fault_in_two_programs_is_one_finding(runtimes):
    path, telegram, web = runtimes
    assert _lose(telegram) == _lose(web)
    assert len(load_runtime_store(path).list_doctor_actions()) == 1


def test_a_finding_from_before_the_first_start_is_not_told_again(tmp_path):
    path = tmp_path / "runtime.db"
    runtime = bootstrap_persistent_runtime(path)
    _lose(runtime)
    sender = Sender()
    announcer = _announcer(path, sender)
    assert announcer.run() == 0
    runtime.cancel_doctor_action(runtime.store.list_doctor_actions()[0]["action_id"], reason="closed")
    _lose(runtime)
    assert announcer.run() == 1
    assert _announcer(path, sender).run() == 0


def test_a_removed_finding_does_not_come_back(runtimes):
    path, telegram, web = runtimes
    action_id = _lose(web)
    telegram.checkpoint(force=True)
    assert web.store.remove_doctor_action(action_id)
    web.checkpoint(force=True)
    assert _saved(path, action_id) is None
    telegram.checkpoint(force=True)
    web.checkpoint(force=True)
    assert _saved(path, action_id) is None


def test_a_long_time_without_a_connection_loses_nothing(runtimes):
    path, _telegram, web = runtimes
    _lose(web)
    sender = Sender(*[ConnectionError("offline")] * 20)
    announcer, now = _announcer(path, sender), datetime.now(UTC)
    assert announcer.run(now=now) == 0
    assert announcer.run(now=now + timedelta(seconds=10)) == 0 and len(sender.sent) == 1
    for _ in range(19):
        now += timedelta(hours=2)
        assert announcer.run(now=now) == 0
    assert announcer.run(now=now + timedelta(hours=2)) == 1
    assert len(sender.sent) == 21


def test_a_refused_notice_is_not_tried_forever(runtimes):
    path, _telegram, web = runtimes
    _lose(web)
    sender = Sender(*[False] * 9)
    announcer = _announcer(path, sender)
    assert [announcer.run() for _ in range(5)] == [0] * 5
    assert len(sender.sent) == 3


def test_a_short_outage_and_an_old_finding_are_not_sent(runtimes):
    path, _telegram, web = runtimes
    _lose(web, recommendation_code="model_api_unreachable")
    now = datetime.now(UTC)
    assert _announcer(path, Sender()).run(now=now + timedelta(minutes=2)) == 0
    assert _announcer(path, Sender()).run(now=now + timedelta(days=2)) == 0
    assert _announcer(path, Sender()).run(now=now + timedelta(minutes=11)) == 1


def test_two_lost_answers_in_one_chat_are_two_findings():
    from nullion import telegram_app

    store = RuntimeStore()
    runtime = SimpleNamespace(report_health_issue=lambda **kwargs: report_health_issue(store, **kwargs))
    for _ in range(2):
        telegram_app._report_runner_health_issue(
            runtime, issue_type=HealthIssueType.ISSUE, message="Lost.", chat_id="77", text=SECRET, stage="reply_dropped")
    assert len(store.list_doctor_actions()) == 2
