"""A message carries the person's own trackers, jobs and reminders that it names, and nothing else."""
from collections import Counter
from datetime import UTC, datetime, timedelta
import json
import time
from types import SimpleNamespace

import pytest

from nullion import crons, known_items
from nullion.known_items import KnownItem, items_named_in, known_items_context
from nullion.live_tracking import LiveTrackerStore
from nullion.reminders import ReminderRecord

PAGE = "https://example.org/events/731"
# Enough earlier questions to know which words this person uses all the time.
PAST = (100, Counter({"ticket": 20, "the": 60, "bitte": 30}), Counter({"and": 80}))


def named(message, *names, past=PAST):
    return [item.name for item in items_named_in([KnownItem("live tracker", name, "active") for name in names], message, past=past)]


NEW_CHAT = (0, Counter(), Counter())


@pytest.mark.parametrize("message,name", [
    ("where is the velvet comet link?", "Velvet Comet NYE tickets"),
    ("wo ist bitte der Link zum Samtkomet Ball", "Samtkomet Ball Karten"),
    ("где ссылка на бархатный бал", "Бархатный бал, билеты"),
    ("天鵝絨彗星的連結在哪裡", "天鵝絨彗星門票"),
    ("ベルベット彗星のリンクは？", "ベルベット彗星 チケット"),
])
def test_two_words_of_the_name_are_enough_in_any_language(message, name):
    assert named(message, name, "Harbor ferry times") == [name]


@pytest.mark.parametrize("message,name", [
    ("any ticket for the comet?", "Velvet Comet New Year ticket party"),  # One word, and one this person always uses.
    ("comet and harbor", "Comet and ferry"),                   # "and" stands in most replies.
    ("天鵝絨的衣服在哪買", "天鵝絨彗星門票"),                      # One word, although two of its pairs match.
    ("ごみ袋を買ってください", "パスポートの更新を教えてください"),     # Only the polite ending.
    ("อากาศวันนี้เป็นอย่างไร", "ตั๋วคอนเสิร์ตวันนี้"),             # Only "today".
    ("see https://www.example.org/velvet/comet", "Buy boots https://www.example.com/velvet/comet"),
    ("смотри www.example.org/бархат/комета", "Сапоги www.example.org/бархат/комета"),
    ("what is on December 31 2026", "December 2026 rent"),
    ("что будет 31 декабря 2026", "Аренда за декабря 2026"),
    ("1", "1"), ("", "Velvet Comet"), ("hi", "hi"),
])
def test_a_match_by_chance_shows_nothing(message, name):
    assert named(message, name) == [] and named(message, name, past=NEW_CHAT) == []


@pytest.mark.parametrize("message,name,shown", [
    ("when does this shop open", "Check when this passport expires", False),
    ("wann macht dieser Laden auf", "Prüfen wann dieser Reisepass abläuft", False),
    ("velvet comet link", "Velvet Comet NYE", True),
    ("Link für den Samtkomet Silvesterball", "Samtkomet Silvesterball", True),
])
def test_a_new_chat_needs_half_of_the_name(message, name, shown):
    assert named(message, name, past=NEW_CHAT) == ([name] if shown else [])


def test_the_best_three_come_first():
    names = ["Velvet Comet", "Velvet Comet early", "Velvet Comet late", "Velvet Comet late door"]
    assert named("velvet comet late door", *names) == ["Velvet Comet late door", "Velvet Comet late", "Velvet Comet"]


def test_an_item_named_in_full_is_not_joined_by_one_that_shares_a_little():
    assert named("run the daily harbor ferry crossing report", "Daily harbor ferry crossing report", "Daily weather report") == [
        "Daily harbor ferry crossing report"]


@pytest.fixture
def own(tmp_path, monkeypatch):
    path = tmp_path / "runtime.db"
    monkeypatch.setattr(crons, "_RUNTIME_DB_PATH", path)
    store, reminders = LiveTrackerStore(path), []
    now = datetime.now(UTC)

    def tracker(name, workspace="workspace_admin", instruction=f"A ticket can be bought on {PAGE}#tickets.", **changes):
        job = store.create(
            name=name, principal_id="operator", conversation_id="web:1", workspace_id=workspace,
            probe=[{"tool_name": "browser_navigate", "arguments": {"url": "https://example.org/widget/731"}}],
            matcher={"instruction": instruction}, interval_seconds=60, expires_at=now + timedelta(days=2), request_key=name)
        if changes:
            with store.connection() as db:
                job.update(changes)
                db.execute("UPDATE live_trackers SET state=?, payload=? WHERE id=?", (job["state"], json.dumps(job), job["id"]))
        return job

    runtime = SimpleNamespace(active_tool_registry=SimpleNamespace(live_tracker_store_path=path), store=SimpleNamespace(list_reminders=lambda: reminders))
    return SimpleNamespace(tracker=tracker, reminders=reminders, path=path, now=now, runtime=runtime,
                           ask=lambda message, workspace="workspace_admin": known_items_context(runtime, workspace, message, past=PAST))


def test_a_tracker_a_job_and_a_reminder_are_found_with_their_page(own):
    own.tracker("Velvet Comet NYE")
    crons.add_cron("Velvet Comet report", "0 9 * * *", "Read https://example.org/a and https://example.org/b")
    own.reminders.append(ReminderRecord("r1", "web:operator", "Buy velvet comet boots", own.now + timedelta(hours=3)))
    lines = own.ask("where is the velvet comet link?").splitlines()[1:]
    assert len(lines) == 3
    assert '"kind": "live tracker"' in lines[0] and f'"page": "{PAGE}#tickets"' in lines[0]
    # Two pages, so nothing says which one is meant.
    assert '"kind": "scheduled job"' in lines[1] and "page" not in lines[1]
    assert '"kind": "reminder"' in lines[2] and '"due"' in lines[2]


def test_another_persons_items_never_show(own):
    own.tracker("Velvet Comet NYE", workspace="workspace_guest")
    crons.add_cron("Velvet Comet report", "0 9 * * *", "Report", workspace_id="workspace_guest")
    assert own.ask("where is the velvet comet link?") is None
    assert own.ask("where is the velvet comet link?", "workspace_guest").count("\n") == 2


def test_a_deleted_job_and_a_tracker_that_ended_long_ago_are_gone(own):
    job = crons.add_cron("Velvet Comet report", "0 9 * * *", "Report")
    old = (own.now - timedelta(days=known_items.ENDED_TRACKER_DAYS + 1)).isoformat()
    own.tracker("Velvet Comet old", state="stopped", created_at=old, last_checked_at=old)
    own.tracker("Velvet Comet done", state="stopped")
    assert '"Velvet Comet report"' in own.ask("velvet comet?")
    crons.remove_cron(job.id)
    seen = own.ask("velvet comet?")
    assert "report" not in seen and "Velvet Comet old" not in seen and '"state": "stopped"' in seen


def test_an_address_with_a_private_part_is_left_out(own):
    own.tracker("Velvet Comet NYE", instruction="Open https://example.org/my?token=abc123def456ghi789")
    assert "abc123def456ghi789" not in own.ask("velvet comet?")


def test_a_store_that_cannot_be_read_hides_only_its_own_items(own, monkeypatch):
    own.tracker("Velvet Comet NYE")
    monkeypatch.setattr(crons, "list_crons", lambda **_: 1 / 0)
    assert "Velvet Comet NYE" in own.ask("velvet comet?")


@pytest.mark.parametrize("instruction,page", [
    ("Compare https://example.org/a and https://example.org/b", None),  # The page of the check does not decide it.
    ("Look at the page", "https://example.org/widget/731"),             # No address, so the saved reading names it.
    ("Open https://example.org/app#/events/7", "https://example.org/app#/events/7"),
    (f"Open {PAGE} or {PAGE}#tickets", PAGE),
    ("Open https://example.org/Comet_(Film).", "https://example.org/Comet_(Film)"),
])
def test_the_page_is_whole_and_certain(own, instruction, page):
    own.tracker("Velvet Comet NYE", instruction=instruction)
    line = json.loads(own.ask("velvet comet?").splitlines()[1])
    assert line.get("page") == page


@pytest.mark.parametrize("message", ["1", "ok", "thanks", "謝謝", "https://www.example.org/velvet/comet"])
def test_a_message_that_can_name_nothing_opens_no_store(own, monkeypatch, message):
    monkeypatch.setattr(known_items, "_trackers", lambda *_: pytest.fail("The trackers were read."))
    assert own.ask(message) is None


@pytest.mark.parametrize("pasted", ["k" * 20_000, "1.2" * 7_000, "1.2 " * 5_000, "天" * 20_000, "a." * 10_000])
def test_a_long_pasted_text_does_not_hold_up_the_chat(pasted):
    started = time.perf_counter()
    assert named(f"velvet comet {pasted}", "Velvet Comet NYE") == ["Velvet Comet NYE"]
    assert time.perf_counter() - started < 0.5


def test_a_reminder_deleted_by_another_service_is_gone(tmp_path):
    from nullion.runtime import bootstrap_persistent_runtime

    here, there = (bootstrap_persistent_runtime(tmp_path / "runtime.db") for _ in range(2))
    row = here.schedule_reminder(chat_id="web:operator", text="Buy velvet comet boots",
                                 due_at=datetime.now(UTC) + timedelta(hours=3))
    for runtime in (here, there):
        runtime.active_tool_registry = SimpleNamespace(live_tracker_store_path=tmp_path / "runtime.db")
    # Another service made it, and later deletes it.
    assert "velvet comet boots" in known_items_context(there, "workspace_admin", "velvet comet?", past=PAST)
    here.cancel_reminder(row.task_id)
    assert known_items_context(there, "workspace_admin", "velvet comet?", past=PAST) is None


def checked(own, name="Velvet Comet NYE", **changes):
    now = datetime.now(UTC)
    own.tracker(name, **{"last_checked_at": (now - timedelta(minutes=20)).isoformat(), "checks": 3, "last_check_revision": 0,
                         "next_check_at": (now + timedelta(minutes=10)).isoformat(), **changes})
    return json.loads(own.ask("velvet comet?").splitlines()[1])


@pytest.mark.parametrize("outcome,changes,said", [
    ("no_match", {}, "the condition was not met"),
    ("matched", {}, "the condition was met"),
    ("no_match", {"stop_after_match": False}, "nothing new"),
    ("no_match", {"stop_after_match": False, "condition_was_matched": True}, "nothing new, and the condition was still met"),
    ("unknown", {}, "the check failed or gave no clear answer, so this is unknown"),
    ("source_error", {}, "the check failed or gave no clear answer, so this is unknown"),
])
def test_a_tracker_says_what_its_last_check_found_and_when(own, outcome, changes, said):
    row = checked(own, last_outcome_before_expiry=outcome, **changes)
    assert row["last check"] == said and row["checked at"] and "old" not in row
    # The condition stands there without its address.
    assert "ticket can be bought" in row["condition"] and "example.org" not in row["condition"]


@pytest.mark.parametrize("changes", [
    {"state": "stopped"}, {"next_check_at": (datetime.now(UTC) - timedelta(hours=2)).isoformat()}])
def test_an_old_check_is_named_as_old(own, changes):
    assert checked(own, last_outcome_before_expiry="no_match", **changes)["old"]


def test_a_check_from_before_a_change_is_not_told(own):
    row = checked(own, last_outcome_before_expiry="matched", condition_revision=1)
    assert row["last check"].startswith("none since") and "checked at" not in row


def test_a_job_says_how_its_last_run_ended(own, tmp_path):
    from nullion.tracker_status import finish_check, start_check

    job = crons.add_cron("Velvet Comet report", "0 9 * * *", "Report")
    own.runtime.checkpoint_path = tmp_path / "health.db"
    assert "last check" not in own.ask("velvet comet?").splitlines()[1]
    start_check(own.runtime.checkpoint_path, job, "run-1")
    assert '"last check": "running now"' in own.ask("velvet comet?")
    finish_check(own.runtime.checkpoint_path, job, "run-1", {"cron_run_failed": True})
    row = json.loads(own.ask("velvet comet?").splitlines()[1])
    assert row["last check"] == "ended without a confirmed result" and row["checked at"]
