"""One stored result reaches every app of its person, once each."""
from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

# reminder_delivery is loaded here, because a first load during a test would keep that test's stand-ins for good.
from nullion import app_deliveries, reminder_delivery, users, workspace_notifications
from nullion.app_deliveries import AppDeliveries, SharedResult, share_cron_result
from nullion.config import NullionSettings, SlackSettings, TelegramSettings
from nullion.cron_delivery import CronRunDeliveryCallbacks, run_cron_delivery_workflow
from nullion.delivery_acknowledgement import UnconfirmedDelivery
from nullion.runtime_store import RuntimeStore
from nullion.users import MessagingDeliveryTarget

TELEGRAM, SLACK, WEB = "telegram:100001", "slack:U1", "web"


def person(channel, chat, principal="telegram_chat", workspace="workspace_admin"):
    return MessagingDeliveryTarget(channel, chat, principal, workspace, "admin", "Admin")


class Apps:
    """The apps as their servers see them. What a test puts into ``answers`` decides the next send."""

    def __init__(self):
        self.got, self.answers, self.chats, self.web_fails = [], {}, [], False

    def send(self, target, text, *, settings, reply_markup=None, exact_artifact_paths=None, receipt_callback=None,
             chat_metadata=None):
        app = f"{target.channel}:{target.target_id}"
        answer = self.answers.get(app, True)
        if isinstance(answer, Exception):
            raise answer
        if answer:
            self.got.append((app, text, tuple(Path(path).read_bytes() for path in exact_artifact_paths or ())))
            if receipt_callback:
                receipt_callback(SimpleNamespace(message_id="77"))
        return answer

    def save_web(self, turn_id, payload, conversation):
        self.chats.append(conversation)
        if self.web_fails:
            raise RuntimeError("made-up")
        self.got.append((WEB, payload["text"], tuple(Path(f["path"]).read_bytes() for f in payload["files"])))

    def of(self, app):
        return [row[1:] for row in self.got if row[0] == app]


@pytest.fixture
def world(tmp_path, monkeypatch):
    settings = NullionSettings(telegram=TelegramSettings(bot_token="t", operator_chat_id="100001", chat_enabled=True),
                               slack=SlackSettings(enabled=True, bot_token="s", operator_user_id="U1"))
    people = {"workspace_admin": (person("telegram", "100001"), person("slack", "U1"))}
    monkeypatch.setattr(users, "messaging_delivery_targets_for_workspace", lambda workspace, settings=None: people.get(workspace, ()))
    monkeypatch.setattr(users, "is_same_persons_private_chat",
                        lambda chat, settings, *, principal_id: not chat.split(":", 1)[1].startswith("-"))
    apps = Apps()
    monkeypatch.setattr(workspace_notifications, "deliver_text_to_target", apps.send)
    clock = SimpleNamespace(now=1_000_000.0)
    monkeypatch.setattr(app_deliveries, "time", SimpleNamespace(time=lambda: clock.now))
    runtime = SimpleNamespace(checkpoint_path=tmp_path / "runtime.db", store=RuntimeStore())
    deliveries = AppDeliveries(runtime, load_settings=lambda: settings, save_web=apps.save_web)
    monkeypatch.setattr(app_deliveries, "newest_web_chat", lambda: "web:home")
    root = app_deliveries.artifact_root_for_principal(TELEGRAM)
    root.mkdir(parents=True, exist_ok=True)
    return SimpleNamespace(deliveries=deliveries, apps=apps, clock=clock, people=people, settings=settings, root=root, runtime=runtime)


def result(world, ident="r1", files=(), **changes):
    fields = {"workspace_id": "workspace_admin", "text": "The numbers", "kind": "notice", "principal_id": TELEGRAM}
    return SharedResult(id=ident, files=tuple(map(str, files)), **{**fields, **changes})


def states(world, ident="r1"):
    with world.deliveries._connect() as db:
        return dict(db.execute("SELECT app,state FROM app_states WHERE result_id=?", (ident,)).fetchall())


def report(world, name="report.pdf", content=b"%PDF made up"):
    path = world.root / name
    path.write_bytes(content)
    return path


def sealed_files(world):
    folder = world.root / app_deliveries._SEALED_FOLDER
    return [path for path in folder.rglob("*") if path.is_file()] if folder.exists() else []


def test_every_app_gets_the_same_text_and_file_once(world):
    assert world.deliveries.share(result(world, files=[report(world)]), came_from=TELEGRAM, state="delivered")
    for _ in range(3):
        world.deliveries.deliver_due()
        world.clock.now += 3600
    assert world.apps.of(WEB) == world.apps.of(SLACK) == [("The numbers", (b"%PDF made up",))]
    assert not world.apps.of(TELEGRAM), "It already had it"
    assert set(states(world).values()) == {"sent"} and not sealed_files(world)


def test_storing_the_same_result_twice_sends_it_once(world):
    for _ in range(2):
        world.deliveries.share(result(world), came_from=TELEGRAM, state="delivered")
        world.deliveries.deliver_due()
    assert len(world.apps.got) == 2


def test_an_app_that_is_offline_catches_up_with_the_file_as_it_was(world):
    path = report(world)
    world.apps.answers[SLACK] = False
    world.deliveries.share(result(world, files=[path]), came_from=TELEGRAM, state="delivered")
    world.deliveries.deliver_due()
    assert world.apps.of(WEB) and not world.apps.of(SLACK)
    path.write_bytes(b"The next run wrote this")
    world.apps.answers.clear()
    world.deliveries.deliver_due()
    assert not world.apps.of(SLACK), "It waits a moment between two tries"
    world.clock.now += 3 * 3600
    world.deliveries.deliver_due()
    [(text, files)] = world.apps.of(SLACK)
    assert files == (b"%PDF made up",) and text.startswith("The numbers\n\nThis is from ")
    assert not sealed_files(world)


def test_an_app_that_never_comes_back_is_given_up(world):
    world.apps.answers[SLACK] = False
    world.deliveries.share(result(world, files=[report(world)]), came_from=TELEGRAM, state="delivered")
    world.deliveries.deliver_due()
    world.clock.now += 4 * 24 * 3600
    world.deliveries.deliver_due()
    assert states(world)[SLACK] == "expired" and not sealed_files(world)


def test_a_restart_while_sending_repeats_nothing_that_may_have_arrived(world):
    world.deliveries.share(result(world, files=[report(world)]), came_from=TELEGRAM, state="delivered")
    with world.deliveries._connect() as db:
        db.execute("UPDATE app_states SET state='sending', sender='web' WHERE app<>?", (TELEGRAM,))
    after_restart = AppDeliveries(world.runtime, load_settings=lambda: world.settings, save_web=world.apps.save_web)
    after_restart.recover()
    after_restart.deliver_due()
    assert not world.apps.of(SLACK) and states(world)[SLACK] == "unconfirmed"
    assert len(world.apps.of(WEB)) == 1, "Saving in the web chat can be repeated safely"
    assert not sealed_files(world)


def test_an_unclear_send_is_not_repeated(world):
    world.apps.answers[SLACK] = UnconfirmedDelivery()
    world.deliveries.share(result(world), came_from=TELEGRAM, state="delivered")
    world.deliveries.deliver_due()
    world.apps.answers.clear()
    world.clock.now += 3600
    world.deliveries.deliver_due()
    assert not world.apps.of(SLACK)


def test_a_file_that_an_app_does_not_take_is_named_with_the_place_where_it_is(world, monkeypatch):
    monkeypatch.setenv("NULLION_TELEGRAM_ATTACHMENT_UPLOAD_LIMIT_BYTES", "5")
    world.deliveries.share(result(world, files=[report(world)]), came_from=WEB, state="delivered", conversation_id="web:home")
    world.apps.answers[SLACK] = UnconfirmedDelivery(status="failed")
    world.deliveries.deliver_due()
    world.apps.answers.clear()
    world.deliveries.deliver_due()
    [(telegram, none)], [(slack, nothing)] = world.apps.of(TELEGRAM), world.apps.of(SLACK)
    assert none == nothing == ()
    assert "in Telegram (too big): report.pdf. You find them in the web app." in telegram
    assert "in Slack (not accepted there): report.pdf. You find them in the web app." in slack


def test_only_the_persons_own_private_chats_get_a_copy(world):
    world.people["workspace_admin"] += (person("telegram", "-55"), person("telegram", "9", "user:nora"))
    world.people["workspace_nora"] = (person("telegram", "9", "user:nora", "workspace_nora"),)
    assert app_deliveries.apps_of_person("workspace_admin", world.settings, came_from=TELEGRAM) == (WEB, TELEGRAM, SLACK)
    assert app_deliveries.apps_of_person("workspace_nora", world.settings, came_from="telegram:9") == ("telegram:9",)
    assert not world.deliveries.share(result(world, workspace_id="workspace_nora"), came_from="telegram:9", state="delivered")
    world.people["workspace_nora"] += (person("slack", "U9", "user:omar", "workspace_nora"),)
    assert app_deliveries.apps_of_person("workspace_nora", world.settings, came_from="telegram:9") == ("telegram:9",)
    assert app_deliveries.apps_of_person("workspace_nora", world.settings, came_from="cron:1") == ()


def test_a_phone_is_an_app_like_the_others_and_keeps_its_own_chat(world, monkeypatch):
    saved = []
    monkeypatch.setattr("nullion.chat_store.get_chat_store", lambda: SimpleNamespace(
        save_message=lambda chat, *args, **kwargs: saved.append(chat)))
    monkeypatch.setattr(app_deliveries, "_connected", lambda target, settings: True)
    world.people["workspace_admin"] += (person("phone", "admin"),)
    world.deliveries.share(result(world, files=[report(world)]), came_from=TELEGRAM, state="delivered")
    world.deliveries.deliver_due()
    assert world.apps.of("phone:admin") == [("The numbers", (b"%PDF made up",))] and saved == [SLACK]


def test_an_app_that_was_disconnected_meanwhile_gets_nothing(world):
    world.deliveries.share(result(world), came_from=TELEGRAM, state="delivered")
    world.settings.slack.enabled = False
    world.deliveries.deliver_due()
    assert not world.apps.of(SLACK) and states(world)[SLACK] == "obsolete"


def test_an_open_page_is_told_once_and_a_returning_one_can_ask(world):
    told = []
    world.deliveries.alert_web = told.append
    world.deliveries.share(result(world), came_from=TELEGRAM, state="delivered")
    world.deliveries.deliver_due()
    world.deliveries.alert_open_pages()
    world.deliveries.alert_open_pages()
    assert [(item["conversation_id"], item["title"]) for item in told] == [("web:home", "The numbers")]
    before = told[0]["seq"] - 1
    assert [item["id"] for item in world.deliveries.arrived(before)["arrived"]] == ["r1"]
    assert world.deliveries.arrived(told[0]["seq"]) == {"latest": told[0]["seq"], "arrived": []}


def test_a_card_answered_elsewhere_is_closed_once(world):
    world.deliveries.remember_card("approval", "a1", TELEGRAM, 77)
    world.deliveries.remember_card("approval", "a2", TELEGRAM, 78)
    world.deliveries.remember_card("doctor", "d1", TELEGRAM, 79)
    world.deliveries.card_tapped("doctor", "d1", TELEGRAM, 79)
    world.deliveries.forget_card("doctor", "d1", TELEGRAM, 79)  # It shows its own result now.
    edited, ended = [], {"a1": "Allowed.", "d1": "Closed."}
    for _ in range(2):
        world.deliveries.close_answered_cards(lambda kind, ident: ended.get(ident), lambda *card: edited.append(card) or True)
        world.clock.now += 3600
    assert edited == [(TELEGRAM, "77", "Allowed.")]


def job_run(world, send, text="Three new listings.", web=None):
    """A made-up job that reports to Telegram first."""
    job = SimpleNamespace(id="made-up", name="Listings", task="Look for listings", workspace_id="workspace_admin",
                          delivery_channel="telegram", delivery_target="100001")
    return run_cron_delivery_workflow(job, label="Scheduled task", callbacks=CronRunDeliveryCallbacks(
        effective_channel=lambda job: "telegram", delivery_target=lambda job, channel: "100001",
        run_agent_turn=lambda job, conversation, **_: {"text": text, "final_text": text, "tool_results": []},
        record_event=lambda *args, **kwargs: None, block_reason=lambda *args: None,
        save_web_delivery=lambda *args: False, send_platform_delivery=send,
        share_result=lambda *args, **kwargs: share_cron_result(world.deliveries, *args, **kwargs)))


def test_a_report_reaches_the_other_apps_after_its_own(world):
    sent = []
    outcome = job_run(world, lambda job, channel, target, text, **_: sent.append(text) or True)
    world.deliveries.deliver_due()
    assert outcome["cron_delivery_status"] == "sent" and len(sent) == 1
    assert [text for text, _ in world.apps.of(WEB)] == [text for text, _ in world.apps.of(SLACK)]
    assert "Three new listings." in world.apps.of(WEB)[0][0]


def test_a_job_does_not_fail_because_its_own_app_is_offline(world):
    tries = []
    outcome = job_run(world, lambda *args, **_: tries.append(1) and False)
    assert outcome["cron_delivery_status"] == "sent" and not outcome.get("cron_delivery_failed") and len(tries) == 1
    world.deliveries.deliver_due()
    assert all(len(world.apps.of(app)) == 1 for app in (WEB, SLACK, TELEGRAM))


def test_a_job_whose_message_is_unclear_reaches_the_others_and_is_not_repeated(world):
    def unclear(*args, **_):
        raise UnconfirmedDelivery()

    outcome = job_run(world, unclear)
    world.deliveries.deliver_due()
    assert outcome["cron_delivery_status"] == "partial_success" and not outcome.get("cron_delivery_failed")
    assert world.apps.of(WEB) and world.apps.of(SLACK) and not world.apps.of(TELEGRAM)


def test_a_job_still_fails_when_nobody_got_the_result(world, monkeypatch):
    monkeypatch.setattr(app_deliveries, "apps_of_person", lambda *args, **kwargs: (TELEGRAM, SLACK))
    world.apps.answers.update({SLACK: False, TELEGRAM: False})
    outcome = job_run(world, lambda *args, **_: False)
    assert outcome["cron_delivery_status"] == "failed"
    world.apps.answers.clear()
    world.clock.now += 3600
    world.deliveries.deliver_due()
    assert not world.apps.got, "A failed job comes again as a whole"


@pytest.mark.parametrize("origin", ["100001", "web:home"])
def test_a_reminder_is_not_repeated_because_one_app_is_offline(world, monkeypatch, origin):
    monkeypatch.setattr(reminder_delivery, "messaging_delivery_targets_for_workspace", lambda *a, **k: world.people["workspace_admin"])
    monkeypatch.setattr("nullion.delivered_notices.save_reminder_notice", lambda *args: None)

    async def send_target(target, text, *, settings, metadata=None):
        return world.apps.send(target, text, settings=settings)

    async def send_origin(chat, text):
        return False

    monkeypatch.setattr(reminder_delivery, "_send_workspace_reminder_target", send_target)
    world.runtime.app_deliveries = world.deliveries
    world.apps.answers[TELEGRAM] = False
    reminder = SimpleNamespace(chat_id=origin, task_id="made-up", text="Water the plants", due_at=datetime.now(UTC))
    assert asyncio.run(reminder_delivery._deliver_reminder(reminder, "Reminder: Water the plants", send=send_origin,
                                                           settings=world.settings, runtime=world.runtime))
    world.apps.answers.clear()
    for _ in range(2):
        world.deliveries.deliver_due()
        world.clock.now += 60
    assert all(len(world.apps.of(app)) == 1 for app in (WEB, SLACK, TELEGRAM))


@pytest.mark.parametrize("answered", [False, True])
def test_a_card_that_could_not_be_sent_comes_later_only_while_it_is_open(world, monkeypatch, answered):
    from dataclasses import replace

    from nullion.approvals import ApprovalStatus, create_approval_request

    approval = create_approval_request("web:home", "allow_boundary", "https://example.com", request_kind="boundary_policy")
    saved = RuntimeStore()  # What another process saved. This one's own memory knows nothing of it.
    monkeypatch.setattr("nullion.runtime_persistence.read_approval_checkpoint", lambda path, ident: saved)
    world.runtime.app_deliveries = world.deliveries
    world.apps.answers[TELEGRAM] = False
    workspace_notifications.broadcast_approval_request(world.runtime, approval, settings=world.settings)
    ident = f"approval:{approval.approval_id}:{TELEGRAM}"
    assert states(world, ident) == {TELEGRAM: "pending"}
    world.apps.answers.clear()
    world.clock.now += 60
    world.deliveries.deliver_due()
    assert states(world, ident) == {TELEGRAM: "pending"}, "Not saved yet, so it waits"
    world.runtime.store.add_approval_request(approval)
    saved.add_approval_request(replace(approval, status=ApprovalStatus.APPROVED) if answered else approval)
    world.clock.now += 3600
    world.deliveries.deliver_due()
    assert len(world.apps.of(TELEGRAM)) == (0 if answered else 1)
    assert states(world, ident) == {TELEGRAM: "obsolete" if answered else "sent"}


def payload_of(world, ident="r1"):
    with world.deliveries._connect() as db:
        return world.deliveries._load({"payload": db.execute("SELECT payload FROM results WHERE id=?", (ident,)).fetchone()[0]})


@pytest.fixture
def member(world):
    """Two private chats and no web chat."""
    world.people["workspace_nora"] = tuple(person(channel, chat, "user:nora", "workspace_nora")
                                           for channel, chat in (("telegram", "9"), ("slack", "U9")))
    return world


def test_a_round_of_the_web_process_in_the_same_moment_repeats_nothing(member):
    """Between storing and sending, the web process looks for open messages too."""
    web = AppDeliveries(member.runtime, load_settings=lambda: member.settings, save_web=member.apps.save_web)
    own_round, inside = member.deliveries.deliver_due, []
    member.deliveries.save_web = None

    def with_the_web_in_between(**options):
        inside.append(web.deliver_due(web=False))
        return own_round(**options)

    member.deliveries.deliver_due = with_the_web_in_between
    assert member.deliveries.share(result(member, workspace_id="workspace_nora"), came_from="telegram:9", state="open")
    assert inside == [0], "It belongs to the one that stored it"
    web.deliver_due()
    assert len(member.apps.of("telegram:9")) == len(member.apps.of("slack:U9")) == 1


def test_a_message_that_is_being_sent_by_another_process_counts(member):
    def being_sent(**_):
        with member.deliveries._connect() as db:
            db.execute("UPDATE app_states SET state='sending' WHERE app='slack:U9'")

    member.deliveries.deliver_due = being_sent
    assert member.deliveries.share(result(member, workspace_id="workspace_nora"), came_from="telegram:9", state="open")


def test_a_second_try_of_the_whole_job_reaches_the_apps_that_got_nothing(member):
    member.apps.answers.update({"telegram:9": False, "slack:U9": False})
    shared = result(member, workspace_id="workspace_nora", files=[report(member)])
    assert not member.deliveries.share(shared, came_from="telegram:9", state="open")
    assert not states(member) and not sealed_files(member)
    member.apps.answers.clear()
    assert member.deliveries.share(shared, came_from="telegram:9", state="delivered")
    member.deliveries.deliver_due()
    assert member.apps.of("slack:U9") == [("The numbers", (b"%PDF made up",))] and not member.apps.of("telegram:9")


@pytest.mark.parametrize("web_runs", [False, True])
def test_the_web_app_counts_only_while_it_runs(world, web_runs):
    """A chat app can run alone. Then a reminder that nobody got has to be tried again."""
    alone = AppDeliveries(world.runtime, load_settings=lambda: world.settings)
    world.apps.answers.update({TELEGRAM: False, SLACK: False})
    if web_runs:
        world.deliveries.web_runs()
    assert alone.share(result(world), came_from=TELEGRAM, state="open") is web_runs
    assert bool(states(world)) is web_runs
    world.clock.now += 3600
    assert not alone.web_is_there()


def test_without_the_web_app_another_process_brings_what_is_missing(world):
    alone = AppDeliveries(world.runtime, load_settings=lambda: world.settings)
    alone.share(result(world), came_from=TELEGRAM, state="delivered")
    world.deliveries.web_runs()
    alone.stand_in_for_web()
    assert not world.apps.of(SLACK), "The web process does it"
    world.clock.now += 3600
    alone.stand_in_for_web()
    alone.stand_in_for_web()
    assert len(world.apps.of(SLACK)) == 1


def test_a_report_stays_in_the_web_chat_chosen_first(world, monkeypatch):
    world.apps.web_fails = True
    world.deliveries.share(result(world), came_from=TELEGRAM, state="delivered")
    world.deliveries.deliver_due(web=True)
    monkeypatch.setattr(app_deliveries, "newest_web_chat", lambda: "web:newer")
    world.apps.web_fails = False
    world.clock.now += 60
    world.deliveries.deliver_due(web=True)
    assert world.apps.chats == ["web:home", "web:home"]


def test_failed_web_saves_pause_longer_and_longer(world):
    world.apps.web_fails = True
    world.deliveries.share(result(world), came_from=TELEGRAM, state="delivered")
    for _ in range(3600):
        world.deliveries.deliver_due(web=True)
        world.clock.now += 1
    assert 5 < len(world.apps.chats) < 15


def test_clean_up_ends_a_send_that_broke_off_and_removes_its_copies(world):
    world.deliveries.share(result(world, files=[report(world)]), came_from=WEB, state="delivered", conversation_id="web:home")
    with world.deliveries._connect() as db:
        db.execute("UPDATE app_states SET state='sending', sender='other', retry_at=? WHERE app<>'web'", (world.clock.now + 3600,))
    world.deliveries.clean_up()
    assert sealed_files(world), "It may still be on its way"
    world.clock.now += 2 * 3600
    world.deliveries.clean_up()
    assert not sealed_files(world) and states(world)[SLACK] == "unconfirmed"


def test_the_note_on_an_open_page_names_a_message_without_its_signs(world):
    from nullion.chat_text import system_alert

    text = system_alert("New phone connected for Ana", "Device: iPhone.")
    world.deliveries.share(result(world, text=text), came_from=TELEGRAM, state="delivered")
    world.deliveries.deliver_due()
    assert world.deliveries.arrived(0)["arrived"][0]["title"].endswith("SYSTEM: New phone connected for Ana")
    assert "*" not in world.deliveries.arrived(0)["arrived"][0]["title"]


def test_the_text_goes_once_every_app_has_it(world):
    text = "Prices\n\nThe secret number is 7."
    world.apps.answers[SLACK] = False
    world.deliveries.share(result(world, files=[report(world)], text=text), came_from=TELEGRAM, state="delivered")
    world.deliveries.deliver_due()
    assert payload_of(world)["text"] == text
    world.apps.answers.clear()
    world.clock.now += 60
    world.deliveries.deliver_due()
    assert payload_of(world) == {"title": "Prices", "kind": "notice", "file_names": ["report.pdf"]}
    assert world.deliveries.arrived(0)["arrived"][0]["title"] == "Prices"
    world.deliveries.share(result(world, text=text), came_from=TELEGRAM, state="delivered")
    assert world.deliveries.deliver_due() == 0 and "text" not in payload_of(world), "The same result again changes nothing"


def test_deleting_a_chat_removes_its_text_here_too(world):
    world.apps.answers[SLACK] = False
    world.deliveries.share(result(world, files=[report(world)]), came_from=TELEGRAM, state="delivered")
    world.deliveries.share(result(world, "r2"), came_from=TELEGRAM, state="delivered")
    world.deliveries.deliver_due()
    world.deliveries.forget_chats(lambda moment: True, conversation_ids=["web:another"])
    world.deliveries.forget_chats(lambda moment: False)
    assert payload_of(world)["text"] and payload_of(world, "r2")["text"]
    world.deliveries.forget_chats(lambda moment: True, conversation_ids=["web:home"])
    assert payload_of(world) == payload_of(world, "r2") == {} and not sealed_files(world)
    world.apps.answers.clear()
    world.clock.now += 3600
    world.deliveries.deliver_due()
    assert not world.apps.of(SLACK) and not world.deliveries.arrived(0)["arrived"]


@pytest.mark.parametrize("acknowledgement, closed_from_outside", [("Already handled", True), ("Denied", False)])
def test_a_card_answered_on_the_web_and_tapped_in_telegram_closes(world, monkeypatch, acknowledgement, closed_from_outside):
    from nullion import telegram_app

    service = telegram_app.ChatOperatorService(runtime=world.runtime, bot_token="123456:made-up", operator_chat_id="100001",
                                               settings=world.settings)
    world.runtime.app_deliveries = world.deliveries
    world.deliveries.remember_card("approval", "a1", TELEGRAM, 77)
    edited, shown = [], []

    def closer():
        world.deliveries.close_answered_cards(lambda *_: "Denied.", lambda *card: edited.append(card) or True)

    def decide(*args, **kwargs):
        closer()
        assert not edited, "Telegram is about to show the result itself"
        return acknowledgement, "The result"

    async def nothing(*args, **kwargs):
        return None

    async def show(message, acknowledgement, reply):
        shown.append(reply)

    monkeypatch.setattr(telegram_app, "_execute_decision_action", decide)
    monkeypatch.setattr(telegram_app, "_run_typing_keepalive", nothing)
    monkeypatch.setattr(telegram_app, "_deliver_callback_action_result", show)
    monkeypatch.setattr("nullion.admin_settings.telegram_settings_actor", lambda *args, **kwargs: None)
    tap = SimpleNamespace(data=telegram_app._build_callback_data(kind="approval", action="deny", record_id="a1"),
                          from_user=SimpleNamespace(id=100001), answer=nothing,
                          message=SimpleNamespace(message_id=77, chat=SimpleNamespace(id=100001)))
    asyncio.run(service.on_callback_query(SimpleNamespace(callback_query=tap), None))
    closer()
    assert edited == ([(TELEGRAM, "77", "Denied.")] if closed_from_outside else [])
    assert bool(shown) is not closed_from_outside


def test_failed_tidying_up_never_makes_the_caller_send_too(member):
    def locked(*args):
        raise sqlite3.OperationalError("database is locked")

    member.deliveries._tidy_up = locked
    shared = result(member, workspace_id="workspace_nora", files=[report(member)])
    assert member.deliveries.share(shared, came_from="telegram:9", state="open")
    assert len(member.apps.of("telegram:9")) == len(member.apps.of("slack:U9")) == 1
    del member.deliveries._tidy_up
    member.deliveries._finish_all()
    assert not sealed_files(member) and "text" not in payload_of(member)


def die_after_storing(member):
    """The process stops between storing a result and sending it."""
    class Stopped(BaseException):
        pass

    def stop(**_):
        raise Stopped

    sending, member.deliveries.deliver_due = member.deliveries.deliver_due, stop
    with pytest.raises(Stopped):
        member.deliveries.share(result(member, workspace_id="workspace_nora"), came_from="telegram:9", state="open")
    member.deliveries.deliver_due = sending


def test_an_error_after_storing_leaves_the_sending_to_the_store(member):
    def locked(**_):
        raise sqlite3.OperationalError("database is locked")

    sending, member.deliveries.deliver_due = member.deliveries.deliver_due, locked
    assert member.deliveries.share(result(member, workspace_id="workspace_nora"), came_from="telegram:9", state="open")
    member.deliveries.deliver_due = sending
    member.clock.now += 11 * 60
    for _ in range(2):
        member.deliveries.deliver_due()
    assert len(member.apps.of("telegram:9")) == len(member.apps.of("slack:U9")) == 1


@pytest.mark.parametrize("same_process", [True, False])
def test_what_was_only_stored_goes_out_after_a_restart(member, same_process):
    die_after_storing(member)
    restarted = AppDeliveries(member.runtime, load_settings=lambda: member.settings,
                              save_web=member.apps.save_web if same_process else None)
    restarted.recover()
    for _ in range(2):
        restarted.deliver_due()
    assert len(member.apps.got) == (2 if same_process else 0), "Another process may still be about to send its own"
    member.clock.now += 11 * 60
    for _ in range(2):
        restarted.deliver_due()
    assert len(member.apps.of("telegram:9")) == len(member.apps.of("slack:U9")) == 1


@pytest.mark.parametrize("became", ["delivered", "unknown"])
def test_the_same_result_again_settles_the_app_that_still_waited(member, became):
    die_after_storing(member)
    member.deliveries.share(result(member, workspace_id="workspace_nora"), came_from="telegram:9", state=became)
    member.clock.now += 2 * 3600
    member.deliveries.deliver_due()
    assert not member.apps.of("telegram:9") and len(member.apps.of("slack:U9")) == 1


@pytest.mark.parametrize("ended, told_once", [("published", True), ("failed_terminal", False)])
def test_a_page_is_told_only_when_its_chat_has_the_report(world, monkeypatch, ended, told_once):
    """The history was busy, so the web chat saves the report a little later."""
    told, status = [], {"r1": "pending"}
    monkeypatch.setattr("nullion.web_cron_publication.web_cron_publication_status", lambda path, ident: status.get(ident))
    world.deliveries.alert_web = told.append
    assert world.deliveries.share(result(world), came_from=WEB, state="deferred", conversation_id="web:used")
    world.deliveries.deliver_due()
    world.deliveries.alert_open_pages()
    assert len(world.apps.of(TELEGRAM)) == len(world.apps.of(SLACK)) == 1 and not world.apps.of(WEB)
    assert not told and not world.deliveries.arrived(0)["arrived"]
    world.clock.now += 20 * 60
    status["r1"] = ended
    for _ in range(2):
        world.deliveries.alert_open_pages()
    assert [item["conversation_id"] for item in told] == (["web:used"] if told_once else [])


def started_by_hand(world, came_from=SLACK, run="run-1"):
    world.deliveries.run_goes_on(run, workspace_id="workspace_admin", came_from=came_from, text="Running: Preise")


def close_cards(world, monkeypatch):
    taken_back = []
    world.runtime.app_deliveries = world.deliveries
    world.deliveries.close_answered_cards(app_deliveries.settled_cards(world.runtime), lambda *card: taken_back.append(card) or True)
    return [card for card in taken_back if card[1]]


@pytest.mark.parametrize("crashed", [False, True])
def test_a_running_job_shows_in_the_other_apps_until_it_ends(world, monkeypatch, crashed):
    for _ in range(3):
        started_by_hand(world)
        world.deliveries.show_runs()
        world.clock.now += 10
    assert world.apps.of(TELEGRAM) == [("Running: Preise", ())], "Said once"
    assert world.deliveries.running_in(WEB) == {"run-1": "Running: Preise"} and not world.deliveries.running_in(SLACK)
    assert not close_cards(world, monkeypatch)
    if crashed:
        world.clock.now += 3600
    else:
        world.deliveries.run_ended("run-1")
    world.deliveries.show_runs()
    assert close_cards(world, monkeypatch) == [(TELEGRAM, "77", "")] and not world.deliveries.running_in(WEB)
    assert len(world.apps.of(TELEGRAM)) == 1


def test_a_phone_shows_the_job_it_started_itself(world, monkeypatch):
    monkeypatch.setattr(app_deliveries, "_connected", lambda target, settings: True)
    world.people["workspace_admin"] += (person("phone", "admin"),)
    started_by_hand(world, came_from="phone:admin:chat:made-up")
    assert world.deliveries.running_in("phone:admin") and world.deliveries.running_in(WEB)


@pytest.mark.parametrize("only_the_phone", [False, True])
def test_a_run_without_a_result_is_told_on_the_phone_that_started_it(world, monkeypatch, only_the_phone):
    monkeypatch.setattr(app_deliveries, "_connected", lambda target, settings: True)
    monkeypatch.setattr("nullion.chat_store.get_chat_store", lambda: SimpleNamespace(save_message=lambda *args, **kwargs: None))
    workspace, who = ("workspace_ana", "member_ana") if only_the_phone else ("workspace_admin", "admin")
    world.people[workspace] = (*world.people.get(workspace, ()), person(
        "phone", who, "user:member_ana" if only_the_phone else "telegram_chat", workspace))
    job = SimpleNamespace(id="made-up", name="Preise", workspace_id=workspace)
    for shown, run in ((False, "run-1"), (True, "run-2")):
        app_deliveries.share_cron_progress(world.deliveries, job, run, conversation_id=f"phone:{who}", ended=True,
                                           note=f"Nothing new, {run}", shown=shown)
        world.deliveries.deliver_due()
    assert [text for text, _ in world.apps.of(f"phone:{who}")] == ["Nothing new, run-1"]
    assert len(world.apps.of(TELEGRAM)) == (0 if only_the_phone else 2)


def test_the_setting_for_task_cards_holds_for_running_jobs_too(world, monkeypatch):
    started_by_hand(world)
    monkeypatch.setenv("NULLION_TASK_PLANNER_FEED_MODE", "off")
    world.deliveries.show_runs()
    assert not world.deliveries.running_in(WEB) and not world.apps.of(TELEGRAM)


def test_nobody_else_sees_a_running_job(world):
    world.people["workspace_ana"] = (person("phone", "member_ana", "user:member_ana", "workspace_ana"),)
    started_by_hand(world)
    assert not world.deliveries.running_in("phone:member_ana")


@pytest.mark.parametrize("result, last_status, told", [
    ({"cron_delivery_status": "sent"}, "", False),
    ({"cron_delivery_status": "failed", "cron_run_failed": True}, "Failed", True),
    ({"cron_delivery_status": "silent"}, "Completed", True),
    ({"cron_delivery_status": "cancelled", "cron_run_cancelled": True}, "Stopped", False)])
def test_the_result_takes_the_place_of_the_status(world, result, last_status, told):
    import threading
    from functools import partial
    from nullion.cron_delivery import start_manual_cron_background_delivery

    ended, statuses = threading.Event(), []
    job = SimpleNamespace(id="made-up", name="Preise", task="報告", workspace_id="workspace_admin")

    def status(group_id, text, terminal):
        statuses.append((text, terminal))
        return True

    def progress(*args, **options):
        app_deliveries.share_cron_progress(world.deliveries, *args, **options)
        if options.get("ended"):
            ended.set()
        else:
            assert list(world.deliveries.running_in(WEB).values()) == [options["text"]] and "Preise" in options["text"]

    start_manual_cron_background_delivery(
        job, label="Manual run", callbacks=CronRunDeliveryCallbacks(
            effective_channel=lambda job: "telegram", delivery_target=lambda job, channel: "100001", run_agent_turn=None,
            record_event=None, block_reason=None, save_web_delivery=None, send_platform_delivery=None, share_progress=progress),
        workflow_runner=lambda job, **_: dict(result), status_update_callback=status, background_start_grace_seconds=0)
    assert ended.wait(10) and not world.deliveries.running_in(WEB)
    [last] = [text for text, terminal in statuses if terminal]
    assert last_status in last if last_status else last == ""
    world.deliveries.deliver_due()
    assert [last_status in text for text, _ in world.apps.of(WEB)] == [True] * told and not world.apps.of(TELEGRAM)


@pytest.mark.parametrize("chat", [TELEGRAM, "web:asked"])
def test_the_note_about_a_closed_card_reaches_the_chat_that_asked(world, monkeypatch, chat):
    from nullion import approval_resume
    from nullion.approvals import create_approval_request
    from nullion.suspended_turns import SuspendedTurn

    world.runtime.app_deliveries = world.deliveries
    monkeypatch.setattr(approval_resume, "deletion_target_is_gone", lambda *_: True)
    approval = create_approval_request(requested_by="operator", action="use_tool", resource="delete_cron", context={
        "workspace_id": "workspace_admin", "scheduler_target": {"id": "j1", "name": "Lluvia"}})
    held = SuspendedTurn(approval.approval_id, chat, None, "Borra Lluvia y suma", None, None, datetime.now(UTC), pending_tool_calls=[
        {"workflow_checkpoint": {"outcomes": {"1": {"status": "pending"}, "2": {"status": "pending"}}}}])
    for _ in range(2):  # Two processes can close it in the same moment.
        approval_resume._tell_what_stays_undone(world.runtime, approval, held)
    world.deliveries.deliver_due()
    assert set(states(world, f"closed-card:{approval.approval_id}")) >= {app_deliveries.app_of_chat(chat)}
    assert len([sent for sent in world.apps.of(TELEGRAM) if "Lluvia" in str(sent)]) == 1
